// Copyright 2020 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package avro

import (
	"context"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"maps"
	"math"
	"math/big"
	"strconv"
	"strings"

	lru "github.com/hashicorp/golang-lru"
	"github.com/linkedin/goavro/v2"
	"github.com/pingcap/log"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/integrity"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/schemamanager"
	"github.com/pingcap/ticdc/pkg/util"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

// decoderCodecCacheSize bounds the compiled codecs retained by each partition decoder.
// It keeps recently active routed-table schemas without retaining every historical version.
const decoderCodecCacheSize = 128

type decoder struct {
	config *common.Config
	topic  string

	upstreamTiDB *sql.DB
	cache        *common.TableInfoProvider

	// valueSchemas supplies the column layout for subsequent key-only deletes.
	valueSchemas map[[2]string]map[string]any

	schemaM schemamanager.SchemaManager
	codecs  *lru.Cache

	key   []byte
	value []byte
}

// NewDecoder return an avro decoder
func NewDecoder(
	config *common.Config,
	schemaM schemamanager.SchemaManager,
	topic string,
	db *sql.DB,
) common.EventDecoder {
	codecs, _ := lru.New(decoderCodecCacheSize)
	return &decoder{
		config:       config,
		topic:        topic,
		schemaM:      schemaM,
		codecs:       codecs,
		upstreamTiDB: db,
		cache:        common.NewTableInfoProvider(),
		valueSchemas: make(map[[2]string]map[string]any),
	}
}

// ShareTableInfo reads table info through the cache shared by all partitions.
func (d *decoder) ShareTableInfo(cache *common.TableInfoProvider) {
	d.cache = cache
}

func (d *decoder) AddKeyValue(key, value []byte) {
	if d.key != nil || d.value != nil {
		log.Panic("add key/value to the decoder failed, since it's already set")
	}
	d.key = key
	d.value = value
}

func (d *decoder) HasNext() (common.MessageType, bool) {
	if d.key == nil && d.value == nil {
		return common.MessageTypeUnknown, false
	}

	// it must a row event.
	if d.key != nil {
		return common.MessageTypeRow, true
	}
	if len(d.value) < 1 {
		log.Panic("avro invalid data, the length of value is less than 1", zap.String("data", util.RedactAny(d.value)))
	}
	switch d.value[0] {
	case schemamanager.ConfluentMagicByte:
		return common.MessageTypeRow, true
	case ddlByte:
		return common.MessageTypeDDL, true
	case checkpointByte:
		return common.MessageTypeResolved, true
	default:
	}
	log.Panic("avro invalid data, the first byte is not magic byte or ddl byte")
	return common.MessageTypeUnknown, false
}

// NextResolvedEvent returns the next resolved event if exists
func (d *decoder) NextResolvedEvent() uint64 {
	if len(d.value) == 0 {
		log.Panic("value is empty, cannot found the resolved-ts")
	}
	ts := binary.BigEndian.Uint64(d.value[1:])
	d.value = nil
	return ts
}

// NextDMLMessage returns the next row changed message if exists
func (d *decoder) NextDMLMessage() *common.DMLMessage {
	keyMap, valueMap, valueSchema, isDelete, hasValue, deleteCommitTs := d.decodeDMLPayload()
	schemaName, tableName := schemaAndTableName(valueSchema)
	commitTs := deleteCommitTs
	if hasValue {
		commitTs = uint64(valueMap[tidbCommitTs].(int64))
	}
	rowType := commonType.RowTypeInsert
	if isDelete {
		rowType = commonType.RowTypeDelete
	} else if operation, ok := valueMap[tidbOp]; ok && operation == updateOperation {
		rowType = commonType.RowTypeUpdate
	}
	tableID := d.cache.AllocateTableID(schemaName, tableName)
	return common.NewDMLMessage(tableID, schemaName, tableName, commitTs, rowType, func() *commonEvent.DMLEvent {
		return d.assembleDMLEventFromDecoded(keyMap, valueMap, valueSchema, isDelete, hasValue, deleteCommitTs)
	})
}

func (d *decoder) decodeDMLPayload() (
	keyMap map[string]any,
	valueMap map[string]any,
	valueSchema map[string]any,
	isDelete bool,
	hasValue bool,
	deleteCommitTs uint64,
) {
	var (
		keySchema map[string]any
		err       error
	)

	ctx := context.Background()
	keyMap, keySchema, err = d.decodeKey(ctx)
	if err != nil {
		log.Panic("decode key failed", zap.Error(err))
	}

	isDeleteValue := d.isDeleteValue()
	hasValue = len(d.value) != 0 && !isDeleteValue
	isDelete = !hasValue
	if !hasValue {
		// Legacy delete event only has the key payload or a delete marker value.
		// Reuse the last value schema to preserve the full column layout.
		if isDeleteValue {
			deleteCommitTs = d.decodeDeleteCommitTs()
		}
		valueMap = keyMap
		valueSchema = keySchema
		schemaName, tableName := schemaAndTableName(keySchema)
		if cached := d.valueSchemas[[2]string{schemaName, tableName}]; cached != nil {
			valueSchema = cached
			valueMap = maps.Clone(keyMap)
			for _, field := range cached["fields"].([]any) {
				name := field.(map[string]any)["name"].(string)
				if isAvroExtensionField(name) {
					break
				}
				if _, ok := valueMap[name]; !ok {
					valueMap[name] = nil
				}
			}
		}
	} else {
		valueMap, valueSchema, err = d.decodeValue(ctx)
		if err != nil {
			log.Panic("decode value failed", zap.Error(err))
		}
		schemaName, tableName := schemaAndTableName(valueSchema)
		d.valueSchemas[[2]string{schemaName, tableName}] = valueSchema
		if operation, ok := valueMap[tidbOp]; ok {
			isDelete = operation == deleteOperation
		}
	}

	return keyMap, valueMap, valueSchema, isDelete, hasValue, deleteCommitTs
}

func (d *decoder) assembleDMLEventFromDecoded(
	keyMap map[string]any,
	valueMap map[string]any,
	valueSchema map[string]any,
	isDelete bool,
	hasValue bool,
	deleteCommitTs uint64,
) *commonEvent.DMLEvent {
	event, err := assembleEvent(d.cache, keyMap, valueMap, valueSchema, isDelete, hasValue, deleteCommitTs)
	if err != nil {
		log.Panic("assemble event failed", zap.Error(err))
	}
	if deleteCommitTs != 0 {
		event.StartTs = deleteCommitTs
		event.CommitTs = deleteCommitTs
	}

	if !hasValue {
		return event
	}

	expectedChecksum, found := extractExpectedChecksum(valueMap)
	corrupted := isCorrupted(valueMap)
	if found {
		checksum := &integrity.Checksum{Corrupted: corrupted}
		if isDelete {
			checksum.Previous = uint32(expectedChecksum)
		} else {
			checksum.Current = uint32(expectedChecksum)
		}
		if event.Len() == 2 {
			// The synthetic keyed delete carries no before-image checksum.
			event.Checksum = []*integrity.Checksum{{}, checksum}
		} else {
			event.Checksum = []*integrity.Checksum{checksum}
		}
	}

	if corrupted {
		log.Warn("row data is corrupted",
			zap.String("topic", d.topic), zap.Uint64("checksum", expectedChecksum))
		for _, col := range event.TableInfo.GetColumns() {
			log.Info("data corrupted, print each column for debugging",
				zap.String("name", col.Name.O),
				zap.Any("type", col.GetType()),
				zap.Any("charset", col.GetCharset()),
				zap.Any("flag", col.GetFlag()),
				zap.String("value", util.RedactAny(valueMap[col.Name.O])),
				zap.String("default", util.RedactAny(col.GetDefaultValue())))
		}
	}
	if found {
		if err = common.VerifyChecksum(event, d.upstreamTiDB, nil, nil); err != nil {
			log.Panic("verify row checksum failed",
				zap.String("schema", event.TableInfo.GetSchemaName()),
				zap.String("table", event.TableInfo.GetTableName()),
				zap.Uint64("commitTs", event.GetCommitTs()), zap.Error(err))
		}
	}

	return event
}

func (d *decoder) isDeleteValue() bool {
	return d.config.EnableTiDBExtension &&
		d.config.AvroEnableWatermark &&
		len(d.value) > 0 &&
		d.value[0] == deleteByte
}

func (d *decoder) decodeDeleteCommitTs() uint64 {
	if len(d.value) != 9 {
		log.Panic("avro invalid delete value, expected delete marker plus commit-ts",
			zap.String("data", util.RedactAny(d.value)))
	}
	commitTs := binary.BigEndian.Uint64(d.value[1:])
	d.value = nil
	return commitTs
}

// assembleEvent return a row changed event
// keyMap hold primary key or unique key columns
// valueMap holds all columns for insert/update and before-value delete.
// Legacy deletes use key values with NULLs for non-key columns from the cached schema.
// schema is corresponding to the valueMap, it can be used to decode the valueMap to construct columns.
func assembleEvent(
	cache *common.TableInfoProvider, keyMap, valueMap, schema map[string]any,
	isDelete bool, hasValue bool, deleteCommitTs uint64,
) (*commonEvent.DMLEvent, error) {
	fields, ok := schema["fields"].([]any)
	if !ok {
		return nil, errors.ErrCodecDecode.GenWithStack("schema fields should be a map")
	}

	columns, data, err := avroData2Columns(valueMap, fields)
	if err != nil {
		return nil, errors.Trace(err)
	}

	beforeMap, hasBefore, err := extractBeforeValueMap(valueMap)
	if err != nil {
		return nil, errors.Trace(err)
	}
	var beforeData map[string]any
	if hasBefore {
		_, beforeData, err = avroData2Columns(beforeMap, fields)
		if err != nil {
			return nil, errors.Trace(err)
		}
		// Recover TIME precision from the before image when the new value is NULL.
		for _, column := range columns {
			if duration, ok := beforeData[column.Name.O].(types.Duration); ok && data[column.Name.O] == nil {
				column.SetDecimal(duration.Fsp)
			}
		}
	}

	// Without a before image, represent an update as a keyed delete followed
	// by an insert. Both operations stay in one event for downstream batching.
	updateWithoutBefore := !isDelete && !hasBefore && valueMap[tidbOp] == updateOperation
	var deleteData map[string]any
	if updateWithoutBefore {
		if len(keyMap) == 0 {
			return nil, errors.ErrCodecDecode.GenWithStack("update without before value requires a handle key")
		}
		deleteData = make(map[string]any, len(keyMap))
		for name, keyValue := range keyMap {
			value, ok := data[name]
			if !ok || value == nil || keyValue == nil {
				return nil, errors.ErrCodecDecode.GenWithStack("update without before value has an invalid handle column: %s", name)
			}
			// Handle-key changes are split upstream, so the after image
			// contains the same key, already converted to the chunk type.
			deleteData[name] = value
		}
	}

	schemaName, tableName := schemaAndTableName(schema)
	event := new(commonEvent.DMLEvent)
	var commitTs int64
	if hasValue {
		o, ok := valueMap[tidbCommitTs]
		if !ok {
			return nil, errors.ErrCodecDecode.GenWithStack("commit ts not found")
		}
		commitTs = o.(int64)
		event.TableInfo = queryTableInfo(cache, schemaName, tableName, uint64(commitTs), columns, keyMap, data, beforeData)
	}
	if !hasValue {
		commitTs = int64(deleteCommitTs)
		lookupTs := uint64(commitTs)
		if lookupTs == 0 {
			// Legacy tombstones without watermark carry no commit-ts; use the
			// newest active layout if no subsequent DDL invalidated it.
			lookupTs = math.MaxUint64
		}
		event.TableInfo = lookupCachedTableInfo(cache, schemaName, tableName, lookupTs, columns, keyMap)
	}
	event.StartTs = uint64(commitTs)
	event.CommitTs = uint64(commitTs)
	event.PhysicalTableID = event.TableInfo.TableName.TableID
	event.Rows = chunk.NewChunkFromPoolWithCapacity(event.TableInfo.GetFieldSlice(), chunk.InitialCapacity)
	event.AddPostFlushFunc(func() {
		event.Rows.Destroy(chunk.InitialCapacity, event.TableInfo.GetFieldSlice())
	})
	event.Length++
	if isDelete {
		if hasValue {
			if !hasBefore {
				return nil, errors.ErrCodecDecode.GenWithStack("before value not found for delete event")
			}
			common.AppendRow2Chunk(beforeData, event.TableInfo.GetColumns(), event.Rows)
		} else {
			common.AppendRow2Chunk(data, event.TableInfo.GetColumns(), event.Rows)
		}
		event.RowTypes = append(event.RowTypes, commonType.RowTypeDelete)
	} else if hasBefore {
		common.AppendRow2Chunk(beforeData, event.TableInfo.GetColumns(), event.Rows)
		common.AppendRow2Chunk(data, event.TableInfo.GetColumns(), event.Rows)
		event.RowTypes = append(event.RowTypes, commonType.RowTypeUpdate, commonType.RowTypeUpdate)
	} else {
		if updateWithoutBefore {
			common.AppendRow2Chunk(deleteData, event.TableInfo.GetColumns(), event.Rows)
			event.RowTypes = append(event.RowTypes, commonType.RowTypeDelete)
			event.Length++
		}
		common.AppendRow2Chunk(data, event.TableInfo.GetColumns(), event.Rows)
		event.RowTypes = append(event.RowTypes, commonType.RowTypeInsert)
	}
	return event, nil
}

func isAvroExtensionField(name string) bool {
	switch name {
	case tidbOp, tidbCommitTs, tidbPhysicalTime, tidbRowLevelChecksum,
		tidbChecksumVersion, tidbCorrupted, ticdcBefore:
		return true
	default:
		return false
	}
}

func extractBeforeValueMap(valueMap map[string]any) (map[string]any, bool, error) {
	rawBefore, ok := valueMap[ticdcBefore]
	if !ok || rawBefore == nil {
		return nil, false, nil
	}

	beforeUnion, ok := rawBefore.(map[string]any)
	if !ok {
		return nil, false, errors.ErrCodecDecode.GenWithStack("before value should be a map")
	}
	for unionName, value := range beforeUnion {
		if unionName == "null" || value == nil {
			return nil, false, nil
		}
		before, ok := value.(map[string]any)
		if !ok {
			return nil, false, errors.ErrCodecDecode.GenWithStack("before record should be a map")
		}
		return before, true, nil
	}
	return nil, false, nil
}

func avroData2Columns(
	valueMap map[string]any, fields []any,
) ([]*timodel.ColumnInfo, map[string]any, error) {
	columns := make([]*timodel.ColumnInfo, 0, len(valueMap))
	data := make(map[string]any, 0)
	// fields is ordered by the column id, so iterate over it to build columns
	// it's also the order to calculate the checksum.
	for idx, item := range fields {
		field, ok := item.(map[string]any)
		if !ok {
			return nil, nil, errors.ErrCodecDecode.GenWithStack("schema field should be a map")
		}
		// Extension fields are not real columns, so break here.
		colName := field["name"].(string)
		if isAvroExtensionField(colName) {
			break
		}
		// query the field to get `tidbType`, and get the mysql type from it.
		var holder map[string]any
		switch ty := field["type"].(type) {
		case []any:
			if m, ok := ty[0].(map[string]any); ok {
				holder = m["connect.parameters"].(map[string]any)
			} else if m, ok := ty[1].(map[string]any); ok {
				holder = m["connect.parameters"].(map[string]any)
			} else {
				log.Panic("type info is anything else", zap.Any("typeInfo", field["type"]))
			}
		case map[string]any:
			holder = ty["connect.parameters"].(map[string]any)
		default:
			log.Panic("type info is anything else", zap.Any("typeInfo", field["type"]))
		}
		tidbType := holder["tidb_type"].(string)
		mysqlType := mysqlTypeFromTiDBType(tidbType)
		flag := flagFromTiDBType(tidbType)
		value, ok := valueMap[colName]
		if !ok {
			return nil, nil, errors.ErrCodecDecode.GenWithStack("value not found")
		}
		value, err := getColumnValue(value, holder, mysqlType, flag)
		if err != nil {
			return nil, nil, errors.Trace(err)
		}
		data[colName] = value

		tiCol := &timodel.ColumnInfo{
			ID:     int64(idx),
			Offset: idx,
			Name:   ast.NewCIStr(colName),
			State:  timodel.StatePublic,
		}
		tiCol.SetType(mysqlType)
		tiCol.SetFlag(flag)
		switch value := value.(type) {
		case types.Time:
			tiCol.SetDecimal(value.Fsp())
		case types.Duration:
			tiCol.SetDecimal(value.Fsp)
		case nil:
			if mysqlType == mysql.TypeDuration {
				// A NULL TIME carries no decimal. Fill the maximum: the extra
				// digits are zeros, so the written value stays the same. Leave
				// the layout uncached: only a value reveals the precision.
				tiCol.SetDecimal(types.MaxFsp)
			}
		}
		columns = append(columns, tiCol)
	}
	return columns, data, nil
}

func schemaAndTableName(schema map[string]any) (string, string) {
	namespace := schema["namespace"].(string)
	parts := strings.SplitN(namespace, ".", 2)
	if len(parts) < 2 {
		return "", schema["name"].(string)
	}
	return parts[1], schema["name"].(string)
}

func hasKnownDuration(colName string, data, beforeData map[string]any) bool {
	if _, ok := data[colName].(types.Duration); ok {
		return true
	}
	_, ok := beforeData[colName].(types.Duration)
	return ok
}

func hasAllDurationPrecisions(columns []*timodel.ColumnInfo, data, beforeData map[string]any) bool {
	for _, col := range columns {
		if col.GetType() == mysql.TypeDuration && !hasKnownDuration(col.Name.O, data, beforeData) {
			return false
		}
	}
	return true
}

func lookupCachedTableInfo(
	cache *common.TableInfoProvider, schemaName, tableName string, commitTs uint64,
	columns []*timodel.ColumnInfo, keyMap map[string]any,
) *commonType.TableInfo {
	if _, cached := cache.ReadAt(schemaName, tableName, commitTs); cached != nil {
		return cached
	}
	return newTableInfo(cache, schemaName, tableName, columns, keyMap)
}

func queryTableInfo(
	cache *common.TableInfoProvider, schemaName, tableName string, commitTs uint64,
	columns []*timodel.ColumnInfo, keyMap, data, beforeData map[string]any,
) *commonType.TableInfo {
	version, cached := cache.ReadAt(schemaName, tableName, commitTs)
	if cached != nil && tableInfoMatchesColumns(cached, columns, keyMap, data, beforeData) {
		return cached
	}
	tableInfo := newTableInfo(cache, schemaName, tableName, columns, keyMap)
	// A NULL TIME column carries no decimal yet and must not define the layout
	// of later rows. When a cached entry already exists for this version with a
	// different column layout (for example, decoders straddling an unrecorded
	// DDL), rebuild for this event without overwriting the entry needed by
	// lagging decoders.
	if cached == nil && hasAllDurationPrecisions(columns, data, beforeData) {
		cache.Write(schemaName, tableName, version, tableInfo)
	}
	return tableInfo
}

func tableInfoMatchesColumns(
	tableInfo *commonType.TableInfo, columns []*timodel.ColumnInfo, keyMap, data, beforeData map[string]any,
) bool {
	cachedCols := tableInfo.GetColumns()
	if len(cachedCols) != len(columns) {
		return false
	}
	for i, col := range columns {
		cachedCol := cachedCols[i]
		if cachedCol.Name.O != col.Name.O || cachedCol.GetType() != col.GetType() {
			return false
		}
		if col.GetType() == mysql.TypeDuration && hasKnownDuration(col.Name.O, data, beforeData) &&
			cachedCol.GetDecimal() != col.GetDecimal() {
			return false
		}
		if (cachedCol.GetFlag() &^ mysql.PriKeyFlag) != (col.GetFlag() &^ mysql.PriKeyFlag) {
			return false
		}
		_, inKey := keyMap[col.Name.O]
		if inKey != mysql.HasPriKeyFlag(cachedCol.GetFlag()) {
			return false
		}
	}
	return true
}

func newTableInfo(cache *common.TableInfoProvider, schemaName, tableName string, columns []*timodel.ColumnInfo, keyMap map[string]any) *commonType.TableInfo {
	tidbTableInfo := new(timodel.TableInfo)
	tidbTableInfo.ID = cache.AllocateTableID(schemaName, tableName)
	cache.AddBlockTableID(schemaName, tableName, tidbTableInfo.ID)
	tidbTableInfo.Name = ast.NewCIStr(tableName)
	tidbTableInfo.Columns = columns
	indexColumns := make([]*timodel.IndexColumn, 0)
	for _, col := range columns {
		if _, ok := keyMap[col.Name.O]; ok {
			col.AddFlag(mysql.PriKeyFlag)
			indexColumns = append(indexColumns, &timodel.IndexColumn{
				Name:   col.Name,
				Offset: col.Offset,
			})
		}
	}
	// A message without a key column carries no row locator: an empty primary
	// index would tell the sink the row is located by the primary key while the
	// WHERE clause has no column to compare.
	if len(indexColumns) != 0 {
		tidbTableInfo.Indices = []*timodel.IndexInfo{{
			Primary: true,
			Unique:  true,
			Name:    ast.NewCIStr("primary"),
			Columns: indexColumns,
			State:   timodel.StatePublic,
		}}
		commonType.SetHandleKeyFlags(tidbTableInfo)
	}
	return commonType.NewTableInfo4Decoder(schemaName, tidbTableInfo)
}

func isCorrupted(valueMap map[string]any) bool {
	o, ok := valueMap[tidbCorrupted]
	if !ok {
		return false
	}

	corrupted := o.(bool)
	return corrupted
}

// extract the checksum from the received value map
// return true if the checksum found, and return error if the checksum is not valid
func extractExpectedChecksum(valueMap map[string]any) (uint64, bool) {
	o, ok := valueMap[tidbRowLevelChecksum]
	if !ok {
		return 0, false
	}
	checksum := o.(string)
	if checksum == "" {
		return 0, false
	}
	result, err := strconv.ParseUint(checksum, 10, 64)
	if err != nil {
		log.Panic("parse checksum into uint64 failed", zap.String("checksum", checksum), zap.Error(err))
	}
	return result, true
}

// value is an interface, need to convert it to the real value with the help of type info.
// holder has the value's column info.
func getColumnValue(
	value any, holder map[string]any, mysqlType byte, flag uint,
) (any, error) {
	switch t := value.(type) {
	// for nullable columns, the value is encoded as a map with one pair.
	// key is the encoded type, value is the encoded value, only care about the value here.
	case map[string]any:
		for _, v := range t {
			value = v
		}
	}
	if value == nil {
		return nil, nil
	}

	switch mysqlType {
	case mysql.TypeBit:
		value = types.BinaryLiteral(value.([]byte))
	case mysql.TypeVarString, mysql.TypeVarchar, mysql.TypeString,
		mysql.TypeBlob, mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		if val, ok := value.(string); ok {
			value = []byte(val)
		}
	case mysql.TypeEnum:
		// enum type is encoded as string,
		// we need to convert it to int by the order of the enum values definition.
		allowed := strings.Split(holder["allowed"].(string), ",")
		enum, err := types.ParseEnum(allowed, value.(string), "")
		if err != nil {
			return nil, errors.Trace(err)
		}
		value = enum
	case mysql.TypeSet:
		// set type is encoded as string,
		// we need to convert it to int by the order of the set values definition.
		elems := strings.Split(holder["allowed"].(string), ",")
		set, err := types.ParseSet(elems, value.(string), "")
		if err != nil {
			return nil, errors.Trace(err)
		}
		value = set
	case mysql.TypeLonglong, mysql.TypeLong, mysql.TypeInt24, mysql.TypeShort, mysql.TypeTiny:
		var v int64
		switch val := value.(type) {
		case int32:
			v = int64(val)
		case int64:
			v = val
		case string:
			tmp, err := strconv.ParseUint(val, 10, 64)
			if err != nil {
				return nil, errors.Trace(err)
			}
			v = int64(tmp)
		}
		if mysql.HasUnsignedFlag(flag) {
			value = uint64(v)
		} else {
			value = v
		}
	case mysql.TypeNewDecimal:
		switch val := value.(type) {
		case string:
			value = types.NewDecFromStringForTest(val)
		case *big.Rat:
			v, _ := val.Float64()
			value = types.NewDecFromFloatForTest(v)
		}
	case mysql.TypeDate, mysql.TypeDatetime, mysql.TypeTimestamp:
		// Fractional precision is preserved in the Avro string and affects the checksum.
		val, err := types.ParseTime(types.DefaultStmtNoWarningContext, value.(string), mysqlType, types.GetFsp(value.(string)))
		if err != nil {
			return nil, errors.Trace(err)
		}
		value = val
	case mysql.TypeDuration:
		val, _, err := types.ParseDuration(types.DefaultStmtNoWarningContext, value.(string), types.GetFsp(value.(string)))
		if err != nil {
			return nil, errors.Trace(err)
		}
		value = val
	case mysql.TypeYear:
		value = int64(value.(int32))
	case mysql.TypeJSON:
		val, err := types.ParseBinaryJSONFromString(value.(string))
		if err != nil {
			return nil, errors.Trace(err)
		}
		value = val
	case mysql.TypeTiDBVectorFloat32:
		val, err := types.ParseVectorFloat32(value.(string))
		if err != nil {
			return nil, errors.Trace(err)
		}
		value = val
	}
	return value, nil
}

// NextDDLEvent returns the next DDL event if exists
func (d *decoder) NextDDLEvent() *commonEvent.DDLEvent {
	if len(d.value) == 0 {
		log.Panic("value is empty, cannot found the ddl event")
	}
	if d.value[0] != ddlByte {
		log.Panic("avro invalid data, the first byte is not ddl byte", zap.Any("value", util.RedactAny(d.value)))
	}

	data := d.value[1:]
	var baseDDLEvent ddlEvent
	err := json.Unmarshal(data, &baseDDLEvent)
	if err != nil {
		log.Panic("unmarshal ddl event failed", zap.Any("value", util.RedactAny(d.value)), zap.Error(err))
	}
	d.value = nil

	result := new(commonEvent.DDLEvent)
	result.SchemaName = baseDDLEvent.Schema
	result.TableName = baseDDLEvent.Table
	result.Query = baseDDLEvent.Query
	result.FinishedTs = baseDDLEvent.CommitTs
	actionType := common.GetDDLActionType(result.Query)
	result.Type = byte(actionType)

	d.cache.AddBlockTableID(result.SchemaName, result.TableName, d.cache.AllocateTableID(result.SchemaName, result.TableName))
	result.BlockedTables = common.GetBlockedTables(d.cache, result)
	d.cache.RecordDDL(result)
	return result
}

// return the schema ID and the encoded binary data
// schemaID can be used to fetch the corresponding schema from schema registry,
// which should be used to decode the binary data.
func extractConfluentSchemaIDAndBinaryData(data []byte) (int, []byte, error) {
	if len(data) < 5 {
		return 0, nil, errors.ErrAvroInvalidMessage.
			FastGenByArgs("an avro message using confluent schema registry should have at least 5 bytes")
	}
	if data[0] != schemamanager.ConfluentMagicByte {
		return 0, nil, errors.ErrAvroInvalidMessage.
			FastGenByArgs("magic byte is not match, it should be 0")
	}
	id, err := schemamanager.GetConfluentSchemaIDFromHeader(data[0:5])
	if err != nil {
		return 0, nil, errors.Trace(err)
	}
	return int(id), data[5:], nil
}

func extractGlueSchemaIDAndBinaryData(data []byte) (string, []byte, error) {
	if len(data) < 18 {
		return "", nil, errors.ErrAvroInvalidMessage.
			FastGenByArgs("an avro message using glue schema registry should have at least 18 bytes")
	}
	if data[0] != schemamanager.GlueHeaderVersionByte {
		return "", nil, errors.ErrAvroInvalidMessage.
			FastGenByArgs("header version byte is not match, it should be %d", schemamanager.GlueHeaderVersionByte)
	}
	if data[1] != schemamanager.GlueCompressionDefaultByte {
		return "", nil, errors.ErrAvroInvalidMessage.
			FastGenByArgs("compression byte is not match, it should be %d", schemamanager.GlueCompressionDefaultByte)
	}
	id, err := schemamanager.GetGlueSchemaIDFromHeader(data[0:18])
	if err != nil {
		return "", nil, errors.Trace(err)
	}
	return id, data[18:], nil
}

func (d *decoder) decodeRawBytes(
	ctx context.Context, data []byte,
) (map[string]any, map[string]any, error) {
	var schemaID schemamanager.SchemaID
	var binary []byte
	var err error
	var cid int
	var gid string

	switch d.schemaM.RegistryType() {
	case common.SchemaRegistryTypeConfluent:
		cid, binary, err = extractConfluentSchemaIDAndBinaryData(data)
		if err != nil {
			return nil, nil, err
		}
		schemaID = schemamanager.NewConfluentSchemaID(cid)
	case common.SchemaRegistryTypeGlue:
		gid, binary, err = extractGlueSchemaIDAndBinaryData(data)
		if err != nil {
			return nil, nil, err
		}
		schemaID = schemamanager.NewGlueSchemaID(gid)
	default:
		return nil, nil, errors.ErrCodecDecode.GenWithStack("unknown schema registry type")
	}

	codec, err := d.lookupCodec(ctx, schemaID)
	if err != nil {
		return nil, nil, err
	}

	native, _, err := codec.NativeFromBinary(binary)
	if err != nil {
		return nil, nil, err
	}

	result, ok := native.(map[string]any)
	if !ok {
		return nil, nil, errors.ErrCodecDecode.GenWithStack("raw avro message is not a map")
	}

	schema := make(map[string]any)
	if err := json.Unmarshal([]byte(codec.Schema()), &schema); err != nil {
		return nil, nil, errors.Trace(err)
	}

	return result, schema, nil
}

func (d *decoder) lookupCodec(
	ctx context.Context, schemaID schemamanager.SchemaID,
) (*goavro.Codec, error) {
	if cached, ok := d.codecs.Get(schemaID); ok {
		return cached.(*goavro.Codec), nil
	}

	schemaDefinition, err := d.schemaM.Lookup(ctx, d.topic, schemaID)
	if err != nil {
		return nil, err
	}
	codec, err := GenCodec(schemaDefinition)
	if err != nil {
		return nil, errors.WrapError(errors.ErrAvroSchemaAPIError, err)
	}
	d.codecs.Add(schemaID, codec)
	return codec, nil
}

func (d *decoder) decodeKey(ctx context.Context) (map[string]any, map[string]any, error) {
	data := d.key
	d.key = nil
	return d.decodeRawBytes(ctx, data)
}

func (d *decoder) decodeValue(ctx context.Context) (map[string]any, map[string]any, error) {
	data := d.value
	d.value = nil
	return d.decodeRawBytes(ctx, data)
}

func mysqlTypeFromTiDBType(tidbType string) byte {
	var result byte
	switch tidbType {
	case "INT", "INT UNSIGNED":
		result = mysql.TypeLong
	case "BIGINT", "BIGINT UNSIGNED":
		result = mysql.TypeLonglong
	case "FLOAT":
		result = mysql.TypeFloat
	case "DOUBLE":
		result = mysql.TypeDouble
	case "BIT":
		result = mysql.TypeBit
	case "DECIMAL":
		result = mysql.TypeNewDecimal
	case "TEXT":
		result = mysql.TypeVarchar
	case "BLOB":
		result = mysql.TypeLongBlob
	case "ENUM":
		result = mysql.TypeEnum
	case "SET":
		result = mysql.TypeSet
	case "JSON":
		result = mysql.TypeJSON
	case "DATE":
		result = mysql.TypeDate
	case "DATETIME":
		result = mysql.TypeDatetime
	case "TIMESTAMP":
		result = mysql.TypeTimestamp
	case "TIME":
		result = mysql.TypeDuration
	case "YEAR":
		result = mysql.TypeYear
	case "TiDBVECTORFloat32":
		result = mysql.TypeTiDBVectorFloat32
	default:
		log.Panic("this should not happen, unknown TiDB type", zap.String("type", tidbType))
	}
	return result
}

func flagFromTiDBType(tp string) uint {
	var flag uint
	if strings.Contains(tp, "UNSIGNED") {
		return mysql.UnsignedFlag
	}
	return flag
}
