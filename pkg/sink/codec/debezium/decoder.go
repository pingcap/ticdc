// Copyright 2025 PingCAP, Inc.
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

package debezium

import (
	"bytes"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/log"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/util"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	ptypes "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/types"
	"go.uber.org/zap"
)

// decoder implement the Decoder interface
type decoder struct {
	config *common.Config

	upstreamTiDB *sql.DB
	cache        *common.TableInfoProvider

	keyPayload   map[string]any
	keySchema    map[string]any
	valuePayload map[string]any
	valueSchema  map[string]any
}

// NewDecoder return an debezium decoder
func NewDecoder(
	config *common.Config,
	db *sql.DB,
) common.EventDecoder {
	return &decoder{
		config:       config,
		upstreamTiDB: db,
		cache:        common.NewTableInfoProvider(),
	}
}

// AddKeyValue add the received key and values to the decoder
func (d *decoder) AddKeyValue(key, value []byte) {
	if d.valuePayload != nil || d.valueSchema != nil {
		log.Panic("add key / value to the decoder failed, since it's already set")
	}
	if d.config.Protocol != config.ProtocolDebeziumAvro {
		cc := d.config.LargeMessageHandle.LargeMessageHandleCompression
		var err error
		key, err = common.Decompress(cc, key)
		if err != nil {
			log.Panic("decompress key failed", zap.String("compression", cc), zap.Any("key", util.RedactAny(key)), zap.Error(err))
		}
		value, err = common.Decompress(cc, value)
		if err != nil {
			log.Panic("decompress value failed", zap.String("compression", cc), zap.Any("value", util.RedactAny(value)), zap.Error(err))
		}
	}
	keyPayload, keySchema, err := decodeRawBytes(key)
	if err != nil {
		log.Panic("decode key failed", zap.Error(err), zap.ByteString("key", key))
	}
	valuePayload, valueSchema, err := decodeRawBytes(value)
	if err != nil {
		log.Panic("decode value failed", zap.Error(err), zap.ByteString("value", value))
	}
	d.keyPayload = keyPayload
	d.keySchema = keySchema
	d.valuePayload = valuePayload
	d.valueSchema = valueSchema
}

// HasNext returns whether there is any event need to be consumed
func (d *decoder) HasNext() (common.MessageType, bool) {
	if d.valuePayload == nil && d.valueSchema == nil {
		return common.MessageTypeUnknown, false
	}

	if len(d.valuePayload) < 1 {
		log.Panic("has next failed, since value payload is empty")
	}
	op, ok := d.valuePayload["op"]
	if !ok {
		return common.MessageTypeDDL, true
	}
	switch op {
	case "c", "u", "d":
		return common.MessageTypeRow, true
	case "m":
		return common.MessageTypeResolved, true
	}
	log.Panic("has next failed, since op is not set", zap.Any("op", op))
	return common.MessageTypeUnknown, false
}

// NextResolvedEvent returns the next resolved event if exists
func (d *decoder) NextResolvedEvent() uint64 {
	if len(d.valuePayload) == 0 {
		log.Panic("next resolved event failed, since value payload is empty")
	}
	commitTs := getCommitTsFromPayload(d.valuePayload)
	d.clear()
	return commitTs
}

// NextDDLEvent returns the next DDL event if exists
func (d *decoder) NextDDLEvent() *commonEvent.DDLEvent {
	if len(d.valuePayload) == 0 {
		log.Panic("next DDL event failed, since value payload is empty")
	}
	defer d.clear()

	schemaName := getSchemaNameFromPayload(d.valuePayload)
	tableName := getTableNameFromPayload(d.valuePayload)

	event := new(commonEvent.DDLEvent)
	event.FinishedTs = getCommitTsFromPayload(d.valuePayload)
	event.SchemaName = schemaName
	event.TableName = tableName
	event.Query = d.valuePayload["ddl"].(string)
	actionType := common.GetDDLActionType(event.Query)
	event.Type = byte(actionType)

	d.cache.AddBlockTableID(event.SchemaName, event.TableName, d.cache.AllocateTableID(event.SchemaName, event.TableName))
	event.BlockedTables = common.GetBlockedTables(d.cache, event)
	d.cache.RecordDDL(event)
	return event
}

// ShareTableInfo reads table info through the cache shared by all partitions.
func (d *decoder) ShareTableInfo(cache *common.TableInfoProvider) {
	d.cache = cache
}

// NextDMLEvent returns the next dml event if exists
func (d *decoder) NextDMLEvent() *commonEvent.DMLEvent {
	if len(d.valuePayload) == 0 {
		log.Panic("next DML message failed, since value payload is empty")
	}
	if d.config.DebeziumDisableSchema {
		log.Panic("next DML message failed, since DebeziumDisableSchema is true")
	}
	if !d.config.EnableTiDBExtension {
		log.Panic("next DML message failed, since EnableTiDBExtension is false")
	}

	keyPayload := d.keyPayload
	valuePayload := d.valuePayload
	valueSchema := d.valueSchema
	d.clear()
	return d.assembleDMLEventFromPayload(keyPayload, valuePayload, valueSchema)
}

func (d *decoder) assembleDMLEventFromPayload(
	keyPayload map[string]any,
	valuePayload map[string]any,
	valueSchema map[string]any,
) *commonEvent.DMLEvent {
	commitTs := getCommitTsFromPayload(valuePayload)
	tableInfo := d.queryTableInfoFromPayload(keyPayload, valuePayload, valueSchema, commitTs)
	startTs, hasStartTs := getStartTsFromPayload(valuePayload)
	if !hasStartTs {
		// Keep old messages consumable when start_ts is absent. Invalid values
		// are logged by getStartTsFromPayload and also fall back so a malformed
		// message does not stop production consumption.
		startTs = commitTs
	}
	before, ok1 := valuePayload["before"].(map[string]any)
	after, ok2 := valuePayload["after"].(map[string]any)
	rowCap := 1
	if ok1 && ok2 {
		rowCap = 2
	}
	rows := commonEvent.NewPooledRowsChunk(tableInfo.GetFieldSlice(), rowCap)
	event := &commonEvent.DMLEvent{
		Rows:            rows,
		StartTs:         startTs,
		CommitTs:        commitTs,
		TableInfo:       tableInfo,
		PhysicalTableID: tableInfo.TableName.TableID,
		Length:          1,
	}
	event.SetPooledRowsCap(rowCap)
	columns := tableInfo.GetColumns()
	binaryHandlingMode := d.config.DebeziumBinaryHandlingMode
	if d.config.Protocol == config.ProtocolDebeziumAvro {
		binaryHandlingMode = common.BinaryHandlingModeBase64
	}
	if ok1 {
		data := assembleColumnData(before, columns, d.config.TimeZone, binaryHandlingMode)
		common.AppendRow2Chunk(data, columns, event.Rows)
	}
	if ok2 {
		data := assembleColumnData(after, columns, d.config.TimeZone, binaryHandlingMode)
		common.AppendRow2Chunk(data, columns, event.Rows)
	}
	if ok1 && ok2 {
		event.RowTypes = append(event.RowTypes, commonType.RowTypeUpdate)
		event.RowTypes = append(event.RowTypes, commonType.RowTypeUpdate)
	} else if ok1 {
		event.RowTypes = append(event.RowTypes, commonType.RowTypeDelete)
	} else if ok2 {
		event.RowTypes = append(event.RowTypes, commonType.RowTypeInsert)
	} else {
		log.Panic("unknown event type for the DML event")
	}
	return event
}

func getCommitTsFromPayload(valuePayload map[string]any) uint64 {
	source := valuePayload["source"].(map[string]any)
	commitTs, err := source["commit_ts"].(json.Number).Int64()
	if err != nil {
		log.Error("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(source)))
	}
	return uint64(commitTs)
}

// getStartTsFromPayload returns the start_ts carried in the source block.
// It returns false when the field is absent or invalid. Invalid values are
// logged before returning so callers can fall back without stopping consumption.
func getStartTsFromPayload(valuePayload map[string]any) (uint64, bool) {
	source := valuePayload["source"].(map[string]any)
	rawStartTs, exists := source["start_ts"]
	if !exists {
		return 0, false
	}
	startTs, ok := rawStartTs.(json.Number)
	if !ok {
		log.Error("decode value failed",
			zap.String("reason", "start_ts is not an integer"),
			zap.String("value", util.RedactAny(source)))
		return 0, false
	}
	ts, err := startTs.Int64()
	if err == nil && ts <= 0 {
		err = errors.Errorf("start_ts must be positive: %d", ts)
	}
	if err != nil {
		log.Error("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(source)))
		return 0, false
	}
	return uint64(ts), true
}

func getSchemaNameFromPayload(valuePayload map[string]any) string {
	source := valuePayload["source"].(map[string]any)
	return source["db"].(string)
}

func getTableNameFromPayload(valuePayload map[string]any) string {
	source := valuePayload["source"].(map[string]any)
	return source["table"].(string)
}

func (d *decoder) clear() {
	d.keyPayload = nil
	d.keySchema = nil
	d.valuePayload = nil
	d.valueSchema = nil
}

type debeziumColLayout struct {
	name         string
	tidbType     string
	typeName     string
	allowed      string
	optional     bool
	isPK         bool
	checkName    bool
	checkAllowed bool
}

type debeziumLayout []debeziumColLayout

func debeziumColumnsField(valueSchema map[string]any) []any {
	fields := valueSchema["fields"].([]any)
	after := fields[1].(map[string]any)
	return after["fields"].([]any)
}

func buildDebeziumLayout(keyPayload, valueSchema map[string]any) debeziumLayout {
	columnsField := debeziumColumnsField(valueSchema)
	cols := make(debeziumLayout, len(columnsField))
	for i, rawCol := range columnsField {
		col := rawCol.(map[string]any)
		name := col["field"].(string)
		tidbType := col["tidb_type"].(string)
		optional := col["optional"].(bool)
		tp := parseTiDBType(tidbType, optional).GetType()
		var typeName string
		checkName := tp == mysql.TypeDatetime
		if checkName {
			typeName, _ = col["name"].(string)
		}
		var allowed string
		checkAllowed := tp == mysql.TypeEnum || tp == mysql.TypeSet
		if checkAllowed {
			if params, ok := col["parameters"].(map[string]any); ok {
				allowed, _ = params["allowed"].(string)
			}
		}
		_, isPK := keyPayload[name]
		cols[i] = debeziumColLayout{
			name:         name,
			tidbType:     tidbType,
			typeName:     typeName,
			allowed:      allowed,
			optional:     optional,
			isPK:         isPK,
			checkName:    checkName,
			checkAllowed: checkAllowed,
		}
	}
	return cols
}

func (l debeziumLayout) matches(keyPayload, valueSchema map[string]any) bool {
	columnsField := debeziumColumnsField(valueSchema)
	if len(l) != len(columnsField) {
		return false
	}
	for i, rawCol := range columnsField {
		expected := l[i]
		col := rawCol.(map[string]any)
		if col["field"].(string) != expected.name ||
			col["tidb_type"].(string) != expected.tidbType ||
			col["optional"].(bool) != expected.optional {
			return false
		}
		if _, isPK := keyPayload[expected.name]; isPK != expected.isPK {
			return false
		}
		if expected.checkName {
			typeName, _ := col["name"].(string)
			if typeName != expected.typeName {
				return false
			}
		}
		if expected.checkAllowed {
			var allowed string
			if params, ok := col["parameters"].(map[string]any); ok {
				allowed, _ = params["allowed"].(string)
			}
			if allowed != expected.allowed {
				return false
			}
		}
	}
	return true
}

func (d *decoder) queryTableInfoFromPayload(
	keyPayload map[string]any,
	valuePayload map[string]any,
	valueSchema map[string]any,
	commitTs uint64,
) *commonType.TableInfo {
	schemaName := getSchemaNameFromPayload(valuePayload)
	tableName := getTableNameFromPayload(valuePayload)
	version, cached, meta := d.cache.ReadAtWithMeta(schemaName, tableName, commitTs)
	if layout, ok := meta.(debeziumLayout); cached != nil && ok && layout.matches(keyPayload, valueSchema) {
		return cached
	}
	tableInfo := newTableInfoFromPayload(d.cache, schemaName, tableName, keyPayload, valueSchema)
	writeVersion := version
	if cached != nil {
		if commitTs <= version {
			return tableInfo
		}
		writeVersion = commitTs
	}
	d.cache.WriteWithMeta(schemaName, tableName, writeVersion, tableInfo, buildDebeziumLayout(keyPayload, valueSchema))
	return tableInfo
}

func newTableInfoFromPayload(
	cache *common.TableInfoProvider,
	schemaName, tableName string,
	keyPayload map[string]any,
	valueSchema map[string]any,
) *commonType.TableInfo {
	tidbTableInfo := new(timodel.TableInfo)
	tidbTableInfo.ID = cache.AllocateTableID(schemaName, tableName)
	cache.AddBlockTableID(schemaName, tableName, tidbTableInfo.ID)
	tidbTableInfo.Name = ast.NewCIStr(tableName)

	columnsField := debeziumColumnsField(valueSchema)
	indexColumns := make([]*timodel.IndexColumn, 0, len(keyPayload))
	for idx, column := range columnsField {
		col := column.(map[string]any)
		colName := col["field"].(string)
		tidbType := col["tidb_type"].(string)
		optional := col["optional"].(bool)
		fieldType := parseTiDBType(tidbType, optional)
		switch fieldType.GetType() {
		case mysql.TypeEnum, mysql.TypeSet:
			parameters := col["parameters"].(map[string]any)
			allowed := parameters["allowed"].(string)
			fieldType.SetElems(strings.Split(allowed, ","))
		case mysql.TypeDatetime:
			name := col["name"].(string)
			if name == "io.debezium.time.MicroTimestamp" {
				fieldType.SetDecimal(6)
			}
		}
		if _, ok := keyPayload[colName]; ok {
			indexColumns = append(indexColumns, &timodel.IndexColumn{
				Name:   ast.NewCIStr(colName),
				Offset: idx,
			})
			fieldType.AddFlag(mysql.PriKeyFlag)
		}
		tidbTableInfo.Columns = append(tidbTableInfo.Columns, &timodel.ColumnInfo{
			ID:        int64(idx),
			Offset:    idx,
			State:     timodel.StatePublic,
			Name:      ast.NewCIStr(colName),
			FieldType: *fieldType,
		})
	}
	tidbTableInfo.Indices = append(tidbTableInfo.Indices, &timodel.IndexInfo{
		ID:      1,
		Name:    ast.NewCIStr("primary"),
		Columns: indexColumns,
		Unique:  true,
		Primary: true,
		State:   timodel.StatePublic,
	})
	commonType.SetHandleKeyFlags(tidbTableInfo)
	result := commonType.NewTableInfo4Decoder(schemaName, tidbTableInfo)
	return result
}

func assembleColumnData(data map[string]any, columns []*timodel.ColumnInfo, timeZone *time.Location, binaryHandlingMode string) map[string]any {
	result := make(map[string]any, len(data))
	for _, col := range columns {
		val, ok := data[col.Name.O]
		if !ok {
			continue
		}
		result[col.Name.O] = decodeColumn(val, col, timeZone, binaryHandlingMode)
	}
	return result
}

func decodeColumn(value any, colInfo *timodel.ColumnInfo, timeZone *time.Location, binaryHandlingMode string) any {
	if value == nil {
		return value
	}
	var err error
	// Notice: value may be the default value of the column
	switch colInfo.GetType() {
	case mysql.TypeVarchar, mysql.TypeString, mysql.TypeVarString, mysql.TypeTinyBlob,
		mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
		if mysql.HasBinaryFlag(colInfo.GetFlag()) {
			switch binaryHandlingMode {
			case common.BinaryHandlingModeBase64URLSafe:
				value, err = base64.URLEncoding.DecodeString(value.(string))
			case common.BinaryHandlingModeHex:
				value, err = hex.DecodeString(value.(string))
			default:
				value, err = base64.StdEncoding.DecodeString(value.(string))
			}
			if err != nil {
				err = errors.WrapError(errors.ErrDebeziumInvalidMessage, err)
				log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
			}
			return value
		}
		return common.UnsafeStringToBytes(value.(string))
	case mysql.TypeDate, mysql.TypeNewDate:
		val, err := value.(json.Number).Int64()
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
		t := time.Unix(val*60*60*24, 0)
		value = types.NewTime(types.FromGoTime(t.UTC()), colInfo.GetType(), colInfo.GetDecimal())
	case mysql.TypeTimestamp:
		t, err := types.ParseTimestamp(types.DefaultStmtNoWarningContext, value.(string))
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
		err = t.ConvertTimeZone(time.UTC, timeZone)
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
		value = t
	case mysql.TypeDatetime:
		val, err := value.(json.Number).Int64()
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
		var t time.Time
		if colInfo.GetDecimal() <= 3 {
			t = time.UnixMilli(val)
		} else {
			t = time.UnixMicro(val)
		}
		value = types.NewTime(types.FromGoTime(t.UTC()), colInfo.GetType(), colInfo.GetDecimal())
	case mysql.TypeDuration:
		val, err := value.(json.Number).Int64()
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
		value = types.NewDuration(0, 0, 0, int(val), types.MaxFsp)
	case mysql.TypeLonglong, mysql.TypeLong, mysql.TypeInt24, mysql.TypeShort, mysql.TypeTiny:
		if strVal, ok := value.(string); ok && mysql.HasUnsignedFlag(colInfo.GetFlag()) {
			uintVal, err := strconv.ParseUint(strVal, 10, 64)
			if err != nil {
				log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
			}
			return uintVal
		}
		var intVal int64
		intVal, err = value.(json.Number).Int64()
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
		if mysql.HasUnsignedFlag(colInfo.GetFlag()) {
			return uint64(intVal)
		}
		return intVal
	case mysql.TypeBit:
		switch val := value.(type) {
		case string:
			b, err := base64.StdEncoding.DecodeString(val)
			if err != nil {
				log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
			}
			v := binary.LittleEndian.Uint64(b)
			value = types.NewBinaryLiteralFromUint(v, len(b))
		case bool:
			if val {
				return types.NewBinaryLiteralFromUint(uint64(1), -1)
			}
			return types.NewBinaryLiteralFromUint(uint64(0), -1)
		}
	case mysql.TypeNewDecimal:
		if strVal, ok := value.(string); ok {
			dec := new(types.MyDecimal)
			err = dec.FromString([]byte(strVal))
			if err != nil {
				log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
			}
			return dec
		}
		var f64 float64
		f64, err = value.(json.Number).Float64()
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
		value = types.NewDecFromFloatForTest(f64)
	case mysql.TypeDouble:
		value, err = value.(json.Number).Float64()
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
	case mysql.TypeFloat:
		var f64 float64
		f64, err = value.(json.Number).Float64()
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
		value = float32(f64)
	case mysql.TypeYear:
		value, err = value.(json.Number).Int64()
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
	case mysql.TypeEnum:
		value, err = types.ParseEnumName(colInfo.GetElems(), value.(string), colInfo.GetCollate())
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
	case mysql.TypeSet:
		value, err = types.ParseSetName(colInfo.GetElems(), value.(string), colInfo.GetCollate())
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
	case mysql.TypeJSON:
		value, err = types.ParseBinaryJSONFromString(value.(string))
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
	case mysql.TypeTiDBVectorFloat32:
		value, err = types.ParseVectorFloat32(value.(string))
		if err != nil {
			log.Panic("decode value failed", zap.Error(err), zap.String("value", util.RedactAny(value)))
		}
	default:
	}
	return value
}

func parseTiDBType(tidbType string, optional bool) *ptypes.FieldType {
	ft := new(ptypes.FieldType)
	if optional {
		ft.AddFlag(mysql.NotNullFlag)
	}
	if strings.Contains(tidbType, " unsigned") {
		ft.AddFlag(mysql.UnsignedFlag)
		tidbType = strings.Replace(tidbType, " unsigned", "", 1)
	}
	if strings.Contains(tidbType, "blob") || strings.Contains(tidbType, "binary") {
		ft.AddFlag(mysql.BinaryFlag)
		ft.SetCharset("binary")
		ft.SetCollate("binary")
	}
	if strings.HasPrefix(tidbType, "char") ||
		strings.HasPrefix(tidbType, "varchar") ||
		strings.Contains(tidbType, "text") ||
		strings.Contains(tidbType, "enum") ||
		strings.Contains(tidbType, "set") {
		ft.SetCharset("utf8mb4")
		ft.SetCollate("utf8mb4_bin")
	}
	tp := ptypes.StrToType(tidbType)
	ft.SetType(tp)
	return ft
}

func decodeRawBytes(data []byte) (map[string]any, map[string]any, error) {
	var v map[string]any
	d := json.NewDecoder(bytes.NewBuffer(data))
	d.UseNumber()
	if err := d.Decode(&v); err != nil {
		return nil, nil, errors.Trace(err)
	}
	payload, ok := v["payload"].(map[string]any)
	if !ok {
		return nil, nil, fmt.Errorf("decode payload failed, data: %+v", v)
	}
	schema, ok := v["schema"].(map[string]any)
	if !ok {
		return nil, nil, fmt.Errorf("decode payload failed, data: %+v", v)
	}
	return payload, schema, nil
}
