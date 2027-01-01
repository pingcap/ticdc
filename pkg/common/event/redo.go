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

package event

import (
	"fmt"
	"slices"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

// RedoLogType is the type of log
//
//go:generate msgp
type RedoLogType int

// RedoLog defines the persistent structure of redo log
// since MsgPack do not support types that are defined in another package,
// more info https://github.com/tinylib/msgp/issues/158, https://github.com/tinylib/msgp/issues/149
// so define a RedoColumnValue, RedoDDLEvent instead of using the Column, DDLEvent
type RedoLog struct {
	RedoRow *RedoDMLEvent `msg:"row"`
	RedoDDL *RedoDDLEvent `msg:"ddl"`
	Type    RedoLogType   `msg:"type"`
}

// RedoDMLEvent represents the DML event used in RedoLog
type RedoDMLEvent struct {
	Row        *DMLEventInRedoLog `msg:"row"`
	Columns    []RedoColumnValue  `msg:"columns"`
	PreColumns []RedoColumnValue  `msg:"pre-columns"`
}

// RedoDDLEvent represents DDL event used in redo log persistent
type RedoDDLEvent struct {
	DDL              *DDLEventInRedoLog `msg:"ddl"`
	Type             byte               `msg:"type"`
	TableName        common.TableName   `msg:"table-name"`
	TableSchemaStore *TableSchemaStore  `msg:"table-schema-store"`
	// Tables retains the source identity and partition state of every affected table.
	// A nil slice identifies older logs without this metadata.
	Tables []RedoTableName `msg:"tables,omitempty"`
}

// RedoTableName preserves both names without changing the canonical replay target.
type RedoTableName struct {
	Source common.TableName `msg:"source"`
	Target common.TableName `msg:"target"`
}

// DMLEventInRedoLog is used to store DMLEvent in redo log v2 format
type DMLEventInRedoLog struct {
	StartTs  uint64 `msg:"start-ts"`
	CommitTs uint64 `msg:"commit-ts"`

	// Table contains the table name and table ID.
	// NOTICE: We store the physical table ID here, not the logical table ID.
	Table *common.TableName `msg:"table"`
	// SourceTable is absent in older logs, which only retained the replay target.
	SourceTable *common.TableName `msg:"source-table,omitempty"`

	Columns    []*RedoColumn `msg:"columns"`
	PreColumns []*RedoColumn `msg:"pre-columns"`

	IndexColumns [][]int `msg:"index-columns"`
	// Prefix lengths are aligned with IndexColumns. Older logs omit them.
	IndexColumnLengths [][]int `msg:"index-column-lengths,omitempty"`
	// HandleIndex is the one-based position of a verified unique handle.
	// -1 means no usable handle. Zero (also in older logs) allows only
	// a complete primary key inferred from the column flags.
	HandleIndex int `msg:"handle-index,omitempty"`
}

// DDLEventInRedoLog is used to store DDLEvent in redo log v2 format
type DDLEventInRedoLog struct {
	StartTs           uint64            `msg:"start-ts"`
	CommitTs          uint64            `msg:"commit-ts"`
	Query             string            `msg:"query"`
	Columns           []*ColumnInfo     `msg:"columns"`
	BlockedTables     *InfluencedTables `msg:"blocked-tables"`
	BlockedTableNames []SchemaTableName `msg:"blocked-table-names"`
	NeedDroppedTables *InfluencedTables `msg:"need-dropped-tables"`
	NeedAddedTables   []Table           `msg:"need_added_tables"`
}

// ColumnInfo is for column meta in DDL event
type ColumnInfo struct {
	Name               string `msg:"name"`
	OriginDefaultValue any    `msg:"origin_default"`
	Type               byte   `msg:"type"`
	Version            uint64 `msg:"version"`
}

// RedoColumn is for column meta
type RedoColumn struct {
	Name      string `msg:"name"`
	Type      byte   `msg:"type"`
	Charset   string `msg:"charset"`
	Collation string `msg:"collation"`
	Virtual   bool   `msg:"virtual,omitempty"`
}

// RedoColumnValue stores Column change
type RedoColumnValue struct {
	// Fields from Column and can't be marshaled directly in Column.
	Value any `msg:"column"`
	// msgp transforms empty byte slice into nil, PTAL msgp#247.
	ValueIsEmptyBytes bool   `msg:"value-is-empty-bytes"`
	Flag              uint64 `msg:"flag"`
}

//msgp:ignore RedoRowEvent
type RedoRowEvent struct {
	StartTs         uint64
	CommitTs        uint64
	PhysicalTableID int64
	TableInfo       *common.TableInfo
	Event           RowChange
	Callback        func()
	EnqueueCallback func()
}

const (
	// RedoLogTypeRow is row type of log
	RedoLogTypeRow RedoLogType = 1
	// RedoLogTypeDDL is ddl type of log
	RedoLogTypeDDL RedoLogType = 2
)

func (r *RedoRowEvent) PostFlush() {
	if r.Callback != nil {
		r.Callback()
	}
}

// PostEnqueue marks this encoded row as accepted by the redo spool.
func (r *RedoRowEvent) PostEnqueue() {
	if r.EnqueueCallback != nil {
		r.EnqueueCallback()
	}
}

func (r *RedoRowEvent) ToRedoLog() *RedoLog {
	redoRow := &RedoDMLEvent{
		Row: &DMLEventInRedoLog{
			StartTs:  r.StartTs,
			CommitTs: r.CommitTs,
		},
	}

	if r.TableInfo == nil {
		return &RedoLog{RedoRow: redoRow, Type: RedoLogTypeRow}
	}

	row := redoRow.Row
	row.Table = &common.TableName{
		Schema:      r.TableInfo.GetTargetSchemaName(),
		Table:       r.TableInfo.GetTargetTableName(),
		TableID:     r.PhysicalTableID,
		IsPartition: r.TableInfo.TableName.IsPartition,
	}
	row.SourceTable = &common.TableName{
		Schema: r.TableInfo.GetSchemaName(), Table: r.TableInfo.GetTableName(),
		TableID: r.PhysicalTableID, IsPartition: r.TableInfo.IsPartitionTable(),
	}
	row.IndexColumns, row.IndexColumnLengths, row.HandleIndex = getIndexColumns(r.TableInfo)

	columnCount := len(r.TableInfo.GetColumns())
	var columnsVal, preColumnsVal []RedoColumnValue
	switch r.Event.RowType {
	case common.RowTypeInsert:
		columnsVal = make([]RedoColumnValue, 0, columnCount)
	case common.RowTypeDelete:
		preColumnsVal = make([]RedoColumnValue, 0, columnCount)
	case common.RowTypeUpdate:
		columnsVal = make([]RedoColumnValue, 0, columnCount)
		preColumnsVal = make([]RedoColumnValue, 0, columnCount)
	}

	columns := make([]*RedoColumn, 0, columnCount)
	for i, column := range r.TableInfo.GetColumns() {
		columns = append(columns, &RedoColumn{
			Name:      column.Name.String(),
			Type:      column.GetType(),
			Charset:   column.GetCharset(),
			Collation: column.GetCollate(),
			Virtual:   column.IsVirtualGenerated(),
		})
		isHandleKey := r.TableInfo.IsHandleKey(column.ID)
		switch r.Event.RowType {
		case common.RowTypeInsert:
			columnsVal = append(columnsVal, parseColumnValue(&r.Event.Row, column, i, isHandleKey))
		case common.RowTypeDelete:
			preColumnsVal = append(preColumnsVal, parseColumnValue(&r.Event.PreRow, column, i, isHandleKey))
		case common.RowTypeUpdate:
			columnsVal = append(columnsVal, parseColumnValue(&r.Event.Row, column, i, isHandleKey))
			preColumnsVal = append(preColumnsVal, parseColumnValue(&r.Event.PreRow, column, i, isHandleKey))
		}
	}

	switch r.Event.RowType {
	case common.RowTypeInsert:
		row.Columns = columns
	case common.RowTypeDelete:
		row.PreColumns = columns
	case common.RowTypeUpdate:
		row.Columns = columns
		row.PreColumns = columns
	}

	redoRow.Columns = columnsVal
	redoRow.PreColumns = preColumnsVal

	return &RedoLog{RedoRow: redoRow, Type: RedoLogTypeRow}
}

// ToRedoLog converts ddl event to redo log
func (d *DDLEvent) ToRedoLog() *RedoLog {
	var columns []*ColumnInfo
	if d.TableInfo != nil {
		columns = make([]*ColumnInfo, 0, len(d.TableInfo.GetColumns()))
		for _, col := range d.TableInfo.GetColumns() {
			columns = append(columns, &ColumnInfo{
				Name:               col.Name.String(),
				OriginDefaultValue: col.GetOriginDefaultValue(),
				Type:               col.GetType(),
				Version:            col.Version,
			})
		}
	}

	body := &DDLEventInRedoLog{
		StartTs:           d.GetStartTs(),
		CommitTs:          d.GetCommitTs(),
		Query:             d.GetDDLQuery(),
		Columns:           columns,
		BlockedTables:     d.GetBlockedTables(),
		BlockedTableNames: d.GetBlockedTableNames(),
		NeedDroppedTables: d.GetNeedDroppedTables(),
		NeedAddedTables:   d.GetNeedAddedTables(),
	}

	redoDDL := &RedoDDLEvent{
		DDL:  body,
		Type: d.Type,
	}

	if d.TableInfo != nil {
		redoDDL.TableName.TableID = d.TableInfo.TableName.TableID
		redoDDL.TableName.IsPartition = d.TableInfo.TableName.IsPartition
	}
	redoDDL.TableName.Schema = d.GetTargetSchemaName()
	redoDDL.TableName.Table = d.GetTargetTableName()
	appendTable := func(info *common.TableInfo) {
		if info == nil {
			return
		}
		source := info.TableName
		source.TargetSchema, source.TargetTable = "", ""
		redoDDL.Tables = append(redoDDL.Tables, RedoTableName{
			Source: source,
			Target: common.TableName{
				Schema: info.GetTargetSchemaName(), Table: info.GetTargetTableName(),
				TableID: source.TableID, IsPartition: source.IsPartition,
			},
		})
	}
	appendTable(d.TableInfo)
	for _, info := range d.MultipleTableInfos {
		appendTable(info)
	}

	return &RedoLog{
		RedoDDL: redoDDL,
		Type:    RedoLogTypeDDL,
	}
}

// GetCommitTs returns commit timestamp of the log event.
func (r *RedoLog) GetCommitTs() common.Ts {
	switch r.Type {
	case RedoLogTypeRow:
		return r.RedoRow.Row.CommitTs
	case RedoLogTypeDDL:
		return r.RedoDDL.DDL.CommitTs
	default:
		log.Panic("Unexpected redo log type")
		return 0
	}
}

// IsInsert checks whether it's a insert or not.
func (r RedoDMLEvent) IsInsert() bool {
	return len(r.Row.Columns) > 0 && len(r.Row.PreColumns) == 0
}

// IsDelete checks whether it's a deletion or not.
func (r RedoDMLEvent) IsDelete() bool {
	return len(r.Row.PreColumns) > 0 && len(r.Row.Columns) == 0
}

// IsUpdate checks whether it's a update or not.
func (r RedoDMLEvent) IsUpdate() bool {
	return len(r.Row.PreColumns) > 0 && len(r.Row.Columns) > 0
}

func (r *RedoDMLEvent) ToDMLEvent() *DMLEvent {
	if len(r.Row.PreColumns) != len(r.PreColumns) || len(r.Row.Columns) != len(r.Columns) {
		log.Panic("decode redo dmlevent failed",
			zap.Any("preColumns", r.Row.PreColumns), zap.Any("preColumnsValue", r.PreColumns),
			zap.Any("columns", r.Row.Columns), zap.Any("columnsValue", r.Columns),
		)
	}
	tidbTableInfo := &model.TableInfo{
		ID:   r.Row.Table.TableID,
		Name: ast.NewCIStr(r.Row.Table.Table),
	}
	rawCols := r.Row.Columns
	rawColsValue := r.Columns
	if r.IsDelete() {
		rawCols = r.Row.PreColumns
		rawColsValue = r.PreColumns
	}
	primaryColumns := 0
	for idx, col := range rawCols {
		colInfo := &model.ColumnInfo{
			ID:     int64(idx),
			Name:   ast.NewCIStr(col.Name),
			Offset: idx,
			State:  model.StatePublic,
		}
		colInfo.SetType(col.Type)
		colInfo.SetCharset(col.Charset)
		colInfo.SetCollate(col.Collation)
		flag := common.ColumnFlagType(rawColsValue[idx].Flag)
		if flag.IsGeneratedColumn() {
			// The sink only needs to know whether this is a generated column;
			// the downstream table evaluates its original expression.
			colInfo.GeneratedExprString = "holder"
			colInfo.GeneratedStored = !col.Virtual
		}
		if flag.IsPrimaryKey() {
			primaryColumns++
			colInfo.AddFlag(mysql.PriKeyFlag)
		}
		if flag.IsUniqueKey() {
			colInfo.AddFlag(mysql.UniqueKeyFlag)
		}
		if !flag.IsNullable() {
			colInfo.AddFlag(mysql.NotNullFlag)
		}
		if flag.IsMultipleKey() {
			colInfo.AddFlag(mysql.MultipleKeyFlag)
		}
		if flag.IsUnsigned() {
			colInfo.AddFlag(mysql.UnsignedFlag)
		}
		tidbTableInfo.Columns = append(tidbTableInfo.Columns, colInfo)
	}
	for i, index := range r.Row.IndexColumns {
		indexInfo := &model.IndexInfo{
			ID:     int64(i + 1),
			Name:   ast.NewCIStr(fmt.Sprintf("index_%d", i)),
			State:  model.StatePublic,
			Unique: true,
		}
		isPrimary := r.Row.HandleIndex == 0 && primaryColumns > 0 && len(index) == primaryColumns
		for j, id := range index {
			col := tidbTableInfo.Columns[id]
			// A primary key must cover every flagged column exactly once.
			if isPrimary && (!mysql.HasPriKeyFlag(col.GetFlag()) || slices.Contains(index[:j], id)) {
				isPrimary = false
			}
			length := types.UnspecifiedLength
			if i < len(r.Row.IndexColumnLengths) && j < len(r.Row.IndexColumnLengths[i]) {
				length = r.Row.IndexColumnLengths[i][j]
			}
			indexInfo.Columns = append(indexInfo.Columns, &model.IndexColumn{
				Name:   ast.NewCIStr(rawCols[id].Name),
				Offset: id,
				Length: length,
			})
		}
		indexInfo.Primary = isPrimary
		// Redo stores all unique indexes for conflict detection, but omits
		// their predicates and DDL states. Only a primary key or the verified
		// source handle can be used to locate a row during replay.
		if !isPrimary && i+1 != r.Row.HandleIndex {
			indexInfo.State = model.StateNone
		}
		tidbTableInfo.Indices = append(tidbTableInfo.Indices, indexInfo)
	}
	event := &DMLEvent{
		TableInfo:       common.NewTableInfo4Decoder(r.Row.Table.Schema, tidbTableInfo),
		CommitTs:        r.Row.CommitTs,
		StartTs:         r.Row.StartTs,
		Length:          1,
		PhysicalTableID: r.Row.Table.TableID,
	}

	chk := chunk.NewChunkFromPoolWithCapacity(event.TableInfo.GetFieldSlice(), chunk.InitialCapacity)
	event.AddPostFlushFunc(func() {
		chk.Destroy(chunk.InitialCapacity, event.TableInfo.GetFieldSlice())
	})
	columns := event.TableInfo.GetColumns()
	if r.IsDelete() {
		collectAllColumnsValue(r.PreColumns, columns, chk)
		event.RowTypes = append(event.RowTypes, common.RowTypeDelete)
	} else if r.IsUpdate() {
		collectAllColumnsValue(r.PreColumns, columns, chk)
		collectAllColumnsValue(r.Columns, columns, chk)
		// FIXME: exclude columns with same value
		event.RowTypes = append(event.RowTypes, common.RowTypeUpdate, common.RowTypeUpdate)
	} else if r.IsInsert() {
		collectAllColumnsValue(r.Columns, columns, chk)
		event.RowTypes = append(event.RowTypes, common.RowTypeInsert)
	} else {
		log.Panic("unknown event type for the DML event")
	}
	event.Rows = chk
	return event
}

func (r *RedoDDLEvent) ToDDLEvent() *DDLEvent {
	blockedTables := r.DDL.BlockedTables
	blockedTableNames := r.DDL.BlockedTableNames
	schemaName := r.TableName.GetSchema()
	tableName := r.TableName.GetTable()
	if blockedTables == nil {
		blockedTables = &InfluencedTables{InfluenceType: InfluenceTypeNormal}
		if len(blockedTableNames) == 0 {
			blockedTableNames = []SchemaTableName{{SchemaName: schemaName, TableName: tableName}}
		}
	}
	columns := make([]*model.ColumnInfo, 0, len(r.DDL.Columns))
	for _, col := range r.DDL.Columns {
		colInfo := &model.ColumnInfo{
			Name:    ast.NewCIStr(col.Name),
			State:   model.StatePublic,
			Version: col.Version,
		}
		colInfo.SetType(col.Type)
		if err := colInfo.SetOriginDefaultValue(col.OriginDefaultValue); err != nil {
			log.Panic("set origin default value failed",
				zap.String("column", col.Name),
				zap.Any("originDefaultValue", col.OriginDefaultValue),
				zap.Error(err))
		}
		columns = append(columns, colInfo)
	}
	tableInfo := common.WrapTableInfo(schemaName, &model.TableInfo{
		ID:      r.TableName.TableID,
		Name:    ast.NewCIStr(tableName),
		Columns: columns,
	})
	tableInfo.TableName.IsPartition = r.TableName.IsPartition
	return &DDLEvent{
		TableInfo:         tableInfo,
		Query:             r.DDL.Query,
		Type:              r.Type,
		SchemaName:        schemaName,
		TableName:         tableName,
		FinishedTs:        r.DDL.CommitTs,
		StartTs:           r.DDL.StartTs,
		BlockedTables:     blockedTables,
		BlockedTableNames: blockedTableNames,
		NeedDroppedTables: r.DDL.NeedDroppedTables,
		NeedAddedTables:   r.DDL.NeedAddedTables,
	}
}

func (r *RedoDDLEvent) SetTableSchemaStore(tableSchemaStore *TableSchemaStore) {
	if r.DDL.BlockedTables != nil && r.DDL.BlockedTables.InfluenceType != InfluenceTypeNormal {
		r.TableSchemaStore = tableSchemaStore
	}
}

func parseColumnValue(row *chunk.Row, colInfo *model.ColumnInfo, i int, isHandleKey bool) RedoColumnValue {
	v := common.ExtractColVal(row, colInfo, i)
	switch colInfo.GetType() {
	case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
		mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
		if v != nil {
			v = row.GetBytes(i)
		}
	}
	rrv := RedoColumnValue{Value: v}
	switch t := rrv.Value.(type) {
	case []byte:
		rrv.ValueIsEmptyBytes = len(t) == 0
	}
	// FIXME: Use tidb column flag
	rrv.Flag = convertFlag(colInfo, isHandleKey)
	return rrv
}

// For compatibility
func convertFlag(colInfo *model.ColumnInfo, isHandleKey bool) uint64 {
	var flag common.ColumnFlagType
	if isHandleKey {
		flag.SetIsHandleKey()
	}
	if colInfo.GetCharset() == "binary" {
		flag.SetIsBinary()
	}
	if colInfo.IsGenerated() {
		flag.SetIsGeneratedColumn()
	}
	if mysql.HasPriKeyFlag(colInfo.GetFlag()) {
		flag.SetIsPrimaryKey()
	}
	if mysql.HasUniKeyFlag(colInfo.GetFlag()) {
		flag.SetIsUniqueKey()
	}
	if !mysql.HasNotNullFlag(colInfo.GetFlag()) {
		flag.SetIsNullable()
	}
	if mysql.HasMultipleKeyFlag(colInfo.GetFlag()) {
		flag.SetIsMultipleKey()
	}
	if mysql.HasUnsignedFlag(colInfo.GetFlag()) {
		flag.SetIsUnsigned()
	}
	return uint64(flag)
}

func getIndexColumns(tableInfo *common.TableInfo) (indexColumns, indexLengths [][]int, handleIndex int) {
	pkIndex := tableInfo.GetPKIndex()
	handle := tableInfo.GetOrderedHandleKeyColumnIDs()
	if len(pkIndex) == 0 {
		// Column flags may still include a primary key being dropped.
		handleIndex = -1
	}
	if tableInfo.PKIsHandle() || (len(pkIndex) == 1 && pkIndex[0] == model.ExtraHandleID) {
		indexColumns = append(indexColumns, []int{tableInfo.MustGetColumnOffsetByID(pkIndex[0])})
		indexLengths = append(indexLengths, []int{types.UnspecifiedLength})
	}
	hasPrefix := false
	for _, index := range tableInfo.GetIndices() {
		if (!index.Primary && !index.Unique) || (index.Primary && tableInfo.PKIsHandle()) {
			continue
		}
		offsets := make([]int, 0, len(index.Columns))
		lengths := make([]int, 0, len(index.Columns))
		isHandle := len(pkIndex) == 0 && len(handle) > 0 && len(handle) == len(index.Columns) &&
			index.State == model.StatePublic && !index.HasCondition()
		for i, column := range index.Columns {
			if isHandle && tableInfo.GetColumns()[column.Offset].ID != handle[i] {
				isHandle = false
			}
			offsets = append(offsets, column.Offset)
			lengths = append(lengths, column.Length)
			hasPrefix = hasPrefix || column.Length > 0
		}
		indexColumns = append(indexColumns, offsets)
		indexLengths = append(indexLengths, lengths)
		if isHandle {
			handleIndex = len(indexColumns)
		}
	}
	if !hasPrefix {
		indexLengths = nil
	}
	return indexColumns, indexLengths, handleIndex
}

func collectAllColumnsValue(data []RedoColumnValue, columns []*model.ColumnInfo, chk *chunk.Chunk) {
	for idx := range data {
		appendCol2Chunk(idx, data[idx].Value, columns[idx].FieldType, chk)
	}
}

func appendCol2Chunk(idx int, raw any, ft types.FieldType, chk *chunk.Chunk) {
	if raw == nil {
		chk.AppendNull(idx)
		return
	}
	// FIXME: when the value is less than 127, uint64 will be encode into int64.
	// see https://github.com/tinylib/msgp/issues/427
	var val uint64
	switch v := raw.(type) {
	case uint64:
		val = v
	case int64:
		val = uint64(v)
	}
	switch ft.GetType() {
	case mysql.TypeLonglong, mysql.TypeLong, mysql.TypeInt24, mysql.TypeShort, mysql.TypeTiny:
		if mysql.HasUnsignedFlag(ft.GetFlag()) {
			chk.AppendUint64(idx, val)
			return
		}
		chk.AppendInt64(idx, int64(val))
	case mysql.TypeYear:
		chk.AppendInt64(idx, int64(val))
	case mysql.TypeFloat:
		chk.AppendFloat32(idx, raw.(float32))
	case mysql.TypeDouble:
		chk.AppendFloat64(idx, raw.(float64))
	case mysql.TypeVarString, mysql.TypeVarchar, mysql.TypeString,
		mysql.TypeBlob, mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		chk.AppendBytes(idx, raw.([]byte))
	case mysql.TypeNewDecimal:
		chk.AppendMyDecimal(idx, types.NewDecFromStringForTest(raw.(string)))
	case mysql.TypeDate, mysql.TypeDatetime, mysql.TypeTimestamp:
		val, err := types.ParseTime(types.DefaultStmtNoWarningContext, raw.(string), ft.GetType(), types.MaxFsp)
		if err != nil {
			log.Panic("invalid column value for data time", zap.String("raw", util.RedactAny(raw)), zap.Error(err))
		}
		chk.AppendTime(idx, val)
	case mysql.TypeDuration:
		val, _, err := types.ParseDuration(types.DefaultStmtNoWarningContext, raw.(string), types.MaxFsp)
		if err != nil {
			log.Panic("invalid column value for duration", zap.String("raw", util.RedactAny(raw)), zap.Error(err))
		}
		chk.AppendDuration(idx, val)
	case mysql.TypeEnum:
		chk.AppendEnum(idx, types.Enum{Value: val})
	case mysql.TypeSet:

		chk.AppendSet(idx, types.Set{Value: val})
	case mysql.TypeBit:
		value := types.NewBinaryLiteralFromUint(val, -1)
		chk.AppendBytes(idx, value)
	case mysql.TypeJSON:
		result, err := types.ParseBinaryJSONFromString(raw.(string))
		if err != nil {
			log.Panic("invalid column value for json", zap.String("raw", util.RedactAny(raw)), zap.Error(err))
		}
		chk.AppendJSON(idx, result)
	case mysql.TypeTiDBVectorFloat32:
		result, err := types.ParseVectorFloat32(raw.(string))
		if err != nil {
			log.Panic("cannot parse vector32 value from string", zap.String("raw", util.RedactAny(raw)), zap.Error(err))
		}
		chk.AppendVectorFloat32(idx, result)
	default:
		log.Panic("unknown column type", zap.Any("type", ft.GetType()), zap.String("raw", util.RedactAny(raw)))
	}
}
