// Copyright 2026 PingCAP, Inc.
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
	"testing"

	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestRedoDMLEventPreservesStoredGeneratedColumn(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()
	helper.DDL2Job("create table test.redo_generated(id int primary key, g int as (id + 1) stored, v int)")
	const insertSQL = "insert into test.redo_generated(id, v) values (1, 10)"

	for _, tc := range []struct {
		sql     string
		rowType commonType.RowType
		value   int64
	}{
		{insertSQL, commonType.RowTypeInsert, 10},
		{"update test.redo_generated set v = 20 where id = 1", commonType.RowTypeUpdate, 20},
		{"delete from test.redo_generated where id = 1", commonType.RowTypeDelete, 10},
	} {
		helper.Tk().MustExec("delete from test.redo_generated")
		var dml *DMLEvent
		switch tc.rowType {
		case commonType.RowTypeInsert:
			dml = helper.DML2Event("test", "redo_generated", insertSQL)
		case commonType.RowTypeUpdate:
			dml, _ = helper.DML2UpdateEvent("test", "redo_generated", insertSQL, tc.sql)
		case commonType.RowTypeDelete:
			dml = helper.DML2DeleteEvent("test", "redo_generated", insertSQL, tc.sql)
		}
		row, ok := dml.GetNextRow()
		require.True(t, ok)
		redoLog := (&RedoRowEvent{
			StartTs: dml.StartTs, CommitTs: dml.CommitTs,
			PhysicalTableID: dml.PhysicalTableID, TableInfo: dml.TableInfo, Event: row,
		}).ToRedoLog()
		data, err := redoLog.MarshalMsg(nil)
		require.NoError(t, err)
		var decoded RedoLog
		_, err = decoded.UnmarshalMsg(data)
		require.NoError(t, err)
		restored := decoded.RedoRow.ToDMLEvent()
		defer restored.PostFlush()

		generated := restored.TableInfo.GetColumns()[1]
		require.True(t, generated.IsGenerated(), tc.sql)
		require.True(t, generated.GeneratedStored)
		require.True(t, commonType.IsColCDCVisible(generated))
		for _, sql := range []string{
			restored.TableInfo.GetPreInsertSQL(),
			restored.TableInfo.GetPreReplaceSQL(),
			restored.TableInfo.GetPreUpdateSQL(),
		} {
			require.NotContains(t, sql, "`g`")
			require.Contains(t, sql, "`v`")
		}
		restoredRow, ok := restored.GetNextRow()
		require.True(t, ok)
		require.Equal(t, tc.rowType, restoredRow.RowType)
		values := restoredRow.Row
		if tc.rowType == commonType.RowTypeDelete {
			values = restoredRow.PreRow
		}
		require.Equal(t, int64(2), values.GetInt64(1))
		require.Equal(t, tc.value, values.GetInt64(2))
		if tc.rowType == commonType.RowTypeInsert {
			helper.Tk().MustExec("delete from test.redo_generated")
			helper.Tk().MustExec(restored.TableInfo.GetPreInsertSQL(), int64(1), tc.value)
			helper.Tk().MustQuery("select id, g, v from test.redo_generated").Check(testkit.Rows("1 2 10"))
		}
	}
}

func TestRedoUsesRoutedTableNames(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(id int primary key, name varchar(32), unique key uk_name(name(4)))`)
	require.NotNil(t, job)

	sourceTableInfo := helper.GetTableInfo(job)
	routedTableInfo := sourceTableInfo.CloneWithRouting("target_db", "target_table")

	redoDDLEvent := (&DDLEvent{
		Query:            "ALTER TABLE `target_db`.`target_table` ADD COLUMN age INT",
		Type:             byte(model.ActionAddColumn),
		SchemaName:       "test",
		TableName:        "t",
		targetSchemaName: "target_db",
		targetTableName:  "target_table",
		TableInfo:        routedTableInfo,
		FinishedTs:       200,
		StartTs:          100,
	}).ToRedoLog().RedoDDL

	require.Equal(t, "target_db", redoDDLEvent.TableName.Schema)
	require.Equal(t, "target_table", redoDDLEvent.TableName.Table)
	require.Empty(t, redoDDLEvent.TableName.TargetSchema)
	require.Empty(t, redoDDLEvent.TableName.TargetTable)

	ddlEvent := redoDDLEvent.ToDDLEvent()
	require.Equal(t, "target_db", ddlEvent.SchemaName)
	require.Equal(t, "target_table", ddlEvent.TableName)
	require.Empty(t, ddlEvent.targetSchemaName)
	require.Empty(t, ddlEvent.targetTableName)
	require.Equal(t, "target_db", ddlEvent.GetTargetSchemaName())
	require.Equal(t, "target_table", ddlEvent.GetTargetTableName())
	require.Equal(t, "target_db", ddlEvent.TableInfo.GetSchemaName())
	require.Equal(t, "target_table", ddlEvent.TableInfo.GetTableName())
	require.Empty(t, ddlEvent.TableInfo.TableName.TargetSchema)
	require.Empty(t, ddlEvent.TableInfo.TableName.TargetTable)
	require.Equal(t, "target_db", ddlEvent.TableInfo.GetTargetSchemaName())
	require.Equal(t, "target_table", ddlEvent.TableInfo.GetTargetTableName())
	require.Equal(t, []SchemaTableName{{
		SchemaName: "target_db",
		TableName:  "target_table",
	}}, ddlEvent.BlockedTableNames)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t values (1, 'alice')`)
	dmlEvent.TableInfo = routedTableInfo

	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)

	redoRow := (&RedoRowEvent{
		StartTs:         dmlEvent.StartTs,
		CommitTs:        dmlEvent.CommitTs,
		PhysicalTableID: dmlEvent.PhysicalTableID,
		TableInfo:       routedTableInfo,
		Event:           row,
	}).ToRedoLog().RedoRow

	require.Equal(t, "target_db", redoRow.Row.Table.Schema)
	require.Equal(t, "target_table", redoRow.Row.Table.Table)
	require.Empty(t, redoRow.Row.Table.TargetSchema)
	require.Empty(t, redoRow.Row.Table.TargetTable)
	require.NotNil(t, redoRow.Row.SourceTable)
	require.Equal(t, "test", redoRow.Row.SourceTable.Schema)
	require.Equal(t, "t", redoRow.Row.SourceTable.Table)
	require.Equal(t, [][]int{{types.UnspecifiedLength}, {4}}, redoRow.Row.IndexColumnLengths)
	data, err := redoRow.MarshalMsg(nil)
	require.NoError(t, err)
	var restored RedoDMLEvent
	_, err = restored.UnmarshalMsg(data)
	require.NoError(t, err)
	require.Equal(t, redoRow.Row.SourceTable, restored.Row.SourceTable)
	require.Equal(t, redoRow.Row.IndexColumnLengths, restored.Row.IndexColumnLengths)

	decoded := redoRow.ToDMLEvent()
	require.Equal(t, "target_db", decoded.TableInfo.GetSchemaName())
	require.Equal(t, "target_table", decoded.TableInfo.GetTableName())
	require.Equal(t, "target_db", decoded.TableInfo.GetTargetSchemaName())
	require.Equal(t, "target_table", decoded.TableInfo.GetTargetTableName())
}

// TestRedoDDLEventToRedoLogWithoutRouting verifies that a DDL event with a
// non-routed TableInfo writes the source schema/table names into the redo log.
func TestRedoDDLEventToRedoLogWithoutRouting(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(id int primary key, name varchar(32))`)
	require.NotNil(t, job)
	sourceTableInfo := helper.GetTableInfo(job)

	redoDDL := (&DDLEvent{
		Query:      "ALTER TABLE `test`.`t` ADD COLUMN age INT",
		Type:       byte(model.ActionAddColumn),
		SchemaName: "test",
		TableName:  "t",
		TableInfo:  sourceTableInfo,
		FinishedTs: 200,
		StartTs:    100,
	}).ToRedoLog().RedoDDL

	require.Equal(t, "test", redoDDL.TableName.Schema)
	require.Equal(t, "t", redoDDL.TableName.Table)
	require.Equal(t, sourceTableInfo.TableName.TableID, redoDDL.TableName.TableID)
	require.False(t, redoDDL.TableName.IsPartition)

	// Round-trip through ToDDLEvent must preserve the names.
	roundTrip := redoDDL.ToDDLEvent()
	require.Equal(t, "test", roundTrip.SchemaName)
	require.Equal(t, "t", roundTrip.TableName)
	require.Equal(t, "test", roundTrip.GetTargetSchemaName())
	require.Equal(t, "t", roundTrip.GetTargetTableName())
}

func TestRedoDDLEventRoundTripPreservesColumnMetadata(t *testing.T) {
	originalTableInfo := commonType.NewTableInfo4Decoder("test", &model.TableInfo{
		ID:   1001,
		Name: ast.NewCIStr("t_redo"),
		Columns: []*model.ColumnInfo{
			newRedoDDLTestColumn(t, 1, "id", mysql.TypeLonglong, nil, model.CurrLatestColumnInfoVersion),
			newRedoDDLTestColumn(t, 2, "status", mysql.TypeVarchar, "ready", model.CurrLatestColumnInfoVersion),
			newRedoDDLTestColumn(t, 3, "created_at", mysql.TypeTimestamp, "2024-01-02 03:04:05", model.ColumnInfoVersion0),
			newRedoDDLTestColumn(t, 4, "flags", mysql.TypeBit, "1", model.CurrLatestColumnInfoVersion),
		},
	})
	originalTableInfo.TableName.IsPartition = true

	ddlEvent := &DDLEvent{
		Type:              byte(model.ActionCreateTable),
		Query:             "create table test.t_redo(id bigint, status varchar(16) default 'ready')",
		SchemaName:        "test",
		TableName:         "t_redo",
		TableInfo:         originalTableInfo,
		StartTs:           11,
		FinishedTs:        22,
		BlockedTableNames: []SchemaTableName{{SchemaName: "test", TableName: "t_redo"}},
	}

	redoLog := ddlEvent.ToRedoLog()
	data, err := redoLog.MarshalMsg(nil)
	require.NoError(t, err)

	var decoded RedoLog
	left, err := decoded.UnmarshalMsg(data)
	require.NoError(t, err)
	require.Empty(t, left)

	roundTrip := decoded.RedoDDL.ToDDLEvent()
	require.Equal(t, ddlEvent.Query, roundTrip.Query)
	require.Equal(t, ddlEvent.StartTs, roundTrip.StartTs)
	require.Equal(t, ddlEvent.FinishedTs, roundTrip.FinishedTs)
	require.Equal(t, ddlEvent.BlockedTableNames, roundTrip.BlockedTableNames)
	require.Equal(t, originalTableInfo.TableName, roundTrip.TableInfo.TableName)

	originalColumns := originalTableInfo.GetColumns()
	roundTripColumns := roundTrip.TableInfo.GetColumns()
	require.Len(t, roundTripColumns, len(originalColumns))
	for i, originalColumn := range originalColumns {
		roundTripColumn := roundTripColumns[i]
		require.Equal(t, originalColumn.Name.O, roundTripColumn.Name.O)
		require.Equal(t, originalColumn.GetType(), roundTripColumn.GetType())
		require.Equal(t, originalColumn.GetOriginDefaultValue(), roundTripColumn.GetOriginDefaultValue())
		require.Equal(t, originalColumn.Version, roundTripColumn.Version)
	}
}

func TestDDLEventToRedoLogHandlesNilTableInfo(t *testing.T) {
	ddlEvent := &DDLEvent{
		Type:             byte(model.ActionCreateSchema),
		SchemaName:       "source_db",
		targetSchemaName: "target_db",
		Query:            "create database target_db",
		StartTs:          33,
		FinishedTs:       44,
	}

	require.NotPanics(t, func() {
		redoLog := ddlEvent.ToRedoLog()
		require.Equal(t, ddlEvent.Query, redoLog.RedoDDL.DDL.Query)
		require.Equal(t, ddlEvent.StartTs, redoLog.RedoDDL.DDL.StartTs)
		require.Equal(t, ddlEvent.FinishedTs, redoLog.RedoDDL.DDL.CommitTs)
		require.Nil(t, redoLog.RedoDDL.DDL.Columns)
		require.Equal(t, "target_db", redoLog.RedoDDL.TableName.Schema)
		require.Empty(t, redoLog.RedoDDL.TableName.Table)

		roundTrip := redoLog.RedoDDL.ToDDLEvent()
		require.Equal(t, "target_db", roundTrip.SchemaName)
		require.Equal(t, "target_db", roundTrip.GetTargetSchemaName())
		require.Equal(t, []SchemaTableName{{
			SchemaName: "target_db",
			TableName:  "",
		}}, roundTrip.BlockedTableNames)
	})
}

func TestDDLEventToRedoLogHandlesUninitializedTableInfo(t *testing.T) {
	ddlEvent := &DDLEvent{
		Type:       byte(model.ActionAddColumn),
		Query:      "alter table test_redo.t add column c int",
		StartTs:    55,
		FinishedTs: 66,
		TableInfo:  &commonType.TableInfo{},
	}

	redoLog := ddlEvent.ToRedoLog()
	require.Equal(t, ddlEvent.Query, redoLog.RedoDDL.DDL.Query)
	require.Equal(t, ddlEvent.StartTs, redoLog.RedoDDL.DDL.StartTs)
	require.Equal(t, ddlEvent.FinishedTs, redoLog.RedoDDL.DDL.CommitTs)
	require.Empty(t, redoLog.RedoDDL.DDL.Columns)
	// TableName falls back to event SchemaName/TableName via GetTargetSchemaName/GetTargetTableName,
	// both of which are empty for an uninitialized TableInfo without explicit names.
	require.Empty(t, redoLog.RedoDDL.TableName.Schema)
	require.Empty(t, redoLog.RedoDDL.TableName.Table)
	require.Equal(t, int64(0), redoLog.RedoDDL.TableName.TableID)
	require.False(t, redoLog.RedoDDL.TableName.IsPartition)
}

// TestRedoRowEventToRedoLogHandlesNilTableInfo verifies that a DML redo event
// with nil TableInfo does not panic and produces a minimal redo log.
func TestRedoRowEventToRedoLogHandlesNilTableInfo(t *testing.T) {
	redoRow := (&RedoRowEvent{
		StartTs:  100,
		CommitTs: 200,
	}).ToRedoLog().RedoRow

	require.NotNil(t, redoRow)
	require.NotNil(t, redoRow.Row)
	require.Equal(t, uint64(100), redoRow.Row.StartTs)
	require.Equal(t, uint64(200), redoRow.Row.CommitTs)
	require.Nil(t, redoRow.Row.Table)
	require.Nil(t, redoRow.Row.Columns)
	require.Nil(t, redoRow.Row.PreColumns)
	require.Nil(t, redoRow.Row.IndexColumns)
	require.Nil(t, redoRow.Columns)
	require.Nil(t, redoRow.PreColumns)
}

// TestRedoRowEventToRedoLogWithoutRouting verifies that a DML event with a
// non-routed TableInfo writes the source schema/table names into the redo log.
func TestRedoRowEventToRedoLogWithoutRouting(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job(`create table test.t(id int primary key, name varchar(32), age int)`)
	require.NotNil(t, job)
	sourceTableInfo := helper.GetTableInfo(job)

	dmlEvent := helper.DML2Event("test", "t", `insert into test.t values (1, 'alice', 25)`)
	dmlEvent.TableInfo = sourceTableInfo

	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)

	redoRow := (&RedoRowEvent{
		StartTs:         dmlEvent.StartTs,
		CommitTs:        dmlEvent.CommitTs,
		PhysicalTableID: dmlEvent.PhysicalTableID,
		TableInfo:       sourceTableInfo,
		Event:           row,
	}).ToRedoLog().RedoRow

	require.Equal(t, "test", redoRow.Row.Table.Schema)
	require.Equal(t, "t", redoRow.Row.Table.Table)
	require.Equal(t, sourceTableInfo.TableName.TableID, redoRow.Row.Table.TableID)
	require.False(t, redoRow.Row.Table.IsPartition)
	require.Empty(t, redoRow.Row.Table.TargetSchema)
	require.Empty(t, redoRow.Row.Table.TargetTable)

	// Round-trip through ToDMLEvent must preserve the names.
	decoded := redoRow.ToDMLEvent()
	require.Equal(t, "test", decoded.TableInfo.GetSchemaName())
	require.Equal(t, "t", decoded.TableInfo.GetTableName())
	require.Equal(t, "test", decoded.TableInfo.GetTargetSchemaName())
	require.Equal(t, "t", decoded.TableInfo.GetTargetTableName())
}

func newRedoDDLTestColumn(
	t *testing.T,
	id int64,
	name string,
	tp byte,
	originDefaultValue any,
	version uint64,
) *model.ColumnInfo {
	t.Helper()

	fieldType := types.NewFieldType(tp)
	column := &model.ColumnInfo{
		ID:        id,
		Offset:    int(id - 1),
		Name:      ast.NewCIStr(name),
		State:     model.StatePublic,
		FieldType: *fieldType,
		Version:   version,
	}
	require.NoError(t, column.SetOriginDefaultValue(originDefaultValue))
	return column
}

func TestRedoRowEventPreservesIndexAndGeneratedColumnMetadata(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()
	helper.DDL2Job(`create table test.t(
		id int primary key,
		gv int as (length(u)) virtual,
		u varchar(32) not null,
		gs int as (length(u)) stored,
		v int not null,
		unique key uk_prefix(u(4), v), unique key uk_virtual(gv), unique key uk_stored(gs))`)
	for _, rowType := range []string{"insert", "update", "delete"} {
		t.Run(rowType, func(t *testing.T) {
			helper.Tk().MustExec("delete from test.t")
			insert := "insert into test.t(id, u, v) values (1, 'abcd-a', 7)"
			var event *DMLEvent
			switch rowType {
			case "insert":
				event = helper.DML2Event("test", "t", insert)
			case "update":
				event, _ = helper.DML2UpdateEvent("test", "t", insert, "update test.t set u = 'abcd-ab' where id = 1")
			case "delete":
				event = helper.DML2DeleteEvent("test", "t", insert, "delete from test.t where id = 1")
			}
			row, ok := event.GetNextRow()
			require.True(t, ok)
			redo := (&RedoRowEvent{TableInfo: event.TableInfo, PhysicalTableID: event.PhysicalTableID, Event: row}).ToRedoLog()
			data, err := redo.MarshalMsg(nil)
			require.NoError(t, err)
			var decoded RedoLog
			remaining, err := decoded.UnmarshalMsg(data)
			require.NoError(t, err)
			require.Empty(t, remaining)
			replayed := decoded.RedoRow.ToDMLEvent()
			defer replayed.PostFlush()
			columns := replayed.TableInfo.GetColumns()
			require.Len(t, columns, 5)
			require.True(t, columns[1].IsVirtualGenerated())
			require.True(t, columns[3].IsGenerated())
			require.True(t, columns[3].GeneratedStored)
			require.Equal(t, "u", columns[2].Name.O)
			indices := replayed.TableInfo.GetIndices()
			require.Len(t, indices, 4)
			require.True(t, indices[0].Primary)
			require.True(t, indices[1].Unique)
			require.False(t, indices[1].Primary)
			require.Equal(t, 2, indices[1].Columns[0].Offset)
			require.Equal(t, 4, indices[1].Columns[0].Length)
			require.Equal(t, types.UnspecifiedLength, indices[1].Columns[1].Length)
			require.Equal(t, 1, indices[2].Columns[0].Offset)
			replayedRow, ok := replayed.GetNextRow()
			require.True(t, ok)
			require.Equal(t, row.RowType, replayedRow.RowType)
			if !row.Row.IsEmpty() {
				require.Equal(t, row.Row.GetString(2), replayedRow.Row.GetString(2))
				require.Equal(t, row.Row.GetInt64(3), replayedRow.Row.GetInt64(3))
			}
			if !row.PreRow.IsEmpty() {
				require.Equal(t, row.PreRow.GetString(2), replayedRow.PreRow.GetString(2))
				require.Equal(t, row.PreRow.GetInt64(3), replayedRow.PreRow.GetInt64(3))
			}
		})
	}
}

func TestRedoDoesNotReviveDroppingPrimaryKey(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()
	helper.DDL2Job("create table test.t(a int primary key nonclustered, x int not null)")
	event := helper.DML2Event("test", "t", "insert into test.t values (1, 10)")
	row, ok := event.GetNextRow()
	require.True(t, ok)
	source := event.TableInfo.ToTiDBTableInfo().Clone()
	source.Indices[0].State = model.StateDeleteOnly
	info := commonType.WrapTableInfo("test", source)
	require.Empty(t, info.GetOrderedHandleKeyColumnIDs())
	redo := (&RedoRowEvent{TableInfo: info, PhysicalTableID: event.PhysicalTableID, Event: row}).ToRedoLog()
	data, err := redo.MarshalMsg(nil)
	require.NoError(t, err)
	var decoded RedoLog
	_, err = decoded.UnmarshalMsg(data)
	require.NoError(t, err)
	replayed := decoded.RedoRow.ToDMLEvent()
	defer replayed.PostFlush()
	require.Empty(t, replayed.TableInfo.GetOrderedHandleKeyColumnIDs())
	require.Empty(t, replayed.TableInfo.GetPrimaryKeyColumnNames())
}

func TestRedoLegacyRequiresCompletePrimaryKey(t *testing.T) {
	var primary commonType.ColumnFlagType
	primary.SetIsPrimaryKey()
	redo := &RedoDMLEvent{
		Row: &DMLEventInRedoLog{
			Table:        &commonType.TableName{Schema: "test", Table: "t", TableID: 1},
			Columns:      []*RedoColumn{{Name: "a", Type: mysql.TypeLong}, {Name: "b", Type: mysql.TypeLong}},
			IndexColumns: [][]int{{0}, {0, 0}, {0, 1}},
		},
		Columns: []RedoColumnValue{{Value: int64(1), Flag: uint64(primary)}, {Value: int64(2), Flag: uint64(primary)}},
	}
	event := redo.ToDMLEvent()
	defer event.PostFlush()
	require.Equal(t, []string{"a", "b"}, event.TableInfo.GetPrimaryKeyColumnNames())
	require.Equal(t, []int64{0, 1}, event.TableInfo.GetOrderedHandleKeyColumnIDs())
}

func TestRedoRowEventLegacyGeneratedColumn(t *testing.T) {
	var primary, generated commonType.ColumnFlagType
	primary.SetIsPrimaryKey()
	generated.SetIsGeneratedColumn()
	// Old logs contain only visible columns and omit the new metadata fields.
	redo := &RedoDMLEvent{
		Row: &DMLEventInRedoLog{
			Table:        &commonType.TableName{Schema: "test", Table: "t", TableID: 1},
			Columns:      []*RedoColumn{{Name: "id", Type: mysql.TypeLong}, {Name: "g", Type: mysql.TypeLong}},
			IndexColumns: [][]int{{0}},
		},
		Columns: []RedoColumnValue{{Value: int64(1), Flag: uint64(primary)}, {Value: int64(2), Flag: uint64(generated)}},
	}
	data, err := redo.MarshalMsg(nil)
	require.NoError(t, err)
	var decoded RedoDMLEvent
	_, err = decoded.UnmarshalMsg(data)
	require.NoError(t, err)
	event := decoded.ToDMLEvent()
	defer event.PostFlush()
	require.True(t, event.TableInfo.GetColumns()[1].IsGenerated())
	require.True(t, event.TableInfo.GetColumns()[1].GeneratedStored)
	require.Equal(t, types.UnspecifiedLength, event.TableInfo.GetIndices()[0].Columns[0].Length)
}
