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

package mysql

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/sqlmodel"
	tidbmodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	tidbmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	tfilter "github.com/pingcap/tidb/pkg/util/table-filter"
	"github.com/stretchr/testify/require"
)

// TestShouldGenBatchSQL tests the shouldGenBatchSQL function
func TestShouldGenBatchSQL(t *testing.T) {
	t.Parallel()

	buildTableInfo := func(tableName string, pkIsHandle bool) *common.TableInfo {
		idFieldType := types.NewFieldType(tidbmysql.TypeLong)
		nameFieldType := types.NewFieldType(tidbmysql.TypeVarchar)
		if pkIsHandle {
			idFieldType.AddFlag(tidbmysql.PriKeyFlag)
			idFieldType.AddFlag(tidbmysql.NotNullFlag)
		}
		ti := &tidbmodel.TableInfo{
			ID:         100,
			Name:       ast.NewCIStr(tableName),
			PKIsHandle: pkIsHandle,
			Columns: []*tidbmodel.ColumnInfo{
				{
					ID:        1,
					Name:      ast.NewCIStr("id"),
					Offset:    0,
					FieldType: *idFieldType,
					State:     tidbmodel.StatePublic,
				},
				{
					ID:        2,
					Name:      ast.NewCIStr("name"),
					Offset:    1,
					FieldType: *nameFieldType,
					State:     tidbmodel.StatePublic,
				},
			},
		}
		info := common.NewTableInfo4Decoder("test", ti)
		require.NotNil(t, info)
		return info
	}

	pkTableInfo := buildTableInfo("t_with_pk", true)
	noPKTableInfo := buildTableInfo("t_no_pk", false)

	buildTableInfoWithVirtualGeneratedHandleKey := func(tableName string) *common.TableInfo {
		aFieldType := types.NewFieldType(tidbmysql.TypeLong)
		aFieldType.AddFlag(tidbmysql.NotNullFlag)
		bFieldType := types.NewFieldType(tidbmysql.TypeLong)
		bFieldType.AddFlag(tidbmysql.NotNullFlag)
		cFieldType := types.NewFieldType(tidbmysql.TypeLong)
		cFieldType.AddFlag(tidbmysql.NotNullFlag)

		ti := &tidbmodel.TableInfo{
			ID:   101,
			Name: ast.NewCIStr(tableName),
			Columns: []*tidbmodel.ColumnInfo{
				{
					ID:        1,
					Name:      ast.NewCIStr("a"),
					Offset:    0,
					FieldType: *aFieldType,
					State:     tidbmodel.StatePublic,
				},
				{
					ID:                  2,
					Name:                ast.NewCIStr("b"),
					Offset:              1,
					FieldType:           *bFieldType,
					State:               tidbmodel.StatePublic,
					GeneratedExprString: "a + c",
					GeneratedStored:     false,
				},
				{
					ID:        3,
					Name:      ast.NewCIStr("c"),
					Offset:    2,
					FieldType: *cFieldType,
					State:     tidbmodel.StatePublic,
				},
			},
			Indices: []*tidbmodel.IndexInfo{
				{
					ID:     1,
					Name:   ast.NewCIStr("idx1"),
					Unique: true,
					State:  tidbmodel.StatePublic,
					Columns: []*tidbmodel.IndexColumn{
						{
							Name:   ast.NewCIStr("b"),
							Offset: 1,
							Length: types.UnspecifiedLength,
						},
						{
							Name:   ast.NewCIStr("c"),
							Offset: 2,
							Length: types.UnspecifiedLength,
						},
					},
				},
			},
		}
		info := common.NewTableInfo4Decoder("test", ti)
		require.NotNil(t, info)
		return info
	}
	virtualHandleKeyTableInfo := buildTableInfoWithVirtualGeneratedHandleKey("t_virtual_uk")

	tests := []struct {
		name         string
		tableInfo    *common.TableInfo
		events       []*commonEvent.DMLEvent
		adjustWriter func(w *Writer)
		want         bool
	}{
		{
			name:      "table without primary key should not use batch SQL",
			tableInfo: noPKTableInfo,
			events:    []*commonEvent.DMLEvent{newDMLEvent(t, 1, 1, 1), newDMLEvent(t, 1, 1, 1)},
			adjustWriter: func(w *Writer) {
				w.cfg.SafeMode = false
				w.cfg.BatchDMLEnable = true
			},
			want: false,
		},
		{
			name:      "single row event should not use batch SQL",
			tableInfo: pkTableInfo,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 1, 1, 1),
			},
			adjustWriter: func(w *Writer) {
				w.cfg.SafeMode = false
				w.cfg.BatchDMLEnable = true
			},
			want: false,
		},
		{
			name:      "all rows in same safe mode should use batch SQL",
			tableInfo: pkTableInfo,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 1, 2, 2),
				newDMLEvent(t, 2, 3, 2),
			},
			adjustWriter: func(w *Writer) {
				w.cfg.SafeMode = false
				w.cfg.BatchDMLEnable = true
			},
			want: true,
		},
		{
			name:      "multiple rows with primary key in different safe mode should not use batch SQL",
			tableInfo: pkTableInfo,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 2, 1, 2),
				newDMLEvent(t, 1, 2, 2),
			},
			adjustWriter: func(w *Writer) {
				w.cfg.SafeMode = false
				w.cfg.BatchDMLEnable = true
			},
			want: false,
		},
		{
			name:      "multiple rows with primary key in unsafe mode should use batch SQL",
			tableInfo: pkTableInfo,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 2, 1, 2),
				newDMLEvent(t, 3, 1, 2),
			},
			adjustWriter: func(w *Writer) {
				w.cfg.SafeMode = false
				w.cfg.BatchDMLEnable = true
			},
			want: true,
		},
		{
			name:      "global safe mode should use batch SQL when multiple rows",
			tableInfo: pkTableInfo,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 2, 1, 1),
				newDMLEvent(t, 1, 2, 1),
			},
			adjustWriter: func(w *Writer) {
				w.cfg.SafeMode = true
				w.cfg.BatchDMLEnable = true
			},
			want: true,
		},
		{
			name:      "batch dml is disabled",
			tableInfo: pkTableInfo,
			events:    []*commonEvent.DMLEvent{newDMLEvent(t, 2, 1, 1), newDMLEvent(t, 3, 1, 1)},
			adjustWriter: func(w *Writer) {
				w.cfg.SafeMode = false
				w.cfg.BatchDMLEnable = false
			},
			want: false,
		},
		{
			name:      "handle key contains virtual generated column should not use batch SQL",
			tableInfo: virtualHandleKeyTableInfo,
			events:    []*commonEvent.DMLEvent{newDMLEvent(t, 2, 1, 1), newDMLEvent(t, 3, 1, 1)},
			adjustWriter: func(w *Writer) {
				w.cfg.SafeMode = false
				w.cfg.BatchDMLEnable = true
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			writer, db, _ := newTestMysqlWriter(t)
			defer db.Close()
			if tt.adjustWriter != nil {
				tt.adjustWriter(writer)
			}
			got := writer.shouldGenBatchSQL(tt.tableInfo, tt.events)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestGenerateBatchSQL(t *testing.T) {
	writer, _, _ := newTestMysqlWriter(t)
	defer writer.db.Close()
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	writer.cfg.MaxTxnRow = 2
	writer.cfg.SafeMode = false
	dmlInsertEvent := helper.DML2Event("test", "t", "insert into t values (16, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 16")
	dmlInsertEvent2 := helper.DML2Event("test", "t", "insert into t values (17, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 17")
	dmlInsertEvent3 := helper.DML2Event("test", "t", "insert into t values (18, 'test')")
	sql, args, rowTypes := writer.generateBatchSQL([]*commonEvent.DMLEvent{dmlInsertEvent, dmlInsertEvent2, dmlInsertEvent3})
	require.Equal(t, 2, len(sql))
	require.Equal(t, 2, len(args))
	require.Equal(t, 2, len(rowTypes))
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?)", sql[0])
	require.Equal(t, []any{int64(16), "test", int64(17), "test"}, args[0])
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[1])
	require.Equal(t, []any{int64(18), "test"}, args[1])

	writer.cfg.SafeMode = true
	writer.cfg.MaxTxnRow = 3
	sql, args, rowTypes = writer.generateBatchSQL([]*commonEvent.DMLEvent{dmlInsertEvent, dmlInsertEvent2, dmlInsertEvent3})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?),(?,?)", sql[0])
	expected1 := []any{int64(16), "test", int64(17), "test", int64(18), "test"}
	expected2 := []any{int64(16), "test", int64(18), "test", int64(17), "test"}
	expected3 := []any{int64(17), "test", int64(16), "test", int64(18), "test"}
	expected4 := []any{int64(17), "test", int64(18), "test", int64(16), "test"}
	expected5 := []any{int64(18), "test", int64(16), "test", int64(17), "test"}
	expected6 := []any{int64(18), "test", int64(17), "test", int64(16), "test"}
	require.True(t, reflect.DeepEqual(expected1, args[0]) ||
		reflect.DeepEqual(expected2, args[0]) ||
		reflect.DeepEqual(expected3, args[0]) ||
		reflect.DeepEqual(expected4, args[0]) ||
		reflect.DeepEqual(expected5, args[0]) ||
		reflect.DeepEqual(expected6, args[0]),
		"args[0] should be one of the expected combinations: %v", args[0])

	// Test performance with 1000 rows event
	// The SQL builder only needs 1000 rows, not 1000 TiDB transactions.
	dmlEvent := helper.DML2Event("test", "t", "insert into t values (1000, 'test1000')")
	for range 999 {
		dmlEvent.Rows.AppendRow(dmlEvent.Rows.GetRow(0))
		dmlEvent.RowTypes = append(dmlEvent.RowTypes, common.RowTypeInsert)
		dmlEvent.RowKeys = append(dmlEvent.RowKeys, dmlEvent.RowKeys[0])
	}
	dmlEvent.Length = 1000
	require.Equal(t, 1000, dmlEvent.Rows.NumRows(), "Event should contain 1000 rows")

	// Set configuration for batch processing
	writer.cfg.MaxTxnRow = 1000
	writer.cfg.SafeMode = false

	// Measure execution time
	start := time.Now()
	sql, args, rowTypes = writer.generateBatchSQL([]*commonEvent.DMLEvent{dmlEvent})
	duration := time.Since(start)

	// Verify performance requirement
	require.Less(t, duration, 500*time.Millisecond, "generateBatchSQL should complete within 500ms, took %v", duration)

	// Verify the generated SQL is correct
	require.Equal(t, 1, len(sql), "Should generate 1 SQL statement for 1000 rows")
	require.Equal(t, 1, len(args), "Should generate 1 args slice for 1000 rows")

	// Verify SQL statement format
	expectedSQL := "INSERT INTO `test`.`t` (`id`,`name`) VALUES "
	require.True(t, strings.HasPrefix(sql[0], expectedSQL), "SQL should start with INSERT statement")

	// Count the number of value placeholders
	valueCount := strings.Count(sql[0], "?")
	require.Equal(t, 2000, valueCount, "Should have 2000 placeholders (1000 rows * 2 columns)")

	// Verify args length
	require.Equal(t, 2000, len(args[0]), "Should have 2000 arguments (1000 rows * 2 columns)")
}

func TestGenerateBatchSQLWithFilteredEvents(t *testing.T) {
	writer, db, _ := newTestMysqlWriter(t)
	defer db.Close()
	writer.cfg.deleteEventFilters = []tfilter.Filter{tfilter.All()}
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	require.NotNil(t, helper.DDL2Job("create table t (id int primary key, name varchar(32), unique key uk_name (name));"))

	deleteEvent := helper.DML2DeleteEvent("test", "t", "insert into t values (1, 'deleted')", "delete from t where id = 1")
	insertEvent := helper.DML2Event("test", "t", "insert into t values (1, 'first')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 1")
	updateEvent, _ := helper.DML2UpdateEvent("test", "t", "insert into t values (1, 'before')", "update t set name = 'updated' where id = 1")
	// Omit the delete event to reproduce DELETE filtering before a same-key insert.
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 1")
	insertEvent2 := helper.DML2Event("test", "t", "insert into t values (1, 'last')", "insert into t values (2, 'other')")
	insertEvent3 := helper.DML2Event("test", "t", "insert into t values (3, 'third')")

	const (
		updateSQL   = "UPDATE `test`.`t` SET `id` = ?,`name` = ? WHERE `id` = ? LIMIT 1"
		deleteSQL   = "DELETE FROM `test`.`t` WHERE `id` = ? LIMIT 1"
		insertSQL   = "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?)"
		insertsSQL  = "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?)"
		replaceSQL  = "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?)"
		replacesSQL = "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?)"
	)
	tests := []struct {
		name            string
		events          []*commonEvent.DMLEvent
		unsafeSQLs      []string
		safeSQLs        []string
		args            [][]any
		rowTypes        []common.RowType
		safeArgs        [][]any
		safeRowTypes    []common.RowType
		disableBatch    bool
		invalidSequence bool
	}{
		{
			name:         "single update",
			events:       []*commonEvent.DMLEvent{updateEvent},
			unsafeSQLs:   []string{updateSQL},
			safeSQLs:     []string{deleteSQL, replaceSQL},
			args:         [][]any{{int64(1), "updated", int64(1)}},
			rowTypes:     []common.RowType{common.RowTypeUpdate},
			safeArgs:     [][]any{{int64(1)}, {int64(1), "updated"}},
			safeRowTypes: []common.RowType{common.RowTypeDelete, common.RowTypeInsert},
		},
		{
			name:         "single update without batching",
			events:       []*commonEvent.DMLEvent{updateEvent},
			unsafeSQLs:   []string{updateSQL},
			safeSQLs:     []string{deleteSQL, replaceSQL},
			args:         [][]any{{int64(1), "updated", int64(1)}},
			rowTypes:     []common.RowType{common.RowTypeUpdate},
			safeArgs:     [][]any{{int64(1)}, {int64(1), "updated"}},
			safeRowTypes: []common.RowType{common.RowTypeDelete, common.RowTypeInsert},
			disableBatch: true,
		},
		{
			name:       "distinct inserts stay in separate events",
			events:     []*commonEvent.DMLEvent{insertEvent, insertEvent3},
			unsafeSQLs: []string{insertSQL, insertSQL},
			safeSQLs:   []string{replaceSQL, replaceSQL},
			args:       [][]any{{int64(1), "first"}, {int64(3), "third"}},
			rowTypes:   []common.RowType{common.RowTypeInsert, common.RowTypeInsert},
		},
		{
			name:            "update then insert",
			events:          []*commonEvent.DMLEvent{updateEvent, insertEvent2},
			unsafeSQLs:      []string{updateSQL, insertsSQL},
			safeSQLs:        []string{deleteSQL, replaceSQL, replacesSQL},
			args:            [][]any{{int64(1), "updated", int64(1)}, {int64(1), "last", int64(2), "other"}},
			rowTypes:        []common.RowType{common.RowTypeUpdate, common.RowTypeInsert},
			safeArgs:        [][]any{{int64(1)}, {int64(1), "updated"}, {int64(1), "last", int64(2), "other"}},
			safeRowTypes:    []common.RowType{common.RowTypeDelete, common.RowTypeInsert, common.RowTypeInsert},
			invalidSequence: true,
		},
		{
			name:            "insert then insert",
			events:          []*commonEvent.DMLEvent{insertEvent, insertEvent2},
			unsafeSQLs:      []string{insertSQL, insertsSQL},
			safeSQLs:        []string{replaceSQL, replacesSQL},
			args:            [][]any{{int64(1), "first"}, {int64(1), "last", int64(2), "other"}},
			rowTypes:        []common.RowType{common.RowTypeInsert, common.RowTypeInsert},
			invalidSequence: true,
		},
		{
			name:            "delete then insert then insert",
			events:          []*commonEvent.DMLEvent{deleteEvent, insertEvent, insertEvent2},
			unsafeSQLs:      []string{deleteSQL, insertSQL, insertsSQL},
			safeSQLs:        []string{deleteSQL, replaceSQL, replacesSQL},
			args:            [][]any{{int64(1)}, {int64(1), "first"}, {int64(1), "last", int64(2), "other"}},
			rowTypes:        []common.RowType{common.RowTypeDelete, common.RowTypeInsert, common.RowTypeInsert},
			invalidSequence: true,
		},
	}

	for _, mode := range []string{"unsafe", "configured safe mode", "error caused safe mode", "recovery safe mode"} {
		t.Run(mode, func(t *testing.T) {
			writer.cfg.SafeMode = mode == "configured safe mode"
			writer.isInErrorCausedSafeMode = mode == "error caused safe mode"
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					writer.cfg.BatchDMLEnable = !tt.disableBatch
					for i, event := range tt.events {
						event.CommitTs = uint64(i + 2)
						event.ReplicatingTs = 1
						if mode == "recovery safe mode" {
							event.ReplicatingTs = 10
						}
					}
					// Preparing twice verifies every event is rewound for retries.
					for range 2 {
						require.NotPanics(t, func() {
							dmls, err := writer.prepareDMLs(tt.events)
							defer dmlsPool.Put(dmls)
							require.NoError(t, err)
							if mode == "unsafe" {
								require.Equal(t, tt.unsafeSQLs, dmls.sqls)
							} else {
								require.Equal(t, tt.safeSQLs, dmls.sqls)
							}
							if mode != "unsafe" && tt.safeArgs != nil {
								require.Equal(t, tt.safeArgs, dmls.values)
								require.Equal(t, tt.safeRowTypes, dmls.rowTypes)
							} else {
								require.Equal(t, tt.args, dmls.values)
								require.Equal(t, tt.rowTypes, dmls.rowTypes)
							}
						})
					}
				})
			}
		})
	}

	// The same incomplete sequences without delete filtering must still expose
	// an invariant violation instead of silently switching SQL generation paths.
	writer.cfg.deleteEventFilters = nil
	writer.isInErrorCausedSafeMode = false
	for _, safeMode := range []bool{false, true} {
		writer.cfg.SafeMode = safeMode
		for _, tt := range tests {
			if !tt.invalidSequence {
				continue
			}
			for _, event := range tt.events {
				event.CommitTs = 2
				event.ReplicatingTs = 1
			}
			expectedPanic := "invalid rows when generating batch SQL in unsafe mode"
			if safeMode {
				expectedPanic = "invalid row changes"
			}
			require.PanicsWithValue(t, expectedPanic, func() { writer.generateBatchSQL(tt.events) })
		}
	}
}

func TestDeleteFilterSelectsTableDMLMode(t *testing.T) {
	writer, db, _ := newTestMysqlWriter(t)
	defer db.Close()
	filters, err := buildDeleteEventFilters(&config.ChangefeedConfig{
		Filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"test.filtered"}, IgnoreDeleteValueExpr: new("id > 0")},
		}},
	})
	require.NoError(t, err)
	writer.cfg.deleteEventFilters = filters
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	var inserts, updates []*commonEvent.DMLEvent
	for _, table := range []string{"filtered", "regular"} {
		require.NotNil(t, helper.DDL2Job("create table "+table+" (id int primary key, name varchar(32));"))
		inserts = append(inserts,
			helper.DML2Event("test", table, "insert into "+table+" values (1, 'first')"),
			helper.DML2Event("test", table, "insert into "+table+" values (2, 'second')"))
		update, _ := helper.DML2UpdateEvent("test", table,
			"insert into "+table+" values (3, 'before')", "update "+table+" set name = 'after' where id = 3")
		updates = append(updates, update)
	}
	for _, event := range append(inserts, updates...) {
		event.CommitTs = 2
		event.ReplicatingTs = 1
	}
	checkSQLs := func(t *testing.T, events []*commonEvent.DMLEvent, expected map[string][][]any) {
		t.Helper()
		dmls, err := writer.prepareDMLs(events)
		require.NoError(t, err)
		defer dmlsPool.Put(dmls)
		actual := make(map[string][][]any)
		for i, sql := range dmls.sqls {
			actual[sql] = append(actual[sql], dmls.values[i])
		}
		require.Len(t, actual, len(expected))
		for sql, want := range expected {
			got, ok := actual[sql]
			require.True(t, ok, "missing SQL: %s", sql)
			if strings.HasSuffix(sql, "VALUES (?,?),(?,?)") {
				// Cross-event safe-mode batching may reorder independent rows.
				require.Len(t, got, 1)
				require.Len(t, got[0], 4)
				require.ElementsMatch(t, [][]any{want[0][:2], want[0][2:]}, [][]any{got[0][:2], got[0][2:]})
			} else {
				// Per-event statements must preserve their original order.
				require.Equal(t, want, got, "SQL: %s", sql)
			}
		}
	}
	for _, safeMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("safeMode=%t", safeMode), func(t *testing.T) {
			writer.cfg.SafeMode = safeMode
			insert := "INSERT"
			if safeMode {
				insert = "REPLACE"
			}
			// Both tables share one flush; only the unfiltered table merges events.
			checkSQLs(t, inserts, map[string][][]any{
				insert + " INTO `test`.`filtered` (`id`,`name`) VALUES (?,?)":      {{int64(1), "first"}, {int64(2), "second"}},
				insert + " INTO `test`.`regular` (`id`,`name`) VALUES (?,?),(?,?)": {{int64(1), "first", int64(2), "second"}},
			})
			expected := map[string][][]any{
				"UPDATE `test`.`filtered` SET `id` = ?,`name` = ? WHERE `id` = ? LIMIT 1": {{int64(3), "after", int64(3)}},
			}
			if safeMode {
				delete(expected, "UPDATE `test`.`filtered` SET `id` = ?,`name` = ? WHERE `id` = ? LIMIT 1")
				expected["DELETE FROM `test`.`filtered` WHERE `id` = ? LIMIT 1"] = [][]any{{int64(3)}}
				expected["REPLACE INTO `test`.`filtered` (`id`,`name`) VALUES (?,?)"] = [][]any{{int64(3), "after"}}
				expected["DELETE FROM `test`.`regular` WHERE `id` = ? LIMIT 1"] = [][]any{{int64(3)}}
				expected["REPLACE INTO `test`.`regular` (`id`,`name`) VALUES (?,?)"] = [][]any{{int64(3), "after"}}
			} else {
				expected["UPDATE `test`.`regular` SET `id` = ?,`name` = ? WHERE `id` = ? LIMIT 1"] = [][]any{{int64(3), "after", int64(3)}}
			}
			checkSQLs(t, updates, expected)
		})
	}
}

func TestGenerateBatchSQLKeyMismatch(t *testing.T) {
	writer, db, _ := newTestMysqlWriter(t)
	defer db.Close()
	writer.cfg.SafeMode = false
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	require.NotNil(t, helper.DDL2Job("create table t (id int primary key, name varchar(32));"))

	updateEvent, _ := helper.DML2UpdateEvent("test", "t", "insert into t values (1, 'before')", "update t set name = 'after' where id = 1")
	insertEvent := helper.DML2Event("test", "t", "insert into t values (2, 'other')")
	// A primary-key change must have been split before reaching the batch merger.
	updateEvent.Rows.TruncateTo(1)
	updateEvent.Rows.AppendRow(insertEvent.Rows.GetRow(0))
	for _, event := range []*commonEvent.DMLEvent{updateEvent, insertEvent} {
		event.CommitTs = 2
		event.ReplicatingTs = 1
	}

	for _, events := range [][]*commonEvent.DMLEvent{
		{updateEvent, insertEvent},
		{insertEvent, insertEvent, updateEvent},
	} {
		require.PanicsWithValue(t, "invalid rows when generating batch SQL in unsafe mode", func() {
			writer.generateBatchSQL(events)
		})
	}
}

func TestSQLGenerationSafeModeBoundary(t *testing.T) {
	writer, db, _ := newTestMysqlWriter(t)
	defer db.Close()
	writer.cfg.SafeMode = false

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	helper.DDL2Job("create table t (id int primary key, name varchar(32))")
	events := []*commonEvent.DMLEvent{
		helper.DML2Event("test", "t", "insert into t values (1, 'first')"),
		helper.DML2Event("test", "t", "insert into t values (2, 'second')"),
	}

	for _, generator := range []struct {
		name     string
		generate func([]*commonEvent.DMLEvent) ([]string, [][]any, []common.RowType)
	}{
		{name: "normal", generate: writer.generateNormalSQLs},
		{name: "per-event batch", generate: writer.generateBatchSQLsPerEvent},
		{name: "cross-event batch", generate: writer.generateBatchSQL},
	} {
		for _, tc := range []struct {
			name     string
			commitTs uint64
			verb     string
		}{
			{name: "before replicating ts", commitTs: 90, verb: "REPLACE"},
			{name: "at replicating ts", commitTs: 100, verb: "REPLACE"},
			{name: "after replicating ts", commitTs: 110, verb: "INSERT"},
		} {
			t.Run(generator.name+"/"+tc.name, func(t *testing.T) {
				for _, event := range events {
					event.CommitTs = tc.commitTs
					event.StartTs = tc.commitTs - 1
					event.ReplicatingTs = 100
				}
				queries, args, rowTypes := generator.generate(events)
				require.NotEmpty(t, queries)
				require.Len(t, args, len(queries))
				require.Len(t, rowTypes, len(queries))
				var rows [][]any
				for i, query := range queries {
					require.True(t, strings.HasPrefix(query, tc.verb+" INTO `test`.`t` "), query)
					require.Equal(t, common.RowTypeInsert, rowTypes[i])
					for j := 0; j < len(args[i]); j += 2 {
						rows = append(rows, args[i][j:j+2])
					}
				}
				require.ElementsMatch(t, [][]any{{int64(1), "first"}, {int64(2), "second"}}, rows)
			})
		}
	}
}

func TestPrepareDMLsSafeModeBoundary(t *testing.T) {
	writer, db, _ := newTestMysqlWriter(t)
	defer db.Close()
	writer.cfg.SafeMode = false
	writer.cfg.MaxTxnRow = 1

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	helper.DDL2Job("create table t (id int primary key, name varchar(32))")
	events := []*commonEvent.DMLEvent{
		helper.DML2Event("test", "t", "insert into t values (1, 'first')"),
		helper.DML2Event("test", "t", "insert into t values (2, 'second')"),
	}
	events[0].CommitTs = 100
	events[0].StartTs = 99
	events[1].CommitTs = 110
	events[1].StartTs = 109

	for _, batchDML := range []bool{false, true} {
		writer.cfg.BatchDMLEnable = batchDML
		for _, tc := range []struct {
			name          string
			replicatingTs [2]uint64
			verbs         [2]string
			canBatch      bool
		}{
			{name: "equal then replay", replicatingTs: [2]uint64{100, 120}, verbs: [2]string{"REPLACE", "REPLACE"}, canBatch: true},
			{name: "replay then equal", replicatingTs: [2]uint64{110, 110}, verbs: [2]string{"REPLACE", "REPLACE"}, canBatch: true},
			{name: "equal then new", replicatingTs: [2]uint64{100, 100}, verbs: [2]string{"REPLACE", "INSERT"}},
			{name: "replay then new", replicatingTs: [2]uint64{110, 100}, verbs: [2]string{"REPLACE", "INSERT"}},
		} {
			t.Run(fmt.Sprintf("batchDML=%t/%s", batchDML, tc.name), func(t *testing.T) {
				for i, event := range events {
					event.ReplicatingTs = tc.replicatingTs[i]
				}
				require.Equal(t, batchDML && tc.canBatch, writer.shouldGenBatchSQL(events[0].TableInfo, events))
				dmls, err := writer.prepareDMLs(events)
				require.NoError(t, err)
				defer dmlsPool.Put(dmls)
				require.Len(t, dmls.sqls, 2)
				require.Len(t, dmls.values, 2)
				require.Equal(t, []common.RowType{common.RowTypeInsert, common.RowTypeInsert}, dmls.rowTypes)
				var ids []int64
				for i, query := range dmls.sqls {
					id := dmls.values[i][0].(int64)
					ids = append(ids, id)
					require.Equal(t, tc.verbs[id-1]+" INTO `test`.`t` (`id`,`name`) VALUES (?,?)", query)
				}
				require.ElementsMatch(t, []int64{1, 2}, ids)
			})
		}
	}

	update, _ := helper.DML2UpdateEvent("test", "t", "insert into t values (3, 'old')", "update t set name = 'new' where id = 3")
	update.CommitTs = 100
	update.StartTs = 99
	update.ReplicatingTs = update.CommitTs
	for _, batchDML := range []bool{false, true} {
		t.Run(fmt.Sprintf("batchDML=%t/update at replicating ts", batchDML), func(t *testing.T) {
			writer.cfg.BatchDMLEnable = batchDML
			events[1].ReplicatingTs = events[1].CommitTs
			dmls, err := writer.prepareDMLs([]*commonEvent.DMLEvent{update, events[1]})
			require.NoError(t, err)
			defer dmlsPool.Put(dmls)
			var rows [][]any
			for i, query := range dmls.sqls {
				require.NotEqual(t, common.RowTypeUpdate, dmls.rowTypes[i], query)
				if dmls.rowTypes[i] == common.RowTypeInsert {
					require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?)", query)
					rows = append(rows, dmls.values[i])
				}
			}
			require.ElementsMatch(t, [][]any{{int64(3), "new"}, {int64(2), "second"}}, rows)
		})
	}

	upd1, _ := helper.DML2UpdateEvent("test", "t",
		"insert into t values (4, 'old1')",
		"update t set name = 'new1' where id = 4")
	upd2, _ := helper.DML2UpdateEvent("test", "t",
		"insert into t values (5, 'old2')",
		"update t set name = 'new2' where id = 5")
	upd1.Rows.Append(upd2.Rows, 0, upd2.Rows.NumRows())
	upd1.RowTypes = append(upd1.RowTypes, upd2.RowTypes...)
	upd1.Length += upd2.Length
	upd1.CommitTs = 200
	upd1.StartTs = 190
	for _, mode := range []string{"unsafe", "configured", "error_caused", "replay"} {
		t.Run("single_multi_row_update/"+mode, func(t *testing.T) {
			cfg := New()
			cfg.BatchDMLEnable = true
			cfg.SafeMode = mode == "configured"
			w := &Writer{
				cfg:                     cfg,
				isInErrorCausedSafeMode: mode == "error_caused",
			}
			upd1.ReplicatingTs = 100
			if mode == "replay" {
				upd1.ReplicatingTs = 200
			}
			upd1.Rewind()

			dmls, err := w.prepareDMLs([]*commonEvent.DMLEvent{upd1})
			require.NoError(t, err)
			defer putPreparedDMLs(dmls)

			if mode == "unsafe" {
				require.Contains(t, dmls.rowTypes, common.RowTypeUpdate)
				return
			}
			require.NotContains(t, dmls.rowTypes, common.RowTypeUpdate)
			require.Equal(t, []common.RowType{common.RowTypeDelete, common.RowTypeInsert}, dmls.rowTypes)
			require.Equal(t, []string{
				"DELETE FROM `test`.`t` WHERE (`id`) IN ((?),(?))",
				"REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?)",
			}, dmls.sqls)
			require.Equal(t, [][]any{{int64(4), int64(5)}, {int64(4), "new1", int64(5), "new2"}}, dmls.values)
		})
	}
}

func TestGenerateBatchSQLInUnSafeMode(t *testing.T) {
	writer, _, _ := newTestMysqlWriter(t)
	defer writer.db.Close()
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	// Delete A + insert A
	dmlDeleteEvent := helper.DML2DeleteEvent("test", "t", "insert into t values (1, 'test')", "delete from t where id = 1")
	dmlInsertEvent := helper.DML2Event("test", "t", "insert into t values (1, 'test')")
	sql, args, rowTypes := writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlInsertEvent})
	require.Equal(t, 2, len(sql))
	require.Equal(t, 2, len(args))
	require.Equal(t, 2, len(rowTypes))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(1)}, args[0])
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[1])
	require.Equal(t, []any{int64(1), "test"}, args[1])

	// Delete A + Update A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (2, 'test')", "delete from t where id = 2")
	dmlUpdateEvent, _ := helper.DML2UpdateEvent("test", "t", "insert into t values (2, 'test')", "update t set name = 'test2' where id = 2")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlUpdateEvent})
	require.Equal(t, 2, len(sql))
	require.Equal(t, 2, len(args))
	require.Equal(t, 2, len(rowTypes))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(2)}, args[0])
	require.Equal(t, "UPDATE `test`.`t` SET `id` = ?, `name` = ? WHERE `id` = ? LIMIT 1", sql[1])

	// Insert A + Delete A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (3, 'test')", "delete from t where id = 3")
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (3, 'test')")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlDeleteEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(3)}, args[0])

	// Insert A + Update A
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (4, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 4")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (4, 'test')", "update t set name = 'test4' where id = 4")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlUpdateEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[0])
	require.Equal(t, []any{int64(4), "test4"}, args[0])

	// Update A + Delete A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (5, 'test5')", "delete from t where id = 5")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (5, 'test')", "update t set name = 'test5' where id = 5")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlUpdateEvent, dmlDeleteEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(5)}, args[0])

	// Update A + Update A
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (6, 'test')", "update t set name = 'test6' where id = 6")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 6")
	dmlUpdateEvent2, _ := helper.DML2UpdateEvent("test", "t", "insert into t values (6, 'test6')", "update t set name = 'test7' where id = 6")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlUpdateEvent, dmlUpdateEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "UPDATE `test`.`t` SET `id` = ?, `name` = ? WHERE `id` = ? LIMIT 1", sql[0])
	require.Equal(t, []any{int64(6), "test7", int64(6)}, args[0])

	// Delete A  + Insert A + Delete A + Insert A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (7, 'test')", "delete from t where id = 7")
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (7, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 7")
	dmlInsertEvent2 := helper.DML2Event("test", "t", "insert into t values (7, 'test2')")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlInsertEvent, dmlDeleteEvent, dmlInsertEvent2})
	require.Equal(t, 2, len(sql))
	require.Equal(t, 2, len(args))
	require.Equal(t, 2, len(rowTypes))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?),(?))", sql[0])
	require.Equal(t, []any{int64(7), int64(7)}, args[0])
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[1])
	require.Equal(t, []any{int64(7), "test2"}, args[1])

	// Delete A + Insert A + Update A + Delete A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (8, 'test')", "delete from t where id = 8")
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (8, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 8")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (8, 'test')", "update t set name = 'test8' where id = 8")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 8")
	dmlDeleteEvent2 := helper.DML2DeleteEvent("test", "t", "insert into t values (8, 'test8')", "delete from t where id = 8")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlInsertEvent, dmlUpdateEvent, dmlDeleteEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?),(?))", sql[0])
	require.Equal(t, []any{int64(8), int64(8)}, args[0])

	// Delete A + Insert A + Update A  + Update A + Delete A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (9, 'test')", "delete from t where id = 9")
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (9, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 9")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (9, 'test')", "update t set name = 'test9' where id = 9")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 9")
	dmlUpdateEvent2, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (9, 'test9')", "update t set name = 'test10' where id = 9")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 9")
	dmlDeleteEvent2 = helper.DML2DeleteEvent("test", "t", "insert into t values (9, 'test10')", "delete from t where id = 9")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlInsertEvent, dmlUpdateEvent, dmlUpdateEvent2, dmlDeleteEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?),(?))", sql[0])
	require.Equal(t, []any{int64(9), int64(9)}, args[0])

	// Insert A + Delete A + Insert A
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (10, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 10")
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (10, 'test')", "delete from t where id = 10")
	dmlInsertEvent2 = helper.DML2Event("test", "t", "insert into t values (10, 'test2')")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlDeleteEvent, dmlInsertEvent2})
	require.Equal(t, 2, len(sql))
	require.Equal(t, 2, len(args))
	require.Equal(t, 2, len(rowTypes))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(10)}, args[0])
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[1])
	require.Equal(t, []any{int64(10), "test2"}, args[1])

	// Insert A + Update A + Delete A
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (11, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 11")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (11, 'test')", "update t set name = 'test11' where id = 11")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 11")
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (11, 'test11')", "delete from t where id = 11")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlUpdateEvent, dmlDeleteEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(11)}, args[0])

	// Insert A + Update A + Update A
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (12, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 12")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (12, 'test')", "update t set name = 'test12' where id = 12")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 12")
	dmlUpdateEvent2, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (12, 'test12')", "update t set name = 'test13' where id = 12")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlUpdateEvent, dmlUpdateEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[0])
	require.Equal(t, []any{int64(12), "test13"}, args[0])

	// Insert A + Delete B + Update C
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (13, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 13")
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (14, 'test')", "delete from t where id = 14")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (15, 'test')", "update t set name = 'test15' where id = 15")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlDeleteEvent, dmlUpdateEvent})
	require.Equal(t, 3, len(sql))
	require.Equal(t, 3, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(14)}, args[0])
	require.Equal(t, "UPDATE `test`.`t` SET `id` = ?, `name` = ? WHERE `id` = ? LIMIT 1", sql[1])
	require.Equal(t, []any{int64(15), "test15", int64(15)}, args[1])
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[2])
	require.Equal(t, []any{int64(13), "test"}, args[2])

	// Insert A + Insert B + Insert C
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (16, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 16")
	dmlInsertEvent2 = helper.DML2Event("test", "t", "insert into t values (17, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 17")
	dmlInsertEvent3 := helper.DML2Event("test", "t", "insert into t values (18, 'test')")
	sql, args, rowTypes = writer.generateBatchSQLInUnSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlInsertEvent2, dmlInsertEvent3})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?),(?,?)", sql[0])
	require.Equal(t, []any{int64(16), "test", int64(17), "test", int64(18), "test"}, args[0])
}

func TestGenerateBatchSQLInSafeMode(t *testing.T) {
	writer, _, _ := newTestMysqlWriter(t)
	defer writer.db.Close()
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	// Delete A + insert A
	dmlDeleteEvent := helper.DML2DeleteEvent("test", "t", "insert into t values (1, 'test')", "delete from t where id = 1")
	dmlInsertEvent := helper.DML2Event("test", "t", "insert into t values (1, 'test')")
	sql, args, rowTypes := writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlInsertEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[0])
	require.Equal(t, []any{int64(1), "test"}, args[0])

	// Insert A + Delete A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (3, 'test')", "delete from t where id = 3")
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (3, 'test')")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlDeleteEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(3)}, args[0])

	// Insert A + Update A
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (4, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 4")
	dmlUpdateEvent, _ := helper.DML2UpdateEvent("test", "t", "insert into t values (4, 'test')", "update t set name = 'test4' where id = 4")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlUpdateEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[0])
	require.Equal(t, []any{int64(4), "test4"}, args[0])

	// Update A + Delete A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (5, 'test5')", "delete from t where id = 5")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (5, 'test')", "update t set name = 'test5' where id = 5")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlUpdateEvent, dmlDeleteEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(5)}, args[0])

	// Update A + Update A
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (6, 'test')", "update t set name = 'test6' where id = 6")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 6")
	dmlUpdateEvent2, _ := helper.DML2UpdateEvent("test", "t", "insert into t values (6, 'test6')", "update t set name = 'test7' where id = 6")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlUpdateEvent, dmlUpdateEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[0])
	require.Equal(t, []any{int64(6), "test7"}, args[0])

	// Delete A  + Insert A + Delete A + Insert A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (7, 'test')", "delete from t where id = 7")
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (7, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 7")
	dmlInsertEvent2 := helper.DML2Event("test", "t", "insert into t values (7, 'test2')")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlInsertEvent, dmlDeleteEvent, dmlInsertEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[0])
	require.Equal(t, []any{int64(7), "test2"}, args[0])

	// Delete A + Insert A + Update A + Delete A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (8, 'test')", "delete from t where id = 8")
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (8, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 8")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (8, 'test')", "update t set name = 'test8' where id = 8")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 8")
	dmlDeleteEvent2 := helper.DML2DeleteEvent("test", "t", "insert into t values (8, 'test8')", "delete from t where id = 8")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlInsertEvent, dmlUpdateEvent, dmlDeleteEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(8)}, args[0])

	// Delete A + Insert A + Update A  + Update A + Delete A
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (9, 'test')", "delete from t where id = 9")
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (9, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 9")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (9, 'test')", "update t set name = 'test9' where id = 9")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 9")
	dmlUpdateEvent2, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (9, 'test9')", "update t set name = 'test10' where id = 9")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 9")
	dmlDeleteEvent2 = helper.DML2DeleteEvent("test", "t", "insert into t values (9, 'test10')", "delete from t where id = 9")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlDeleteEvent, dmlInsertEvent, dmlUpdateEvent, dmlUpdateEvent2, dmlDeleteEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(9)}, args[0])

	// Insert A + Delete A + Insert A
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (10, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 10")
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (10, 'test')", "delete from t where id = 10")
	dmlInsertEvent2 = helper.DML2Event("test", "t", "insert into t values (10, 'test2')")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlDeleteEvent, dmlInsertEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[0])
	require.Equal(t, []any{int64(10), "test2"}, args[0])

	// Insert A + Update A + Delete A
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (11, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 11")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (11, 'test')", "update t set name = 'test11' where id = 11")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 11")
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (11, 'test11')", "delete from t where id = 11")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlUpdateEvent, dmlDeleteEvent})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(11)}, args[0])

	// Insert A + Update A + Update A
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (12, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 12")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (12, 'test')", "update t set name = 'test12' where id = 12")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 12")
	dmlUpdateEvent2, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (12, 'test12')", "update t set name = 'test13' where id = 12")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlUpdateEvent, dmlUpdateEvent2})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?)", sql[0])
	require.Equal(t, []any{int64(12), "test13"}, args[0])

	// Insert A + Delete B + Update C
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (13, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 13")
	dmlDeleteEvent = helper.DML2DeleteEvent("test", "t", "insert into t values (14, 'test')", "delete from t where id = 14")
	dmlUpdateEvent, _ = helper.DML2UpdateEvent("test", "t", "insert into t values (15, 'test')", "update t set name = 'test15' where id = 15")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlDeleteEvent, dmlUpdateEvent})
	require.Equal(t, 2, len(sql))
	require.Equal(t, 2, len(args))
	require.Equal(t, 2, len(rowTypes))
	require.Equal(t, "DELETE FROM `test`.`t` WHERE (`id`) IN ((?))", sql[0])
	require.Equal(t, []any{int64(14)}, args[0])
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?)", sql[1])
	// The order of args in unsafe mode is not deterministic due to map iteration
	// Check that both expected combinations are possible
	expected1 := []any{int64(13), "test", int64(15), "test15"}
	expected2 := []any{int64(15), "test15", int64(13), "test"}
	require.Equal(t, 4, len(args[1]), "args[1] should have 4 elements")
	require.True(t, reflect.DeepEqual(expected1, args[1]) || reflect.DeepEqual(expected2, args[1]),
		"args[1] should be one of the expected combinations: %v", args[1])

	// Insert A + Insert B + Insert C
	dmlInsertEvent = helper.DML2Event("test", "t", "insert into t values (16, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 16")
	dmlInsertEvent2 = helper.DML2Event("test", "t", "insert into t values (17, 'test')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 17")
	dmlInsertEvent3 := helper.DML2Event("test", "t", "insert into t values (18, 'test')")
	sql, args, rowTypes = writer.generateBatchSQLInSafeMode([]*commonEvent.DMLEvent{dmlInsertEvent, dmlInsertEvent2, dmlInsertEvent3})
	require.Equal(t, 1, len(sql))
	require.Equal(t, 1, len(args))
	require.Equal(t, "REPLACE INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?),(?,?)", sql[0])
	expected1 = []any{int64(16), "test", int64(17), "test", int64(18), "test"}
	expected2 = []any{int64(16), "test", int64(18), "test", int64(17), "test"}
	expected3 := []any{int64(17), "test", int64(16), "test", int64(18), "test"}
	expected4 := []any{int64(17), "test", int64(18), "test", int64(16), "test"}
	expected5 := []any{int64(18), "test", int64(16), "test", int64(17), "test"}
	expected6 := []any{int64(18), "test", int64(17), "test", int64(16), "test"}
	require.True(t, reflect.DeepEqual(expected1, args[0]) ||
		reflect.DeepEqual(expected2, args[0]) ||
		reflect.DeepEqual(expected3, args[0]) ||
		reflect.DeepEqual(expected4, args[0]) ||
		reflect.DeepEqual(expected5, args[0]) ||
		reflect.DeepEqual(expected6, args[0]),
		"args[0] should be one of the expected combinations: %v", args[0])
}

// newDMLEvent creates a mock DMLEvent for testing
func newDMLEvent(_ *testing.T, commitTs, replicatingTs, rowCount uint64) *commonEvent.DMLEvent {
	return &commonEvent.DMLEvent{
		CommitTs:      commitTs,
		ReplicatingTs: replicatingTs,
		Length:        int32(rowCount),
	}
}

func TestGenerateBatchSQLWithDifferentTableVersion(t *testing.T) {
	writer, _, _ := newTestMysqlWriter(t)
	defer writer.db.Close()
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	// Step 1: Create table with 2 columns
	createTableSQL := "create table t (id int primary key, name varchar(32), age int);"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	writer.cfg.MaxTxnRow = 10
	writer.cfg.SafeMode = false

	// Step 2: Create 2 insert events with 3 columns
	dmlInsertEvent1 := helper.DML2Event("test", "t", "insert into t values (1, 'test1', 20)")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 1")
	dmlInsertEvent2 := helper.DML2Event("test", "t", "insert into t values (2, 'test2', 25)")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 2")
	// set table info version
	dmlInsertEvent1.TableInfoVersion = job.BinlogInfo.FinishedTS
	dmlInsertEvent2.TableInfoVersion = job.BinlogInfo.FinishedTS

	// tableInfo1 := dmlInsertEvent1.TableInfo

	// rawKvs := helper.DML2RawKv(job.BinlogInfo.TableInfo.ID, job.BinlogInfo.FinishedTS, "test", "t", "insert into t values (20, 'testRawKV', 20)", "insert into t values (21, 'testRawKV2', 21)")

	// Step 3: Drop the age column
	dropColumnSQL := "alter table t drop column age;"
	dropJob := helper.DDL2Job(dropColumnSQL)
	require.NotNil(t, dropJob)

	// Step 4: Create 2 more insert events with 2 columns (after drop)
	dmlInsertEvent3 := helper.DML2Event("test", "t", "insert into t values (3, 'test3')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 3")
	dmlInsertEvent4 := helper.DML2Event("test", "t", "insert into t values (4, 'test4')")
	helper.ExecuteDeleteDml("test", "t", "delete from t where id = 4")
	// set table info version
	dmlInsertEvent3.TableInfoVersion = dropJob.BinlogInfo.FinishedTS
	dmlInsertEvent4.TableInfoVersion = dropJob.BinlogInfo.FinishedTS

	// chink1 := chunk.NewChunkWithCapacity(tableInfo1.GetFieldSlice(), 1)

	// Step 5: Try to put all 4 events in one group and call generateBatchSQL
	// This should potentially cause a panic due to different table versions
	events := []*commonEvent.DMLEvent{dmlInsertEvent1, dmlInsertEvent2, dmlInsertEvent3, dmlInsertEvent4}

	// This should panic since events have different table schema
	require.Panics(t, func() {
		writer.generateBatchSQL(events)
	})

	// This should not return an error instead of panic since we grouped the events by table version
	dmls, err := writer.prepareDMLs(events)
	require.NoError(t, err)
	require.NotNil(t, dmls)
}

// TestAllRowInSameSafeMode tests the allRowInSameSafeMode function which determines
// if all rows in a batch of DML events have the same safe mode status
func TestAllRowInSameSafeMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		safemode bool
		events   []*commonEvent.DMLEvent
		want     bool
	}{
		{
			name:     "global safe mode enabled",
			safemode: true,
			events:   []*commonEvent.DMLEvent{newDMLEvent(t, 2, 1, 1)},
			want:     true,
		},
		{
			name:     "all events have same safe mode status (all CommitTs > ReplicatingTs)",
			safemode: false,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 2, 1, 1),
				newDMLEvent(t, 3, 2, 1),
			},
			want: true,
		},
		{
			name:     "all events have same safe mode status (all CommitTs <= ReplicatingTs)",
			safemode: false,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 1, 1, 1),
				newDMLEvent(t, 1, 2, 1),
			},
			want: true,
		},
		{
			name:     "events have mixed safe mode status",
			safemode: false,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 2, 1, 1), // CommitTs > ReplicatingTs
				newDMLEvent(t, 1, 2, 1), // CommitTs < ReplicatingTs
			},
			want: false,
		},
		{
			name:     "events have mixed safe mode status (equal case)",
			safemode: false,
			events: []*commonEvent.DMLEvent{
				newDMLEvent(t, 2, 1, 1), // CommitTs > ReplicatingTs
				newDMLEvent(t, 2, 2, 1), // CommitTs = ReplicatingTs
			},
			want: false,
		},
		{
			name:     "empty events array",
			safemode: false,
			events:   []*commonEvent.DMLEvent{},
			want:     false,
		},
		{
			name:     "single event",
			safemode: false,
			events:   []*commonEvent.DMLEvent{newDMLEvent(t, 1, 1, 1)},
			want:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := allRowInSameSafeMode(tt.safemode, tt.events)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestGroupEventsByTable(t *testing.T) {
	t.Run("empty events", func(t *testing.T) {
		result := groupEventsByTable([]*commonEvent.DMLEvent{})
		require.Equal(t, 0, len(result))
	})

	t.Run("single event", func(t *testing.T) {
		helper := commonEvent.NewEventTestHelper(t)
		defer helper.Close()

		helper.Tk().MustExec("use test")
		createTableSQL := "create table t (id int primary key, name varchar(32));"
		job := helper.DDL2Job(createTableSQL)
		require.NotNil(t, job)

		// Create a real event using the helper
		event := helper.DML2Event("test", "t", "insert into t values (1, 'test')")
		events := []*commonEvent.DMLEvent{event}

		result := groupEventsByTable(events)

		// Should have 1 table group
		require.Equal(t, 1, len(result))

		// Get the table ID and verify the structure
		tableID := event.GetTableID()
		tableGroups, exists := result[tableID]
		require.True(t, exists, "Table ID should exist in result")
		require.Equal(t, 1, len(tableGroups), "Should have 1 update timestamp group")
		require.Equal(t, 1, len(tableGroups[0]), "Should have 1 event in the group")
		require.Equal(t, event, tableGroups[0][0])
	})

	t.Run("multiple events different tables", func(t *testing.T) {
		helper := commonEvent.NewEventTestHelper(t)
		defer helper.Close()

		helper.Tk().MustExec("use test")

		// Create first table
		createTableSQL1 := "create table t1 (id int primary key, name varchar(32));"
		job1 := helper.DDL2Job(createTableSQL1)
		require.NotNil(t, job1)

		// Create second table
		createTableSQL2 := "create table t2 (id int primary key, name varchar(32), age int);"
		job2 := helper.DDL2Job(createTableSQL2)
		require.NotNil(t, job2)

		// Create events with different tables
		event1 := helper.DML2Event("test", "t1", "insert into t1 values (1, 'test1')")
		event2 := helper.DML2Event("test", "t2", "insert into t2 values (2, 'test2', 20)")

		events := []*commonEvent.DMLEvent{event1, event2}
		result := groupEventsByTable(events)

		// Should have 2 table groups
		require.Equal(t, 2, len(result))

		// Check table 1 group
		tableID1 := event1.GetTableID()
		tableGroups1, exists1 := result[tableID1]
		require.True(t, exists1, "Table 1 ID should exist in result")
		require.Equal(t, 1, len(tableGroups1), "Table 1 should have 1 update timestamp group")
		require.Equal(t, 1, len(tableGroups1[0]), "Table 1 should have 1 event in the group")
		require.Equal(t, event1, tableGroups1[0][0])

		// Check table 2 group
		tableID2 := event2.GetTableID()
		tableGroups2, exists2 := result[tableID2]
		require.True(t, exists2, "Table 2 ID should exist in result")
		require.Equal(t, 1, len(tableGroups2), "Table 2 should have 1 update timestamp group")
		require.Equal(t, 1, len(tableGroups2[0]), "Table 2 should have 1 event in the group")
		require.Equal(t, event2, tableGroups2[0][0])
	})

	t.Run("multiple events same table same update timestamp", func(t *testing.T) {
		helper := commonEvent.NewEventTestHelper(t)
		defer helper.Close()

		helper.Tk().MustExec("use test")
		createTableSQL := "create table t (id int primary key, name varchar(32));"
		job := helper.DDL2Job(createTableSQL)
		require.NotNil(t, job)

		// Create events with same table and same update timestamp
		event1 := helper.DML2Event("test", "t", "insert into t values (1, 'test1')")
		helper.ExecuteDeleteDml("test", "t", "delete from t where id = 1")
		event2 := helper.DML2Event("test", "t", "insert into t values (2, 'test2')")
		helper.ExecuteDeleteDml("test", "t", "delete from t where id = 2")
		event3 := helper.DML2Event("test", "t", "insert into t values (3, 'test3')")

		events := []*commonEvent.DMLEvent{event1, event2, event3}
		result := groupEventsByTable(events)

		// Should have 1 table group
		require.Equal(t, 1, len(result))

		// Get the table ID and verify the structure
		tableID := event1.GetTableID()
		tableGroups, exists := result[tableID]
		require.True(t, exists, "Table ID should exist in result")
		require.Equal(t, 1, len(tableGroups), "Should have 1 update timestamp group")
		require.Equal(t, 3, len(tableGroups[0]), "Should have 3 events in the group")

		// Check that all events are in the group
		eventSet := make(map[*commonEvent.DMLEvent]bool)
		for _, event := range tableGroups[0] {
			eventSet[event] = true
		}
		require.True(t, eventSet[event1], "Event1 should be in the group")
		require.True(t, eventSet[event2], "Event2 should be in the group")
		require.True(t, eventSet[event3], "Event3 should be in the group")
	})

	t.Run("events with different table versions should be grouped separately", func(t *testing.T) {
		helper := commonEvent.NewEventTestHelper(t)
		defer helper.Close()

		helper.Tk().MustExec("use test")

		// Create table with 3 columns
		createTableSQL := "create table t (id int primary key, name varchar(32), age int);"
		job1 := helper.DDL2Job(createTableSQL)
		require.NotNil(t, job1)

		// Create events with original table structure
		event1 := helper.DML2Event("test", "t", "insert into t values (1, 'test1', 20)")
		helper.ExecuteDeleteDml("test", "t", "delete from t where id = 1")
		event2 := helper.DML2Event("test", "t", "insert into t values (2, 'test2', 25)")
		helper.ExecuteDeleteDml("test", "t", "delete from t where id = 2")

		// Drop column to create new table version
		dropColumnSQL := "alter table t drop column age;"
		job2 := helper.DDL2Job(dropColumnSQL)
		require.NotNil(t, job2)

		// Create events with new table structure
		event3 := helper.DML2Event("test", "t", "insert into t values (3, 'test3')")
		helper.ExecuteDeleteDml("test", "t", "delete from t where id = 3")
		event4 := helper.DML2Event("test", "t", "insert into t values (4, 'test4')")

		events := []*commonEvent.DMLEvent{event1, event2, event3, event4}
		result := groupEventsByTable(events)

		// Should have 1 table group (same table ID) but 2 update timestamp groups
		require.Equal(t, 1, len(result))

		// Get the table ID and verify the structure
		tableID := event1.GetTableID()
		tableGroups, exists := result[tableID]
		require.True(t, exists, "Table ID should exist in result")
		require.Equal(t, 2, len(tableGroups), "Should have 2 update timestamp groups")

		// Check that groups are sorted by update timestamp (ascending)
		updateTS1 := event1.TableInfo.GetUpdateTS()
		updateTS2 := event3.TableInfo.GetUpdateTS()
		require.True(t, updateTS1 < updateTS2, "First group should have smaller update timestamp")

		// First group should contain events 1 and 2 (old table version)
		require.Equal(t, 2, len(tableGroups[0]), "First group should have 2 events")
		// Second group should contain events 3 and 4 (new table version)
		require.Equal(t, 2, len(tableGroups[1]), "Second group should have 2 events")
	})
}

func TestPrepareDMLsMaxMultiUpdateRowSize(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	job := helper.DDL2Job("CREATE TABLE t (id INT PRIMARY KEY, payload TEXT)")
	tableInfo := helper.GetTableInfo(job)

	testCases := []struct {
		name                  string
		prePayloadSize        int
		payloadSize           int
		maxMultiUpdateRowSize int
		isTiDB                bool
		expectedStatements    int
	}{
		{"large rows default threshold", 16384, 16384, 1024, true, 2},
		{"large rows maximum threshold", 16384, 16384, 8192, true, 2},
		{"small rows", 16, 16, 1024, true, 1},
		{"batch updates disabled", 16, 16, 0, true, 2},
		// Each row image also contains an eight-byte primary key.
		{"below threshold", 503, 503, 1024, true, 1},
		{"at threshold", 504, 504, 1024, true, 2},
		{"large previous row", 16384, 16, 1024, true, 2},
		{"large current row", 16, 16384, 1024, true, 2},
		{"mysql downstream", 16, 16, 1024, false, 2},
	}
	for _, rowsPerEvent := range []int{1, 2} {
		for _, tc := range testCases {
			t.Run(fmt.Sprintf("rowsPerEvent=%d/%s", rowsPerEvent, tc.name), func(t *testing.T) {
				writer, db, _ := newTestMysqlWriter(t)
				defer db.Close()
				writer.cfg.BatchDMLEnable = true
				writer.cfg.SafeMode = false
				writer.cfg.IsTiDB = tc.isTiDB
				writer.cfg.MaxMultiUpdateRowCount = 40
				writer.cfg.MaxMultiUpdateRowSize = tc.maxMultiUpdateRowSize

				prePayload := strings.Repeat("a", tc.prePayloadSize)
				payload := strings.Repeat("b", tc.payloadSize)
				dispatcherID := common.NewDispatcherID()
				var events []*commonEvent.DMLEvent
				for startID := 1; startID <= 2; startID += rowsPerEvent {
					commitTs := uint64(100 + startID)
					event := commonEvent.NewDMLEvent(dispatcherID, tableInfo.TableName.TableID, commitTs-1, commitTs, tableInfo)
					event.ReplicatingTs = 1
					event.Length = int32(rowsPerEvent)
					event.Rows = chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 2*rowsPerEvent)
					for id := startID; id < startID+rowsPerEvent; id++ {
						event.RowTypes = append(event.RowTypes, common.RowTypeUpdate, common.RowTypeUpdate)
						event.Rows.AppendInt64(0, int64(id))
						event.Rows.AppendString(1, prePayload)
						event.Rows.AppendInt64(0, int64(id))
						event.Rows.AppendString(1, payload)
					}
					events = append(events, event)
				}

				require.True(t, writer.shouldGenBatchSQL(tableInfo, events))
				dmls, err := writer.prepareDMLs(events)
				require.NoError(t, err)
				defer dmlsPool.Put(dmls)
				require.Len(t, dmls.sqls, tc.expectedStatements)
				require.Len(t, dmls.values, tc.expectedStatements)
				require.Len(t, dmls.rowTypes, tc.expectedStatements)
				for i, sql := range dmls.sqls {
					require.Equal(t, common.RowTypeUpdate, dmls.rowTypes[i])
					if tc.expectedStatements == 1 {
						require.Contains(t, sql, "CASE WHEN")
						require.Equal(t, []any{int64(1), int64(1), int64(2), int64(2), int64(1), payload, int64(2), payload, int64(1), int64(2)}, dmls.values[i])
					} else {
						require.Equal(t, "UPDATE `test`.`t` SET `id` = ?, `payload` = ? WHERE `id` = ? LIMIT 1", sql)
						id := int64(i + 1)
						require.Equal(t, []any{id, payload, id}, dmls.values[i])
					}
				}
			})
		}
	}
}

func TestPrepareDMLsWithNotNullUniqueKey(t *testing.T) {
	writer, _, _ := newTestMysqlWriter(t)
	defer writer.db.Close()
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t3 (a int not null unique key, b int);"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	// enable batch DML and set limits
	writer.cfg.BatchDMLEnable = true
	writer.cfg.SafeMode = false
	writer.cfg.MaxTxnRow = 10

	// prepare a few insert events for table t3
	dml1 := helper.DML2Event("test", "t3", "insert into t3 values (1, 10)")
	helper.ExecuteDeleteDml("test", "t3", "delete from t3 where a = 1")
	dml2 := helper.DML2Event("test", "t3", "insert into t3 values (2, 20)")
	helper.ExecuteDeleteDml("test", "t3", "delete from t3 where a = 2")
	dml3 := helper.DML2Event("test", "t3", "insert into t3 values (3, 30)")
	helper.ExecuteDeleteDml("test", "t3", "delete from t3 where a = 3")

	events := []*commonEvent.DMLEvent{dml1, dml2, dml3}

	dmls, err := writer.prepareDMLs(events)
	require.NoError(t, err)
	require.NotNil(t, dmls)

	// Expect at least one batched INSERT for t3
	found := false
	for i, q := range dmls.sqls {
		if strings.HasPrefix(q, "INSERT INTO `test`.`t3`") || strings.HasPrefix(q, "REPLACE INTO `test`.`t3`") {
			found = true
			// check corresponding args length: 3 rows * 2 cols = 6
			require.Equal(t, 6, len(dmls.values[i]))
			// check placeholders count consistent with args
			placeholderCount := strings.Count(q, "?")
			require.Equal(t, 6, placeholderCount)
			break
		}
	}
	require.True(t, found, "expected batched INSERT/REPLACE for table t3")
}

func TestPrepareDMLsWithExpressionIndex(t *testing.T) {
	writer, _, _ := newTestMysqlWriter(t)
	defer writer.db.Close()
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	createTableSQL := `CREATE TABLE tb1 (
    	id INT PRIMARY KEY,
    	j JSON,
    	UNIQUE KEY j_index ((cast(json_extract(j,'$[*]') as signed array)), id))`
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	tableInfo := helper.GetTableInfo(job)
	require.NotNil(t, tableInfo)

	hiddenColumnCount := 0
	visibleColumnCount := 0
	for _, col := range tableInfo.GetColumns() {
		if col.Hidden {
			hiddenColumnCount++
		} else {
			visibleColumnCount++
		}
	}
	require.Len(t, tableInfo.GetColumns(), 3)
	require.Equal(t, 1, hiddenColumnCount)
	require.Equal(t, 2, visibleColumnCount)

	dml1 := helper.DML2Event("test", "tb1",
		`insert into tb1 (id,j) VALUES (1, '[1, 2, 3]')`)
	helper.ExecuteDeleteDml("test", "tb1", "delete from tb1 where id = 1")
	dml2 := helper.DML2Event("test", "tb1",
		`insert into tb1 (id,j) VALUES (2, '[4, 5, 6]')`)
	helper.ExecuteDeleteDml("test", "tb1", "delete from tb1 where id = 2")
	row, ok := dml1.GetNextRow()
	require.True(t, ok)
	require.Len(t, getArgsWithGeneratedColumn(&row.Row, tableInfo), 3)
	dml1.Rewind()

	events := []*commonEvent.DMLEvent{dml1, dml2}
	require.True(t, writer.shouldGenBatchSQL(tableInfo, events))
	dmls, err := writer.prepareDMLs(events)
	require.NoError(t, err)
	require.NotNil(t, dmls)
	require.Equal(t, []common.RowType{common.RowTypeInsert}, dmls.rowTypes)
	require.Equal(t, []string{
		"INSERT INTO `test`.`tb1` (`id`,`j`) VALUES (?,?),(?,?)",
	}, dmls.sqls)
	require.Len(t, dmls.values, 1)

	expected := []any{
		int64(1), `[1, 2, 3]`,
		int64(2), `[4, 5, 6]`,
	}
	require.True(t, reflect.DeepEqual(expected, dmls.values[0]),
		"unexpected REPLACE args: %v %v", dmls.values[0], expected)
}

func TestPrepareDMLsCompositeKeyNUL(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	job := helper.DDL2Job("CREATE TABLE t (a VARBINARY(32) NOT NULL, b VARBINARY(32) NOT NULL, PRIMARY KEY (a, b))")
	tableInfo := helper.GetTableInfo(job)

	testCases := []struct {
		name      string
		insertKey [2]string
		deleteKey [2]string
	}{
		{name: "embedded NUL", insertKey: [2]string{"a\x00b", "c"}, deleteKey: [2]string{"a", "b\x00c"}},
		{name: "empty column", insertKey: [2]string{"", "\x00"}, deleteKey: [2]string{"\x00", ""}},
	}
	for _, safeMode := range []bool{false, true} {
		for _, batchDML := range []bool{true, false} {
			for _, tc := range testCases {
				t.Run(fmt.Sprintf("safeMode=%t/batchDML=%t/%s", safeMode, batchDML, tc.name), func(t *testing.T) {
					writer, db, _ := newTestMysqlWriter(t)
					defer db.Close()
					writer.cfg.SafeMode = safeMode
					writer.cfg.BatchDMLEnable = batchDML
					dispatcherID := common.NewDispatcherID()
					makeEvent := func(rowType common.RowType, commitTs uint64, key [2]string) *commonEvent.DMLEvent {
						event := commonEvent.NewDMLEvent(dispatcherID, tableInfo.TableName.TableID, commitTs-1, commitTs, tableInfo)
						event.ReplicatingTs = 1
						event.Length = 1
						event.RowTypes = []common.RowType{rowType}
						event.Rows = chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1)
						event.Rows.AppendBytes(0, []byte(key[0]))
						event.Rows.AppendBytes(1, []byte(key[1]))
						return event
					}
					events := []*commonEvent.DMLEvent{
						makeEvent(common.RowTypeInsert, 100, tc.insertKey),
						makeEvent(common.RowTypeDelete, 101, tc.deleteKey),
					}
					require.Equal(t, batchDML, writer.shouldGenBatchSQL(tableInfo, events))
					dmls, err := writer.prepareDMLs(events)
					require.NoError(t, err)
					defer dmlsPool.Put(dmls)
					require.ElementsMatch(t, []common.RowType{common.RowTypeInsert, common.RowTypeDelete}, dmls.rowTypes,
						"INSERT and DELETE of distinct composite keys must both survive")
					require.Len(t, dmls.sqls, 2)
					require.Len(t, dmls.values, 2)
					for i, rowType := range dmls.rowTypes {
						if rowType == common.RowTypeInsert {
							verb := "INSERT"
							if safeMode {
								verb = "REPLACE"
							}
							require.Equal(t, verb+" INTO `test`.`t` (`a`,`b`) VALUES (?,?)", dmls.sqls[i])
							require.Equal(t, []any{[]byte(tc.insertKey[0]), []byte(tc.insertKey[1])}, dmls.values[i])
						} else {
							require.Equal(t, []any{[]byte(tc.deleteKey[0]), []byte(tc.deleteKey[1])}, dmls.values[i])
						}
					}
				})
			}
		}
	}
}

func TestGenInsertSQLFromRowsMatchesSQLModel(t *testing.T) {
	t.Parallel()

	idFT := types.NewFieldType(tidbmysql.TypeLong)
	idFT.AddFlag(tidbmysql.PriKeyFlag | tidbmysql.NotNullFlag)
	intFT := types.NewFieldType(tidbmysql.TypeLong)
	varFT := types.NewFieldType(tidbmysql.TypeVarchar)
	varFT.SetCharset("utf8mb4")
	varFT.SetCollate("utf8mb4_bin")

	tableInfo := common.WrapTableInfo("test", &tidbmodel.TableInfo{
		ID:         300,
		Name:       ast.NewCIStr("t_gen_ins"),
		PKIsHandle: true,
		Columns: []*tidbmodel.ColumnInfo{
			{ID: 1, Offset: 0, Name: ast.NewCIStr("id"), State: tidbmodel.StatePublic, FieldType: *idFT},
			{ID: 2, Offset: 1, Name: ast.NewCIStr("g_virt"), State: tidbmodel.StatePublic, GeneratedExprString: "id + 1", FieldType: *intFT},
			{ID: 3, Offset: 2, Name: ast.NewCIStr("g_stored"), State: tidbmodel.StatePublic, GeneratedExprString: "id * 2", GeneratedStored: true, FieldType: *intFT},
			{ID: 4, Offset: 3, Name: ast.NewCIStr("s"), State: tidbmodel.StatePublic, FieldType: *varFT},
		},
	})

	chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 2)
	chk.AppendInt64(0, -5)
	chk.AppendInt64(1, -4)
	chk.AppendInt64(2, -10)
	chk.AppendString(3, "hello")
	chk.AppendInt64(0, 10)
	chk.AppendInt64(1, 11)
	chk.AppendInt64(2, 20)
	chk.AppendNull(3)

	rows := []commonEvent.RowChange{
		{Row: chk.GetRow(0), RowType: common.RowTypeInsert},
		{Row: chk.GetRow(1), RowType: common.RowTypeInsert},
	}

	modelChanges := make([]*sqlmodel.RowChange, 0, len(rows))
	for i := range rows {
		args := getArgsWithGeneratedColumn(&rows[i].Row, tableInfo)
		modelChanges = append(modelChanges, sqlmodel.NewRowChange(&tableInfo.TableName, nil, nil, args, tableInfo, nil, nil))
	}

	w := &Writer{cfg: New()}
	for _, inSafeMode := range []bool{false, true} {
		tp := sqlmodel.DMLInsert
		if inSafeMode {
			tp = sqlmodel.DMLReplace
		}
		wantSQL, wantArgs := sqlmodel.GenInsertSQL(tp, modelChanges...)
		gotSQL, gotArgs := w.genInsertSQLFromRows(rows, tableInfo, inSafeMode)
		require.Equal(t, wantSQL, gotSQL)
		require.Equal(t, wantArgs, gotArgs)
	}
}
