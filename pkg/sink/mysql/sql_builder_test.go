// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// This table has 45 columns
var preCreateTableSQL = `create table t (
	id          int primary key auto_increment,

	c_tinyint   tinyint   null,
	c_smallint  smallint  null,
	c_mediumint mediumint null,
	c_int       int       null,
	c_bigint    bigint    null,

	c_unsigned_tinyint   tinyint   unsigned null,
	c_unsigned_smallint  smallint  unsigned null,
	c_unsigned_mediumint mediumint unsigned null,
	c_unsigned_int       int       unsigned null,
	c_unsigned_bigint    bigint    unsigned null,

	c_float   float   null,
	c_double  double  null,
	c_decimal decimal null,
	c_decimal_2 decimal(10, 4) null,

	c_unsigned_float     float unsigned   null,
	c_unsigned_double    double unsigned  null,
	c_unsigned_decimal   decimal unsigned null,
	c_unsigned_decimal_2 decimal(10, 4) unsigned null,

	c_date      date      null,
	c_datetime  datetime  null,
	c_timestamp timestamp null,
	c_time      time      null,
	c_year      year      null,

	c_tinytext   tinytext      null,
	c_text       text          null,
	c_mediumtext mediumtext    null,
	c_longtext   longtext      null,

	c_tinyblob   tinyblob      null,
	c_blob       blob          null,
	c_mediumblob mediumblob    null,
	c_longblob   longblob      null,

	c_char       char(16)      null,
	c_varchar    varchar(16)   null,
	c_binary     binary(16)    null,
	c_varbinary  varbinary(16) null,

	c_enum enum ('a','b','c') null,
	c_set  set ('a','b','c')  null,
	c_bit  bit(64)            null,
	c_json json               null,

 -- gbk dmls
	name varchar(128) CHARACTER SET gbk,
	country char(32) CHARACTER SET gbk,
	city varchar(64),
	description text CHARACTER SET gbk,
	image tinyblob
 );`

var preInsertDataSQL = `insert into t values (
	2,
	1, 2, 3, 4, 5,
	1, 2, 3, 4, 5,
	2020.0202, 2020.0303,
	  2020.0404, 2021.1208,
	3.1415, 2.7182, 8000, 179394.233,
	'2020-02-20', '2020-02-20 02:20:20', '2020-02-20 02:20:20', '02:20:20', '2020',
	'89504E470D0A1A0A', '89504E470D0A1A0A', '89504E470D0A1A0A', '89504E470D0A1A0A',
	x'89504E470D0A1A0A', x'89504E470D0A1A0A', x'89504E470D0A1A0A', x'89504E470D0A1A0A',
	'89504E470D0A1A0A', '89504E470D0A1A0A', x'89504E470D0A1A0A', x'89504E470D0A1A0A',
	'b', 'b,c', b'1000001', '{
"key1": "value1",
"key2": "value2",
"key3": "123"
}',
	'测试', "中国", "上海", "你好,世界", 0xC4E3BAC3CAC0BDE7
);`

func getRowForTest(t testing.TB) (insert, delete, update commonEvent.RowChange, tableInfo *common.TableInfo) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	_ = helper.DDL2Job(preCreateTableSQL)

	event := helper.DML2Event("test", "t", preInsertDataSQL)
	require.NotNil(t, event)
	insert, ok := event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, insert)

	updateSQL := "update t set c_varchar = 'test2' where id = 1;"
	event = helper.DML2Event("test", "t", updateSQL)
	require.NotNil(t, event)
	update, ok = event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, update)
	update.PreRow = insert.Row
	update.RowType = common.RowTypeUpdate

	delete = commonEvent.RowChange{
		PreRow:  insert.Row,
		RowType: common.RowTypeDelete,
	}

	return insert, delete, update, event.TableInfo
}

func TestBuildInsert(t *testing.T) {
	insert, _, _, tableInfo := getRowForTest(t)

	exportedArgs := []interface{}{
		// int
		int64(2),
		// tinyint, smallint, mediumint, int, bigint
		int64(1), int64(2), int64(3), int64(4), int64(5),
		// unsigned tinyint, smallint, mediumint, int, bigint
		uint64(1), uint64(2), uint64(3), uint64(4), uint64(5),
		// float, double, decimal, decimal(10, 4)
		float32(2020.0201), float64(2020.0303), "2020", "2021.1208",
		// unsigned float, double, decimal, decimal(10, 4)
		float32(3.1415), float64(2.7182), "8000", "179394.2330",
		// date, datetime, timestamp, time, year
		"2020-02-20", "2020-02-20 02:20:20", "2020-02-20 02:20:20", "02:20:20", int64(2020),
		// tinytext, text, mediumtext, longtext
		"89504E470D0A1A0A", "89504E470D0A1A0A", "89504E470D0A1A0A", "89504E470D0A1A0A",
		// tinyblob, blob, mediumblob, longblob
		[]uint8{0x89, 0x50, 0x4e, 0x47, 0xd, 0xa, 0x1a, 0xa},
		[]uint8{0x89, 0x50, 0x4e, 0x47, 0xd, 0xa, 0x1a, 0xa},
		[]uint8{0x89, 0x50, 0x4e, 0x47, 0xd, 0xa, 0x1a, 0xa},
		[]uint8{0x89, 0x50, 0x4e, 0x47, 0xd, 0xa, 0x1a, 0xa},
		// char(16), varchar(16), binary(16), varbinary(16)
		"89504E470D0A1A0A", "89504E470D0A1A0A",
		[]uint8{0x89, 0x50, 0x4e, 0x47, 0xd, 0xa, 0x1a, 0xa, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0},
		[]uint8{0x89, 0x50, 0x4e, 0x47, 0xd, 0xa, 0x1a, 0xa},
		// enum, set, bit,
		uint64(2), uint64(6), uint64(65),
		// json
		"{\"key1\": \"value1\", \"key2\": \"value2\", \"key3\": \"123\"}",
		// gbk: varchar, char, text, text, tinyblob
		"测试", "中国", "上海", "你好,世界",
		[]uint8{0xc4, 0xe3, 0xba, 0xc3, 0xca, 0xc0, 0xbd, 0xe7},
	}

	// case 1: Convert to INSERT INTO
	exportedSQL := "INSERT INTO `test`.`t` (`id`,`c_tinyint`,`c_smallint`,`c_mediumint`,`c_int`,`c_bigint`,`c_unsigned_tinyint`,`c_unsigned_smallint`,`c_unsigned_mediumint`,`c_unsigned_int`,`c_unsigned_bigint`,`c_float`,`c_double`,`c_decimal`,`c_decimal_2`,`c_unsigned_float`,`c_unsigned_double`,`c_unsigned_decimal`,`c_unsigned_decimal_2`,`c_date`,`c_datetime`,`c_timestamp`,`c_time`,`c_year`,`c_tinytext`,`c_text`,`c_mediumtext`,`c_longtext`,`c_tinyblob`,`c_blob`,`c_mediumblob`,`c_longblob`,`c_char`,`c_varchar`,`c_binary`,`c_varbinary`,`c_enum`,`c_set`,`c_bit`,`c_json`,`name`,`country`,`city`,`description`,`image`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	sql, args := buildInsert(tableInfo, insert, false)
	require.Equal(t, exportedSQL, sql)
	require.Len(t, args, 45)
	require.Equal(t, exportedArgs, args)

	// case 2: Convert to REPLACE INTO
	exportedSQL = "REPLACE INTO `test`.`t` (`id`,`c_tinyint`,`c_smallint`,`c_mediumint`,`c_int`,`c_bigint`,`c_unsigned_tinyint`,`c_unsigned_smallint`,`c_unsigned_mediumint`,`c_unsigned_int`,`c_unsigned_bigint`,`c_float`,`c_double`,`c_decimal`,`c_decimal_2`,`c_unsigned_float`,`c_unsigned_double`,`c_unsigned_decimal`,`c_unsigned_decimal_2`,`c_date`,`c_datetime`,`c_timestamp`,`c_time`,`c_year`,`c_tinytext`,`c_text`,`c_mediumtext`,`c_longtext`,`c_tinyblob`,`c_blob`,`c_mediumblob`,`c_longblob`,`c_char`,`c_varchar`,`c_binary`,`c_varbinary`,`c_enum`,`c_set`,`c_bit`,`c_json`,`name`,`country`,`city`,`description`,`image`) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	sql, args = buildInsert(tableInfo, insert, true)
	require.Equal(t, exportedSQL, sql)
	require.Len(t, args, 45)
	require.Equal(t, exportedArgs, args)
}

func TestBuildDMLUsesRoutedTargetTable(t *testing.T) {
	insert, deleteRow, updateRow, tableInfo := getRowForTest(t)
	routedTableInfo := tableInfo.CloneWithRouting("target_db", "target_table")

	insertSQL, _ := buildInsert(routedTableInfo, insert, false)
	require.Contains(t, insertSQL, "INSERT INTO `target_db`.`target_table`")
	require.NotContains(t, insertSQL, "`test`.`t`")

	deleteSQL, _ := buildDelete(routedTableInfo, deleteRow)
	require.Contains(t, deleteSQL, "DELETE FROM `target_db`.`target_table`")
	require.NotContains(t, deleteSQL, "`test`.`t`")

	updateSQL, _ := buildUpdate(routedTableInfo, updateRow)
	require.Contains(t, updateSQL, "UPDATE `target_db`.`target_table`")
	require.NotContains(t, updateSQL, "`test`.`t`")
}

func TestBuildDelete(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	// case 1: delete data from table that has in column primary key
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	insertDataSQL := "insert into t values (1, 'test');"
	event := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, event)
	row, ok := event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, row)
	// Manually change row type to delete and set PreRow
	// We do this because the helper does not support delete operation
	row.RowType = common.RowTypeDelete
	row.PreRow = row.Row

	expectedSQL := "DELETE FROM `test`.`t` WHERE `id` = ? LIMIT 1"
	expectedArgs := []interface{}{int64(1)}

	sql, args := buildDelete(event.TableInfo, row)
	require.Equal(t, expectedSQL, sql)
	require.Len(t, args, 1)
	require.Equal(t, expectedArgs, args)

	// case 2: delete data from table that has explicit primary key
	createTableSQL = "create table t2 (id int, name varchar(32), primary key (id));"
	job = helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)
	insertDataSQL = "insert into t2 values (1, 'test');"
	event = helper.DML2Event("test", "t2", insertDataSQL)
	require.NotNil(t, event)
	row, ok = event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, row)
	row.RowType = common.RowTypeDelete
	row.PreRow = row.Row

	expectedSQL = "DELETE FROM `test`.`t2` WHERE `id` = ? LIMIT 1"
	expectedArgs = []interface{}{int64(1)}

	sql, args = buildDelete(event.TableInfo, row)
	require.Equal(t, expectedSQL, sql)
	require.Len(t, args, 1)
	require.Equal(t, expectedArgs, args)

	// case 3: delete data from table that has composite primary key
	createTableSQL = "create table t3 (id int, name varchar(32), primary key (id, name));"
	job = helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	insertDataSQL = "insert into t3 values (1, 'test');"
	event = helper.DML2Event("test", "t3", insertDataSQL)
	require.NotNil(t, event)
	row, ok = event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, row)
	row.RowType = common.RowTypeDelete
	row.PreRow = row.Row

	expectedSQL = "DELETE FROM `test`.`t3` WHERE `id` = ? AND `name` = ? LIMIT 1"
	expectedArgs = []interface{}{int64(1), "test"}

	sql, args = buildDelete(event.TableInfo, row)
	require.Equal(t, expectedSQL, sql)
	require.Len(t, args, 2)
	require.Equal(t, expectedArgs, args)

	// case 4: delete data from table that has composite not null uk
	createTableSQL = "create table t4 (id int, name varchar(32) not null, age int not null, unique key (age, name));"
	job = helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	insertDataSQL = "insert into t4 values (1, 'test', 20);"
	event = helper.DML2Event("test", "t4", insertDataSQL)
	require.NotNil(t, event)
	row, ok = event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, row)
	row.RowType = common.RowTypeDelete
	row.PreRow = row.Row

	expectedSQL = "DELETE FROM `test`.`t4` WHERE `name` = ? AND `age` = ? LIMIT 1"
	expectedArgs = []interface{}{"test", int64(20)}

	sql, args = buildDelete(event.TableInfo, row)
	require.Equal(t, expectedSQL, sql)
	require.Len(t, args, 2)
	require.Equal(t, expectedArgs, args)

	// case 5: delete data from table that has composite nullable uk
	createTableSQL = "create table t5 (id int, name varchar(32), age int, unique key (age, name));"
	job = helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	insertDataSQL = "insert into t5 values (1, 'test', 20);"
	event = helper.DML2Event("test", "t5", insertDataSQL)
	require.NotNil(t, event)
	row, ok = event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, row)
	row.RowType = common.RowTypeDelete
	row.PreRow = row.Row

	expectedSQL = "DELETE FROM `test`.`t5` WHERE `id` = ? AND `name` = ? AND `age` = ? LIMIT 1"
	expectedArgs = []interface{}{int64(1), "test", int64(20)}

	sql, args = buildDelete(event.TableInfo, row)
	require.Equal(t, expectedSQL, sql)
	require.Len(t, args, 3)
	require.Equal(t, expectedArgs, args)
}

func TestWhereSliceWithGeneratedUniqueKey(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	for _, tc := range []struct {
		table   string
		indexes string
		key     []string
		where   []string
		args    []any
	}{
		{
			table:   "virtual_only",
			indexes: "virtual not null, unique key (a, v)",
			where:   []string{"a", "x", "y"},
			args:    []any{int64(1), int64(20), int64(200)},
		},
		{
			table:   "with_partial_key",
			indexes: "virtual not null, unique key (v), unique key (a) where a < 0",
			where:   []string{"a", "x", "y"},
			args:    []any{int64(1), int64(20), int64(200)},
		},
		{
			table:   "with_partial_and_real_keys",
			indexes: "virtual not null, unique key (v), unique key (a) where a < 0, unique key (a, x)",
			key:     []string{"a", "x"},
			where:   []string{"a", "x"},
			args:    []any{int64(1), int64(20)},
		},
		{
			table:   "with_real_key",
			indexes: "virtual not null, unique key (a, v), unique key (a, x)",
			key:     []string{"a", "x"},
			where:   []string{"a", "x"},
			args:    []any{int64(1), int64(20)},
		},
		{
			table:   "stored_key",
			indexes: "stored not null, unique key (a, v)",
			key:     []string{"a", "v"},
			where:   []string{"a", "v"},
			args:    []any{int64(1), int64(20)},
		},
	} {
		t.Run(tc.table, func(t *testing.T) {
			helper.DDL2Job("create table " + tc.table +
				"(a int not null, x int not null, y int not null, v int as (x) " + tc.indexes + ")")
			event := helper.DML2Event("test", tc.table, "insert into "+tc.table+" (a,x,y) values (1,20,200)")
			row, ok := event.GetNextRow()
			require.True(t, ok)
			info := event.TableInfo
			columns, args := whereSlice(&row.Row, info)
			require.Equal(t, tc.where, columns)
			require.Equal(t, tc.args, args)
			require.Equal(t, tc.key != nil, info.IsEligible(false))
			require.True(t, info.IsEligible(true))
			require.Equal(t, tc.key, info.GetPrimaryKeyColumnNames())
			ids := info.GetOrderedHandleKeyColumnIDs()
			require.Len(t, ids, len(tc.key))
			for i, id := range ids {
				require.Equal(t, tc.key[i], info.ForceGetColumnName(id))
			}
			writer := &Writer{cfg: &Config{BatchDMLEnable: true, MaxTxnRow: 2, whereClause: "v2"}}
			require.Equal(t, tc.key != nil, writer.canBatchTable(info))
			if tc.key == nil {
				// Simulate an old sender that included v in the handle. Use
				// a private copy so the shared schema stays immutable.
				model := info.ToTiDBTableInfo().Clone()
				model.Columns[3].GeneratedStored = true
				legacy := common.NewTableInfo4Decoder("test", model)
				model.Columns[3].GeneratedStored = false
				require.True(t, legacy.IsHandleKey(model.Columns[3].ID))
				require.False(t, writer.canBatchTable(legacy))

				// The receiver can reuse a locally cached schema with no handle
				// while the eligibility bit still comes from the older sender.
				mixed := info.CloneWithRouting("", "")
				mixed.HasPKOrNotNullUK = true
				require.False(t, writer.canBatchTable(mixed))
				columns, args = whereSlice(&row.Row, legacy)
				require.Equal(t, tc.where, columns)
				require.Equal(t, tc.args, args)
				return
			}

			// Rows sharing the same prefix must remain distinct in a batch.
			next := helper.DML2Event("test", tc.table, "insert into "+tc.table+" (a,x,y) values (1,30,300)")
			second, ok := next.GetNextRow()
			require.True(t, ok)
			sqls, values, _ := writer.batchSingleTxnRowChanges([]commonEvent.RowChange{
				{RowType: common.RowTypeDelete, PreRow: row.Row},
				{RowType: common.RowTypeDelete, PreRow: second.Row},
			}, info, false)
			require.Len(t, sqls, 1)
			require.Contains(t, sqls[0], "WHERE (`a`,`"+tc.key[1]+"`) IN ((?,?),(?,?))")
			require.Equal(t, [][]any{{int64(1), int64(20), int64(1), int64(30)}}, values)
		})
	}
}

func TestDeleteWithUnfinishedOrPartialIndex(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	helper.DDL2Job("create table t(a int not null, x int not null, v int as (x) virtual not null, " +
		"unique key uk_v(v), unique key uk_a(a) where a < 0, unique key uk_ax(a, x))")

	for _, state := range []model.SchemaState{model.StateWriteOnly, model.StateWriteReorganization, model.StatePublic} {
		t.Run(state.String(), func(t *testing.T) {
			helper.Tk().MustExec("delete from t")
			helper.Tk().MustExec("insert into t(a,x) values (1,10)")
			event := helper.DML2Event("test", "t", "insert into t(a,x) values (1,20)")
			row, ok := event.GetNextRow()
			require.True(t, ok)
			source := event.TableInfo.ToTiDBTableInfo().Clone()
			if state != model.StatePublic {
				// Simulate an online ADD UNIQUE(a) before uniqueness is guaranteed.
				source.Indices[1].ConditionExprString = ""
				source.Indices[1].State = state
			}
			info := common.WrapTableInfo("test", source)
			del := commonEvent.RowChange{RowType: common.RowTypeDelete, PreRow: row.Row}
			sql, args := buildDelete(info, del)
			require.Equal(t, []any{int64(1), int64(20)}, args)

			redo := (&commonEvent.RedoRowEvent{TableInfo: info, PhysicalTableID: event.PhysicalTableID, Event: del}).ToRedoLog()
			data, err := redo.MarshalMsg(nil)
			require.NoError(t, err)
			var decoded commonEvent.RedoLog
			_, err = decoded.UnmarshalMsg(data)
			require.NoError(t, err)
			replayed := decoded.RedoRow.ToDMLEvent()
			defer replayed.PostFlush()
			require.Len(t, replayed.TableInfo.GetIndices(), 3, "keep unique indexes for conflict detection")
			require.Equal(t, []string{"a", "x"}, replayed.TableInfo.GetPrimaryKeyColumnNames())
			change, ok := replayed.GetNextRow()
			require.True(t, ok)
			replaySQL, replayArgs := buildDelete(replayed.TableInfo, change)
			require.Equal(t, sql, replaySQL)
			require.Equal(t, args, replayArgs)
			helper.Tk().MustExec(replaySQL, replayArgs...)
			helper.Tk().MustQuery("select x from t").Check(testkit.Rows("10"))

			// Old records have index offsets but no DDL states or predicates.
			// Replay must not promote a shorter, potentially unsafe index.
			redo.RedoRow.Row.HandleIndex = 0
			data, err = redo.MarshalMsg(nil)
			require.NoError(t, err)
			var legacy commonEvent.RedoLog
			_, err = legacy.UnmarshalMsg(data)
			require.NoError(t, err)
			fallback := legacy.RedoRow.ToDMLEvent()
			defer fallback.PostFlush()
			require.Empty(t, fallback.TableInfo.GetOrderedHandleKeyColumnIDs())
			change, ok = fallback.GetNextRow()
			require.True(t, ok)
			fallbackSQL, fallbackArgs := buildDelete(fallback.TableInfo, change)
			require.Equal(t, sql, fallbackSQL)
			require.Equal(t, args, fallbackArgs)
		})
	}
}

func TestBuildUpdate(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	// case 1: table has primary key
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	insertDataSQL := "insert into t values (1, 'test');"
	event := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, event)
	oldRow, ok := event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, oldRow)

	updateDataSQL := "update t set name = 'test2' where id = 1;"
	event = helper.DML2Event("test", "t", updateDataSQL)
	require.NotNil(t, event)
	row, ok := event.GetNextRow()
	require.True(t, ok)
	// Manually change row type to update and set PreRow
	row.PreRow = oldRow.Row
	row.RowType = common.RowTypeUpdate

	expectedSQL := "UPDATE `test`.`t` SET `id` = ?,`name` = ? WHERE `id` = ? LIMIT 1"
	expectedArgs := []interface{}{int64(1), "test2", int64(1)}
	sql, args := buildUpdate(event.TableInfo, row)
	require.Equal(t, expectedSQL, sql)
	require.Len(t, args, 3)
	require.Equal(t, expectedArgs, args)

	// case 2: table has not null uk
	createTableSQL = "create table t2 (id int, name varchar(32) not null, age int not null, unique key (age, name));"
	job = helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	insertDataSQL = "insert into t2 values (1, 'test', 20);"
	event = helper.DML2Event("test", "t2", insertDataSQL)
	require.NotNil(t, event)
	oldRow, ok = event.GetNextRow()
	require.True(t, ok)
	require.NotNil(t, oldRow)

	updateDataSQL = "update t2 set name = 'test2' where id = 1;"
	event = helper.DML2Event("test", "t2", updateDataSQL)
	require.NotNil(t, event)
	row, ok = event.GetNextRow()
	require.True(t, ok)
	// Manually change row type to update and set PreRow
	row.PreRow = oldRow.Row
	row.RowType = common.RowTypeUpdate

	expectedSQL = "UPDATE `test`.`t2` SET `id` = ?,`name` = ?,`age` = ? WHERE `name` = ? AND `age` = ? LIMIT 1"
	expectedArgs = []interface{}{int64(1), "test2", int64(20), "test", int64(20)}
	sql, args = buildUpdate(event.TableInfo, row)
	require.Equal(t, expectedSQL, sql)
	require.Len(t, args, 5)
	require.Equal(t, expectedArgs, args)
}

func TestPutPreparedDMLs(t *testing.T) {
	t.Parallel()

	putPreparedDMLs(nil)

	normal := &preparedDMLs{
		sqls:            []string{"INSERT INTO t VALUES (?)"},
		values:          [][]any{{1}},
		rowTypes:        []common.RowType{common.RowTypeInsert},
		tsPairs:         []tsPair{{startTs: 1, commitTs: 2}},
		rowCount:        1,
		approximateSize: 64,
	}
	normal.reset()
	require.Empty(t, normal.sqls)
	require.Empty(t, normal.values)
	require.Empty(t, normal.rowTypes)
	require.Empty(t, normal.tsPairs)
	require.Zero(t, normal.rowCount)
	require.Zero(t, normal.approximateSize)
	require.Empty(t, normal.sqls[:1][0])
	require.Nil(t, normal.values[:1][0])
	require.Zero(t, normal.rowTypes[:1][0])
	require.Zero(t, normal.tsPairs[:1][0])
	putPreparedDMLs(normal)

	oversized := &preparedDMLs{
		sqls:   make([]string, 1, maxRetainedPreparedDMLCap+1),
		values: [][]any{{1}},
	}
	oversized.sqls[0] = "keep"
	putPreparedDMLs(oversized)
	require.Len(t, oversized.sqls, 1)
	require.Equal(t, "keep", oversized.sqls[0])
	require.Len(t, oversized.values, 1)
}
