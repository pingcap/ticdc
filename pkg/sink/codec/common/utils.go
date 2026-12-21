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

package common

import (
	"database/sql/driver"
	"slices"
	"sync"
	"testing"

	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

// NewLargeEvent4Test creates large events for test
func NewLargeEvent4Test(t *testing.T) (*commonEvent.DDLEvent, *commonEvent.RowEvent, *commonEvent.RowEvent, *commonEvent.RowEvent) {
	largeEventMu.Lock()
	defer largeEventMu.Unlock()
	if largeEvent == nil {
		largeEvent = buildLargeEvent4Test(t)
	}
	// Return copies, so that a test assigning to the events cannot affect the
	// other tests of the package.
	ddlEvent := *largeEvent.ddlEvent
	ddlEvent.NeedAddedTables = slices.Clone(largeEvent.ddlEvent.NeedAddedTables)
	insertEvent := *largeEvent.insertEvent
	updateEvent := *largeEvent.updateEvent
	deleteEvent := *largeEvent.deleteEvent
	return &ddlEvent, &insertEvent, &updateEvent, &deleteEvent
}

// largeEvent holds the events returned by buildLargeEvent4Test. Building them
// bootstraps a TiDB mock store, which is expensive, and every codec test needs
// the same events, so they are built once per test binary.
var (
	largeEventMu sync.Mutex
	largeEvent   *largeEvent4Test
)

type largeEvent4Test struct {
	ddlEvent    *commonEvent.DDLEvent
	insertEvent *commonEvent.RowEvent
	updateEvent *commonEvent.RowEvent
	deleteEvent *commonEvent.RowEvent
}

func buildLargeEvent4Test(t *testing.T) *largeEvent4Test {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	sql := `create table test.t(
    	t tinyint,
		tu1 tinyint unsigned default 1 primary key,
		tu2 tinyint unsigned default 2,
		tu3 tinyint unsigned default 3,
		tu4 tinyint unsigned default 4,
		s smallint default 5,
		su1 smallint unsigned default 6,
		su2 smallint unsigned default 7,
		su3 smallint unsigned default 8,
		su4 smallint unsigned default 9,
		m mediumint default 10,
		mu1 mediumint unsigned default 11,
		mu2 mediumint unsigned default 12,
		mu3 mediumint unsigned default 13,
		mu4 mediumint unsigned default 14,
		i int default 15,
		iu1 int unsigned default 16,
		iu2 int unsigned default 17,
		iu3 int unsigned default 18,
		iu4 int unsigned default 19,
		bi bigint default 20,
		biu1 bigint unsigned default 21,
		biu2 bigint unsigned default 22,
		biu3 bigint unsigned default 23,
		biu4 bigint unsigned default 24,
		floatT float default 3.14,
		doubleT double default 2.7182818284,
	 	decimalT decimal(12, 6) default 179394.2333,
	 	floatTu float unsigned default 3.14,
		doubleTu double unsigned default 2.7182818284,
	 	decimalTu decimal(12, 6) unsigned default 179394.2333,
	 	decimalTu2 decimal(5, 4) unsigned default 3.1415,
	 	varcharT varchar(255) default '测试Varchar default',
	 	charT char(255) default '测试Char default',
	 	binaryT binary(255) default '测试Binary default',
	 	varbinaryT varbinary(255) default '测试varbinary default',
	 	tinytextT tinytext,
	 	textT text,
	 	mediumtextT mediumtext,
	 	longtextT longtext,
	 	tinyblobT tinyblob,
	 	blobT blob,
	 	mediumblobT mediumblob,
	 	longblobT longblob,
	 	dateT date default '2023-12-27',
	 	datetimeT datetime default '2023-12-27 12:27:23',
	 	timestampT timestamp default now(),
	 	timestampT2 timestamp(6) default '2024-03-11 08:51:01.461270',
	 	timeT time default '12:27:23',
	 	yearT year default 2023,
	 	enumT enum('a', 'b', 'c') default 'b',
	 	setT set('a', 'b', 'c') default 'c',
	 	bitT bit(10) default b'1010101010',
		vectorT vector(5),
	 	jsonT json)`
	job := helper.DDL2Job(sql)

	sql = `insert into test.t values(
		127,
		127,
		128,
		0,
		null,
		32767,
		32767,
		32768,
		0,
		null,
		8388607,
		8388607,
		8388608,
		0,
		null,
		2147483647,
		2147483647,
		2147483648,
		0,
		null,
		9223372036854775807,
		9223372036854775807,
		9223372036854775808,
		0,
		null,
		3.14,
		2.71,
		2333.654321,
		3.14,
		2.71,
		2333.123456,
        1.7371,
		'测试Varchar',
		'测试String',
		'测试Binary',
		'测试varbinary',
		'测试Tinytext',
		'测试text',
		'测试mediumtext',
		'测试longtext',
		'测试tinyblob',
		'测试blob',
		'测试mediumblob',
		'测试longblob',
		'2020-02-20',
		'2020-02-20 02:20:20',
		'2020-02-20 10:20:20',
	    '2024-03-11 08:51:01.461270',
		'02:20:20',
		2020,
		'a',
		'b',
		65,
		'[1,2,3,4,5]',
		'{"key1": "value1"}')`
	dmlEvent := helper.DML2Event("test", "t", sql)

	insert, ok := dmlEvent.GetNextRow()
	require.Equal(t, ok, true)
	insertEvent := &commonEvent.RowEvent{
		PhysicalTableID: dmlEvent.PhysicalTableID,
		StartTs:         dmlEvent.StartTs,
		CommitTs:        dmlEvent.CommitTs,
		TableInfo:       dmlEvent.TableInfo,
		Event:           insert,
		ColumnSelector:  columnselector.NewDefaultColumnSelector(),
		Checksum:        insert.Checksum,
	}
	update := commonEvent.RowChange{
		PreRow: insert.Row,
		Row:    insert.Row,
	}
	updateEvent := &commonEvent.RowEvent{
		PhysicalTableID: dmlEvent.PhysicalTableID,
		StartTs:         dmlEvent.StartTs,
		CommitTs:        dmlEvent.CommitTs,
		TableInfo:       dmlEvent.TableInfo,
		Event:           update,
		ColumnSelector:  columnselector.NewDefaultColumnSelector(),
		Checksum:        update.Checksum,
	}
	delete := commonEvent.RowChange{
		PreRow: insert.Row,
		Row:    insert.PreRow,
	}
	deleteEvent := &commonEvent.RowEvent{
		PhysicalTableID: dmlEvent.PhysicalTableID,
		StartTs:         dmlEvent.StartTs,
		CommitTs:        dmlEvent.CommitTs,
		TableInfo:       dmlEvent.TableInfo,
		Event:           delete,
		ColumnSelector:  columnselector.NewDefaultColumnSelector(),
		Checksum:        delete.Checksum,
	}

	ddlEvent := &commonEvent.DDLEvent{
		Query:      job.Query,
		SchemaName: job.SchemaName,
		Type:       byte(job.Type),
		TableName:  job.TableName,
		FinishedTs: 1,
		TableInfo:  helper.GetTableInfo(job),
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{{TableID: 1, SchemaID: 1}},
	}
	return &largeEvent4Test{
		ddlEvent:    ddlEvent,
		insertEvent: insertEvent,
		updateEvent: updateEvent,
		deleteEvent: deleteEvent,
	}
}

// NewRoutedTableInfo4Test creates a small routed table info shared by codec tests.
func NewRoutedTableInfo4Test() *commonType.TableInfo {
	idFieldType := types.NewFieldType(mysql.TypeLong)
	idFieldType.SetFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	nameFieldType := types.NewFieldType(mysql.TypeVarchar)
	nameFieldType.SetFlen(32)

	return commonType.WrapTableInfo("source_db", &model.TableInfo{
		ID:       20,
		Name:     ast.NewCIStr("source_table"),
		UpdateTS: 100,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				FieldType: *idFieldType,
				State:     model.StatePublic,
				Offset:    0,
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("name"),
				FieldType: *nameFieldType,
				State:     model.StatePublic,
				Offset:    1,
			},
		},
	}).CloneWithRouting("target_db", "target_table")
}

// NewRoutedDMLEvent4Test creates an insert DML whose source table is routed to target_db.target_table.
func NewRoutedDMLEvent4Test() *commonEvent.DMLEvent {
	tableInfo := NewRoutedTableInfo4Test()
	event := commonEvent.NewDMLEvent(
		commonType.NewDispatcherID(),
		tableInfo.TableName.TableID,
		1,
		2,
		tableInfo,
	)
	rows := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1)
	rows.AppendRow(chunk.MutRowFromValues(int64(1), "alice").ToRow())
	event.SetRows(rows)
	event.RowTypes = append(event.RowTypes, commonType.RowTypeInsert)
	event.RowKeys = append(event.RowKeys, []byte("row-key"))
	event.Length = 1
	event.TableInfoVersion = tableInfo.GetUpdateTS()
	return event
}

// NewRoutedRowEvent4Test creates a row event whose source table is routed to target_db.target_table.
func NewRoutedRowEvent4Test() *commonEvent.RowEvent {
	dml := NewRoutedDMLEvent4Test()
	row, ok := dml.GetNextRow()
	dml.Rewind()
	if !ok {
		panic("routed dml test event has no row")
	}
	return &commonEvent.RowEvent{
		TableInfo:      dml.TableInfo,
		CommitTs:       dml.CommitTs,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}
}

// NewRoutedDDLEvent4Test creates a routed CREATE TABLE DDL event.
func NewRoutedDDLEvent4Test() *commonEvent.DDLEvent {
	tableInfo := NewRoutedTableInfo4Test()
	sourceDDL := &commonEvent.DDLEvent{
		Version:    commonEvent.DDLEventVersion1,
		Type:       byte(model.ActionCreateTable),
		SchemaName: "source_db",
		TableName:  "source_table",
		Query:      "CREATE TABLE `source_db`.`source_table` (`id` INT PRIMARY KEY, `name` VARCHAR(32))",
		TableInfo:  tableInfo,
		FinishedTs: 100,
	}
	return commonEvent.NewRoutedDDLEvent(
		sourceDDL,
		"CREATE TABLE `target_db`.`target_table` (`id` INT PRIMARY KEY, `name` VARCHAR(32))",
		"target_db",
		"target_table",
		"",
		"",
		tableInfo,
		nil,
		nil,
	)
}

// LargeColumnKeyValues returns the key values of large columns
func LargeColumnKeyValues() ([]string, []driver.Value) {
	names := make([]string, 0, len(LargeTableColumns))
	values := make([]driver.Value, 0, len(LargeTableColumns))
	for key, value := range LargeTableColumns {
		names = append(names, key)
		values = append(values, driver.Value(value))
	}
	return names, values
}

// LargeTableColumns is the columns of large table
var LargeTableColumns = map[string]interface{}{
	"t":           []uint8("127"),
	"tu1":         []uint8("127"),
	"tu2":         []uint8("128"),
	"tu3":         []uint8("0"),
	"tu4":         nil,
	"s":           []uint8("32767"),
	"su1":         []uint8("32767"),
	"su2":         []uint8("32768"),
	"su3":         []uint8("0"),
	"su4":         nil,
	"m":           []uint8("8388607"),
	"mu1":         []uint8("8388607"),
	"mu2":         []uint8("8388608"),
	"mu3":         []uint8("0"),
	"mu4":         nil,
	"i":           []uint8("2147483647"),
	"iu1":         []uint8("2147483647"),
	"iu2":         []uint8("2147483648"),
	"iu3":         []uint8("0"),
	"iu4":         nil,
	"bi":          []uint8("9223372036854775807"),
	"biu1":        []uint8("9223372036854775807"),
	"biu2":        []uint8("9223372036854775808"),
	"biu3":        []uint8("0"),
	"biu4":        nil,
	"floatT":      []uint8("3.14"),
	"doubleT":     []uint8("2.71"),
	"decimalT":    []uint8("2333.654321"),
	"floatTu":     []uint8("3.14"),
	"doubleTu":    []uint8("2.71"),
	"decimalTu":   []uint8("2333.123456"),
	"decimalTu2":  []uint8("1.7371"),
	"varcharT":    []uint8("测试Varchar"),
	"charT":       []uint8("测试String"),
	"binaryT":     []uint8("测试Binary"),
	"varbinaryT":  []uint8("测试varbinary"),
	"tinytextT":   []uint8("测试Tinytext"),
	"textT":       []uint8("测试text"),
	"mediumtextT": []uint8("测试mediumtext"),
	"longtextT":   []uint8("测试longtext"),
	"tinyblobT":   []uint8("测试tinyblob"),
	"blobT":       []uint8("测试blob"),
	"mediumblobT": []uint8("测试mediumblob"),
	"longblobT":   []uint8("测试longblob"),
	"dateT":       []uint8("2020-02-20"),
	"datetimeT":   []uint8("2020-02-20 02:20:20"),
	"timestampT":  []uint8("2020-02-20 10:20:20"),
	"timestampT2": []uint8("2024-03-11 08:51:01.461270"),
	"timeT":       []uint8("02:20:20"),
	"yearT":       []uint8("2020"),
	"enumT":       []uint8("a"),
	"setT":        []uint8("b"),
	"bitT":        []uint8{65},
	"vectorT":     []uint8("[1,2,3,4,5]"),
	"jsonT":       []uint8("{\"key1\": \"value1\"}"),
}

// EncodeSBTestMessages4Test encodes 16 4-column sbtest1 INSERT rows using enc.
// When flushPerRow is true, Build is called after each row (yielding 16 messages).
func EncodeSBTestMessages4Test(tb testing.TB, enc EventEncoder, flushPerRow bool) []*Message {
	tb.Helper()
	intFT := types.NewFieldType(mysql.TypeLong)
	intFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	varFT := types.NewFieldType(mysql.TypeVarchar)
	tInfo := commonType.WrapTableInfo("test", &model.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("sbtest1"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("k"), Offset: 1, FieldType: *intFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 3, Name: ast.NewCIStr("c"), Offset: 2, FieldType: *varFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 4, Name: ast.NewCIStr("pad"), Offset: 3, FieldType: *varFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
		},
	})
	var msgs []*Message
	for i := range 16 {
		chk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 1)
		chk.AppendInt64(0, int64(i+1))
		chk.AppendInt64(1, int64(i*10))
		chk.AppendString(2, "68487932199-96439406143-93774651418-31628894025-83583369881")
		chk.AppendString(3, "29073486737-43615416984-26334895781-01146693622-56160255175")
		require.NoError(tb, enc.AppendRowChangedEvent(tb.Context(), "topic", &commonEvent.RowEvent{
			TableInfo:      tInfo,
			CommitTs:       uint64(1000 + i),
			Event:          commonEvent.RowChange{Row: chk.GetRow(0), RowType: commonType.RowTypeInsert},
			ColumnSelector: columnselector.NewDefaultColumnSelector(),
			Callback:       func() {},
		}))
		if flushPerRow {
			msgs = append(msgs, enc.Build()...)
		}
	}
	if !flushPerRow {
		msgs = enc.Build()
	}
	return msgs
}
