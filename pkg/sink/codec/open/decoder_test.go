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

package open

import (
	"database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	tiTypes "github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestDecoderReusesTableInfo(t *testing.T) {
	d := &decoder{config: common.NewConfig(config.ProtocolOpen), cache: common.NewTableInfoProvider()}
	key := &messageKey{Schema: "test", Table: "t", Ts: 100}
	cols := map[string]column{"id": {Type: mysql.TypeLong, Flag: primaryKeyFlag, Value: json.Number("1")}}
	first := d.queryTableInfo(key, &messageRow{Update: cols})
	_, cached := d.cache.ReadAt(key.Schema, key.Table, key.Ts)
	require.Equal(t, mysql.TypeLong, cached.GetColumns()[0].GetType())
	cols["id"] = column{Type: mysql.TypeLong, Flag: primaryKeyFlag, Value: json.Number("2")}
	require.Same(t, first, d.queryTableInfo(key, &messageRow{Update: cols}))
	// DDL messages can be repeated or arrive out of timestamp order.
	for _, ts := range []uint64{300, 200, 200} {
		k, v, err := encodeDDLEvent(&commonEvent.DDLEvent{
			SchemaName: "test", TableName: "t", FinishedTs: ts,
			Type: byte(timodel.ActionModifyColumn), Query: "alter table test.t modify id bigint primary key",
		}, d.config)
		require.NoError(t, err)
		d.AddKeyValue(k, v)
		typ, ok := d.HasNext()
		require.True(t, ok)
		require.Equal(t, common.MessageTypeDDL, typ)
		d.NextDDLEvent()
	}
	key.Ts = 200
	require.Same(t, first, d.queryTableInfo(key, &messageRow{Update: cols}))
	key.Ts = 201
	cols["id"] = column{Type: mysql.TypeLonglong, Flag: primaryKeyFlag}
	second := d.queryTableInfo(key, &messageRow{Update: cols})
	require.NotSame(t, first, second)
	require.Equal(t, mysql.TypeLonglong, second.GetColumns()[0].GetType())
	key.Ts = 250
	require.Same(t, second, d.queryTableInfo(key, &messageRow{Update: cols}))
	key.Ts = 100
	cols["id"] = column{Type: mysql.TypeLong, Flag: primaryKeyFlag, Value: json.Number("1")}
	require.Same(t, first, d.queryTableInfo(key, &messageRow{Update: cols}))
	require.Equal(t, mysql.TypeLong, first.GetColumns()[0].GetType())
}

func TestRenameTableInvalidatesCachedTableInfo(t *testing.T) {
	d := &decoder{config: common.NewConfig(config.ProtocolOpen), cache: common.NewTableInfoProvider()}
	key := &messageKey{Schema: "test", Table: "a", Ts: 100}
	cols := map[string]column{"id": {Type: mysql.TypeLong, Flag: primaryKeyFlag, Value: json.Number("1")}}
	first := d.queryTableInfo(key, &messageRow{Update: cols})
	require.Same(t, first, d.queryTableInfo(key, &messageRow{Update: cols}))

	k, v, err := encodeDDLEvent(&commonEvent.DDLEvent{
		SchemaName: "test", TableName: "a", FinishedTs: 200,
		Type: byte(timodel.ActionRenameTable), Query: "rename table test.a to test.b",
	}, d.config)
	require.NoError(t, err)
	d.AddKeyValue(k, v)
	typ, ok := d.HasNext()
	require.True(t, ok)
	require.Equal(t, common.MessageTypeDDL, typ)
	d.NextDDLEvent()

	// A row at the DDL commit ts still reads the previous layout.
	require.Same(t, first, d.queryTableInfo(key, &messageRow{Update: cols}))
	// Rows after the DDL rebuild, even when they arrive under the old name.
	key.Ts = 201
	cols["e"] = column{Type: mysql.TypeVarchar}
	second := d.queryTableInfo(key, &messageRow{Update: cols})
	require.NotSame(t, first, second)
	require.Len(t, second.GetColumns(), 2)
}

func TestDeleteReusesCompleteTableInfo(t *testing.T) {
	d := &decoder{cache: common.NewTableInfoProvider()}
	key := &messageKey{Schema: "test", Table: "t", Ts: 100}
	handle := map[string]column{"id": {Type: mysql.TypeLong, Flag: primaryKeyFlag, Value: json.Number("1")}}
	// Neither a cold key-only delete nor a handle-key-only snapshot seeds the full-table cache.
	cold := d.queryTableInfo(key, &messageRow{Delete: handle})
	require.Len(t, cold.GetColumns(), 1)
	_, cached := d.cache.ReadAt(key.Schema, key.Table, key.Ts)
	require.Nil(t, cached)
	ohk := d.queryTableInfo(&messageKey{Schema: "test", Table: "t", Ts: 100, OnlyHandleKey: true}, &messageRow{Update: handle})
	require.Len(t, ohk.GetColumns(), 1)
	_, cached = d.cache.ReadAt(key.Schema, key.Table, key.Ts)
	require.Nil(t, cached)
	cols := map[string]column{
		"id": handle["id"],
		"v":  {Type: mysql.TypeVarchar, Value: "value"},
	}
	full := d.queryTableInfo(key, &messageRow{Update: cols})
	deleted := d.assembleDMLEvent(key, &messageRow{Delete: handle})
	require.Same(t, full, deleted.TableInfo)
	row := deleted.Rows.GetRow(0)
	require.Equal(t, int64(1), commonType.ExtractColVal(&row, full.GetColumns()[0], 0))
	require.True(t, row.IsNull(1))
}

func TestHandleKeyOnlyPreservesEnumSetTypes(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	d := &decoder{upstreamTiDB: db, cache: common.NewTableInfoProvider()}
	key := &messageKey{Schema: "test", Table: "t", Ts: 100}
	cols := map[string]column{
		"id": {Type: mysql.TypeLong, Flag: primaryKeyFlag, Value: json.Number("1")},
		"e":  {Type: mysql.TypeEnum, Value: json.Number("1")},
		"s":  {Type: mysql.TypeSet, Value: json.Number("3")},
	}
	insert := d.assembleDMLEvent(key, &messageRow{Update: cols})
	for _, ts := range []string{"99", "100"} {
		mock.ExpectExec("set @@tidb_snapshot=" + ts).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectQuery(regexp.QuoteMeta("select CAST(`e` AS UNSIGNED) AS `e`,`id`,CAST(`s` AS UNSIGNED) AS `s` from `test`.`t` where `id` = ?")).
			WithArgs("1").
			WillReturnRows(sqlmock.NewRows([]string{"e", "id", "s"}).AddRow(int64(2), int64(1), []byte("9223372036854775808")))
	}
	update := d.assembleHandleKeyOnlyDMLEvent(t.Context(), key, &messageRow{
		Update: map[string]column{"id": cols["id"]}, PreColumns: map[string]column{"id": cols["id"]},
	})
	require.NoError(t, mock.ExpectationsWereMet())
	require.Same(t, insert.TableInfo, update.TableInfo)
	// A batch can use the first event's table info to read every later row.
	for i := range update.Rows.NumRows() {
		row := update.Rows.GetRow(i)
		require.Equal(t, uint64(2), commonType.ExtractColVal(&row, insert.TableInfo.GetColumns()[0], 0))
		require.Equal(t, uint64(1)<<63, commonType.ExtractColVal(&row, insert.TableInfo.GetColumns()[2], 2))
	}
}

func TestHandleKeyOnlyColdCache(t *testing.T) {
	for _, nullable := range []bool{false, true} {
		t.Run(fmt.Sprint(nullable), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			d := &decoder{upstreamTiDB: db, cache: common.NewTableInfoProvider()}
			// The new interval must discover its own schema even with an old
			// interval already cached for this table.
			oldKey := &messageKey{Schema: "test", Table: "t", Ts: 50}
			oldInfo := d.queryTableInfo(oldKey, &messageRow{Update: map[string]column{
				"id": {Type: mysql.TypeLong, Flag: primaryKeyFlag},
				"e":  {Type: mysql.TypeVarchar},
			}})
			d.cache.AddDDL("test", "t", 90)
			mock.ExpectExec("set @@tidb_snapshot=100").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectQuery(regexp.QuoteMeta("select * from `test`.`t` where `id` = ?")).
				WithArgs("1").
				WillReturnRows(sqlmock.NewRowsWithColumnDefinition(
					sqlmock.NewColumn("e").OfType("ENUM", "").Nullable(true),
					sqlmock.NewColumn("id").OfType("INT", int64(0)),
				).AddRow("second", int64(1)))
			var enumValue driver.Value = int64(2)
			if nullable {
				enumValue = nil
			}
			mock.ExpectExec("set @@tidb_snapshot=100").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectQuery(regexp.QuoteMeta("select CAST(`e` AS UNSIGNED) AS `e`,`id` from `test`.`t` where `id` = ?")).
				WithArgs("1").
				WillReturnRows(sqlmock.NewRows([]string{"e", "id"}).AddRow(enumValue, int64(1)))
			event := d.assembleHandleKeyOnlyDMLEvent(t.Context(), &messageKey{Schema: "test", Table: "t", Ts: 100}, &messageRow{Update: map[string]column{
				"id": {Type: mysql.TypeLong, Flag: primaryKeyFlag, Value: json.Number("1")},
			}})
			require.NoError(t, mock.ExpectationsWereMet())
			require.Equal(t, mysql.TypeEnum, event.TableInfo.GetColumns()[0].GetType())
			require.NotSame(t, oldInfo, event.TableInfo)
			require.Equal(t, mysql.TypeVarchar, oldInfo.GetColumns()[0].GetType())
			row := event.Rows.GetRow(0)
			got := commonType.ExtractColVal(&row, event.TableInfo.GetColumns()[0], 0)
			if nullable {
				require.Nil(t, got)
			} else {
				require.Equal(t, uint64(2), got)
			}
		})
	}
}

func assertRowsEqual(
	t *testing.T,
	expected commonEvent.RowChange,
	expectedInfo *commonType.TableInfo,
	actual commonEvent.RowChange,
	actualInfo *commonType.TableInfo,
) {
	t.Helper()
	require.Equal(t, expected.RowType, actual.RowType)
	require.Equal(t, expected.Row.IsEmpty(), actual.Row.IsEmpty())
	require.Equal(t, expected.PreRow.IsEmpty(), actual.PreRow.IsEmpty())
	common.CompareRow(t, expected, expectedInfo, actual, actualInfo)
}

func assertFastColTokensCleared(t *testing.T, cols []fastCol) {
	t.Helper()
	for idx, fc := range cols {
		require.Nil(t, fc.raw, "col %d raw not cleared", idx)
		require.Nil(t, fc.rawToken, "col %d rawToken not cleared", idx)
	}
}

func TestOpenFastDecodeMatchesSlowPath(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolOpen)
	cfg.OpenOutputOldValue = true

	intFT := types.NewFieldType(mysql.TypeLong)
	intFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	uintFT := types.NewFieldType(mysql.TypeLonglong)
	uintFT.AddFlag(mysql.UnsignedFlag)
	strFT := types.NewFieldType(mysql.TypeVarchar)
	binFT := types.NewFieldType(mysql.TypeVarchar)
	binFT.SetCharset("binary")
	binFT.SetCollate("binary")
	binFT.AddFlag(mysql.BinaryFlag)
	blobFT := types.NewFieldType(mysql.TypeBlob)
	dblFT := types.NewFieldType(mysql.TypeDouble)
	decFT := types.NewFieldType(mysql.TypeNewDecimal)
	tsFT := types.NewFieldType(mysql.TypeTimestamp)

	tInfo := commonType.WrapTableInfo("test", &timodel.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("all_types"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*timodel.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("u64"), Offset: 1, FieldType: *uintFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 3, Name: ast.NewCIStr("s"), Offset: 2, FieldType: *strFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 4, Name: ast.NewCIStr("bin"), Offset: 3, FieldType: *binFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 5, Name: ast.NewCIStr("blb"), Offset: 4, FieldType: *blobFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 6, Name: ast.NewCIStr("dbl"), Offset: 5, FieldType: *dblFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 7, Name: ast.NewCIStr("dec"), Offset: 6, FieldType: *decFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 8, Name: ast.NewCIStr("ts"), Offset: 7, FieldType: *tsFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 9, Name: ast.NewCIStr("nul"), Offset: 8, FieldType: *strFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
		},
	})

	makeRow := func(chk *chunk.Chunk, id int64, u64 uint64, s string, bin, blb []byte, dbl float64, decStr, tsStr string) {
		chk.AppendInt64(0, id)
		chk.AppendUint64(1, u64)
		chk.AppendString(2, s)
		chk.AppendBytes(3, bin)
		chk.AppendBytes(4, blb)
		chk.AppendFloat64(5, dbl)
		var dec tiTypes.MyDecimal
		require.NoError(t, dec.FromString([]byte(decStr)))
		chk.AppendMyDecimal(6, &dec)
		tm, err := tiTypes.ParseTime(tiTypes.DefaultStmtNoWarningContext, tsStr, mysql.TypeTimestamp, tiTypes.MaxFsp)
		require.NoError(t, err)
		chk.AppendTime(7, tm)
		chk.AppendNull(8)
	}

	flags := initColumnFlags(tInfo)
	encRows := func(row *commonEvent.RowEvent) ([]byte, []byte) {
		k, v, _, err := encodeRowChangedEvent(row, flags, cfg, false, "")
		require.NoError(t, err)
		var vb, kb [8]byte
		binary.BigEndian.PutUint64(kb[:], uint64(len(k)))
		binary.BigEndian.PutUint64(vb[:], uint64(len(v)))
		var ver [8]byte
		binary.BigEndian.PutUint64(ver[:], batchVersion1)
		return append(append(ver[:], kb[:]...), k...), append(vb[:], v...)
	}

	const largeUint64 = (uint64(1) << 63) + 123456789

	insChk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 1)
	makeRow(insChk, -7, largeUint64, "plain text", []byte{0x00, 0x7f, 0x80, 0xff}, []byte{1, 2, 3, 4}, 3.125, "123.45", "2026-12-04 12:34:56")
	insEv := &commonEvent.RowEvent{
		TableInfo: tInfo, CommitTs: 110,
		Event:          commonEvent.RowChange{Row: insChk.GetRow(0), RowType: commonType.RowTypeInsert},
		ColumnSelector: columnselector.NewDefaultColumnSelector(), Callback: func() {},
	}

	updChk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 2)
	makeRow(updChk, -7, largeUint64, "old \"esc\"\nline", []byte("a\\b"), []byte{5, 6}, -1.5, "-0.01", "2026-12-04 12:34:56")
	makeRow(updChk, -7, largeUint64, "new text", []byte("xyz"), []byte{7, 8}, 2.25, "9.99", "2026-12-04 12:35:00")
	updEv := &commonEvent.RowEvent{
		TableInfo: tInfo, CommitTs: 120,
		Event:          commonEvent.RowChange{PreRow: updChk.GetRow(0), Row: updChk.GetRow(1), RowType: commonType.RowTypeUpdate},
		ColumnSelector: columnselector.NewDefaultColumnSelector(), Callback: func() {},
	}

	// Partial-PreColumns UPDATE leaves unchanged columns (u64, dbl, ts, nul) out of "p" so fast
	// decode must inherit them from "u" into PreRow.
	updPartialChk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 2)
	makeRow(updPartialChk, -7, largeUint64, "before partial", []byte("same"), []byte{1, 2}, 4.5, "1.00", "2026-12-04 12:35:30")
	makeRow(updPartialChk, -7, largeUint64, "after partial", []byte("same"), []byte{1, 2}, 4.5, "1.00", "2026-12-04 12:35:30")
	updPartialEv := &commonEvent.RowEvent{
		TableInfo: tInfo, CommitTs: 125,
		Event:          commonEvent.RowChange{PreRow: updPartialChk.GetRow(0), Row: updPartialChk.GetRow(1), RowType: commonType.RowTypeUpdate},
		ColumnSelector: columnselector.NewDefaultColumnSelector(), Callback: func() {},
	}

	delChk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 1)
	makeRow(delChk, -7, largeUint64, "deleted", []byte("d"), []byte{9}, 0, "0.00", "2026-12-04 12:36:00")
	delEv := &commonEvent.RowEvent{
		TableInfo: tInfo, CommitTs: 130,
		Event:          commonEvent.RowChange{PreRow: delChk.GetRow(0), RowType: commonType.RowTypeDelete},
		ColumnSelector: columnselector.NewDefaultColumnSelector(), Callback: func() {},
	}

	decFast := &decoder{config: cfg, cache: common.NewTableInfoProvider()}
	decSlow := &decoder{config: cfg, cache: common.NewTableInfoProvider()}

	prevUpdatedOnly := cfg.OnlyOutputUpdatedColumns
	events := []*commonEvent.RowEvent{insEv, insEv, updEv, updPartialEv, delEv}
	for idx, rowEv := range events {
		cfg.OnlyOutputUpdatedColumns = rowEv == updPartialEv
		kBytes, vBytes := encRows(rowEv)

		decFast.AddKeyValue(kBytes, vBytes)
		tpFast, okFast := decFast.HasNext()
		require.True(t, okFast)
		require.Equal(t, common.MessageTypeRow, tpFast)
		fastDML := decFast.NextDMLEvent()
		require.NotNil(t, fastDML)

		// Decode directly via slow path by calling messageRow.decode + assembleDMLEvent.
		rawKey := kBytes[16:]
		rawVal := vBytes[8:]
		var mk messageKey
		mk.Decode(rawKey)
		var mr messageRow
		mr.decode(rawVal)
		slowDML := decSlow.assembleDMLEvent(&mk, &mr)

		fastRow, ok := fastDML.GetNextRow()
		require.True(t, ok, "row %d", idx)
		slowRow, ok := slowDML.GetNextRow()
		require.True(t, ok, "row %d", idx)
		assertRowsEqual(t, slowRow, slowDML.TableInfo, fastRow, fastDML.TableInfo)
		if idx > 0 {
			_, cachedInfo, meta := decFast.cache.ReadAtWithMeta(mk.Schema, mk.Table, mk.Ts)
			require.NotNil(t, cachedInfo)
			layout := meta.(*openLayout)
			fastOnlyDML, usedFast := decFast.fast.decodeDMLEvent(&mk, rawVal, cachedInfo, layout)
			require.True(t, usedFast, "row %d must succeed on fast path", idx)
			fastOnlyDML.PostFlush()
		}
		assertFastColTokensCleared(t, decFast.fast.updCols)
		assertFastColTokensCleared(t, decFast.fast.preCols)
		assertFastColTokensCleared(t, decFast.fast.delCols)
		if idx == 1 {
			// Verify >2^53 uint64 precision without float64 rounding in fast path.
			row := fastRow.Row
			colID := fastDML.TableInfo.ForceGetColumnIDByName("u64")
			offset := fastDML.TableInfo.MustGetColumnOffsetByID(colID)
			gotU64 := commonType.ExtractColVal(&row, fastDML.TableInfo.GetColumns()[offset], offset)
			require.Equal(t, largeUint64, gotU64)
		}
		fastDML.PostFlush()
		slowDML.PostFlush()
	}
	cfg.OnlyOutputUpdatedColumns = prevUpdatedOnly
	// Row 0 seeds the cold TableInfo cache; each of rows 1..4 executes fast path twice (NextDMLEvent + direct check).
	require.Equal(t, uint32(8), decFast.fast.epoch)
}

func TestOpenFastDecodeOutOfOrderAndWhitespaceColumns(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolOpen)
	cfg.OpenOutputOldValue = true

	packSingle := func(rawKey, rawVal []byte) ([]byte, []byte) {
		var ver, kb, vb [8]byte
		binary.BigEndian.PutUint64(ver[:], batchVersion1)
		binary.BigEndian.PutUint64(kb[:], uint64(len(rawKey)))
		binary.BigEndian.PutUint64(vb[:], uint64(len(rawVal)))
		return append(append(ver[:], kb[:]...), rawKey...), append(vb[:], rawVal...)
	}

	decFast := &decoder{config: cfg, cache: common.NewTableInfoProvider()}
	decSlow := &decoder{config: cfg, cache: common.NewTableInfoProvider()}

	// Seed table cache on row 0 via standard key/value.
	seedKey := []byte(`{"ts":100,"scm":"test","tbl":"ooo_ws","t":1}`)
	seedVal := []byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":1},"u":{"t":254,"v":"seed"},"n":{"t":3,"v":10}}}`)
	k0, v0 := packSingle(seedKey, seedVal)
	decFast.AddKeyValue(k0, v0)
	_, ok := decFast.HasNext()
	require.True(t, ok)
	decFast.NextDMLEvent().PostFlush()
	require.Zero(t, decFast.fast.epoch)
	_, cachedInfo, cachedMeta := decFast.cache.ReadAtWithMeta("test", "ooo_ws", 100)
	require.NotNil(t, cachedInfo)
	cachedLayout := cachedMeta.(*openLayout)

	cases := []struct {
		name     string
		rawKey   []byte
		rawVal   []byte
		wantFast bool
	}{
		{
			name:     "out_of_order_columns_update",
			rawKey:   []byte(`{"ts":110,"scm":"test","tbl":"ooo_ws","t":1}`),
			rawVal:   []byte(`{"u":{"n":{"t":3,"v":20},"u":{"t":254,"v":"after"},"id":{"t":3,"h":true,"f":11,"v":1}},"p":{"n":{"t":3,"v":10},"id":{"t":3,"h":true,"f":11,"v":1}}}`),
			wantFast: true,
		},
		{
			name:     "whitespace_column_objects",
			rawKey:   []byte(`{"ts":120,"scm":"test","tbl":"ooo_ws","t":1}`),
			rawVal:   []byte(`{ "u" : { "id" : { "t" : 3 , "h" : true , "f" : 11 , "v" : 2 } , "u" : { "t" : 254 , "v" : "ws" } , "n" : { "t" : 3 , "v" : 99 } } }`),
			wantFast: true,
		},
		{
			name:     "empty_pre_object_emits_insert",
			rawKey:   []byte(`{"ts":125,"scm":"test","tbl":"ooo_ws","t":1}`),
			rawVal:   []byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":2},"u":{"t":254,"v":"empty_pre"},"n":{"t":3,"v":5}},"p":{}}`),
			wantFast: true,
		},
		{
			name:     "duplicate_outer_member_falls_back",
			rawKey:   []byte(`{"ts":128,"scm":"test","tbl":"ooo_ws","t":1}`),
			rawVal:   []byte(`{"d":{"id":{"t":3,"h":true,"f":11,"v":2}},"d":null,"u":{"id":{"t":3,"h":true,"f":11,"v":2},"u":{"t":254,"v":"dup"},"n":{"t":3,"v":6}}}`),
			wantFast: false,
		},
		{
			name:     "unknown_col_field_falls_back",
			rawKey:   []byte(`{"ts":130,"scm":"test","tbl":"ooo_ws","t":1}`),
			rawVal:   []byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":3,"x":1},"u":{"t":254,"v":"fb"},"n":{"t":3,"v":7}}}`),
			wantFast: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kBytes, vBytes := packSingle(tc.rawKey, tc.rawVal)
			decFast.AddKeyValue(kBytes, vBytes)
			tp, ok := decFast.HasNext()
			require.True(t, ok)
			require.Equal(t, common.MessageTypeRow, tp)
			fastDML := decFast.NextDMLEvent()
			require.NotNil(t, fastDML)

			var mk messageKey
			mk.Decode(tc.rawKey)
			fastOnlyDML, usedFast := decFast.fast.decodeDMLEvent(&mk, tc.rawVal, cachedInfo, cachedLayout)
			require.Equal(t, tc.wantFast, usedFast)
			if fastOnlyDML != nil {
				fastOnlyDML.PostFlush()
			}
			assertFastColTokensCleared(t, decFast.fast.updCols)
			assertFastColTokensCleared(t, decFast.fast.preCols)
			assertFastColTokensCleared(t, decFast.fast.delCols)

			var mr messageRow
			mr.decode(tc.rawVal)
			slowDML := decSlow.assembleDMLEvent(&mk, &mr)

			fastRow, ok := fastDML.GetNextRow()
			require.True(t, ok)
			slowRow, ok := slowDML.GetNextRow()
			require.True(t, ok)
			assertRowsEqual(t, slowRow, slowDML.TableInfo, fastRow, fastDML.TableInfo)
			fastDML.PostFlush()
			slowDML.PostFlush()
		})
	}
}

func TestOpenFastDecodeMalformedNumbersAndEpochWrap(t *testing.T) {
	// Strict JSON number grammar rejects non-standard tokens.
	for _, raw := range [][]byte{
		[]byte("+1"),
		[]byte("01"),
		[]byte(".5"),
		[]byte("1."),
		[]byte("1e"),
		[]byte("1e+"),
	} {
		num, next, ok := parseJSONNumber(raw, 0)
		require.False(t, ok, "expected %q to fail, got num=%q next=%d", raw, num, next)
	}
	var mk messageKey
	var ptn int64
	require.False(t, tryDecodeMessageKey([]byte(`{"t":+1,"ts":100}`), &mk, &ptn, nil, nil))
	require.False(t, tryDecodeMessageKey([]byte(`{"t":01,"ts":100}`), &mk, &ptn, nil, nil))

	// Epoch wraparound through a narrower table must still clear hidden stamp slots.
	cfg := common.NewConfig(config.ProtocolOpen)
	cfg.OpenOutputOldValue = true
	dec := &decoder{config: cfg, cache: common.NewTableInfoProvider()}

	intFT := types.NewFieldType(mysql.TypeLong)
	intFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	varFT := types.NewFieldType(mysql.TypeVarchar)
	wideInfo := commonType.WrapTableInfo("test", &timodel.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("wide"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*timodel.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("a"), Offset: 1, FieldType: *varFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 3, Name: ast.NewCIStr("b"), Offset: 2, FieldType: *varFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
		},
	})
	narrowInfo := commonType.WrapTableInfo("test", &timodel.TableInfo{
		ID:         2,
		Name:       ast.NewCIStr("narrow"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*timodel.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
		},
	})

	wideLayout := buildOpenLayout(wideInfo, map[string]column{
		"id": {Type: mysql.TypeLong, Flag: 11},
		"a":  {Type: mysql.TypeVarchar},
		"b":  {Type: mysql.TypeVarchar},
	})
	narrowLayout := buildOpenLayout(narrowInfo, map[string]column{
		"id": {Type: mysql.TypeLong, Flag: 11},
	})
	dec.cache.WriteWithMeta("test", "wide", 100, wideInfo, wideLayout)
	dec.cache.WriteWithMeta("test", "narrow", 100, narrowInfo, narrowLayout)

	wideKey := &messageKey{Ts: 110, Schema: "test", Table: "wide", Type: common.MessageTypeRow}
	wideVal1 := []byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":1},"a":{"t":15,"v":"new_a"},"b":{"t":15,"v":"old_b"}},"p":{"id":{"t":3,"h":true,"f":11,"v":1},"a":{"t":15,"v":"stale_a"},"b":{"t":15,"v":"stale_b"}}}`)
	wideVal2 := []byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":1},"a":{"t":15,"v":"u_a"},"b":{"t":15,"v":"u_b"}},"p":{"id":{"t":3,"h":true,"f":11,"v":1},"a":{"t":15,"v":"p_a"}}}`)
	narrowKey := &messageKey{Ts: 115, Schema: "test", Table: "narrow", Type: common.MessageTypeRow}
	narrowVal := []byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":9}}}`)

	// Stamp preStamp[2] = 2 before rollover, wrap on 1-col narrow table (epoch = 1),
	// then decode a partial 3-col update at epoch = 2 to ensure column 2 was cleared.
	dec.fast.epoch = 1
	d1, ok := dec.fast.decodeDMLEvent(wideKey, wideVal1, wideInfo, wideLayout)
	require.True(t, ok)
	d1.PostFlush()

	dec.fast.epoch = math.MaxUint32
	d2, ok := dec.fast.decodeDMLEvent(narrowKey, narrowVal, narrowInfo, narrowLayout)
	require.True(t, ok)
	d2.PostFlush()

	d3, ok := dec.fast.decodeDMLEvent(wideKey, wideVal2, wideInfo, wideLayout)
	require.True(t, ok)
	r3, ok := d3.GetNextRow()
	require.True(t, ok)
	require.Equal(t, "u_b", r3.PreRow.GetString(2))
	d3.PostFlush()

	// Partial-parse fallback must also clear previously parsed column token slices.
	_, ok = dec.fast.decodeDMLEvent(wideKey, []byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":1},"a":{"t":15,"v":"partial_tok"},"b":{"unknown":1}}}`), wideInfo, wideLayout)
	require.False(t, ok)
	assertFastColTokensCleared(t, dec.fast.updCols)
	assertFastColTokensCleared(t, dec.fast.preCols)
	assertFastColTokensCleared(t, dec.fast.delCols)
}

func TestOpenLayoutMismatchAcrossUnrecordedDDL(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolOpen)
	dec := &decoder{config: cfg, cache: common.NewTableInfoProvider()}

	packSingle := func(rawKey, rawVal []byte) ([]byte, []byte) {
		var ver, kb, vb [8]byte
		binary.BigEndian.PutUint64(ver[:], batchVersion1)
		binary.BigEndian.PutUint64(kb[:], uint64(len(rawKey)))
		binary.BigEndian.PutUint64(vb[:], uint64(len(rawVal)))
		return append(append(ver[:], kb[:]...), rawKey...), append(vb[:], rawVal...)
	}

	k0, v0 := packSingle(
		[]byte(`{"ts":100,"scm":"test","tbl":"t","t":1}`),
		[]byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":1},"a":{"t":3,"f":64,"v":10}}}`),
	)
	dec.AddKeyValue(k0, v0)
	_, ok := dec.HasNext()
	require.True(t, ok)
	base := dec.NextDMLEvent()
	require.Len(t, base.TableInfo.GetColumns(), 2)
	base.PostFlush()

	// Post-DDL rows arriving concurrently before RecordDDL must rebuild without overwriting ts=150.
	kAdd, vAdd := packSingle(
		[]byte(`{"ts":180,"scm":"test","tbl":"t","t":1}`),
		[]byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":2},"a":{"t":3,"f":64,"v":20},"c":{"t":15,"f":64,"v":"x"}}}`),
	)
	dec.AddKeyValue(kAdd, vAdd)
	_, ok = dec.HasNext()
	require.True(t, ok)
	addEv := dec.NextDMLEvent()
	require.Len(t, addEv.TableInfo.GetColumns(), 3)
	addEv.PostFlush()

	_, lagging := dec.cache.ReadAt("test", "t", 150)
	require.Same(t, base.TableInfo, lagging)

	// DROP COLUMN (narrower than cached layout) must also fall back from fast path and rebuild.
	kDrop, vDrop := packSingle(
		[]byte(`{"ts":190,"scm":"test","tbl":"t","t":1}`),
		[]byte(`{"u":{"id":{"t":3,"h":true,"f":11,"v":3}}}`),
	)
	dec.AddKeyValue(kDrop, vDrop)
	_, ok = dec.HasNext()
	require.True(t, ok)
	dropEv := dec.NextDMLEvent()
	require.Len(t, dropEv.TableInfo.GetColumns(), 1)
	dropEv.PostFlush()

	// MODIFY COLUMN (same column name/count, different type/flag) must also fall back and rebuild.
	kMod, vMod := packSingle(
		[]byte(`{"ts":200,"scm":"test","tbl":"t","t":1}`),
		[]byte(`{"u":{"id":{"t":8,"h":true,"f":139,"v":4}}}`),
	)
	dec.AddKeyValue(kMod, vMod)
	_, ok = dec.HasNext()
	require.True(t, ok)
	modEv := dec.NextDMLEvent()
	require.Len(t, modEv.TableInfo.GetColumns(), 1)
	require.Equal(t, mysql.TypeLonglong, modEv.TableInfo.GetColumns()[0].GetType())
	require.True(t, mysql.HasUnsignedFlag(modEv.TableInfo.GetColumns()[0].GetFlag()))
	modEv.PostFlush()
}

func BenchmarkOpenDecoderDML(b *testing.B) {
	cfg := common.NewConfig(config.ProtocolOpen)
	enc, err := NewBatchEncoder(cfg, nil)
	require.NoError(b, err)

	intFT := types.NewFieldType(mysql.TypeLong)
	intFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	varFT := types.NewFieldType(mysql.TypeVarchar)
	tInfo := commonType.WrapTableInfo("test", &timodel.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("sbtest1"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*timodel.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("k"), Offset: 1, FieldType: *intFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 3, Name: ast.NewCIStr("c"), Offset: 2, FieldType: *varFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 4, Name: ast.NewCIStr("pad"), Offset: 3, FieldType: *varFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
		},
	})
	for i := range 16 {
		chk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 1)
		chk.AppendInt64(0, int64(i+1))
		chk.AppendInt64(1, int64(i*10))
		chk.AppendString(2, "68487932199-96439406143-93774651418-31628894025-83583369881")
		chk.AppendString(3, "29073486737-43615416984-26334895781-01146693622-56160255175")
		require.NoError(b, enc.AppendRowChangedEvent(b.Context(), "topic", &commonEvent.RowEvent{
			TableInfo: tInfo, CommitTs: uint64(1000 + i),
			Event:          commonEvent.RowChange{Row: chk.GetRow(0), RowType: commonType.RowTypeInsert},
			ColumnSelector: columnselector.NewDefaultColumnSelector(), Callback: func() {},
		}))
	}
	msgs := enc.Build()
	require.Len(b, msgs, 1)

	dec := &decoder{config: cfg, cache: common.NewTableInfoProvider()}
	dec.AddKeyValue(msgs[0].Key, msgs[0].Value)
	for {
		_, ok := dec.HasNext()
		if !ok {
			break
		}
		dec.NextDMLEvent().PostFlush()
	}

	b.ReportAllocs()
	for b.Loop() {
		dec.AddKeyValue(msgs[0].Key, msgs[0].Value)
		for {
			_, ok := dec.HasNext()
			if !ok {
				break
			}
			dec.NextDMLEvent().PostFlush()
		}
	}
}
