// Copyright 2024 PingCAP, Inc.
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
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/sink/sqlmodel"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

// BenchmarkOldBuildInsert-10: 1000000	      1101 ns/op	    7544 B/op	     103 allocs/op
// BenchmarkBuildInsert-10:2492268	       530.9 ns/op	    2472 B/op	      87 allocs/op ( 2.49x )
func BenchmarkBuildInsert(b *testing.B) {
	insert, _, _, tableInfo := getRowForTest(b)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = buildInsert(tableInfo, insert, true)
		}
	})
}

// BenchmarkBuildDelete-10: 6709940	       204.4 ns/op	    1672 B/op	       7 allocs/op
func BenchmarkBuildDelete(b *testing.B) {
	_, delete, _, tableInfo := getRowForTest(b)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = buildDelete(tableInfo, delete)
		}
	})
}

// BenchmarkOldBuildUpdate-10: 918433	      1526 ns/op	    9722 B/op	     101 allocs/op
// BenchmarkBuildUpdate-10: 1381165	       878.6 ns/op	    6440 B/op	      91 allocs/op ( 1.50x )
func BenchmarkBuildUpdate(b *testing.B) {
	_, _, update, tableInfo := getRowForTest(b)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = buildUpdate(tableInfo, update)
		}
	})
}

func BenchmarkPrepareDMLsSafeMode(b *testing.B) {
	intFT := types.NewFieldType(mysql.TypeLong)
	intFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	kFT := types.NewFieldType(mysql.TypeLong)
	kFT.AddFlag(mysql.NotNullFlag)
	varFT := types.NewFieldType(mysql.TypeVarchar)
	varFT.SetCharset("utf8mb4")
	varFT.SetCollate("utf8mb4_bin")

	tableInfo := common.WrapTableInfo("test", &timodel.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("sbtest1"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*timodel.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("k"), Offset: 1, FieldType: *kFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 3, Name: ast.NewCIStr("c"), Offset: 2, FieldType: *varFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
			{ID: 4, Name: ast.NewCIStr("pad"), Offset: 3, FieldType: *varFT, State: timodel.StatePublic, Version: timodel.CurrLatestColumnInfoVersion},
		},
	})

	events := make([]*commonEvent.DMLEvent, 0, 4)
	for evIdx := range 4 {
		chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 32)
		rowTypes := make([]common.RowType, 0, 32)
		for rowIdx := range 16 {
			id := int64(evIdx*16 + rowIdx + 1)
			if rowIdx%2 == 0 {
				// Update occupying 2 physical rows.
				chk.AppendInt64(0, id)
				chk.AppendInt64(1, id*10)
				chk.AppendString(2, fmt.Sprintf("old-%010d", id))
				chk.AppendString(3, "29073486737-43615416984")
				chk.AppendInt64(0, id)
				chk.AppendInt64(1, id*10+1)
				chk.AppendString(2, fmt.Sprintf("new-%010d", id))
				chk.AppendString(3, "29073486737-43615416984")
				rowTypes = append(rowTypes, common.RowTypeUpdate, common.RowTypeUpdate)
				continue
			}
			chk.AppendInt64(0, id)
			chk.AppendInt64(1, id*10)
			chk.AppendString(2, fmt.Sprintf("ins-%010d", id))
			chk.AppendString(3, "68487932199-96439406143")
			rowTypes = append(rowTypes, common.RowTypeInsert)
		}
		dml := commonEvent.NewDMLEvent(common.DispatcherID{}, 1, 90, uint64(100+evIdx), tableInfo)
		dml.Rows = chk
		dml.RowTypes = rowTypes
		dml.Length = 16
		events = append(events, dml)
	}
	require.Equal(b, 4, len(events))

	cfg := New()
	cfg.SafeMode = true
	cfg.BatchDMLEnable = true
	cfg.MaxTxnRow = 256
	cfg.whereClause = sqlmodel.DefaultWhereClause
	w := &Writer{cfg: cfg}

	b.ReportAllocs()
	for b.Loop() {
		dmls, err := w.prepareDMLs(events)
		if err != nil {
			b.Fatal(err)
		}
		putPreparedDMLs(dmls)
	}
}
