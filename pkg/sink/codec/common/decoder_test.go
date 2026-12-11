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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package common

import (
	"strings"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestNewPooledRowsChunkSkipsPoolingOversizedChunks(t *testing.T) {
	col := &timodel.ColumnInfo{
		ID:        1,
		Name:      ast.NewCIStr("c"),
		State:     timodel.StatePublic,
		FieldType: *types.NewFieldType(mysql.TypeVarchar),
	}
	tableInfo := common.NewTableInfo4Decoder("test", &timodel.TableInfo{
		ID:      1,
		Name:    ast.NewCIStr("t"),
		Columns: []*timodel.ColumnInfo{col},
	})
	fields := tableInfo.GetFieldSlice()

	makeEv := func(poolCap, rowCap int, rowTypes []common.RowType, prevOffset int) *commonEvent.DMLEvent {
		rows := chunk.NewChunkWithCapacity(fields, rowCap)
		if poolCap > 0 {
			rows = NewPooledRowsChunk(fields, poolCap)
		}
		return &commonEvent.DMLEvent{
			TableInfo:           tableInfo,
			Rows:                rows,
			RowTypes:            rowTypes,
			PreviousTotalOffset: prevOffset,
		}
	}

	for _, tc := range []struct {
		name string
		ev   *commonEvent.DMLEvent
	}{
		{
			name: "grown_rows",
			ev: func() *commonEvent.DMLEvent {
				ev := makeEv(1, 0, RowTypesInsert[:1:1], 0)
				ev.Rows.AppendString(0, "row-1")
				ev.Rows.AppendString(0, "row-2")
				return ev
			}(),
		},
		{
			name: "oversized_bytes",
			ev: func() *commonEvent.DMLEvent {
				ev := makeEv(1, 0, RowTypesInsert[:1:1], 0)
				ev.Rows.AppendString(0, strings.Repeat("x", int(maxPooledRowsChunkBytes)+1024))
				return ev
			}(),
		},
		{
			name: "mismatched_capacity",
			ev: func() *commonEvent.DMLEvent {
				ev := makeEv(0, 32, RowTypesInsert[:1:1], 0)
				ev.Rows.AppendString(0, "cap32")
				return ev
			}(),
		},
		{
			name: "merged_row_types",
			ev: func() *commonEvent.DMLEvent {
				ev := makeEv(1, 0, []common.RowType{common.RowTypeInsert, common.RowTypeInsert}, 0)
				ev.Rows.AppendString(0, "r1")
				return ev
			}(),
		},
		{
			name: "split_previous_offset",
			ev:   makeEv(1, 0, RowTypesInsert[:1:1], 1),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ReleaseDMLEventRows(tc.ev)
			require.Equal(t, len(fields), tc.ev.Rows.NumCols())
		})
	}

	normal := makeEv(1, 0, RowTypesInsert[:1:1], 0)
	normal.Rows.AppendString(0, "ok")
	require.LessOrEqual(t, normal.Rows.MemoryUsage(), maxPooledRowsChunkBytes)
	ReleaseDMLEventRows(normal)
	require.Zero(t, normal.Rows.NumCols())
	// Idempotent double release must not panic.
	ReleaseDMLEventRows(normal)
	require.Zero(t, normal.Rows.NumCols())

	for range 32 {
		ev := makeEv(1, 0, RowTypesInsert[:1:1], 0)
		require.Zero(t, ev.Rows.NumRows())
		ReleaseDMLEventRows(ev)
	}
}
