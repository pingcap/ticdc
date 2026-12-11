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

	grown := &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      NewPooledRowsChunk(fields, 1),
		RowTypes:  RowTypesInsert[:1:1],
	}
	grown.Rows.AppendString(0, "row-1")
	grown.Rows.AppendString(0, "row-2")
	require.Greater(t, grown.Rows.NumRows(), 1)
	ReleaseDMLEventRows(grown)
	require.Equal(t, len(fields), grown.Rows.NumCols())

	wide := &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      NewPooledRowsChunk(fields, 1),
		RowTypes:  RowTypesInsert[:1:1],
	}
	wide.Rows.AppendString(0, strings.Repeat("x", int(maxPooledRowsChunkBytes)+1024))
	require.Greater(t, wide.Rows.MemoryUsage(), maxPooledRowsChunkBytes)
	ReleaseDMLEventRows(wide)
	require.Equal(t, len(fields), wide.Rows.NumCols())

	normal := &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      NewPooledRowsChunk(fields, 1),
		RowTypes:  RowTypesInsert[:1:1],
	}
	normal.Rows.AppendString(0, "ok")
	require.LessOrEqual(t, normal.Rows.MemoryUsage(), maxPooledRowsChunkBytes)
	ReleaseDMLEventRows(normal)
	require.Zero(t, normal.Rows.NumCols())

	for range 32 {
		ev := &commonEvent.DMLEvent{
			TableInfo: tableInfo,
			Rows:      NewPooledRowsChunk(fields, 1),
			RowTypes:  RowTypesInsert[:1:1],
		}
		require.Zero(t, ev.Rows.NumRows())
		require.LessOrEqual(t, ev.Rows.MemoryUsage(), maxPooledRowsChunkBytes)
		ReleaseDMLEventRows(ev)
	}

	// Idempotent double release must not panic or fail.
	ReleaseDMLEventRows(normal)
	require.Zero(t, normal.Rows.NumCols())

	// Chunk with mismatched Capacity (e.g. non-decoder cap=32 chunk with 1 row)
	// must not be returned to the cap=1 pool bucket.
	mismatched := &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      chunk.NewChunkWithCapacity(fields, 32),
		RowTypes:  RowTypesInsert[:1:1],
	}
	mismatched.Rows.AppendString(0, "cap32")
	ReleaseDMLEventRows(mismatched)
	require.Equal(t, len(fields), mismatched.Rows.NumCols())

	// Merged multi-row events (len(RowTypes) == 2 on a cap=1 chunk) or split chunks
	// with PreviousTotalOffset > 0 must not be pooled into the cap=2 bucket.
	merged := &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      NewPooledRowsChunk(fields, 1),
		RowTypes:  []common.RowType{common.RowTypeInsert, common.RowTypeInsert},
	}
	merged.Rows.AppendString(0, "r1")
	ReleaseDMLEventRows(merged)
	require.Equal(t, len(fields), merged.Rows.NumCols())

	split := &commonEvent.DMLEvent{
		TableInfo:           tableInfo,
		Rows:                NewPooledRowsChunk(fields, 1),
		RowTypes:            RowTypesInsert[:1:1],
		PreviousTotalOffset: 1,
	}
	ReleaseDMLEventRows(split)
	require.Equal(t, len(fields), split.Rows.NumCols())
}
