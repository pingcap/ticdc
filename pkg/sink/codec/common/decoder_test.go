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

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestNewRowsChunkSkipsPoolingOversizedChunks(t *testing.T) {
	fields := []*types.FieldType{types.NewFieldType(mysql.TypeVarchar)}

	grown, releaseGrown := NewRowsChunk(fields, 1)
	grown.AppendString(0, "row-1")
	grown.AppendString(0, "row-2")
	require.Greater(t, grown.NumRows(), 1)
	releaseGrown()
	require.Equal(t, len(fields), grown.NumCols())

	wide, releaseWide := NewRowsChunk(fields, 1)
	wide.AppendString(0, strings.Repeat("x", int(maxPooledRowsChunkBytes)+1024))
	require.Greater(t, wide.MemoryUsage(), maxPooledRowsChunkBytes)
	releaseWide()
	require.Equal(t, len(fields), wide.NumCols())

	normal, releaseNormal := NewRowsChunk(fields, 1)
	normal.AppendString(0, "ok")
	require.LessOrEqual(t, normal.MemoryUsage(), maxPooledRowsChunkBytes)
	releaseNormal()
	require.Zero(t, normal.NumCols())

	for range 32 {
		chk, release := NewRowsChunk(fields, 1)
		require.Zero(t, chk.NumRows())
		require.LessOrEqual(t, chk.MemoryUsage(), maxPooledRowsChunkBytes)
		release()
	}
}
