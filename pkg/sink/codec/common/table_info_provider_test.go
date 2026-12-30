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
	"testing"

	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
)

func TestRecordDDL(t *testing.T) {
	provider := NewTableInfoProvider()
	t1 := commonType.WrapTableInfo("test", &timodel.TableInfo{ID: 1, Name: ast.NewCIStr("t1"), UpdateTS: 100})
	t2 := commonType.WrapTableInfo("test", &timodel.TableInfo{ID: 2, Name: ast.NewCIStr("t2"), UpdateTS: 100})
	t3 := commonType.WrapTableInfo("other", &timodel.TableInfo{ID: 3, Name: ast.NewCIStr("t3"), UpdateTS: 100})
	provider.WriteTableInfo(t1, 0)
	provider.WriteTableInfo(t2, 0)
	provider.WriteTableInfo(t3, 0)

	// Normal DDL invalidates only its target table.
	provider.RecordDDL(&commonEvent.DDLEvent{
		FinishedTs: 110,
		Type:       byte(timodel.ActionAddColumn),
		SchemaName: "test",
		TableName:  "t1",
	})
	_, info := provider.ReadAt("test", "t1", 111)
	require.Nil(t, info)
	_, info = provider.ReadAt("test", "t2", 111)
	require.Same(t, t2, info)

	// Layout-moving DDLs invalidate all cached tables after their commit ts,
	// while earlier commits still see the cached version.
	for _, action := range []timodel.ActionType{
		timodel.ActionRenameTable,
		timodel.ActionRenameTables,
		timodel.ActionExchangeTablePartition,
	} {
		t.Run(action.String(), func(t *testing.T) {
			p := NewTableInfoProvider()
			p.WriteTableInfo(t1, 0)
			p.WriteTableInfo(t2, 0)
			p.WriteTableInfo(t3, 0)

			p.RecordDDL(&commonEvent.DDLEvent{
				FinishedTs: 120,
				Type:       byte(action),
				SchemaName: "test",
				TableName:  "t2",
			})
			_, before := p.ReadAt("other", "t3", 120)
			require.Same(t, t3, before)

			for _, key := range [][2]string{{"test", "t1"}, {"test", "t2"}, {"other", "t3"}} {
				_, after := p.ReadAt(key[0], key[1], 121)
				require.Nil(t, after)
			}
		})
	}
}

func TestTableIDIsolation(t *testing.T) {
	p1 := NewTableInfoProvider()
	id := p1.AllocateTableID("test", "t1")
	p1.AddBlockTableID("test", "t1", id)
	p1.AddBlockTableID("test", "t1", id)
	require.Equal(t, id, p1.AllocateTableID("TEST", "T1"))

	p2 := NewTableInfoProvider()
	p2.AllocateTableID("test", "t1")

	require.Equal(t, []int64{id}, p1.GetBlockedTables("test", "t1"))
	require.Equal(t, []int64{id}, p1.GetBlockedTables("TEST", "T1"))
	require.Empty(t, p2.GetBlockedTables("test", "t1"))

	lowerInfo := commonType.WrapTableInfo("test", &timodel.TableInfo{ID: id, Name: ast.NewCIStr("t1"), UpdateTS: 100})
	p1.WriteTableInfo(lowerInfo, 0)
	require.Same(t, lowerInfo, p1.Read("test", "t1", 100))
	require.Nil(t, p1.Read("TEST", "T1", 100))
}

func TestReleaseBefore(t *testing.T) {
	provider := NewTableInfoProvider()
	oldestT1 := commonType.WrapTableInfo("test", &timodel.TableInfo{ID: 1, Name: ast.NewCIStr("t1"), UpdateTS: 20})
	oldT1 := commonType.WrapTableInfo("test", &timodel.TableInfo{ID: 2, Name: ast.NewCIStr("t1"), UpdateTS: 100})
	// A resumed decoder can report a lower version than one already seen.
	newT1 := commonType.WrapTableInfo("test", &timodel.TableInfo{ID: 3, Name: ast.NewCIStr("t1"), UpdateTS: 50})

	provider.WriteTableInfo(oldestT1, 20)
	provider.WriteTableInfo(oldT1, 100)
	provider.WriteTableInfo(newT1, 300)

	// Retention follows effectiveTs while ReadAt resolves by version, so both
	// floors stay: newT1 survives a watermark above its version, and ReadAt at a
	// later commit ts still finds oldT1.
	provider.ReleaseBefore(350)
	require.Equal(t, uint64(350), provider.ReleasedWatermark())
	require.Nil(t, provider.Read("test", "t1", 20))
	require.Same(t, newT1, provider.Read("test", "t1", 50))
	version, info := provider.ReadAt("test", "t1", 400)
	require.Equal(t, uint64(100), version)
	require.Same(t, oldT1, info)
}

func TestReadWriteAtWithMeta(t *testing.T) {
	provider := NewTableInfoProvider()
	oldT1 := commonType.WrapTableInfo("test", &timodel.TableInfo{ID: 1, Name: ast.NewCIStr("t1")})
	newT1 := commonType.WrapTableInfo("test", &timodel.TableInfo{ID: 1, Name: ast.NewCIStr("t1")})

	v, cached, meta := provider.ReadAtWithMeta("test", "t1", 100)
	require.Zero(t, v)
	require.Nil(t, cached)
	require.Nil(t, meta)

	provider.WriteWithMeta("test", "t1", 0, oldT1, "v0")
	v, cached, meta = provider.ReadAtWithMeta("test", "t1", 150)
	require.Zero(t, v)
	require.Same(t, oldT1, cached)
	require.Equal(t, "v0", meta)

	// New layout stored at commitTs preserves the earlier entry for lagging reads.
	provider.WriteWithMeta("test", "t1", 210, newT1, "v210")
	v, cached, meta = provider.ReadAtWithMeta("test", "t1", 150)
	require.Zero(t, v)
	require.Same(t, oldT1, cached)
	require.Equal(t, "v0", meta)

	v, cached, meta = provider.ReadAtWithMeta("test", "t1", 215)
	require.Equal(t, uint64(210), v)
	require.Same(t, newT1, cached)
	require.Equal(t, "v210", meta)

	// AddDDL creates an empty boundary clearing metadata past that ts.
	provider.AddDDL("test", "t1", 300)
	v, cached, meta = provider.ReadAtWithMeta("test", "t1", 310)
	require.Equal(t, uint64(300), v)
	require.Nil(t, cached)
	require.Nil(t, meta)

	// InvalidateAll creates a global boundary clearing metadata past that ts.
	provider.InvalidateAll(400)
	v, cached, meta = provider.ReadAtWithMeta("test", "t1", 410)
	require.Equal(t, uint64(400), v)
	require.Nil(t, cached)
	require.Nil(t, meta)

	// ReleaseBefore reclaims superseded metadata while keeping latest boundary.
	provider.ReleaseBefore(350)
	v, cached, meta = provider.ReadAtWithMeta("test", "t1", 410)
	require.Equal(t, uint64(400), v)
	require.Nil(t, cached)
	require.Nil(t, meta)
}
