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

package schemastore

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
)

// Runtime and direct disk replay must retain existing table membership.
func TestPitrCatalogDiskReplay(t *testing.T) {
	path := t.TempDir()
	dbInfo := &model.DBInfo{ID: 100, Name: ast.NewCIStr("pitr_exp")}
	p := newPersistentStorageForTest(path, []mockDBInfo{{
		dbInfo: dbInfo, tables: []*model.TableInfo{newEligibleTableInfoForTest(200, "live")},
	}})
	partitioned := newEligibleTableInfoForTest(500, "partitioned")
	partitioned.Partition = &model.PartitionInfo{Enable: true, Definitions: []model.PartitionDefinition{
		{ID: 501, Name: ast.NewCIStr("p0")}, {ID: 502, Name: ast.NewCIStr("p1")},
	}}
	raw := PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta),
		Catalog: []SchemaCatalog{
			{SchemaID: 100, SchemaName: "pitr_exp", Tables: []*model.TableInfo{newEligibleTableInfoForTest(300, "late")}},
			{SchemaID: 101, SchemaName: "another_db", Tables: []*model.TableInfo{newEligibleTableInfoForTest(400, "other"), partitioned}},
		},
		FinishedTs: 1000, StartTs: 1000, SchemaVersion: 10132,
	}
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, &raw, nil, 0))
	h := allDDLHandlers[model.ActionRefreshMeta]
	p.tableTriggerDDLHistory = h.updateDDLHistoryFunc(updateDDLHistoryFuncArgs{
		ddlEvent:         &raw,
		tablesDDLHistory: p.tablesDDLHistory, tableTriggerDDLHistory: p.tableTriggerDDLHistory,
	})
	h.updateSchemaMetadataFunc(updateSchemaMetadataFuncArgs{
		event: &raw, databaseMap: p.databaseMap,
		tableMap: p.tableMap, partitionMap: p.partitionMap,
	})
	require.Equal(t, map[int64]bool{200: true, 300: true}, p.databaseMap[100].Tables)
	require.NoError(t, p.close())

	p = loadPersistentStorageFromPathForTest(path, 1001)
	t.Cleanup(func() { require.NoError(t, p.close()) })
	require.Contains(t, p.tableMap, int64(200))
	require.Contains(t, p.tableMap, int64(300))
	require.Equal(t, map[int64]bool{200: true, 300: true}, p.databaseMap[100].Tables)
	require.Equal(t, map[int64]bool{400: true, 500: true}, p.databaseMap[101].Tables)
	require.Contains(t, p.partitionMap[500], int64(501))
	require.Contains(t, p.partitionMap[500], int64(502))
	tables, err := p.getAllPhysicalTables(1000, nil, nil)
	require.NoError(t, err)
	var physicalIDs []int64
	for _, table := range tables {
		physicalIDs = append(physicalIDs, table.TableID)
		if table.TableID == 200 {
			require.Zero(t, table.RestoreTs)
		} else {
			require.Equal(t, raw.FinishedTs, table.RestoreTs)
		}
	}
	require.ElementsMatch(t, []int64{200, 300, 400, 501, 502}, physicalIDs)

	for _, id := range []int64{501, 502} {
		info, err := p.getTableInfoAtTs(id, 1000)
		require.NoError(t, err)
		require.Equal(t, "partitioned", info.GetTableName())
		require.Contains(t, p.tablesDDLHistory[id], uint64(1000))
	}
	info, err := p.getTableInfoAtTs(300, 1000)
	require.NoError(t, err)
	require.Equal(t, "late", info.GetTableName())
	info, err = p.getTableInfoAtTs(400, 1000)
	require.NoError(t, err)
	require.Equal(t, "other", info.GetTableName())
	snap := p.db.NewSnapshot()
	decoded := readPersistedDDLEvent(snap, raw.FinishedTs)
	require.NoError(t, snap.Close())
	ddl, ok, err := buildDDLEventForCatalog(&decoded, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, ddl.NotSync)
	require.True(t, ddl.NeedAddedTables[0].Restored)
	_, err = ddl.Marshal()
	require.NoError(t, err)
	var restoredIDs []int64
	for _, table := range ddl.NeedAddedTables {
		require.True(t, table.Restored)
		restoredIDs = append(restoredIDs, table.TableID)
		events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), table.TableID, nil, nil, ddl.FinishedTs, ddl.FinishedTs+1)
		require.NoError(t, err)
		require.Empty(t, events)
	}
	require.ElementsMatch(t, []int64{300, 400, 501, 502}, restoredIDs)
}

func BenchmarkBootstrapRefreshCatalog(b *testing.B) {
	for _, n := range []int{100, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			p := newPersistentStorageForTest(b.TempDir(), nil)
			defer p.close()
			catalog := SchemaCatalog{SchemaID: 1, SchemaName: "shop"}
			for i := range n {
				catalog.Tables = append(catalog.Tables, newEligibleTableInfoForTest(int64(i+10), fmt.Sprintf("t%d", i)))
			}
			raw := PersistedDDLEvent{Type: byte(model.ActionRefreshMeta), Catalog: []SchemaCatalog{catalog}, FinishedTs: 100, StartTs: 100}
			require.NoError(b, writePersistedDDLEventWithEncryption(p.db, &raw, nil, 0))
			b.ReportAllocs()
			for b.Loop() {
				tables, err := p.getAllPhysicalTables(100, nil, nil)
				require.NoError(b, err)
				require.Len(b, tables, n)
			}
		})
	}
}

func TestPitrCatalogIdleEviction(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	counter := &countingEncryptionManagerForTest{}
	p.encryptionManager = counter
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), FinishedTs: 100,
		Catalog: []SchemaCatalog{{SchemaID: 1, SchemaName: "shop", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t"), newEligibleTableInfoForTest(21, "s")}}},
	}
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, raw, counter, p.keyspaceID))
	p.tablesDDLHistory[20] = []uint64{100}
	index := newCatalogIndex(raw)
	p.catalogIndexes.Store(uint64(100), index)
	expired := time.Now().Add(-2 * catalogIndexIdleTTL).UnixNano()
	index.lastUsed.Store(expired)
	require.Same(t, index, p.cachedCatalogIndex(100))
	p.evictIdleCatalogIndexes(time.Now())
	_, ok := p.catalogIndexes.Load(uint64(100))
	require.True(t, ok)
	require.Zero(t, counter.decryptCalls)

	// The cache may expire before a lagging dispatcher registers, independently of GC.
	index.lastUsed.Store(expired)
	p.evictIdleCatalogIndexes(time.Now())
	_, ok = p.catalogIndexes.Load(uint64(100))
	require.False(t, ok)
	require.Zero(t, p.gcTs)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), 20, nil, nil, 0, 100)
			if err != nil || len(events) != 1 {
				t.Errorf("expected one cached refresh, got %d events, err %v", len(events), err)
			}
		})
	}
	wg.Wait()
	events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), 20, nil, nil, 0, 100)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, "t", events[0].TableInfo.GetTableName())
	require.Equal(t, 1, counter.decryptCalls)
	snap := p.db.NewSnapshot()
	defer snap.Close()
	p.cleanObsoleteDataInMemory(100)
	require.Equal(t, uint64(100), p.readTableDDL(snap, 100).FinishedTs)
	_, ok = p.catalogIndexes.Load(uint64(100))
	require.False(t, ok, "an older snapshot must not repopulate GCed entries")
}
