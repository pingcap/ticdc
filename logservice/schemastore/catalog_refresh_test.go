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
	"context"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

func TestPitrCatalogHistoricalScopeAndRetry(t *testing.T) {
	kvStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer kvStore.Close()
	txn, err := kvStore.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	for _, id := range []int64{100, 200} {
		require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: id, Name: ast.NewCIStr("db" + string(rune('a'+id/100)))}))
		require.NoError(t, m.CreateTableOrView(id, newEligibleTableInfoForTest(id+1, "original")))
	}
	require.NoError(t, txn.Commit(context.Background()))
	boundary, err := kvStore.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	txn, err = kvStore.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).CreateTableOrView(100, newEligibleTableInfoForTest(102, "future")))
	require.NoError(t, txn.Commit(context.Background()))
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	p.kvStorage = kvStore
	p.encryptionManager = &flakyEncryptionManagerForTest{failTimes: 1}
	_, err = p.reloadCatalog(context.Background(), boundary.Ver, 10, 100, 0)
	require.Error(t, err)
	require.Empty(t, p.databaseMap)
	require.Empty(t, p.tableTriggerDDLHistory)
	raw, err := p.reloadCatalog(context.Background(), boundary.Ver, 10, 100, 0)
	require.NoError(t, err)
	require.Len(t, raw.Catalog, 1)
	require.Equal(t, []int64{101}, raw.Catalog[0].NewTableIDs)
	require.Contains(t, p.tableMap, int64(101))
	require.NotContains(t, p.tableMap, int64(102))
	require.NotContains(t, p.tableMap, int64(201))
	// Retrying the same boundary must keep its original admission payload and
	// must not append history twice or replace it with NewTableIDs=[].
	again, err := p.reloadCatalog(context.Background(), boundary.Ver, 10, 100, 0)
	require.NoError(t, err)
	require.Equal(t, raw.Catalog[0].NewTableIDs, again.Catalog[0].NewTableIDs)
	require.Len(t, p.tableTriggerDDLHistory, 1)
	historical, err := p.getTableInfoAtTs(101, boundary.Ver)
	require.NoError(t, err)
	require.Equal(t, "original", historical.GetTableName())
	// A missing object is a valid, idempotent RefreshMeta deletion. Historical
	// repair still reports notFound and must never substitute latest metadata.
	_, err = p.reloadCatalog(context.Background(), boundary.Ver+1, 11, 999, 0)
	require.NoError(t, err)
	_, err = p.reloadCatalogWithAdmission(context.Background(), boundary.Ver+2, 12, 999, 0, false)
	require.ErrorContains(t, err, "schema 999")
	_, err = p.reloadCatalog(context.Background(), boundary.Ver+3, 13, 100, 999)
	require.NoError(t, err)
	_, err = p.reloadCatalogWithAdmission(context.Background(), boundary.Ver+4, 14, 100, 999, false)
	require.ErrorContains(t, err, "table 999")
}

func TestPitrHistoricalRepairDoesNotInventAdmission(t *testing.T) {
	kvStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer kvStore.Close()
	info := newEligibleTableInfoForTest(101, "known")
	txn, err := kvStore.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	db := &model.DBInfo{ID: 100, Name: ast.NewCIStr("business")}
	require.NoError(t, m.CreateDatabase(db))
	require.NoError(t, m.CreateTableOrView(100, info))
	require.NoError(t, txn.Commit(context.Background()))
	version, err := kvStore.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{dbInfo: db, tables: []*model.TableInfo{info}}})
	defer p.close()
	p.kvStorage = kvStore
	// Losing just the database directory must be repairable at the historical
	// boundary, while preserving the already tracked table's subscription.
	delete(p.databaseMap, 100)
	raw, err := p.reloadCatalogWithAdmission(context.Background(), version.Ver, 1, 100, 101, false)
	require.NoError(t, err)
	require.Empty(t, raw.Catalog[0].NewTableIDs)
	repaired, ok, err := buildDDLEventForCatalog(raw, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, repaired.NeedAddedTables)
	require.Contains(t, p.databaseMap[100].Tables, int64(101))
	// Metadata alone does not tell when a previously unknown table appeared.
	// Never quietly admit it at the timestamp of a later notFound error.
	unknown := newPersistentStorageForTest(t.TempDir(), nil)
	defer unknown.close()
	unknown.kvStorage = kvStore
	_, err = unknown.reloadCatalogWithAdmission(context.Background(), version.Ver, 1, 100, 101, false)
	require.ErrorContains(t, err, "no recorded table history")
	require.Empty(t, unknown.tableMap)
	require.Empty(t, unknown.tableTriggerDDLHistory)
}

func TestPitrExistingTableReceivesCatalogRefresh(t *testing.T) {
	raw := &PersistedDDLEvent{
		CatalogAdmission: true, Type: byte(model.ActionRefreshMeta), StartTs: 100, FinishedTs: 100,
		Catalog: []SchemaCatalog{{SchemaID: 10, SchemaName: "db", Tables: []*model.TableInfo{
			newEligibleTableInfoForTest(20, "existing"), newEligibleTableInfoForTest(30, "new"),
		}, NewTableIDs: []int64{30}}},
	}
	trigger, ok, err := buildDDLEventForCatalog(raw, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Nil(t, trigger.BlockedTables)
	require.Len(t, trigger.NeedAddedTables, 2)
	existing, ok, err := buildTableDDLEvent(raw, nil, nil, 20)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, existing.NotSync)
	require.Nil(t, existing.BlockedTables)
	require.Empty(t, existing.NeedAddedTables)
	require.NotNil(t, existing.TableInfo)
	require.Equal(t, "existing", existing.TableInfo.GetTableName())
	_, err = existing.Marshal()
	require.NoError(t, err)
	_, ok, err = buildTableDDLEvent(raw, nil, nil, 30)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestPitrRegisterChecksUpstreamGC(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic PD GC API; keyspace state uses the v2 GC client")
	}
	ctx := context.Background()
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), CatalogAdmission: true, StartTs: 100, FinishedTs: 100,
		Catalog: []SchemaCatalog{{SchemaID: 10, SchemaName: "db", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}, NewTableIDs: []int64{20}}},
	}
	require.NoError(t, writePersistedDDLEvent(p.db, raw))
	p.tableTriggerDDLHistory = updateDDLHistoryForCatalog(updateDDLHistoryFuncArgs{ddlEvent: raw, tablesDDLHistory: p.tablesDDLHistory})
	updateSchemaMetadataForCatalog(updateSchemaMetadataFuncArgs{event: raw, databaseMap: p.databaseMap, tableMap: p.tableMap, partitionMap: p.partitionMap})
	local := &keyspaceSchemaStore{ctx: ctx, dataStorage: p}
	local.resolvedTs.Store(1000)
	pdClient := &gc.MockPDClient{}
	store := &schemaStore{pdCli: pdClient, keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	pdClient.UpdateGCSafePointFunc = func(_ context.Context, point uint64) (uint64, error) { require.Zero(t, point); return 101, nil }
	err := store.RegisterTable(ctx, common.DefaultKeyspace, 20, 100)
	require.True(t, errors.ErrSnapshotLostByGC.Equal(errors.Cause(err)))
	require.Empty(t, p.tableRegisteredCount)
	affected, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"db.*"}}, "", false, false)
	require.NoError(t, err)
	events, end, err := store.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), affected, nil, 100, 0, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(1000), end)
	require.Empty(t, events)
	require.Empty(t, local.schemaErrors)
	require.NoError(t, local.waitResolvedTs(ctx, 0, 500, 0, affected))
	require.NoError(t, store.RegisterTable(ctx, common.DefaultKeyspace, 20, 500))
	require.NoError(t, p.unregisterTable(20))
	unrelated, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"unrelated.*"}}, "", false, false)
	require.NoError(t, err)
	require.Nil(t, local.schemaErrorForFilter(unrelated))
	pdClient.UpdateGCSafePointFunc = func(context.Context, uint64) (uint64, error) {
		return 99, errors.ErrPDEtcdAPIError.GenWithStackByArgs()
	}
	require.Error(t, store.RegisterTable(ctx, common.DefaultKeyspace, 20, 100))
	require.Zero(t, p.tableRegisteredCount[20])
	pdClient.UpdateGCSafePointFunc = func(context.Context, uint64) (uint64, error) { return 100, nil }
	require.NoError(t, store.RegisterTable(ctx, common.DefaultKeyspace, 20, 100))
	require.NoError(t, p.unregisterTable(20))
}

func TestPitrCatalogRepairRejectsTableOnlyDDLCollision(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	raw := &PersistedDDLEvent{Type: byte(model.ActionAddColumn), FinishedTs: 100, TableID: 20}
	require.NoError(t, writePersistedDDLEvent(p.db, raw))
	// Table-only DDLs are absent from trigger history, and KV must not be read.
	_, err := p.reloadCatalogWithAdmission(context.Background(), 100, 1, 1, 20, false)
	require.ErrorContains(t, err, "collides with DDL")
	snap := p.db.NewSnapshot()
	defer snap.Close()
	require.Equal(t, byte(model.ActionAddColumn), readPersistedDDLEvent(snap, 100).Type)
}

func TestCatalogRevivesPhysicalID(t *testing.T) {
	db := []SchemaCatalog{{SchemaID: 10, SchemaName: "db", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}}}
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	live := newEmptyVersionedTableInfoStore(20)
	live.setTableInfoInitialized()
	for _, raw := range []*PersistedDDLEvent{
		{FinishedTs: 90, Catalog: db},
		{FinishedTs: 100, CatalogBefore: db},
		{FinishedTs: 107, CatalogBefore: db}, // Repeated removal must keep the gap starting at 100.
		{FinishedTs: 110, Catalog: db},
	} {
		raw.Type, raw.CatalogAdmission = byte(model.ActionRefreshMeta), true
		require.NoError(t, writePersistedDDLEvent(p.db, raw))
		p.tablesDDLHistory[20] = append(p.tablesDDLHistory[20], raw.FinishedTs)
		live.applyDDL(raw)
	}
	for ts, count := range map[uint64]int{99: 1, 105: 0, 110: 1} {
		tables, err := p.getAllPhysicalTables(ts, nil, nil)
		require.NoError(t, err)
		require.Len(t, tables, count)
	}
	rebuilt := newEmptyVersionedTableInfoStore(20)
	require.NoError(t, p.buildVersionedTableInfoStore(rebuilt))
	for _, v := range []*versionedTableInfoStore{live, rebuilt} {
		_, err := v.getTableInfo(99)
		require.NoError(t, err)
		require.False(t, v.gc(105))
		_, err = v.getTableInfo(105)
		require.ErrorAs(t, err, new(*TableDeletedError))
		_, err = v.getTableInfo(110)
		require.NoError(t, err)
	}
}
