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
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
	pdgc "github.com/tikv/pd/client/clients/gc"
)

func (p *persistentStorage) reloadCatalog(ctx context.Context, ts uint64, version, schemaID, tableID int64) (*PersistedDDLEvent, error) {
	return p.refreshCatalog(ctx, ts, &model.Job{
		Type: model.ActionRefreshMeta, SchemaID: schemaID, TableID: tableID,
		BinlogInfo: &model.HistoryInfo{SchemaVersion: version, FinishedTS: ts},
	})
}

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
	_, err = p.reloadCatalog(context.Background(), boundary.Ver, 10, 100, 101)
	require.Error(t, err)
	require.Empty(t, p.databaseMap)
	require.Empty(t, p.tableTriggerDDLHistory)
	raw, err := p.reloadCatalog(context.Background(), boundary.Ver, 10, 100, 101)
	require.NoError(t, err)
	require.Len(t, raw.Catalog, 1)
	require.Equal(t, int64(101), raw.Catalog[0].Tables[0].ID)
	require.Contains(t, p.tableMap, int64(101))
	require.NotContains(t, p.tableMap, int64(102))
	require.NotContains(t, p.tableMap, int64(201))
	// Retrying the same boundary preserves the original scheduling decision.
	again, err := p.reloadCatalog(context.Background(), boundary.Ver, 10, 100, 101)
	require.NoError(t, err)
	trigger, ok, err := buildDDLEventForCatalog(again, nil, common.DDLSpanTableID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, trigger.NeedAddedTables, 1)
	require.Equal(t, int64(101), trigger.NeedAddedTables[0].TableID)
	require.Len(t, p.tableTriggerDDLHistory, 1)
	historical, err := p.getTableInfoAtTs(101, boundary.Ver)
	require.NoError(t, err)
	require.Equal(t, "original", historical.GetTableName())
	// Missing objects are valid, idempotent deletions in a refresh.
	_, err = p.reloadCatalog(context.Background(), boundary.Ver+1, 11, 999, 0)
	require.NoError(t, err)
	_, err = p.reloadCatalog(context.Background(), boundary.Ver+2, 12, 100, 999)
	require.NoError(t, err)
	require.Contains(t, p.tableMap, int64(101))
}

func TestDDLRejectsMissingLocalMetadata(t *testing.T) {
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
	// The upstream snapshot contains both objects, but an ordinary DDL
	// cannot establish when a missing object first became visible.
	ts := version.Ver + 1
	for _, tc := range []struct {
		name    string
		wantErr error
	}{
		{"database", errors.ErrSnapshotSchemaNotFound},
		{"table", errors.ErrSchemaStorageTableMiss},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{dbInfo: db, tables: []*model.TableInfo{info}}})
			defer p.close()
			p.kvStorage = kvStore
			if tc.name == "database" {
				delete(p.databaseMap, db.ID)
			} else {
				delete(p.tableMap, info.ID)
			}
			local := &keyspaceSchemaStore{ctx: t.Context(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
			job := buildAddColumnJobForTest(db.ID, info.ID, ts)
			job.BinlogInfo.SchemaVersion = 1
			local.unsortedCache.addDDLEvent(DDLJobWithCommitTs{Job: job, CommitTs: ts})
			local.pendingResolvedTs.Store(ts + 1)
			local.tryUpdateResolvedTs()

			require.NotNil(t, local.failure.Load())
			require.Equal(t, ts-1, local.resolvedTs.Load())
			require.ErrorIs(t, local.failure.Load().err, tc.wantErr)
			require.Empty(t, p.tableTriggerDDLHistory)
			require.Empty(t, p.tablesDDLHistory[info.ID])
		})
	}
}

func TestExchangePartitionRequiresBothTables(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("db")},
		tables: []*model.TableInfo{newEligibleTableInfoForTest(30, "t")},
	}})
	defer p.close()
	job := buildExchangePartitionJobForTest(10, 30, 20, "p", []int64{30, 22}, 100)
	require.ErrorIs(t, p.handleDDLJob(job), errors.ErrSchemaStorageTableMiss)

	p.tableMap[20] = &BasicTableInfo{SchemaID: 11, Name: "p"}
	require.ErrorIs(t, p.handleDDLJob(job), errors.ErrSnapshotSchemaNotFound)
	require.Empty(t, p.tableTriggerDDLHistory)
	require.Empty(t, p.tablesDDLHistory)
}

func TestPitrExistingTableReceivesCatalogRefresh(t *testing.T) {
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), StartTs: 100, FinishedTs: 100,
		Catalog: []SchemaCatalog{{SchemaID: 10, SchemaName: "db", Tables: []*model.TableInfo{
			newEligibleTableInfoForTest(20, "existing"), newEligibleTableInfoForTest(30, "new"),
		}}},
		CatalogBefore: previousTablesForTest(SchemaCatalog{
			SchemaID: 10, SchemaName: "db", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "existing")},
		}),
	}
	trigger, ok, err := buildDDLEventForCatalog(raw, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Nil(t, trigger.BlockedTables)
	require.Len(t, trigger.NeedAddedTables, 1)
	require.Equal(t, int64(30), trigger.NeedAddedTables[0].TableID)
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
}

type restoreTestStorage struct {
	kv.Storage
	kv.StorageWithPD
	client pd.Client
}

func (s restoreTestStorage) GetPDClient() pd.Client { return s.client }

func TestPitrRegisterChecksUpstreamGC(t *testing.T) {
	if kerneltype.IsClassic() {
		testRestoreRegistration(t, false)
		return
	}
	t.Run("gc-state", func(t *testing.T) { testRestoreRegistration(t, false) })
	t.Run("legacy", func(t *testing.T) { testRestoreRegistration(t, true) })
}

func testRestoreRegistration(t *testing.T, legacy bool) {
	ctx := t.Context()
	original := config.GetGlobalServerConfig()
	cfg := original.Clone()
	cfg.EnableLegacySafePoint = legacy
	config.StoreGlobalServerConfig(cfg)
	defer config.StoreGlobalServerConfig(original)
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), StartTs: 100, FinishedTs: 100,
		Catalog: []SchemaCatalog{{SchemaID: 10, SchemaName: "db", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}}},
	}
	require.NoError(t, writePersistedDDLEvent(p.db, raw))
	p.tableTriggerDDLHistory = updateDDLHistoryForCatalog(updateDDLHistoryFuncArgs{ddlEvent: raw, tablesDDLHistory: p.tablesDDLHistory})
	updateSchemaMetadataForCatalog(updateSchemaMetadataFuncArgs{event: raw, databaseMap: p.databaseMap, tableMap: p.tableMap, partitionMap: p.partitionMap})
	local := &keyspaceSchemaStore{ctx: ctx, dataStorage: p}
	local.resolvedTs.Store(1000)
	store := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	pdClient, state := newMockGCServiceClientForSchemaStoreGC(t)
	state.txnSafePoint = 101
	p.pdCli = pdClient
	var readErr error
	getPoint := func(_ context.Context, point uint64) (uint64, error) {
		require.Zero(t, point)
		return state.txnSafePoint, readErr
	}
	switch {
	case kerneltype.IsClassic():
		pdClient.UpdateGCSafePointFunc = getPoint
	case legacy:
		// The multi-tenant client must never be used for a legacy GC read.
		p.pdCli = nil
		p.kvStorage = restoreTestStorage{client: &gc.MockPDClient{UpdateGCSafePointFunc: getPoint}}
	default:
		p.keyspaceID = 42
		pdClient.GetGCStatesClientFunc = func(id uint32) pdgc.GCStatesClient {
			require.Equal(t, p.keyspaceID, id)
			return &mockSchemaStoreGCStatesClient{state: state}
		}
	}
	err := store.RegisterTable(ctx, common.DefaultKeyspace, 20, 100)
	require.True(t, errors.ErrSnapshotLostByGC.Equal(errors.Cause(err)))
	require.Empty(t, p.tableRegisteredCount)
	affected, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"db.*"}}, "", false, false)
	require.NoError(t, err)
	events, end, err := store.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), affected, nil, 100, 0, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(1000), end)
	require.Empty(t, events)
	require.Nil(t, local.failure.Load())
	require.NoError(t, local.waitResolvedTs(ctx, 0, 500, 0))
	require.NoError(t, store.RegisterTable(ctx, common.DefaultKeyspace, 20, 500))
	require.NoError(t, p.unregisterTable(20))
	if legacy || kerneltype.IsClassic() {
		readErr = context.DeadlineExceeded
		require.ErrorIs(t, store.RegisterTable(ctx, common.DefaultKeyspace, 20, 100), errors.ErrPDEtcdAPIError)
		require.Zero(t, p.tableRegisteredCount[20])
		readErr = nil
	}
	for _, point := range []uint64{99, 100} {
		state.txnSafePoint = point
		require.NoError(t, store.RegisterTable(ctx, common.DefaultKeyspace, 20, 100))
		require.NoError(t, p.unregisterTable(20))
	}
}

func TestPitrCatalogRefreshRejectsTableOnlyDDLCollision(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	raw := &PersistedDDLEvent{Type: byte(model.ActionAddColumn), FinishedTs: 100, TableID: 20}
	require.NoError(t, writePersistedDDLEvent(p.db, raw))
	// Table-only DDLs are absent from trigger history, and KV must not be read.
	_, err := p.reloadCatalog(context.Background(), 100, 1, 1, 20)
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
		{FinishedTs: 100, CatalogBefore: previousTablesForTest(db[0])},
		{FinishedTs: 110, Catalog: db},
	} {
		raw.Type = byte(model.ActionRefreshMeta)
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

func TestMissingRenameSourceBeforePersistence(t *testing.T) {
	for _, multi := range []bool{false, true} {
		name := "single"
		if multi {
			name = "multi"
		}
		t.Run(name, func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{dbInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("shop")}, tables: []*model.TableInfo{newEligibleTableInfoForTest(21, "u")}}})
			defer p.close()
			job := buildRenameTableJobForTest(1, 20, "t2", 100, &model.InvolvingSchemaInfo{Database: "shop", Table: "t"})
			job.Query = "RENAME TABLE shop.t TO shop.t2"
			job.Version = model.JobVersion2
			job.FillArgs(&model.RenameTableArgs{OldSchemaID: 1, NewSchemaID: 1, TableID: 20, OldSchemaName: ast.NewCIStr("shop"), OldTableName: ast.NewCIStr("t"), NewTableName: ast.NewCIStr("t2")})
			if multi {
				job = buildRenameTablesJobForTest([]int64{1, 1}, []int64{1, 1}, []int64{21, 20}, []string{"shop", "shop"}, []string{"u", "t"}, []string{"u2", "t2"}, 100)
				job.Query = "RENAME TABLE shop.u TO shop.u2, shop.t TO shop.t2"
			}
			err := p.handleDDLJob(job)
			require.ErrorIs(t, err, errors.ErrSchemaStorageTableMiss)
			require.Empty(t, p.tableTriggerDDLHistory)
			require.Equal(t, "u", p.tableMap[21].Name)
			snap := p.db.NewSnapshot()
			defer snap.Close()
			stored, err := lookupPersistedDDLEvent(snap, 100, nil, 0)
			require.NoError(t, err)
			require.Nil(t, stored)
		})
	}
}

func TestDroppedSequenceAfterCatalogGC(t *testing.T) {
	source, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer source.Close()
	db := &model.DBInfo{ID: 1, Name: ast.NewCIStr("shop")}
	seq := &model.TableInfo{ID: 40, Name: ast.NewCIStr("my_seq"), Sequence: &model.SequenceInfo{}}
	txn, err := source.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(db))
	require.NoError(t, m.CreateSequenceAndSetSeqValue(db.ID, seq, 1))
	require.NoError(t, txn.Commit(t.Context()))
	initial, err := source.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	p := newPersistentStorage(t.Context(), t.TempDir(), 0, nil, source)
	require.NoError(t, p.initialize(t.Context(), initial.Ver))
	defer p.close()
	require.NotContains(t, p.tableMap, int64(40))
	txn, err = source.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).DropSequence(db.ID, 40))
	require.NoError(t, txn.Commit(t.Context()))
	gc, err := source.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	require.NoError(t, p.handleDDLJob(&model.Job{Type: model.ActionDropSequence, SchemaID: db.ID, TableID: 40, BinlogInfo: &model.HistoryInfo{FinishedTS: gc.Ver, SchemaVersion: 1}}))
	p.updateUpperBound(UpperBoundMeta{ResolvedTs: gc.Ver})
	old := config.GetGlobalServerConfig().Debug.SchemaStore.EnableGC
	config.GetGlobalServerConfig().Debug.SchemaStore.EnableGC = true
	defer func() { config.GetGlobalServerConfig().Debug.SchemaStore.EnableGC = old }()
	p.doGc(t.Context(), gc.Ver)
	require.Equal(t, gc.Ver, p.gcTs)
	_, err = p.reloadCatalog(t.Context(), gc.Ver+1, 2, 0, 0)
	require.NoError(t, err)
}
