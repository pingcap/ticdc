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
	"fmt"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

type countedCatalogReader struct {
	meta.Reader
	databaseReads, databaseScans, tableReads, tableScans int
}

func (r *countedCatalogReader) GetDatabase(id int64) (*model.DBInfo, error) {
	r.databaseReads++
	return r.Reader.GetDatabase(id)
}

func (r *countedCatalogReader) ListDatabases() ([]*model.DBInfo, error) {
	r.databaseScans++
	return r.Reader.ListDatabases()
}

func (r *countedCatalogReader) GetTable(dbID, tableID int64) (*model.TableInfo, error) {
	r.tableReads++
	return r.Reader.GetTable(dbID, tableID)
}

func (r *countedCatalogReader) ListTables(ctx context.Context, id int64) ([]*model.TableInfo, error) {
	r.tableScans++
	return r.Reader.ListTables(ctx, id)
}

func TestPitrCatalogPointReads(t *testing.T) {
	ctx := context.Background()
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer store.Close()
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 100, Name: ast.NewCIStr("shop")}))
	for id := int64(101); id < 201; id++ {
		require.NoError(t, m.CreateTableOrView(100, newEligibleTableInfoForTest(id, fmt.Sprintf("t%d", id))))
	}
	require.NoError(t, txn.Commit(ctx))
	v, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	for _, tc := range []struct {
		name                                 string
		dbID, tableID                        int64
		dbReads, dbScans, tblReads, tblScans int
	}{
		{"table", 100, 101, 1, 0, 1, 0}, {"database", 100, 0, 1, 0, 0, 0}, {"global", 0, 0, 0, 1, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &countedCatalogReader{Reader: getSnapshotMeta(store, v.Ver)}
			catalogs, err := readCatalogScope(ctx, reader, tc.dbID, tc.tableID)
			require.NoError(t, err)
			require.Len(t, catalogs, 1)
			require.Equal(t, int64(100), catalogs[0].SchemaID)
			require.Equal(t, tc.name == "database", len(catalogs[0].Tables) == 0)
			require.Equal(t, []int{tc.dbReads, tc.dbScans, tc.tblReads, tc.tblScans}, []int{reader.databaseReads, reader.databaseScans, reader.tableReads, reader.tableScans})
		})
	}
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	p.kvStorage = store
	dbEvent, err := p.reloadCatalog(ctx, v.Ver, 1, 100, 0)
	require.NoError(t, err)
	require.Empty(t, dbEvent.Catalog[0].Tables)
	require.Empty(t, p.databaseMap[100].Tables)
	_, err = p.reloadCatalog(ctx, v.Ver+1, 2, 100, 101)
	require.NoError(t, err)
	require.Len(t, p.tableMap, 1)
	require.Empty(t, p.tablesDDLHistory[102])
	require.Nil(t, p.cachedCatalogIndex(v.Ver+1))
	// An existing database marker must not disturb a live dispatcher.
	_, err = p.reloadCatalog(ctx, v.Ver+2, 3, 100, 0)
	require.NoError(t, err)
	require.Contains(t, p.databaseMap[100].Tables, int64(101))
	require.Equal(t, []uint64{v.Ver + 1}, p.tablesDDLHistory[101])
	// A later real KV change is not swallowed by an earlier database refresh.
	txn, err = store.Begin()
	require.NoError(t, err)
	info := newEligibleTableInfoForTest(101, "renamed")
	require.NoError(t, meta.NewMutator(txn).UpdateTable(100, info))
	require.NoError(t, txn.Commit(ctx))
	changed, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	updated, err := p.reloadCatalog(ctx, changed.Ver, 3, 100, 101)
	require.NoError(t, err)
	require.NotNil(t, updated)
	require.Equal(t, "renamed", p.tableMap[101].Name)
	// A refresh can update the schema without admitting the same physical ID again.
	event, ok, err := buildDDLEventForCatalog(updated, nil, common.DDLSpanTableID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, event.NeedAddedTables)
	require.NotNil(t, event.BlockedTables)
	require.ElementsMatch(t, []int64{common.DDLSpanTableID, 101}, event.BlockedTables.TableIDs)
	require.Equal(t, "renamed", event.TableNameChange.AddName[0].TableName)
	perTable, err := p.fetchTableDDLEvents(common.NewDispatcherID(), 101, nil, nil, v.Ver+2, changed.Ver)
	require.NoError(t, err)
	require.Len(t, perTable, 1)
	require.Equal(t, event.BlockedTables, perTable[0].BlockedTables)
	require.Equal(t, "renamed", perTable[0].TableInfo.GetTableName())
	// An unrelated DDL and another refresh must preserve the first admission.
	require.NoError(t, p.handleDDLJob(buildCreateSchemaJobForTest(200, "another", changed.Ver+1)))
	afterDDL, err := p.reloadCatalog(ctx, changed.Ver+2, 4, 100, 101)
	require.NoError(t, err)
	require.NotNil(t, afterDDL)
	tables, err := p.getAllPhysicalTables(changed.Ver+2, nil, nil)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, v.Ver+1, tables[0].RestoreTs)

	// DROP DATABASE still retires all locally known tables, even if
	// no individual deletion marker was observed.
	txn, err = store.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).DropDatabase(100))
	require.NoError(t, txn.Commit(ctx))
	dropped, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	_, err = p.reloadCatalog(ctx, dropped.Ver, 5, 100, 0)
	require.NoError(t, err)
	require.NotContains(t, p.databaseMap, int64(100))
	events, err := p.fetchTableTriggerDDLEvents(nil, nil, changed.Ver+2, dropped.Ver, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, []int64{101}, events[0].NeedDroppedTables.TableIDs)
}

func TestIgnoredControlDDLSkipsMetadataCheck(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	local := &keyspaceSchemaStore{ctx: context.Background(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
	local.resolvedTs.Store(90)
	local.pendingResolvedTs.Store(160)
	for i, kind := range []model.ActionType{
		model.ActionCreateResourceGroup, model.ActionAlterResourceGroup, model.ActionDropResourceGroup,
		model.ActionCreateSequence, model.ActionAlterSequence, model.ActionDropSequence,
		model.ActionCreatePlacementPolicy, model.ActionAlterPlacementPolicy, model.ActionDropPlacementPolicy,
		model.ActionAlterTableMode, model.ActionType(255),
	} {
		// Control jobs can use SchemaID for a resource group instead of a database.
		ts := uint64(100 + i)
		local.unsortedCache.addDDLEvent(DDLJobWithCommitTs{
			Job: &model.Job{
				Type: kind, SchemaID: 1,
				BinlogInfo: &model.HistoryInfo{FinishedTS: ts, SchemaVersion: int64(i + 1)},
			},
			CommitTs: ts,
		})
	}
	create := buildCreateSchemaJobForTest(100, "after_control_ddl", 150)
	create.BinlogInfo.SchemaVersion = 12
	local.unsortedCache.addDDLEvent(DDLJobWithCommitTs{Job: create, CommitTs: 150})
	local.tryUpdateResolvedTs()
	require.Equal(t, uint64(160), local.resolvedTs.Load())
	require.Equal(t, uint64(150), local.finishedDDLTs)
	require.Empty(t, local.schemaErrors)
	require.Contains(t, p.databaseMap, int64(100))
	require.Equal(t, []uint64{150}, p.tableTriggerDDLHistory)
}

func TestRecoverSchemaDoesNotRequireExistingCatalog(t *testing.T) {
	for _, empty := range []bool{true, false} {
		t.Run(fmt.Sprintf("empty=%t", empty), func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), nil)
			defer p.close()
			local := &keyspaceSchemaStore{ctx: context.Background(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
			local.resolvedTs.Store(90)
			local.pendingResolvedTs.Store(110)
			var tables []*model.TableInfo
			if !empty {
				tables = []*model.TableInfo{newEligibleTableInfoForTest(200, "t")}
			}
			job := buildRecoverSchemaJobForTest(100, "recovered", tables, 100)
			job.BinlogInfo.SchemaVersion = 1
			local.unsortedCache.addDDLEvent(DDLJobWithCommitTs{Job: job, CommitTs: 100})
			local.tryUpdateResolvedTs()
			require.Equal(t, uint64(110), local.resolvedTs.Load())
			require.Empty(t, local.schemaErrors)
			require.Equal(t, "recovered", p.databaseMap[100].Name)
			require.Len(t, p.databaseMap[100].Tables, len(tables))
		})
	}
}

func TestPitrRefreshFailureReportsWithoutRegistry(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	local := &keyspaceSchemaStore{ctx: context.Background(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
	gcCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	local.stopGCRenewal = cancel
	local.resolvedTs.Store(90)
	local.pendingResolvedTs.Store(120)
	fetcher := &ddlJobFetcher{cacheDDLEvent: local.writeDDLEvent}
	fetcher.input([]common.RawKVEntry{
		{Key: schemaDiffStart, Value: []byte("{"), OpType: common.OpTypePut, CRTs: 100},
	}, nil)
	local.tryUpdateResolvedTs()
	require.Equal(t, uint64(99), local.resolvedTs.Load())
	require.ErrorIs(t, gcCtx.Err(), context.Canceled)
	require.True(t, local.ingestionStopped.Load())
	require.Empty(t, local.unsortedCache.fetchSortedDDLEventBeforeTS(120))
	s := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	events, end, err := s.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), nil, nil, 90, 0, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(90), end)
	require.Len(t, events, 1)
	require.NotEmpty(t, events[0].Err)
	require.Error(t, local.waitResolvedTs(context.Background(), 0, 100, 0, nil))
	local.recordSchemaError(100, 0, errors.ErrUnmarshalFailed.GenWithStackByArgs())
	require.Len(t, local.schemaErrors, 1)
	// A failure beyond the requested end must not block a bounded changefeed.
	require.NoError(t, local.waitResolvedTs(t.Context(), 0, 99, 0, nil))
	for _, target := range []uint64{0, 100, 101} {
		_, err = s.GetTableDDLEventState(common.DefaultKeyspace, 20, target)
		require.True(t, errors.ShouldFailChangefeed(err))
	}
	bounded, err := s.GetTableDDLEventState(common.DefaultKeyspace, 20, 98)
	require.NoError(t, err)
	require.EqualValues(t, 98, bounded.ResolvedTs)
	events, end, err = s.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), nil, nil, 90, 98, 100)
	require.NoError(t, err)
	require.Empty(t, events)
	require.Equal(t, uint64(98), end)
	local.resolvedTs.Store(90)
	// All partitions in a failed database are fenced, including when the
	// table name changes. Other databases and earlier timestamps are safe.
	local.schemaErrors = nil
	p.databaseMap[1] = &BasicDatabaseInfo{Name: "shop", Tables: map[int64]bool{2: true}}
	p.tableMap[2] = &BasicTableInfo{SchemaID: 1, Name: "t"}
	p.partitionMap[2] = BasicPartitionInfo{21: true, 22: true}
	p.tableMap[3] = &BasicTableInfo{SchemaID: 9, Name: "t"}
	local.recordSchemaError(102, 1, errors.ErrSnapshotSchemaNotFound.GenWithStackByArgs(1))
	require.Error(t, local.waitResolvedTs(context.Background(), 2, 102, 0, nil))
	for _, id := range []int64{21, 22} {
		require.Nil(t, local.schemaErrorForTable(id, 101))
		require.NotNil(t, local.schemaErrorForTable(id, 102))
	}
	require.Nil(t, local.schemaErrorForTable(3, 102))
	excluded, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"other.*"}}, "", false, false)
	require.NoError(t, err)
	require.Nil(t, local.schemaErrorForFilter(excluded))
	// Catalog enumeration must also observe a failure recorded while waiting.
	included, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"shop.*"}}, "", false, false)
	require.NoError(t, err)
	require.Error(t, local.waitResolvedTs(context.Background(), 0, 102, 0, included))
}

func TestPitrSnapshotReadRetryKeepsBoundary(t *testing.T) {
	ctx := context.Background()
	kvStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer kvStore.Close()
	txn, err := kvStore.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 100, Name: ast.NewCIStr("shop")}))
	require.NoError(t, m.CreateTableOrView(100, newEligibleTableInfoForTest(101, "late")))
	require.NoError(t, txn.Commit(ctx))
	boundary, err := kvStore.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	p.kvStorage = kvStore
	s := &keyspaceSchemaStore{ctx: ctx, pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
	s.resolvedTs.Store(boundary.Ver - 1)
	s.pendingResolvedTs.Store(boundary.Ver + 1)
	s.unsortedCache.addDDLEvent(DDLJobWithCommitTs{CommitTs: boundary.Ver, Job: &model.Job{
		Type: model.ActionRefreshMeta, SchemaID: 100, TableID: 101,
		BinlogInfo: &model.HistoryInfo{FinishedTS: boundary.Ver, SchemaVersion: 1},
	}})
	const name = "github.com/pingcap/ticdc/logservice/schemastore/failCatalogSnapshotRead"
	require.NoError(t, failpoint.Enable(name, "1*return(true)"))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(name)) })
	s.tryUpdateResolvedTs()
	require.Equal(t, boundary.Ver-1, s.resolvedTs.Load())
	require.Empty(t, p.tableMap)
	require.Empty(t, s.schemaErrors) // A transient read must not fail the feed permanently.
	s.tryUpdateResolvedTs()
	require.Equal(t, boundary.Ver+1, s.resolvedTs.Load())
	require.Equal(t, []uint64{boundary.Ver}, p.tableTriggerDDLHistory)
	snap := p.db.NewSnapshot()
	defer snap.Close()
	raw := readPersistedDDLEvent(snap, boundary.Ver)
	ddl, ok, err := buildDDLEvent(&raw, nil, nil, common.DDLSpanTableID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, boundary.Ver, ddl.FinishedTs)
	require.Len(t, ddl.NeedAddedTables, 1)
	require.True(t, ddl.NeedAddedTables[0].Restored)
}

func TestFailedRefreshIsolatesProgress(t *testing.T) {
	for _, id := range []int64{0, 20} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
				{dbInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("shop")}, tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}},
				{dbInfo: &model.DBInfo{ID: 2, Name: ast.NewCIStr("other")}, tables: []*model.TableInfo{newEligibleTableInfoForTest(30, "t")}},
			})
			defer p.close()
			s := &keyspaceSchemaStore{ctx: t.Context(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
			s.resolvedTs.Store(90)
			gcCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s.stopGCRenewal = cancel
			s.pendingResolvedTs.Store(130)
			s.unsortedCache.addDDLEvent(DDLJobWithCommitTs{
				CommitTs: 100, Job: &model.Job{
					Type: model.ActionRefreshMeta, SchemaID: 1, TableID: id, BinlogInfo: &model.HistoryInfo{FinishedTS: 100, SchemaVersion: 1},
				},
				Err: errors.ErrSnapshotLostByGC.GenWithStackByArgs(100, 101),
			})
			for _, job := range []*model.Job{buildCreateTableJobForTest(1, 20, "t", 110), buildCreateTableJobForTest(2, 31, "new_table", 120)} {
				job.BinlogInfo.SchemaVersion = int64(job.BinlogInfo.FinishedTS)
				s.unsortedCache.addDDLEvent(DDLJobWithCommitTs{Job: job, CommitTs: job.BinlogInfo.FinishedTS})
			}
			s.tryUpdateResolvedTs()
			require.Empty(t, s.unsortedCache.fetchSortedDDLEventBeforeTS(130))
			require.Equal(t, uint64(130), s.resolvedTs.Load())
			require.Len(t, s.schemaErrors, 1)
			require.NoError(t, gcCtx.Err(), "a scoped failure must keep the shared GC barrier")
			renamed, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"shop.restored"}}, "", false, false)
			require.NoError(t, err)
			require.NotNil(t, s.schemaErrorForFilter(renamed), "the old table name does not exclude a restored name")
			require.Contains(t, p.tableMap, int64(31))
			_, err = s.failedDependency(&model.Job{Type: model.ActionRenameTable, SchemaID: 2, TableID: 20})
			require.Error(t, err)
			_, err = s.failedDependency(&model.Job{Type: model.ActionRefreshMeta})
			require.Error(t, err)
			store := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: s}}
			bounded, err := store.GetTableDDLEventState(common.DefaultKeyspace, 20, 99)
			require.NoError(t, err)
			require.EqualValues(t, 99, bounded.ResolvedTs)
			_, err = store.GetTableDDLEventState(common.DefaultKeyspace, 20, 100)
			require.True(t, errors.ShouldFailChangefeed(err))
			_, err = store.GetTableDDLEventState(common.DefaultKeyspace, 20, 0)
			require.True(t, errors.ShouldFailChangefeed(err))
			shared, err := store.GetTableDDLEventState(common.DefaultKeyspace, common.DDLSpanTableID, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(130), shared.ResolvedTs)
			healthy, err := store.GetTableDDLEventState(common.DefaultKeyspace, 30, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(130), healthy.ResolvedTs)
			for _, db := range []string{"shop", "other"} {
				f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{db + ".*"}}, "", false, false)
				require.NoError(t, err)
				events, end, err := store.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), f, nil, 90, 0, 100)
				require.NoError(t, err)
				require.Len(t, events, 1)
				if db == "shop" {
					require.NotEmpty(t, events[0].Err)
					require.Equal(t, uint64(90), end)
				} else {
					require.Empty(t, events[0].Err)
					require.Equal(t, uint64(120), events[0].FinishedTs)
					require.Equal(t, uint64(130), end)
				}
			}
		})
	}
}

func TestPitrLookupAcrossOrdinaryDDL(t *testing.T) {
	path := t.TempDir()
	p := newPersistentStorageForTest(path, []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("shop")},
		tables: []*model.TableInfo{
			newEligibleTableInfoForTest(11, "A"),
			newEligibleTableInfoForTest(12, "B"),
			newEligiblePartitionTableInfoForTest(20, "p", []model.PartitionDefinition{{ID: 21}, {ID: 22}}),
		},
	}, {dbInfo: &model.DBInfo{ID: 30, Name: ast.NewCIStr("tmp")}}})
	defer func() { require.NoError(t, p.close()) }()
	check := func(id int64, name string, want ...int64) {
		raw := &PersistedDDLEvent{Catalog: []SchemaCatalog{{
			SchemaID: 10, Tables: []*model.TableInfo{newEligibleTableInfoForTest(id, name)},
		}}}
		require.NoError(t, p.captureCatalogBefore(raw, 10, id))
		var got []int64
		for _, old := range raw.CatalogBefore {
			got = append(got, old.TableID)
		}
		require.Equal(t, want, got)
	}
	// Warm both lookups before the owners change.
	check(21, "a", 11, 20)
	require.NoError(t, p.handleDDLJob(buildRenameTablesJobForTest(
		[]int64{10, 10}, []int64{10, 10}, []int64{11, 12},
		[]string{"shop", "shop"}, []string{"A", "B"}, []string{"B", "A"}, 100)))
	check(21, "b", 11, 20)
	// TiDB records the final name in both entries for a two-hop rename.
	job := buildRenameTablesJobForTest(
		[]int64{10, 30}, []int64{30, 10}, []int64{12, 12},
		[]string{"shop", "tmp"}, []string{"A", "t"}, []string{"C", "C"}, 105)
	job.Query = "RENAME TABLE shop.A TO tmp.t, tmp.t TO shop.C"
	require.NoError(t, p.handleDDLJob(job))
	require.NoError(t, p.handleDDLJob(buildExchangePartitionJobForTest(10, 11, 20, "p", []int64{11, 22}, 110)))
	require.NoError(t, p.handleDDLJob(buildTruncatePartitionJobForTest(10, 20, "p", []int64{11, 23}, 120)))
	verify := func() {
		check(11, "B", 20, 21)
		check(23, "c", 12, 20)
		check(99, "a")
		check(22, "free")
	}
	verify()
	require.NoError(t, p.close())
	p = loadPersistentStorageFromPathForTest(path, 120)
	verify()
	require.NoError(t, p.handleDDLJob(buildDropSchemaJobForTest(10, 130)))
	check(11, "b")
}

func BenchmarkCatalogTableRefresh(b *testing.B) {
	for _, size := range []int{1000, 10000, 100000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			db := &BasicDatabaseInfo{Tables: make(map[int64]bool, size)}
			p := &persistentStorage{
				databaseMap:  map[int64]*BasicDatabaseInfo{1: db},
				tableMap:     make(map[int64]*BasicTableInfo, size),
				partitionMap: make(map[int64]BasicPartitionInfo),
			}
			for id := int64(1); id <= int64(size); id++ {
				db.Tables[id] = true
				p.tableMap[id] = &BasicTableInfo{SchemaID: 1, Name: fmt.Sprintf("t%d", id)}
				if id%10 == 0 {
					p.partitionMap[id] = BasicPartitionInfo{id + 1000000: nil, id + 2000000: nil}
				}
			}
			var batch []*model.TableInfo
			for i := size + 1; i <= size+100; i++ {
				batch = append(batch, newEligibleTableInfoForTest(int64(i), fmt.Sprintf("t%d", i)))
			}
			b.ReportAllocs()
			for b.Loop() {
				// Include the first lookup after a cold start in every batch.
				db.tableIDsByName, p.partitionOwners = nil, nil
				for _, table := range batch {
					raw := &PersistedDDLEvent{Catalog: []SchemaCatalog{{SchemaID: 1, Tables: []*model.TableInfo{table}}}}
					if err := p.captureCatalogBefore(raw, 1, table.ID); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkCatalogDispatcherLookup(b *testing.B) {
	for _, size := range []int{1000, 10000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			db := SchemaCatalog{SchemaID: 1, SchemaName: "shop"}
			for i := 1; i <= size; i++ {
				db.Tables = append(db.Tables, newEligibleTableInfoForTest(int64(i), fmt.Sprintf("t%d", i)))
			}
			raw := &PersistedDDLEvent{
				Type:    byte(model.ActionRefreshMeta),
				Catalog: []SchemaCatalog{db}, CatalogBefore: previousTablesForTest(db), FinishedTs: 100,
			}
			p := &persistentStorage{}
			p.catalogIndexes.Store(uint64(100), newCatalogIndex(raw))
			b.ReportAllocs()
			for b.Loop() {
				entry := p.readTableDDL(nil, 100)
				_, ok, err := buildTableDDLEvent(&entry, nil, nil, int64(size))
				if err != nil || !ok {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRegistrationAfterLocalGCReportsSnapshotLoss(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	p.gcTs = 101
	local := &keyspaceSchemaStore{ctx: t.Context(), dataStorage: p}
	local.resolvedTs.Store(120)
	s := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	err := s.RegisterTable(t.Context(), common.DefaultKeyspace, 20, 100)
	require.True(t, errors.ErrSnapshotLostByGC.Equal(err))
	require.True(t, errors.ShouldFailChangefeed(err))
	require.Empty(t, p.tableRegisteredCount)
	require.Empty(t, local.schemaErrors)
}
