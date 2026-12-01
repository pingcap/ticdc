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
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestPitrRestoreScope(t *testing.T) {
	for _, tc := range []struct {
		a, b    []string
		overlap bool
	}{
		{[]string{"a.*"}, []string{"b.*"}, false},
		{[]string{"a.t"}, []string{"a.other"}, false},
		{[]string{"a.*"}, []string{"*.*", "!a.*"}, false},
		{[]string{"*.*"}, []string{"new_table_db.*"}, true},
		{[]string{"new_*.*"}, []string{"new_db.t"}, true},
		{[]string{"a.t"}, []string{"A.T"}, true},
		{[]string{"*.*"}, []string{"*.*"}, true},
		{[]string{"a.*", "b.*"}, []string{"b.*"}, true},
		{[]string{"a.*", "b.*"}, []string{"c.*"}, false},
	} {
		require.Equal(t, tc.overlap, restoreScopesMayOverlap(tc.a, tc.b, false), "%v / %v", tc.a, tc.b)
	}
}

func TestPitrRestoreCheckpointLifecycle(t *testing.T) {
	k := common.KeyspaceMeta{ID: 7}
	local := &keyspaceSchemaStore{}
	local.resolvedTs.Store(90)
	store := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{7: local}}
	check := func(rules []string, ddlTs, want, start uint64) {
		t.Helper()
		limit, actualStart, err := store.RestoreCheckpoint(k, rules, false)
		require.NoError(t, err)
		require.Equal(t, want, limit)
		require.Equal(t, start, actualStart)
	}
	// Before the begin event is applied, resolved is the protection boundary.
	check([]string{"a.*"}, 90, 90, 0)
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 1, Rules: []string{"a.*"}, Status: "running", CommitTs: 100})
	local.resolvedTs.Store(150)
	check([]string{"a.*"}, 150, 100, 100)
	check([]string{"b.*"}, 150, 150, 0)
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 2, Rules: []string{"a.*"}, Status: "running", CommitTs: 120})
	local.markRestoreRefreshed(&PersistedDDLEvent{Catalog: []SchemaCatalog{{SchemaID: 1, SchemaName: "a"}}})
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 1, Rules: []string{"a.*"}, Status: "resetting", CommitTs: 159})
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 1, Deleted: true, CommitTs: 160})
	// A subscription retry must not turn an already completed task back into
	// running, or mistake a duplicate DELETE for an abort.
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 1, Rules: []string{"a.*"}, Status: "running", CommitTs: 100})
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 1, Deleted: true, CommitTs: 160})
	require.NoError(t, local.restoreTasks[1].Err)
	require.Equal(t, "resetting", local.restoreTasks[1].Status)
	local.resolvedTs.Store(200)
	// Completing one restore hands its protection to the existing R barrier.
	// Another active task still keeps its own start cap. Resuming an older
	// table-trigger checkpoint must not reactivate the completed start cap.
	check([]string{"a.*"}, 159, 120, 120)
	check([]string{"a.*"}, 160, 120, 120)
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 2, Rules: []string{"a.*"}, Status: "resetting", CommitTs: 179})
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 2, Deleted: true, CommitTs: 180})
	check([]string{"a.*"}, 180, 200, 0)
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 3, Rules: []string{"a.*"}, Status: "paused", CommitTs: 201})
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 3, Deleted: true, CommitTs: 202})
	_, _, err := store.RestoreCheckpoint(k, []string{"a.*"}, false)
	require.ErrorContains(t, err, "without a completed schema refresh")
}

func TestPitrUnregisteredRestoreFailsAffectedChangefeed(t *testing.T) {
	local := &keyspaceSchemaStore{}
	local.resolvedTs.Store(200)
	local.markRestoreRefreshed(&PersistedDDLEvent{FinishedTs: 100, Catalog: []SchemaCatalog{{SchemaID: 1, SchemaName: "restored"}}})
	store := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	limit, _, err := store.RestoreCheckpoint(common.DefaultKeyspace, []string{"restored.*"}, false)
	require.ErrorContains(t, err, "no preceding mysql.tidb_restore_registry registration")
	require.Equal(t, uint64(100), limit)
	limit, _, err = store.RestoreCheckpoint(common.DefaultKeyspace, []string{"unrelated.*"}, false)
	require.NoError(t, err)
	require.Equal(t, uint64(200), limit)
}

func TestPitrRestoreRegistryBootstrapAndRawEvents(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer store.Close()
	info := &model.TableInfo{ID: 100, Name: ast.NewCIStr("tidb_restore_registry"), PKIsHandle: true}
	for i, name := range []string{"id", "filter_strings", "status", "cmd"} {
		ft := types.NewFieldType(mysql.TypeVarchar)
		if i == 0 {
			ft = types.NewFieldType(mysql.TypeLonglong)
		}
		info.Columns = append(info.Columns, &model.ColumnInfo{ID: int64(i + 1), Name: ast.NewCIStr(name), FieldType: *ft})
	}
	txn, err := store.Begin()
	require.NoError(t, err)
	mutator := meta.NewMutator(txn)
	require.NoError(t, mutator.CreateDatabase(&model.DBInfo{ID: 99, Name: ast.NewCIStr("mysql")}))
	require.NoError(t, mutator.CreateTableOrView(99, info))
	row, err := tablecodec.EncodeOldRow(time.UTC, []types.Datum{types.NewStringDatum("a.*\x1f!a.excluded"), types.NewStringDatum("running"), types.NewStringDatum("Point Restore")}, []int64{2, 3, 4}, nil, nil)
	require.NoError(t, err)
	key := tablecodec.EncodeRowKeyWithHandle(100, kv.IntHandle(42))
	require.NoError(t, txn.Set(key, row))
	require.NoError(t, txn.Commit(context.Background()))
	ts, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	cache := newDDLCache()
	fetcher := newDDLJobFetcher(context.Background(), newTrackingSubscriptionClient(), store, pitrTestKeyspaceID(), cache.addDDLEvent, func(uint64) {})
	span, err := fetcher.initRestoreRegistry(0)
	require.NoError(t, err)
	require.NotNil(t, span)
	require.Empty(t, cache.fetchSortedDDLEventBeforeTS(ts.Ver))
	span, err = fetcher.initRestoreRegistry(ts.Ver)
	require.NoError(t, err)
	require.Equal(t, int64(100), span.TableID)
	events := cache.fetchSortedDDLEventBeforeTS(ts.Ver)
	require.Len(t, events, 1)
	require.Nil(t, events[0].Err)
	require.Equal(t, int64(42), events[0].Registry.ID)
	require.Equal(t, []string{"a.*", "!a.excluded"}, events[0].Registry.Rules)
	// Multiple deletes at one commit must not overwrite one another in cache.
	for _, id := range []int64{42, 43} {
		require.True(t, fetcher.restoreRegistryEntry(&common.RawKVEntry{Key: tablecodec.EncodeRowKeyWithHandle(100, kv.IntHandle(id)), OpType: common.OpTypeDelete, CRTs: ts.Ver + 10}))
	}
	events = cache.fetchSortedDDLEventBeforeTS(ts.Ver + 10)
	require.Len(t, events, 2)
	require.True(t, events[0].Registry.Deleted)
}

func TestPitrSubscriptionWaitsForBootstrap(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer store.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := newTrackingSubscriptionClient()
	fetcher := newDDLJobFetcher(ctx, client, store, pitrTestKeyspaceID(), func(DDLJobWithCommitTs) {}, func(uint64) {})
	finished := make(chan error, 1)
	go func() { finished <- fetcher.run(0) }()
	// The registration table is created after CDC starts, just as on a fresh
	// cluster. Do not let an empty first catalog permanently omit its span.
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 99, Name: ast.NewCIStr("mysql")}))
	require.NoError(t, m.CreateTableOrView(99, &model.TableInfo{ID: 100, Name: ast.NewCIStr("tidb_restore_registry")}))
	require.NoError(t, m.FinishBootstrap(222))
	require.NoError(t, txn.Commit(ctx))
	require.NoError(t, <-finished)
	require.Len(t, client.subscriptionPriorities(), 4)
	fetcher.close()
}

func TestPitrConcurrentRestoreCheckpoint(t *testing.T) {
	local := &keyspaceSchemaStore{}
	local.resolvedTs.Store(10000)
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 1, Rules: []string{"a.*"}, Status: "running", CommitTs: 1})
	store := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for id := int64(2); id < 200; id++ {
			local.applyRestoreRegistry(&restoreRegistryEvent{ID: id, Rules: []string{"a.*"}, Status: "running", CommitTs: uint64(id)})
			local.markRestoreRefreshed(&PersistedDDLEvent{Catalog: []SchemaCatalog{{SchemaName: "a"}}})
		}
	}()
	for i := 0; i < 200; i++ {
		limit, start, err := store.RestoreCheckpoint(common.KeyspaceMeta{}, []string{"a.*"}, false)
		require.NoError(t, err)
		require.Equal(t, uint64(1), limit)
		require.Equal(t, uint64(1), start)
	}
	<-finished
}

func TestPitrSnapshotCreateIsMetadataOnly(t *testing.T) {
	local := &keyspaceSchemaStore{}
	local.applyRestoreRegistry(&restoreRegistryEvent{ID: 1, CommitTs: 10, Rules: []string{"pitr_exp.*"}, Status: "running"})
	base := &model.Job{
		Type: model.ActionCreateTables, SchemaName: "pitr_exp", Query: "/*from(br)*/CREATE TABLE a(id int);/*from(br)*/CREATE TABLE b(id int)",
		BinlogInfo: &model.HistoryInfo{MultipleTableInfos: []*model.TableInfo{newEligibleTableInfoForTest(20, "a"), newEligibleTableInfoForTest(21, "b")}},
	}
	require.True(t, local.isRestoreSnapshotDDL(base))
	for _, tc := range []struct {
		name          string
		kind          model.ActionType
		query, schema string
	}{
		{"business_create", model.ActionCreateTables, "CREATE TABLE a(id int);CREATE TABLE b(id int)", "pitr_exp"},
		{"mixed_batch", model.ActionCreateTables, "/*from(br)*/CREATE TABLE a(id int);CREATE TABLE b(id int)", "pitr_exp"},
		{"outside_restore", model.ActionCreateTables, base.Query, "other"},
		{"repair_index", model.ActionAddIndex, "/*from(br)*/ALTER TABLE a ADD INDEX(v)", "pitr_exp"},
		{"repair_fk", model.ActionAddForeignKey, "/*from(br)*/ALTER TABLE a ADD CONSTRAINT f FOREIGN KEY(v) REFERENCES b(id)", "pitr_exp"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := *base
			job.Type = tc.kind
			job.Query = tc.query
			job.SchemaName = tc.schema
			require.False(t, local.isRestoreSnapshotDDL(&job))
		})
	}
	path := t.TempDir()
	p := newPersistentStorageForTest(path, nil)
	job := buildCreateSchemaJobForTest(100, "pitr_exp", 100)
	job.Query = "/*from(br)*/CREATE DATABASE pitr_exp"
	require.True(t, local.isRestoreSnapshotDDL(job))
	require.NoError(t, p.handleDDLJobWithRestore(job, true))
	require.Contains(t, p.databaseMap, int64(100))
	require.NoError(t, p.close())
	p = loadPersistentStorageFromPathForTest(path, 101)
	defer p.close()
	snap := p.db.NewSnapshot()
	defer snap.Close()
	raw := readPersistedDDLEvent(snap, 100)
	require.True(t, raw.RestoreSnapshotDDL)
	ddl, ok, err := buildDDLEvent(&raw, nil, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, ddl.NotSync)
	raw.RestoreSnapshotDDL = false
	ddl, ok, err = buildDDLEvent(&raw, nil, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, ddl.NotSync)
	local.restoreTasks[1].EndTs = 101
	require.False(t, local.isRestoreSnapshotDDL(base))
}
