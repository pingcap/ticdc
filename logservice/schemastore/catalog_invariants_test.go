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
	"slices"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

// One completed metadata snapshot with a cross-schema move, two exchanges,
// renames, name reuse, a real deletion and a newly admitted table. The oracle
// below is the physical ownership of the snapshot, independent of marker order.
func TestPitrPhysicalOwnership(t *testing.T) {
	ctx := t.Context()
	source, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer source.Close()
	a := &model.DBInfo{ID: 10, Name: ast.NewCIStr("a")}
	b := &model.DBInfo{ID: 11, Name: ast.NewCIStr("b")}
	c := &model.DBInfo{ID: 12, Name: ast.NewCIStr("c")}
	tbl := newEligibleTableInfoForTest
	parts := func(last int64) *model.TableInfo {
		p := tbl(20, "p")
		p.Partition = &model.PartitionInfo{Enable: true, Definitions: []model.PartitionDefinition{{ID: 21}, {ID: last}}}
		return p
	}
	initial := []mockDBInfo{
		{dbInfo: a, tables: []*model.TableInfo{parts(22), tbl(40, "old"), tbl(41, "gone")}},
		{dbInfo: b, tables: []*model.TableInfo{tbl(30, "t")}},
		{dbInfo: c, tables: []*model.TableInfo{tbl(32, "u")}},
	}
	final := []mockDBInfo{
		{dbInfo: a, tables: []*model.TableInfo{parts(30), tbl(42, "old")}},
		{dbInfo: b, tables: []*model.TableInfo{tbl(32, "renamed"), tbl(40, "moved")}},
		{dbInfo: c, tables: []*model.TableInfo{tbl(22, "other")}},
	}
	txn, err := source.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	for _, db := range final {
		require.NoError(t, m.CreateDatabase(db.dbInfo))
		for _, info := range db.tables {
			require.NoError(t, m.CreateTableOrView(db.dbInfo.ID, info))
		}
	}
	require.NoError(t, txn.Commit(ctx))
	v, err := source.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)

	type marker struct{ db, table int64 }
	run := func(t *testing.T, order []marker) {
		path := t.TempDir()
		p := newPersistentStorageForTest(path, initial)
		defer func() { require.NoError(t, p.close()) }()
		p.kvStorage = source
		start := v.Ver
		require.NoError(t, p.registerTable(30, start-1))
		for i, mark := range order {
			ts := start + uint64(i)
			_, err := p.reloadCatalog(ctx, ts, int64(i+1), mark.db, mark.table)
			require.NoError(t, err)
			if i == len(order)/2 {
				// Repeat the last committed marker after a crash, then let BR
				// retry the entire stream with fresh commit timestamps.
				require.NoError(t, p.close())
				p = loadPersistentStorageFromPathForTest(path, ts)
				p.kvStorage = source
				_, err = p.reloadCatalog(ctx, ts, int64(i+1), mark.db, mark.table)
				require.NoError(t, err)
			}
		}
		for i, mark := range order {
			_, err := p.reloadCatalog(ctx, start+uint64(len(order)+i), int64(len(order)+i+1), mark.db, mark.table)
			require.NoError(t, err)
		}
		end := start + uint64(2*len(order))
		// Replay the actual schedule, allowing gaps only inside the protected
		// interval. Both sides of every removal must first drain the old span.
		check := func(f filter.Filter, want map[int64]string) {
			active := map[int64]int64{21: a.ID, 22: a.ID, 30: b.ID, 40: a.ID, 41: a.ID}
			if f == nil {
				active[32] = c.ID
			}
			for id := range active {
				_, err := p.getTableInfoAtTs(id, start-1)
				require.NoError(t, err, "unflushed pre-restore write on %d", id)
			}
			triggers, err := p.fetchTableTriggerDDLEvents(f, nil, start-1, end, 100)
			require.NoError(t, err)
			admitted := make(map[int64]uint64)
			for _, e := range triggers {
				var blocked []int64
				if e.NeedDroppedTables != nil {
					for _, id := range e.NeedDroppedTables.TableIDs {
						require.Contains(t, active, id)
						delete(active, id)
						blocked = append(blocked, id)
					}
				}
				for _, change := range e.UpdatedSchemas {
					require.Equal(t, active[change.TableID], change.OldSchemaID)
					active[change.TableID] = change.NewSchemaID
					blocked = append(blocked, change.TableID)
				}
				for _, add := range e.NeedAddedTables {
					require.NotContains(t, active, add.TableID)
					require.True(t, add.Restored)
					require.Less(t, e.FinishedTs, start+uint64(len(order)), "retry moved the admission")
					active[add.TableID] = add.SchemaID
					admitted[add.TableID] = e.FinishedTs
				}
				if len(blocked) == 0 {
					require.Nil(t, e.BlockedTables)
					continue
				}
				require.NotNil(t, e.BlockedTables)
				require.ElementsMatch(t, append(blocked, common.DDLSpanTableID), e.BlockedTables.TableIDs)
				for _, id := range blocked {
					events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), id, f, nil, e.FinishedTs-1, e.FinishedTs)
					require.NoError(t, err)
					require.Len(t, events, 1)
					local := events[0]
					require.Equal(t, []int64{common.DDLSpanTableID, id}, local.BlockedTables.TableIDs)
					require.Empty(t, local.NeedAddedTables)
					require.Nil(t, local.TableNameChange)
					if _, survives := active[id]; survives {
						require.Nil(t, local.NeedDroppedTables)
						require.Len(t, local.UpdatedSchemas, 1)
						require.Equal(t, id, local.UpdatedSchemas[0].TableID)
						require.Contains(t, e.UpdatedSchemas, local.UpdatedSchemas[0])
					} else {
						require.Equal(t, []int64{id}, local.NeedDroppedTables.TableIDs)
						require.Empty(t, local.UpdatedSchemas)
					}
				}
			}
			// Check the first unlock, then the same metadata replayed at new TSs.
			for _, ts := range []uint64{start + uint64(len(order)) - 1, end} {
				tables, err := p.getAllPhysicalTables(ts, f, nil)
				require.NoError(t, err)
				got := map[int64]string{}
				for _, table := range tables {
					require.Equal(t, active[table.TableID], table.SchemaID)
					require.Equal(t, admitted[table.TableID], table.RestoreTs)
					got[table.TableID] = table.SchemaName + "." + table.TableName
					info, err := p.getTableInfoAtTs(table.TableID, ts)
					require.NoError(t, err)
					require.Equal(t, got[table.TableID], info.GetSchemaName()+"."+info.GetTableName())
				}
				require.Len(t, active, len(want))
				require.Len(t, tables, len(want))
				require.Equal(t, want, got)
			}
		}
		check(nil, map[int64]string{21: "a.p", 30: "a.p", 22: "c.other", 32: "b.renamed", 40: "b.moved", 42: "a.old"})
		cfg := config.NewDefaultFilterConfig()
		cfg.Rules = []string{"a.*", "b.*"}
		f, err := filter.NewFilter(cfg, "", false, false)
		require.NoError(t, err)
		check(f, map[int64]string{21: "a.p", 30: "a.p", 32: "b.renamed", 40: "b.moved", 42: "a.old"})
	}

	// BR publishes deletions, database metadata, then individual tables.
	// Vary both the source notifications and the destination order.
	var permute func([]marker, int)
	permute = func(tables []marker, i int) {
		if i < len(tables) {
			for j := i; j < len(tables); j++ {
				tables[i], tables[j] = tables[j], tables[i]
				permute(tables, i+1)
				tables[i], tables[j] = tables[j], tables[i]
			}
			return
		}
		for _, prefix := range [][]marker{
			{{10, 41}},
			{{10, 41}, {11, 30}, {10, 40}, {12, 32}, {10, 0}, {11, 0}, {12, 0}},
		} {
			order := slices.Concat(prefix, tables)
			t.Run(fmt.Sprint(order), func(t *testing.T) { run(t, order) })
		}
	}
	permute([]marker{{10, 42}, {11, 32}, {12, 22}, {10, 20}, {11, 40}}, 0)
	t.Run("global", func(t *testing.T) { run(t, []marker{{0, 0}}) })
}

// Start with an empty GC snapshot, admit a table, then move its physical
// ID across schemas in the next restore. Rebuild through the production
// initialization path from the same pre-restore snapshot at every cut.
func TestPitrColdRestartAcrossReadmission(t *testing.T) {
	ctx := t.Context()
	kvs, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer kvs.Close()
	version := func() uint64 {
		v, err := kvs.CurrentVersion(kv.GlobalTxnScope)
		require.NoError(t, err)
		return v.Ver
	}
	gcTs := version()
	txn, err := kvs.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 10, Name: ast.NewCIStr("a")}))
	require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 11, Name: ast.NewCIStr("b")}))
	require.NoError(t, m.CreateTableOrView(10, newEligibleTableInfoForTest(20, "old")))
	require.NoError(t, txn.Commit(ctx))
	first := version()
	txn, err = kvs.Begin()
	require.NoError(t, err)
	m = meta.NewMutator(txn)
	require.NoError(t, m.DropTableOrView(10, 20))
	require.NoError(t, m.CreateTableOrView(11, newEligibleTableInfoForTest(20, "new")))
	require.NoError(t, txn.Commit(ctx))
	moved := version()
	markers := []struct {
		ts        uint64
		db, table int64
	}{
		{first, 10, 20}, {moved, 10, 20}, {version(), 10, 0}, {version(), 11, 0}, {version(), 11, 20},
	}
	for cut := 0; cut <= len(markers); cut++ {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			path := t.TempDir()
			open := func() *persistentStorage {
				p := newPersistentStorage(ctx, path, 0, nil, kvs)
				require.NoError(t, p.initialize(ctx, gcTs))
				return p
			}
			p := open()
			defer func() { require.NoError(t, p.close()) }()
			replay := func(i int) {
				mark := markers[i]
				_, err := p.reloadCatalog(ctx, mark.ts, int64(i+1), mark.db, mark.table)
				require.NoError(t, err)
				tables, err := p.getAllPhysicalTables(mark.ts, nil, nil)
				require.NoError(t, err)
				switch i {
				case 0:
					require.Len(t, tables, 1)
					require.Equal(t, first, tables[0].RestoreTs)
				case 1, 2, 3:
					require.Empty(t, tables)
				default:
					require.Len(t, tables, 1)
					require.Equal(t, markers[4].ts, tables[0].RestoreTs)
				}
			}
			for i := range markers {
				replay(i)
				if i+1 == cut {
					require.NoError(t, p.close())
					p = open()
					for j := 0; j <= i; j++ {
						replay(j)
					}
				}
			}
			events, err := p.fetchTableTriggerDDLEvents(nil, nil, gcTs, markers[len(markers)-1].ts, 20)
			require.NoError(t, err)
			require.Len(t, events, 3)
			require.Equal(t, int64(20), events[0].NeedAddedTables[0].TableID)
			require.Equal(t, []int64{20}, events[1].NeedDroppedTables.TableIDs)
			require.Equal(t, int64(20), events[2].NeedAddedTables[0].TableID)
			// Old writes may still be queued when the last marker is read.
			require.NoError(t, p.registerTable(20, first))
			before, err := p.getTableInfo(20, moved-1)
			require.NoError(t, err)
			require.Equal(t, "old", before.GetTableName())
			_, err = p.getTableInfo(20, moved)
			require.ErrorAs(t, err, new(*TableDeletedError))
			after, err := p.getTableInfo(20, markers[4].ts)
			require.NoError(t, err)
			require.Equal(t, "new", after.GetTableName())
		})
	}
}

// A retry after the first unlock can overwrite the earlier raw metadata
// while a lagging reader is still processing the first attempt. The unlock
// job contains the published schema even if the old refresh missed the table.
// The first writable version must have the same admission whether TiCDC
// observed CREATE, replayed a refresh of an old span, or bootstrapped at GC.
func TestPitrFirstWriteAfterPartialUnlock(t *testing.T) {
	ctx := t.Context()
	db := &model.DBInfo{ID: 10, Name: ast.NewCIStr("shop")}
	locked := newEligibleTableInfoForTest(20, "orders")
	locked.Mode = model.TableModeRestore
	for _, start := range []string{"gc", "create", "batch", "batch retry", "batch sequence", "existing", "absent", "intermediate", "import"} {
		t.Run(start, func(t *testing.T) {
			path := t.TempDir()
			initial := mockDBInfo{dbInfo: db}
			switch start {
			case "gc":
				initial.tables = []*model.TableInfo{locked}
			case "batch retry":
				other := newEligibleTableInfoForTest(21, "other")
				other.Mode = model.TableModeRestore
				initial.tables = []*model.TableInfo{other}
			case "existing":
				initial.tables = []*model.TableInfo{newEligibleTableInfoForTest(20, "old")}
			}
			p := newPersistentStorageForTest(path, []mockDBInfo{initial})
			defer func() { require.NoError(t, p.close()) }()
			switch start {
			case "create":
				// Schema mode alone keeps an unmarked snapshot CREATE out of scheduling.
				job := buildCreateTableJobForTest(10, 20, "orders", 90)
				job.BinlogInfo.TableInfo = locked
				require.NoError(t, p.handleDDLJob(job))
			case "batch", "batch retry", "batch sequence":
				job := buildCreateTablesJobForTest(10, []int64{20, 21}, []string{"orders", "other"}, 90)
				job.BinlogInfo.MultipleTableInfos[0] = locked
				job.BinlogInfo.MultipleTableInfos[1].Mode = model.TableModeRestore
				job.SchemaName = db.Name.O
				job.Query = "/*from(br)*/CREATE TABLE orders(a int primary key);/*from(br)*/CREATE TABLE other(a int primary key)"
				if start == "batch sequence" {
					// BR leaves sequences writable while the other tables are locked.
					job.BinlogInfo.MultipleTableInfos[1] = &model.TableInfo{
						ID: 21, Name: ast.NewCIStr("other"), Sequence: &model.SequenceInfo{},
					}
					job.Query = "/*from(br)*/CREATE TABLE orders(a int primary key);/*from(br)*/CREATE SEQUENCE other"
				}
				if start == "batch retry" {
					// BR keeps the full SQL. TiDB omits the existing table from the job.
					job.BinlogInfo.MultipleTableInfos = job.BinlogInfo.MultipleTableInfos[:1]
				}
				require.NoError(t, p.handleDDLJob(job))
				require.True(t, p.tableMap[20].Restoring)
				if start == "batch sequence" {
					require.NotContains(t, p.tableMap, int64(21))
				} else {
					require.True(t, p.tableMap[21].Restoring)
				}
			case "existing", "intermediate", "import":
				info := locked.Clone()
				if start == "import" {
					info.Mode = model.TableModeImport
				}
				if start == "existing" {
					require.NoError(t, p.registerTable(20, 0))
				}
				for _, ts := range []uint64{100, 101} {
					raw := &PersistedDDLEvent{
						Type: byte(model.ActionRefreshMeta), FinishedTs: ts, StartTs: ts,
						Catalog: []SchemaCatalog{{SchemaID: 10, SchemaName: "shop", Tables: []*model.TableInfo{info}}},
					}
					require.NoError(t, p.captureCatalogBefore(raw, 10, 20))
					require.NoError(t, p.applyCatalog(raw))
				}
				if start != "existing" {
					break
				}
				before, err := p.getTableInfo(20, 99)
				require.NoError(t, err)
				require.Equal(t, "old", before.GetTableName())
				trigger, err := p.fetchTableTriggerDDLEvents(nil, nil, 0, 101, 10)
				require.NoError(t, err)
				require.Len(t, trigger, 1)
				require.Equal(t, []int64{20}, trigger[0].NeedDroppedTables.TableIDs)
				events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), 20, nil, nil, 99, 100)
				require.NoError(t, err)
				require.Len(t, events, 1)
				require.Equal(t, trigger[0].BlockedTables, events[0].BlockedTables)
			}
			require.NoError(t, p.close())
			p = loadPersistentStorageFromPathForTest(path, 101)
			if start != "import" {
				tables, err := p.getAllPhysicalTables(101, nil, nil)
				require.NoError(t, err)
				require.Empty(t, tables)
				events, err := p.fetchTableTriggerDDLEvents(nil, nil, 0, 101, 10)
				require.NoError(t, err)
				for _, e := range events {
					require.Empty(t, e.NeedAddedTables)
				}
			}
			local := &keyspaceSchemaStore{ctx: ctx, pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
			unlock := &model.Job{
				Type: model.ActionAlterTableMode, SchemaID: 10, SchemaName: "shop", TableID: 20,
				BinlogInfo: &model.HistoryInfo{FinishedTS: 110, SchemaVersion: 3, TableInfo: newEligibleTableInfoForTest(20, "final")},
			}
			local.unsortedCache.addDDLEvent(DDLJobWithCommitTs{Job: unlock, CommitTs: 110})
			local.pendingResolvedTs.Store(111)
			local.tryUpdateResolvedTs()
			require.Equal(t, uint64(111), local.resolvedTs.Load())
			if start == "import" {
				require.Equal(t, []uint64{100, 101}, p.tableTriggerDDLHistory)
				return
			}
			events, err := p.fetchTableTriggerDDLEvents(nil, nil, 101, 111, 10)
			require.NoError(t, err)
			require.Len(t, events, 1)
			require.Equal(t, uint64(110), events[0].FinishedTs)
			require.Len(t, events[0].NeedAddedTables, 1)
			require.True(t, events[0].NeedAddedTables[0].Restored)
			// The first write at 111 must use the final schema even if the
			// next restore attempt has not emitted a single marker yet.
			for attempt := range 2 {
				if attempt == 1 {
					require.NoError(t, p.close())
					p = loadPersistentStorageFromPathForTest(path, 111)
				}
				info, err := p.getTableInfoAtTs(20, 110)
				require.NoError(t, err)
				require.Equal(t, "final", info.GetTableName())
				tables, err := p.getAllPhysicalTables(111, nil, nil)
				require.NoError(t, err)
				require.Len(t, tables, 1)
				require.Equal(t, uint64(110), tables[0].RestoreTs)
			}
		})
	}
}

func TestPitrPersistedRefreshAheadOfUpperBound(t *testing.T) {
	path := t.TempDir()
	p := newPersistentStorageForTest(path, nil)
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), StartTs: 100, FinishedTs: 100, SchemaVersion: 1,
		Catalog: []SchemaCatalog{{SchemaID: 10, SchemaName: "a", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}}},
	}
	require.NoError(t, writePersistedDDLEvent(p.db, raw))
	require.NoError(t, p.close())
	p = loadPersistentStorageFromPathForTest(path, 99)
	defer p.close()
	for range 2 {
		_, err := p.reloadCatalog(t.Context(), 100, 1, 10, 20)
		require.NoError(t, err)
		require.Equal(t, []uint64{100}, p.tableTriggerDDLHistory)
		require.Equal(t, []uint64{100}, p.tablesDDLHistory[20])
		require.Equal(t, "t", p.tableMap[20].Name)
	}
}

// An inconsistent snapshot must not publish a guessed owner. Replay the same
// marker against a complete snapshot and check that it can still move the ID.
func TestPitrAmbiguousOwnerRetry(t *testing.T) {
	ctx := t.Context()
	source, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer source.Close()
	a := &model.DBInfo{ID: 10, Name: ast.NewCIStr("a")}
	b := &model.DBInfo{ID: 11, Name: ast.NewCIStr("b")}
	c := &model.DBInfo{ID: 12, Name: ast.NewCIStr("c")}
	txn, err := source.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	for _, db := range []*model.DBInfo{a, b, c} {
		require.NoError(t, m.CreateDatabase(db))
	}
	for _, db := range []*model.DBInfo{b, c} {
		require.NoError(t, m.CreateTableOrView(db.ID, newEligibleTableInfoForTest(20, "t")))
	}
	require.NoError(t, txn.Commit(ctx))
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{dbInfo: a, tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}}})
	defer p.close()
	p.kvStorage = source
	// Use a current read here to model a replay rewriting an older MVCC key.
	const ts = uint64(1 << 62)
	_, err = p.reloadCatalog(ctx, ts, 1, 0, 0)
	require.ErrorContains(t, err, "ambiguous catalog owner")
	require.False(t, isPermanentSchemaError(err))
	require.Empty(t, p.tableTriggerDDLHistory)
	require.Equal(t, a.ID, p.tableMap[20].SchemaID)
	txn, err = source.Begin()
	require.NoError(t, err)
	require.NoError(t, meta.NewMutator(txn).DropTableOrView(c.ID, 20))
	require.NoError(t, txn.Commit(ctx))
	raw, err := p.reloadCatalog(ctx, ts, 1, 0, 0)
	require.NoError(t, err)
	ddl, ok, err := buildDDLEventForCatalog(raw, nil, common.DDLSpanTableID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Nil(t, ddl.NeedDroppedTables)
	require.Empty(t, ddl.NeedAddedTables)
	require.Equal(t, b.ID, p.tableMap[20].SchemaID)
}

// The dispatcher set just before a refresh must match a bootstrap at the
// same timestamp, including after index DDLs and with force-replicate.
func TestPitrMembershipAfterIndexDDL(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	t.Cleanup(helper.Close)
	helper.Tk().MustExec("use test")
	create := helper.DDL2Job("create table t (id int not null, unique key uk(id))")
	drop := helper.DDL2Job("alter table t drop index uk")
	clustered := helper.DDL2Job("create table s (id int primary key clustered, v int)")
	add := helper.DDL2Job("alter table s add unique key uk(v)")
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: create.SchemaID, Name: ast.NewCIStr("test")},
	}})
	defer p.close()
	counter := &countingEncryptionManagerForTest{}
	p.encryptionManager = counter
	jobs := []*model.Job{create, drop, clustered, add}
	for _, job := range jobs {
		require.NoError(t, p.handleDDLJob(job))
	}
	ts := add.BinlogInfo.FinishedTS + 1
	normal := buildTableFilterByNameForTest("test", "*")
	forced, err := filter.NewFilter(config.NewDefaultFilterConfig(), "", false, true)
	require.NoError(t, err)
	counter.decryptCalls = 0
	tables, err := p.getAllPhysicalTables(ts-1, normal, nil)
	require.NoError(t, err)
	require.Equal(t, len(jobs), counter.decryptCalls, "bootstrap reads each DDL once")
	require.Len(t, tables, 1)
	require.Equal(t, clustered.TableID, tables[0].TableID)
	require.False(t, tables[0].Splitable)

	// Refresh t back to its original definition, then repeat after replay.
	for _, at := range []uint64{ts, ts + 1} {
		raw := &PersistedDDLEvent{
			Type: byte(model.ActionRefreshMeta), StartTs: at, FinishedTs: at,
			Catalog: []SchemaCatalog{{SchemaID: create.SchemaID, SchemaName: "test", Tables: []*model.TableInfo{create.BinlogInfo.TableInfo}}},
		}
		counter.decryptCalls = 0
		require.NoError(t, p.captureCatalogBefore(raw, create.SchemaID, create.TableID))
		require.Zero(t, counter.decryptCalls, "membership must not load the old schema")
		require.NoError(t, p.applyCatalog(raw))
		p.upperBound.FinishedDDLTs = at
		p.initializeFromDisk()
		for _, f := range []filter.Filter{normal, forced} {
			events, err := p.fetchTableTriggerDDLEvents(f, nil, ts-1, at, 10)
			require.NoError(t, err)
			var start uint64
			if f == normal {
				require.Len(t, events, 1)
				require.Len(t, events[0].NeedAddedTables, 1)
				require.Equal(t, create.TableID, events[0].NeedAddedTables[0].TableID)
				start = ts
			} else {
				require.Empty(t, events)
			}
			tables, err := p.getAllPhysicalTables(at, f, nil)
			require.NoError(t, err)
			require.Len(t, tables, 2)
			for _, table := range tables {
				if table.TableID == create.TableID {
					require.Equal(t, start, table.RestoreTs)
				}
			}
		}
	}
}

func TestPitrDispatcherBarrierIsolation(t *testing.T) {
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), FinishedTs: 100,
		CatalogBefore: previousTablesForTest(SchemaCatalog{SchemaID: 1, SchemaName: "a", Tables: []*model.TableInfo{
			newEligibleTableInfoForTest(21, "moved"), newEligibleTableInfoForTest(22, "gone"),
		}}),
		Catalog: []SchemaCatalog{{SchemaID: 2, SchemaName: "b", Tables: []*model.TableInfo{
			newEligibleTableInfoForTest(21, "renamed"), newEligibleTableInfoForTest(23, "added"),
		}}},
	}
	idx := newCatalogIndex(raw)
	f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"a.*"}}, "", false, false)
	require.NoError(t, err)
	read := func(f filter.Filter) commonEvent.DDLEvent {
		r := idx.indexedEvent()
		ddl, ok, err := buildTableDDLEvent(&r, f, nil, 21)
		require.NoError(t, err)
		require.True(t, ok)
		return ddl
	}
	first := read(nil)
	first.BlockedTables.TableIDs[0] = 99
	first.UpdatedSchemas[0].TableID = 99
	for _, rules := range []filter.Filter{nil, f, nil} {
		got := read(rules)
		trigger, _, err := buildDDLEventForCatalog(raw, rules, common.DDLSpanTableID)
		require.NoError(t, err)
		require.Equal(t, []int64{common.DDLSpanTableID, 21, 22}, trigger.BlockedTables.TableIDs)
		require.Equal(t, []int64{common.DDLSpanTableID, 21}, got.BlockedTables.TableIDs)
		require.Empty(t, got.NeedAddedTables)
		require.Nil(t, got.TableNameChange)
		if rules == nil {
			require.Len(t, trigger.NeedAddedTables, 1)
			require.Nil(t, got.NeedDroppedTables)
			require.Equal(t, trigger.UpdatedSchemas, got.UpdatedSchemas)
		} else {
			require.Equal(t, []int64{21}, got.NeedDroppedTables.TableIDs)
			require.Empty(t, got.UpdatedSchemas)
		}
	}
}

func BenchmarkPitrCatalogBarriers(b *testing.B) {
	for _, action := range []string{"drop", "rename"} {
		b.Run(action, func(b *testing.B) {
			const size = 1000
			before := SchemaCatalog{SchemaID: 1, SchemaName: "shop"}
			after := SchemaCatalog{SchemaID: 1, SchemaName: "shop"}
			for id := int64(1); id <= size; id++ {
				before.Tables = append(before.Tables, newEligibleTableInfoForTest(id, fmt.Sprintf("t%d", id)))
				if action == "rename" {
					after.Tables = append(after.Tables, newEligibleTableInfoForTest(id, fmt.Sprintf("new%d", id)))
				}
			}
			raw := &PersistedDDLEvent{
				Type: byte(model.ActionRefreshMeta), FinishedTs: 100,
				CatalogBefore: previousTablesForTest(before), Catalog: []SchemaCatalog{after},
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				idx := newCatalogIndex(raw)
				for id := int64(1); id <= size; id++ {
					entry := idx.indexedEvent()
					event, ok, err := buildTableDDLEvent(&entry, nil, nil, id)
					if err != nil || !ok || event.BlockedTables == nil || len(event.BlockedTables.TableIDs) != 2 || event.TableNameChange != nil {
						b.Fatalf("incomplete barrier for %d, err=%v", id, err)
					}
				}
			}
		})
	}
}
