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
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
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

func TestPitrCatalogReconcileScopeAndReplay(t *testing.T) {
	ctx := context.Background()
	source, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer source.Close()
	parts := newEligibleTableInfoForTest(104, "parts")
	parts.Partition = &model.PartitionInfo{Enable: true, Definitions: []model.PartitionDefinition{{ID: 1041}, {ID: 1042}}}
	initial := []mockDBInfo{
		{dbInfo: &model.DBInfo{ID: 100, Name: ast.NewCIStr("a")}, tables: []*model.TableInfo{
			newEligibleTableInfoForTest(101, "same_name"), newEligibleTableInfoForTest(102, "gone"), newEligibleTableInfoForTest(103, "stable"), parts,
		}},
		{dbInfo: &model.DBInfo{ID: 200, Name: ast.NewCIStr("b")}, tables: []*model.TableInfo{newEligibleTableInfoForTest(201, "moved"), newEligibleTableInfoForTest(202, "old")}},
		{dbInfo: &model.DBInfo{ID: 300, Name: ast.NewCIStr("outside")}, tables: []*model.TableInfo{newEligibleTableInfoForTest(301, "keep")}},
	}
	txn, err := source.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	for _, db := range initial {
		require.NoError(t, m.CreateDatabase(db.dbInfo))
		for _, info := range db.tables {
			require.NoError(t, m.CreateTableOrView(db.dbInfo.ID, info))
		}
	}
	require.NoError(t, txn.Commit(ctx))
	txn, err = source.Begin()
	require.NoError(t, err)
	m = meta.NewMutator(txn)
	require.NoError(t, m.DropTableOrView(100, 101))
	require.NoError(t, m.DropTableOrView(100, 102))
	require.NoError(t, m.CreateTableOrView(100, newEligibleTableInfoForTest(111, "same_name")))
	replacement := parts.Clone()
	replacement.Partition = &model.PartitionInfo{Enable: true, Definitions: []model.PartitionDefinition{{ID: 1042}, {ID: 1043}}}
	require.NoError(t, m.UpdateTable(100, replacement))
	require.NoError(t, m.DropDatabase(200))
	require.NoError(t, m.CreateTableOrView(100, newEligibleTableInfoForTest(201, "renamed")))
	require.NoError(t, txn.Commit(ctx))
	version, err := source.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	cases := []struct {
		name          string
		schema, table int64
		dropped       []int64
	}{
		{"deleted_id", 100, 101, []int64{101}},
		{"one_table", 100, 111, []int64{101}},
		{"one_database", 100, 0, []int64{101, 102, 1041}},
		{"global", 0, 0, []int64{101, 102, 1041, 202}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			p := newPersistentStorageForTest(path, initial)
			p.kvStorage = source
			// Exercise both a live registered version store and disk reconstruction.
			require.NoError(t, p.registerTable(101, 0))
			raw, err := p.reloadCatalog(ctx, version.Ver, 10, tc.schema, tc.table)
			require.NoError(t, err)
			event, ok, err := buildDDLEventForCatalog(raw, nil, 0)
			require.NoError(t, err)
			require.True(t, ok)
			require.ElementsMatch(t, tc.dropped, event.NeedDroppedTables.TableIDs)
			require.Contains(t, event.BlockedTables.TableIDs, int64(0))
			retiring, ok, err := buildDDLEventForCatalog(raw, nil, 101)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, event.NeedDroppedTables, retiring.NeedDroppedTables)
			require.Equal(t, event.NeedAddedTables, retiring.NeedAddedTables)
			for _, added := range event.NeedAddedTables {
				require.NotContains(t, []int64{103, 1042, 201, 301}, added.TableID)
			}
			if tc.schema == 0 {
				cached, found := p.catalogIndexes.Load(version.Ver)
				require.True(t, found)
				indexed := cached.(*catalogIndex).forTable(103, nil)
				require.Len(t, indexed.Catalog, 1)
				require.Len(t, indexed.Catalog[0].Tables, 1)
				require.Empty(t, indexed.CatalogBefore)
				events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), 103, nil, nil, 0, version.Ver)
				require.NoError(t, err)
				require.Len(t, events, 1)
				require.Empty(t, events[0].NeedAddedTables)
				require.Equal(t, "stable", events[0].TableInfo.GetTableName())
			}
			if tc.table == 0 {
				require.Equal(t, int64(100), p.tableMap[201].SchemaID)
				if p.databaseMap[200] != nil {
					require.NotContains(t, p.databaseMap[200].Tables, int64(201))
				}
				require.Contains(t, p.partitionMap[104], int64(1043))
				require.NotContains(t, p.partitionMap[104], int64(1041))
				require.Contains(t, event.UpdatedSchemas, commonEvent.SchemaIDChange{TableID: 201, OldSchemaID: 200, NewSchemaID: 100})
			} else {
				require.Contains(t, p.tableMap, int64(102))
				require.Contains(t, p.partitionMap[104], int64(1041))
			}
			if tc.schema == 0 {
				require.NotContains(t, p.databaseMap, int64(200))
			} else {
				require.Contains(t, p.databaseMap, int64(200))
			}
			require.Contains(t, p.tableMap, int64(301))
			for _, id := range tc.dropped {
				_, err = p.getTableInfoAtTs(id, version.Ver-1)
				require.NoError(t, err)
				_, err = p.getTableInfoAtTs(id, version.Ver)
				require.IsType(t, &TableDeletedError{}, err)
			}
			// A CF excluding old names must not wait for nonexistent dispatchers.
			fc := config.NewDefaultFilterConfig()
			fc.Rules = []string{"absent.*"}
			f, err := filter.NewFilter(fc, "", false, false)
			require.NoError(t, err)
			ignored, _, err := buildDDLEventForCatalog(raw, f, 0)
			require.NoError(t, err)
			require.Nil(t, ignored.BlockedTables)
			require.Empty(t, ignored.NeedAddedTables)
			require.NoError(t, p.unregisterTable(101))
			require.NoError(t, p.close())
			p = loadPersistentStorageFromPathForTest(path, version.Ver+1)
			defer p.close()
			require.NotContains(t, p.tableMap, int64(101))
			if tc.table == 101 {
				// A new ID under the same name has its own admission marker.
				require.Empty(t, event.NeedAddedTables)
				require.NotContains(t, p.tableMap, int64(111))
			} else {
				require.Contains(t, p.tableMap, int64(111))
			}
			require.Contains(t, p.tableMap, int64(301))
			for _, id := range tc.dropped {
				_, err = p.getTableInfoAtTs(id, version.Ver-1)
				require.NoError(t, err)
				_, err = p.getTableInfoAtTs(id, version.Ver)
				require.IsType(t, &TableDeletedError{}, err)
			}
		})
	}
}

func TestPitrCatalogExchangePartition(t *testing.T) {
	ctx := t.Context()
	source, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer source.Close()
	db := &model.DBInfo{ID: 10, Name: ast.NewCIStr("db")}
	partitioned := func(id int64) *model.TableInfo {
		info := newEligibleTableInfoForTest(20, "p")
		info.Partition = &model.PartitionInfo{Enable: true, Definitions: []model.PartitionDefinition{{ID: id}, {ID: 22}}}
		return info
	}
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
		dbInfo: db, tables: []*model.TableInfo{partitioned(21), newEligibleTableInfoForTest(30, "t")},
	}})
	defer p.close()
	p.kvStorage = source

	// BR writes the final state directly. The same physical IDs now have
	// different owners, with no EXCHANGE PARTITION job in the DDL stream.
	txn, err := source.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(db))
	require.NoError(t, m.CreateTableOrView(db.ID, partitioned(30)))
	require.NoError(t, m.CreateTableOrView(db.ID, newEligibleTableInfoForTest(21, "t")))
	require.NoError(t, txn.Commit(ctx))
	v, err := source.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	raw, err := p.reloadCatalog(ctx, v.Ver, 1, 0, 0)
	require.NoError(t, err)
	trigger, ok, err := buildDDLEventForCatalog(raw, nil, common.DDLSpanTableID)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, trigger.NeedAddedTables)
	require.Nil(t, trigger.NeedDroppedTables)
	for id, name := range map[int64]string{21: "t", 22: "p", 30: "p"} {
		events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), id, nil, nil, 0, v.Ver)
		require.NoError(t, err)
		require.Len(t, events, 1, "physical ID %d", id)
		require.True(t, events[0].NotSync)
		require.Empty(t, events[0].NeedAddedTables)
		require.Equal(t, commonEvent.TableStateUpdated, events[0].TableStateChange.Kind)
		require.Equal(t, id, events[0].TableStateChange.PhysicalTableID)
		require.Equal(t, name, events[0].TableInfo.GetTableName())
	}
}

func TestPitrCatalogRemovalRespectsEligibilityAndFilter(t *testing.T) {
	prior := newEligibleTableInfoForTest(21, "key_lost")
	withoutKey := prior.Clone()
	withoutKey.PKIsHandle = false
	withoutKey.Indices = nil
	moved := newEligibleTableInfoForTest(20, "moved")
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), StartTs: 100, FinishedTs: 100,
		CatalogBefore: []SchemaCatalog{{SchemaID: 1, SchemaName: "a", Tables: []*model.TableInfo{moved, prior}}},
		Catalog: []SchemaCatalog{
			{SchemaID: 1, SchemaName: "a", Tables: []*model.TableInfo{withoutKey}},
			{SchemaID: 2, SchemaName: "b", Tables: []*model.TableInfo{moved}},
		},
	}
	for _, tc := range []struct {
		name  string
		rules []string
		force bool
		drop  []int64
		move  bool
	}{
		{"all", []string{"*.*"}, false, []int64{21}, true},
		{"source_schema_only", []string{"a.*"}, false, []int64{20, 21}, false},
		{"destination_only", []string{"b.*"}, false, nil, false},
		{"forced", []string{"*.*"}, true, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.NewDefaultFilterConfig()
			cfg.Rules = tc.rules
			f, err := filter.NewFilter(cfg, "", false, tc.force)
			require.NoError(t, err)
			event, ok, err := buildDDLEventForCatalog(raw, f, 0)
			require.NoError(t, err)
			require.True(t, ok)
			if len(tc.drop) == 0 {
				require.Nil(t, event.NeedDroppedTables)
				if tc.move {
					require.ElementsMatch(t, []int64{0, 20}, event.BlockedTables.TableIDs)
				} else {
					require.Nil(t, event.BlockedTables)
				}
			} else {
				require.ElementsMatch(t, tc.drop, event.NeedDroppedTables.TableIDs)
			}
			// Schema updates only concern IDs already included before the refresh.
			require.Equal(t, tc.move, len(event.UpdatedSchemas) > 0)
		})
	}
}

func TestPitrCatalogSchemaMoveWithoutDrops(t *testing.T) {
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), FinishedTs: 100,
		CatalogBefore: []SchemaCatalog{{SchemaID: 1, SchemaName: "a", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}}},
		Catalog:       []SchemaCatalog{{SchemaID: 2, SchemaName: "b", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}}},
	}
	trigger, ok, err := buildDDLEventForCatalog(raw, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Nil(t, trigger.NeedDroppedTables)
	require.ElementsMatch(t, []int64{0, 20}, trigger.BlockedTables.TableIDs)
	require.Equal(t, []commonEvent.SchemaIDChange{{TableID: 20, OldSchemaID: 1, NewSchemaID: 2}}, trigger.UpdatedSchemas)
	physical, ok, err := buildDDLEventForCatalog(raw, nil, 20)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, trigger.UpdatedSchemas, physical.UpdatedSchemas)
	require.Empty(t, trigger.NeedAddedTables)
	raw.CatalogBefore = raw.Catalog
	stable, _, err := buildDDLEventForCatalog(raw, nil, 0)
	require.NoError(t, err)
	require.Empty(t, stable.NeedAddedTables)
	require.Nil(t, stable.TableNameChange)
	// An ordinary addition still needs no barrier.
	raw.CatalogBefore = nil
	trigger, _, err = buildDDLEventForCatalog(raw, nil, 0)
	require.NoError(t, err)
	require.Nil(t, trigger.BlockedTables)
}

func TestPitrCatalogTableEventsAfterWins(t *testing.T) {
	raw := &PersistedDDLEvent{
		FinishedTs: 100,
		CatalogBefore: []SchemaCatalog{{SchemaID: 1, SchemaName: "a", Tables: []*model.TableInfo{
			newEligibleTableInfoForTest(20, "old"), newEligibleTableInfoForTest(21, "gone"),
		}}},
		Catalog: []SchemaCatalog{{SchemaID: 2, SchemaName: "b", Tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "new")}}},
	}
	index := newCatalogIndex(raw)
	live := index.single(index.after[20], false)
	gone := index.single(index.before[21], true)
	info, deleted := extractTableInfoForCatalog(&live, 20)
	require.False(t, deleted)
	require.Equal(t, "new", info.GetTableName())
	_, deleted = extractTableInfoForCatalog(&gone, 21)
	require.True(t, deleted)
}

func TestPitrScopedExchangePartition(t *testing.T) {
	ctx := t.Context()
	source, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer source.Close()
	a := &model.DBInfo{ID: 10, Name: ast.NewCIStr("a")}
	b := &model.DBInfo{ID: 11, Name: ast.NewCIStr("b")}
	parts := func(id int64) *model.TableInfo {
		info := newEligibleTableInfoForTest(20, "p")
		info.Partition = &model.PartitionInfo{Enable: true, Definitions: []model.PartitionDefinition{{ID: 21}, {ID: id}}}
		return info
	}
	txn, err := source.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(a))
	require.NoError(t, m.CreateDatabase(b))
	require.NoError(t, m.CreateTableOrView(a.ID, parts(30)))
	require.NoError(t, m.CreateTableOrView(b.ID, newEligibleTableInfoForTest(22, "t")))
	require.NoError(t, m.CreateTableOrView(b.ID, newEligibleTableInfoForTest(31, "unrelated")))
	require.NoError(t, txn.Commit(ctx))
	v, err := source.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)

	initial := []mockDBInfo{
		{dbInfo: a, tables: []*model.TableInfo{parts(22)}},
		{dbInfo: b, tables: []*model.TableInfo{newEligibleTableInfoForTest(30, "t"), newEligibleTableInfoForTest(31, "unrelated")}},
	}
	type marker struct{ db, table int64 }
	for name, markers := range map[string][]marker{
		"a":              {{a.ID, 0}, {b.ID, 0}},
		"b":              {{b.ID, 0}, {a.ID, 0}},
		"deletion first": {{b.ID, 30}, {b.ID, 0}, {a.ID, 0}},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), initial)
			defer p.close()
			p.kvStorage = source
			for i, marker := range markers {
				raw, err := p.reloadCatalog(ctx, v.Ver+uint64(i), int64(i+1), marker.db, marker.table)
				require.NoError(t, err)
				trigger, ok, err := buildDDLEventForCatalog(raw, nil, common.DDLSpanTableID)
				require.NoError(t, err)
				require.True(t, ok)
				require.Empty(t, trigger.NeedAddedTables)
				require.Nil(t, trigger.NeedDroppedTables)
				if i == 0 {
					if marker.db != b.ID || marker.table != 0 {
						require.Empty(t, p.tablesDDLHistory[31], "unrelated tables must wait for their own database refresh")
					}
					require.ElementsMatch(t, []commonEvent.SchemaIDChange{
						{TableID: 22, OldSchemaID: a.ID, NewSchemaID: b.ID},
						{TableID: 30, OldSchemaID: b.ID, NewSchemaID: a.ID},
					}, trigger.UpdatedSchemas)
					require.NotNil(t, trigger.BlockedTables)
					require.ElementsMatch(t, []int64{common.DDLSpanTableID, 22, 30}, trigger.BlockedTables.TableIDs)
				} else {
					require.Nil(t, trigger.BlockedTables)
				}
			}
			end := v.Ver + uint64(len(markers))
			duplicate, err := p.reloadCatalog(ctx, end, int64(len(markers)+1), b.ID, 22)
			require.NoError(t, err)
			require.Nil(t, duplicate)
			require.Contains(t, p.partitionMap[20], int64(21))
			require.Contains(t, p.partitionMap[20], int64(30))
			require.NotContains(t, p.partitionMap[20], int64(22))
			require.Equal(t, b.ID, p.tableMap[22].SchemaID)
			tables, err := p.getAllPhysicalTables(end, nil, nil)
			require.NoError(t, err)
			owners := map[int64]string{}
			for _, table := range tables {
				require.Zero(t, table.RestoreTs)
				owners[table.TableID] = table.TableName
			}
			require.Equal(t, map[int64]string{21: "p", 22: "t", 30: "p", 31: "unrelated"}, owners)
		})
	}

	t.Run("failed exchange peer", func(t *testing.T) {
		p := newPersistentStorageForTest(t.TempDir(), initial)
		defer p.close()
		p.kvStorage = source
		s := &keyspaceSchemaStore{ctx: ctx, pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
		s.recordSchemaError(95, a.ID, 0, errors.ErrSnapshotLostByGC.GenWithStackByArgs(95, 96))
		s.resolvedTs.Store(96)
		s.pendingResolvedTs.Store(v.Ver)
		s.unsortedCache.addDDLEvent(DDLJobWithCommitTs{CommitTs: v.Ver, Job: &model.Job{
			Type: model.ActionRefreshMeta, SchemaID: b.ID, BinlogInfo: &model.HistoryInfo{FinishedTS: v.Ver, SchemaVersion: 2},
		}})
		s.tryUpdateResolvedTs()
		require.True(t, s.ingestionStopped.Load())
		require.Equal(t, v.Ver-1, s.resolvedTs.Load())
		require.NotNil(t, s.schemaErrorForTable(22, 96))
		require.Nil(t, s.schemaErrorForTable(30, 96))
		require.NotNil(t, s.schemaErrorForTable(30, v.Ver))
		require.Contains(t, p.partitionMap[20], int64(22))
		snap := p.db.NewSnapshot()
		defer snap.Close()
		raw, err := lookupPersistedDDLEvent(snap, v.Ver, nil, 0)
		require.NoError(t, err)
		require.Nil(t, raw)
	})

	// Exchange the same partition first with C.u, then B.t. All three
	// owners must change at the first marker, regardless of its scope.
	c := &model.DBInfo{ID: 12, Name: ast.NewCIStr("c")}
	initial = append(initial, mockDBInfo{dbInfo: c, tables: []*model.TableInfo{newEligibleTableInfoForTest(32, "u")}})
	txn, err = source.Begin()
	require.NoError(t, err)
	m = meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(c))
	require.NoError(t, m.DropTableOrView(b.ID, 22))
	require.NoError(t, m.CreateTableOrView(b.ID, newEligibleTableInfoForTest(32, "t")))
	require.NoError(t, m.CreateTableOrView(c.ID, newEligibleTableInfoForTest(22, "u")))
	require.NoError(t, txn.Commit(ctx))
	v, err = source.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	for name, markers := range map[string][]marker{
		"abc":             {{a.ID, 0}, {b.ID, 0}, {c.ID, 0}},
		"acb":             {{a.ID, 0}, {c.ID, 0}, {b.ID, 0}},
		"bac":             {{b.ID, 0}, {a.ID, 0}, {c.ID, 0}},
		"bca":             {{b.ID, 0}, {c.ID, 0}, {a.ID, 0}},
		"cab":             {{c.ID, 0}, {a.ID, 0}, {b.ID, 0}},
		"cba":             {{c.ID, 0}, {b.ID, 0}, {a.ID, 0}},
		"delete b then c": {{b.ID, 30}, {c.ID, 32}, {b.ID, 0}, {c.ID, 0}, {a.ID, 0}},
		"delete c then b": {{c.ID, 32}, {b.ID, 30}, {c.ID, 0}, {b.ID, 0}, {a.ID, 0}},
	} {
		t.Run(name, func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), initial)
			defer p.close()
			p.kvStorage = source
			for i, marker := range markers {
				raw, err := p.reloadCatalog(ctx, v.Ver+uint64(i), int64(i+1), marker.db, marker.table)
				require.NoError(t, err)
				ddl, _, err := buildDDLEventForCatalog(raw, nil, common.DDLSpanTableID)
				require.NoError(t, err)
				require.Empty(t, ddl.NeedAddedTables)
				require.Nil(t, ddl.NeedDroppedTables)
				if i == 0 {
					require.ElementsMatch(t, []commonEvent.SchemaIDChange{
						{TableID: 22, OldSchemaID: a.ID, NewSchemaID: c.ID},
						{TableID: 30, OldSchemaID: b.ID, NewSchemaID: a.ID},
						{TableID: 32, OldSchemaID: c.ID, NewSchemaID: b.ID},
					}, ddl.UpdatedSchemas)
				} else {
					require.Nil(t, ddl.BlockedTables)
				}
			}
		})
	}
}
