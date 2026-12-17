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
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/failpoint"
	bf "github.com/pingcap/ticdc/pkg/binlog-filter"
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
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

func TestKeylessRepairDDLDeliveryAndReplay(t *testing.T) {
	h := commonEvent.NewEventTestHelper(t)
	defer h.Close()
	h.Tk().MustExec("use test")
	parent := h.DDL2Job("create table p (id int primary key)")
	create := h.DDL2Job("create table a (id int primary key nonclustered, parent_id int, v int)")
	jobs := []*model.Job{
		h.DDL2Job("alter table a drop primary key"),
		h.DDL2Job("alter table a add index idx_v(v)"),
		h.DDL2Job("alter table a drop index idx_v"),
		h.DDL2Job("alter table a add index idx_v(v)"),
		h.DDL2Job("alter table a add constraint fk foreign key(parent_id) references p(id)"),
		h.DDL2Job("alter table a drop foreign key fk"),
		h.DDL2Job("alter table a add primary key(id) nonclustered"),
	}
	path := t.TempDir()
	p := newPersistentStorageForTest(path, []mockDBInfo{{dbInfo: &model.DBInfo{ID: create.SchemaID, Name: ast.NewCIStr("test")}}})
	require.NoError(t, p.handleDDLJob(parent))
	require.NoError(t, p.handleDDLJob(create))
	for _, job := range jobs {
		require.NoError(t, p.handleDDLJob(job))
	}
	for _, replay := range []bool{false, true} {
		if replay {
			require.NoError(t, p.close())
			p = loadPersistentStorageFromPathForTest(path, jobs[len(jobs)-1].BinlogInfo.FinishedTS+1)
		}
		for _, tc := range []struct {
			name                   string
			force, ignore, exclude bool
		}{
			{name: "default"}, {name: "force", force: true}, {name: "ignored SQL", ignore: true}, {name: "excluded", exclude: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cfg := &config.FilterConfig{Rules: []string{"test.*"}}
				if tc.exclude {
					cfg.Rules = append(cfg.Rules, "!test.a")
				}
				if tc.ignore {
					cfg.EventFilters = []*config.EventFilterRule{{Matcher: []string{"test.a"}, IgnoreEvent: []bf.EventType{bf.CreateIndex}}}
				}
				f, err := filter.NewFilter(cfg, "", false, tc.force)
				require.NoError(t, err)
				events, err := p.fetchTableTriggerDDLEvents(f, nil, create.BinlogInfo.FinishedTS, 0, 20)
				require.NoError(t, err)
				if tc.force || tc.exclude {
					require.Empty(t, events)
				} else {
					require.Len(t, events, len(jobs))
					for i, e := range events[1 : len(events)-1] {
						require.Equal(t, jobs[i+1].BinlogInfo.FinishedTS, e.FinishedTs)
						require.Equal(t, []int64{common.DDLSpanTableID}, e.BlockedTables.TableIDs)
						require.Equal(t, []commonEvent.SchemaTableName{{SchemaName: "test", TableName: "a"}}, e.BlockedTableNames)
						require.Empty(t, e.NeedAddedTables)
						require.Nil(t, e.NeedDroppedTables)
						require.False(t, e.TableInfo.HasPKOrNotNullUK)
						require.Equal(t, tc.ignore && model.ActionType(e.Type) == model.ActionAddIndex, e.NotSync)
					}
				}
				tableEvents, err := p.fetchTableDDLEvents(common.NewDispatcherID(), create.TableID, f, nil,
					create.BinlogInfo.FinishedTS, jobs[len(jobs)-1].BinlogInfo.FinishedTS)
				require.NoError(t, err)
				if tc.exclude {
					require.Empty(t, tableEvents)
				} else if tc.force {
					require.Len(t, tableEvents, len(jobs))
				} else {
					require.Len(t, tableEvents, 1)
				}
			})
		}
	}
	require.NoError(t, p.close())
}

func TestKeylessRepairDoesNotAdmitNeverEligibleTable(t *testing.T) {
	h := commonEvent.NewEventTestHelper(t)
	defer h.Close()
	h.Tk().MustExec("use test")
	create := h.DDL2Job("create table a (id int, v int)")
	index := h.DDL2Job("alter table a add index idx_v(v)")
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{dbInfo: &model.DBInfo{ID: create.SchemaID, Name: ast.NewCIStr("test")}}})
	defer p.close()
	require.NoError(t, p.handleDDLJob(create))
	require.NoError(t, p.handleDDLJob(index))
	f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, false)
	require.NoError(t, err)
	events, err := p.fetchTableTriggerDDLEvents(f, nil, create.BinlogInfo.FinishedTS, 0, 10)
	require.NoError(t, err)
	require.Empty(t, events)
}

func TestKeylessRepairProvenanceSurvivesPartitionReplacementAndGC(t *testing.T) {
	for _, gc := range []bool{false, true} {
		t.Run(fmt.Sprint("gc=", gc), func(t *testing.T) {
			h := commonEvent.NewEventTestHelper(t)
			defer h.Close()
			h.Tk().MustExec("use test")
			create := h.DDL2Job("create table a (id int primary key nonclustered, v int) partition by range(id) (partition p0 values less than (10), partition p1 values less than maxvalue)")
			loss := h.DDL2Job("alter table a drop primary key")
			truncate := h.DDL2Job("alter table a truncate partition p0")
			index := h.DDL2Job("alter table a add index idx_v(v)")
			path := t.TempDir()
			db := &model.DBInfo{ID: create.SchemaID, Name: ast.NewCIStr("test")}
			p := newPersistentStorageForTest(path, []mockDBInfo{{dbInfo: db}})
			require.NoError(t, p.handleDDLJob(create))
			require.NoError(t, p.handleDDLJob(loss))
			require.NoError(t, p.handleDDLJob(truncate))
			if gc {
				ts := truncate.BinlogInfo.FinishedTS
				mockWriteKVSnapOnDisk(p.db, ts, []mockDBInfo{{dbInfo: db, tables: []*model.TableInfo{truncate.BinlogInfo.TableInfo}}})
				p.cleanObsoleteDataInMemory(ts)
				cleanObsoleteData(p.db, 0, ts)
				// Exercise the on-disk provenance after the loss history is gone.
				require.NoError(t, p.close())
				dbOnDisk, err := pebble.Open(path, &pebble.Options{})
				require.NoError(t, err)
				p = loadPersistentStorageForTest(dbOnDisk, ts, UpperBoundMeta{FinishedDDLTs: ts + 1, ResolvedTs: ts + 1})
			}
			require.NoError(t, p.handleDDLJob(index))
			f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, false)
			require.NoError(t, err)
			events, err := p.fetchTableTriggerDDLEvents(f, nil, truncate.BinlogInfo.FinishedTS, 0, 10)
			require.NoError(t, err)
			require.Len(t, events, 1)
			require.Equal(t, index.BinlogInfo.FinishedTS, events[0].FinishedTs)
			require.NoError(t, p.close())
		})
	}
}

func TestKeylessRepairMultiSchemaClauses(t *testing.T) {
	for _, tc := range []struct {
		query  string
		repair bool
	}{
		{"alter table t drop column b, add column c int", false},
		{"alter table t add column b int, add index idx_b(b)", false},
		{"alter table t add index idx_b(b), add constraint fk foreign key(b) references p(id)", true},
		{"alter table t drop index idx_b, add index idx_c(c)", true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			e := &PersistedDDLEvent{Type: byte(model.ActionMultiSchemaChange), Query: tc.query}
			require.Equal(t, tc.repair, e.hasOnlyKeylessRepairOperations())
		})
	}
}

func TestKeylessRepairProvenanceEncryptionAndReacquisition(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	p.encryptionManager = &prefixEncryptionManagerForTest{}
	eligible := newEligibleTableInfoForTest(20, "t")
	keyless := eligible.Clone()
	keyless.PKIsHandle, keyless.Indices = false, nil
	loss := &PersistedDDLEvent{
		TableID: 20, TableInfo: keyless, FinishedTs: 100, TableLostReplicationKey: true,
		ExtraTableInfo: common.WrapTableInfo("test", eligible),
	}
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, loss, p.encryptionManager, 0))
	repair := &PersistedDDLEvent{TableID: 20, Type: byte(model.ActionAddIndex), Query: "alter table t add index idx_b(b)", TableInfo: keyless, FinishedTs: 101}
	require.NoError(t, p.enrichKeylessRepairDDL(repair))
	require.True(t, repair.isKeylessRepairDDL())
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, repair, p.encryptionManager, 0))
	// Reacquisition ends the old keyless lifetime, including its encrypted key.
	acquire := &PersistedDDLEvent{TableID: 20, FinishedTs: 102, TableAcquiredReplicationKey: true, TableInfo: eligible}
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, acquire, p.encryptionManager, 0))
	// A crash may replay an already persisted repair before that acquisition.
	repair.ExtraTableInfo = nil
	require.NoError(t, p.enrichKeylessRepairDDL(repair))
	require.True(t, repair.isKeylessRepairDDL())
	repair.ExtraTableInfo = nil
	repair.FinishedTs = 103
	require.NoError(t, p.enrichKeylessRepairDDL(repair))
	require.False(t, repair.isKeylessRepairDDL())
	// Schema drops retire logical records as well as physical subscriptions.
	loss.FinishedTs = 104
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, loss, p.encryptionManager, 0))
	p.databaseMap[1] = &BasicDatabaseInfo{Name: "test", Tables: map[int64]bool{20: true}}
	p.tableMap[20] = &BasicTableInfo{SchemaID: 1, Name: "t"}
	require.NoError(t, p.handleDDLJob(buildDropSchemaJobForTest(1, 105)))
	repair.FinishedTs = 106
	require.NoError(t, p.enrichKeylessRepairDDL(repair))
	require.False(t, repair.isKeylessRepairDDL())
	// A catalog retirement must not retain provenance for the removed ID.
	loss.FinishedTs = 107
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, loss, p.encryptionManager, 0))
	retire := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), FinishedTs: 108,
		CatalogBefore: []SchemaCatalog{{SchemaID: 1, Tables: []*model.TableInfo{keyless}}},
	}
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, retire, p.encryptionManager, 0))
	repair.FinishedTs = 109
	require.NoError(t, p.enrichKeylessRepairDDL(repair))
	require.False(t, repair.isKeylessRepairDDL())
}

func TestKeylessRepairDependencies(t *testing.T) {
	h := commonEvent.NewEventTestHelper(t)
	defer h.Close()
	h.Tk().MustExec("use test")
	parent := h.DDL2Job("create table p (id int primary key)")
	create := h.DDL2Job("create table a (id int primary key nonclustered, v int)")
	loss := h.DDL2Job("alter table a drop primary key")
	column := h.DDL2Job("alter table a add column b int")
	badIndex := h.DDL2Job("alter table a add index idx_b(b)")
	goodIndex := h.DDL2Job("alter table a add index idx_v(v)")
	badFK := h.DDL2Job("alter table a add constraint fk_b foreign key(b) references p(id)")
	goodFK := h.DDL2Job("alter table a add constraint fk_v foreign key(v) references p(id)")
	jobs := []*model.Job{loss, column, badIndex, goodIndex, badFK, goodFK}
	path := t.TempDir()
	p := newPersistentStorageForTest(path, []mockDBInfo{{dbInfo: &model.DBInfo{ID: create.SchemaID, Name: ast.NewCIStr("test")}}})
	require.NoError(t, p.handleDDLJob(parent))
	require.NoError(t, p.handleDDLJob(create))
	for _, job := range jobs {
		require.NoError(t, p.handleDDLJob(job))
	}
	for _, replay := range []bool{false, true} {
		if replay {
			require.NoError(t, p.close())
			p = loadPersistentStorageFromPathForTest(path, goodFK.BinlogInfo.FinishedTS+1)
		}
		f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, false)
		require.NoError(t, err)
		events, err := p.fetchTableTriggerDDLEvents(f, nil, create.BinlogInfo.FinishedTS, 0, 20)
		require.NoError(t, err)
		var commits []uint64
		for _, event := range events {
			commits = append(commits, event.FinishedTs)
		}
		require.Equal(t, []uint64{loss.BinlogInfo.FinishedTS, goodIndex.BinlogInfo.FinishedTS, goodFK.BinlogInfo.FinishedTS}, commits)
		force, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, true)
		require.NoError(t, err)
		tableEvents, err := p.fetchTableDDLEvents(common.NewDispatcherID(), create.TableID, force, nil, create.BinlogInfo.FinishedTS, goodFK.BinlogInfo.FinishedTS)
		require.NoError(t, err)
		require.Len(t, tableEvents, len(jobs))
	}
	require.NoError(t, p.close())
}

func TestKeylessRepairProductionInitialization(t *testing.T) {
	ctx := context.Background()
	h := commonEvent.NewEventTestHelper(t)
	defer h.Close()
	h.Tk().MustExec("use test")
	create := h.DDL2Job("create table a (id int primary key nonclustered, v int)")
	never := h.DDL2Job("create table never_eligible (id int, v int)")
	version, err := h.Storage().CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	root := t.TempDir()
	p := newPersistentStorage(ctx, root, 0, nil, h.Storage())
	require.NoError(t, p.initialize(ctx, version.Ver))
	loss := h.DDL2Job("alter table a drop primary key")
	column := h.DDL2Job("alter table a add column b int")
	require.NoError(t, p.handleDDLJob(loss))
	require.NoError(t, p.handleDDLJob(column))
	boundary, err := h.Storage().CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	// Use the real GC snapshot writer, then remove the old loss DDL history.
	_, _, _, err = persistSchemaSnapshotWithEncryption(ctx, p.db, h.Storage(), boundary.Ver, false, nil, 0)
	require.NoError(t, err)
	p.cleanObsoleteDataInMemory(boundary.Ver)
	cleanObsoleteData(p.db, 0, boundary.Ver)
	goodIndex := h.DDL2Job("alter table a add index idx_v(v)")
	acquire := h.DDL2Job("alter table a add primary key(id) nonclustered")
	require.NoError(t, p.handleDDLJob(goodIndex))
	require.NoError(t, p.handleDDLJob(acquire))
	require.NoError(t, p.close())
	// Production initialization may choose an earlier snapshot than the latest
	// persisted acquisition. It must retain the keyless proof at that boundary.
	p = newPersistentStorage(ctx, root, 0, nil, h.Storage())
	require.NoError(t, p.initialize(ctx, boundary.Ver))
	defer p.close()
	require.Empty(t, p.tablesDDLHistory)
	require.NoError(t, p.handleDDLJob(goodIndex))
	f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, false)
	require.NoError(t, err)
	events, err := p.fetchTableTriggerDDLEvents(f, nil, boundary.Ver, 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, goodIndex.BinlogInfo.FinishedTS, events[0].FinishedTs)
	neverIndex := h.DDL2Job("alter table never_eligible add index idx_v(v)")
	require.NoError(t, p.handleDDLJob(neverIndex))
	events, err = p.fetchTableTriggerDDLEvents(f, nil, goodIndex.BinlogInfo.FinishedTS, 0, 10)
	require.NoError(t, err)
	require.Empty(t, events)
	require.Contains(t, p.tableMap, never.TableID)
	require.Contains(t, p.tableMap, create.TableID)
}

func TestKeylessRepairColumnIdentity(t *testing.T) {
	eligible := newEligibleTableInfoForTest(20, "t")
	for _, tc := range []struct {
		name, query string
		modify      func(*model.TableInfo)
		available   bool
	}{
		{name: "existing column", query: "alter table t add index idx_b(b)", available: true},
		{name: "existing expression columns", query: "create index idx_b on t((b+1))", available: true},
		{name: "skipped column", query: "alter table t add index idx_c(c)"},
		{name: "recreated column", query: "alter table t add index idx_b(b)", modify: func(info *model.TableInfo) { info.Columns[1].ID = 99 }},
		{name: "changed type", query: "alter table t add index idx_b(b)", modify: func(info *model.TableInfo) { info.Columns[1].FieldType.SetType(mysql.TypeVarchar) }},
		{name: "renamed column", query: "alter table t add index idx_c(c)", modify: func(info *model.TableInfo) { info.Columns[1].Name = ast.NewCIStr("c") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := eligible.Clone()
			current.PKIsHandle, current.Indices = false, nil
			if tc.modify != nil {
				tc.modify(current)
			}
			event := &PersistedDDLEvent{
				Type: byte(model.ActionAddIndex), Query: tc.query,
				TableInfo: current, ExtraTableInfo: common.WrapTableInfo("test", eligible),
			}
			require.Equal(t, tc.available, event.isKeylessRepairDDL())
		})
	}
}

func TestKeylessRepairStateGCAndStorageScope(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	p.encryptionManager = &prefixEncryptionManagerForTest{}
	require.NoError(t, resetSchemaCatalog(p.db, "upstreamA"))
	ordinaryDrop := &PersistedDDLEvent{Type: byte(model.ActionDropTable), TableID: 21, FinishedTs: 80}
	require.NoError(t, writePersistedDDLEventWithEncryption(p.db, ordinaryDrop, p.encryptionManager, 0))
	_, closer, err := p.db.Get(keyWithEncryptionLayer(keylessRepairVersionKey(21, 80)))
	require.ErrorIs(t, err, pebble.ErrNotFound)
	require.Nil(t, closer)
	eligible := newEligibleTableInfoForTest(20, "t")
	keyless := eligible.Clone()
	keyless.PKIsHandle, keyless.Indices = false, nil
	for _, transition := range []struct {
		ts   uint64
		loss bool
	}{{90, true}, {95, false}, {100, true}, {102, false}} {
		event := &PersistedDDLEvent{
			TableID: 20, FinishedTs: transition.ts, TableInfo: keyless,
			TableLostReplicationKey: transition.loss, TableAcquiredReplicationKey: !transition.loss,
		}
		if transition.loss {
			event.ExtraTableInfo = common.WrapTableInfo("test", eligible)
		}
		require.NoError(t, writePersistedDDLEventWithEncryption(p.db, event, p.encryptionManager, 0))
	}
	cleanObsoleteData(p.db, 0, 101)
	iter, err := p.db.NewIter(&pebble.IterOptions{LowerBound: keylessRepairKey(20), UpperBound: keylessRepairKey(21)})
	require.NoError(t, err)
	var versions int
	for iter.First(); iter.Valid(); iter.Next() {
		versions++
	}
	require.NoError(t, iter.Error())
	require.NoError(t, iter.Close())
	require.Equal(t, 2, versions, "GC must keep one anchor and the later acquisition")
	check := func(ts uint64, repair bool) {
		event := &PersistedDDLEvent{
			TableID: 20, FinishedTs: ts, Type: byte(model.ActionAddIndex),
			Query: "alter table t add index idx_b(b)", TableInfo: keyless,
		}
		require.NoError(t, p.enrichKeylessRepairDDL(event))
		require.Equal(t, repair, event.isKeylessRepairDDL())
	}
	check(101, true)
	check(103, false)
	require.NoError(t, resetSchemaCatalog(p.db, "upstreamA"))
	check(101, true)
	check(103, false)
	require.NoError(t, resetSchemaCatalog(p.db, "upstreamB"))
	check(101, false)
}

func TestKeylessRepairDeliveredLossSchema(t *testing.T) {
	h := commonEvent.NewEventTestHelper(t)
	defer h.Close()
	h.Tk().MustExec("use test")
	create := h.DDL2Job("create table a (id int not null, v int, unique key uk(id))")
	loss := h.DDL2Job("alter table a drop index uk, add column b int")
	indexB := h.DDL2Job("alter table a add index idx_b(b)")
	columnC := h.DDL2Job("alter table a add column c int")
	indexC := h.DDL2Job("alter table a add index idx_c(c)")
	path := t.TempDir()
	p := newPersistentStorageForTest(path, []mockDBInfo{{dbInfo: &model.DBInfo{ID: create.SchemaID, Name: ast.NewCIStr("test")}}})
	require.NoError(t, p.handleDDLJob(create))
	for _, job := range []*model.Job{loss, indexB, columnC, indexC} {
		require.NoError(t, p.handleDDLJob(job))
	}
	for _, replay := range []bool{false, true} {
		if replay {
			require.NoError(t, p.close())
			p = loadPersistentStorageFromPathForTest(path, indexC.BinlogInfo.FinishedTS+1)
		}
		for _, ignoreLoss := range []bool{false, true} {
			cfg := &config.FilterConfig{Rules: []string{"test.*"}}
			if ignoreLoss {
				cfg.EventFilters = []*config.EventFilterRule{{Matcher: []string{"test.a"}, IgnoreSQL: []string{"DROP INDEX.*uk"}}}
			}
			f, err := filter.NewFilter(cfg, "", false, false)
			require.NoError(t, err)
			events, err := p.fetchTableTriggerDDLEvents(f, nil, create.BinlogInfo.FinishedTS, 0, 10)
			require.NoError(t, err)
			if ignoreLoss {
				require.Len(t, events, 1)
			} else {
				require.Len(t, events, 2)
				require.Equal(t, indexB.BinlogInfo.FinishedTS, events[1].FinishedTs)
			}
			require.Equal(t, ignoreLoss, events[0].NotSync)
			require.True(t, events[0].RequireAllDDLChanges)
		}
	}
	require.NoError(t, p.close())
}

func TestKeylessRepairIgnoredLossSchema(t *testing.T) {
	for _, tc := range []struct{ name, loss, later string }{
		{"rename", "alter table a drop index uk, change column v w int", "alter table a change column w v int"},
		{"type", "alter table a drop index uk, modify column v bigint", "alter table a modify column v int"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := commonEvent.NewEventTestHelper(t)
			defer h.Close()
			h.Tk().MustExec("use test")
			create := h.DDL2Job("create table a (id int not null, v int, unique key uk(id))")
			loss := h.DDL2Job(tc.loss)
			rename := h.DDL2Job(tc.later)
			index := h.DDL2Job("alter table a add index idx_v(v)")
			path := t.TempDir()
			p := newPersistentStorageForTest(path, []mockDBInfo{{dbInfo: &model.DBInfo{ID: create.SchemaID, Name: ast.NewCIStr("test")}}})
			for _, job := range []*model.Job{create, loss, rename, index} {
				require.NoError(t, p.handleDDLJob(job))
			}
			for _, replay := range []bool{false, true} {
				if replay {
					require.NoError(t, p.close())
					p = loadPersistentStorageFromPathForTest(path, index.BinlogInfo.FinishedTS+1)
				}
				for _, ignored := range []bool{false, true} {
					cfg := &config.FilterConfig{Rules: []string{"test.*"}}
					if ignored {
						cfg.EventFilters = []*config.EventFilterRule{{Matcher: []string{"test.a"}, IgnoreSQL: []string{"DROP INDEX.*uk"}}}
					}
					f, err := filter.NewFilter(cfg, "", false, false)
					require.NoError(t, err)
					events, err := p.fetchTableTriggerDDLEvents(f, nil, rename.BinlogInfo.FinishedTS, 0, 10)
					require.NoError(t, err)
					if ignored {
						require.Len(t, events, 1)
						require.Equal(t, index.BinlogInfo.FinishedTS, events[0].FinishedTs)
					} else {
						require.Empty(t, events)
					}
				}
			}
			require.NoError(t, p.close())
		})
	}
}

func TestKeylessRepairFreshCapture(t *testing.T) {
	reads := 0
	name := "github.com/pingcap/ticdc/logservice/schemastore/observeKeylessHistoryRecovery"
	require.NoError(t, failpoint.EnableCall(name, func(int64) { reads++ }))
	defer failpoint.Disable(name)
	h := commonEvent.NewEventTestHelper(t)
	defer h.Close()
	h.Tk().MustExec("use test")
	h.DDL2Job("create table a (id int primary key nonclustered, v int)")
	h.DDL2Job("create table never_eligible (id int, v int)")
	h.DDL2Job("alter table a drop primary key")
	boundary, err := h.Storage().CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	p := newPersistentStorage(context.Background(), t.TempDir(), 0, nil, h.Storage())
	require.NoError(t, p.initialize(context.Background(), boundary.Ver))
	defer p.close()
	index := h.DDL2Job("alter table a add index idx_v(v)")
	require.NoError(t, p.handleDDLJob(index))
	f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, false)
	require.NoError(t, err)
	events, err := p.fetchTableTriggerDDLEvents(f, nil, boundary.Ver, 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, index.BinlogInfo.FinishedTS, events[0].FinishedTs)
	require.Empty(t, events[0].Err)
	require.Equal(t, 1, reads)
	_, err = p.fetchTableTriggerDDLEvents(f, nil, boundary.Ver, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, reads, "proof must be cached for the same historical event")
	never := h.DDL2Job("alter table never_eligible add index idx_v(v)")
	require.NoError(t, p.handleDDLJob(never))
	events, err = p.fetchTableTriggerDDLEvents(f, nil, index.BinlogInfo.FinishedTS, 0, 10)
	require.NoError(t, err)
	require.Empty(t, events)
}

func TestKeylessRepairCompactRetirement(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprint(encrypted), func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), nil)
			defer p.close()
			if encrypted {
				p.encryptionManager = &prefixEncryptionManagerForTest{}
			}
			catalog := &PersistedDDLEvent{Type: byte(model.ActionRefreshMeta), FinishedTs: 200, CatalogAdmission: true}
			for id := int64(20); id < 24; id++ {
				info := newEligibleTableInfoForTest(id, fmt.Sprint("t", id))
				loss := &PersistedDDLEvent{
					TableID: id, FinishedTs: 100, TableLostReplicationKey: true,
					TableInfo: info, ExtraTableInfo: common.WrapTableInfo("test", info),
				}
				require.NoError(t, writePersistedDDLEventWithEncryption(p.db, loss, p.encryptionManager, 0))
				info.Comment = strings.Repeat("x", 1<<16)
				catalog.Catalog = append(catalog.Catalog, SchemaCatalog{SchemaID: 1, SchemaName: "test", Tables: []*model.TableInfo{info}})
			}
			require.NoError(t, writePersistedDDLEventWithEncryption(p.db, catalog, p.encryptionManager, 0))
			snap := p.db.NewSnapshot()
			defer snap.Close()
			for id := int64(20); id < 24; id++ {
				value, closer, key, err := getValueWithMaskKey(snap, keylessRepairVersionKey(id, 200))
				require.NoError(t, err)
				require.Less(t, len(value), 256, "retirement value must be independent of catalog size")
				require.Equal(t, encrypted, keyUsesEncryptionLayer(key))
				decoded, err := decryptValueIfNeeded(key, value, p.encryptionManager, 0)
				require.NoError(t, err)
				state := unmarshalPersistedDDLEvent(decoded)
				require.Equal(t, uint64(200), state.FinishedTs)
				require.False(t, state.TableLostReplicationKey)
				require.NoError(t, closer.Close())
			}
		})
	}
}

func TestKeylessRepairUnknownHistoryFailsExplicitly(t *testing.T) {
	ctx := context.Background()
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer store.Close()
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	db := &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}
	require.NoError(t, m.CreateDatabase(db))
	info := newEligibleTableInfoForTest(200, "a")
	info.PKIsHandle, info.Indices = false, nil
	require.NoError(t, m.CreateTableOrView(100, info))
	require.NoError(t, txn.Commit(ctx))
	boundary, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	p := newPersistentStorage(ctx, t.TempDir(), 0, nil, store)
	require.NoError(t, p.initialize(ctx, boundary.Ver))
	defer p.close()
	reads := 0
	name := "github.com/pingcap/ticdc/logservice/schemastore/observeKeylessHistoryRecovery"
	require.NoError(t, failpoint.EnableCall(name, func(int64) { reads++ }))
	defer failpoint.Disable(name)
	local := &keyspaceSchemaStore{ctx: ctx, pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
	local.resolvedTs.Store(boundary.Ver)
	local.pendingResolvedTs.Store(boundary.Ver + 100)
	local.unsortedCache.addDDLEvent(DDLJobWithCommitTs{Job: &model.Job{
		SchemaID: 100, TableID: 200, SchemaName: "test", TableName: "a",
		Type: model.ActionDropForeignKey, Query: "alter table a drop foreign key fk",
		BinlogInfo: &model.HistoryInfo{SchemaVersion: 1, FinishedTS: boundary.Ver + 1, TableInfo: info},
	}, CommitTs: boundary.Ver + 1})
	local.tryUpdateResolvedTs()
	require.Equal(t, boundary.Ver+100, local.resolvedTs.Load(), "unknown proof must not block ingestion")
	require.Empty(t, local.schemaErrors)
	require.Equal(t, 0, reads)
	require.Len(t, p.tableTriggerDDLHistory, 1, "unknown candidates must be indexed")

	schema := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	for _, tc := range []struct {
		name      string
		rules     []string
		force     bool
		wantError bool
	}{
		{name: "excluded", rules: []string{"other.*"}},
		{name: "force", rules: []string{"test.*"}, force: true},
		{name: "selected", rules: []string{"test.*"}, wantError: true},
		{name: "excluded after failure", rules: []string{"other.*"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := filter.NewFilter(&config.FilterConfig{Rules: tc.rules}, "", false, tc.force)
			require.NoError(t, err)
			before := reads
			events, end, err := schema.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), f, nil, boundary.Ver, 0, 10)
			require.NoError(t, err)
			if tc.wantError {
				require.Equal(t, boundary.Ver, end)
				require.Len(t, events, 1)
				require.Contains(t, events[0].Err, "cannot prove keyless repair history")
				require.Equal(t, before+1, reads)
			} else {
				require.Empty(t, events)
				require.Equal(t, before, reads, "unrelated feeds must not read upstream history")
				require.Equal(t, boundary.Ver+100, end)
			}
			if tc.force {
				events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), 200, f, nil, boundary.Ver, boundary.Ver+100)
				require.NoError(t, err)
				require.Len(t, events, 1)
				require.Empty(t, events[0].Err)
			}
		})
	}
	oldCtx := p.ctx
	canceled, cancel := context.WithCancel(oldCtx)
	cancel()
	p.ctx = canceled
	retryFilter, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, false)
	require.NoError(t, err)
	retryEvents, _, err := schema.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), retryFilter, nil, boundary.Ver, 0, 10)
	p.ctx = oldCtx
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, retryEvents)
	failName := "github.com/pingcap/ticdc/logservice/schemastore/failKeylessHistoryRecovery"
	require.NoError(t, failpoint.Enable(failName, "return(200)"))
	defer failpoint.Disable(failName)
	selected, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, false)
	require.NoError(t, err)
	events, _, err := schema.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), selected, nil, boundary.Ver, 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Contains(t, events[0].Err, "injected keyless repair history failure")
	require.True(t, errors.ShouldFailChangefeed(events[0].GetError()))
	require.Equal(t, boundary.Ver+100, local.resolvedTs.Load())
}

func TestKeylessRepairRecoveredLifetimeDoesNotInheritProof(t *testing.T) {
	h := commonEvent.NewEventTestHelper(t)
	defer h.Close()
	h.Tk().MustExec("use test")
	create := h.DDL2Job("create table a (id int primary key nonclustered,v int)")
	loss := h.DDL2Job("alter table a drop primary key")
	txn, err := h.Storage().Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	id, err := m.GenGlobalID()
	require.NoError(t, err)
	recover := buildRecoverSchemaJobForTest(create.SchemaID, "test", []*model.TableInfo{loss.BinlogInfo.TableInfo}, txn.StartTS())
	recover.ID, recover.State = id, model.JobStateSynced
	require.NoError(t, m.AddHistoryDDLJob(recover, true))
	require.NoError(t, txn.Commit(context.Background()))
	boundary, err := h.Storage().CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	p := newPersistentStorage(context.Background(), t.TempDir(), 0, nil, h.Storage())
	require.NoError(t, p.initialize(context.Background(), boundary.Ver))
	defer p.close()
	index := h.DDL2Job("alter table a add index idx_v(v)")
	require.NoError(t, p.handleDDLJob(index))
	f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, false)
	require.NoError(t, err)
	events, err := p.fetchTableTriggerDDLEvents(f, nil, boundary.Ver, 0, 10)
	require.NoError(t, err)
	require.Empty(t, events, "a recovered keyless lifetime cannot reuse pre-drop eligibility")
}

func TestKeylessHistoryScanLimitIsChangefeedScoped(t *testing.T) {
	ctx := context.Background()
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer store.Close()
	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(&model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}))
	info := newEligibleTableInfoForTest(200, "a")
	info.PKIsHandle, info.Indices = false, nil
	require.NoError(t, m.CreateTableOrView(100, info))
	require.NoError(t, m.AddHistoryDDLJob(&model.Job{
		ID: 1, TableID: 200, SchemaID: 100, Type: model.ActionCreateTable, State: model.JobStateSynced,
		BinlogInfo: &model.HistoryInfo{TableInfo: info, FinishedTS: 1},
	}, true))
	// The CREATE still exists, but other tables consume the entire scan budget.
	for i := range maxKeylessHistoryJobs {
		require.NoError(t, m.AddHistoryDDLJob(&model.Job{
			ID: int64(i + 2), TableID: 300, Type: model.ActionAddIndex, State: model.JobStateSynced,
			BinlogInfo: &model.HistoryInfo{FinishedTS: 2},
		}, true))
	}
	require.NoError(t, txn.Commit(ctx))
	boundary, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	p := newPersistentStorage(ctx, t.TempDir(), 0, nil, store)
	require.NoError(t, p.initialize(ctx, boundary.Ver))
	defer p.close()
	require.NoError(t, p.handleDDLJob(&model.Job{
		SchemaID: 100, TableID: 200, Type: model.ActionDropForeignKey, Query: "alter table a drop foreign key fk",
		BinlogInfo: &model.HistoryInfo{FinishedTS: boundary.Ver + 1, TableInfo: info},
	}))
	for _, rules := range [][]string{{"other.*"}, {"test.*"}, {"other.*"}} {
		f, err := filter.NewFilter(&config.FilterConfig{Rules: rules}, "", false, false)
		require.NoError(t, err)
		events, err := p.fetchTableTriggerDDLEvents(f, nil, boundary.Ver, 0, 10)
		require.NoError(t, err)
		if rules[0] == "test.*" {
			require.Len(t, events, 1)
			require.Contains(t, events[0].Err, "within 16384 retained DDL jobs")
		} else {
			require.Empty(t, events)
		}
	}
}
