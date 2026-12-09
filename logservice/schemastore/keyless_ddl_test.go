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
	"testing"

	"github.com/cockroachdb/pebble"
	bf "github.com/pingcap/ticdc/pkg/binlog-filter"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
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
				events, err := p.fetchTableTriggerDDLEvents(f, nil, create.BinlogInfo.FinishedTS, 20)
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
	events, err := p.fetchTableTriggerDDLEvents(f, nil, create.BinlogInfo.FinishedTS, 10)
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
			events, err := p.fetchTableTriggerDDLEvents(f, nil, truncate.BinlogInfo.FinishedTS, 10)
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
	repair := &PersistedDDLEvent{TableID: 20, Type: byte(model.ActionAddIndex), TableInfo: keyless, FinishedTs: 101}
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
