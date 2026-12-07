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
	"testing"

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
