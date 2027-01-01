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

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/meta/model"
	parser_model "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
)

func TestPitrSnapshotCreateBatch(t *testing.T) {
	const first = "/*from(br)*/CREATE TABLE a(id int primary key) COMMENT='; /*from(br)*/'"
	const second = "CREATE TABLE b(id int primary key)"
	for _, tc := range []struct {
		name, query  string
		metadataOnly bool
	}{
		{"all_marked", "  " + first + ";  /*FROM(BR)*/" + second, true},
		{"mixed_batch_marker_in_literal", first + "; " + second, false},
		{"business_create", "CREATE TABLE a(id int primary key); " + second, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
				dbInfo: &model.DBInfo{ID: 100, Name: parser_model.NewCIStr("other")},
			}})
			defer p.close()
			job := buildCreateTablesJobForTest(100, []int64{20, 21}, []string{"a", "b"}, 101)
			job.Query, job.SchemaName = tc.query, "other"
			require.NoError(t, p.handleDDLJob(job))
			snap := p.db.NewSnapshot()
			defer snap.Close()
			raw := readPersistedDDLEvent(snap, 101)
			queries, err := commonEvent.SplitQueries(raw.Query)
			require.NoError(t, err)
			require.Len(t, queries, 2)
			require.Equal(t, tc.metadataOnly, raw.BRMetadataOnly)
			ddl, ok, err := buildDDLEvent(&raw, nil, nil, common.DDLSpanTableID)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, tc.metadataOnly, ddl.NotSync)
			require.Len(t, ddl.NeedAddedTables, 2)
		})
	}
}

func TestPitrSnapshotCreateBatchRetry(t *testing.T) {
	const first = "/*from(br)*/CREATE TABLE a(id int primary key) COMMENT='a;b'"
	const last = "/*from(br)*/CREATE TABLE b(id int primary key) COMMENT='a\\nb'"
	path := t.TempDir()
	p := newPersistentStorageForTest(path, []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: 100, Name: parser_model.NewCIStr("shop")},
		tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "a")},
	}})
	// BR retries the whole batch. TiDB only includes the newly created table.
	job := buildCreateTablesJobForTest(100, []int64{21}, []string{"b"}, 101)
	job.BinlogInfo.MultipleTableInfos = append(job.BinlogInfo.MultipleTableInfos,
		&model.TableInfo{ID: 23, Name: parser_model.NewCIStr("v"), View: &model.ViewInfo{}})
	job.Query = first + ";/*from(br)*/CREATE SEQUENCE seq;" + last + ";/*from(br)*/CREATE VIEW v AS SELECT 1"
	job.SchemaName = "shop"
	require.NoError(t, p.handleDDLJob(job))
	require.NoError(t, p.close())
	p = loadPersistentStorageFromPathForTest(path, 101)
	defer p.close()
	require.NotContains(t, p.tableMap, int64(23))
	events, err := p.fetchTableTriggerDDLEvents(nil, nil, 0, 101, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.True(t, events[0].NotSync)
	require.Len(t, events[0].NeedAddedTables, 1)
	require.EqualValues(t, 21, events[0].NeedAddedTables[0].TableID)
	snap := p.db.NewSnapshot()
	defer snap.Close()
	raw := readPersistedDDLEvent(snap, 101)
	expected, err := commonEvent.SplitQueries(last)
	require.NoError(t, err)
	queries, err := commonEvent.SplitQueries(raw.Query)
	require.NoError(t, err)
	require.Equal(t, expected, queries)

	job = buildCreateTablesJobForTest(100, []int64{22}, []string{"c"}, 102)
	job.SchemaName = "shop"
	for _, query := range []string{first + ";CREATE TABLE c(id int)", first + ";" + last} {
		job.Query = query
		require.Error(t, p.handleDDLJob(job))
		require.NotContains(t, p.tableMap, int64(22))
	}
}

func TestPitrSnapshotCreateIsMetadataOnly(t *testing.T) {
	path := t.TempDir()
	p := newPersistentStorageForTest(path, nil)
	job := buildCreateSchemaJobForTest(100, "pitr_exp", 100)
	job.Query = "/*from(br)*/CREATE DATABASE pitr_exp"
	require.True(t, isBRMetadataOnlyDDL(job))
	require.NoError(t, p.handleDDLJob(job))
	require.Contains(t, p.databaseMap, int64(100))
	require.NoError(t, p.close())
	p = loadPersistentStorageFromPathForTest(path, 101)
	defer p.close()
	snap := p.db.NewSnapshot()
	defer snap.Close()
	raw := readPersistedDDLEvent(snap, 100)
	require.True(t, raw.BRMetadataOnly)
	ddl, ok, err := buildDDLEvent(&raw, nil, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, ddl.NotSync)
	raw.BRMetadataOnly = false
	ddl, ok, err = buildDDLEvent(&raw, nil, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, ddl.NotSync)
}

func TestPitrSnapshotSingleView(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	path := t.TempDir()
	p := newPersistentStorageForTest(path, nil)
	p.kvStorage = h.Storage()
	exec := catalogDDLExecutor(t, h, p)
	exec("CREATE DATABASE shop")
	ordinary := exec("CREATE VIEW shop.ordinary AS SELECT 1 AS n")

	// BR falls back to individual CREATE jobs when it cannot use a batch.
	view := ordinary.BinlogInfo.TableInfo.Clone()
	view.ID, view.Name = 0, parser_model.NewCIStr("restored")
	// A BR snapshot may create the view before the table it references.
	view.View.SelectStmt = "SELECT n FROM shop.not_yet_restored"
	require.NoError(t, executor.BRIECreateTable(h.Tk().Session(), parser_model.NewCIStr("shop"), view, "/*from(br)*/"))
	job := lastCatalogJob(t, h, &ddlJobFetcher{ctx: t.Context(), kvStorage: h.Storage()})
	require.Equal(t, model.ActionCreateView, job.Type)
	require.NoError(t, p.handleDDLJob(job))
	require.NoError(t, p.close())

	ts := job.BinlogInfo.FinishedTS
	p = loadPersistentStorageFromPathForTest(path, ts+1)
	defer p.close()
	events, err := p.fetchTableTriggerDDLEvents(nil, nil, ordinary.BinlogInfo.FinishedTS-1, ts, 10)
	require.NoError(t, err)
	require.Len(t, events, 2)
	require.False(t, events[0].NotSync)
	require.True(t, events[1].NotSync)
	require.Empty(t, events[1].NeedAddedTables)
}

func TestPitrTableModeDoesNotChangeReplication(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	require.NoError(t, p.handleDDLJob(buildCreateSchemaJobForTest(100, "shop", 100)))
	info := newEligibleTableInfoForTest(200, "orders")
	job := buildCreateTableJobForTest(100, 200, "orders", 200)
	job.BinlogInfo.TableInfo = info
	require.NoError(t, p.handleDDLJob(job))
	for i, mode := range []model.TableMode{model.TableModeRestore, model.TableModeNormal} {
		job := &model.Job{
			Type: model.ActionAlterTableMode, SchemaID: 100, TableID: 200,
			BinlogInfo: &model.HistoryInfo{FinishedTS: uint64(300 + i), SchemaVersion: int64(3 + i), TableInfo: info.Clone()},
		}
		job.BinlogInfo.TableInfo.Mode = mode
		require.True(t, shouldSkipDDL(job, p.tableMap))
		require.NoError(t, p.handleDDLJob(job))
	}
	// Mode transitions neither remove/recreate dispatchers nor add SQL to replay.
	require.Contains(t, p.tableMap, int64(200))
	require.Equal(t, []uint64{200}, p.tablesDDLHistory[200])
}

func TestBRRepairMarker(t *testing.T) {
	const marker = "/*br:repair-index*/ "
	for _, kind := range []model.ActionType{
		model.ActionAddIndex, filter.ActionAddFullTextIndex, model.ActionDropIndex, model.ActionAddPrimaryKey,
		model.ActionDropPrimaryKey, model.ActionAddForeignKey, model.ActionDropForeignKey,
	} {
		job := &model.Job{Type: kind, Query: "  " + marker + "ALTER TABLE t ..."}
		require.True(t, isBRMetadataOnlyDDL(job), kind.String())
		for _, prefix := range []string{"", "/*from(br)*/", "/*br:repair-index-extra*/", "/* user */"} {
			job.Query = prefix + "ALTER TABLE t ADD INDEX i(x) COMMENT '/*br:repair-index*/'"
			require.False(t, isBRMetadataOnlyDDL(job), kind.String())
		}
	}
	for _, kind := range []model.ActionType{model.ActionCreateTable, model.ActionDropTable, model.ActionAddColumn, model.ActionMultiSchemaChange} {
		require.False(t, isBRMetadataOnlyDDL(&model.Job{Type: kind, Query: marker + "ALTER TABLE t ADD COLUMN c INT"}))
	}
}

func TestBRRepairKeepsSchedulingOnReplay(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	t.Cleanup(helper.Close)
	helper.Tk().MustExec("use test")
	create := helper.DDL2Job("create table t (id bigint primary key nonclustered, v int)")
	path := t.TempDir()
	p := newPersistentStorageForTest(path, []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: create.SchemaID, Name: parser_model.NewCIStr("test")},
	}})
	t.Cleanup(func() { require.NoError(t, p.close()) })
	require.NoError(t, p.handleDDLJob(create))
	for _, sql := range []string{
		"/*br:repair-index*/ ALTER TABLE t DROP PRIMARY KEY",
		"/*br:repair-index*/ ALTER TABLE t ADD INDEX idx_v(v)",
		"/*br:repair-index*/ ALTER TABLE t ADD PRIMARY KEY(id) NONCLUSTERED",
		"ALTER TABLE t DROP INDEX idx_v",
	} {
		job := helper.DDL2Job(sql)
		require.NoError(t, p.handleDDLJob(job))
	}
	end := p.tablesDDLHistory[create.TableID][len(p.tablesDDLHistory[create.TableID])-1]
	require.NoError(t, p.close())
	p = loadPersistentStorageFromPathForTest(path, end+1)
	for _, force := range []bool{false, true} {
		f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"test.*"}}, "", false, force)
		require.NoError(t, err)
		events, err := p.fetchTableTriggerDDLEvents(f, nil, create.BinlogInfo.FinishedTS, 0, 10)
		require.NoError(t, err)
		if force {
			require.Empty(t, events)
		} else {
			require.Len(t, events, 2)
			require.True(t, events[0].NotSync)
			require.Equal(t, []int64{create.TableID}, events[0].NeedDroppedTables.TableIDs)
			require.True(t, events[1].NotSync)
			require.Len(t, events[1].NeedAddedTables, 1)
			add := events[1].NeedAddedTables[0]
			require.Equal(t, create.TableID, add.TableID)
			require.True(t, add.Restored)
		}
		snapshot, err := p.getAllPhysicalTables(end, f, nil)
		require.NoError(t, err)
		require.Len(t, snapshot, 1)
		if force {
			require.Zero(t, snapshot[0].RestoreTs)
		} else {
			require.Equal(t, events[1].FinishedTs, snapshot[0].RestoreTs)
		}
		perTable, err := p.fetchTableDDLEvents(common.NewDispatcherID(), create.TableID, f, nil, create.BinlogInfo.FinishedTS, end)
		require.NoError(t, err)
		if force {
			require.Len(t, perTable, 4)
		} else {
			require.Len(t, perTable, 2)
		}
		for _, event := range perTable[:len(perTable)-1] {
			require.True(t, event.NotSync)
		}
		require.False(t, perTable[len(perTable)-1].NotSync)
	}
}
