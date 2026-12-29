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
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
)

func TestRenameSkipsSequences(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("shop")},
		tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")},
	}, {dbInfo: &model.DBInfo{ID: 2, Name: ast.NewCIStr("archive")}}})
	defer p.close()

	single := buildRenameTableJobForTest(1, 21, "s2", 100, &model.InvolvingSchemaInfo{Database: "shop", Table: "s"})
	single.Query = "RENAME TABLE s TO s2"
	single.BinlogInfo.TableInfo.Sequence = &model.SequenceInfo{}
	require.NoError(t, p.handleDDLJob(single))

	sequences := buildRenameTablesJobForTest(
		[]int64{1, 1}, []int64{1, 1}, []int64{21, 22},
		[]string{"shop", "shop"}, []string{"s2", "u"}, []string{"s3", "u2"}, 110)
	sequences.Query = "RENAME TABLE s2 TO s3, u TO u2"
	for _, info := range sequences.BinlogInfo.MultipleTableInfos {
		info.Sequence = &model.SequenceInfo{}
	}
	require.NoError(t, p.handleDDLJob(sequences))
	require.Empty(t, p.tableTriggerDDLHistory)

	mixed := buildRenameTablesJobForTest(
		[]int64{1, 1, 1, 3}, []int64{1, 1, 2, 3}, []int64{21, 23, 20, 22},
		[]string{"shop", "shop", "shop", "mysql"}, []string{"s3", "v", "t", "u2"}, []string{"s4", "v2", "t2", "u3"}, 120)
	mixed.Query = "RENAME TABLE s3 TO s4, v TO v2, t TO archive.t2, mysql.u2 TO mysql.u3"
	// TiDB takes the table ID from the first pair and schema from the last.
	mixed.SchemaID, mixed.SchemaName, mixed.TableID = 3, "mysql", 21
	mixed.InvolvingSchemaInfo = []model.InvolvingSchemaInfo{{Database: "shop"}, {Database: "archive"}, {Database: "mysql"}}
	infos := mixed.BinlogInfo.MultipleTableInfos
	infos[0].Sequence, infos[3].Sequence = &model.SequenceInfo{}, &model.SequenceInfo{}
	infos[1].View = &model.ViewInfo{}
	mixed.FinishMultipleTableJob(model.JobStateDone, model.StatePublic, 3, infos)
	store := &keyspaceSchemaStore{ctx: t.Context(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
	store.writeDDLEvent(DDLJobWithCommitTs{Job: mixed, CommitTs: 120})
	store.pendingResolvedTs.Store(120)
	store.tryUpdateResolvedTs()
	require.Nil(t, store.failure.Load())
	require.Len(t, p.tableMap, 1)
	require.Equal(t, "t2", p.tableMap[20].Name)
	require.EqualValues(t, 2, p.tableMap[20].SchemaID)
	require.Len(t, p.tablesDDLHistory, 1)
	require.Equal(t, []uint64{120}, p.tablesDDLHistory[20])

	events, err := p.fetchTableTriggerDDLEvents(nil, nil, 0, 120, 5)
	require.NoError(t, err)
	require.Len(t, events, 1)
	event := events[0]
	require.EqualValues(t, 2, event.SchemaID)
	require.EqualValues(t, 20, event.TableInfo.TableName.TableID)
	require.Equal(t, []int64{common.DDLSpanTableID, 20}, event.BlockedTables.TableIDs)
	require.Equal(t, "RENAME TABLE `shop`.`v` TO `shop`.`v2`;RENAME TABLE `shop`.`t` TO `archive`.`t2`;", event.Query)
	split := event.GetEvents()
	require.Len(t, split, 2)
	require.Equal(t, "v", split[0].ExtraTableName)
	require.Equal(t, "v2", split[0].TableName)
	require.Equal(t, "t", split[1].ExtraTableName)
	require.Equal(t, "t2", split[1].TableName)
}

func TestRenameMissingSchemaBeforePersistence(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("shop")},
		tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t"), newEligibleTableInfoForTest(21, "u")},
	}})
	defer p.close()
	check := func(t *testing.T, job *model.Job) {
		t.Helper()
		require.ErrorIs(t, p.handleDDLJob(job), errors.ErrSnapshotSchemaNotFound)
		require.Empty(t, p.tableTriggerDDLHistory)
		require.Equal(t, "t", p.tableMap[20].Name)
		snap := p.db.NewSnapshot()
		defer snap.Close()
		stored, err := lookupPersistedDDLEvent(snap, 100, nil, 0)
		require.NoError(t, err)
		require.Nil(t, stored)
	}
	for _, query := range []string{"RENAME TABLE lost.a TO shop.b", "RENAME TABLE a TO shop.b"} {
		t.Run(query, func(t *testing.T) {
			job := buildRenameTableJobForTest(1, 22, "b", 100, nil)
			job.Version, job.Query = model.JobVersion2, query
			job.FillArgs(&model.RenameTableArgs{OldSchemaID: 2, OldSchemaName: ast.NewCIStr("lost"), NewTableName: ast.NewCIStr("b")})
			check(t, job)
		})
	}
	t.Run("multi source", func(t *testing.T) {
		job := buildRenameTablesJobForTest(
			[]int64{1, 2}, []int64{1, 1}, []int64{20, 22},
			[]string{"shop", "lost"}, []string{"t", "a"}, []string{"t2", "b"}, 100)
		job.SchemaID = 1
		job.Query = "RENAME TABLE shop.t TO shop.t2, lost.a TO shop.b"
		check(t, job)
	})
	t.Run("multi target", func(t *testing.T) {
		job := buildRenameTablesJobForTest(
			[]int64{1, 1}, []int64{2, 1}, []int64{20, 21},
			[]string{"shop", "shop"}, []string{"t", "u"}, []string{"t2", "u2"}, 100)
		job.SchemaID = 1
		job.Query = "RENAME TABLE shop.t TO lost.t2, shop.u TO shop.u2"
		check(t, job)
	})
}

func TestRenameTablesAcrossSchemasInOneStatement(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("shop")},
		tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "a")},
	}, {dbInfo: &model.DBInfo{ID: 2, Name: ast.NewCIStr("archive")}}})
	defer p.close()

	// TiDB records the final table definition for both hops.
	job := buildRenameTablesJobForTest(
		[]int64{1, 2}, []int64{2, 2}, []int64{20, 20},
		[]string{"shop", "archive"}, []string{"a", "tmp"}, []string{"tmp", "b"}, 100)
	job.Query = "RENAME TABLE shop.a TO archive.tmp, archive.tmp TO archive.b"
	job.SchemaID, job.SchemaName, job.TableID = 2, "archive", 20
	job.BinlogInfo.MultipleTableInfos[0].Name = ast.NewCIStr("b")
	require.NoError(t, p.handleDDLJob(job))
	require.NoError(t, p.handleDDLJob(buildDropSchemaJobForTest(1, 110)))
	require.EqualValues(t, 2, p.tableMap[20].SchemaID)

	trigger, err := p.fetchTableTriggerDDLEvents(nil, nil, 0, 110, 5)
	require.NoError(t, err)
	require.Len(t, trigger, 2)
	require.Len(t, trigger[0].UpdatedSchemas, 1)
	change := trigger[0].UpdatedSchemas[0]
	require.EqualValues(t, 20, change.TableID)
	require.EqualValues(t, 1, change.OldSchemaID)
	require.EqualValues(t, 2, change.NewSchemaID)
	require.Len(t, trigger[0].TableNameChange.AddName, 1)
	require.Equal(t, "archive", trigger[0].TableNameChange.AddName[0].SchemaName)
	require.Equal(t, "b", trigger[0].TableNameChange.AddName[0].TableName)
	pairs := trigger[0].GetEvents()
	require.Len(t, pairs, 2)
	require.Equal(t, "a", pairs[0].ExtraTableName)
	require.Equal(t, "tmp", pairs[1].ExtraTableName)

	// The moved table will never report the subsequent DROP DATABASE shop.
	events, err := p.fetchTableDDLEvents(common.NewDispatcherID(), 20, nil, nil, 0, 110)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, trigger[0].UpdatedSchemas, events[0].UpdatedSchemas)
}
