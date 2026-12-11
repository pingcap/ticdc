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

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

func TestPitrSnapshotCreateIsMetadataOnly(t *testing.T) {
	local := &keyspaceSchemaStore{}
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
		{"marker_in_literal", model.ActionCreateTables, "/*from(br)*/CREATE TABLE a(id int) COMMENT='/*from(br)*/';CREATE TABLE b(id int)", "pitr_exp"},
		{"repair_index", model.ActionAddIndex, "/*from(br)*/ALTER TABLE a ADD INDEX(v)", "pitr_exp"},
		{"repair_fk", model.ActionAddForeignKey, "/*from(br)*/ALTER TABLE a ADD CONSTRAINT f FOREIGN KEY(v) REFERENCES b(id)", "pitr_exp"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := base.Clone()
			job.Type = tc.kind
			job.Query = tc.query
			job.SchemaName = tc.schema
			require.False(t, local.isRestoreSnapshotDDL(job))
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
	// BR snapshot CREATE has the same policy without task registration,
	// including plain snapshot restores and another database.
	base.SchemaName = "other"
	require.True(t, local.isRestoreSnapshotDDL(base))
}

func TestPitrTableModeDoesNotChangeReplication(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	// A control-only job must not trigger historical KV repair, even when its
	// table is outside the local catalog. No KV client is needed in this case.
	local := &keyspaceSchemaStore{dataStorage: p}
	require.NoError(t, local.recoverMissingDDLMetadata(&model.Job{
		Type: model.ActionAlterTableMode, SchemaID: 100, TableID: 200,
	}))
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
