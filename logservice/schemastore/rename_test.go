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

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	parser_model "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
)

func TestRenameMissingSchemaBeforePersistence(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: 1, Name: parser_model.NewCIStr("shop")},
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
		stored, err := lookupPersistedDDLEvent(snap, 100)
		require.NoError(t, err)
		require.Nil(t, stored)
	}
	for _, query := range []string{"RENAME TABLE lost.a TO shop.b", "RENAME TABLE a TO shop.b"} {
		t.Run(query, func(t *testing.T) {
			job := buildRenameTableJobForTest(1, 22, "b", 100, nil)
			job.Version, job.Query = model.JobVersion2, query
			job.FillArgs(&model.RenameTableArgs{OldSchemaID: 2, OldSchemaName: parser_model.NewCIStr("lost"), NewTableName: parser_model.NewCIStr("b")})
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
