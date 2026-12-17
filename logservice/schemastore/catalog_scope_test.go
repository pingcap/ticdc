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
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
)

func TestPitrRefreshFailureReportsWithoutRegistry(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	local := &keyspaceSchemaStore{ctx: context.Background(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
	gcCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	local.stopGCRenewal = cancel
	local.resolvedTs.Store(90)
	local.pendingResolvedTs.Store(120)
	local.unsortedCache.addDDLEvent(DDLJobWithCommitTs{
		Job: &model.Job{BinlogInfo: &model.HistoryInfo{FinishedTS: 100}}, CommitTs: 100,
		Err: errors.ErrUnmarshalFailed.GenWithStackByArgs(),
	})
	local.tryUpdateResolvedTs()
	require.Equal(t, uint64(99), local.resolvedTs.Load())
	require.ErrorIs(t, gcCtx.Err(), context.Canceled)
	require.True(t, local.ingestionStopped.Load())
	require.Empty(t, local.unsortedCache.fetchSortedDDLEventBeforeTS(120))
	s := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	events, end, err := s.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), nil, nil, 90, 0, 100)
	require.NoError(t, err)
	require.Equal(t, uint64(90), end)
	require.Len(t, events, 1)
	require.NotEmpty(t, events[0].Err)
	require.Error(t, local.waitResolvedTs(context.Background(), 0, 100, 0, nil))
	local.recordSchemaError(100, 0, 0, errors.ErrUnmarshalFailed.GenWithStackByArgs())
	require.Len(t, local.schemaErrors, 1)
	// A failure beyond the requested end must not block a bounded changefeed.
	require.NoError(t, local.waitResolvedTs(t.Context(), 0, 99, 0, nil))
	for _, target := range []uint64{0, 100, 101} {
		_, err = s.GetTableDDLEventState(common.DefaultKeyspace, 20, target)
		require.True(t, errors.ShouldFailChangefeed(err))
	}
	bounded, err := s.GetTableDDLEventState(common.DefaultKeyspace, 20, 98)
	require.NoError(t, err)
	require.EqualValues(t, 98, bounded.ResolvedTs)
	events, end, err = s.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), nil, nil, 90, 98, 100)
	require.NoError(t, err)
	require.Empty(t, events)
	require.Equal(t, uint64(98), end)
	local.resolvedTs.Store(90)
	// A known table's terminal admission failure only stops feeds selecting it.
	local.schemaErrors = nil
	p.databaseMap[1] = &BasicDatabaseInfo{Name: "shop", Tables: map[int64]bool{2: true}}
	p.tableMap[2] = &BasicTableInfo{SchemaID: 1, Name: "t"}
	local.recordSchemaError(101, 1, 2, errors.ErrSnapshotLostByGC.GenWithStackByArgs(100, 101))
	excluded, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"other.*"}}, "", false, false)
	require.NoError(t, err)
	require.Nil(t, local.schemaErrorForFilter(excluded))
	local.schemaErrors = nil
	p.partitionMap[2] = BasicPartitionInfo{21: true, 22: true}
	local.recordSchemaError(101, 0, 21, errors.ErrSnapshotLostByGC.GenWithStackByArgs(100, 101))
	require.Nil(t, local.schemaErrorForFilter(excluded))
	require.Equal(t, int64(21), local.schemaErrorForTable(21, 101).TableID)
	require.Equal(t, "t", local.schemaErrorForTable(21, 101).TableName)
	require.Nil(t, local.schemaErrorForTable(22, 101))
	local.schemaErrors = nil
	local.recordSchemaError(102, 1, 0, errors.ErrSnapshotSchemaNotFound.GenWithStackByArgs(1))
	require.Error(t, local.waitResolvedTs(context.Background(), 2, 102, 0, nil))
	require.NotNil(t, local.schemaErrorForTable(22, 102))
	// Catalog enumeration must also observe a failure recorded while waiting.
	included, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"shop.*"}}, "", false, false)
	require.NoError(t, err)
	require.Error(t, local.waitResolvedTs(context.Background(), 0, 102, 0, included))
}

func TestFailedRefreshIsolatesProgress(t *testing.T) {
	for _, id := range []int64{0, 20} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			p := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
				{dbInfo: &model.DBInfo{ID: 1, Name: ast.NewCIStr("shop")}, tables: []*model.TableInfo{newEligibleTableInfoForTest(20, "t")}},
				{dbInfo: &model.DBInfo{ID: 2, Name: ast.NewCIStr("other")}, tables: []*model.TableInfo{newEligibleTableInfoForTest(30, "t")}},
			})
			defer p.close()
			s := &keyspaceSchemaStore{ctx: t.Context(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
			s.resolvedTs.Store(90)
			gcCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s.stopGCRenewal = cancel
			s.pendingResolvedTs.Store(130)
			s.unsortedCache.addDDLEvent(DDLJobWithCommitTs{
				CommitTs: 100, Job: &model.Job{
					Type: model.ActionRefreshMeta, SchemaID: 1, TableID: id, BinlogInfo: &model.HistoryInfo{FinishedTS: 100, SchemaVersion: 1},
				},
				Err: errors.ErrSnapshotLostByGC.GenWithStackByArgs(100, 101),
			})
			for _, job := range []*model.Job{buildCreateTableJobForTest(1, 20, "t", 110), buildCreateTableJobForTest(2, 31, "new_table", 120)} {
				job.BinlogInfo.SchemaVersion = int64(job.BinlogInfo.FinishedTS)
				s.unsortedCache.addDDLEvent(DDLJobWithCommitTs{Job: job, CommitTs: job.BinlogInfo.FinishedTS})
			}
			s.tryUpdateResolvedTs()
			require.Empty(t, s.unsortedCache.fetchSortedDDLEventBeforeTS(130))
			require.Equal(t, uint64(130), s.resolvedTs.Load())
			require.Len(t, s.schemaErrors, 1)
			require.NoError(t, gcCtx.Err(), "a scoped failure must keep the shared GC barrier")
			renamed, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"shop.restored"}}, "", false, false)
			require.NoError(t, err)
			require.NotNil(t, s.schemaErrorForFilter(renamed), "the old table name does not exclude a restored name")
			require.Contains(t, p.tableMap, int64(31))
			_, err = s.failedDependency(&model.Job{Type: model.ActionRenameTable, SchemaID: 2, TableID: 20})
			require.Error(t, err)
			_, err = s.failedDependency(&model.Job{Type: model.ActionRefreshMeta})
			require.Error(t, err)
			store := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: s}}
			bounded, err := store.GetTableDDLEventState(common.DefaultKeyspace, 20, 99)
			require.NoError(t, err)
			require.EqualValues(t, 99, bounded.ResolvedTs)
			_, err = store.GetTableDDLEventState(common.DefaultKeyspace, 20, 100)
			require.True(t, errors.ShouldFailChangefeed(err))
			_, err = store.GetTableDDLEventState(common.DefaultKeyspace, 20, 0)
			require.True(t, errors.ShouldFailChangefeed(err))
			shared, err := store.GetTableDDLEventState(common.DefaultKeyspace, common.DDLSpanTableID, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(130), shared.ResolvedTs)
			healthy, err := store.GetTableDDLEventState(common.DefaultKeyspace, 30, 0)
			require.NoError(t, err)
			require.Equal(t, uint64(130), healthy.ResolvedTs)
			for _, db := range []string{"shop", "other"} {
				f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{db + ".*"}}, "", false, false)
				require.NoError(t, err)
				events, end, err := store.FetchTableTriggerDDLEvents(common.DefaultKeyspace, common.NewDispatcherID(), f, nil, 90, 0, 100)
				require.NoError(t, err)
				require.Len(t, events, 1)
				if db == "shop" {
					require.NotEmpty(t, events[0].Err)
					require.Equal(t, uint64(90), end)
				} else {
					require.Empty(t, events[0].Err)
					require.Equal(t, uint64(120), events[0].FinishedTs)
					require.Equal(t, uint64(130), end)
				}
			}
		})
	}
}

func TestRegistrationAfterLocalGCReportsSnapshotLoss(t *testing.T) {
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	p.gcTs = 101
	local := &keyspaceSchemaStore{ctx: t.Context(), dataStorage: p}
	local.resolvedTs.Store(120)
	s := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: local}}
	err := s.RegisterTable(t.Context(), common.DefaultKeyspace, 20, 100)
	require.True(t, errors.ErrSnapshotLostByGC.Equal(err))
	require.True(t, errors.ShouldFailChangefeed(err))
	require.Empty(t, p.tableRegisteredCount)
	require.Empty(t, local.schemaErrors)
}
