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
	"encoding/json"
	"testing"

	"github.com/pingcap/ticdc/logservice/logpuller"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

func TestPitrMetaSignalCommitBoundary(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		hasDiff, regenerate, global bool
		action                      model.ActionType
		duplicates, want            int
	}{
		{name: "allocation before schema diff", duplicates: 1},
		{name: "ordinary schema diff", hasDiff: true, action: model.ActionAddColumn, duplicates: 1},
		{name: "explicit rebuild marker", hasDiff: true, regenerate: true, global: true, duplicates: 1, want: 1},
		{name: "duplicate marker delivery", hasDiff: true, regenerate: true, global: true, duplicates: 2, want: 1},
		{name: "flashback public diff", hasDiff: true, regenerate: true, global: true, action: model.ActionFlashbackCluster, duplicates: 1},
		{name: "unrecognized rebuild", hasDiff: true, regenerate: true, duplicates: 1},
		{name: "scoped refresh without registry", hasDiff: true, action: model.ActionRefreshMeta, duplicates: 1, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, err := mockstore.NewMockStore()
			require.NoError(t, err)
			defer store.Close()
			diff := model.SchemaDiff{Version: 12345, Type: tc.action, RegenerateSchemaMap: tc.regenerate}
			if tc.global {
				diff.SchemaID = -1
				diff.TableID = -1
			}
			if tc.hasDiff {
				txn, err := store.Begin()
				require.NoError(t, err)
				require.NoError(t, meta.NewMutator(txn).SetSchemaDiff(&diff))
				require.NoError(t, txn.Commit(context.Background()))
			}
			version, err := store.CurrentVersion(kv.GlobalTxnScope)
			require.NoError(t, err)
			cache := newDDLCache()
			p := &ddlJobFetcher{kvStorage: store, cacheDDLEvent: cache.addDDLEvent}
			value, err := json.Marshal(diff)
			require.NoError(t, err)
			key := schemaVersionKey()
			if tc.hasDiff {
				key = getSnapshotMeta(store, version.Ver).EncodeSchemaDiffKey(12345)
			}
			entry := common.RawKVEntry{Key: key, Value: value, OpType: common.OpTypePut, CRTs: version.Ver}
			for i := 0; i < tc.duplicates; i++ {
				require.True(t, p.schemaRefreshEntry(&entry))
			}
			events := cache.fetchSortedDDLEventBeforeTS(version.Ver)
			require.Len(t, events, tc.want)
			if tc.want > 0 {
				require.Equal(t, model.ActionRefreshMeta, events[0].Job.Type)
				require.Equal(t, version.Ver, events[0].CommitTs)
				require.Equal(t, version.Ver, events[0].Job.BinlogInfo.FinishedTS)
			}
		})
	}
}

func TestPitrMetaSpanParticipatesInResolvedMinimum(t *testing.T) {
	client := newTrackingSubscriptionClient()
	var advanced []uint64
	fetcher := newDDLJobFetcher(context.Background(), client, nil, pitrTestKeyspaceID(), func(DDLJobWithCommitTs) {}, func(ts uint64) { advanced = append(advanced, ts) })
	require.NoError(t, fetcher.run(1))
	require.Len(t, fetcher.resolvedTsTracker.resolvedTsItemMap, 3)
	require.Equal(t, []logpuller.ScanPriorityLevel{logpuller.ScanPriorityHigh, logpuller.ScanPriorityHigh, logpuller.ScanPriorityHigh}, client.subscriptionPriorities())
	var ids []logpuller.SubscriptionID
	for id := range fetcher.resolvedTsTracker.resolvedTsItemMap {
		ids = append(ids, id)
	}
	fetcher.tryAdvanceResolvedTs(ids[0], 100)
	require.Equal(t, uint64(0), advanced[len(advanced)-1])
	fetcher.tryAdvanceResolvedTs(ids[1], 200)
	require.Equal(t, uint64(0), advanced[len(advanced)-1])
	fetcher.tryAdvanceResolvedTs(ids[2], 300)
	require.Equal(t, uint64(100), advanced[len(advanced)-1])
}

func TestPitrRefreshDiffAfterVersionAllocation(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer store.Close()
	txn, err := store.Begin()
	require.NoError(t, err)
	version, err := meta.NewMutator(txn).GenSchemaVersion()
	require.NoError(t, err)
	require.NoError(t, txn.Commit(context.Background()))
	allocated, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	diff, err := getSnapshotMeta(store, allocated.Ver).GetSchemaDiff(version)
	require.NoError(t, err)
	require.Nil(t, diff)
	txn, err = store.Begin()
	require.NoError(t, err)
	expected := model.SchemaDiff{Version: version, Type: model.ActionRefreshMeta, SchemaID: 100, TableID: 200}
	require.NoError(t, meta.NewMutator(txn).SetSchemaDiff(&expected))
	require.NoError(t, txn.Commit(context.Background()))
	committed, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	cache := newDDLCache()
	fetcher := &ddlJobFetcher{kvStorage: store, cacheDDLEvent: cache.addDDLEvent}
	require.True(t, fetcher.schemaRefreshEntry(&common.RawKVEntry{Key: schemaVersionKey(), Value: []byte("1"), OpType: common.OpTypePut, CRTs: allocated.Ver}))
	require.Empty(t, cache.fetchSortedDDLEventBeforeTS(allocated.Ver))
	value, err := json.Marshal(expected)
	require.NoError(t, err)
	require.True(t, fetcher.schemaRefreshEntry(&common.RawKVEntry{Key: getSnapshotMeta(store, committed.Ver).EncodeSchemaDiffKey(version), Value: value, OpType: common.OpTypePut, CRTs: committed.Ver}))
	events := cache.fetchSortedDDLEventBeforeTS(committed.Ver)
	require.Len(t, events, 1)
	require.Equal(t, committed.Ver, events[0].CommitTs)
	require.Equal(t, int64(100), events[0].Job.SchemaID)
	require.Equal(t, int64(200), events[0].Job.TableID)
}

func pitrTestKeyspaceID() uint32 {
	if kerneltype.IsNextGen() {
		return 1
	}
	return common.DefaultKeyspaceID
}
