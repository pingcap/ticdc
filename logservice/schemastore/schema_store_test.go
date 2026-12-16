// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package schemastore

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/golang/mock/gomock"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/logpuller"
	"github.com/pingcap/ticdc/logservice/schemastore/mock"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	cerror "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

func TestTableTriggerBoundPrecedesEventConstruction(t *testing.T) {
	for _, filtered := range []bool{false, true} {
		t.Run(map[bool]string{false: "full page", true: "filtered history"}[filtered], func(t *testing.T) {
			storage := newPersistentStorageForTest(t.TempDir(), nil)
			t.Cleanup(func() { require.NoError(t, storage.close()) })
			storage.tableTriggerDDLHistory = []uint64{90, 100, 110}
			for _, ts := range storage.tableTriggerDDLHistory {
				schema := "test"
				if ts == 90 && filtered {
					schema = "skip"
				}
				require.NoError(t, writePersistedDDLEvent(storage.db, &PersistedDDLEvent{
					Type: byte(model.ActionCreateSchema), SchemaID: int64(ts), SchemaName: schema,
					FinishedTs: ts, StartTs: ts - 1, Query: schema,
				}))
			}
			keyspace := &keyspaceSchemaStore{dataStorage: storage}
			keyspace.resolvedTs.Store(120)
			store := &schemaStore{keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{0: keyspace}}
			f := mock.NewMockFilter(gomock.NewController(t))
			f.EXPECT().ShouldDiscardDDL(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(schema, _ string, _ model.ActionType, _ *common.TableInfo) bool {
					return schema == "skip"
				}).AnyTimes()
			f.EXPECT().ShouldIgnoreSchema(gomock.Any()).Return(false).AnyTimes()
			buildFailure := cerror.ErrInvalidReplicaConfig.GenWithStackByArgs("DDL build failed")
			f.EXPECT().ShouldIgnoreDDL(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(_, _, _ string, _ model.ActionType, startTs uint64) (bool, error) {
					if startTs == 109 {
						return false, buildFailure
					}
					return false, nil
				}).AnyTimes()
			id := common.NewDispatcherID()
			events, resolved, err := store.FetchTableTriggerDDLEvents(common.DefaultKeyspace, id, f, nil, 80, 100, 1)
			require.NoError(t, err)
			require.Len(t, events, 1)
			expected := uint64(90)
			if filtered {
				expected = 100
			}
			require.Equal(t, expected, resolved, "a limited page only covers its final event")
			events, resolved, err = store.FetchTableTriggerDDLEvents(common.DefaultKeyspace, id, f, nil, 80, 100, 100)
			require.NoError(t, err)
			require.Equal(t, uint64(100), resolved)
			require.Equal(t, uint64(100), events[len(events)-1].FinishedTs)
			// Bringing the failing event inside the range must still report its error.
			for _, end := range []uint64{110, 0} {
				events, _, err = store.FetchTableTriggerDDLEvents(common.DefaultKeyspace, id, f, nil, 80, end, 100)
				require.ErrorIs(t, err, buildFailure)
				require.Empty(t, events)
			}
		})
	}
}

type trackingSubscriptionClient struct {
	nextID        atomic.Uint64
	mu            sync.Mutex
	subscriptions map[logpuller.SubscriptionID]struct{}
	priorities    map[logpuller.SubscriptionID]logpuller.ScanPriorityLevel
}

func newTrackingSubscriptionClient() *trackingSubscriptionClient {
	return &trackingSubscriptionClient{
		subscriptions: make(map[logpuller.SubscriptionID]struct{}),
		priorities:    make(map[logpuller.SubscriptionID]logpuller.ScanPriorityLevel),
	}
}

func (s *trackingSubscriptionClient) Name() string { return "trackingSubscriptionClient" }

func (s *trackingSubscriptionClient) Run(context.Context) error { return nil }

func (s *trackingSubscriptionClient) Close(context.Context) error { return nil }

func (s *trackingSubscriptionClient) AllocSubscriptionID() logpuller.SubscriptionID {
	return logpuller.SubscriptionID(s.nextID.Add(1))
}

func (s *trackingSubscriptionClient) Subscribe(
	subID logpuller.SubscriptionID,
	_ heartbeatpb.TableSpan,
	_ uint64,
	_ func([]common.RawKVEntry, func()) bool,
	_ func(uint64),
	_ int64,
	_ bool,
	priority logpuller.ScanPriorityLevel,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscriptions[subID] = struct{}{}
	s.priorities[subID] = priority
}

func (s *trackingSubscriptionClient) Unsubscribe(subID logpuller.SubscriptionID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.subscriptions, subID)
	delete(s.priorities, subID)
}

func (s *trackingSubscriptionClient) contains(subID logpuller.SubscriptionID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.subscriptions[subID]
	return ok
}

func (s *trackingSubscriptionClient) subscriptionPriorities() []logpuller.ScanPriorityLevel {
	s.mu.Lock()
	defer s.mu.Unlock()
	priorities := make([]logpuller.ScanPriorityLevel, 0, len(s.priorities))
	for _, priority := range s.priorities {
		priorities = append(priorities, priority)
	}
	return priorities
}

func TestSchemaStoreCloseCancelsKeyspaceInitialization(t *testing.T) {
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	store := &schemaStore{
		ctx:                    lifecycleCtx,
		cancel:                 lifecycleCancel,
		keyspaceSchemaStoreMap: make(map[uint32]*keyspaceSchemaStore),
		tombstoneKeyspaces:     make(map[uint32]struct{}),
	}
	initializationCtx, cancel := store.newInitializationContext(context.Background())
	defer cancel()

	// Registration holds this lock while loading the initial snapshot. Close
	// must cancel that work before waiting for the lock.
	store.keyspaceLocker.Lock()
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- store.Close(context.Background())
	}()
	select {
	case <-initializationCtx.Done():
		require.ErrorIs(t, initializationCtx.Err(), context.Canceled)
	case <-time.After(time.Second):
		store.keyspaceLocker.Unlock()
		require.FailNow(t, "keyspace initialization context was not canceled")
	}
	store.keyspaceLocker.Unlock()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		require.FailNow(t, "schema store did not close after registration finished")
	}
}

func TestSchemaStoreRejectsRegistrationAfterClose(t *testing.T) {
	const keyspaceID = uint32(42)
	keyspaceMeta := common.KeyspaceMeta{ID: keyspaceID, Name: "closed-keyspace"}
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	keyspaceCtx, keyspaceCancel := context.WithCancel(context.Background())
	store := &schemaStore{
		ctx:    lifecycleCtx,
		cancel: lifecycleCancel,
		keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{
			keyspaceID: {
				ctx:    keyspaceCtx,
				cancel: keyspaceCancel,
			},
		},
		tombstoneKeyspaces: make(map[uint32]struct{}),
	}

	require.NoError(t, store.Close(context.Background()))
	require.ErrorIs(t, store.RegisterKeyspace(context.Background(), keyspaceMeta), context.Canceled)
}

func idleCheckResponse(counts ...int64) *clientv3.TxnResponse {
	resp := &clientv3.TxnResponse{Succeeded: true}
	for _, count := range counts {
		resp.Responses = append(resp.Responses, &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: &etcdserverpb.RangeResponse{Count: count}},
		})
	}
	return resp
}

func TestPruneIdleKeyspacesBatchesAndLimitsReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		cli := etcd.NewMockClient(ctrl)
		cdcEtcd := etcd.NewMockCDCEtcdClient(ctrl)
		cdcEtcd.EXPECT().GetClusterID().Return("cluster").AnyTimes()
		cdcEtcd.EXPECT().GetEtcdClient().Return(cli).AnyTimes()
		store := &schemaStore{
			ctx:                    t.Context(),
			etcdCli:                cdcEtcd,
			keyspaceSchemaStoreMap: make(map[uint32]*keyspaceSchemaStore),
		}
		const total = schemaStoreIdleCheckBatchSize*2 + 3
		remaining := make(map[string]bool)
		for i := range total {
			meta := common.KeyspaceMeta{ID: uint32(i), Name: fmt.Sprintf("ks%d", i)}
			store.keyspaceSchemaStoreMap[meta.ID] = &keyspaceSchemaStore{
				ctx: t.Context(), gcKeeper: &schemaStoreGCKeeper{keyspaceMeta: meta},
			}
			remaining[etcd.GetEtcdKeyChangeFeedList("cluster", meta.Name)+"/"] = true
		}
		var rechecked []string
		cli.EXPECT().Txn(gomock.Any(), nil, gomock.Any(), nil).Times(3).DoAndReturn(
			func(_ context.Context, _ []clientv3.Cmp, ops, _ []clientv3.Op) (*clientv3.TxnResponse, error) {
				require.Len(t, ops, min(len(remaining), schemaStoreIdleCheckBatchSize))
				counts := make([]int64, len(ops))
				for i, op := range ops {
					prefix := string(op.KeyBytes())
					require.True(t, remaining[prefix])
					delete(remaining, prefix)
					require.True(t, op.IsGet() && op.IsCountOnly())
					require.True(t, op.IsSerializable())
					require.Equal(t, clientv3.GetPrefixRangeEnd(prefix), string(op.RangeBytes()))
					counts[i] = 1
				}
				if len(remaining) == 0 {
					counts[0], counts[2] = 0, 0
					rechecked = []string{string(ops[0].KeyBytes()), string(ops[2].KeyBytes())}
				}
				return idleCheckResponse(counts...), nil
			})
		// The second read observes newly created feeds and prevents retirement.
		cli.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Times(2).DoAndReturn(
			func(_ context.Context, prefix string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
				require.False(t, clientv3.OpGet(prefix, opts...).IsSerializable())
				require.Equal(t, rechecked[0], prefix)
				rechecked = rechecked[1:]
				return &clientv3.GetResponse{Count: 1}, nil
			})
		start := time.Now()
		for i := range 3 {
			store.pruneIdleKeyspaces(t.Context())
			require.Len(t, remaining, max(0, total-(i+1)*schemaStoreIdleCheckBatchSize))
		}
		require.Empty(t, rechecked)
		require.GreaterOrEqual(t, time.Since(start), schemaStoreIdleCheckInterval/schemaStoreIdleCheckBatchSize)
		require.Len(t, store.keyspaceSchemaStoreMap, total)
	})
}

func TestPruneIdleKeyspaces(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("classic uses a shared schema store for the default keyspace")
	}
	originalConfig := config.GetGlobalServerConfig()
	cfg := originalConfig.Clone()
	cfg.EnableLegacySafePoint = true
	config.StoreGlobalServerConfig(cfg)
	t.Cleanup(func() { config.StoreGlobalServerConfig(originalConfig) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	keyspaceCtx, cancelKeyspace := context.WithCancel(ctx)
	defer cancelKeyspace()
	meta := common.KeyspaceMeta{ID: 42, Name: "keyspace42"}
	pdCli, gcState := newMockGCServiceClientForSchemaStoreGC(t)
	keeper := newSchemaStoreGCKeeper(pdCli, meta)
	require.NoError(t, keeper.initialize(ctx, 100))
	subClient := newTrackingSubscriptionClient()
	fetcher := newDDLJobFetcher(keyspaceCtx, subClient, nil, meta.ID, nil, nil)
	subID := subClient.AllocSubscriptionID()
	subClient.Subscribe(subID, heartbeatpb.TableSpan{}, 0, nil, nil, 0, false, logpuller.ScanPriorityLow)
	fetcher.resolvedTsTracker.resolvedTsItemMap[subID] = &resolvedTsItem{}
	keyspaceStore := &keyspaceSchemaStore{
		ctx: keyspaceCtx, cancel: cancelKeyspace, ddlJobFetcher: fetcher, gcKeeper: keeper,
	}

	mockCtrl := gomock.NewController(t)
	etcdCli := etcd.NewMockClient(mockCtrl)
	cdcEtcd := etcd.NewMockCDCEtcdClient(mockCtrl)
	cdcEtcd.EXPECT().GetClusterID().Return("test-cluster").AnyTimes()
	cdcEtcd.EXPECT().GetEtcdClient().Return(etcdCli).AnyTimes()
	prefix := etcd.GetEtcdKeyChangeFeedList("test-cluster", meta.Name) + "/"
	lookup := func(count int64, err error) *gomock.Call {
		return etcdCli.EXPECT().Txn(gomock.Any(), nil, gomock.Any(), nil).
			Return(idleCheckResponse(count), err)
	}
	recheck := func(count int64, err error) *gomock.Call {
		return etcdCli.EXPECT().Get(gomock.Any(), prefix, gomock.Any(), gomock.Any()).
			Return(&clientv3.GetResponse{Count: count}, err)
	}
	store := &schemaStore{
		ctx: ctx, cancel: cancel, etcdCli: cdcEtcd,
		keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{meta.ID: keyspaceStore},
	}

	lookup(1, nil)
	store.pruneIdleKeyspaces(ctx)
	lookup(0, context.DeadlineExceeded)
	store.pruneIdleKeyspaces(ctx)
	// A create holds the store before its metadata is visible, even without tables.
	releaseCreate, err := store.AcquireKeyspace(ctx, meta)
	require.NoError(t, err)
	store.pruneIdleKeyspaces(ctx)
	require.NoError(t, keyspaceCtx.Err())
	require.Contains(t, gcState.legacyServiceSafePoint, keeper.serviceID())
	releaseCreate()
	lookup(1, nil)
	store.pruneIdleKeyspaces(ctx)
	keyspaceStore.dataStorage = &persistentStorage{
		tableInfoStoreMap: map[int64]*versionedTableInfoStore{1: newEmptyVersionedTableInfoStore(1)},
	}
	store.pruneIdleKeyspaces(ctx)
	keyspaceStore.dataStorage = nil

	// A caller can acquire the store while the first metadata read is in flight.
	lookup(0, nil).Do(func(context.Context, []clientv3.Cmp, []clientv3.Op, []clientv3.Op) {
		releaseCreate, err = store.AcquireKeyspace(ctx, meta)
		require.NoError(t, err)
	})
	store.pruneIdleKeyspaces(ctx)
	releaseCreate() // A failed create leaves no metadata and must allow later retirement.
	// Another changefeed is created between selecting and rechecking the candidate.
	gomock.InOrder(lookup(0, nil), recheck(0, context.DeadlineExceeded))
	store.pruneIdleKeyspaces(ctx)
	gomock.InOrder(lookup(0, nil), recheck(1, nil))
	store.pruneIdleKeyspaces(ctx)
	require.NoError(t, keyspaceCtx.Err())
	require.True(t, subClient.contains(subID))
	require.Contains(t, gcState.legacyServiceSafePoint, keeper.serviceID())

	deleteKeeper := pdCli.DeleteServiceSafePointV2Func
	keyspaceStore.dataStorage = newPersistentStorageForTest(t.TempDir(), nil)
	keyspaceStore.unsortedCache = newDDLCache()
	pdCli.DeleteServiceSafePointV2Func = func(context.Context, uint32, string) (uint64, error) {
		return 0, context.Canceled
	}
	gomock.InOrder(lookup(0, nil), recheck(0, nil))
	store.pruneIdleKeyspaces(ctx)
	require.ErrorIs(t, keyspaceCtx.Err(), context.Canceled)
	require.False(t, subClient.contains(subID))
	require.Contains(t, gcState.legacyServiceSafePoint, keeper.serviceID())
	pending := store.keyspaceSchemaStoreMap[meta.ID]
	require.NotSame(t, keyspaceStore, pending)
	require.Same(t, keeper, pending.gcKeeper)
	require.False(t, pending.acquire())
	require.Nil(t, pending.dataStorage)
	require.Nil(t, pending.unsortedCache)
	require.Nil(t, pending.ddlJobFetcher)
	require.Len(t, store.pendingKeeperDeletes, 1)
	require.Same(t, pending, store.pendingKeeperDeletes[0])

	pdCli.DeleteServiceSafePointV2Func = deleteKeeper
	store.pruneIdleKeyspaces(ctx)
	require.NotContains(t, gcState.legacyServiceSafePoint, keeper.serviceID())
	require.NotContains(t, store.keyspaceSchemaStoreMap, meta.ID)
	require.Empty(t, store.pendingKeeperDeletes)
	require.NotContains(t, store.tombstoneKeyspaces, meta.ID)
}

func TestIdleKeeperDeletionBudget(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("classic uses a shared schema store for the default keyspace")
	}
	original := config.GetGlobalServerConfig()
	cfg := original.Clone()
	cfg.EnableLegacySafePoint = true
	config.StoreGlobalServerConfig(cfg)
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	synctest.Test(t, func(t *testing.T) {
		pdCli, _ := newMockGCServiceClientForSchemaStoreGC(t)
		store := &schemaStore{ctx: t.Context(), keyspaceSchemaStoreMap: make(map[uint32]*keyspaceSchemaStore)}
		closed, cancel := context.WithCancel(t.Context())
		cancel()
		const total = schemaStoreIdleCheckBatchSize + 1
		for id := range uint32(total) {
			pending := &keyspaceSchemaStore{
				ctx: closed, gcKeeper: newSchemaStoreGCKeeper(pdCli, common.KeyspaceMeta{ID: id}),
			}
			store.keyspaceSchemaStoreMap[id] = pending
			store.pendingKeeperDeletes = append(store.pendingKeeperDeletes, pending)
		}

		var attempted []uint32
		pdCli.DeleteServiceSafePointV2Func = func(_ context.Context, id uint32, _ string) (uint64, error) {
			attempted = append(attempted, id)
			return 0, context.Canceled
		}
		store.pruneIdleKeyspaces(t.Context())
		require.Len(t, attempted, schemaStoreIdleCheckBatchSize)
		require.Len(t, store.pendingKeeperDeletes, total)

		// A slow RPC gets the remaining budget for the whole batch.
		attempted = nil
		pdCli.DeleteServiceSafePointV2Func = func(ctx context.Context, id uint32, _ string) (uint64, error) {
			attempted = append(attempted, id)
			<-ctx.Done()
			return 0, ctx.Err()
		}
		start := time.Now()
		done := make(chan struct{})
		go func() {
			defer close(done)
			store.pruneIdleKeyspaces(t.Context())
		}()
		synctest.Wait()
		// Registration must wait for the in-flight delete of the same ID.
		requestCtx, stop := context.WithCancel(t.Context())
		registered := make(chan error, 1)
		go func() {
			registered <- store.RegisterKeyspace(requestCtx, common.KeyspaceMeta{ID: total - 1})
		}()
		synctest.Wait()
		require.Empty(t, registered)
		stop()
		require.ErrorIs(t, <-registered, context.Canceled)
		<-done
		require.Equal(t, schemaStoreGCDeleteTimeout, time.Since(start))
		require.Equal(t, []uint32{total - 1}, attempted)

		// A new store has taken over the same service ID before the retry.
		replacement := &keyspaceSchemaStore{ctx: t.Context()}
		store.keyspaceSchemaStoreMap[0] = replacement
		attempted = nil
		pdCli.DeleteServiceSafePointV2Func = func(_ context.Context, id uint32, _ string) (uint64, error) {
			attempted = append(attempted, id)
			return 0, nil
		}
		store.deleteIdleKeepers(t.Context())
		store.deleteIdleKeepers(t.Context())
		require.Len(t, attempted, total-1)
		require.NotContains(t, attempted, uint32(0))
		require.Empty(t, store.pendingKeeperDeletes)
		require.Same(t, replacement, store.keyspaceSchemaStoreMap[0])
	})
}

func TestRetireIdleKeyspaceDoesNotBlockAnotherKeyspaceSchemaRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	idleCtx, cancelIdle := context.WithCancel(ctx)
	defer cancelIdle()
	idle := common.KeyspaceMeta{ID: 1, Name: "idle"}
	active := common.KeyspaceMeta{ID: 2, Name: "active"}
	idleStore := &keyspaceSchemaStore{
		ctx: idleCtx, cancel: cancelIdle, gcKeeper: &schemaStoreGCKeeper{keyspaceMeta: idle},
	}

	const tableID = 21
	tableInfo := common.WrapTableInfo("test", &model.TableInfo{ID: tableID, Name: ast.NewCIStr("items")})
	versions := newEmptyVersionedTableInfoStore(tableID)
	versions.addInitialTableInfo(tableInfo, 100)
	versions.setTableInfoInitialized()
	activeStore := &keyspaceSchemaStore{
		ctx:         ctx,
		dataStorage: &persistentStorage{tableInfoStoreMap: map[int64]*versionedTableInfoStore{tableID: versions}},
	}
	activeStore.resolvedTs.Store(100)

	mockCtrl := gomock.NewController(t)
	etcdCli := etcd.NewMockClient(mockCtrl)
	cdcEtcd := etcd.NewMockCDCEtcdClient(mockCtrl)
	cdcEtcd.EXPECT().GetClusterID().Return("test-cluster")
	cdcEtcd.EXPECT().GetEtcdClient().Return(etcdCli)
	started, release, retired := make(chan struct{}), make(chan struct{}), make(chan struct{})
	prefix := etcd.GetEtcdKeyChangeFeedList("test-cluster", idle.Name) + "/"
	etcdCli.EXPECT().Get(gomock.Any(), prefix, gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
			close(started)
			select {
			case <-release:
				return &clientv3.GetResponse{Count: 1}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	store := &schemaStore{
		ctx: ctx, cancel: cancel, etcdCli: cdcEtcd,
		keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{idle.ID: idleStore, active.ID: activeStore},
	}
	go func() {
		store.retireIdleKeyspace(ctx, idleStore)
		close(retired)
	}()
	defer func() {
		close(release)
		<-retired
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("retirement did not reach the metadata recheck")
	}

	type result struct {
		info *common.TableInfo
		err  error
	}
	read := make(chan result, 1)
	go func() {
		info, err := store.GetTableInfo(ctx, active, tableID, 100)
		read <- result{info: info, err: err}
	}()
	select {
	case res := <-read:
		require.NoError(t, res.err)
		require.Same(t, tableInfo, res.info)
	case <-time.After(time.Second):
		t.Fatal("metadata recheck blocked a schema read in another keyspace")
	}

	idleRequestCtx, cancelIdleRequest := context.WithCancel(ctx)
	cancelIdleRequest()
	require.ErrorIs(t, store.RegisterKeyspace(idleRequestCtx, idle), context.Canceled)
}

func TestRemoveTombstoneKeyspace(t *testing.T) {
	const keyspaceID = uint32(42)
	keyspaceMeta := common.KeyspaceMeta{ID: keyspaceID, Name: "tombstone-keyspace"}
	schemaStoreCtx, cancelSchemaStore := context.WithCancel(context.Background())
	defer cancelSchemaStore()
	keyspaceCtx, cancelKeyspace := context.WithCancel(schemaStoreCtx)
	storage := newPersistentStorageForTest(t.TempDir(), nil)
	require.NoError(t, storage.run())

	subClient := newTrackingSubscriptionClient()
	fetcher := newDDLJobFetcher(keyspaceCtx, subClient, nil, keyspaceID, nil, nil)
	subID := subClient.AllocSubscriptionID()
	subClient.Subscribe(
		subID,
		heartbeatpb.TableSpan{},
		0,
		nil,
		nil,
		0,
		false,
		logpuller.ScanPriorityLow,
	)
	fetcher.resolvedTsTracker.resolvedTsItemMap[subID] = &resolvedTsItem{}

	keyspaceStore := &keyspaceSchemaStore{
		ctx:           keyspaceCtx,
		cancel:        cancelKeyspace,
		ddlJobFetcher: fetcher,
		dataStorage:   storage,
		unsortedCache: newDDLCache(),
		notifyCh:      make(chan any, 1),
	}
	store := &schemaStore{
		ctx:                    schemaStoreCtx,
		cancel:                 cancelSchemaStore,
		keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{keyspaceID: keyspaceStore},
		tombstoneKeyspaces:     make(map[uint32]struct{}),
	}
	t.Cleanup(func() { require.NoError(t, keyspaceStore.close()) })

	// Hold one active user to verify teardown waits before closing storage.
	require.True(t, keyspaceStore.acquire())
	cleanupDone := make(chan struct{})
	go func() {
		store.removeTombstoneKeyspace(keyspaceMeta, keyspaceStore)
		close(cleanupDone)
	}()

	require.Eventually(t, func() bool {
		store.keyspaceLocker.RLock()
		defer store.keyspaceLocker.RUnlock()
		_, exists := store.keyspaceSchemaStoreMap[keyspaceID]
		_, tombstone := store.tombstoneKeyspaces[keyspaceID]
		return !exists && tombstone
	}, time.Second, 10*time.Millisecond)
	require.Error(t, store.RegisterKeyspace(context.Background(), keyspaceMeta))
	require.False(t, keyspaceStore.acquire())
	select {
	case <-cleanupDone:
		require.Fail(t, "teardown closed storage while a user was active")
	default:
	}

	keyspaceStore.release()
	require.Eventually(t, func() bool {
		select {
		case <-cleanupDone:
			return true
		default:
			return false
		}
	}, time.Second, 10*time.Millisecond)

	require.ErrorIs(t, keyspaceCtx.Err(), context.Canceled)
	require.False(t, subClient.contains(subID))
	var panicValue any
	func() {
		defer func() { panicValue = recover() }()
		_, _, _ = storage.db.Get([]byte("closed"))
	}()
	panicErr, ok := panicValue.(error)
	require.True(t, ok)
	require.ErrorIs(t, panicErr, pebble.ErrClosed)
}

type flakyEncryptionManagerForTest struct {
	failTimes  int
	failOnCall int
	calls      int
}

func (m *flakyEncryptionManagerForTest) EncryptData(ctx context.Context, keyspaceID uint32, data []byte) ([]byte, error) {
	m.calls++
	if m.calls <= m.failTimes || m.calls == m.failOnCall {
		return nil, cerror.New("inject encryption failure")
	}
	return data, nil
}

func (m *flakyEncryptionManagerForTest) DecryptData(ctx context.Context, keyspaceID uint32, encryptedData []byte) ([]byte, error) {
	return encryptedData, nil
}

type prefixEncryptionManagerForTest struct{}

var encryptedPrefixForTest = []byte("enc:")

func (m *prefixEncryptionManagerForTest) EncryptData(ctx context.Context, keyspaceID uint32, data []byte) ([]byte, error) {
	encrypted := make([]byte, 0, len(encryptedPrefixForTest)+len(data))
	encrypted = append(encrypted, encryptedPrefixForTest...)
	encrypted = append(encrypted, data...)
	return encrypted, nil
}

func (m *prefixEncryptionManagerForTest) DecryptData(ctx context.Context, keyspaceID uint32, encryptedData []byte) ([]byte, error) {
	if len(encryptedData) < len(encryptedPrefixForTest) {
		return nil, cerror.New("encrypted data too short")
	}
	if string(encryptedData[:len(encryptedPrefixForTest)]) != string(encryptedPrefixForTest) {
		return nil, cerror.New("invalid encrypted prefix")
	}
	plaintext := make([]byte, len(encryptedData)-len(encryptedPrefixForTest))
	copy(plaintext, encryptedData[len(encryptedPrefixForTest):])
	return plaintext, nil
}

func TestIgnoreDDLByCommitTs(t *testing.T) {
	// 1. Setup a mock SchemaStore.
	// We don't need a real puller or kv storage for this test.
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)

	dir := t.TempDir()
	// Use newPersistentStorageForTest to bypass the dependency on PD for getting gc safe point.
	pstorage := newPersistentStorageForTest(dir, nil)
	defer func() {
		err := pstorage.close()
		require.NoError(t, err)
	}()

	store := &keyspaceSchemaStore{
		pdClock:       mockPDClock,
		unsortedCache: newDDLCache(),
		dataStorage:   pstorage,
		notifyCh:      make(chan any, 1),
	}
	store.resolvedTs.Store(pstorage.gcTs)
	store.pendingResolvedTs.Store(pstorage.gcTs)

	// 2. Set the config to ignore a specific commit ts.
	ignoreCommitTs := uint64(1020)

	originalConfig := config.GetGlobalServerConfig()
	cfg := originalConfig.Clone()
	cfg.Debug.SchemaStore.IgnoreDDLCommitTs = []uint64{ignoreCommitTs}
	config.StoreGlobalServerConfig(cfg)
	defer config.StoreGlobalServerConfig(originalConfig)

	// 3. Prepare DDL jobs.
	ddlJobs := []DDLJobWithCommitTs{
		{
			Job:      buildCreateSchemaJobForTest(100, "test", 1000),
			CommitTs: 1000,
		},
		{
			Job:      buildCreateTableJobForTest(100, 200, "t1", 1010),
			CommitTs: 1010,
		},
		{ // This DDL should be ignored.
			Job:      buildCreateTableJobForTest(100, 201, "t2", 1020),
			CommitTs: ignoreCommitTs,
		},
		{
			Job:      buildCreateTableJobForTest(100, 202, "t3", 1030),
			CommitTs: 1030,
		},
	}
	// set SchemaVersion to an non empty value to avoid it is filtered by SchemaStore
	for _, ddl := range ddlJobs {
		ddl.Job.BinlogInfo.SchemaVersion = 100
	}

	// 4. Feed DDL jobs and advance resolved ts.
	for _, ddl := range ddlJobs {
		store.writeDDLEvent(ddl)
	}
	store.advancePendingResolvedTs(1030)
	store.tryUpdateResolvedTs()

	// 5. Verify the result.
	// Wait for the resolved ts to be advanced.
	require.Eventually(t, func() bool {
		return store.resolvedTs.Load() >= 1030
	}, 5*time.Second, 10*time.Millisecond)

	tables, err := pstorage.getAllPhysicalTables(1030, nil, nil)
	require.NoError(t, err)

	// Only table t1 and t3 should exist. t2 should be ignored.
	require.Len(t, tables, 2)
	tableNames := make(map[string]struct{})
	for _, tbl := range tables {
		log.Info("found table", zap.String("name", tbl.TableName))
		tableNames[tbl.TableName] = struct{}{}
	}
	require.Contains(t, tableNames, "t1")
	require.Contains(t, tableNames, "t3")
	require.NotContains(t, tableNames, "t2")
}

func TestRenameTableFromSystemSchema(t *testing.T) {
	for _, tc := range []struct {
		name        string
		version     model.JobVersion
		query       string
		partitioned bool
		multiple    bool
	}{
		{name: "single table v1", version: model.JobVersion1, query: "RENAME TABLE mysql.a TO test.a"},
		{name: "single table v2", version: model.JobVersion2, query: "RENAME TABLE mysql.a TO test.a"},
		{name: "unqualified source", version: model.JobVersion2, query: "RENAME TABLE a TO test.a"},
		{name: "partitioned table", version: model.JobVersion2, query: "RENAME TABLE mysql.a TO test.a", partitioned: true},
		{name: "multiple tables", version: model.JobVersion2, query: "RENAME TABLE mysql.a TO test.a, test.b TO test.c", multiple: true},
		{name: "multiple partitioned tables", version: model.JobVersion2, query: "RENAME TABLE mysql.a TO test.a, test.b TO test.c", multiple: true, partitioned: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			pstorage := newPersistentStorageForTest(dir, []mockDBInfo{{
				dbInfo: &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")},
				tables: []*model.TableInfo{newEligibleTableInfoForTest(102, "b")},
			}})
			t.Cleanup(func() { require.NoError(t, pstorage.close()) })
			store := &keyspaceSchemaStore{
				pdClock:       pdutil.NewClock4Test(),
				unsortedCache: newDDLCache(),
				dataStorage:   pstorage,
				notifyCh:      make(chan any, 1),
			}

			// System-table creation is filtered before it reaches persistent storage.
			createJob := buildCreateTableJobForTest(1, 101, "a", 1000)
			createJob.SchemaName = "mysql"
			createJob.BinlogInfo.SchemaVersion = 1
			store.writeDDLEvent(DDLJobWithCommitTs{Job: createJob, CommitTs: 1000})
			store.advancePendingResolvedTs(1000)
			store.tryUpdateResolvedTs()
			require.NotContains(t, pstorage.databaseMap, int64(1))
			require.NotContains(t, pstorage.tableMap, int64(101))

			job := buildRenameTableJobForTest(100, 101, "a", 1010, &model.InvolvingSchemaInfo{
				Database: "mysql",
				Table:    "a",
			})
			job.Version = tc.version
			job.FillArgs(&model.RenameTableArgs{
				OldSchemaID:   1,
				OldSchemaName: ast.NewCIStr("mysql"),
				NewTableName:  ast.NewCIStr("a"),
			})
			if tc.multiple {
				job = buildRenameTablesJobForTest(
					[]int64{1, 100}, []int64{100, 100}, []int64{101, 102},
					[]string{"mysql", "test"}, []string{"a", "b"}, []string{"a", "c"}, 1010)
			}
			physicalIDs := []int64{101}
			if tc.partitioned {
				physicalIDs = []int64{201, 202}
				tableInfo := newEligiblePartitionTableInfoForTest(101, "a", []model.PartitionDefinition{
					{ID: 201}, {ID: 202},
				})
				if tc.multiple {
					job.BinlogInfo.MultipleTableInfos[0] = tableInfo
				} else {
					job.BinlogInfo.TableInfo = tableInfo
				}
			}
			job.Query = tc.query
			job.SchemaName = "test"
			job.BinlogInfo.SchemaVersion = 2
			// Exercise the persisted argument format used by the DDL puller.
			encodedJob, err := job.Encode(true)
			require.NoError(t, err)
			job = &model.Job{}
			require.NoError(t, job.Decode(encodedJob))
			store.writeDDLEvent(DDLJobWithCommitTs{Job: job, CommitTs: 1010})
			store.advancePendingResolvedTs(1010)
			store.tryUpdateResolvedTs()
			require.Equal(t, uint64(1010), store.resolvedTs.Load())
			require.Equal(t, &BasicTableInfo{SchemaID: 100, Name: "a"}, pstorage.tableMap[101])
			require.True(t, pstorage.databaseMap[100].Tables[101])
			require.NotContains(t, pstorage.databaseMap, int64(1))
			if tc.multiple {
				require.Equal(t, "c", pstorage.tableMap[102].Name)
			}
			if tc.partitioned {
				require.Len(t, pstorage.partitionMap[101], 2)
			}

			// Only feeds selecting the new table receive the existing rename error.
			for _, tableFilter := range []filter.Filter{
				buildTableFilterByNameForTest("test", "a"),
				buildTableFilterByNameForTest("*", "*"),
			} {
				events, err := pstorage.fetchTableTriggerDDLEvents(tableFilter, nil, 1000, 0, 10)
				require.NoError(t, err)
				require.Len(t, events, 1)
				require.Contains(t, events[0].Err, "ErrSyncRenameTableFailed")
			}
			events, err := pstorage.fetchTableTriggerDDLEvents(buildTableFilterByNameForTest("other", "*"), nil, 1000, 0, 10)
			require.NoError(t, err)
			require.Empty(t, events)

			// Snapshot reconstruction and restart must also handle the missing old table.
			tables, err := pstorage.getAllPhysicalTables(1010, buildTableFilterByNameForTest("test", "a"), nil)
			require.NoError(t, err)
			var actualIDs []int64
			for _, table := range tables {
				require.Equal(t, "test", table.SchemaName)
				require.Equal(t, "a", table.TableName)
				actualIDs = append(actualIDs, table.TableID)
			}
			require.ElementsMatch(t, physicalIDs, actualIDs)
			expectedTables, expectedPartitions := pstorage.tableMap, pstorage.partitionMap
			require.NoError(t, pstorage.close())
			pstorage = loadPersistentStorageFromPathForTest(dir, 1011)
			require.Equal(t, expectedTables, pstorage.tableMap)
			require.Equal(t, expectedPartitions, pstorage.partitionMap)
			dropJob := buildDropTableJobForTest(100, 101, 1020)
			if tc.partitioned {
				dropJob = buildDropPartitionTableJobForTest(100, 101, "a", physicalIDs, 1020)
			}
			require.NoError(t, pstorage.handleDDLJob(dropJob))
			require.NotContains(t, pstorage.tableMap, int64(101))
			require.NotContains(t, pstorage.partitionMap, int64(101))
		})
	}
}

func TestTryUpdateResolvedTsRetryAfterDDLHandleFailure(t *testing.T) {
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)

	dir := t.TempDir()
	pstorage := newPersistentStorageForTest(dir, nil)
	defer func() {
		err := pstorage.close()
		require.NoError(t, err)
	}()
	pstorage.encryptionManager = &flakyEncryptionManagerForTest{failTimes: 1}

	store := &keyspaceSchemaStore{
		pdClock:       mockPDClock,
		unsortedCache: newDDLCache(),
		dataStorage:   pstorage,
		notifyCh:      make(chan any, 1),
	}
	store.resolvedTs.Store(pstorage.gcTs)
	store.pendingResolvedTs.Store(pstorage.gcTs)

	createSchema := buildCreateSchemaJobForTest(100, "test", 1000)
	createSchema.BinlogInfo.SchemaVersion = 1
	createTable := buildCreateTableJobForTest(100, 200, "t1", 1010)
	createTable.BinlogInfo.SchemaVersion = 2

	store.writeDDLEvent(DDLJobWithCommitTs{
		Job:      createSchema,
		CommitTs: 1000,
	})
	store.writeDDLEvent(DDLJobWithCommitTs{
		Job:      createTable,
		CommitTs: 1010,
	})
	store.advancePendingResolvedTs(1010)

	// First attempt fails when writing create schema; dedup watermarks should not advance.
	store.tryUpdateResolvedTs()
	require.Equal(t, int64(0), store.schemaVersion)
	require.Equal(t, uint64(0), store.finishedDDLTs)
	require.Equal(t, uint64(0), store.resolvedTs.Load())

	// Second attempt retries failed DDLs and succeeds.
	store.tryUpdateResolvedTs()
	require.Equal(t, int64(2), store.schemaVersion)
	require.Equal(t, uint64(1010), store.finishedDDLTs)
	require.Equal(t, uint64(1010), store.resolvedTs.Load())

	tables, err := pstorage.getAllPhysicalTables(1010, nil, nil)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, "t1", tables[0].TableName)
}

func TestTryUpdateResolvedTsDoesNotAdvancePastFailedDDLAtSameCommitTs(t *testing.T) {
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)

	pstorage := newPersistentStorageForTest(t.TempDir(), nil)
	defer func() {
		require.NoError(t, pstorage.close())
	}()
	pstorage.encryptionManager = &flakyEncryptionManagerForTest{failOnCall: 2}

	store := &keyspaceSchemaStore{
		pdClock:       mockPDClock,
		unsortedCache: newDDLCache(),
		dataStorage:   pstorage,
		notifyCh:      make(chan any, 1),
	}
	store.resolvedTs.Store(pstorage.gcTs)
	store.pendingResolvedTs.Store(pstorage.gcTs)

	const commitTs = uint64(1010)
	createSchema := buildCreateSchemaJobForTest(100, "test", 1000)
	createSchema.BinlogInfo.SchemaVersion = 1
	createTable := buildCreateTableJobForTest(100, 200, "t1", 1010)
	createTable.BinlogInfo.SchemaVersion = 2
	store.writeDDLEvent(DDLJobWithCommitTs{Job: createSchema, CommitTs: commitTs})
	store.writeDDLEvent(DDLJobWithCommitTs{Job: createTable, CommitTs: commitTs})
	store.advancePendingResolvedTs(commitTs)

	store.tryUpdateResolvedTs()
	require.Equal(t, int64(1), store.schemaVersion)
	require.Equal(t, uint64(1000), store.finishedDDLTs)
	require.Less(t, store.resolvedTs.Load(), commitTs)

	store.tryUpdateResolvedTs()
	require.Equal(t, int64(2), store.schemaVersion)
	require.Equal(t, uint64(1010), store.finishedDDLTs)
	require.Equal(t, commitTs, store.resolvedTs.Load())
}

func TestGetAllPhysicalTablesDecryptsEncryptedDDLEvents(t *testing.T) {
	dir := t.TempDir()
	pstorage := newPersistentStorageForTest(dir, nil)
	defer func() {
		err := pstorage.close()
		require.NoError(t, err)
	}()
	pstorage.encryptionManager = &prefixEncryptionManagerForTest{}

	createSchema := buildCreateSchemaJobForTest(100, "test", 1000)
	createSchema.BinlogInfo.SchemaVersion = 1
	createTable := buildCreateTableJobForTest(100, 200, "t1", 1010)
	createTable.BinlogInfo.SchemaVersion = 2

	err := pstorage.handleDDLJob(createSchema)
	require.NoError(t, err)
	err = pstorage.handleDDLJob(createTable)
	require.NoError(t, err)

	tables, err := pstorage.getAllPhysicalTables(1010, nil, nil)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, int64(200), tables[0].TableID)
	require.Equal(t, int64(100), tables[0].SchemaID)
	require.Equal(t, "t1", tables[0].TableName)
}

func TestRegisterTableDecryptsEncryptedDDLEvents(t *testing.T) {
	dir := t.TempDir()
	pstorage := newPersistentStorageForTest(dir, nil)
	defer func() {
		err := pstorage.close()
		require.NoError(t, err)
	}()
	pstorage.encryptionManager = &prefixEncryptionManagerForTest{}

	createSchema := buildCreateSchemaJobForTest(100, "test", 1000)
	createSchema.BinlogInfo.SchemaVersion = 1
	createTable := buildCreateTableJobForTest(100, 200, "t1", 1010)
	createTable.BinlogInfo.SchemaVersion = 2

	err := pstorage.handleDDLJob(createSchema)
	require.NoError(t, err)
	err = pstorage.handleDDLJob(createTable)
	require.NoError(t, err)

	err = pstorage.registerTable(200, 1010)
	require.NoError(t, err)

	tableInfo, err := pstorage.getTableInfo(200, 1010)
	require.NoError(t, err)
	require.NotNil(t, tableInfo)
}

func TestGetAllPhysicalTablesReturnsSnapshotLostByGCError(t *testing.T) {
	dir := t.TempDir()
	pstorage := newPersistentStorageForTest(dir, nil)
	defer func() {
		err := pstorage.close()
		require.NoError(t, err)
	}()

	pstorage.mu.Lock()
	pstorage.gcTs = 100
	pstorage.mu.Unlock()

	_, err := pstorage.getAllPhysicalTables(99, nil, nil)
	require.Error(t, err)
	require.True(t, cerror.ErrSnapshotLostByGC.Equal(err))
	require.Contains(t, err.Error(), "checkpoint-ts 99 is earlier than or equal to GC safepoint at 100")
	require.NotContains(t, err.Error(), "%!d")
}
