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

package logpuller

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/cdcpb"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/logpuller/regionlock"
	"github.com/pingcap/ticdc/logservice/txnutil"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/keyspace"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/security"
	"github.com/pingcap/ticdc/utils/dynstream"
	"github.com/pingcap/ticdc/utils/priorityqueue"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/store/mockstore/mockcopr"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type mockLockResolver struct {
	calls atomic.Int32
}

func (r *mockLockResolver) ResolveDataLocks(
	_ context.Context,
	_ uint32,
	_ uint64,
	_ uint64,
	_ []byte,
) ([]byte, error) {
	r.calls.Add(1)
	return nil, nil
}

func TestGenerateResolveLockTask(t *testing.T) {
	client := &subscriptionClient{
		resolveLockTaskCh:      make(chan resolveLockTask, 10),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
		memoryQuota:            newMemoryQuotaController(0, 0),
	}
	client.ctx, client.cancel = context.WithCancel(context.Background())
	rawSpan := heartbeatpb.TableSpan{
		TableID:  1,
		StartKey: []byte{'a'},
		EndKey:   []byte{'z'},
	}
	consumeKVEvents := func(_ []common.RawKVEntry, _ func()) bool { return false }
	advanceResolvedTs := func(ts uint64) {}
	client.upstream = &upstreamHandle{pdClock: pdutil.NewClock4Test()}
	client.spanRegistry = newSpanRegistry(nil, client.upstream.pdClock)
	span := newSubscribedSpan(
		client.ctx,
		client.resolveLockRateLimiter,
		client.resolveLockTaskCh,
		SubscriptionID(1),
		rawSpan,
		100,
		consumeKVEvents,
		advanceResolvedTs,
		0,
		false,
		client.upstream.pdClock,
		30*time.Minute,
	)
	client.spanRegistry.Add(span)

	// Lock a range, and then ResolveLock will trigger a task for it.
	res := span.rangeLock.LockRange(context.Background(), []byte{'b'}, []byte{'c'}, 1, 100)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res.Status)
	res.LockedRangeState.Initialized.Store(true)
	span.resolveStaleLocks(200)
	select {
	case task := <-client.resolveLockTaskCh:
		require.Equal(t, uint64(1), task.regionID)
		require.Equal(t, uint64(200), task.targetTs)
	case <-time.After(100 * time.Millisecond):
		require.True(t, false, "must get a resolve lock task")
	}

	// The same region should not be enqueued repeatedly within resolveLockMinInterval.
	span.resolveStaleLocks(200)
	select {
	case <-client.resolveLockTaskCh:
		require.True(t, false, "shouldn't get a duplicate resolve lock task")
	case <-time.After(100 * time.Millisecond):
	}

	worker := &regionRequestWorker{
		tracker: newRegionTracker(),
	}
	// Lock another range, no task will be triggered before initialized.
	res = span.rangeLock.LockRange(context.Background(), []byte{'c'}, []byte{'d'}, 2, 100)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res.Status)
	state := newRegionFeedState(regionInfo{lockedRangeState: res.LockedRangeState, subscribedSpan: span}, 1, worker, nil, nil)
	span.resolveStaleLocks(200)
	select {
	case <-client.resolveLockTaskCh:
		require.True(t, false, "shouldn't get a resolve lock task")
	case <-time.After(100 * time.Millisecond):
	}

	// Task will be triggered after initialized.
	state.setInitialized()
	span.resolveStaleLocks(200)
	select {
	case task := <-client.resolveLockTaskCh:
		require.Equal(t, uint64(2), task.regionID)
	case <-time.After(100 * time.Millisecond):
		require.True(t, false, "must get a resolve lock task")
	}
	span.resolveStaleLocks(200)
	select {
	case <-client.resolveLockTaskCh:
		require.True(t, false, "shouldn't get a duplicate resolve lock task")
	case <-time.After(100 * time.Millisecond):
	}
	require.Equal(t, 0, len(client.resolveLockTaskCh))

	close(client.resolveLockTaskCh)
}

func TestResolveLockTaskDeduplicatedAcrossSubscribedSpans(t *testing.T) {
	client := &subscriptionClient{
		resolveLockTaskCh:      make(chan resolveLockTask, 10),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
	}
	client.ctx, client.cancel = context.WithCancel(context.Background())
	defer client.cancel()

	consumeKVEvents := func(_ []common.RawKVEntry, _ func()) bool { return false }
	advanceResolvedTs := func(ts uint64) {}
	pdClock := pdutil.NewClock4Test()
	span1 := newSubscribedSpan(client.ctx, client.resolveLockRateLimiter, client.resolveLockTaskCh, SubscriptionID(1), heartbeatpb.TableSpan{
		TableID:  1,
		StartKey: []byte{'a'},
		EndKey:   []byte{'z'},
	}, 100, consumeKVEvents, advanceResolvedTs, 0, false, pdClock, 30*time.Minute)
	span2 := newSubscribedSpan(client.ctx, client.resolveLockRateLimiter, client.resolveLockTaskCh, SubscriptionID(2), heartbeatpb.TableSpan{
		TableID:  2,
		StartKey: []byte{'a'},
		EndKey:   []byte{'z'},
	}, 100, consumeKVEvents, advanceResolvedTs, 0, false, pdClock, 30*time.Minute)

	res := span1.rangeLock.LockRange(context.Background(), []byte{'b'}, []byte{'c'}, 1, 100)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res.Status)
	res.LockedRangeState.Initialized.Store(true)
	res = span2.rangeLock.LockRange(context.Background(), []byte{'b'}, []byte{'c'}, 1, 100)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res.Status)
	res.LockedRangeState.Initialized.Store(true)

	span1.resolveStaleLocks(200)
	select {
	case task := <-client.resolveLockTaskCh:
		require.Equal(t, uint64(1), task.regionID)
	case <-time.After(100 * time.Millisecond):
		require.True(t, false, "must get a resolve lock task")
	}

	span2.resolveStaleLocks(200)
	select {
	case <-client.resolveLockTaskCh:
		require.True(t, false, "shouldn't get a duplicate resolve lock task")
	case <-time.After(100 * time.Millisecond):
	}
}

// MockTiKV returns all region locks on ScanLock. Apply TiKV's start key and
// page limit to those real locks so the worker sees multiple live pages.
type pagedLockClient struct {
	tikv.Client
	starts []string
	liveTS uint64
}

func (c *pagedLockClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	if err == nil && req.Type == tikvrpc.CmdScanLock {
		scan := req.ScanLock()
		c.starts = append(c.starts, string(scan.StartKey))
		page := resp.Resp.(*kvrpcpb.ScanLockResponse)
		i, _ := slices.BinarySearchFunc(page.Locks, scan.StartKey, func(lock *kvrpcpb.LockInfo, key []byte) int {
			return bytes.Compare(lock.Key, key)
		})
		page.Locks = page.Locks[i:min(i+int(scan.Limit), len(page.Locks))]
		// MockTiKV also omits LockTtl and LockType on ScanLock.
		for _, lock := range page.Locks {
			lock.LockTtl = 1
			if lock.LockVersion == c.liveTS {
				lock.LockTtl = 60000
				lock.LockType = kvrpcpb.Op_Lock
			}
		}
	}
	return resp, err
}

func TestRepairYieldsLivePagesToOtherRegions(t *testing.T) {
	var regions []uint64
	rpc := &pagedLockClient{}
	store, err := mockstore.NewMockStore(
		mockstore.WithStoreType(mockstore.MockTiKV),
		mockstore.WithClusterInspector(func(c testutils.Cluster) { _, regions, _ = mockstore.BootstrapWithMultiRegions(c, []byte("m")) }),
		mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
			rpc.Client = c
			return rpc
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := store.(tikv.Storage)
	bo := tikv.NewGcResolveLockMaxBackoffer(ctx)
	send := func(region uint64, req *tikvrpc.Request) *tikvrpc.Response {
		loc, err := s.GetRegionCache().LocateRegionByID(bo, region)
		require.NoError(t, err)
		resp, err := s.SendReq(bo, req, loc.Region, tikv.ReadTimeoutMedium)
		require.NoError(t, err)
		return resp
	}
	liveTS, err := s.CurrentTimestamp(oracle.GlobalTxnScope)
	require.NoError(t, err)
	prewrite := func(region, ts, ttl uint64, mutations []*kvrpcpb.Mutation) {
		resp := send(region, tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
			Mutations: mutations, PrimaryLock: mutations[0].Key, StartVersion: ts, LockTtl: ttl,
		}))
		require.Empty(t, resp.Resp.(*kvrpcpb.PrewriteResponse).Errors)
	}
	// Place 2,048 live non-data locks ahead of the expired Op_Put lock in
	// regions[0] so ResolveDataLocks scans across multiple pages while yielding
	// between turns to regions[1].
	var nonData []*kvrpcpb.Mutation
	for i := range 2048 {
		nonData = append(nonData, &kvrpcpb.Mutation{Key: []byte(fmt.Sprintf("a%04d", i)), Op: kvrpcpb.Op_Lock})
	}
	rpc.liveTS = liveTS
	prewrite(regions[0], liveTS, 60000, nonData)
	prewrite(regions[0], 10, 1, []*kvrpcpb.Mutation{{Key: []byte("b"), Op: kvrpcpb.Op_Put, Value: []byte("v")}})
	prewrite(regions[1], 20, 1, []*kvrpcpb.Mutation{{Key: []byte("n"), Op: kvrpcpb.Op_Put, Value: []byte("v")}})

	manager := keyspace.NewMockManager(gomock.NewController(t))
	manager.EXPECT().GetKeyspaceByID(gomock.Any(), uint32(1)).Return(&keyspacepb.KeyspaceMeta{Name: "test"}, nil).AnyTimes()
	manager.EXPECT().GetStorage(gomock.Any(), "test").Return(store, nil).AnyTimes()
	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	defer appcontext.SetService(appcontext.KeyspaceManager, previous)
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)
	client := &subscriptionClient{
		lockResolver:           txnutil.NewDataLockResolver(),
		resolveLockTaskCh:      make(chan resolveLockTask, 2),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
	}
	for _, region := range regions {
		state := &regionlock.LockedRangeState{}
		state.Initialized.Store(true)
		require.True(t, client.resolveLockRateLimiter.trySchedule(resolveLockKey{1, region}, time.Now()))
		client.resolveLockTaskCh <- resolveLockTask{keyspaceID: 1, regionID: region, targetTs: liveTS, state: state}
	}
	success := testutil.ToFloat64(metricResolveLockSuccessCounter)
	done := make(chan error, 1)
	go func() { done <- client.handleResolveLockTasks(ctx) }()
	defer func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	}()
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(metricResolveLockSuccessCounter) == success+2
	}, 5*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"", "m", "a1023\x00", "a2047\x00"}, rpc.starts)
	// Both expired primaries are gone and all non-data locks remain.
	want := []int{len(nonData), 0}
	for i, region := range regions {
		resp := send(region, tikvrpc.NewRequest(tikvrpc.CmdScanLock, &kvrpcpb.ScanLockRequest{MaxVersion: liveTS, Limit: 3000}))
		require.Len(t, resp.Resp.(*kvrpcpb.ScanLockResponse).Locks, want[i])
	}
}

type funcLockResolver func(ctx context.Context, keyspaceID uint32, regionID uint64, targetTs uint64, startKey []byte) ([]byte, error)

func (f funcLockResolver) ResolveDataLocks(
	ctx context.Context,
	keyspaceID uint32,
	regionID uint64,
	targetTs uint64,
	startKey []byte,
) ([]byte, error) {
	return f(ctx, keyspaceID, regionID, targetTs, startKey)
}

func TestHandleResolveLockTasksBoundsReadyQueue(t *testing.T) {
	for _, chCap := range []int{1, 2} {
		t.Run(fmt.Sprintf("cap=%d", chCap), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			const totalRegions = 6
			state := &regionlock.LockedRangeState{}
			state.Initialized.Store(true)

			var (
				client      *subscriptionClient
				nextRegion  = uint64(1)
				enqueued    int
				completed   int
				maxInFlight int
				seen        = make(map[uint64]int)
				order       []uint64
			)
			enqueue := func() {
				for nextRegion <= totalRegions {
					task := resolveLockTask{
						keyspaceID: 1,
						regionID:   nextRegion,
						targetTs:   100,
						state:      state,
					}
					select {
					case client.resolveLockTaskCh <- task:
						require.True(t, client.resolveLockRateLimiter.trySchedule(
							resolveLockKey{keyspaceID: 1, regionID: nextRegion},
							time.Now(),
						))
						nextRegion++
						enqueued++
					default:
						return
					}
				}
			}

			client = &subscriptionClient{
				resolveLockTaskCh:      make(chan resolveLockTask, chCap),
				resolveLockRateLimiter: newResolveLockRateLimiter(),
				lockResolver: funcLockResolver(func(_ context.Context, _ uint32, regionID uint64, _ uint64, _ []byte) ([]byte, error) {
					enqueue()
					inFlight := enqueued - len(client.resolveLockTaskCh) - completed
					maxInFlight = max(maxInFlight, inFlight)
					order = append(order, regionID)

					seen[regionID]++
					pages := 3
					if regionID%2 == 0 {
						pages = 4
					}
					if seen[regionID] < pages {
						return []byte(fmt.Sprintf("k%d", seen[regionID])), nil
					}
					completed++
					if completed == totalRegions {
						cancel()
					}
					return nil, nil
				}),
			}
			enqueue()

			require.ErrorIs(t, client.handleResolveLockTasks(ctx), context.Canceled)
			require.Equal(t, totalRegions, completed)
			require.LessOrEqual(t, maxInFlight, chCap)
			if chCap == 2 {
				// Region 2 runs before region 1's second page, and region 3 is admitted
				// ahead of region 2's final page as soon as region 1 finishes.
				require.Equal(t, []uint64{1, 2, 1, 2, 1, 2, 3, 2}, order[:8])
			}
		})
	}
}

func TestHandleResolveLockTasksMetrics(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	resolver := &mockLockResolver{}
	client := &subscriptionClient{
		lockResolver:           resolver,
		resolveLockTaskCh:      make(chan resolveLockTask, 4),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- client.handleResolveLockTasks(ctx)
	}()

	state := &regionlock.LockedRangeState{}
	state.Initialized.Store(true)
	state.ResolvedTs.Store(100)

	successBefore := testutil.ToFloat64(
		metricResolveLockSuccessCounter)

	key := resolveLockKey{keyspaceID: 1, regionID: 1}
	require.True(t, client.resolveLockRateLimiter.trySchedule(key, time.Now()))
	client.resolveLockTaskCh <- resolveLockTask{
		keyspaceID: 1,
		regionID:   1,
		targetTs:   200,
		state:      state,
	}
	require.Eventually(t, func() bool {
		return resolver.calls.Load() == 1 &&
			testutil.ToFloat64(metricResolveLockSuccessCounter) >= successBefore+1
	}, time.Second, 10*time.Millisecond)
	require.False(t, client.resolveLockRateLimiter.trySchedule(key, time.Now()))

	state.ResolvedTs.Store(300)
	key = resolveLockKey{keyspaceID: 1, regionID: 2}
	require.True(t, client.resolveLockRateLimiter.trySchedule(key, time.Now()))
	client.resolveLockTaskCh <- resolveLockTask{
		keyspaceID: 1,
		regionID:   2,
		targetTs:   400,
		state:      state,
	}
	require.Eventually(t, func() bool {
		return resolver.calls.Load() == 2
	}, time.Second, 10*time.Millisecond)

	cancel()
	select {
	case err := <-errCh:
		require.Equal(t, context.Canceled, errors.Cause(err))
	case <-time.After(time.Second):
		t.Fatal("resolve lock task handler did not exit")
	}
}

func TestResolveLockTaskDroppedWhenChannelFull(t *testing.T) {
	client := &subscriptionClient{
		resolveLockTaskCh:      make(chan resolveLockTask, 1),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
	}
	client.ctx, client.cancel = context.WithCancel(context.Background())
	defer client.cancel()

	rawSpan := heartbeatpb.TableSpan{
		TableID:  1,
		StartKey: []byte{'a'},
		EndKey:   []byte{'z'},
	}
	consumeKVEvents := func(_ []common.RawKVEntry, _ func()) bool { return false }
	advanceResolvedTs := func(ts uint64) {}
	span := newSubscribedSpan(
		client.ctx,
		client.resolveLockRateLimiter,
		client.resolveLockTaskCh,
		SubscriptionID(1),
		rawSpan,
		100,
		consumeKVEvents,
		advanceResolvedTs,
		0,
		false,
		pdutil.NewClock4Test(),
		30*time.Minute,
	)

	res := span.rangeLock.LockRange(context.Background(), []byte{'b'}, []byte{'c'}, 1, 100)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res.Status)
	res.LockedRangeState.Initialized.Store(true)

	// Fill the channel to simulate the resolver goroutine being blocked.
	client.resolveLockTaskCh <- resolveLockTask{}

	before := testutil.ToFloat64(subscriptionClientResolveLockTaskDropCounter)
	done := make(chan struct{})
	go func() {
		span.resolveStaleLocks(200)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("resolveStaleLocks should not block even if resolveLockTaskCh is full")
	}

	// No new task is added because the channel is still full.
	require.Equal(t, 1, len(client.resolveLockTaskCh))

	after := testutil.ToFloat64(subscriptionClientResolveLockTaskDropCounter)
	require.Equal(t, before+1, after)

	<-client.resolveLockTaskCh
	close(client.resolveLockTaskCh)
}

func TestStopTaskUsesSubscribedSpanFilterLoop(t *testing.T) {
	client := &subscriptionClient{
		resolveLockTaskCh:      make(chan resolveLockTask, 1),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
		memoryQuota:            newMemoryQuotaController(0, 0),
	}
	client.ctx, client.cancel = context.WithCancel(context.Background())
	defer client.cancel()

	rawSpan := heartbeatpb.TableSpan{
		TableID:  1,
		StartKey: []byte{'a'},
		EndKey:   []byte{'z'},
	}
	consumeKVEvents := func(_ []common.RawKVEntry, _ func()) bool { return false }
	advanceResolvedTs := func(ts uint64) {}
	span := newSubscribedSpan(
		client.ctx,
		client.resolveLockRateLimiter,
		client.resolveLockTaskCh,
		SubscriptionID(1),
		rawSpan,
		100,
		consumeKVEvents,
		advanceResolvedTs,
		0,
		true,
		pdutil.NewClock4Test(),
		30*time.Minute,
	)

	res := span.rangeLock.LockRange(context.Background(), rawSpan.StartKey, rawSpan.EndKey, 1, 1)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res.Status)
	const storeAddr = "store-1"
	worker := &regionRequestWorker{storeAddr: storeAddr, controlQueue: newControlQueue()}
	store := &regionRequestStore{workers: []*regionRequestWorker{worker}}
	client.regionScheduler = &regionRequestScheduler{}
	client.regionScheduler.stores.Store(storeAddr, store)

	client.setTableStopped(span)

	req, ok := worker.controlQueue.tryPop()
	require.True(t, ok)
	require.Equal(t, SubscriptionID(1), req.subID)
	require.True(t, req.filterLoop)
}

func TestStaleRegionRetryWithFullQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, group := newSplitSubscriptionForTest(t, nil, nil)
		defer client.cancel()
		sub := group.parent
		locked := sub.rangeLock.LockRange(client.ctx, []byte("m"), []byte("t"), 2, 10)
		require.Equal(t, regionlock.LockRangeStatusSuccess, locked.Status)
		region := newRegionInfo(tikv.NewRegionVerID(1, 1, 9), sub.span, nil, sub, false)

		// The worker must return before the consumer makes room for its retry.
		client.rangeTaskCh = make(chan rangeTask, 1)
		client.rangeTaskCh <- rangeTask{}
		done := make(chan struct{})
		go func() {
			client.scheduleRegionRequest(client.ctx, region)
			close(done)
		}()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal("stale Region blocked on the full range task queue")
		}

		// Keep the queue full until both retries are due. Neither gap may be lost.
		time.Sleep(regionRecoveryBaseDelay)
		synctest.Wait()
		<-client.rangeTaskCh
		var gaps []heartbeatpb.TableSpan
		for range 2 {
			synctest.Wait()
			require.Len(t, client.rangeTaskCh, 1)
			retry := <-client.rangeTaskCh
			require.Same(t, sub, retry.subscribedSpan)
			gaps = append(gaps, retry.span)
		}
		require.ElementsMatch(t, []heartbeatpb.TableSpan{
			{StartKey: []byte("a"), EndKey: []byte("m")},
			{StartKey: []byte("t"), EndKey: []byte("z")},
		}, gaps)
	})
}

func TestStaleRegionRetryBounds(t *testing.T) {
	cache, cluster := newTwoRegionCache(t)
	cluster.Merge(11, 12)
	synctest.Test(t, func(t *testing.T) {
		client, group := newSplitSubscriptionForTest(t, nil, nil)
		defer client.cancel()
		client.upstream.regionCache = cache
		sub := group.parent
		// PD returns [a,z) after clipping to the subscription. Of its three
		// gaps [a,c), [e,q), [s,z), only [g,m) belongs to this task.
		left := sub.rangeLock.LockRange(client.ctx, []byte("c"), []byte("e"), 21, 10)
		right := sub.rangeLock.LockRange(client.ctx, []byte("q"), []byte("s"), 22, 10)
		require.Equal(t, regionlock.LockRangeStatusSuccess, left.Status)
		require.Equal(t, regionlock.LockRangeStatusSuccess, right.Status)
		task := rangeTask{
			span:           heartbeatpb.TableSpan{StartKey: []byte("g"), EndKey: []byte("m")},
			subscribedSpan: sub,
			filterLoop:     true,
			priority:       ScanPriorityHigh,
		}
		for range 2 {
			require.NoError(t, client.divideSpanAndScheduleRegionRequests(client.ctx, task))
		}
		require.Empty(t, client.rangeTaskCh)
		time.Sleep(2 * regionRecoveryBaseDelay)
		synctest.Wait()
		require.Len(t, client.rangeTaskCh, 1)
		retry := <-client.rangeTaskCh
		require.Equal(t, task, retry)

		// After the old locks drain, the retry must cover the entire merged Region.
		sub.rangeLock.UnlockRange([]byte("c"), []byte("e"), 21, 10)
		sub.rangeLock.UnlockRange([]byte("q"), []byte("s"), 22, 10)
		require.NoError(t, client.divideSpanAndScheduleRegionRequests(client.ctx, retry))
		require.Equal(t, 1, client.regionScheduler.taskQueue.Len())
		region := popRegionPriorityTask(t, client.regionScheduler.taskQueue).regionInfo
		require.Equal(t, sub.span.StartKey, region.span.StartKey)
		require.Equal(t, sub.span.EndKey, region.span.EndKey)
		require.Empty(t, sub.rangeLock.IterAll(nil).UnLockedRanges)
	})
}

func TestStaleRegionRetryPreservesOtherGaps(t *testing.T) {
	// Keep a pre-split view for the stale response to the middle task.
	stale, _ := newSingleRegionCache(t)
	current, cluster := newSingleRegionCache(t)
	for i, key := range []string{"c", "g", "m", "t"} {
		id := uint64(11 + i)
		cluster.SplitRaw(id, id+1, []byte(key), []uint64{id + 100}, id+100)
	}

	synctest.Test(t, func(t *testing.T) {
		client, group := newSplitSubscriptionForTest(t, nil, nil)
		defer client.cancel()
		sub := group.parent
		queue := client.regionScheduler.taskQueue
		schedule := func(cache *tikv.RegionCache, task rangeTask) {
			t.Helper()
			client.upstream.regionCache = cache
			require.NoError(t, client.divideSpanAndScheduleRegionRequests(client.ctx, task))
		}
		schedule(current, rangeTask{span: sub.span, subscribedSpan: sub, priority: ScanPriorityHigh})
		require.Equal(t, 5, queue.Len())
		require.Empty(t, sub.rangeLock.IterAll(nil).UnLockedRanges)

		// Fail alternating Regions, leaving [c,g) and [m,t) locked.
		const advancedTs = uint64(100)
		for range 5 {
			region := popRegionPriorityTask(t, queue).regionInfo
			switch string(region.span.StartKey) {
			case "a", "g", "t":
				err := &eventError{err: &cdcpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{}}}
				client.failureHandler.Report(newRegionErrorInfo(region, err))
			default:
				region.lockedRangeState.ResolvedTs.Store(advancedTs)
			}
		}
		require.Len(t, sub.rangeLock.IterAll(nil).UnLockedRanges, 3)
		failures := client.failureHandler.cache.popBatch(0)
		require.Len(t, failures, 3)
		for _, failure := range failures {
			require.NoError(t, client.failureHandler.handleError(client.ctx, failure))
		}
		time.Sleep(regionRecoveryBaseDelay)
		synctest.Wait()
		require.Len(t, client.rangeTaskCh, 3)
		tasks := make(map[string]rangeTask)
		for range 3 {
			task := <-client.rangeTaskCh
			tasks[string(task.span.StartKey)] = task
		}
		for start, end := range map[string]string{"a": "c", "g": "m", "t": "z"} {
			require.Equal(t, []byte(end), tasks[start].span.EndKey)
		}

		// The stale Region spans all three gaps. Only [g,m) needs a new task.
		schedule(stale, tasks["g"])
		time.Sleep(2 * regionRecoveryBaseDelay)
		synctest.Wait()
		require.Len(t, client.rangeTaskCh, 1)
		middle := <-client.rangeTaskCh
		require.Equal(t, tasks["g"], middle)

		resumeRange := func(task rangeTask) {
			t.Helper()
			schedule(current, task)
			require.Equal(t, 1, queue.Len())
			region := popRegionPriorityTask(t, queue).regionInfo
			require.Equal(t, task.span.StartKey, region.span.StartKey)
			require.Equal(t, task.span.EndKey, region.span.EndKey)
			region.lockedRangeState.ResolvedTs.Store(advancedTs)
		}
		// The original side tasks recover independently, but the middle gap
		// must still hold back the subscription's resolved timestamp.
		resumeRange(tasks["a"])
		resumeRange(tasks["t"])
		holes := sub.rangeLock.IterAll(nil).UnLockedRanges
		require.Len(t, holes, 1)
		require.Equal(t, middle.span.StartKey, holes[0].Span.StartKey)
		require.Equal(t, middle.span.EndKey, holes[0].Span.EndKey)
		require.Equal(t, sub.startTs, sub.rangeLock.ResolvedTs())

		resumeRange(middle)
		require.Empty(t, sub.rangeLock.IterAll(nil).UnLockedRanges)
		require.Equal(t, 5, sub.rangeLock.Len())
		require.Equal(t, advancedTs, sub.rangeLock.ResolvedTs())
	})
}

func TestRegionFailureHandlerQueuesCanceledError(t *testing.T) {
	client := &subscriptionClient{
		eventSink: &regionEventSink{ds: &mockDynamicStream{}},
	}
	client.spanRegistry = newSpanRegistry(nil, nil)
	client.failureHandler = newRegionFailureHandler(nil, client.onTableDrained, nil, nil)
	rawSpan := heartbeatpb.TableSpan{
		TableID:  1,
		StartKey: []byte("a"),
		EndKey:   []byte("z"),
	}
	span := &subscribedSpan{
		subID:     SubscriptionID(1),
		span:      rawSpan,
		rangeLock: regionlock.NewRangeLock(1, rawSpan.StartKey, rawSpan.EndKey, 100),
	}
	client.spanRegistry.Add(span)

	res1 := span.rangeLock.LockRange(context.Background(), []byte("a"), []byte("m"), 1, 1)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res1.Status)
	res2 := span.rangeLock.LockRange(context.Background(), []byte("m"), []byte("z"), 2, 1)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res2.Status)
	require.False(t, span.rangeLock.Stop())

	client.failureHandler.Report(newRegionErrorInfo(regionInfo{
		verID:            tikv.NewRegionVerID(1, 1, 1),
		span:             heartbeatpb.TableSpan{TableID: 1, StartKey: []byte("a"), EndKey: []byte("m")},
		subscribedSpan:   span,
		lockedRangeState: res1.LockedRangeState,
	}, &requestCancelledErr{}))

	require.Len(t, client.failureHandler.cache.cache, 1)
	require.Len(t, span.rangeLock.IterAll(nil).UnLockedRanges, 1)

	client.failureHandler.Report(newRegionErrorInfo(regionInfo{
		verID:            tikv.NewRegionVerID(2, 1, 1),
		span:             heartbeatpb.TableSpan{TableID: 1, StartKey: []byte("m"), EndKey: []byte("z")},
		subscribedSpan:   span,
		lockedRangeState: res2.LockedRangeState,
	}, &requestCancelledErr{}))

	require.Len(t, client.failureHandler.cache.cache, 1)
	require.Same(t, span, client.spanRegistry.Get(span.subID))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() {
		runDone <- client.failureHandler.Run(ctx)
	}()

	require.Eventually(t, func() bool {
		return client.spanRegistry.Get(span.subID) == nil
	}, time.Second, 10*time.Millisecond)
	cancel()
	select {
	case err := <-runDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("failure handler did not exit after context cancellation")
	}
}

type mockDynamicStream struct{}

func (s *mockDynamicStream) Start() {}

func (s *mockDynamicStream) Close() {}

func (s *mockDynamicStream) Push(_ SubscriptionID, _ regionEvent) {}

func (s *mockDynamicStream) Wake(_ SubscriptionID) {}

func (s *mockDynamicStream) Feedback() <-chan dynstream.Feedback[int, SubscriptionID, *subscribedSpan] {
	return nil
}

func (s *mockDynamicStream) AddPath(_ SubscriptionID, _ *subscribedSpan, _ ...dynstream.AreaSettings) error {
	return nil
}

func (s *mockDynamicStream) RemovePath(_ SubscriptionID) error {
	return nil
}

func (s *mockDynamicStream) Release(_ SubscriptionID) {}

func (s *mockDynamicStream) SetAreaSettings(_ int, _ dynstream.AreaSettings) {}

func (s *mockDynamicStream) GetMetrics() dynstream.Metrics[int, SubscriptionID] {
	return dynstream.Metrics[int, SubscriptionID]{}
}

func TestRegionEventSinkPushUnblocksOnClientClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	quota := newMemoryQuotaController(10, 8)
	span := &subscribedSpan{subID: 1}
	require.True(t, quota.AcquireEvent(ctx, span, 20))
	t.Cleanup(func() { quota.ReleaseEvent(20) })

	sink := &regionEventSink{
		ctx:         ctx,
		ds:          &mockDynamicStream{},
		memoryQuota: quota,
	}
	client := &subscriptionClient{eventSink: sink}
	client.regionScheduler = &regionRequestScheduler{
		taskQueue: priorityqueue.New[*regionPriorityTask](),
	}
	client.ctx = ctx
	client.cancel = cancel

	event := regionEvent{
		states: []*regionFeedState{{
			region: regionInfo{subscribedSpan: span},
		}},
		entries: &cdcpb.Event_Entries_{
			Entries: &cdcpb.Event_Entries{
				Entries: []*cdcpb.Event_Row{{
					Key:   []byte("key"),
					Value: []byte("value"),
				}},
			},
		},
	}
	done := make(chan struct{})
	go func() {
		sink.Push(SubscriptionID(1), event)
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("pushRegionEventToDS should block when event memory is exhausted")
	case <-time.After(100 * time.Millisecond):
	}

	require.NoError(t, client.Close(context.Background()))

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("pushRegionEventToDS should be unblocked by Close")
	}
}

func TestSubscriptionWithFailedTiKV(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)
	wg := &sync.WaitGroup{}

	eventsCh1 := make(chan *cdcpb.ChangeDataEvent, 10)
	eventsCh2 := make(chan *cdcpb.ChangeDataEvent, 10)
	srv1 := newMockChangeDataServer(eventsCh1)
	server1, addr1 := newMockService(ctx, t, srv1, wg)
	srv2 := newMockChangeDataServer(eventsCh2)
	server2, addr2 := newMockService(ctx, t, srv2, wg)

	rpcClient, cluster, pdClient, _ := testutils.NewMockTiKV("", mockcopr.NewCoprRPCHandler())

	pdClient = &mockPDClient{Client: pdClient, versionGen: defaultVersionGen}
	regionCache := tikv.NewRegionCache(pdClient)
	appcontext.SetService(appcontext.RegionCache, regionCache)
	pdClock := pdutil.NewClock4Test()
	kvStorage, err := tikv.NewTestTiKVStore(rpcClient, pdClient, nil, nil, 0)
	require.Nil(t, err)

	invalidStore := "localhost:1"
	cluster.AddStore(1, addr1)
	cluster.AddStore(2, addr2)
	cluster.AddStore(3, invalidStore)
	// bootstrap cluster with a region which leader is in invalid store.
	cluster.Bootstrap(11, []uint64{1, 2, 3}, []uint64{4, 5, 6}, 6)

	client := NewSubscriptionClient(
		pdClient,
		nil, // we don't need it in this unittest, so we can pass nil
		&security.Credential{},
	)

	defer func() {
		cancel()
		client.Close(ctx)
		_ = kvStorage.Close()
		regionCache.Close()
		pdClient.Close()
		srv1.wg.Wait()
		srv2.wg.Wait()
		server1.Stop()
		server2.Stop()
		wg.Wait()
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		err := client.Run(ctx)
		require.Equal(t, context.Canceled, errors.Cause(err))
	}()

	subID := client.AllocSubscriptionID()
	span := heartbeatpb.TableSpan{TableID: 1, StartKey: []byte("a"), EndKey: []byte("b")}
	consumeKVEvents := func(_ []common.RawKVEntry, _ func()) bool {
		// should not reach here
		require.True(t, false)
		return false
	}
	tsCh := make(chan uint64, 10)
	advanceResolvedTs := func(ts uint64) {
		select {
		case <-ctx.Done():
		case tsCh <- ts:
		}
	}
	client.Subscribe(
		subID,
		span,
		1,
		consumeKVEvents,
		advanceResolvedTs,
		0,
		false,
		ScanPriorityLow,
	)

	eventsCh1 <- mockInitializedEvent(11, uint64(subID))
	targetTs := oracle.GoTimeToTS(pdClock.CurrentTime())
	eventsCh1 <- mockTsEventBatch(11, targetTs, uint64(subID))
	// After trying to receive something from the invalid store,
	// it should auto switch to other stores and fetch events finally.
	select {
	case resolvedTs := <-tsCh:
		require.Equal(t, targetTs, resolvedTs)
	case <-time.After(30 * time.Second):
		require.True(t, false, "reconnection not succeed in 5 second")
	}

	// Stop server1 and the client needs to handle it.
	server1.Stop()

	eventsCh2 <- mockInitializedEvent(11, uint64(subID))
	targetTs = oracle.GoTimeToTS(pdClock.CurrentTime())
	eventsCh2 <- mockTsEvent(11, targetTs, uint64(subID))
	// After trying to receive something from a failed store,
	// it should auto switch to other stores and fetch events finally.
	select {
	case resolvedTs := <-tsCh:
		require.Equal(t, targetTs, resolvedTs)
	case <-time.After(30 * time.Second):
		require.True(t, false, "reconnection not succeed in 5 second")
	}
}

func TestSubscriptionRequestEventAndUnsubscribeFlow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)

	eventsCh := make(chan *cdcpb.ChangeDataEvent, 10)
	serverImpl := newMockChangeDataServer(eventsCh)
	serverWG := &sync.WaitGroup{}
	server, storeAddr := newMockService(ctx, t, serverImpl, serverWG)

	_, cluster, pdClient, _ := testutils.NewMockTiKV("", mockcopr.NewCoprRPCHandler())
	pdClient = &mockPDClient{Client: pdClient, versionGen: defaultVersionGen}
	regionCache := tikv.NewRegionCache(pdClient)
	appcontext.SetService(appcontext.RegionCache, regionCache)

	cluster.AddStore(1, storeAddr)
	cluster.Bootstrap(11, []uint64{1}, []uint64{2}, 2)

	client := NewSubscriptionClient(pdClient, nil, &security.Credential{})
	concreteClient := client.(*subscriptionClient)
	runDone := make(chan error, 1)
	go func() {
		runDone <- client.Run(ctx)
	}()

	defer func() {
		cancel()
		select {
		case err := <-runDone:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("subscription client did not stop")
		}
		require.NoError(t, concreteClient.Close(context.Background()))
		server.Stop()
		serverImpl.wg.Wait()
		serverWG.Wait()
		regionCache.Close()
		pdClient.Close()
	}()

	subID := client.AllocSubscriptionID()
	span := heartbeatpb.TableSpan{
		TableID:  1,
		StartKey: []byte("a"),
		EndKey:   []byte("b"),
	}
	kvCh := make(chan []common.RawKVEntry, 1)
	resolvedTsCh := make(chan uint64, 1)
	client.Subscribe(
		subID,
		span,
		1,
		func(events []common.RawKVEntry, _ func()) bool {
			kvCh <- append([]common.RawKVEntry(nil), events...)
			return false
		},
		func(ts uint64) { resolvedTsCh <- ts },
		0,
		true,
		ScanPriorityHigh,
	)

	var subscribeRequest *cdcpb.ChangeDataRequest
	select {
	case subscribeRequest = <-serverImpl.requestCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for change data request")
	}
	require.Equal(t, uint64(subID), subscribeRequest.RequestId)
	require.Equal(t, uint64(11), subscribeRequest.RegionId)
	require.Equal(t, uint64(1), subscribeRequest.CheckpointTs)
	require.Equal(t, span.StartKey, subscribeRequest.StartKey)
	require.Equal(t, span.EndKey, subscribeRequest.EndKey)
	require.Equal(t, kvrpcpb.ExtraOp_ReadOldValue, subscribeRequest.ExtraOp)
	require.Equal(t, cdcpb.ScanPriority_SCAN_PRIORITY_HIGH, subscribeRequest.ScanPriority)
	require.True(t, subscribeRequest.FilterLoop)
	require.NotNil(t, subscribeRequest.Header)
	require.Equal(t, pdClient.GetClusterID(ctx), subscribeRequest.Header.ClusterId)
	require.NotNil(t, subscribeRequest.RegionEpoch)

	eventsCh <- mockInitializedEvent(11, uint64(subID))
	eventsCh <- &cdcpb.ChangeDataEvent{Events: []*cdcpb.Event{{
		RegionId:  11,
		RequestId: uint64(subID),
		Event: &cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{{
			StartTs:  1,
			CommitTs: 2,
			Type:     cdcpb.Event_COMMITTED,
			OpType:   cdcpb.Event_Row_PUT,
			Key:      []byte("key"),
			Value:    []byte("value"),
			OldValue: []byte("old-value"),
		}}}},
	}}}

	select {
	case entries := <-kvCh:
		require.Len(t, entries, 1)
		require.Equal(t, common.OpTypePut, entries[0].OpType)
		require.Equal(t, uint64(1), entries[0].StartTs)
		require.Equal(t, uint64(2), entries[0].CRTs)
		require.Equal(t, uint64(11), entries[0].RegionID)
		require.Equal(t, []byte("key"), entries[0].Key)
		require.Equal(t, []byte("value"), entries[0].Value)
		require.Equal(t, []byte("old-value"), entries[0].OldValue)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a KV event")
	}

	const targetTs = uint64(3)
	eventsCh <- mockTsEventBatch(11, targetTs, uint64(subID))
	select {
	case resolvedTs := <-resolvedTsCh:
		require.Equal(t, targetTs, resolvedTs)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for resolved ts")
	}

	eventsCh <- &cdcpb.ChangeDataEvent{Events: []*cdcpb.Event{{
		RegionId:  11,
		RequestId: uint64(subID),
		Event: &cdcpb.Event_Error{Error: &cdcpb.Error{
			EpochNotMatch: &errorpb.EpochNotMatch{},
		}},
	}}}

	var retryRequest *cdcpb.ChangeDataRequest
	select {
	case retryRequest = <-serverImpl.requestCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for retry request after region error")
	}
	require.Equal(t, uint64(subID), retryRequest.RequestId)
	require.Equal(t, uint64(11), retryRequest.RegionId)
	require.Equal(t, targetTs, retryRequest.CheckpointTs)
	require.Nil(t, retryRequest.GetDeregister())

	client.Unsubscribe(subID)
	var deregisterRequest *cdcpb.ChangeDataRequest
	select {
	case deregisterRequest = <-serverImpl.requestCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for deregister request")
	}
	require.Equal(t, uint64(subID), deregisterRequest.RequestId)
	require.True(t, deregisterRequest.FilterLoop)
	require.NotNil(t, deregisterRequest.GetDeregister())

	require.Eventually(t, func() bool {
		return concreteClient.spanRegistry.Get(subID) == nil
	}, 5*time.Second, 10*time.Millisecond, "subscription path was not removed")
}

func TestGetResolvedTargetTs(t *testing.T) {
	client := &subscriptionClient{
		resolveLockTaskCh:      make(chan resolveLockTask, 10),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
	}
	client.ctx, client.cancel = context.WithCancel(context.Background())
	consumeKVEvents := func(_ []common.RawKVEntry, _ func()) bool { return false }
	advanceResolvedTs := func(ts uint64) {}

	span := newSubscribedSpan(client.ctx, client.resolveLockRateLimiter, client.resolveLockTaskCh, SubscriptionID(1), heartbeatpb.TableSpan{
		TableID:  1,
		StartKey: []byte{'a'},
		EndKey:   []byte{'z'},
	}, 100, consumeKVEvents, advanceResolvedTs, 0, false, pdutil.NewClock4Test(), 30*time.Minute)
	span.initialized.Store(true)

	// Simulate clock skew: local pdClock is 30s ahead of PD.
	// In the real scenario:
	//   - currentTs comes from pd.GetTS (PD time)
	//   - currentTime comes from pdClock.CurrentTime() (local clock, could be ahead)
	//   - resolvedTs is a TiKV/PD timestamp
	pdNow := time.Now()
	localClockNow := pdNow.Add(30 * time.Second) // local clock 30s ahead
	currentTs := oracle.GoTimeToTS(pdNow)

	// resolvedTime is 2 seconds ago in PD time, so:
	//   resolvedTime + resolveLockFence = pdNow - 2s + 4s = pdNow + 2s > pdNow
	//   => oracle.GoTimeToTS(resolvedTime + resolveLockFence) > currentTs
	// But currentTime (local) - resolvedTime = 32s > 4s (resolveLockFence), so the check passes
	resolvedTime := pdNow.Add(-2 * time.Second)
	resolvedTs := oracle.GoTimeToTS(resolvedTime)
	span.resolvedTs.Store(resolvedTs)
	span.resolvedTsUpdated.Store(pdNow.Add(-10 * time.Second).Unix())

	// Verify the setup: resolvedTime + resolveLockFence should exceed currentTs
	tsIfUncapped := oracle.GoTimeToTS(resolvedTime.Add(resolveLockFence))
	require.True(t, tsIfUncapped > currentTs,
		"setup: resolvedTime+resolveLockFence TS (%d) should exceed currentTs (%d)", tsIfUncapped, currentTs)

	// With the fix (min), targetTs should be capped at currentTs
	targetTs := getResolvedTargetTs(span, localClockNow, currentTs)
	require.Equal(t, currentTs, targetTs,
		"targetTs should be capped at currentTs when resolvedTime+resolveLockFence exceeds it")

	// Test case 2: resolvedTime + resolveLockFence is in the past (< currentTs)
	// resolvedTime = 20s ago, +4s = 16s ago < pdNow, so tsIfUncapped < currentTs
	resolvedTime2 := pdNow.Add(-20 * time.Second)
	span.resolvedTs.Store(oracle.GoTimeToTS(resolvedTime2))
	tsIfUncapped2 := oracle.GoTimeToTS(resolvedTime2.Add(resolveLockFence))
	require.True(t, tsIfUncapped2 < currentTs,
		"setup: resolvedTime+resolveLockFence TS (%d) should be less than currentTs (%d)", tsIfUncapped2, currentTs)

	targetTs2 := getResolvedTargetTs(span, localClockNow, currentTs)
	require.Equal(t, tsIfUncapped2, targetTs2,
		"targetTs should be resolvedTime+resolveLockFence when it's less than currentTs")

	// Test case 3: span not initialized
	span.initialized.Store(false)
	targetTs3 := getResolvedTargetTs(span, localClockNow, currentTs)
	require.Equal(t, uint64(0), targetTs3, "targetTs should be 0 when span is not initialized")

	// Test case 4: resolvedTsUpdated is recent (within resolveLockFence)
	span.initialized.Store(true)
	span.resolvedTsUpdated.Store(time.Now().Unix())
	targetTs4 := getResolvedTargetTs(span, localClockNow, currentTs)
	require.Equal(t, uint64(0), targetTs4, "targetTs should be 0 when resolvedTsUpdated is recent")

	// Test case 5: currentTime - resolvedTime < resolveLockFence (should return 0)
	span.resolvedTsUpdated.Store(pdNow.Add(-10 * time.Second).Unix())
	recentResolvedTime := localClockNow.Add(-2 * time.Second) // 2s ago in local time
	span.resolvedTs.Store(oracle.GoTimeToTS(recentResolvedTime))
	targetTs5 := getResolvedTargetTs(span, localClockNow, currentTs)
	require.Equal(t, uint64(0), targetTs5,
		"targetTs should be 0 when currentTime - resolvedTime < resolveLockFence")
}

func (s *mockDynamicStream) CheckMemoryPressure() {}
