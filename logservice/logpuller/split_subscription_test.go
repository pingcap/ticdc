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

package logpuller

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/kvproto/pkg/cdcpb"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/logpuller/regionlock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/utils/priorityqueue"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikv"
)

func TestSpanSplitPlan(t *testing.T) {
	for _, test := range []struct {
		regions int
		perSpan int
		spans   int
	}{
		{1, 2, 1},
		{4, 2, 1},
		{5, 2, 1},
		{6, 2, 3},
		{7, 2, 4},
		{6, 7, 1},
		{7, 7, 1},
		{8, 7, 2},
	} {
		t.Run(fmt.Sprintf("regions=%d/perSpan=%d", test.regions, test.perSpan), func(t *testing.T) {
			original := heartbeatpb.TableSpan{KeyspaceID: 9, TableID: 10, StartKey: []byte("b"), EndKey: []byte("y")}
			plan := spanSplitPlan{
				originalSpan: original,
				startKey:     original.StartKey,
				config:       config.PullerSplitConfig{RegionThreshold: 5, RegionCountPerSpan: test.perSpan},
			}
			for i := 0; i < test.regions; i++ {
				end := []byte{byte('c' + i)}
				if i == test.regions-1 {
					// An empty Region EndKey means no upper bound; the plan must
					// clip it to the subscription's end key ("y").
					end = nil
				}
				plan.addRegion(&metapb.Region{EndKey: end})
			}
			spans := plan.finish()
			require.Len(t, spans, test.spans)
			require.Equal(t, original.StartKey, spans[0].StartKey)
			require.Equal(t, original.EndKey, spans[len(spans)-1].EndKey)
			for i, span := range spans {
				require.Equal(t, original.TableID, span.TableID)
				require.Equal(t, original.KeyspaceID, span.KeyspaceID)
				require.False(t, common.IsEmptySpan(span))
				if i != 0 {
					require.Equal(t, spans[i-1].EndKey, span.StartKey)
				}
			}
		})
	}
}

func newSplitSubscriptionForTest(
	t *testing.T,
	consume func([]common.RawKVEntry, func()) bool,
	advance func(uint64),
) (*subscriptionClient, *splitSubscription) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	clock := pdutil.NewClock4Test()
	client := &subscriptionClient{
		ctx: ctx, cancel: cancel,
		upstream:               &upstreamHandle{pdClock: clock},
		spanRegistry:           newSpanRegistry(nil, clock),
		resolveLockRateLimiter: newResolveLockRateLimiter(),
		resolveLockTaskCh:      make(chan resolveLockTask, 10),
		memoryQuota:            newMemoryQuotaController(1<<20, 1024),
		regionScheduler:        &regionRequestScheduler{taskQueue: priorityqueue.New[*regionPriorityTask]()},
		subscriptionCh:         make(chan *logicalSubscription, 10),
		rangeTaskCh:            make(chan rangeTask, 10),
		splitConfig:            config.PullerSplitConfig{EnableSpanSplit: true, RegionThreshold: 2, RegionCountPerSpan: 1},
	}
	client.eventSink = &regionEventSink{ctx: ctx, ds: &mockDynamicStream{}, memoryQuota: client.memoryQuota}
	client.failureHandler = newRegionFailureHandler(nil, client.onTableDrained, client.scheduleRegionRequest, client.scheduleRangeRequest)
	parent := newSubscribedSpan(ctx, client.resolveLockRateLimiter, client.resolveLockTaskCh,
		client.AllocSubscriptionID(), heartbeatpb.TableSpan{TableID: 1, StartKey: []byte("a"), EndKey: []byte("z")},
		10, consume, advance, 0, true, clock, time.Minute)
	parent.baseScanPriority = ScanPriorityHigh
	group := newSplitSubscription(client, parent)
	client.logicalSubscriptions.Store(parent.subID, &logicalSubscription{span: parent, active: true, split: group})
	return client, group
}

func TestSplitSubscriptionRegionMerge(t *testing.T) {
	cache, cluster := newTwoRegionCache(t)
	synctest.Test(t, func(t *testing.T) {
		var keys []string
		var progress []uint64
		client, group := newSplitSubscriptionForTest(t, func(events []common.RawKVEntry, _ func()) bool {
			for _, event := range events {
				keys = append(keys, string(event.Key))
			}
			return false
		}, func(ts uint64) { progress = append(progress, ts) })
		defer client.cancel()
		client.upstream.regionCache = cache
		client.regionScheduler.upstream = client.upstream
		stream := &recordingRegionEventDynamicStream{events: make(chan pushedRegionEvent, 2)}
		client.eventSink.ds = stream
		client.splitConfig.RegionThreshold = 1
		owner := &logicalSubscription{span: group.parent}
		spans, _, err := owner.planSpans(client.ctx, cache, client.splitConfig)
		require.NoError(t, err)
		require.Len(t, spans, 2)
		require.Equal(t, common.ToComparableKey([]byte("m")), spans[0].EndKey)
		require.Equal(t, spans[0].EndKey, spans[1].StartKey)
		children := group.prepare(spans)
		left, right := children[0], children[1]
		require.NotEqual(t, left.subID, right.subID)

		// Both subscriptions use the same worker and tracker, even after the
		// Region IDs become identical.
		worker := newRegionRequestWorker(client.upstream, client.eventSink, client.failureHandler,
			"store-1", 2, 1, client.memoryQuota)
		defer func() {
			for _, state := range worker.tracker.Drain() {
				state.markStopped(&requestCancelledErr{})
				state.markRemoved()
			}
		}()
		handler := &regionEventHandler{eventSink: client.eventSink, failureHandler: client.failureHandler}
		dispatch := func(child *subscribedSpan, event *cdcpb.Event) {
			t.Helper()
			worker.dispatchRegionChangeEvents([]*cdcpb.Event{event})
			require.Len(t, stream.events, 1)
			pushed := <-stream.events
			require.Equal(t, child.subID, pushed.subscriptionID)
			require.Same(t, child, pushed.event.mustFirstState().region.subscribedSpan)
			handler.Handle(child, pushed.event)
		}
		requests := make(chan *cdcpb.ChangeDataRequest, 1)
		conn := &ConnAndClient{Client: &mockEventFeedV2Client{sendCh: requests}}
		subscribe := func(task rangeTask, regionID, checkpoint uint64) {
			t.Helper()
			child := task.subscribedSpan
			require.NoError(t, client.divideSpanAndScheduleRegionRequests(client.ctx, task))
			require.Equal(t, 1, client.regionScheduler.taskQueue.Len())
			next := popRegionPriorityTask(t, client.regionScheduler.taskQueue)
			region, err := client.regionScheduler.attachRPCContext(client.ctx, next.regionInfo)
			require.NoError(t, err)
			require.NoError(t, worker.sendRegionRequest(conn, admitRegionRequest(t, worker.admission, region)))
			require.Len(t, requests, 1)
			req := <-requests
			require.Equal(t, regionID, req.RegionId)
			require.Equal(t, uint64(child.subID), req.RequestId)
			require.Equal(t, child.span.StartKey, req.StartKey)
			require.Equal(t, child.span.EndKey, req.EndKey)
			require.Equal(t, checkpoint, req.CheckpointTs)
			dispatch(child, mockInitializedEvent(regionID, req.RequestId).Events[0])
		}
		retry := func(child *subscribedSpan, oldID uint64) rangeTask {
			t.Helper()
			dispatch(child, &cdcpb.Event{
				RegionId: oldID, RequestId: uint64(child.subID),
				Event: &cdcpb.Event_Error{Error: &cdcpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{}}},
			})
			failures := client.failureHandler.cache.popBatch(0)
			require.Len(t, failures, 1)
			require.NoError(t, client.failureHandler.handleError(client.ctx, failures[0]))
			select {
			case task := <-client.rangeTaskCh:
				require.Same(t, child, task.subscribedSpan)
				require.Equal(t, child.span.StartKey, task.span.StartKey)
				require.Equal(t, child.span.EndKey, task.span.EndKey)
				return task
			case <-time.After(time.Second):
				t.Fatal("expected a retry for the failed child")
				return rangeTask{}
			}
		}

		subscribe(rangeTask{span: left.span, subscribedSpan: left}, 11, 10)
		subscribe(rangeTask{span: right.span, subscribedSpan: right}, 12, 10)
		cluster.Merge(11, 12)
		subscribe(retry(left, 11), 11, 10)
		subscribe(retry(right, 12), 11, 10)

		// The boundary key m belongs to the right child only.
		put := func(child *subscribedSpan, key string, ts uint64) {
			t.Helper()
			dispatch(child, &cdcpb.Event{
				RegionId: 11, RequestId: uint64(child.subID),
				Event: &cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{{
					Type: cdcpb.Event_COMMITTED, OpType: cdcpb.Event_Row_PUT, Key: []byte(key), CommitTs: ts,
				}}}},
			})
			dispatch(child, mockTsEvent(11, ts, uint64(child.subID)).Events[0])
		}
		put(left, "l", 20)
		put(right, "m", 30)
		synctest.Wait()
		require.Equal(t, []uint64{20}, progress)

		// Only the left request retries. The right path stays live while the
		// parent's resolved timestamp waits for the left child to catch up.
		rightState := worker.tracker.Get(right.subID, 11)
		require.NotNil(t, rightState)
		task := retry(left, 11)
		require.Nil(t, worker.tracker.Get(left.subID, 11))
		require.Same(t, rightState, worker.tracker.Get(right.subID, 11))
		put(right, "n", 40)
		synctest.Wait()
		require.Equal(t, uint64(40), rightState.getLastResolvedTs())
		require.Equal(t, []uint64{20}, progress)
		subscribe(task, 11, 20)
		put(left, "k", 50)
		synctest.Wait()
		require.Equal(t, []uint64{20, 40}, progress)
		require.Equal(t, []string{"l", "m", "n", "k"}, keys)
	})
}

func TestSplitSubscriptionAcknowledgedProgress(t *testing.T) {
	synctest.Test(t, testSplitSubscriptionAcknowledgedProgress)
}

func testSplitSubscriptionAcknowledgedProgress(t *testing.T) {
	var callbacks []func()
	published := make(chan uint64, 4)
	client, group := newSplitSubscriptionForTest(t, func(events []common.RawKVEntry, done func()) bool {
		require.Len(t, events, 1)
		callbacks = append(callbacks, done)
		return true
	}, func(ts uint64) { published <- ts })
	checkNoProgress := func() {
		t.Helper()
		synctest.Wait()
		require.Empty(t, published)
	}
	checkProgress := func(expected uint64) {
		t.Helper()
		// A zero advance interval must not require the clock to advance.
		synctest.Wait()
		require.Len(t, published, 1)
		require.Equal(t, expected, <-published)
	}
	spans := []heartbeatpb.TableSpan{
		{TableID: 1, StartKey: []byte("a"), EndKey: []byte("m")},
		{TableID: 1, StartKey: []byte("m"), EndKey: []byte("z")},
	}
	children := group.prepare(spans)
	handler := &regionEventHandler{eventSink: client.eventSink}
	states := make([]*regionFeedState, 2)
	for i, child := range children {
		lock := child.rangeLock.LockRange(client.ctx, child.span.StartKey, child.span.EndKey, uint64(i+1), 1)
		states[i] = newRegionFeedState(regionInfo{
			subscribedSpan: child, span: child.span, lockedRangeState: lock.LockedRangeState,
			verID: tikv.NewRegionVerID(uint64(i+1), 1, 1), rpcCtx: &tikv.RPCContext{},
		}, uint64(child.subID), nil, nil, nil)
		states[i].setInitialized()
	}
	send := func(i int, ts uint64) {
		state := states[i]
		blocked := handler.Handle(children[i],
			regionEvent{states: []*regionFeedState{state}, entries: &cdcpb.Event_Entries_{
				Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{{
					Type: cdcpb.Event_COMMITTED, OpType: cdcpb.Event_Row_PUT,
					Key: []byte("key"), CommitTs: ts,
				}}},
			}},
			regionEvent{states: []*regionFeedState{state}, resolvedTs: ts})
		require.True(t, blocked)
	}
	send(0, 20)
	send(1, 30)
	callbacks[1]()
	checkNoProgress()
	// Child 1 has completed its batch at ts=30 and can process another batch.
	// Child 0 still awaits its first completion callback, so the original
	// subscription must not report a resolved timestamp yet.
	send(1, 40)
	callbacks[2]()
	checkNoProgress()
	callbacks[0]()
	checkProgress(20)

	// Replace child 0's Region with two new Regions, as after a Region split.
	// Its last reported resolved timestamp (20) must hold back the original
	// subscription until both replacements initialize and report progress.
	first := children[0]
	first.rangeLock.UnlockRange(first.span.StartKey, first.span.EndKey, 1, 1)
	left := first.rangeLock.LockRange(client.ctx, []byte("a"), []byte("g"), 3, 2)
	right := first.rangeLock.LockRange(client.ctx, []byte("g"), []byte("m"), 4, 2)
	for i, lock := range []*regionlock.LockedRangeState{left.LockedRangeState, right.LockedRangeState} {
		state := newRegionFeedState(regionInfo{subscribedSpan: first, lockedRangeState: lock}, uint64(first.subID), nil, nil, nil)
		if i == 0 {
			state.setInitialized()
		}
		handler.Handle(first, regionEvent{states: []*regionFeedState{state}, resolvedTs: 60})
		checkNoProgress()
		state.setInitialized()
		handler.Handle(first, regionEvent{states: []*regionFeedState{state}, resolvedTs: 60})
	}
	checkProgress(40)

	// Child 0 is at 60, so completing child 1's batch would advance the parent
	// from 40 to 50 if Unsubscribe failed to suppress the late completion.
	send(1, 50)
	client.Unsubscribe(group.parent.subID)
	callbacks[3]()
	checkNoProgress()
}

func TestSplitSubscriptionAdvanceInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		published := make(chan uint64, 4)
		client, group := newSplitSubscriptionForTest(t, nil, func(ts uint64) {
			published <- ts
		})
		group.parent.advanceInterval = 100
		children := group.prepare([]heartbeatpb.TableSpan{
			{TableID: 1, StartKey: []byte("a"), EndKey: []byte("m")},
			{TableID: 1, StartKey: []byte("m"), EndKey: []byte("t")},
			{TableID: 1, StartKey: []byte("t"), EndKey: []byte("z")},
		})
		left, middle, right := children[0], children[1], children[2]
		check := func(expected ...uint64) {
			t.Helper()
			synctest.Wait()
			require.Len(t, published, len(expected))
			for _, ts := range expected {
				require.Equal(t, ts, <-published)
			}
		}

		// Each child reports every 100 ms, staggered by 40 ms. The first
		// minimum is published as soon as the last child reports.
		left.advanceResolvedTs(10)
		time.Sleep(40 * time.Millisecond)
		middle.advanceResolvedTs(20)
		time.Sleep(40 * time.Millisecond)
		right.advanceResolvedTs(30)
		check(10)

		// The minimum changes twice in the next interval.
		// No further report is needed to publish the latest minimum on time.
		time.Sleep(20 * time.Millisecond)
		left.advanceResolvedTs(40)
		check()
		time.Sleep(40 * time.Millisecond)
		middle.advanceResolvedTs(50)
		check()
		time.Sleep(39 * time.Millisecond)
		check()
		time.Sleep(time.Millisecond)
		check(30)

		// After an idle interval, progress is immediately eligible again.
		time.Sleep(150 * time.Millisecond)
		right.advanceResolvedTs(60)
		check(40)
		left.advanceResolvedTs(70)
		check()
		client.Unsubscribe(group.parent.subID)
		time.Sleep(100 * time.Millisecond)
		check()
	})
}

func TestSplitSubscriptionConcurrentProgress(t *testing.T) {
	published := make(chan uint64, 2)
	release := make(chan struct{}, 1)
	t.Cleanup(func() { close(release) })
	var client *subscriptionClient
	var subID SubscriptionID
	client, group := newSplitSubscriptionForTest(t, func(_ []common.RawKVEntry, done func()) bool {
		// The consumer may complete a batch before returning. Reporting progress
		// from that callback must not deadlock with the lock around consume.
		done()
		return true
	}, func(ts uint64) {
		if ts == 100 {
			// The progress callback must be able to unsubscribe its own group.
			client.Unsubscribe(subID)
		}
		published <- ts
		if ts == 10 {
			<-release
		}
	})
	subID = group.parent.subID
	children := group.prepare([]heartbeatpb.TableSpan{
		{TableID: 1, StartKey: []byte("a"), EndKey: []byte("m")},
		{TableID: 1, StartKey: []byte("m"), EndKey: []byte("z")},
	})
	for _, child := range children {
		child.advanceResolvedTs(10)
	}
	select {
	case ts := <-published:
		require.Equal(t, uint64(10), ts)
	case <-time.After(5 * time.Second):
		t.Fatal("original subscription did not report its initial progress")
	}
	// Keep the progress callback blocked while children acknowledge inline and
	// update concurrently. Their completion callbacks must return independently
	// of the publisher, and its next notification must see the latest progress.
	var wg sync.WaitGroup
	for _, child := range children {
		wg.Go(func() {
			group.consume(nil, func() { child.advanceResolvedTs(10) })
			for ts := uint64(11); ts <= 100; ts++ {
				child.advanceResolvedTs(ts)
			}
		})
	}
	updated := make(chan struct{})
	go func() {
		wg.Wait()
		close(updated)
	}()
	select {
	case <-updated:
	case <-time.After(5 * time.Second):
		t.Fatal("child progress updates waited for the blocked original callback")
	}
	require.Empty(t, published, "progress callbacks must run serially")
	release <- struct{}{}
	select {
	case ts := <-published:
		require.Equal(t, uint64(100), ts)
	case <-time.After(5 * time.Second):
		t.Fatal("coalesced notifications lost the latest child progress")
	}
	_, exists := client.logicalSubscriptions.Load(group.parent.subID)
	require.False(t, exists)
}

func TestSplitSubscriptionIndependentPaths(t *testing.T) {
	type batch struct {
		regionID uint64
		done     func()
	}
	batches := make(chan batch, 4)
	watermarks := make(chan uint64, 4)
	client, group := newSplitSubscriptionForTest(t, func(events []common.RawKVEntry, done func()) bool {
		batches <- batch{regionID: events[0].RegionID, done: done}
		return true
	}, func(ts uint64) { watermarks <- ts })
	client.eventSink = newRegionEventSink(client.ctx, client.failureHandler, client.memoryQuota)
	t.Cleanup(client.eventSink.Close)
	children := group.prepare([]heartbeatpb.TableSpan{
		{TableID: 1, StartKey: []byte("a"), EndKey: []byte("m")},
		{TableID: 1, StartKey: []byte("m"), EndKey: []byte("z")},
	})
	states := make([]*regionFeedState, 2)
	for i, child := range children {
		id := uint64(i + 1)
		lock := child.rangeLock.LockRange(client.ctx, child.span.StartKey, child.span.EndKey, id, 1)
		states[i] = newRegionFeedState(regionInfo{
			subscribedSpan: child, span: child.span, lockedRangeState: lock.LockedRangeState,
			verID: tikv.NewRegionVerID(id, 1, 1), rpcCtx: &tikv.RPCContext{},
		}, uint64(child.subID), nil, nil, nil)
		child.markRegionInitialized(states[i])
	}
	push := func(i int, ts uint64) {
		state := states[i]
		client.eventSink.Push(children[i].subID, regionEvent{
			states: []*regionFeedState{state},
			entries: &cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{{
				Type: cdcpb.Event_COMMITTED, OpType: cdcpb.Event_Row_PUT,
				Key: []byte("key"), CommitTs: ts,
			}}}},
		})
		client.eventSink.Push(children[i].subID, regionEvent{states: []*regionFeedState{state}, resolvedTs: ts})
	}
	receive := func() batch {
		select {
		case result := <-batches:
			return result
		case <-time.After(5 * time.Second):
			t.Fatal("child path did not deliver its next batch")
			return batch{}
		}
	}
	push(0, 20)
	slow := receive()
	push(1, 30)
	fast := receive()
	require.Equal(t, uint64(1), slow.regionID)
	require.Equal(t, uint64(2), fast.regionID)
	fast.done()
	push(1, 40)
	// Child 1 must receive another batch while child 0 still awaits slow.done().
	fast = receive()
	require.Equal(t, uint64(2), fast.regionID)
	fast.done()
	select {
	case ts := <-watermarks:
		t.Fatalf("watermark %d passed an unacknowledged child", ts)
	default:
	}
	slow.done()
	select {
	case ts := <-watermarks:
		require.Equal(t, uint64(20), ts)
	case <-time.After(5 * time.Second):
		t.Fatal("public watermark did not advance after acknowledgment")
	}
	client.Unsubscribe(group.parent.subID)
	for _, state := range states {
		client.failureHandler.Report(newRegionErrorInfo(state.region, &requestCancelledErr{}))
	}
	for _, span := range client.failureHandler.cache.popDrainedSpans(10) {
		client.onTableDrained(span)
	}
	require.Empty(t, client.spanRegistry.spans)
}
