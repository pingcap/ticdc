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
	"context"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/kvproto/pkg/cdcpb"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/logpuller/regionlock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/utils/dynstream"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikv"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// For UPDATE SQL, its prewrite event has both value and old value.
// It is possible that TiDB prewrites multiple times for the same row when
// there are other transactions it conflicts with. For this case,
// if the value is not "short", only the first prewrite contains the value.
//
// TiKV may output events for the UPDATE SQL as following:
//
// TiDB: [Prwrite1]    [Prewrite2]      [Commit]
//
//	v             v                v                                   Time
//
// ---------------------------------------------------------------------------->
//
//	^            ^    ^           ^     ^       ^     ^          ^     ^
//
// TiKV:   [Scan Start] [Send Prewrite2] [Send Commit] [Send Prewrite1] [Send Init]
// TiCDC:                    [Recv Prewrite2]  [Recv Commit] [Recv Prewrite1] [Recv Init]
func TestHandleEventEntryEventOutOfOrder(t *testing.T) {
	// initialize
	option := dynstream.NewOption()
	handler := &regionEventHandler{eventSink: &regionEventSink{
		memoryQuota: newMemoryQuotaController(1024*1024*1024, 8*1024*1024),
	}}
	ds := dynstream.NewParallelDynamicStream("test", handler, option)
	ds.Start()

	span := heartbeatpb.TableSpan{
		TableID:  100,
		StartKey: common.ToComparableKey([]byte{}), // TODO: remove spanz dependency
		EndKey:   common.ToComparableKey(common.UpperBoundKey),
	}
	subID := SubscriptionID(999)
	eventCh := make(chan common.RawKVEntry, 1000)
	consumeKVEvents := func(events []common.RawKVEntry, _ func()) bool {
		for _, e := range events {
			eventCh <- e
		}
		return false
	}
	advanceResolvedTs := func(ts uint64) {
		// not used
	}
	subSpan := &subscribedSpan{
		subID:             subID,
		span:              span,
		startTs:           1,
		consumeKVEvents:   consumeKVEvents,
		advanceResolvedTs: advanceResolvedTs,
		advanceInterval:   0,
	}
	ds.AddPath(subID, subSpan, dynstream.AreaSettings{})

	worker := &regionRequestWorker{
		tracker: newRegionTracker(),
	}
	region := newRegionInfo(
		tikv.RegionVerID{},
		span,
		&tikv.RPCContext{},
		subSpan,
		false,
	)
	region.lockedRangeState = &regionlock.LockedRangeState{}
	state := newRegionFeedState(region, 1, worker, nil, nil)

	// Receive prewrite2 with empty value.
	{
		events := &cdcpb.Event_Entries_{
			Entries: &cdcpb.Event_Entries{
				Entries: []*cdcpb.Event_Row{{
					StartTs:  1,
					Type:     cdcpb.Event_PREWRITE,
					OpType:   cdcpb.Event_Row_PUT,
					Key:      []byte("key"),
					Value:    nil,
					OldValue: []byte("oldvalue"),
				}},
			},
		}
		regionEvent := regionEvent{
			states:  []*regionFeedState{state},
			entries: events,
		}
		ds.Push(subID, regionEvent)
	}

	// Receive commit.
	{
		events := &cdcpb.Event_Entries_{
			Entries: &cdcpb.Event_Entries{
				Entries: []*cdcpb.Event_Row{{
					StartTs:  1,
					CommitTs: 2,
					Type:     cdcpb.Event_COMMIT,
					OpType:   cdcpb.Event_Row_PUT,
					Key:      []byte("key"),
				}},
			},
		}
		regionEvent := regionEvent{
			states:  []*regionFeedState{state},
			entries: events,
		}
		ds.Push(subID, regionEvent)
	}

	// Must not output event.
	{
		select {
		case <-eventCh:
			require.True(t, false, "shouldn't get an event")
		case <-time.NewTimer(100 * time.Millisecond).C:
		}
	}

	// Receive prewrite1 with actual value.
	{
		events := &cdcpb.Event_Entries_{
			Entries: &cdcpb.Event_Entries{
				Entries: []*cdcpb.Event_Row{{
					StartTs:  1,
					Type:     cdcpb.Event_PREWRITE,
					OpType:   cdcpb.Event_Row_PUT,
					Key:      []byte("key"),
					Value:    []byte("value"),
					OldValue: []byte("oldvalue"),
				}},
			},
		}
		regionEvent := regionEvent{
			states:  []*regionFeedState{state},
			entries: events,
		}
		ds.Push(subID, regionEvent)
	}

	// Must not output event.
	{
		select {
		case <-eventCh:
			require.True(t, false, "shouldn't get an event")
		case <-time.NewTimer(100 * time.Millisecond).C:
		}
	}

	// Receive initialized.
	{
		events := &cdcpb.Event_Entries_{
			Entries: &cdcpb.Event_Entries{
				Entries: []*cdcpb.Event_Row{
					{
						Type: cdcpb.Event_INITIALIZED,
					},
				},
			},
		}
		regionEvent := regionEvent{
			states:  []*regionFeedState{state},
			entries: events,
		}
		ds.Push(subID, regionEvent)
	}

	// Must output event.
	{
		select {
		case event := <-eventCh:
			require.Equal(t, uint64(2), event.CRTs)
			require.Equal(t, uint64(1), event.StartTs)
			require.Equal(t, "value", string(event.Value))
			require.Equal(t, "oldvalue", string(event.OldValue))
		case <-time.NewTimer(100 * time.Millisecond).C:
			require.True(t, false, "must get an event")
		}
	}
}

func TestHandleEventEntriesSubscriptionBoundary(t *testing.T) {
	span := &subscribedSpan{startTs: 100}
	state := newRegionFeedState(regionInfo{
		rpcCtx:           &tikv.RPCContext{},
		subscribedSpan:   span,
		lockedRangeState: &regionlock.LockedRangeState{},
	}, 1, nil, nil, nil)
	t.Cleanup(state.matcher.clear)
	state.updateResolvedTs(span.startTs)
	handle := func(rows ...*cdcpb.Event_Row) {
		handleEventEntries(span, state, &cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: rows}})
	}
	prewrite := func(startTs uint64) *cdcpb.Event_Row {
		return &cdcpb.Event_Row{Type: cdcpb.Event_PREWRITE, StartTs: startTs, Key: []byte("k"), Value: []byte("v")}
	}
	commit := func(startTs, commitTs uint64) *cdcpb.Event_Row {
		return &cdcpb.Event_Row{Type: cdcpb.Event_COMMIT, OpType: cdcpb.Event_Row_PUT, StartTs: startTs, CommitTs: commitTs, Key: []byte("k")}
	}

	// During the scan, historical commits can precede their prewrite or
	// have no prewrite at all. Neither should be emitted on initialization.
	handle(prewrite(10), commit(10, 20), commit(30, 40), commit(50, 100), prewrite(50),
		&cdcpb.Event_Row{Type: cdcpb.Event_COMMITTED, CommitTs: 99},
		&cdcpb.Event_Row{Type: cdcpb.Event_INITIALIZED})
	require.Empty(t, span.kvEventsCache)
	require.Empty(t, state.matcher.cachedCommit)
	require.Empty(t, state.matcher.unmatchedValue)

	// A restore can also send historical commits after initialization.
	handle(commit(10, 20), prewrite(50), commit(50, 100),
		&cdcpb.Event_Row{Type: cdcpb.Event_COMMITTED, CommitTs: 100})
	require.Empty(t, span.kvEventsCache)
	require.Empty(t, state.matcher.unmatchedValue)

	// A transaction that started before the boundary can commit after it.
	handle(prewrite(99), commit(99, 101),
		&cdcpb.Event_Row{Type: cdcpb.Event_COMMITTED, OpType: cdcpb.Event_Row_PUT, CommitTs: 102})
	require.Len(t, span.kvEventsCache, 2)
	require.Equal(t, uint64(101), span.kvEventsCache[0].CRTs)
	require.Equal(t, []byte("v"), span.kvEventsCache[0].Value)
	require.Equal(t, uint64(102), span.kvEventsCache[1].CRTs)

	// Keep enforcing both invariants for commits in the subscription.
	core, _ := observer.New(zapcore.PanicLevel)
	t.Cleanup(log.ReplaceGlobals(zap.New(core, zap.WithFatalHook(zapcore.WriteThenPanic)), nil))
	require.PanicsWithValue(t, "prewrite not match", func() {
		handle(commit(103, 104))
	})
	state.updateResolvedTs(104)
	// A later log-only restore may import history generated after the
	// subscription started, but already covered by the region's frontier.
	handle(commit(101, 103), commit(102, 104))
	require.Len(t, span.kvEventsCache, 2)
	require.PanicsWithValue(t, "prewrite not match", func() {
		handle(commit(104, 105))
	})
	require.PanicsWithValue(t, "commit ts must be greater than resolved ts", func() {
		handle(prewrite(103), commit(103, 104))
	})
	require.PanicsWithValue(t, "commit ts must be greater than resolved ts", func() {
		handle(&cdcpb.Event_Row{Type: cdcpb.Event_COMMITTED, OpType: cdcpb.Event_Row_PUT, CommitTs: 104})
	})
}

func TestHandleResolvedTs(t *testing.T) {
	// initialize
	option := dynstream.NewOption()
	handler := &regionEventHandler{eventSink: &regionEventSink{
		memoryQuota: newMemoryQuotaController(1024*1024*1024, 8*1024*1024),
	}}
	ds := dynstream.NewParallelDynamicStream("test", handler, option)
	ds.Start()

	consumeKVEvents := func(events []common.RawKVEntry, _ func()) bool { return false } // not used
	tsCh := make(chan uint64, 100)
	advanceResolvedTs := func(ts uint64) {
		tsCh <- ts
	}

	subID1 := SubscriptionID(1)
	worker := &regionRequestWorker{
		tracker: newRegionTracker(),
	}
	state1 := newRegionFeedState(regionInfo{verID: tikv.NewRegionVerID(1, 1, 1)}, uint64(subID1), worker, nil, nil)
	{
		span := heartbeatpb.TableSpan{
			TableID:  100,
			StartKey: common.ToComparableKey([]byte{}), // TODO: remove spanz dependency
			EndKey:   common.ToComparableKey(common.UpperBoundKey),
		}
		subSpan := &subscribedSpan{
			subID:             subID1,
			span:              heartbeatpb.TableSpan{},
			rangeLock:         regionlock.NewRangeLock(uint64(subID1), span.StartKey, span.EndKey, 1),
			consumeKVEvents:   consumeKVEvents,
			advanceResolvedTs: advanceResolvedTs,
			advanceInterval:   0,
			priorityPolicy:    newScanPriorityPolicy(pdutil.NewClock4Test(), 30*time.Minute),
		}
		ds.AddPath(subID1, subSpan, dynstream.AreaSettings{})
		state1.region.subscribedSpan = subSpan
		state1.region.lockedRangeState = &regionlock.LockedRangeState{}
		state1.setInitialized()
		state1.updateResolvedTs(9)
	}

	subID2 := SubscriptionID(2)
	state2 := newRegionFeedState(regionInfo{verID: tikv.NewRegionVerID(2, 2, 2)}, uint64(subID2), worker, nil, nil)
	{
		span := heartbeatpb.TableSpan{
			TableID:  100,
			StartKey: common.ToComparableKey([]byte{}), // TODO: remove spanz dependency
			EndKey:   common.ToComparableKey(common.UpperBoundKey),
		}
		subSpan := &subscribedSpan{
			subID:             subID2,
			span:              span,
			rangeLock:         regionlock.NewRangeLock(uint64(subID2), span.StartKey, span.EndKey, 1),
			consumeKVEvents:   consumeKVEvents,
			advanceResolvedTs: advanceResolvedTs,
			advanceInterval:   0,
			priorityPolicy:    newScanPriorityPolicy(pdutil.NewClock4Test(), 30*time.Minute),
		}
		ds.AddPath(subID2, subSpan, dynstream.AreaSettings{})
		state2.region.subscribedSpan = subSpan
		state2.region.lockedRangeState = &regionlock.LockedRangeState{}
		state2.setInitialized()
		state2.updateResolvedTs(11)
	}

	subID3 := SubscriptionID(3)
	state3 := newRegionFeedState(regionInfo{verID: tikv.NewRegionVerID(3, 3, 3)}, uint64(subID3), worker, nil, nil)
	{
		span := heartbeatpb.TableSpan{
			TableID:  100,
			StartKey: common.ToComparableKey([]byte{}), // TODO: remove spanz dependency
			EndKey:   common.ToComparableKey(common.UpperBoundKey),
		}
		subSpan := &subscribedSpan{
			subID:             subID3,
			span:              span,
			rangeLock:         regionlock.NewRangeLock(uint64(subID3), span.StartKey, span.EndKey, 1),
			consumeKVEvents:   consumeKVEvents,
			advanceResolvedTs: advanceResolvedTs,
			advanceInterval:   0,
			priorityPolicy:    newScanPriorityPolicy(pdutil.NewClock4Test(), 30*time.Minute),
		}
		ds.AddPath(subID3, subSpan, dynstream.AreaSettings{})
		state3.region.subscribedSpan = subSpan
		state3.region.lockedRangeState = &regionlock.LockedRangeState{}
		state3.updateResolvedTs(8)
	}

	{
		regionEvent := regionEvent{
			resolvedTs: 10,
			states:     []*regionFeedState{state1},
		}
		ds.Push(subID1, regionEvent)
	}
	{
		regionEvent := regionEvent{
			resolvedTs: 10,
			states:     []*regionFeedState{state2},
		}
		ds.Push(subID2, regionEvent)
	}
	{
		regionEvent := regionEvent{
			resolvedTs: 10,
			states:     []*regionFeedState{state3},
		}
		ds.Push(subID3, regionEvent)
	}

	// should only get one ts event
	{
		select {
		case <-tsCh:
			// the ts is from range lock, it is hard code in the test code
		case <-time.NewTimer(300 * time.Millisecond).C:
			require.True(t, false, "must get an event")
		}

		select {
		case <-tsCh:
			require.True(t, false, "shouldn't get an event")
		case <-time.NewTimer(300 * time.Millisecond).C:
		}
	}

	require.Equal(t, uint64(10), state1.getLastResolvedTs())
	require.Equal(t, uint64(11), state2.getLastResolvedTs())
	require.Equal(t, uint64(8), state3.getLastResolvedTs())
}

func TestHandleResolvedTsThrottled(t *testing.T) {
	ctx := context.Background()
	l := regionlock.NewRangeLock(1, []byte("a"), []byte("z"), math.MaxUint64)
	res1 := l.LockRange(ctx, []byte("a"), []byte("m"), 1, 1)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res1.Status)
	res2 := l.LockRange(ctx, []byte("m"), []byte("z"), 2, 1)
	require.Equal(t, regionlock.LockRangeStatusSuccess, res2.Status)

	res1.LockedRangeState.Initialized.Store(true)
	res2.LockedRangeState.Initialized.Store(true)

	// Make the heap order deterministic, then update ResolvedTs without updating the heap to simulate a stale heap.
	res1.LockedRangeState.ResolvedTs.Store(1)
	l.UpdateLockedRangeStateHeap(res1.LockedRangeState)
	res2.LockedRangeState.ResolvedTs.Store(2)
	l.UpdateLockedRangeStateHeap(res2.LockedRangeState)
	require.Equal(t, uint64(1), l.GetHeapMinTs())

	res1.LockedRangeState.ResolvedTs.Store(300)
	res2.LockedRangeState.ResolvedTs.Store(200)
	require.Equal(t, uint64(200), l.ResolvedTs())
	require.Equal(t, uint64(300), l.GetHeapMinTs())

	span := &subscribedSpan{
		subID:           SubscriptionID(1),
		rangeLock:       l,
		advanceInterval: 100,
		priorityPolicy:  newScanPriorityPolicy(pdutil.NewClock4Test(), 30*time.Minute),
	}
	span.lastAdvanceTime.Store(0)
	worker := &regionRequestWorker{tracker: newRegionTracker()}
	state := newRegionFeedState(
		regionInfo{
			verID:            tikv.NewRegionVerID(1, 1, 1),
			subscribedSpan:   span,
			lockedRangeState: res1.LockedRangeState,
		},
		1,
		worker,
		nil,
		nil,
	)

	require.Equal(t, uint64(200), handleResolvedTs(span, state, 300))
}

func TestRepeatedStartTsDoesNotPostponeLockResolution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		startTs := oracle.GoTimeToTS(time.Now().Add(-time.Minute))
		tasks := make(chan resolveLockTask, 2)
		span := newSubscribedSpan(t.Context(), newResolveLockRateLimiter(), tasks, 1,
			heartbeatpb.TableSpan{TableID: 1, StartKey: []byte("a"), EndKey: []byte("z")},
			startTs, nil, nil, 100, false, pdutil.NewClock4Test(), 30*time.Minute)
		newRegion := func(id uint64, start, end string) *regionFeedState {
			r := span.rangeLock.LockRange(t.Context(), []byte(start), []byte(end), id, 1)
			require.Equal(t, regionlock.LockRangeStatusSuccess, r.Status)
			state := newRegionFeedState(regionInfo{
				verID:            tikv.NewRegionVerID(id, 1, 1),
				span:             heartbeatpb.TableSpan{StartKey: []byte(start), EndKey: []byte(end)},
				subscribedSpan:   span,
				lockedRangeState: r.LockedRangeState,
			}, uint64(span.subID), nil, nil, nil)
			span.markRegionInitialized(state)
			return state
		}
		slow := newRegion(1, "a", "m")
		fast := newRegion(2, "m", "z")

		// One Region is stuck at startTs. Updates from the other Region keep
		// reporting the same initial timestamp past the lock resolution fence.
		for range resolveLockFence/time.Second + 1 {
			time.Sleep(time.Second)
			require.Equal(t, startTs, handleResolvedTs(span, fast, oracle.GoTimeToTS(time.Now())))
		}
		require.True(t, span.priorityPolicy.everCaughtUp.Load())
		now := time.Now()
		target := getResolvedTargetTs(span, now, oracle.GoTimeToTS(now))
		require.Greater(t, target, startTs)
		span.resolveStaleLocks(target)
		require.Len(t, tasks, 1)
		require.Equal(t, slow.getRegionID(), (<-tasks).regionID)

		// Actual progress restarts the timer even while the span is still behind.
		time.Sleep(time.Second)
		now = time.Now()
		next := oracle.GoTimeToTS(now.Add(-30 * time.Second))
		require.Equal(t, next, handleResolvedTs(span, slow, next))
		require.Zero(t, getResolvedTargetTs(span, now, oracle.GoTimeToTS(now)))
	})
}

func TestHandleEntriesReleasesMemoryAfterDownstreamCallback(t *testing.T) {
	quota := newMemoryQuotaController(1024, 8)
	span := newTestQuotaSpan(1)
	callbackCh := make(chan func(), 1)
	span.consumeKVEvents = func(_ []common.RawKVEntry, callback func()) bool {
		callbackCh <- callback
		return true
	}
	span.advanceResolvedTs = func(uint64) {}

	lockedState := &regionlock.LockedRangeState{}
	lockedState.ResolvedTs.Store(100)
	state := &regionFeedState{
		region: regionInfo{
			verID:            tikv.NewRegionVerID(1, 1, 1),
			rpcCtx:           &tikv.RPCContext{},
			subscribedSpan:   span,
			lockedRangeState: lockedState,
		},
	}
	require.True(t, quota.AcquireEvent(context.Background(), span, 10))
	handler := &regionEventHandler{eventSink: &regionEventSink{
		ds:          newMockRegionEventSinkStream(),
		memoryQuota: quota,
	}}

	await := handler.Handle(span, regionEvent{
		states:      []*regionFeedState{state},
		memoryBytes: 10,
		entries: &cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{
			Entries: []*cdcpb.Event_Row{{
				Type:     cdcpb.Event_COMMITTED,
				OpType:   cdcpb.Event_Row_PUT,
				CommitTs: 101,
			}},
		}},
	})
	require.True(t, await)
	quotaState := getMemoryQuotaTestState(quota)
	require.Equal(t, uint64(10), quotaState.used)

	callback := <-callbackCh
	callback()
	quotaState = getMemoryQuotaTestState(quota)
	require.Zero(t, quotaState.used)
}

func TestRegionEventHandlerInitializedResetsRecoveryState(t *testing.T) {
	span := &subscribedSpan{
		subID:             1,
		span:              heartbeatpb.TableSpan{TableID: 1},
		advanceResolvedTs: func(uint64) {},
	}
	failureHandler := newRegionFailureHandler(nil, func(*subscribedSpan) {}, func(context.Context, regionInfo) {}, func(context.Context, rangeTask) {})
	key := newRegionRecoveryKey(span.subID, span.span)
	failureHandler.recovery.states[key] = &regionRecoveryState{}

	region := newRegionInfo(tikv.NewRegionVerID(1, 1, 1), span.span, nil, span, false)
	region.lockedRangeState = &regionlock.LockedRangeState{}
	region.rpcCtx = &tikv.RPCContext{Addr: "store-1"}
	state := newRegionFeedState(region, uint64(span.subID), &regionRequestWorker{tracker: newRegionTracker()}, nil, func(state *regionFeedState) {
		failureHandler.resetRegionRecovery(state.region)
	})

	handler := &regionEventHandler{
		eventSink:      &regionEventSink{memoryQuota: newMemoryQuotaController(0, 0)},
		failureHandler: failureHandler,
	}
	handler.Handle(span, regionEvent{
		states: []*regionFeedState{state},
		entries: &cdcpb.Event_Entries_{
			Entries: &cdcpb.Event_Entries{
				Entries: []*cdcpb.Event_Row{{Type: cdcpb.Event_INITIALIZED}},
			},
		},
	})

	failureHandler.recovery.Lock()
	_, ok := failureHandler.recovery.states[key]
	failureHandler.recovery.Unlock()
	require.False(t, ok)
}

func TestOnDropInvalidEventReleasesMemory(t *testing.T) {
	testCases := []struct {
		name   string
		states []*regionFeedState
	}{
		{name: "empty states"},
		{name: "nil state", states: []*regionFeedState{nil}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			quota := newMemoryQuotaController(1024, 8)
			span := newTestQuotaSpan(1)
			require.True(t, quota.AcquireEvent(context.Background(), span, 10))
			handler := &regionEventHandler{eventSink: &regionEventSink{memoryQuota: quota}}

			require.NotPanics(t, func() {
				handler.OnDrop(regionEvent{states: testCase.states, memoryBytes: 10})
			})
			require.Zero(t, getMemoryQuotaTestState(quota).used)
		})
	}
}

func TestOnDropLogsOnlyForActiveSubscription(t *testing.T) {
	core, observedLogs := observer.New(zapcore.WarnLevel)
	restore := log.ReplaceGlobals(zap.New(core), nil)
	t.Cleanup(restore)

	quota := newMemoryQuotaController(1024, 8)
	span := newTestQuotaSpan(1)
	state := &regionFeedState{
		region: regionInfo{
			verID:          tikv.NewRegionVerID(2, 1, 1),
			subscribedSpan: span,
		},
		requestID: uint64(span.subID),
		worker:    &regionRequestWorker{workerID: 3},
	}
	handler := &regionEventHandler{eventSink: &regionEventSink{memoryQuota: quota}}

	span.stopped.Store(true)
	handler.OnDrop(regionEvent{states: []*regionFeedState{state}})
	require.Zero(t, observedLogs.FilterMessage("drop region event").Len())

	span.stopped.Store(false)
	handler.OnDrop(regionEvent{states: []*regionFeedState{state}})
	entries := observedLogs.FilterMessage("drop region event").All()
	require.Len(t, entries, 1)
	require.Equal(t, uint64(span.subID), entries[0].ContextMap()["subscriptionID"])
}

func TestSpanInitializedAfterFullRangeCoverage(t *testing.T) {
	const startTs = 100
	span := &subscribedSpan{
		subID:   1,
		startTs: startTs,
		span: heartbeatpb.TableSpan{
			StartKey: []byte("a"),
			EndKey:   []byte("z"),
		},
	}
	firstState := newRegionFeedState(regionInfo{
		verID: tikv.NewRegionVerID(1, 1, 1),
		span: heartbeatpb.TableSpan{
			StartKey: []byte("a"),
			EndKey:   []byte("m"),
		},
		subscribedSpan:   span,
		lockedRangeState: &regionlock.LockedRangeState{},
	}, uint64(span.subID), &regionRequestWorker{}, nil, nil)
	secondState := newRegionFeedState(regionInfo{
		verID: tikv.NewRegionVerID(2, 1, 1),
		span: heartbeatpb.TableSpan{
			StartKey: []byte("m"),
			EndKey:   []byte("z"),
		},
		subscribedSpan:   span,
		lockedRangeState: &regionlock.LockedRangeState{},
	}, uint64(span.subID), &regionRequestWorker{}, nil, nil)

	span.markRegionInitialized(firstState)
	require.False(t, span.initialized.Load())

	span.markRegionInitialized(secondState)
	require.True(t, span.initialized.Load())
}
