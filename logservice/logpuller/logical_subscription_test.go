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

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
)

func newTwoRegionCache(t *testing.T) (*tikv.RegionCache, *testutils.MockCluster) {
	t.Helper()
	rpcClient, cluster, pd, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, rpcClient.Close())
	})
	t.Cleanup(pd.Close)
	cluster.AddStore(1, "store-1")
	cluster.Bootstrap(11, []uint64{1}, []uint64{2}, 2)
	cluster.Split(11, 12, []byte("m"), []uint64{3}, 3)
	cache := tikv.NewRegionCache(pd)
	t.Cleanup(cache.Close)
	return cache, cluster
}

func newThreeRegionCache(t *testing.T) *tikv.RegionCache {
	t.Helper()
	cache, cluster := newTwoRegionCache(t)
	cluster.Split(12, 13, []byte("t"), []uint64{4}, 4)
	return cache
}

func TestSplitSubscriptionDiscovery(t *testing.T) {
	for _, test := range []struct {
		name                string
		enabled             bool
		threshold           int
		split               bool
		cancelAfterPlanning bool
	}{
		{name: "disabled", threshold: 2},
		{name: "belowThreshold", enabled: true, threshold: 4},
		{name: "atThreshold", enabled: true, threshold: 3},
		{name: "aboveThreshold", enabled: true, threshold: 2, split: true},
		{name: "canceledAfterPlanning", enabled: true, threshold: 2, split: true, cancelAfterPlanning: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, group := newSplitSubscriptionForTest(t, func([]common.RawKVEntry, func()) bool { return false }, func(uint64) {})
			cache := newThreeRegionCache(t)
			client.upstream.regionCache = cache
			client.splitConfig.EnableSpanSplit = test.enabled
			client.splitConfig.RegionThreshold = test.threshold
			client.logicalSubscriptions.Delete(group.parent.subID)
			parent := group.parent
			client.Subscribe(parent.subID, parent.span, parent.startTs, parent.consumeKVEvents,
				parent.advanceResolvedTs, 0, true, ScanPriorityHigh)
			owner := <-client.subscriptionCh
			value, exists := client.logicalSubscriptions.Load(parent.subID)
			require.True(t, exists)
			require.Same(t, owner, value)
			require.Nil(t, owner.split, "queuing a subscription must not create child spans")
			require.Empty(t, client.spanRegistry.spans)
			require.Empty(t, client.rangeTaskCh)
			if !test.enabled {
				// Disabled splitting must initialize without loading Region metadata.
				client.upstream.regionCache = nil
			}
			spans, regionCount, err := owner.planSpans(client.ctx, client.upstream.regionCache, client.splitConfig)
			require.NoError(t, err)
			client.upstream.regionCache = cache
			require.Empty(t, client.spanRegistry.spans, "planning must not register spans")
			require.Empty(t, client.memoryQuota.tableDensity)
			require.Nil(t, owner.split, "planning must not create a split subscription")
			require.False(t, owner.active)
			require.Empty(t, client.rangeTaskCh, "planning must not submit range tasks")
			require.Zero(t, client.regionScheduler.taskQueue.Len(), "planning must not schedule Region requests")
			if test.enabled {
				require.Equal(t, 3, regionCount)
			} else {
				require.Zero(t, regionCount)
			}
			expectedSpans := 1
			if test.split {
				expectedSpans = 3
			}
			require.Len(t, spans, expectedSpans)
			if test.cancelAfterPlanning {
				client.Unsubscribe(parent.subID)
				require.Empty(t, client.activateSubscription(owner, spans))
				require.Empty(t, client.spanRegistry.spans)
				require.Nil(t, owner.split)
				_, exists = client.logicalSubscriptions.Load(parent.subID)
				require.False(t, exists)
				return
			}
			subscriptions := client.activateSubscription(owner, spans)
			require.Len(t, subscriptions, expectedSpans)
			density := subscriptions[0].scanDensity.Load()
			require.NotNil(t, density)
			require.Equal(t, expectedSpans, density.subscriptions)
			for _, span := range subscriptions {
				require.Same(t, density, span.scanDensity.Load())
				require.Same(t, span, client.spanRegistry.Get(span.subID))
			}
			for _, span := range subscriptions {
				require.NoError(t, client.divideSpanAndScheduleRegionRequests(client.ctx, rangeTask{
					span:           span.span,
					subscribedSpan: span,
					filterLoop:     span.filterLoop,
					priority:       span.baseScanPriority,
				}))
			}
			value, exists = client.logicalSubscriptions.Load(parent.subID)
			require.True(t, exists)
			require.Same(t, owner, value, "the public ID must keep the same owner after planning")
			require.Equal(t, test.split, owner.split != nil)
			regions := make([]regionInfo, 0, 3)
			for {
				task, ok := client.regionScheduler.taskQueue.TryPop()
				if !ok {
					break
				}
				regions = append(regions, task.regionInfo)
			}
			require.Len(t, regions, 3)
			for i, region := range regions {
				require.True(t, region.filterLoop)
				require.Equal(t, ScanPriorityHigh, region.scanPriority)
				require.Equal(t, uint64(10), region.resolvedTs())
				if test.split {
					require.NotEqual(t, parent.subID, region.subscribedSpan.subID)
					require.Nil(t, client.spanRegistry.Get(parent.subID))
					require.NotNil(t, region.subscribedSpan.splitSubscription)
					require.Equal(t, region.span.StartKey, region.subscribedSpan.span.StartKey)
					require.Equal(t, region.span.EndKey, region.subscribedSpan.span.EndKey)
					if i > 0 {
						require.NotEqual(t, regions[i-1].subscribedSpan.subID, region.subscribedSpan.subID)
					}
				} else {
					require.Equal(t, parent.subID, region.subscribedSpan.subID)
					require.Same(t, owner.span, region.subscribedSpan)
					require.Nil(t, region.subscribedSpan.splitSubscription)
				}
			}
			client.Unsubscribe(parent.subID)
			value, exists = client.logicalSubscriptions.Load(parent.subID)
			require.True(t, exists, "the owner must remain until all Regions drain")
			require.Same(t, owner, value)
			for _, region := range regions {
				client.failureHandler.Report(newRegionErrorInfo(region, &requestCancelledErr{}))
			}
			for _, span := range client.failureHandler.cache.popDrainedSpans(10) {
				client.onTableDrained(span)
			}
			require.Empty(t, client.memoryQuota.tableDensity)
			require.Empty(t, client.spanRegistry.spans)
			_, exists = client.logicalSubscriptions.Load(parent.subID)
			require.False(t, exists)
		})
	}
}

func TestSubscriptionCanceledBeforePlanning(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			client, group := newSplitSubscriptionForTest(t, func([]common.RawKVEntry, func()) bool {
				t.Fatal("a canceled subscription must not deliver events")
				return false
			}, func(uint64) { t.Fatal("a canceled subscription must not publish progress") })
			client.splitConfig.EnableSpanSplit = enabled
			parent := group.parent
			client.logicalSubscriptions.Delete(parent.subID)
			client.Subscribe(parent.subID, parent.span, parent.startTs, parent.consumeKVEvents,
				parent.advanceResolvedTs, 0, true, ScanPriorityHigh)
			owner := <-client.subscriptionCh
			client.Unsubscribe(parent.subID)
			require.True(t, owner.span.stopped.Load())
			_, exists := client.logicalSubscriptions.Load(parent.subID)
			require.False(t, exists)
			spans, _, err := owner.planSpans(client.ctx, client.upstream.regionCache, client.splitConfig)
			require.NoError(t, err)
			require.Empty(t, spans)
			require.Empty(t, client.activateSubscription(owner, spans))
			_, exists = client.logicalSubscriptions.Load(parent.subID)
			require.False(t, exists)
			require.Empty(t, client.spanRegistry.spans)
			require.Empty(t, client.rangeTaskCh)
			require.Zero(t, client.regionScheduler.taskQueue.Len())
		})
	}
}

func TestSubscriptionInitializationCanceledWhileQueuing(t *testing.T) {
	client, group := newSplitSubscriptionForTest(t, func([]common.RawKVEntry, func()) bool { return false }, func(uint64) {})
	client.splitConfig.EnableSpanSplit = false
	// Keep the Region scheduling queue blocked to exercise the client's task
	// submission backpressure without starting Region requests.
	client.rangeTaskCh = make(chan rangeTask)
	parent := group.parent
	client.logicalSubscriptions.Delete(parent.subID)
	client.Subscribe(parent.subID, parent.span, parent.startTs, parent.consumeKVEvents,
		parent.advanceResolvedTs, 0, true, ScanPriorityHigh)
	ctx, cancel := context.WithCancel(client.ctx)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- client.handleSubscriptions(ctx) }()
	require.Eventually(t, func() bool {
		return client.spanRegistry.Get(parent.subID) != nil
	}, 5*time.Second, time.Millisecond)
	client.Unsubscribe(parent.subID)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("subscription initialization did not stop while queuing a range task")
	}
	require.Empty(t, client.spanRegistry.spans)
	_, exists := client.logicalSubscriptions.Load(parent.subID)
	require.False(t, exists)
}

func TestUnsubscribeWhileQueuingChildSpans(t *testing.T) {
	cache := newThreeRegionCache(t)
	synctest.Test(t, func(t *testing.T) {
		client, group := newSplitSubscriptionForTest(t, func([]common.RawKVEntry, func()) bool { return false }, func(uint64) {})
		client.upstream.regionCache = cache
		client.rangeTaskCh = make(chan rangeTask)
		parent := group.parent
		client.logicalSubscriptions.Delete(parent.subID)
		client.Subscribe(parent.subID, parent.span, parent.startTs, parent.consumeKVEvents,
			parent.advanceResolvedTs, 0, true, ScanPriorityHigh)
		defer client.cancel()
		done := make(chan error, 1)
		go func() { done <- client.handleSubscriptions(client.ctx) }()

		// Let the first task through and block the second send before canceling.
		first := <-client.rangeTaskCh
		require.Len(t, first.subscribedSpan.splitSubscription.children, 3)
		synctest.Wait()
		client.Unsubscribe(parent.subID)
		// The in-flight send can finish, but the third child must never be queued.
		<-client.rangeTaskCh
		synctest.Wait()
		select {
		case <-client.rangeTaskCh:
			t.Fatal("queued another child after unsubscribe")
		default:
		}
		client.cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestSubscriptionCancelAfterActivation(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint(split), func(t *testing.T) {
			client, group := newSplitSubscriptionForTest(t, func([]common.RawKVEntry, func()) bool { return false }, func(uint64) {})
			parent := group.parent
			owner := &logicalSubscription{span: parent}
			client.logicalSubscriptions.Store(parent.subID, owner)
			spans := []heartbeatpb.TableSpan{parent.span}
			if split {
				spans = []heartbeatpb.TableSpan{
					{TableID: 1, StartKey: []byte("a"), EndKey: []byte("m")},
					{TableID: 1, StartKey: []byte("m"), EndKey: []byte("z")},
				}
			}
			subscriptions := client.activateSubscription(owner, spans)
			require.Len(t, subscriptions, len(spans))
			value, exists := client.logicalSubscriptions.Load(parent.subID)
			require.True(t, exists)
			require.Same(t, owner, value)
			client.Unsubscribe(parent.subID)
			for _, span := range subscriptions {
				require.True(t, span.stopped.Load())
			}
			require.Empty(t, client.spanRegistry.spans)
			_, exists = client.logicalSubscriptions.Load(parent.subID)
			require.False(t, exists)
		})
	}
}

func TestSubscriptionConcurrentActivationAndCancel(t *testing.T) {
	for _, split := range []bool{false, true} {
		t.Run(fmt.Sprint(split), func(t *testing.T) {
			for range 32 {
				client, group := newSplitSubscriptionForTest(t, func([]common.RawKVEntry, func()) bool { return false }, func(uint64) {})
				parent := group.parent
				owner := &logicalSubscription{span: parent}
				client.logicalSubscriptions.Store(parent.subID, owner)
				spans := []heartbeatpb.TableSpan{parent.span}
				if split {
					spans = []heartbeatpb.TableSpan{
						{TableID: 1, StartKey: []byte("a"), EndKey: []byte("m")},
						{TableID: 1, StartKey: []byte("m"), EndKey: []byte("z")},
					}
				}
				start := make(chan struct{})
				var wg sync.WaitGroup
				wg.Go(func() {
					<-start
					client.activateSubscription(owner, spans)
				})
				wg.Go(func() {
					<-start
					client.Unsubscribe(parent.subID)
				})
				close(start)
				wg.Wait()
				require.True(t, parent.stopped.Load())
				// A queued task can retain the logicalSubscription after Unsubscribe
				// removes it. Planning and activation must leave it unregistered.
				spans, _, err := owner.planSpans(client.ctx, client.upstream.regionCache, client.splitConfig)
				require.NoError(t, err)
				require.Empty(t, spans)
				require.Empty(t, client.activateSubscription(owner, spans))
				_, exists := client.logicalSubscriptions.Load(parent.subID)
				require.False(t, exists)
				require.Empty(t, client.spanRegistry.spans)
			}
		})
	}
}
