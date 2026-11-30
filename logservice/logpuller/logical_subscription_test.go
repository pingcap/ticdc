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
	"fmt"
	"sync"
	"testing"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/tidb/pkg/store/mockstore/mockcopr"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
)

func TestSplitSubscriptionDiscovery(t *testing.T) {
	for _, test := range []struct {
		name      string
		enabled   bool
		threshold int
		split     bool
	}{
		{name: "disabled", threshold: 2},
		{name: "belowThreshold", enabled: true, threshold: 4},
		{name: "atThreshold", enabled: true, threshold: 3},
		{name: "aboveThreshold", enabled: true, threshold: 2, split: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client, group := newSplitSubscriptionForTest(t, func([]common.RawKVEntry, func()) bool { return false }, func(uint64) {})
			_, cluster, pd, _ := testutils.NewMockTiKV("", mockcopr.NewCoprRPCHandler())
			t.Cleanup(pd.Close)
			cluster.AddStore(1, "store-1")
			cluster.Bootstrap(11, []uint64{1}, []uint64{2}, 2)
			cluster.Split(11, 12, []byte("m"), []uint64{3}, 3)
			cluster.Split(12, 13, []byte("t"), []uint64{4}, 4)
			cache := tikv.NewRegionCache(pd)
			t.Cleanup(cache.Close)
			client.upstream.regionCache = cache
			client.splitConfig.EnableSpanSplit = test.enabled
			client.splitConfig.RegionThreshold = test.threshold
			client.logicalSubscriptions.Delete(group.parent.subID)
			parent := group.parent
			client.Subscribe(parent.subID, parent.span, parent.startTs, parent.consumeKVEvents,
				parent.advanceResolvedTs, 0, true, ScanPriorityHigh)
			task := <-client.rangeTaskCh
			value, exists := client.logicalSubscriptions.Load(parent.subID)
			require.True(t, exists)
			owner := value.(*logicalSubscription)
			if test.enabled {
				require.Same(t, owner, task.logicalSubscription)
				require.Nil(t, owner.split, "planning must not create a split subscription")
				require.NoError(t, task.logicalSubscription.run(client.ctx, client))
			} else {
				require.Nil(t, task.logicalSubscription)
				require.NoError(t, client.divideSpanAndScheduleRegionRequests(client.ctx, task))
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
					require.Same(t, task.subscribedSpan, region.subscribedSpan)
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
			require.Empty(t, client.spanRegistry.spans)
			_, exists = client.logicalSubscriptions.Load(parent.subID)
			require.False(t, exists)
		})
	}
}

func TestSubscriptionCanceledBeforePlanning(t *testing.T) {
	client, group := newSplitSubscriptionForTest(t, func([]common.RawKVEntry, func()) bool {
		t.Fatal("a canceled planner must not deliver events")
		return false
	}, func(uint64) { t.Fatal("a canceled planner must not publish progress") })
	parent := group.parent
	client.logicalSubscriptions.Delete(parent.subID)
	client.Subscribe(parent.subID, parent.span, parent.startTs, parent.consumeKVEvents,
		parent.advanceResolvedTs, 0, true, ScanPriorityHigh)
	task := <-client.rangeTaskCh
	require.NotNil(t, task.logicalSubscription)
	client.Unsubscribe(parent.subID)
	require.True(t, task.subscribedSpan.stopped.Load())
	_, exists := client.logicalSubscriptions.Load(parent.subID)
	require.False(t, exists)
	require.NoError(t, task.logicalSubscription.run(client.ctx, client))
	_, exists = client.logicalSubscriptions.Load(parent.subID)
	require.False(t, exists)
	require.Empty(t, client.spanRegistry.spans)
	require.Zero(t, client.regionScheduler.taskQueue.Len())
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
			subscriptions := owner.activate(client, spans)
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
					owner.activate(client, spans)
				})
				wg.Go(func() {
					<-start
					client.Unsubscribe(parent.subID)
				})
				close(start)
				wg.Wait()
				require.True(t, parent.stopped.Load())
				// A queued planning task can still hold the logicalSubscription
				// after Unsubscribe removes it from the map. Running that task
				// must leave both the original span and child spans unregistered.
				require.NoError(t, owner.run(client.ctx, client))
				_, exists := client.logicalSubscriptions.Load(parent.subID)
				require.False(t, exists)
				require.Empty(t, client.spanRegistry.spans)
			}
		})
	}
}
