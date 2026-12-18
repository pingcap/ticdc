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

package dispatchermanager

import (
	"fmt"
	"sync"
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/stretchr/testify/require"
)

func TestWatermarkInitializationPreservesInFlightScan(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := newWatermarkTestManager(t, mode)
			span := common.TableIDToComparableSpan(1, 1)
			addWatermarkTestDispatcher(manager, mode, &span, 50)
			cached := &manager.latestWatermark
			begin := func() { manager.dispatcherMap.beginWatermarkScan(cached) }
			initialize := func() { manager.dispatcherMap.initializeWatermark(cached, []int64{300, 100, 200}) }
			finish := func() {
				manager.dispatcherMap.finishWatermarkScan(cached, &heartbeatpb.Watermark{CheckpointTs: 50, ResolvedTs: 50})
			}
			if common.IsRedoMode(mode) {
				cached = &manager.latestRedoWatermark
				begin = func() { manager.redoDispatcherMap.beginWatermarkScan(cached) }
				initialize = func() { manager.redoDispatcherMap.initializeWatermark(cached, []int64{300, 100, 200}) }
				finish = func() {
					manager.redoDispatcherMap.finishWatermarkScan(cached, &heartbeatpb.Watermark{CheckpointTs: 50, ResolvedTs: 50})
				}
			}
			// The registration bound has moved into the zero cache while the scan
			// is running. Initializing from a later batch must not raise it to 100.
			begin()
			initialize()
			require.Zero(t, cached.Get().CheckpointTs)
			finish()
			require.Equal(t, uint64(50), cached.Get().CheckpointTs)
			initialize()
			require.Equal(t, uint64(50), cached.Get().CheckpointTs)
		})
	}
}

func TestRetiredDispatcherWatermarkSurvivesUntilNextScan(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		for _, state := range []heartbeatpb.ComponentState{heartbeatpb.ComponentState_Initializing, heartbeatpb.ComponentState_Working} {
			t.Run(common.StringMode(mode)+"/"+state.String(), func(t *testing.T) {
				manager := newWatermarkTestManager(t, mode)
				span := common.TableIDToComparableSpan(1, 1)
				retired := addWatermarkTestDispatcher(manager, mode, &span, 100)
				retired.SetComponentStatus(state)
				addWatermarkTestDispatcher(manager, mode, &span, 500)
				manager.aggregateDispatcherHeartbeats(false)
				getWatermark := func() *heartbeatpb.Watermark {
					return getStatusWatermark(&manager.latestWatermark, manager.dispatcherMap)
				}
				if common.IsRedoMode(mode) {
					getWatermark = func() *heartbeatpb.Watermark {
						return getStatusWatermark(&manager.latestRedoWatermark, manager.redoDispatcherMap)
					}
				}
				retired.SetStartTs(200)
				retired.Remove()
				// Stopping does not delete the manager's entry. The periodic pass
				// must publish final progress before cleaning up that entry.
				request := manager.aggregateDispatcherHeartbeats(false)
				require.Len(t, request.Statuses, 1)
				require.Equal(t, heartbeatpb.ComponentState_Stopped, request.Statuses[0].ComponentStatus)
				require.Equal(t, uint64(200), request.Statuses[0].CheckpointTs)
				final := getWatermark()
				require.Equal(t, uint64(200), final.CheckpointTs)
				require.Equal(t, uint64(2), final.Seq)
				if common.IsRedoMode(mode) {
					_, exists := manager.redoDispatcherMap.Get(retired.GetId())
					require.False(t, exists)
				} else {
					_, exists := manager.dispatcherMap.Get(retired.GetId())
					require.False(t, exists)
				}
				// No new generation is required to release the final bound: the
				// next scan confirms absence and leaves only the other dispatcher.
				require.Empty(t, manager.aggregateDispatcherHeartbeats(false).Statuses)
				after := getWatermark()
				require.Equal(t, final.Seq, after.Seq)
				require.Equal(t, uint64(500), after.CheckpointTs)
			})
		}
	}
}

func TestStatusWatermarkDoesNotScanAfterScheduling(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := newWatermarkTestManager(t, mode)
			span := common.TableIDToComparableSpan(1, 1)
			addWatermarkTestDispatcher(manager, mode, &span, 500)
			manager.aggregateDispatcherHeartbeats(false)
			var targetMap any = manager.dispatcherMap
			getWatermark := func() *heartbeatpb.Watermark {
				return getStatusWatermark(&manager.latestWatermark, manager.dispatcherMap)
			}
			if common.IsRedoMode(mode) {
				targetMap = manager.redoDispatcherMap
				getWatermark = func() *heartbeatpb.Watermark {
					return getStatusWatermark(&manager.latestRedoWatermark, manager.redoDispatcherMap)
				}
			}
			scans := 0
			const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/beforeDispatcherMapScan"
			require.NoError(t, failpoint.EnableCall(point, func(observed any) {
				if observed == targetMap {
					scans++
				}
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
			moved := addWatermarkTestDispatcher(manager, mode, &span, 100)
			addWatermarkTestDispatcher(manager, mode, &span, 200)
			before := getWatermark()
			require.Equal(t, uint64(3), before.Seq)
			require.Equal(t, uint64(100), before.CheckpointTs)
			require.Zero(t, scans, "status publication must not scan after scheduling")
			moved.SetStartTs(1000)
			require.Equal(t, before, getWatermark(), "registration bounds remain until the periodic refresh")
			manager.aggregateDispatcherHeartbeats(false)
			if scans == 0 {
				t.Skip("requires failpoint instrumentation")
			}
			require.Equal(t, 1, scans)
			after := getWatermark()
			require.Equal(t, uint64(3), after.Seq)
			require.Equal(t, uint64(200), after.CheckpointTs, "the remaining dispatcher must constrain progress")
			require.Equal(t, uint64(100), before.CheckpointTs, "published snapshots must remain immutable")
			require.Equal(t, 1, scans)
		})
	}
}

func TestWatermarkScanCoversConcurrentScheduling(t *testing.T) {
	manager := newWatermarkTestManager(t, common.DefaultMode)
	span := common.TableIDToComparableSpan(1, 1)
	addWatermarkTestDispatcher(manager, common.DefaultMode, &span, 500)
	manager.aggregateDispatcherHeartbeats(false)
	dispatchers, cached := manager.dispatcherMap, &manager.latestWatermark
	moved := addWatermarkTestDispatcher(manager, common.DefaultMode, &span, 100)
	dispatchers.beginWatermarkScan(cached)
	// Resetting pending bounds at scan start must preserve them in the cache.
	require.Equal(t, uint64(100), getStatusWatermark(cached, dispatchers).CheckpointTs)
	moved.SetStartTs(1000)
	joined := addWatermarkTestDispatcher(manager, common.DefaultMode, &span, 200)
	// The unlocked scan can miss the new dispatcher. Publishing it must cover
	// that dispatcher's generation and checkpoint without a second traversal.
	scanned := &heartbeatpb.Watermark{Seq: 2, CheckpointTs: 500, ResolvedTs: 600, LastSyncedTs: 400}
	result := dispatchers.finishWatermarkScan(cached, scanned)
	require.Equal(t, &heartbeatpb.Watermark{Seq: 3, CheckpointTs: 200, ResolvedTs: 200, LastSyncedTs: 400}, result)

	removed := addWatermarkTestDispatcher(manager, common.DefaultMode, &span, 50)
	require.Equal(t, uint64(50), getStatusWatermark(cached, dispatchers).CheckpointTs)
	require.Equal(t, uint64(200), result.CheckpointTs)
	dispatchers.Delete(removed.GetId())
	// Removed dispatchers may conservatively constrain status heartbeats, but
	// the next periodic scan must retire their bounds and permit progress.
	joined.SetStartTs(1000)
	dispatchers.beginWatermarkScan(cached)
	require.Equal(t, uint64(50), getStatusWatermark(cached, dispatchers).CheckpointTs)
	result = dispatchers.finishWatermarkScan(cached, &heartbeatpb.Watermark{Seq: 4, CheckpointTs: 500, ResolvedTs: 500})
	require.Equal(t, uint64(4), result.Seq)
	require.Equal(t, uint64(500), result.CheckpointTs)
	require.Equal(t, result, getStatusWatermark(cached, dispatchers))
}

func TestWatermarkScanCoversMergeActivation(t *testing.T) {
	manager := newWatermarkTestManager(t, common.DefaultMode)
	span := common.TableIDToComparableSpan(1, 1)
	source := addWatermarkTestDispatcher(manager, common.DefaultMode, &span, 500)
	manager.aggregateDispatcherHeartbeats(false)
	dispatchers, cached := manager.dispatcherMap, &manager.latestWatermark
	for _, state := range []heartbeatpb.ComponentState{heartbeatpb.ComponentState_Preparing, heartbeatpb.ComponentState_MergeReady} {
		target := dispatcher.NewEventDispatcher(common.NewDispatcherID(), &span, 0, 0,
			manager.schemaIDToDispatchers, false, false, 0, manager.sink, manager.sharedInfo, false, nil)
		target.SetComponentStatus(state)
		dispatchers.Set(target.GetId(), target)
		require.Equal(t, uint64(500), getStatusWatermark(cached, dispatchers).CheckpointTs, "provisional timestamps must be excluded")
		dispatchers.beginWatermarkScan(cached)
		seq := dispatchers.GetSeq()
		// The scan has skipped the provisional target. Activation and source
		// removal must still be covered when the scan's result is published.
		target.SetStartTs(100)
		target.SetComponentStatus(heartbeatpb.ComponentState_Initializing)
		dispatchers.Activate(target)
		dispatchers.Delete(source.GetId())
		result := dispatchers.finishWatermarkScan(cached, &heartbeatpb.Watermark{Seq: seq, CheckpointTs: 500, ResolvedTs: 500})
		require.Equal(t, seq+1, result.Seq)
		require.Equal(t, uint64(100), result.CheckpointTs)
		target.SetStartTs(500)
		manager.aggregateDispatcherHeartbeats(false)
		source = target
	}
}

func TestWatermarkPublicationDuringConcurrentScheduling(t *testing.T) {
	dispatchers := newDispatcherMap[*dispatcher.EventDispatcher]()
	cached := NewWatermark(1000)
	span := common.TableIDToComparableSpan(1, 1)
	add := func(ts uint64) {
		d := dispatcher.NewEventDispatcher(common.NewDispatcherID(), &span, ts, 0,
			dispatcher.NewSchemaIDToDispatchers(), false, false, 0, nil, &dispatcher.SharedInfo{}, false, nil)
		dispatchers.Set(d.GetId(), d)
	}
	add(1000)
	invalid := make(chan heartbeatpb.Watermark, 1)
	check := func(watermark *heartbeatpb.Watermark) {
		// Generation n must cover the dispatcher registered at checkpoint 1001-n.
		if watermark.CheckpointTs > 1001-watermark.Seq {
			select {
			case invalid <- *watermark:
			default:
			}
		}
	}
	var workers sync.WaitGroup
	start := make(chan struct{})
	workers.Add(2)
	go func() {
		defer workers.Done()
		<-start
		for i := uint64(1); i <= 200; i++ {
			add(1000 - i)
		}
	}()
	go func() {
		defer workers.Done()
		<-start
		for range 100 {
			dispatchers.beginWatermarkScan(&cached)
			watermark := heartbeatpb.NewMaxWatermark()
			dispatchers.ForEach(func(_ common.DispatcherID, d *dispatcher.EventDispatcher) {
				var info dispatcher.HeartBeatInfo
				d.GetHeartBeatInfo(&info)
				watermark.Update(info.Watermark)
			})
			check(dispatchers.finishWatermarkScan(&cached, watermark))
		}
	}()
	close(start)
	for range 1000 {
		check(getStatusWatermark(&cached, dispatchers))
	}
	workers.Wait()
	select {
	case watermark := <-invalid:
		t.Fatalf("watermark does not cover its generation: %v", &watermark)
	default:
	}
	require.Equal(t, uint64(201), getStatusWatermark(&cached, dispatchers).Seq)
}

func BenchmarkStatusWatermarkAfterScheduling(b *testing.B) {
	for _, count := range []int{1000, 10000, 100000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			dispatchers := newDispatcherMap[*dispatcher.EventDispatcher]()
			span := common.TableIDToComparableSpan(1, 1)
			d := dispatcher.NewEventDispatcher(common.NewDispatcherID(), &span, 100, 0,
				dispatcher.NewSchemaIDToDispatchers(), false, false, 0, nil, &dispatcher.SharedInfo{}, false, nil)
			// Reuse the progress source to isolate watermark lookup from fixture
			// allocation, while retaining a distinct map entry for each dispatcher.
			for range count {
				dispatchers.Set(common.NewDispatcherID(), d)
			}
			cached := NewWatermark(500)
			seq := dispatchers.GetSeq()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				watermark := getStatusWatermark(&cached, dispatchers)
				if watermark.CheckpointTs != 100 || watermark.Seq != seq {
					b.Fatal(watermark)
				}
			}
		})
	}
}
