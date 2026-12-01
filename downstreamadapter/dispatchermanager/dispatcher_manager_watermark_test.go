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
// See the License for the specific language governing permissions and
// limitations under the License.

package dispatchermanager

import (
	"testing"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/downstreamadapter/eventcollector"
	"github.com/pingcap/ticdc/downstreamadapter/sink/mock"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/stretchr/testify/require"
)

func newWatermarkTestManager(t *testing.T, mode int64) *DispatcherManager {
	t.Helper()
	manager := createTestManager(t)
	if common.IsRedoMode(mode) {
		manager.redoEnabled = true
		manager.redoReady.Store(true)
		manager.redoSink = manager.sink
		manager.redoQuota = manager.sinkQuota
		manager.redoDispatcherMap = newDispatcherMap[*dispatcher.RedoDispatcher]()
		manager.redoSchemaIDToDispatchers = dispatcher.NewSchemaIDToDispatchers()
		manager.metricRedoEventDispatcherCount = eventDispatcherGauge.WithLabelValues("default", "test", "redoDispatcher")
		manager.sink.(*mock.MockSink).EXPECT().BatchCount().Return(0).AnyTimes()
		manager.sink.(*mock.MockSink).EXPECT().BatchBytes().Return(0).AnyTimes()
	}
	return manager
}

func addWatermarkTestDispatcher(manager *DispatcherManager, mode int64, span *heartbeatpb.TableSpan, startTs uint64) dispatcher.Dispatcher {
	id := common.NewDispatcherID()
	var d dispatcher.Dispatcher
	if common.IsRedoMode(mode) {
		rd := dispatcher.NewRedoDispatcher(id, span, startTs, 0, manager.redoSchemaIDToDispatchers,
			false, false, 0, 0, manager.sink, manager.sharedInfo)
		rd.SetSeq(manager.redoDispatcherMap.Set(id, rd))
		d = rd
	} else {
		ed := dispatcher.NewEventDispatcher(id, span, startTs, 0, manager.schemaIDToDispatchers,
			false, false, 0, manager.sink, manager.sharedInfo, false, nil)
		ed.SetSeq(manager.dispatcherMap.Set(id, ed))
		d = ed
	}
	d.SetComponentStatus(heartbeatpb.ComponentState_Working)
	return d
}

func TestFullHeartbeatWatermarkCoversWorkingDispatchers(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := newWatermarkTestManager(t, mode)
			span := common.TableIDToComparableSpan(1, 1)
			addWatermarkTestDispatcher(manager, mode, &span, 500)
			cached := &manager.latestWatermark
			var targetMap any = manager.dispatcherMap
			if common.IsRedoMode(mode) {
				cached = &manager.latestRedoWatermark
				targetMap = manager.redoDispatcherMap
			}
			cached.Set(&heartbeatpb.Watermark{Seq: 1, CheckpointTs: 500, ResolvedTs: 500})
			var joined dispatcher.Dispatcher
			const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/afterReadDispatcherMapSeq"
			require.NoError(t, failpoint.EnableCall(point, func(observed any) {
				if observed != targetMap || joined != nil {
					return
				}
				newSpan := common.TableIDToComparableSpan(1, 2)
				joined = addWatermarkTestDispatcher(manager, mode, &newSpan, 100)
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })

			request := manager.aggregateDispatcherHeartbeats(true)
			if joined == nil {
				t.Skip("requires failpoint instrumentation")
			}
			foundWorking := false
			for _, status := range request.Statuses {
				if common.NewDispatcherIDFromPB(status.ID) == joined.GetId() {
					foundWorking = status.ComponentStatus == heartbeatpb.ComponentState_Working
				}
			}
			require.True(t, foundWorking)
			watermark := request.Watermark
			if common.IsRedoMode(mode) {
				watermark = request.RedoWatermark
			}
			require.Equal(t, uint64(100), watermark.CheckpointTs)
			require.Equal(t, uint64(2), watermark.Seq, "Working must replace the maintainer's previous (seq=1, checkpoint=500) watermark")
			require.Equal(t, watermark, cached.Get())
		})
	}
}

func TestMergeActivationDoesNotResurrectRemovedDispatcher(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		for _, removalCompleted := range []bool{false, true} {
			phase := "requested"
			if removalCompleted {
				phase = "cleaned"
			}
			t.Run(common.StringMode(mode)+"/"+phase, func(t *testing.T) {
				manager := newWatermarkTestManager(t, mode)
				span := common.TableIDToComparableSpan(1, 1)
				middle := append(append([]byte(nil), span.StartKey...), 0x80)
				left, right := span, span
				left.EndKey = middle
				right.StartKey = middle
				source1 := addWatermarkTestDispatcher(manager, mode, &left, 300)
				source2 := addWatermarkTestDispatcher(manager, mode, &right, 200)
				mergedID := common.NewDispatcherID()
				ids := []common.DispatcherID{source1.GetId(), source2.GetId()}
				var task *MergeCheckTask
				getSeq := manager.dispatcherMap.GetSeq
				getTarget := func() (dispatcher.Dispatcher, bool) {
					d, ok := manager.dispatcherMap.Get(mergedID)
					return d, ok
				}
				if common.IsRedoMode(mode) {
					task = manager.mergeRedoDispatcher(ids, mergedID)
					getSeq = manager.redoDispatcherMap.GetSeq
					getTarget = func() (dispatcher.Dispatcher, bool) {
						d, ok := manager.redoDispatcherMap.Get(mergedID)
						return d, ok
					}
				} else {
					task = manager.mergeEventDispatcher(ids, mergedID)
				}
				require.NotNil(t, task)
				t.Cleanup(task.Cancel)
				target := task.mergedDispatcher
				generation := getSeq()
				ec := appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector)
				t.Cleanup(func() {
					if ec.HasDispatcher(mergedID) {
						ec.RemoveDispatcher(target)
					}
					if !target.GetRemovingStatus() {
						target.Remove()
					}
				})
				removedDuringActivation := false
				finishRemoval := func(d dispatcher.Dispatcher) {
					d.Remove()
					request := manager.aggregateDispatcherHeartbeats(false)
					stoppedCount := 0
					for _, status := range request.Statuses {
						if common.NewDispatcherIDFromPB(status.ID) == mergedID {
							require.Equal(t, heartbeatpb.ComponentState_Stopped, status.ComponentStatus)
							stoppedCount++
						}
					}
					require.Equal(t, 1, stoppedCount)
					_, exists := getTarget()
					require.False(t, exists)
				}
				const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/beforeActivateMergedDispatcher"
				require.NoError(t, failpoint.EnableCall(point, func(d dispatcher.Dispatcher) {
					require.Equal(t, mergedID, d.GetId())
					manager.writePathMu.Lock()
					d.SetTryRemoving()
					manager.writePathMu.Unlock()
					ec.RemoveDispatcher(d)
					if removalCompleted {
						finishRemoval(d)
					}
					removedDuringActivation = true
				}))
				t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
				if common.IsRedoMode(mode) {
					doMerge(task, manager.redoDispatcherMap)
				} else {
					doMerge(task, manager.dispatcherMap)
				}
				if !removedDuringActivation {
					t.Skip("requires failpoint instrumentation")
				}
				require.Equal(t, generation, getSeq(), "a removal that wins must abort activation before advancing the generation")
				if !removalCompleted {
					_, exists := getTarget()
					require.True(t, exists)
					finishRemoval(target)
				}
				_, exists := getTarget()
				require.False(t, exists, "activation must not store the removed target again")
				require.False(t, ec.HasDispatcher(mergedID))
				require.Equal(t, heartbeatpb.ComponentState_Working, source1.GetComponentStatus())
				require.False(t, source1.GetRemovingStatus())
				require.Equal(t, heartbeatpb.ComponentState_Working, source2.GetComponentStatus())
				require.False(t, source2.GetRemovingStatus())
				request := manager.aggregateDispatcherHeartbeats(false)
				for _, status := range request.Statuses {
					require.NotEqual(t, mergedID, common.NewDispatcherIDFromPB(status.ID), "removed target must not report Stopped again")
				}
				require.Empty(t, manager.sharedInfo.GetStatusesChan(), "abort must not emit another Stopped for an already removed target")
			})
		}
	}
}
