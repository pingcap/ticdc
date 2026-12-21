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
	"time"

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
		manager.redoDispatcherMap.Set(id, rd)
		d = rd
	} else {
		ed := dispatcher.NewEventDispatcher(id, span, startTs, 0, manager.schemaIDToDispatchers,
			false, false, 0, manager.sink, manager.sharedInfo, false, nil)
		manager.dispatcherMap.Set(id, ed)
		d = ed
	}
	d.SetComponentStatus(heartbeatpb.ComponentState_Working)
	return d
}

func TestHasDispatchersForDiskFullReport(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := newWatermarkTestManager(t, mode)
			require.False(t, manager.HasDispatchers())
			span := common.TableIDToComparableSpan(1, 1)
			d := addWatermarkTestDispatcher(manager, mode, &span, 100)
			require.True(t, manager.HasDispatchers())
			d.SetComponentStatus(heartbeatpb.ComponentState_Stopped)
			require.False(t, manager.HasDispatchers())
		})
	}
}

func TestFullHeartbeatUsesComponentStatusSnapshot(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := newWatermarkTestManager(t, mode)
			span := common.TableIDToComparableSpan(1, 1)
			target := addWatermarkTestDispatcher(manager, mode, &span, 100)
			target.SetComponentStatus(heartbeatpb.ComponentState_Initializing)
			advanced := false
			const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/afterReadDispatcherHeartbeat"
			require.NoError(t, failpoint.EnableCall(point, func(d dispatcher.Dispatcher) {
				if d == target {
					target.SetComponentStatus(heartbeatpb.ComponentState_Working)
					advanced = true
				}
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
			request := manager.aggregateDispatcherHeartbeats(true)
			if !advanced {
				t.Skip("requires failpoint instrumentation")
			}
			require.Empty(t, request.Statuses, "an Initializing snapshot must be withheld even if the live state has advanced")
			request = manager.aggregateDispatcherHeartbeats(true)
			require.Len(t, request.Statuses, 1)
			require.Equal(t, heartbeatpb.ComponentState_Working, request.Statuses[0].ComponentStatus)
			require.Equal(t, mode, request.Statuses[0].Mode)
		})
	}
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
			scans := 0
			const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/beforeDispatcherMapScan"
			require.NoError(t, failpoint.EnableCall(point, func(observed any) {
				if observed != targetMap {
					return
				}
				scans++
				if joined != nil {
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
			require.Equal(t, 1, scans, "a generation change must not trigger another full scan")
		})
	}
}

func TestFullHeartbeatWatermarkCoversDispatcherAddedDuringScan(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := newWatermarkTestManager(t, mode)
			span := common.TableIDToComparableSpan(1, 1)
			first := addWatermarkTestDispatcher(manager, mode, &span, 500)
			manager.aggregateDispatcherHeartbeats(false)
			var joined dispatcher.Dispatcher
			const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/afterReadDispatcherHeartbeat"
			require.NoError(t, failpoint.EnableCall(point, func(observed dispatcher.Dispatcher) {
				if observed == first && joined == nil {
					joined = addWatermarkTestDispatcher(manager, mode, &span, 100)
				}
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
			request := manager.aggregateDispatcherHeartbeats(true)
			if joined == nil {
				t.Skip("requires failpoint instrumentation")
			}
			watermark := request.Watermark
			if common.IsRedoMode(mode) {
				watermark = request.RedoWatermark
			}
			require.Equal(t, uint64(2), watermark.Seq)
			require.Equal(t, uint64(100), watermark.CheckpointTs)
			// Range may see or miss an entry added during iteration. Either outcome
			// must cover its initial progress; the next full heartbeat must report it.
			found := false
			for _, status := range manager.aggregateDispatcherHeartbeats(true).Statuses {
				if common.NewDispatcherIDFromPB(status.ID) == joined.GetId() {
					require.Equal(t, heartbeatpb.ComponentState_Working, status.ComponentStatus)
					found = true
				}
			}
			require.True(t, found)
		})
	}
}

func TestMergeRollbackKeepsRetryJournal(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := newWatermarkTestManager(t, mode)
			span := common.TableIDToComparableSpan(1, 1)
			middle := append(append([]byte(nil), span.StartKey...), 0x80)
			left, right := span, span
			left.EndKey, right.StartKey = middle, middle
			source1 := addWatermarkTestDispatcher(manager, mode, &left, 300)
			source2 := addWatermarkTestDispatcher(manager, mode, &right, 200)
			ids := []common.DispatcherID{source1.GetId(), source2.GetId()}
			mergedID := common.NewDispatcherID()
			req := &heartbeatpb.MergeDispatcherRequest{
				ChangefeedID:       manager.changefeedID.ToPB(),
				DispatcherIDs:      []*heartbeatpb.DispatcherID{ids[0].ToPB(), ids[1].ToPB()},
				MergedDispatcherID: mergedID.ToPB(), Mode: mode, MaintainerEpoch: 1,
			}
			originalOperator := manager.trackMergeOperator(req)
			task := manager.MergeDispatcher(ids, mergedID, mode)
			require.NotNil(t, task)
			task.Cancel()
			target := task.mergedDispatcher
			ec := appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector)
			abort := func() { abortMerge(task, manager.dispatcherMap, manager.sink.SinkType(), "test_retry") }
			if common.IsRedoMode(mode) {
				abort = func() { abortMerge(task, manager.redoDispatcherMap, manager.redoSink.SinkType(), "test_retry") }
			}
			target.SetTryRemoving()
			ec.RemoveDispatcher(target)
			target.Remove()
			manager.aggregateDispatcherHeartbeats(false)
			var retry *MergeCheckTask
			t.Cleanup(func() {
				items := []dispatcher.Dispatcher{source1, source2, target}
				if retry != nil {
					items = append(items, retry.mergedDispatcher)
				}
				for _, d := range items {
					ec.RemoveDispatcher(d)
					d.Remove()
				}
			})
			const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/afterRestoreMergeSources"
			require.NoError(t, failpoint.EnableCall(point, func(d dispatcher.Dispatcher) {
				require.Same(t, target, d)
				require.Nil(t, retry)
				require.Equal(t, heartbeatpb.ComponentState_Working, source1.GetComponentStatus())
				req.MaintainerEpoch = 2
				manager.trackMergeOperator(req)
				retry = manager.MergeDispatcher(ids, mergedID, mode)
				require.NotNil(t, retry)
				retry.Cancel()
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
			abort()
			if retry == nil {
				t.Skip("requires failpoint instrumentation")
			}
			check := func() {
				operators := manager.GetMergeOperators()
				require.Len(t, operators, 1, "old rollback must keep the retry's bootstrap evidence")
				require.Equal(t, uint64(2), operators[0].MaintainerEpoch)
				require.Equal(t, heartbeatpb.ComponentState_WaitingMerge, source1.GetComponentStatus())
			}
			check()
			abort() // A stale execution must not restore sources owned by the retry.
			check()
			ec.RemoveDispatcher(retry.mergedDispatcher)
			retry.mergedDispatcher.SetTryRemoving()
			retry.mergedDispatcher.Remove()
			manager.aggregateDispatcherHeartbeats(false)
			abort() // The journal still identifies the retry after its target disappears.
			manager.maybeCleanupMergeOperator(originalOperator)
			check()
		})
	}
}

func TestTrackMergeOperatorForRemovingTarget(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		for _, state := range []heartbeatpb.ComponentState{
			heartbeatpb.ComponentState_Preparing, heartbeatpb.ComponentState_MergeReady,
			heartbeatpb.ComponentState_Initializing, heartbeatpb.ComponentState_Working,
		} {
			t.Run(common.StringMode(mode)+"/"+state.String(), func(t *testing.T) {
				manager := newWatermarkTestManager(t, mode)
				span := common.TableIDToComparableSpan(1, 1)
				target := addWatermarkTestDispatcher(manager, mode, &span, 100)
				target.SetComponentStatus(state)
				req := &heartbeatpb.MergeDispatcherRequest{
					ChangefeedID:       manager.changefeedID.ToPB(),
					MergedDispatcherID: target.GetId().ToPB(), Mode: mode, MaintainerEpoch: 1,
				}
				manager.trackMergeOperator(req)
				target.SetTryRemoving()
				req.MaintainerEpoch = 2
				operator := manager.trackMergeOperator(req)
				operators := manager.GetMergeOperators()
				require.Len(t, operators, 1)
				if state == heartbeatpb.ComponentState_Preparing || state == heartbeatpb.ComponentState_MergeReady {
					require.Nil(t, operator)
					require.Equal(t, uint64(1), operators[0].MaintainerEpoch, "keep existing evidence until rollback completes")
				} else {
					require.NotNil(t, operator)
					require.Equal(t, uint64(2), operators[0].MaintainerEpoch, "committed merge evidence must remain trackable")
				}
			})
		}
	}
}

func TestMergeRollbackDoesNotRecreateJournal(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		for _, state := range []heartbeatpb.ComponentState{heartbeatpb.ComponentState_Preparing, heartbeatpb.ComponentState_MergeReady} {
			for _, removeDuringRequest := range []bool{false, true} {
				phase := "targetVisible"
				if removeDuringRequest {
					phase = "targetCleanedDuringRequest"
				}
				t.Run(common.StringMode(mode)+"/"+state.String()+"/"+phase, func(t *testing.T) {
					manager := newWatermarkTestManager(t, mode)
					require.True(t, manager.TryUpdateMaintainer("maintainer", 1))
					span := common.TableIDToComparableSpan(1, 1)
					middle := append(append([]byte(nil), span.StartKey...), 0x80)
					left, right := span, span
					left.EndKey, right.StartKey = middle, middle
					source1 := addWatermarkTestDispatcher(manager, mode, &left, 300)
					source2 := addWatermarkTestDispatcher(manager, mode, &right, 200)
					mergedID := common.NewDispatcherID()
					ids := []common.DispatcherID{source1.GetId(), source2.GetId()}
					req := &heartbeatpb.MergeDispatcherRequest{
						ChangefeedID:       manager.changefeedID.ToPB(),
						DispatcherIDs:      []*heartbeatpb.DispatcherID{ids[0].ToPB(), ids[1].ToPB()},
						MergedDispatcherID: mergedID.ToPB(), Mode: mode, MaintainerEpoch: 1,
					}
					manager.trackMergeOperator(req)
					task := manager.MergeDispatcher(ids, mergedID, mode)
					require.NotNil(t, task)
					task.Cancel()
					target := task.mergedDispatcher
					target.SetComponentStatus(state)
					getTarget := func() (dispatcher.Dispatcher, bool) {
						if common.IsRedoMode(mode) {
							return manager.redoDispatcherMap.Get(mergedID)
						}
						return manager.dispatcherMap.Get(mergedID)
					}
					ec := appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector)
					t.Cleanup(func() {
						manager.closed.Store(true)
						items := []dispatcher.Dispatcher{source1, source2, target}
						if current, exists := getTarget(); exists && current != target {
							items = append(items, current)
						}
						for _, d := range items {
							ec.RemoveDispatcher(d)
							d.Remove()
						}
					})
					if removeDuringRequest {
						target.SetTryRemoving()
						const trackPoint = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/afterTrackMergeOperator"
						require.NoError(t, failpoint.EnableCall(trackPoint, func(operator *mergeOperator) {
							if operator == nil {
								ec.RemoveDispatcher(target)
								target.Remove()
								manager.aggregateDispatcherHeartbeats(false)
							}
						}))
						t.Cleanup(func() { require.NoError(t, failpoint.Disable(trackPoint)) })
					}
					injected := false
					const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/afterRestoreMergeSources"
					require.NoError(t, failpoint.EnableCall(point, func(d dispatcher.Dispatcher) {
						injected = true
						current, exists := getTarget()
						require.True(t, exists)
						require.Same(t, d, current)
						require.Equal(t, heartbeatpb.ComponentState_Working, source1.GetComponentStatus())
						handler := &MergeDispatcherRequestHandler{}
						handler.Handle(manager, NewMergeDispatcherRequest("maintainer", req))
						require.Empty(t, manager.GetMergeOperators(), "a duplicate request must not revive an aborted journal")
						if removeDuringRequest {
							_, exists = getTarget()
							require.False(t, exists, "rejected tracking must not create an unjournaled retry")
						}
					}))
					t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
					if common.IsRedoMode(mode) {
						abortMerge(task, manager.redoDispatcherMap, manager.redoSink.SinkType(), "test_duplicate")
					} else {
						abortMerge(task, manager.dispatcherMap, manager.sink.SinkType(), "test_duplicate")
					}
					if !injected {
						t.Skip("requires failpoint instrumentation")
					}
					target.Remove()
					manager.aggregateDispatcherHeartbeats(false)
					manager.aggregateDispatcherHeartbeats(false)
					require.Empty(t, manager.GetMergeOperators())
					require.Equal(t, heartbeatpb.ComponentState_Working, source1.GetComponentStatus())
				})
			}
		}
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
				task.Cancel()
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

func TestRemovedPreparingDispatcherReportsStopped(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		for _, state := range []heartbeatpb.ComponentState{heartbeatpb.ComponentState_Preparing, heartbeatpb.ComponentState_MergeReady} {
			for _, complete := range []bool{false, true} {
				kind := "incremental"
				if complete {
					kind = "complete"
				}
				t.Run(common.StringMode(mode)+"/"+state.String()+"/"+kind, func(t *testing.T) {
					manager := newWatermarkTestManager(t, mode)
					span := common.TableIDToComparableSpan(1, 1)
					addWatermarkTestDispatcher(manager, mode, &span, 500)
					pendingSpan := common.TableIDToComparableSpan(1, 2)
					target := addWatermarkTestDispatcher(manager, mode, &pendingSpan, 1)
					target.SetComponentStatus(state)
					target.SetTryRemoving()
					target.Remove()

					request := manager.aggregateDispatcherHeartbeats(complete)
					stoppedCount := 0
					for _, status := range request.Statuses {
						if common.NewDispatcherIDFromPB(status.ID) == target.GetId() {
							require.Equal(t, heartbeatpb.ComponentState_Stopped, status.ComponentStatus)
							require.Equal(t, mode, status.Mode)
							stoppedCount++
						}
					}
					require.Equal(t, 1, stoppedCount, "an early removal must finish before merge activation")
					watermark := request.Watermark
					if common.IsRedoMode(mode) {
						_, exists := manager.redoDispatcherMap.Get(target.GetId())
						require.False(t, exists)
						watermark = request.RedoWatermark
					} else {
						_, exists := manager.dispatcherMap.Get(target.GetId())
						require.False(t, exists)
					}
					require.Equal(t, uint64(500), watermark.CheckpointTs, "provisional progress must not constrain the aggregate")
					require.Equal(t, uint64(500), watermark.ResolvedTs)
					for _, status := range manager.aggregateDispatcherHeartbeats(complete).Statuses {
						require.NotEqual(t, target.GetId(), common.NewDispatcherIDFromPB(status.ID))
					}
				})
			}
		}
	}
}

func TestAbortMergeDoesNotRestoreRemovedSource(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		for _, fenced := range []bool{false, true} {
			phase := "removal"
			if fenced {
				phase = "fenced"
			}
			t.Run(common.StringMode(mode)+"/"+phase, func(t *testing.T) {
				manager := newWatermarkTestManager(t, mode)
				span := common.TableIDToComparableSpan(1, 1)
				middle := append(append([]byte(nil), span.StartKey...), 0x80)
				left, right := span, span
				left.EndKey, right.StartKey = middle, middle
				source1 := addWatermarkTestDispatcher(manager, mode, &left, 300)
				source2 := addWatermarkTestDispatcher(manager, mode, &right, 200)
				ids := []common.DispatcherID{source1.GetId(), source2.GetId()}
				mergedID := common.NewDispatcherID()
				var task *MergeCheckTask
				if common.IsRedoMode(mode) {
					task = manager.mergeRedoDispatcher(ids, mergedID)
				} else {
					task = manager.mergeEventDispatcher(ids, mergedID)
				}
				require.NotNil(t, task)
				task.Cancel()
				target := task.mergedDispatcher
				// The target is already being removed; rollback only needs to restore sources.
				target.SetTryRemoving()
				ec := appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector)
				t.Cleanup(func() {
					for _, d := range []dispatcher.Dispatcher{source1, source2, target} {
						if ec.HasDispatcher(d.GetId()) {
							ec.RemoveDispatcher(d)
						}
						if !d.GetRemovingStatus() {
							d.Remove()
						}
					}
				})

				injected := false
				removed := make(chan struct{})
				const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/beforeRestoreMergeSource"
				require.NoError(t, failpoint.EnableCall(point, func(d dispatcher.Dispatcher) {
					if d.GetId() != source1.GetId() {
						return
					}
					injected = true
					locked := !manager.writePathMu.TryLock()
					if !locked {
						manager.writePathMu.Unlock()
					}
					go func() {
						defer close(removed)
						if common.IsRedoMode(mode) {
							removeDispatcher(manager, d.GetId(), manager.redoDispatcherMap, manager.redoSink.SinkType())
						} else {
							removeDispatcher(manager, d.GetId(), manager.dispatcherMap, manager.sink.SinkType())
						}
					}()
					// Without the lifecycle lock, complete removal in the gap between
					// the source check and AddDispatcher. With the lock held, removal
					// must run after restoration and detach the source last.
					if !locked {
						select {
						case <-removed:
						case <-time.After(5 * time.Second):
							t.Fatal("removal did not complete during the unlocked rollback gap")
						}
					}
				}))
				t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
				manager.writePathMu.Lock()
				manager.writePathClosed.Store(fenced)
				manager.writePathMu.Unlock()
				if common.IsRedoMode(mode) {
					abortMerge(task, manager.redoDispatcherMap, manager.redoSink.SinkType(), "test_removal")
				} else {
					abortMerge(task, manager.dispatcherMap, manager.sink.SinkType(), "test_removal")
				}
				if fenced {
					require.False(t, ec.HasDispatcher(source1.GetId()), "fenced write paths must not register sources")
					require.False(t, ec.HasDispatcher(source2.GetId()))
					return
				}
				if !injected {
					t.Skip("requires failpoint instrumentation")
				}
				select {
				case <-removed:
				case <-time.After(5 * time.Second):
					t.Fatal("removal did not finish after rollback")
				}
				require.True(t, source1.GetTryRemoving())
				require.False(t, ec.HasDispatcher(source1.GetId()), "rollback must not register a source after its removal")
				require.True(t, ec.HasDispatcher(source2.GetId()), "the healthy source must still resume")
				require.Equal(t, heartbeatpb.ComponentState_Working, source2.GetComponentStatus())
			})
		}
	}
}

func TestMergeAbortBeforeCommitKeepsTargetMergeReady(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		for _, reason := range []string{"sourceMissing", "sourceRemoving", "fenced"} {
			t.Run(common.StringMode(mode)+"/"+reason, func(t *testing.T) {
				manager := newWatermarkTestManager(t, mode)
				span := common.TableIDToComparableSpan(1, 1)
				middle := append(append([]byte(nil), span.StartKey...), 0x80)
				left, right := span, span
				left.EndKey, right.StartKey = middle, middle
				source1 := addWatermarkTestDispatcher(manager, mode, &left, 300)
				source2 := addWatermarkTestDispatcher(manager, mode, &right, 200)
				ids := []common.DispatcherID{source1.GetId(), source2.GetId()}
				mergedID := common.NewDispatcherID()
				var task *MergeCheckTask
				getSeq := manager.dispatcherMap.GetSeq
				if common.IsRedoMode(mode) {
					task = manager.mergeRedoDispatcher(ids, mergedID)
					getSeq = manager.redoDispatcherMap.GetSeq
				} else {
					task = manager.mergeEventDispatcher(ids, mergedID)
				}
				require.NotNil(t, task)
				task.Cancel()
				target := task.mergedDispatcher
				target.SetComponentStatus(heartbeatpb.ComponentState_MergeReady)
				generation := getSeq()
				ec := appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector)
				t.Cleanup(func() {
					for _, d := range []dispatcher.Dispatcher{source1, source2, target} {
						if ec.HasDispatcher(d.GetId()) {
							ec.RemoveDispatcher(d)
						}
						if !d.GetRemovingStatus() {
							d.Remove()
						}
					}
				})
				injected := false
				var beforeCheck heartbeatpb.ComponentState
				const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/beforeActivateMergedDispatcher"
				require.NoError(t, failpoint.EnableCall(point, func(d dispatcher.Dispatcher) {
					require.Equal(t, mergedID, d.GetId())
					beforeCheck = d.GetComponentStatus()
					manager.writePathMu.Lock()
					if reason == "fenced" {
						manager.writePathClosed.Store(true)
					} else {
						source1.SetTryRemoving()
					}
					manager.writePathMu.Unlock()
					if reason == "sourceMissing" {
						source1.Remove()
						manager.aggregateDispatcherHeartbeats(false)
					}
					injected = true
				}))
				t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
				if common.IsRedoMode(mode) {
					doMerge(task, manager.redoDispatcherMap)
				} else {
					doMerge(task, manager.dispatcherMap)
				}
				if !injected {
					t.Skip("requires failpoint instrumentation")
				}
				require.Equal(t,
					[]heartbeatpb.ComponentState{heartbeatpb.ComponentState_MergeReady, heartbeatpb.ComponentState_MergeReady},
					[]heartbeatpb.ComponentState{beforeCheck, target.GetComponentStatus()},
					"bootstrap must never observe a committed target when final activation checks abort")
				require.Equal(t, generation, getSeq())
				if reason != "fenced" {
					require.True(t, target.GetTryRemoving())
					require.Equal(t, heartbeatpb.ComponentState_Working, source2.GetComponentStatus())
					require.True(t, ec.HasDispatcher(source2.GetId()))
					require.False(t, ec.HasDispatcher(source1.GetId()))
				}
			})
		}
	}
}
