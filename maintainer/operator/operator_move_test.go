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

package operator

import (
	"maps"
	"math"
	"testing"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/maintainer/span"
	"github.com/pingcap/ticdc/maintainer/testutil"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/stretchr/testify/require"
)

func setupTestEnvironment(t *testing.T) (*span.Controller, common.ChangeFeedID, *replica.SpanReplication, node.ID, node.ID) {
	nodeManager := watcher.NewNodeManager(nil, nil)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)

	regionCache := testutil.NewMockRegionCache()
	appcontext.SetService(appcontext.RegionCache, regionCache)

	changefeedID := common.NewChangeFeedIDWithName("test-changefeed", common.DefaultKeyspaceName)
	dispatcherID := common.NewDispatcherID()

	tableSpan := testutil.GetTableSpanByID(100)
	status := &heartbeatpb.TableSpanStatus{
		ID:              dispatcherID.ToPB(),
		ComponentStatus: heartbeatpb.ComponentState_Working,
		CheckpointTs:    1000,
	}

	nodeA := node.ID("node-a")
	nodeB := node.ID("node-b")

	ddlDispatcherID := common.NewDispatcherID()
	ddlSpan := replica.NewWorkingSpanReplication(
		changefeedID,
		ddlDispatcherID,
		common.DDLSpanSchemaID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID),
		&heartbeatpb.TableSpanStatus{
			ID:              ddlDispatcherID.ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1,
		},
		nodeA,
		false,
	)

	refresher := replica.NewRegionCountRefresher(changefeedID, time.Minute)
	spanController := span.NewController(changefeedID, ddlSpan, nil, nil, refresher, common.DefaultKeyspaceID, common.DefaultMode)

	replicaSet := replica.NewWorkingSpanReplication(
		changefeedID,
		dispatcherID,
		1,
		tableSpan,
		status,
		nodeA,
		false,
	)

	return spanController, changefeedID, replicaSet, nodeA, nodeB
}

// TestMoveOperator_DestNodeRemovedBeforeOriginStopped tests the scenario where:
// 1. Dispatcher 'a' is on node A, maintainer is also on node A
// 2. A move operation is initiated to move 'a' from node A to node B
// 3. Before node A reports non-working status, node B is removed
// 4. Verify that the move is aborted and the span is marked absent after origin is stopped
func TestMoveOperator_DestNodeRemovedBeforeOriginStopped(t *testing.T) {
	spanController, _, replicaSet, nodeA, nodeB := setupTestEnvironment(t)
	spanController.AddReplicatingSpan(replicaSet)

	op := NewMoveDispatcherOperator(spanController, replicaSet, nodeA, nodeB, 7)
	require.NotNil(t, op)

	op.Start()
	require.False(t, op.IsFinished())

	require.Equal(t, moveStateRemoveOrigin, op.state)

	op.OnNodeRemove(nodeB)

	require.Equal(t, moveStateAbortRemoveOrigin, op.state)
	require.Equal(t, nodeB, op.dest)
	require.Equal(t, nodeA, op.origin)

	msg := op.Schedule()
	require.NotNil(t, msg)
	require.Equal(t, messaging.TypeScheduleDispatcherRequest, msg.Type)
	scheduleMsg, ok := msg.Message[0].(*heartbeatpb.ScheduleDispatcherRequest)
	require.True(t, ok)
	require.Equal(t, heartbeatpb.ScheduleAction_Remove, scheduleMsg.ScheduleAction)
	require.Equal(t, replicaSet.ID.ToPB(), scheduleMsg.Config.DispatcherID)
	require.Equal(t, uint64(7), scheduleMsg.MaintainerEpoch)

	absentSizeBefore := spanController.GetAbsentSize()
	nonWorkingStatus := &heartbeatpb.TableSpanStatus{
		ID:              replicaSet.ID.ToPB(),
		ComponentStatus: heartbeatpb.ComponentState_Stopped,
		CheckpointTs:    1500,
	}
	op.Check(nodeA, nonWorkingStatus)
	require.True(t, op.IsFinished())
	require.Equal(t, absentSizeBefore+1, spanController.GetAbsentSize())
	require.Equal(t, "", replicaSet.GetNodeID().String())
}

// TestMoveOperator_DestNodeRemovedAfterOriginStopped tests the scenario where:
// 1. Dispatcher 'a' is on node A, maintainer is also on node A
// 2. A move operation is initiated to move 'a' from node A to node B
// 3. Node A reports non-working status first
// 4. Then node B is removed
// 5. Verify that the span is marked as absent for rescheduling
func TestMoveOperator_DestNodeRemovedAfterOriginStopped(t *testing.T) {
	spanController, _, replicaSet, nodeA, nodeB := setupTestEnvironment(t)
	spanController.AddReplicatingSpan(replicaSet)

	op := NewMoveDispatcherOperator(spanController, replicaSet, nodeA, nodeB, 7)
	require.NotNil(t, op)

	op.Start()
	require.False(t, op.IsFinished())

	nonWorkingStatus := &heartbeatpb.TableSpanStatus{
		ID:              replicaSet.ID.ToPB(),
		ComponentStatus: heartbeatpb.ComponentState_Stopped,
		CheckpointTs:    1500,
	}
	op.Check(nodeA, nonWorkingStatus)
	require.Equal(t, moveStateAddDest, op.state)

	absentSizeBefore := spanController.GetAbsentSize()
	op.OnNodeRemove(nodeB)

	require.True(t, op.IsFinished())
	require.Equal(t, absentSizeBefore+1, spanController.GetAbsentSize())
	require.Equal(t, "", replicaSet.GetNodeID().String())
}

func setupSuccessfulMove(t *testing.T, selfMove bool) (*Controller, *MoveDispatcherOperator) {
	t.Helper()
	appcontext.SetService(appcontext.MessageCenter, messaging.NewMockMessageCenter())
	sc, changefeedID, replicaSet, nodeA, nodeB := setupTestEnvironment(t)
	sc.AddReplicatingSpan(replicaSet)
	oc := NewOperatorController(changefeedID, sc, 1, common.DefaultMode)
	setAliveNodes(oc.nodeManager, map[node.ID]*node.Info{nodeA: {ID: nodeA}, nodeB: {ID: nodeB}})

	dest := nodeB
	if selfMove {
		dest = nodeA
	}
	op := NewMoveDispatcherOperator(sc, replicaSet, nodeA, dest, 7)
	require.True(t, oc.AddOperator(op))
	if !selfMove {
		oc.UpdateOperatorStatus(op.ID(), nodeA, &heartbeatpb.TableSpanStatus{
			ID:              op.ID().ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Stopped,
			CheckpointTs:    1500,
		})
		oc.UpdateOperatorStatus(op.ID(), dest, &heartbeatpb.TableSpanStatus{
			ID:              op.ID().ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1500,
		})
	}
	require.Equal(t, moveStateDoneSuccess, op.state)
	require.Equal(t, dest, replicaSet.GetNodeID())
	return oc, op
}

func TestMoveOperatorDestinationRemovedAfterSuccess(t *testing.T) {
	for _, tc := range []struct {
		name            string
		selfMove        bool
		afterPostFinish bool
		afterExecute    bool
		wantCheckpoint  uint64
	}{
		{name: "before PostFinish", wantCheckpoint: 1500},
		{name: "after PostFinish before deletion", afterPostFinish: true, wantCheckpoint: 1500},
		{name: "after deletion", afterExecute: true, wantCheckpoint: 1500},
		{name: "self move", selfMove: true, wantCheckpoint: 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oc, op := setupSuccessfulMove(t, tc.selfMove)
			sc := oc.spanController
			if tc.afterPostFinish {
				// Simulate finalizeOperator between PostFinish and deleting the operator.
				op.PostFinish()
				require.Equal(t, 1, sc.GetReplicatingSize())
			}
			if tc.afterExecute {
				oc.Execute()
				require.Zero(t, oc.OperatorSize())
			}

			alive := maps.Clone(oc.nodeManager.GetAliveNodes())
			delete(alive, op.dest)
			setAliveNodes(oc.nodeManager, alive)
			oc.OnNodeRemoved(op.dest)
			oc.Execute()

			require.Zero(t, oc.OperatorSize())
			require.Empty(t, op.replicaSet.GetNodeID())
			require.Equal(t, 1, sc.GetAbsentSize())
			require.Zero(t, sc.GetSchedulingSize())
			require.Zero(t, sc.GetReplicatingSize())
			require.Equal(t, tc.wantCheckpoint, sc.GetMinCheckpointTsForNonReplicatingSpans(math.MaxUint64))
		})
	}
}

func TestMoveOperatorOriginRemovedAfterSuccess(t *testing.T) {
	oc, op := setupSuccessfulMove(t, false)
	setAliveNodes(oc.nodeManager, map[node.ID]*node.Info{op.dest: {ID: op.dest}})
	oc.OnNodeRemoved(op.origin)
	oc.Execute()

	require.Zero(t, oc.OperatorSize())
	require.Equal(t, op.dest, op.replicaSet.GetNodeID())
	require.Equal(t, 1, oc.spanController.GetReplicatingSize())
	require.Zero(t, oc.spanController.GetAbsentSize())
}

func TestMoveOperatorStaleDestinationRemoval(t *testing.T) {
	oc, op := setupSuccessfulMove(t, false)
	oc.Execute()

	// A notification from an old operator snapshot can arrive after the next move has rebound the span.
	nodeC := node.ID("node-c")
	oc.spanController.BindSpanToNode(op.dest, nodeC, op.replicaSet)
	op.OnNodeRemove(op.dest)
	require.Equal(t, nodeC, op.replicaSet.GetNodeID())
	require.Equal(t, 1, oc.spanController.GetSchedulingSize())
	require.Zero(t, oc.spanController.GetAbsentSize())
}

func TestMoveOperator_UsesOriginFinalCheckpointForDestination(t *testing.T) {
	spanController, _, replicaSet, nodeA, nodeB := setupTestEnvironment(t)
	spanController.AddReplicatingSpan(replicaSet)

	op := NewMoveDispatcherOperator(spanController, replicaSet, nodeA, nodeB, 7)
	op.Start()

	finalStatus := &heartbeatpb.TableSpanStatus{
		ID:              replicaSet.ID.ToPB(),
		ComponentStatus: heartbeatpb.ComponentState_Stopped,
		CheckpointTs:    1500,
	}
	op.Check(nodeA, finalStatus)

	require.Equal(t, moveStateAddDest, op.state)
	require.Equal(t, uint64(1500), replicaSet.GetStatus().CheckpointTs)

	msg := op.Schedule()
	require.NotNil(t, msg)
	require.Equal(t, nodeB.String(), msg.To.String())
	scheduleMsg, ok := msg.Message[0].(*heartbeatpb.ScheduleDispatcherRequest)
	require.True(t, ok)
	require.Equal(t, heartbeatpb.ScheduleAction_Create, scheduleMsg.ScheduleAction)
	require.Equal(t, uint64(1500), scheduleMsg.Config.StartTs)
}

// TestMoveOperator_OriginNodeRemovedBeforeOriginStopped tests the scenario where:
// 1. Dispatcher 'a' is on node A
// 2. A move operation is initiated to move 'a' from node A to node B
// 3. Before node A reports non-working status, node A is removed
// 4. Verify that the operator waits for node B to report working status before finishing
func TestMoveOperator_OriginNodeRemovedBeforeOriginStopped(t *testing.T) {
	spanController, _, replicaSet, nodeA, nodeB := setupTestEnvironment(t)

	op := NewMoveDispatcherOperator(spanController, replicaSet, nodeA, nodeB, 7)
	require.NotNil(t, op)

	op.Start()
	require.False(t, op.IsFinished())

	require.Equal(t, moveStateRemoveOrigin, op.state)

	op.OnNodeRemove(nodeA)

	require.Equal(t, moveStateAddDest, op.state)
	require.Equal(t, nodeA, op.origin)
	require.Equal(t, nodeB, op.dest)

	msg := op.Schedule()
	require.NotNil(t, msg)
	require.Equal(t, messaging.TypeScheduleDispatcherRequest, msg.Type)
	scheduleMsg, ok := msg.Message[0].(*heartbeatpb.ScheduleDispatcherRequest)
	require.True(t, ok)
	require.Equal(t, heartbeatpb.ScheduleAction_Create, scheduleMsg.ScheduleAction)
	require.Equal(t, nodeB.String(), msg.To.String())
	require.Equal(t, replicaSet.ID.ToPB(), scheduleMsg.Config.DispatcherID)

	require.False(t, op.IsFinished())

	workingStatus := &heartbeatpb.TableSpanStatus{
		ID:              replicaSet.ID.ToPB(),
		ComponentStatus: heartbeatpb.ComponentState_Working,
		CheckpointTs:    2000,
	}
	op.Check(nodeB, workingStatus)
	require.True(t, op.IsFinished())
}

// TestMoveOperator_OriginNodeRemovedAfterOriginStopped tests the scenario where:
// 1. Dispatcher 'a' is on node A
// 2. A move operation is initiated to move 'a' from node A to node B
// 3. Node A reports non-working status first
// 4. Then node A is removed
// 5. Verify that the operator waits for node B to report working status before finishing
func TestMoveOperator_OriginNodeRemovedAfterOriginStopped(t *testing.T) {
	spanController, _, replicaSet, nodeA, nodeB := setupTestEnvironment(t)

	op := NewMoveDispatcherOperator(spanController, replicaSet, nodeA, nodeB, 7)
	require.NotNil(t, op)

	op.Start()
	require.False(t, op.IsFinished())

	nonWorkingStatus := &heartbeatpb.TableSpanStatus{
		ID:              replicaSet.ID.ToPB(),
		ComponentStatus: heartbeatpb.ComponentState_Stopped,
		CheckpointTs:    1500,
	}
	op.Check(nodeA, nonWorkingStatus)
	require.Equal(t, moveStateAddDest, op.state)

	op.OnNodeRemove(nodeA)

	require.Equal(t, nodeA, op.origin)
	require.Equal(t, nodeB, op.dest)

	msg := op.Schedule()
	require.NotNil(t, msg)
	require.Equal(t, messaging.TypeScheduleDispatcherRequest, msg.Type)
	scheduleMsg, ok := msg.Message[0].(*heartbeatpb.ScheduleDispatcherRequest)
	require.True(t, ok)
	require.Equal(t, heartbeatpb.ScheduleAction_Create, scheduleMsg.ScheduleAction)
	require.Equal(t, nodeB.String(), msg.To.String())
	require.Equal(t, replicaSet.ID.ToPB(), scheduleMsg.Config.DispatcherID)

	require.False(t, op.IsFinished())

	workingStatus := &heartbeatpb.TableSpanStatus{
		ID:              replicaSet.ID.ToPB(),
		ComponentStatus: heartbeatpb.ComponentState_Working,
		CheckpointTs:    2000,
	}
	op.Check(nodeB, workingStatus)
	require.True(t, op.IsFinished())
}

func TestMoveOperator_BothNodesRemovedBeforeStartDoesNotLeaveSchedulingWithoutNodeID(t *testing.T) {
	messageCenter, _, _ := messaging.NewMessageCenterForTest(t)
	appcontext.SetService(appcontext.MessageCenter, messageCenter)

	spanController, changefeedID, replicaSet, nodeA, nodeB := setupTestEnvironment(t)
	spanController.AddReplicatingSpan(replicaSet)

	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
	setAliveNodes(nodeManager, map[node.ID]*node.Info{})

	oc := NewOperatorController(changefeedID, spanController, 1, common.DefaultMode)
	op := NewMoveDispatcherOperator(spanController, replicaSet, nodeA, nodeB, 7)
	require.True(t, oc.AddOperator(op))

	require.Equal(t, 1, spanController.GetAbsentSize())
	require.Equal(t, 0, spanController.GetSchedulingSize())
	require.Equal(t, "", replicaSet.GetNodeID().String())
}

// TestMoveOperator_DestThenOriginRemovedAbortsToAbsent tests the scenario where:
// 1. A move operation is initiated to move a span from node A to node B
// 2. Node B is removed first
// 3. Node A is removed later
// 4. Verify that the move is aborted and the span becomes absent for rescheduling
func TestMoveOperator_DestThenOriginRemovedAbortsToAbsent(t *testing.T) {
	spanController, _, replicaSet, nodeA, nodeB := setupTestEnvironment(t)
	spanController.AddReplicatingSpan(replicaSet)

	op := NewMoveDispatcherOperator(spanController, replicaSet, nodeA, nodeB, 7)
	require.NotNil(t, op)

	op.Start()
	require.False(t, op.IsFinished())

	op.OnNodeRemove(nodeB)
	require.Equal(t, moveStateAbortRemoveOrigin, op.state)
	require.False(t, op.IsFinished())

	absentSizeBefore := spanController.GetAbsentSize()
	op.OnNodeRemove(nodeA)
	require.True(t, op.IsFinished())
	require.Equal(t, absentSizeBefore+1, spanController.GetAbsentSize())

	op.PostFinish()
	require.Equal(t, absentSizeBefore+1, spanController.GetAbsentSize())
	require.Equal(t, "", replicaSet.GetNodeID().String())
}

// TestMoveOperator_TaskRemovedByDDL tests the scenario where:
// 1. A move operation is initiated
// 2. The task is removed (for example, due to DDL) while the operator is running
// 3. Verify that the operator finishes and restores the span to replicating state without running PostFinish
func TestMoveOperator_TaskRemovedByDDL(t *testing.T) {
	spanController, _, replicaSet, nodeA, nodeB := setupTestEnvironment(t)
	spanController.AddReplicatingSpan(replicaSet)

	op := NewMoveDispatcherOperator(spanController, replicaSet, nodeA, nodeB, 7)
	require.NotNil(t, op)

	op.Start()
	require.Equal(t, moveStateRemoveOrigin, op.state)
	require.Equal(t, 1, spanController.GetSchedulingSize())

	op.OnTaskRemoved()
	require.True(t, op.IsFinished())
	require.Equal(t, moveStateDoneNoPostFinish, op.state)
	require.Equal(t, 1, spanController.GetReplicatingSize())
	require.Equal(t, 0, spanController.GetSchedulingSize())
	require.Equal(t, nodeA, replicaSet.GetNodeID())
	require.Nil(t, op.Schedule())

	op.PostFinish()
	require.Equal(t, 1, spanController.GetReplicatingSize())
}
