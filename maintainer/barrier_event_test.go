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

package maintainer

import (
	"testing"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/operator"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/maintainer/span"
	"github.com/pingcap/ticdc/maintainer/testutil"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/stretchr/testify/require"
)

func TestScheduleEvent(t *testing.T) {
	testutil.SetUpTestServices(t)
	tableTriggerEventDispatcherID := common.NewDispatcherID()
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	ddlSpan := replica.NewWorkingSpanReplication(cfID, tableTriggerEventDispatcherID,
		common.DDLSpanSchemaID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID), &heartbeatpb.TableSpanStatus{
			ID:              tableTriggerEventDispatcherID.ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1,
		}, "test1", false)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	operatorController := operator.NewOperatorController(cfID, spanController, 1000, common.DefaultMode)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 1}, 1)
	event := NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked:         true,
		BlockTs:           10,
		NeedDroppedTables: &heartbeatpb.InfluencedTables{InfluenceType: heartbeatpb.InfluenceType_Normal, TableIDs: []int64{1}},
		NeedAddedTables:   []*heartbeatpb.Table{{TableID: 2, SchemaID: 1, Splitable: true}, {TableID: 3, SchemaID: 1, Splitable: true}},
	}, true, common.DefaultMode)
	event.scheduleBlockEvent()
	// drop table will be executed first
	require.Equal(t, 2, spanController.GetAbsentSize())

	event = NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		NeedDroppedTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_DB,
			SchemaID:      1,
		},
		NeedAddedTables: []*heartbeatpb.Table{{TableID: 4, SchemaID: 1, Splitable: true}},
	}, false, common.DefaultMode)
	event.scheduleBlockEvent()
	// drop table will be executed first, then add the new table
	require.Equal(t, 1, spanController.GetAbsentSize())

	event = NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		NeedDroppedTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_Normal,
			TableIDs:      []int64{4},
		},
		NeedAddedTables: []*heartbeatpb.Table{{TableID: 5, SchemaID: 1, Splitable: true}},
	}, false, common.DefaultMode)
	event.scheduleBlockEvent()
	// drop table will be executed first, then add the new table
	require.Equal(t, 1, spanController.GetAbsentSize())
}

func TestRecoverDDLBarrierAtTargetTs(t *testing.T) {
	for _, influence := range []heartbeatpb.InfluenceType{
		heartbeatpb.InfluenceType_Normal, heartbeatpb.InfluenceType_DB, heartbeatpb.InfluenceType_All,
	} {
		for _, tc := range []struct {
			name             string
			bootstrap, split bool
		}{
			{name: "bootstrap", bootstrap: true},
			{name: "heartbeat"},
			{name: "split/bootstrap", bootstrap: true, split: true},
			{name: "split/heartbeat", split: true},
		} {
			t.Run(influence.String()+"/"+tc.name, func(t *testing.T) {
				testutil.SetUpTestServices(t)
				nodes := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName).GetAliveNodes()
				nodes["writer"] = &node.Info{ID: "writer"}
				nodes["survivor"] = &node.Info{ID: "survivor"}
				const targetTs uint64 = 100
				cfID := common.NewChangefeedID4Test("default", "recovery")
				ddlID := common.NewDispatcherID()
				ddlInfo := &heartbeatpb.BootstrapTableSpan{
					ID: ddlID.ToPB(), SchemaID: common.DDLSpanSchemaID,
					Span: common.KeyspaceDDLSpan(0), CheckpointTs: targetTs,
					ComponentStatus: heartbeatpb.ComponentState_Working,
				}
				if !tc.bootstrap {
					ddlInfo.CheckpointTs = targetTs - 1
				}
				controller := &Controller{changefeedID: cfID}
				ddlSpan := controller.createSpanReplication(ddlInfo, "writer", false)
				spans := span.NewController(cfID, ddlSpan, nil, nil, nil, 0, common.DefaultMode)
				operators := operator.NewOperatorController(cfID, spans, 1000, common.DefaultMode)
				if tc.split {
					full := common.TableIDToComparableSpan(0, 1)
					middle := append(append([]byte(nil), full.StartKey...), 'a')
					spans.AddNewSpans(1, []*heartbeatpb.TableSpan{
						{TableID: 1, StartKey: full.StartKey, EndKey: middle},
						{TableID: 1, StartKey: middle, EndKey: full.EndKey},
					}, targetTs-1, true)
				} else {
					spans.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 1}, targetTs-1)
				}
				survivors := spans.GetAbsentForTest(10)
				for _, survivor := range survivors {
					spans.BindSpanToNode("", "survivor", survivor)
					spans.MarkSpanReplicating(survivor)
				}
				blocked := &heartbeatpb.State{
					IsBlocked: true, BlockTs: targetTs, Stage: heartbeatpb.BlockStage_WAITING,
					BlockTables: &heartbeatpb.InfluencedTables{
						InfluenceType: influence, SchemaID: 1, TableIDs: []int64{common.DDLSpanTableID, 1},
					},
				}
				var bootstrapSpans []*heartbeatpb.BootstrapTableSpan
				for _, survivor := range survivors {
					bootstrapSpans = append(bootstrapSpans, &heartbeatpb.BootstrapTableSpan{
						ID: survivor.ID.ToPB(), BlockState: blocked,
					})
				}
				barrier := NewBarrier(spans, operators, tc.split, map[node.ID]*heartbeatpb.MaintainerBootstrapResponse{
					"survivor": {ChangefeedID: cfID.ToPB(), Spans: bootstrapSpans},
				}, common.DefaultMode, nil)
				event, ok := barrier.blockedEvents.Get(getEventKey(targetTs, false))
				require.True(t, ok)
				if !tc.bootstrap {
					require.False(t, event.selected.Load(), "a checkpoint below T must not release the DDL")
					ddlSpan.UpdateStatus(&heartbeatpb.TableSpanStatus{
						ID: ddlID.ToPB(), CheckpointTs: targetTs,
						ComponentStatus: heartbeatpb.ComponentState_Working,
					})
				}
				messages := barrier.Resend()
				messages = append(messages, barrier.Resend()...)
				require.True(t, event.selected.Load())
				require.True(t, event.writerDispatcherAdvanced)
				foundPass := false
				for _, message := range messages {
					if message.To == "survivor" {
						status := message.Message[0].(*heartbeatpb.HeartBeatResponse).DispatcherStatuses[0]
						require.Equal(t, heartbeatpb.Action_Pass, status.Action.Action)
						require.Equal(t, targetTs, status.Action.CommitTs)
						foundPass = true
					}
				}
				require.True(t, foundPass)
				// WAITING coverage must not finish the recovered barrier before PASS.
				_, exists := barrier.blockedEvents.Get(getEventKey(targetTs, false))
				require.True(t, exists)
				barrier.checkEventFinish(event)
				_, exists = barrier.blockedEvents.Get(getEventKey(targetTs, false))
				require.True(t, exists)
				for i, survivor := range survivors {
					barrier.HandleStatus("survivor", &heartbeatpb.BlockStatusRequest{
						ChangefeedID: cfID.ToPB(),
						BlockStatuses: []*heartbeatpb.TableSpanBlockStatus{{
							ID: survivor.ID.ToPB(), State: &heartbeatpb.State{
								BlockTs: targetTs, Stage: heartbeatpb.BlockStage_DONE,
							},
						}},
					})
					_, exists = barrier.blockedEvents.Get(getEventKey(targetTs, false))
					require.Equal(t, i < len(survivors)-1, exists, "wait for every span to finish PASS")
				}
				// Checkpoint equality must not release an unfinished syncpoint.
				require.False(t, forwardBarrierEvent(ddlSpan, &BarrierEvent{commitTs: targetTs, isSyncPoint: true}))
				require.Equal(t, targetTs, ddlSpan.GetStatus().CheckpointTs)
			})
		}
	}
}

func TestRecoverDDLBarrierCompletionCoverage(t *testing.T) {
	for _, influence := range []heartbeatpb.InfluenceType{
		heartbeatpb.InfluenceType_Normal, heartbeatpb.InfluenceType_DB, heartbeatpb.InfluenceType_All,
	} {
		for _, tc := range []struct {
			name     string
			ddlStage heartbeatpb.BlockStage
			done     bool
		}{
			{name: "waiting", ddlStage: heartbeatpb.BlockStage_WAITING},
			{name: "writing", ddlStage: heartbeatpb.BlockStage_WRITING},
			{name: "writing with done", ddlStage: heartbeatpb.BlockStage_WRITING, done: true},
			{name: "done without ddl report", ddlStage: heartbeatpb.BlockStage_NONE, done: true},
		} {
			t.Run(influence.String()+"/"+tc.name, func(t *testing.T) {
				testutil.SetUpTestServices(t)
				nodes := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName).GetAliveNodes()
				nodes["writer"] = &node.Info{ID: "writer"}
				nodes["survivor"] = &node.Info{ID: "survivor"}
				const targetTs uint64 = 100
				cfID := common.NewChangefeedID4Test("default", "completion")
				ddlID := common.NewDispatcherID()
				ddlSpan := replica.NewWorkingSpanReplication(cfID, ddlID, common.DDLSpanSchemaID,
					common.KeyspaceDDLSpan(0), &heartbeatpb.TableSpanStatus{
						ID: ddlID.ToPB(), CheckpointTs: targetTs - 1,
						ComponentStatus: heartbeatpb.ComponentState_Working,
					}, "writer", false)
				spans := span.NewController(cfID, ddlSpan, nil, nil, nil, 0, common.DefaultMode)
				operators := operator.NewOperatorController(cfID, spans, 1000, common.DefaultMode)
				tableIDs := []int64{common.DDLSpanTableID, 1, 2}
				if tc.done {
					tableIDs = append(tableIDs, 3)
				}
				for _, tableID := range tableIDs[1:] {
					spans.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: tableID}, targetTs-1)
					r := spans.GetTasksByTableID(tableID)[0]
					spans.BindSpanToNode("", "survivor", r)
					spans.MarkSpanReplicating(r)
				}
				waiting := spans.GetTasksByTableID(1)[0]
				completed := spans.GetTasksByTableID(2)[0]
				completed.UpdateStatus(&heartbeatpb.TableSpanStatus{
					ID: completed.ID.ToPB(), CheckpointTs: targetTs,
					ComponentStatus: heartbeatpb.ComponentState_Working,
				})
				blocked := &heartbeatpb.InfluencedTables{InfluenceType: influence, SchemaID: 1, TableIDs: tableIDs}
				bootstrapSpan := func(id common.DispatcherID, stage heartbeatpb.BlockStage) *heartbeatpb.BootstrapTableSpan {
					return &heartbeatpb.BootstrapTableSpan{ID: id.ToPB(), BlockState: &heartbeatpb.State{
						IsBlocked: true, BlockTs: targetTs, Stage: stage, BlockTables: blocked,
					}}
				}
				responses := map[node.ID]*heartbeatpb.MaintainerBootstrapResponse{
					"survivor": {ChangefeedID: cfID.ToPB(), Spans: []*heartbeatpb.BootstrapTableSpan{
						bootstrapSpan(waiting.ID, heartbeatpb.BlockStage_WAITING),
					}},
				}
				if tc.ddlStage != heartbeatpb.BlockStage_NONE {
					responses["writer"] = &heartbeatpb.MaintainerBootstrapResponse{
						ChangefeedID: cfID.ToPB(), Spans: []*heartbeatpb.BootstrapTableSpan{bootstrapSpan(ddlID, tc.ddlStage)},
					}
				}
				if tc.done {
					done := spans.GetTasksByTableID(3)[0]
					responses["survivor"].Spans = append(responses["survivor"].Spans, bootstrapSpan(done.ID, heartbeatpb.BlockStage_DONE))
				}
				barrier := NewBarrier(spans, operators, false, responses, common.DefaultMode, nil)
				key := getEventKey(targetTs, false)
				event, exists := barrier.blockedEvents.Get(key)
				require.True(t, exists)
				require.True(t, event.selected.Load())
				require.True(t, event.writerDispatcherAdvanced)
				require.NotContains(t, event.reportedDispatchers, waiting.ID, "WAITING is not completion")
				require.NotContains(t, event.reportedDispatchers, ddlID, "WRITING is not completion")
				if tc.done {
					require.Contains(t, event.reportedDispatchers, spans.GetTasksByTableID(3)[0].ID, "preserve bootstrap DONE")
				}
				for round := 0; round < 2; round++ {
					// Drop the first PASS wave. Both recipients must remain retryable.
					event.lastResendTime = time.Now().Add(-2 * time.Second)
					event.lastStatusReceivedTime = event.lastResendTime
					recipients := make(map[node.ID]bool)
					for _, message := range barrier.Resend() {
						status := message.Message[0].(*heartbeatpb.HeartBeatResponse).DispatcherStatuses[0]
						require.Equal(t, heartbeatpb.Action_Pass, status.Action.Action)
						require.Equal(t, targetTs, status.Action.CommitTs)
						recipients[message.To] = true
					}
					require.True(t, recipients["writer"], "the isolated DDL node must receive PASS")
					require.True(t, recipients["survivor"])
					_, exists = barrier.blockedEvents.Get(key)
					require.True(t, exists, "retain the barrier until WAITING/WRITING dispatchers finish PASS")
				}
				for i, r := range []*replica.SpanReplication{waiting, ddlSpan} {
					barrier.HandleStatus(r.GetNodeID(), &heartbeatpb.BlockStatusRequest{
						ChangefeedID: cfID.ToPB(), BlockStatuses: []*heartbeatpb.TableSpanBlockStatus{{
							ID: r.ID.ToPB(), State: &heartbeatpb.State{BlockTs: targetTs, Stage: heartbeatpb.BlockStage_DONE},
						}},
					})
					_, exists = barrier.blockedEvents.Get(key)
					require.Equal(t, i == 0, exists, "finish only after both PASS acknowledgements")
				}
			})
		}
	}
}

func TestForwardDDLBarrierAtCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name       string
		checkpoint uint64
		component  heartbeatpb.ComponentState
		state      *heartbeatpb.State
		syncpoint  bool
		advanced   bool
	}{
		{name: "unfinished DDL", checkpoint: 99, component: heartbeatpb.ComponentState_Working},
		{name: "initializing at T", checkpoint: 100, component: heartbeatpb.ComponentState_Initializing},
		{name: "working at T", checkpoint: 100, component: heartbeatpb.ComponentState_Working, advanced: true},
		{
			name: "waiting DDL at T", checkpoint: 99, component: heartbeatpb.ComponentState_Working,
			state: &heartbeatpb.State{IsBlocked: true, BlockTs: 100, Stage: heartbeatpb.BlockStage_WAITING},
		},
		{
			name: "writing DDL at T", checkpoint: 99, component: heartbeatpb.ComponentState_Working,
			state: &heartbeatpb.State{IsBlocked: true, BlockTs: 100, Stage: heartbeatpb.BlockStage_WRITING},
		},
		{
			name: "recovered DDL with stale WAITING", checkpoint: 100, component: heartbeatpb.ComponentState_Working, advanced: true,
			state: &heartbeatpb.State{IsBlocked: true, BlockTs: 100, Stage: heartbeatpb.BlockStage_WAITING},
		},
		{
			name: "completed DDL at T", checkpoint: 100, component: heartbeatpb.ComponentState_Working, advanced: true,
			state: &heartbeatpb.State{IsBlocked: true, BlockTs: 100, Stage: heartbeatpb.BlockStage_DONE},
		},
		{
			name: "DDL before unfinished syncpoint at T", checkpoint: 100, component: heartbeatpb.ComponentState_Working, advanced: true,
			state: &heartbeatpb.State{IsBlocked: true, IsSyncPoint: true, BlockTs: 100, Stage: heartbeatpb.BlockStage_WAITING},
		},
		{
			name: "unfinished syncpoint at T", checkpoint: 100, component: heartbeatpb.ComponentState_Working, syncpoint: true,
			state: &heartbeatpb.State{IsBlocked: true, IsSyncPoint: true, BlockTs: 100, Stage: heartbeatpb.BlockStage_WAITING},
		},
		{name: "syncpoint passed", checkpoint: 101, component: heartbeatpb.ComponentState_Working, syncpoint: true, advanced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := common.NewDispatcherID()
			tableSpan := common.TableIDToComparableSpan(0, 1)
			r := replica.NewWorkingSpanReplication(common.NewChangefeedID4Test("default", "checkpoint"), id, 1,
				&tableSpan, &heartbeatpb.TableSpanStatus{
					ID: id.ToPB(), CheckpointTs: tc.checkpoint, ComponentStatus: tc.component,
				}, "node", false)
			if tc.state != nil {
				r.UpdateBlockState(*tc.state)
			}
			require.Equal(t, tc.advanced, forwardBarrierEvent(r, &BarrierEvent{commitTs: 100, isSyncPoint: tc.syncpoint}))
		})
	}
}

func TestResendAction(t *testing.T) {
	testutil.SetUpTestServices(t)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
	nodeManager.GetAliveNodes()["node1"] = &node.Info{ID: "node1"}
	tableTriggerEventDispatcherID := common.NewDispatcherID()
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	ddlSpan := replica.NewWorkingSpanReplication(cfID, tableTriggerEventDispatcherID,
		common.DDLSpanSchemaID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID), &heartbeatpb.TableSpanStatus{
			ID:              tableTriggerEventDispatcherID.ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1,
		}, "node1", false)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	operatorController := operator.NewOperatorController(cfID, spanController, 1000, common.DefaultMode)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 1}, 1)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 2}, 1)
	var dispatcherIDs []common.DispatcherID
	absents := spanController.GetAbsentForTest(100)
	for _, stm := range absents {
		spanController.BindSpanToNode("", "node1", stm)
		spanController.MarkSpanReplicating(stm)
		dispatcherIDs = append(dispatcherIDs, stm.ID)
	}
	event := NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		BlockTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_All,
		},
	}, false, common.DefaultMode)
	// time is not reached
	event.lastResendTime = time.Now()
	event.selected.Store(true)
	msgs := event.resend(common.DefaultMode)
	require.Len(t, msgs, 0)

	// time is not reached
	event.lastResendTime = time.Time{}
	event.selected.Store(false)
	msgs = event.resend(common.DefaultMode)
	require.Len(t, msgs, 0)

	// resend write action
	event.selected.Store(true)
	event.writerDispatcherAdvanced = false
	event.writerDispatcher = dispatcherIDs[0]
	msgs = event.resend(common.DefaultMode)
	require.Len(t, msgs, 1)

	event = NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		BlockTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_DB,
			SchemaID:      1,
		},
	}, false, common.DefaultMode)
	event.selected.Store(true)
	event.writerDispatcherAdvanced = true
	msgs = event.resend(common.DefaultMode)
	require.Len(t, msgs, 1)
	resp := msgs[0].Message[0].(*heartbeatpb.HeartBeatResponse)
	require.Len(t, resp.DispatcherStatuses, 1)
	require.Equal(t, resp.DispatcherStatuses[0].Action.Action, heartbeatpb.Action_Pass)
	require.Equal(t, resp.DispatcherStatuses[0].InfluencedDispatchers.InfluenceType, heartbeatpb.InfluenceType_DB)
	require.Equal(t, resp.DispatcherStatuses[0].Action.CommitTs, uint64(10))

	event = NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		BlockTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_All,
			SchemaID:      1,
		},
	}, false, common.DefaultMode)
	event.selected.Store(true)
	event.writerDispatcherAdvanced = true
	msgs = event.resend(common.DefaultMode)
	require.Len(t, msgs, 1)
	resp = msgs[0].Message[0].(*heartbeatpb.HeartBeatResponse)
	require.Len(t, resp.DispatcherStatuses, 1)
	require.Equal(t, resp.DispatcherStatuses[0].Action.Action, heartbeatpb.Action_Pass)
	require.Equal(t, resp.DispatcherStatuses[0].InfluencedDispatchers.InfluenceType, heartbeatpb.InfluenceType_All)
	require.Equal(t, resp.DispatcherStatuses[0].Action.CommitTs, uint64(10))

	event = NewBlockEvent(cfID, dispatcherIDs[0], spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		BlockTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_Normal,
			TableIDs:      []int64{1, 2},
			SchemaID:      1,
		},
	}, false, common.DefaultMode)
	event.selected.Store(true)
	event.writerDispatcherAdvanced = true
	msgs = event.resend(common.DefaultMode)
	require.Len(t, msgs, 1)
	resp = msgs[0].Message[0].(*heartbeatpb.HeartBeatResponse)
	require.Len(t, resp.DispatcherStatuses, 1)
	require.Equal(t, resp.DispatcherStatuses[0].InfluencedDispatchers.InfluenceType, heartbeatpb.InfluenceType_Normal)
	require.Len(t, resp.DispatcherStatuses[0].InfluencedDispatchers.DispatcherIDs, 2)
	require.Equal(t, resp.DispatcherStatuses[0].Action.Action, heartbeatpb.Action_Pass)
	require.Equal(t, resp.DispatcherStatuses[0].Action.CommitTs, uint64(10))
}

func TestFanoutPassResendWaitsForQuietStatus(t *testing.T) {
	testutil.SetUpTestServices(t)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
	nodeManager.GetAliveNodes()["node1"] = &node.Info{ID: "node1"}

	tableTriggerEventDispatcherID := common.NewDispatcherID()
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	ddlSpan := replica.NewWorkingSpanReplication(cfID, tableTriggerEventDispatcherID,
		common.DDLSpanSchemaID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID), &heartbeatpb.TableSpanStatus{
			ID:              tableTriggerEventDispatcherID.ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1,
		}, "node1", false)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	operatorController := operator.NewOperatorController(cfID, spanController, 1000, common.DefaultMode)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 1}, 1)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 2}, 1)
	for _, stm := range spanController.GetAbsentForTest(100) {
		spanController.BindSpanToNode("", "node1", stm)
		spanController.MarkSpanReplicating(stm)
	}

	for _, influenceType := range []heartbeatpb.InfluenceType{
		heartbeatpb.InfluenceType_All,
		heartbeatpb.InfluenceType_DB,
	} {
		event := NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
			IsBlocked: true,
			BlockTs:   10,
			BlockTables: &heartbeatpb.InfluencedTables{
				InfluenceType: influenceType,
				SchemaID:      1,
			},
		}, false, common.DefaultMode)
		event.selected.Store(true)
		event.writerDispatcherAdvanced = true
		event.lastResendTime = time.Now().Add(-2 * time.Second)

		msgs := event.resend(common.DefaultMode)
		require.Len(t, msgs, 1)

		event.lastResendTime = time.Now().Add(-2 * time.Second)
		event.markStatusReceived()
		msgs = event.resend(common.DefaultMode)
		require.Len(t, msgs, 0)

		event.lastResendTime = time.Now().Add(-2 * time.Second)
		event.lastStatusReceivedTime = time.Now().Add(-2 * time.Second)
		msgs = event.resend(common.DefaultMode)
		require.Len(t, msgs, 1)
	}
}

func TestNormalPassResendDoesNotWaitForQuietStatus(t *testing.T) {
	testutil.SetUpTestServices(t)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
	nodeManager.GetAliveNodes()["node1"] = &node.Info{ID: "node1"}

	tableTriggerEventDispatcherID := common.NewDispatcherID()
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	ddlSpan := replica.NewWorkingSpanReplication(cfID, tableTriggerEventDispatcherID,
		common.DDLSpanSchemaID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID), &heartbeatpb.TableSpanStatus{
			ID:              tableTriggerEventDispatcherID.ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1,
		}, "node1", false)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	operatorController := operator.NewOperatorController(cfID, spanController, 1000, common.DefaultMode)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 1}, 1)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 2}, 1)
	for _, stm := range spanController.GetAbsentForTest(100) {
		spanController.BindSpanToNode("", "node1", stm)
		spanController.MarkSpanReplicating(stm)
	}

	event := NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		BlockTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_Normal,
			TableIDs:      []int64{1, 2},
		},
	}, false, common.DefaultMode)
	event.selected.Store(true)
	event.writerDispatcherAdvanced = true
	event.passActionSent = true
	event.lastResendTime = time.Now().Add(-2 * time.Second)
	event.markStatusReceived()

	msgs := event.resend(common.DefaultMode)
	require.Len(t, msgs, 1)
}

func TestSendPassActionTypeDBIncludesWriterNode(t *testing.T) {
	testutil.SetUpTestServices(t)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
	nodeManager.GetAliveNodes()["node1"] = &node.Info{ID: "node1"}
	nodeManager.GetAliveNodes()["node2"] = &node.Info{ID: "node2"}

	tableTriggerEventDispatcherID := common.NewDispatcherID()
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	ddlSpan := replica.NewWorkingSpanReplication(cfID, tableTriggerEventDispatcherID,
		common.DDLSpanSchemaID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID), &heartbeatpb.TableSpanStatus{
			ID:              tableTriggerEventDispatcherID.ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1,
		}, "node2", false)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	operatorController := operator.NewOperatorController(cfID, spanController, 1000, common.DefaultMode)

	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 1}, 1)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 2}, 1)
	absents := spanController.GetAbsentForTest(100)
	for _, stm := range absents {
		spanController.BindSpanToNode("", "node1", stm)
		spanController.MarkSpanReplicating(stm)
	}

	event := NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		BlockTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_DB,
			SchemaID:      1,
		},
	}, false, common.DefaultMode)
	event.selected.Store(true)
	event.writerDispatcher = tableTriggerEventDispatcherID
	event.writerDispatcherAdvanced = true

	msgs := event.sendPassAction(common.DefaultMode)
	require.Len(t, msgs, 2)
	targetNodes := make([]node.ID, 0, len(msgs))
	for _, msg := range msgs {
		targetNodes = append(targetNodes, msg.To)
	}
	require.ElementsMatch(t, []node.ID{"node1", "node2"}, targetNodes)
}

func TestUpdateSchemaID(t *testing.T) {
	testutil.SetUpTestServices(t)
	tableTriggerEventDispatcherID := common.NewDispatcherID()
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	ddlSpan := replica.NewWorkingSpanReplication(cfID, tableTriggerEventDispatcherID,
		common.DDLSpanSchemaID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID), &heartbeatpb.TableSpanStatus{
			ID:              tableTriggerEventDispatcherID.ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1,
		}, "node1", false)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	operatorController := operator.NewOperatorController(cfID, spanController, 1000, common.DefaultMode)
	spanController.AddNewTable(commonEvent.Table{SchemaID: 1, TableID: 1}, 1)
	require.Equal(t, 1, spanController.GetAbsentSize())
	require.Len(t, spanController.GetTasksBySchemaID(1), 1)
	event := NewBlockEvent(cfID, tableTriggerEventDispatcherID, spanController, operatorController, &heartbeatpb.State{
		IsBlocked: true,
		BlockTs:   10,
		BlockTables: &heartbeatpb.InfluencedTables{
			InfluenceType: heartbeatpb.InfluenceType_All,
		},
		UpdatedSchemas: []*heartbeatpb.SchemaIDChange{
			{
				TableID:     1,
				OldSchemaID: 1,
				NewSchemaID: 2,
			},
		},
	}, true, common.DefaultMode)
	event.scheduleBlockEvent()
	require.Equal(t, 1, spanController.GetAbsentSize())
	// check the schema id and map is updated
	require.Len(t, spanController.GetTasksBySchemaID(1), 0)
	require.Len(t, spanController.GetTasksBySchemaID(2), 1)
	require.Equal(t, spanController.GetTasksByTableID(1)[0].GetSchemaID(), int64(2))
}
