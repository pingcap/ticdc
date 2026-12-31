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
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/operator"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/maintainer/span"
	"github.com/pingcap/ticdc/maintainer/testutil"
	"github.com/pingcap/ticdc/pkg/bootstrap"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/eventservice"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/threadpool"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

type mockDispatcherManager struct {
	mc           messaging.MessageCenter
	self         node.ID
	dispatchers  []*heartbeatpb.TableSpanStatus
	msgCh        chan *messaging.TargetMessage
	maintainerID node.ID
	checkpointTs uint64
	changefeedID *heartbeatpb.ChangefeedID

	bootstrapTables []*heartbeatpb.BootstrapTableSpan
	dispatchersMap  map[heartbeatpb.DispatcherID]*heartbeatpb.TableSpanStatus
}

func MockDispatcherManager(mc messaging.MessageCenter, self node.ID) *mockDispatcherManager {
	// Keep the default allocations small: these mocks are used by multiple tests (including
	// integration-style ones that spin up several nodes). Preallocating for millions of
	// dispatchers makes unit tests unnecessarily memory-hungry and can cause CI flakiness.
	const defaultDispatcherCapacity = 1024

	m := &mockDispatcherManager{
		mc:             mc,
		dispatchers:    make([]*heartbeatpb.TableSpanStatus, 0, defaultDispatcherCapacity),
		msgCh:          make(chan *messaging.TargetMessage, 1024),
		dispatchersMap: make(map[heartbeatpb.DispatcherID]*heartbeatpb.TableSpanStatus, defaultDispatcherCapacity),
		self:           self,
	}
	mc.RegisterHandler(messaging.DispatcherManagerManagerTopic, m.recvMessages)
	mc.RegisterHandler(messaging.HeartbeatCollectorTopic, m.recvMessages)
	return m
}

func (m *mockDispatcherManager) Run(ctx context.Context) error {
	tick := time.NewTicker(time.Millisecond * 1000)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg := <-m.msgCh:
			m.handleMessage(msg)
		case <-tick.C:
			m.sendHeartbeat()
		}
	}
}

func (m *mockDispatcherManager) handleMessage(msg *messaging.TargetMessage) {
	switch msg.Type {
	case messaging.TypeMaintainerBootstrapRequest:
		m.onBootstrapRequest(msg)
	case messaging.TypeMaintainerPostBootstrapRequest:
		m.onPostBootstrapRequest(msg)
	case messaging.TypeScheduleDispatcherRequest:
		m.onDispatchRequest(msg)
	case messaging.TypeMaintainerCloseRequest:
		m.onMaintainerCloseRequest(msg)
	default:
		log.Panic("unknown msg type", zap.Any("msg", msg))
	}
}

func (m *mockDispatcherManager) sendMessages(msg *heartbeatpb.HeartBeatRequest) {
	target := messaging.NewSingleTargetMessage(
		m.maintainerID,
		messaging.MaintainerManagerTopic,
		msg,
	)
	err := m.mc.SendCommand(target)
	if err != nil {
		log.Warn("send command failed", zap.Error(err))
	}
}

func (m *mockDispatcherManager) recvMessages(ctx context.Context, msg *messaging.TargetMessage) error {
	switch msg.Type {
	// receive message from maintainer
	case messaging.TypeScheduleDispatcherRequest,
		messaging.TypeMaintainerBootstrapRequest,
		messaging.TypeMaintainerPostBootstrapRequest,
		messaging.TypeMaintainerCloseRequest:
		select {
		case <-ctx.Done():
			return ctx.Err()
		case m.msgCh <- msg:
		}
		return nil
	default:
		log.Panic("unknown message type", zap.Any("message", msg.Message), zap.Any("type", msg.Type))
	}
	return nil
}

func (m *mockDispatcherManager) onBootstrapRequest(msg *messaging.TargetMessage) {
	req := msg.Message[0].(*heartbeatpb.MaintainerBootstrapRequest)
	m.maintainerID = msg.From
	response := &heartbeatpb.MaintainerBootstrapResponse{
		ChangefeedID:    req.ChangefeedID,
		Spans:           m.bootstrapTables,
		CheckpointTs:    req.StartTs,
		MaintainerEpoch: req.MaintainerEpoch,
	}
	m.changefeedID = req.ChangefeedID
	m.checkpointTs = req.StartTs
	if req.TableTriggerEventDispatcherId != nil {
		m.dispatchersMap[*req.TableTriggerEventDispatcherId] = &heartbeatpb.TableSpanStatus{
			ID:              req.TableTriggerEventDispatcherId,
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    req.StartTs,
		}
		m.dispatchers = append(m.dispatchers, m.dispatchersMap[*req.TableTriggerEventDispatcherId])
	}
	err := m.mc.SendCommand(messaging.NewSingleTargetMessage(
		m.maintainerID,
		messaging.MaintainerManagerTopic,
		response,
	))
	if err != nil {
		log.Warn("send command failed", zap.Error(err))
	}
	log.Info("New maintainer online",
		zap.String("server", m.maintainerID.String()))
}

func (m *mockDispatcherManager) onPostBootstrapRequest(msg *messaging.TargetMessage) {
	req := msg.Message[0].(*heartbeatpb.MaintainerPostBootstrapRequest)
	m.maintainerID = msg.From
	response := &heartbeatpb.MaintainerPostBootstrapResponse{
		ChangefeedID:                  req.ChangefeedID,
		TableTriggerEventDispatcherId: req.TableTriggerEventDispatcherId,
		Err:                           nil,
		MaintainerEpoch:               req.MaintainerEpoch,
	}
	err := m.mc.SendCommand(messaging.NewSingleTargetMessage(
		m.maintainerID,
		messaging.MaintainerManagerTopic,
		response,
	))
	if err != nil {
		log.Warn("send command failed", zap.Error(err))
	}
	log.Info("Post bootstrap finished",
		zap.String("server", m.maintainerID.String()))
}

func (m *mockDispatcherManager) onDispatchRequest(
	msg *messaging.TargetMessage,
) {
	request := msg.Message[0].(*heartbeatpb.ScheduleDispatcherRequest)
	if m.maintainerID != msg.From {
		log.Warn("ignore invalid maintainer id",
			zap.Any("request", request),
			zap.Any("maintainer", msg.From))
		return
	}
	if request.ScheduleAction == heartbeatpb.ScheduleAction_Create {
		if m.dispatchersMap[*request.Config.DispatcherID] != nil {
			log.Warn("dispatcher already exists",
				zap.String("from", msg.From.String()),
				zap.String("self", m.self.String()),
				zap.String("dispatcherID", common.NewDispatcherIDFromPB(request.Config.DispatcherID).String()))
			return
		}
		status := &heartbeatpb.TableSpanStatus{
			ID:              request.Config.DispatcherID,
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    request.Config.StartTs,
		}
		m.dispatchers = append(m.dispatchers, status)
		m.dispatchersMap[*request.Config.DispatcherID] = status
	} else {
		dispatchers := make([]*heartbeatpb.TableSpanStatus, 0, len(m.dispatchers))
		delete(m.dispatchersMap, *request.Config.DispatcherID)
		for _, status := range m.dispatchers {
			newStatus := &heartbeatpb.TableSpanStatus{
				ID:              status.ID,
				ComponentStatus: status.ComponentStatus,
				CheckpointTs:    status.CheckpointTs,
			}
			if newStatus.ID.High != request.Config.DispatcherID.High || newStatus.ID.Low != request.Config.DispatcherID.Low {
				dispatchers = append(dispatchers, newStatus)
			} else {
				newStatus.ComponentStatus = heartbeatpb.ComponentState_Stopped
				response := &heartbeatpb.HeartBeatRequest{
					ChangefeedID: m.changefeedID,
					Watermark: &heartbeatpb.Watermark{
						CheckpointTs: m.checkpointTs,
						ResolvedTs:   m.checkpointTs,
					},
					Statuses: []*heartbeatpb.TableSpanStatus{newStatus},
				}
				m.sendMessages(response)
			}
		}
		m.dispatchers = dispatchers
	}
}

func (m *mockDispatcherManager) onMaintainerCloseRequest(msg *messaging.TargetMessage) {
	_ = m.mc.SendCommand(messaging.NewSingleTargetMessage(msg.From,
		messaging.MaintainerTopic, &heartbeatpb.MaintainerCloseResponse{
			ChangefeedID:    msg.Message[0].(*heartbeatpb.MaintainerCloseRequest).ChangefeedID,
			Success:         true,
			MaintainerEpoch: msg.Message[0].(*heartbeatpb.MaintainerCloseRequest).MaintainerEpoch,
		}))
}

func (m *mockDispatcherManager) sendHeartbeat() {
	if m.maintainerID.String() != "" {
		response := &heartbeatpb.HeartBeatRequest{
			ChangefeedID: m.changefeedID,
			Watermark: &heartbeatpb.Watermark{
				CheckpointTs: m.checkpointTs,
				ResolvedTs:   m.checkpointTs,
			},
			Statuses: m.dispatchers,
		}
		m.checkpointTs++
		m.sendMessages(response)
	}
}

func TestMaintainerPostBootstrapResponseRequiresCurrentEpoch(t *testing.T) {
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	m := &Maintainer{
		changefeedID: cfID,
		info:         &config.ChangeFeedInfo{Epoch: 2},
		postBootstrapMsg: &heartbeatpb.MaintainerPostBootstrapRequest{
			ChangefeedID:    cfID.ToPB(),
			MaintainerEpoch: 2,
		},
	}

	m.onMaintainerPostBootstrapResponse(messaging.NewSingleTargetMessage(
		node.ID("current"),
		messaging.MaintainerManagerTopic,
		&heartbeatpb.MaintainerPostBootstrapResponse{
			ChangefeedID:    cfID.ToPB(),
			MaintainerEpoch: 1,
		},
	))
	require.NotNil(t, m.postBootstrapMsg)

	m.onMaintainerPostBootstrapResponse(messaging.NewSingleTargetMessage(
		node.ID("current"),
		messaging.MaintainerManagerTopic,
		&heartbeatpb.MaintainerPostBootstrapResponse{
			ChangefeedID:    cfID.ToPB(),
			MaintainerEpoch: 2,
		},
	))
	require.Nil(t, m.postBootstrapMsg)
}

func TestMaintainerEpochRequestRequiresCompatOrCurrentEpoch(t *testing.T) {
	compatMaintainer := &Maintainer{info: &config.ChangeFeedInfo{}}
	require.True(t, compatMaintainer.isMaintainerEpochRequestAllowed(0))
	require.True(t, compatMaintainer.isMaintainerEpochRequestAllowed(2))

	strictMaintainer := &Maintainer{info: &config.ChangeFeedInfo{Epoch: 2}}
	require.False(t, strictMaintainer.isMaintainerEpochRequestAllowed(0))
	require.False(t, strictMaintainer.isMaintainerEpochRequestAllowed(1))
	require.True(t, strictMaintainer.isMaintainerEpochRequestAllowed(2))
}

func TestMaintainerCloseResponseIgnoredBeforeRemoving(t *testing.T) {
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	m := &Maintainer{
		changefeedID: cfID,
		info:         &config.ChangeFeedInfo{Epoch: 2},
		closedNodes:  make(map[node.ID]struct{}),
	}

	m.onMaintainerCloseResponse(node.ID("old"), &heartbeatpb.MaintainerCloseResponse{
		ChangefeedID:    cfID.ToPB(),
		Success:         true,
		MaintainerEpoch: 0,
	})

	require.Empty(t, m.closedNodes)
	require.False(t, m.removing.Load())
}

func TestMaintainerCheckpointTsMessageEpochFence(t *testing.T) {
	t.Parallel()

	mockMC := messaging.NewMockMessageCenter()
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	m := &Maintainer{
		changefeedID:  cfID,
		selfNode:      &node.Info{ID: "self"},
		mc:            mockMC,
		info:          &config.ChangeFeedInfo{Epoch: 2},
		coordinatorID: atomic.NewString("coordinator"),
	}

	cases := []struct {
		name         string
		from         node.ID
		epoch        uint64
		checkpointTs uint64
		wantForward  bool
	}{
		{name: "stale non-zero epoch", from: "stale-coordinator", epoch: 1, checkpointTs: 50},
		{name: "replaced coordinator with matching epoch", from: "old-coordinator", epoch: 2, checkpointTs: 150},
		{name: "epoch zero compat", from: "coordinator", epoch: 0, checkpointTs: 100, wantForward: true},
		{name: "matching epoch", from: "coordinator", epoch: 2, checkpointTs: 200, wantForward: true},
	}

	for _, tc := range cases {
		msg := messaging.NewSingleTargetMessage(
			node.ID("self"),
			messaging.MaintainerManagerTopic,
			&heartbeatpb.CheckpointTsMessage{
				ChangefeedID:    cfID.ToPB(),
				CheckpointTs:    tc.checkpointTs,
				MaintainerEpoch: tc.epoch,
			},
		)
		msg.From = tc.from
		m.onMessage(msg)

		if !tc.wantForward {
			require.Empty(t, mockMC.GetMessageChannel(), tc.name)
			continue
		}
		forwarded := <-mockMC.GetMessageChannel()
		require.Equal(t, node.ID("self"), forwarded.To, tc.name)
		require.Equal(t, messaging.HeartbeatCollectorTopic, forwarded.Topic, tc.name)
		forwardedPB := forwarded.Message[0].(*heartbeatpb.CheckpointTsMessage)
		require.Equal(t, tc.checkpointTs, forwardedPB.CheckpointTs, tc.name)
		require.Equal(t, uint64(2), forwardedPB.MaintainerEpoch, tc.name)
	}
	require.Empty(t, mockMC.GetMessageChannel())
}

func TestMaintainerSchedule(t *testing.T) {
	// This test exercises a single-node maintainer lifecycle:
	// 1) Bootstrap a changefeed via the dispatcher manager mock.
	// 2) Verify all tables are scheduled to the only node.
	// 3) Remove the maintainer and ensure it can close cleanly.
	//
	// The test intentionally avoids binding any fixed TCP ports so it can run
	// reliably in sandboxed CI environments (and in parallel with other packages).
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const tableSize = 100
	tables := make([]commonEvent.Table, 0, tableSize)
	for id := 1; id <= tableSize; id++ {
		tables = append(tables, commonEvent.Table{
			SchemaID:        1,
			TableID:         int64(id),
			SchemaTableName: &commonEvent.SchemaTableName{},
		})
	}

	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)

	// The maintainer scheduler requires a RegionCache service (used by span split
	// logic and region-count based heuristics). In unit tests we use a lightweight
	// mock to avoid talking to a real TiKV/PD.
	appcontext.SetService(appcontext.RegionCache, testutil.NewMockRegionCache())

	schemaStore := eventservice.NewMockSchemaStore()
	schemaStore.SetTables(tables)
	appcontext.SetService(appcontext.SchemaStore, schemaStore)

	n := node.NewInfo("", "")
	mc := messaging.NewMessageCenter(ctx, n.ID, config.NewDefaultMessageCenterConfig(n.AdvertiseAddr), nil)
	mc.Run(ctx)
	defer mc.Close()
	appcontext.SetService(appcontext.MessageCenter, mc)

	nodeManager := watcher.NewNodeManager(nil, nil)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)
	nodeManager.GetAliveNodes()[n.ID] = n
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	dispatcherManager := MockDispatcherManager(mc, n.ID)

	wg := &sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		require.ErrorIs(t, dispatcherManager.Run(ctx), context.Canceled)
	}()

	taskScheduler := threadpool.NewThreadPoolDefault()
	maintainer := NewMaintainer(cfID,
		&config.SchedulerConfig{
			CheckBalanceInterval: config.TomlDuration(time.Minute),
			AddTableBatchSize:    10000,
		},
		&config.ChangeFeedInfo{
			Config: config.GetDefaultReplicaConfig(),
		}, n, taskScheduler, 10, true, common.DefaultKeyspaceID)
	defer maintainer.Close()

	mc.RegisterHandler(messaging.MaintainerManagerTopic,
		func(ctx context.Context, msg *messaging.TargetMessage) error {
			maintainer.eventCh.In() <- &Event{
				changefeedID: cfID,
				eventType:    EventMessage,
				message:      msg,
			}
			return nil
		})

	// Mimic the maintainer manager's behavior: push an init event to trigger
	// bootstrap and scheduling logic in the main event loop.
	maintainer.pushEvent(&Event{changefeedID: cfID, eventType: EventInit})

	require.Eventually(t, func() bool {
		// Avoid reading non-atomic internal fields from the test goroutine.
		return maintainer.ddlSpan.IsWorking() && maintainer.initialized.Load()
	}, 20*time.Second, 100*time.Millisecond)

	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetReplicatingSize() == tableSize
	}, 20*time.Second, 100*time.Millisecond)

	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(n.ID) == tableSize
	}, 20*time.Second, 100*time.Millisecond)

	require.Eventually(t, func() bool {
		err := mc.SendCommand(messaging.NewSingleTargetMessage(
			n.ID,
			messaging.MaintainerManagerTopic,
			&heartbeatpb.RemoveMaintainerRequest{Id: cfID.ToPB()},
		))
		require.NoError(t, err)
		return maintainer.removed.Load() &&
			maintainer.scheduleState.Load() == int32(heartbeatpb.ComponentState_Stopped)
	}, 20*time.Second, 100*time.Millisecond)

	cancel()
	wg.Wait()
}

func TestMaintainer_GetMaintainerStatusUsesCommittedCheckpoint(t *testing.T) {
	testutil.SetUpTestServices(t)

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	tableTriggerEventDispatcherID := common.NewDispatcherID()
	ddlSpan := replica.NewWorkingSpanReplication(cfID, tableTriggerEventDispatcherID,
		common.DDLSpanSchemaID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID), &heartbeatpb.TableSpanStatus{
			ID:              tableTriggerEventDispatcherID.ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    10,
			Mode:            common.DefaultMode,
		}, "node1", false)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	spanController.AdvanceMaintainerCommittedCheckpointTs(20)

	m := &Maintainer{
		changefeedID: cfID,
		info:         &config.ChangeFeedInfo{Epoch: 3},
		controller: &Controller{
			spanController: spanController,
		},
		statusChanged: atomic.NewBool(false),
	}
	m.watermark.Watermark = &heartbeatpb.Watermark{
		CheckpointTs: 30,
		ResolvedTs:   40,
		LastSyncedTs: 50,
	}
	m.runningErrors.m = make(map[node.ID]*heartbeatpb.RunningError)

	status := m.GetMaintainerStatus()
	require.Equal(t, uint64(20), status.CheckpointTs)
	require.Equal(t, uint64(50), status.LastSyncedTs)
	require.Equal(t, uint64(3), status.MaintainerEpoch)
}

func TestMaintainerHeartbeatDuringRemovingSkipsFailoverRecovery(t *testing.T) {
	buildMaintainer := func(t *testing.T) (*Maintainer, *replica.SpanReplication, node.ID) {
		t.Helper()
		testutil.SetUpTestServices(t)

		nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
		captureID := node.ID("node1")
		nodeManager.GetAliveNodes()[captureID] = &node.Info{ID: captureID}

		cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
		ddlDispatcherID := common.NewDispatcherID()
		ddlSpan := replica.NewWorkingSpanReplication(cfID, ddlDispatcherID,
			common.DDLSpanSchemaID,
			common.KeyspaceDDLSpan(common.DefaultKeyspaceID), &heartbeatpb.TableSpanStatus{
				ID:              ddlDispatcherID.ToPB(),
				ComponentStatus: heartbeatpb.ComponentState_Working,
				CheckpointTs:    10,
				Mode:            common.DefaultMode,
			}, captureID, false)
		refresher := replica.NewRegionCountRefresher(cfID, time.Minute)
		controller := NewController(cfID, 10, &mockThreadPool{},
			config.GetDefaultReplicaConfig(), ddlSpan, nil, 1000, 0, refresher, common.DefaultKeyspace, false, testBalanceMoveBatchSize, 1)

		totalSpan := common.TableIDToComparableSpan(common.DefaultKeyspaceID, 1)
		dispatcherID := common.NewDispatcherID()
		workingSpan := replica.NewWorkingSpanReplication(cfID, dispatcherID,
			1,
			&heartbeatpb.TableSpan{
				TableID:    totalSpan.TableID,
				StartKey:   totalSpan.StartKey,
				EndKey:     totalSpan.EndKey,
				KeyspaceID: common.DefaultKeyspaceID,
			}, &heartbeatpb.TableSpanStatus{
				ID:              dispatcherID.ToPB(),
				ComponentStatus: heartbeatpb.ComponentState_Working,
				CheckpointTs:    10,
				Mode:            common.DefaultMode,
			}, captureID, false)
		controller.spanController.AddReplicatingSpan(workingSpan)

		m := &Maintainer{
			changefeedID:          cfID,
			controller:            controller,
			checkpointTsByCapture: newWatermarkCaptureMap(),
			redoTsByCapture:       newWatermarkCaptureMap(),
			statusChanged:         atomic.NewBool(false),
		}
		m.watermark.Watermark = &heartbeatpb.Watermark{}
		m.runningErrors.m = make(map[node.ID]*heartbeatpb.RunningError)
		m.initialized.Store(true)
		return m, workingSpan, captureID
	}

	makeHeartbeat := func(dispatcherID common.DispatcherID, from node.ID) *messaging.TargetMessage {
		req := &heartbeatpb.HeartBeatRequest{
			Watermark: &heartbeatpb.Watermark{
				CheckpointTs: 20,
				ResolvedTs:   20,
			},
			Statuses: []*heartbeatpb.TableSpanStatus{
				{
					ID:              dispatcherID.ToPB(),
					ComponentStatus: heartbeatpb.ComponentState_Stopped,
					CheckpointTs:    20,
					Mode:            common.DefaultMode,
				},
			},
		}
		return &messaging.TargetMessage{
			From:    from,
			Type:    messaging.TypeHeartBeatRequest,
			Message: []messaging.IOTypeT{req},
		}
	}

	// Normal failover recovery should still mark a non-working span absent when the runtime
	// reports Stopped but maintainer has no operator for it.
	t.Run("normal maintainer still self heals", func(t *testing.T) {
		m, workingSpan, captureID := buildMaintainer(t)

		m.onHeartbeatRequest(makeHeartbeat(workingSpan.ID, captureID))

		require.Equal(t, 1, m.controller.spanController.GetAbsentSize())
		require.Equal(t, heartbeatpb.ComponentState_Stopped, workingSpan.GetStatus().ComponentStatus)
		require.Equal(t, node.ID(""), workingSpan.GetNodeID())
	})

	// When RemoveMaintainer has started, the same late Stopped heartbeat must only update runtime
	// status bookkeeping. Re-marking the span absent here would let the scheduler recreate a
	// dispatcher while the changefeed is shutting down.
	t.Run("removing maintainer skips self healing", func(t *testing.T) {
		m, workingSpan, captureID := buildMaintainer(t)
		m.removing.Store(true)

		m.onHeartbeatRequest(makeHeartbeat(workingSpan.ID, captureID))

		require.Equal(t, 0, m.controller.spanController.GetAbsentSize())
		require.Equal(t, heartbeatpb.ComponentState_Stopped, workingSpan.GetStatus().ComponentStatus)
		require.Equal(t, captureID, workingSpan.GetNodeID())
		require.Zero(t, m.controller.operatorController.OperatorSize())
	})
}

func TestMaintainerRemovingSuppressesLegacyControlPlaneActions(t *testing.T) {
	mockMC := messaging.NewMockMessageCenter()
	nodeManager := watcher.NewNodeManager(nil, nil)
	nodeManager.GetAliveNodes()["node1"] = &node.Info{ID: "node1"}
	nodeManager.GetAliveNodes()["node2"] = &node.Info{ID: "node2"}

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	m := &Maintainer{
		changefeedID:  cfID,
		mc:            mockMC,
		nodeManager:   nodeManager,
		closedNodes:   make(map[node.ID]struct{}),
		statusChanged: atomic.NewBool(false),
		postBootstrapMsg: &heartbeatpb.MaintainerPostBootstrapRequest{
			ChangefeedID: cfID.ToPB(),
		},
	}
	m.watermark.Watermark = &heartbeatpb.Watermark{CheckpointTs: 100, ResolvedTs: 100}
	m.runningErrors.m = make(map[node.ID]*heartbeatpb.RunningError)
	m.initialized.Store(true)
	m.removing.Store(true)

	// Removing maintainer must not keep resending bootstrap/post-bootstrap or barrier traffic.
	// The only remaining control-plane action should be cascade close requests.
	m.handleResendMessage()
	require.Len(t, mockMC.GetMessageChannel(), 0)

	// Block status handling must also stop once removal starts, otherwise the old maintainer
	// can still schedule DDL-driven add/remove operations after handoff begins.
	m.onBlockStateRequest(&messaging.TargetMessage{
		From: "node1",
		Type: messaging.TypeBlockStatusRequest,
		Message: []messaging.IOTypeT{&heartbeatpb.BlockStatusRequest{
			ChangefeedID: cfID.ToPB(),
			Mode:         common.DefaultMode,
		}},
	})
	require.Len(t, mockMC.GetMessageChannel(), 0)

	m.cascadeRemoving.Store(true)
	m.handleResendMessage()
	require.Len(t, mockMC.GetMessageChannel(), 2)
	for i := 0; i < 2; i++ {
		msg := <-mockMC.GetMessageChannel()
		require.Equal(t, messaging.TypeMaintainerCloseRequest, msg.Type)
		req := msg.Message[0].(*heartbeatpb.MaintainerCloseRequest)
		require.Equal(t, cfID.ToPB(), req.ChangefeedID)
	}
}

func TestMaintainerCalculateNewCheckpointTs(t *testing.T) {
	t.Run("uses reported checkpoint", func(t *testing.T) {
		m, selfNodeID := newMaintainerForCheckpointCalculationTest(t)
		m.checkpointTsByCapture.Set(selfNodeID, heartbeatpb.Watermark{
			CheckpointTs: 100,
			ResolvedTs:   100,
		})

		newWatermark, canUpdate := m.calculateNewCheckpointTs()

		require.True(t, canUpdate)
		require.NotNil(t, newWatermark)
		require.Equal(t, uint64(100), newWatermark.CheckpointTs)
		require.Equal(t, uint64(100), newWatermark.ResolvedTs)
	})

	t.Run("drops max checkpoint", func(t *testing.T) {
		m, selfNodeID := newMaintainerForCheckpointCalculationTest(t)
		m.checkpointTsByCapture.Set(selfNodeID, heartbeatpb.Watermark{
			CheckpointTs: math.MaxUint64,
			ResolvedTs:   math.MaxUint64,
		})

		newWatermark, canUpdate := m.calculateNewCheckpointTs()

		require.False(t, canUpdate)
		require.Nil(t, newWatermark)
	})

	t.Run("removing keeps blocked add operator checkpoint constraint", func(t *testing.T) {
		// Scenario: the old maintainer enters removing mode while an Add operator is still in flight.
		// Steps: report a higher capture watermark, quiesce all ordinary operators, and verify the
		// checkpoint calculation remains capped at the in-flight add span's start checkpoint.
		m, selfNodeID := newMaintainerForCheckpointCalculationTest(t)
		nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
		nodeManager.GetAliveNodes()[selfNodeID] = &node.Info{ID: selfNodeID}

		dispatcherID := common.NewDispatcherID()
		replicaSet := replica.NewWorkingSpanReplication(
			m.changefeedID,
			dispatcherID,
			1,
			testutil.GetTableSpanByID(101),
			&heartbeatpb.TableSpanStatus{
				ID:              dispatcherID.ToPB(),
				ComponentStatus: heartbeatpb.ComponentState_Working,
				CheckpointTs:    10,
				Mode:            common.DefaultMode,
			},
			"",
			false,
		)
		m.controller.spanController.AddAbsentReplicaSet(replicaSet)
		require.True(t, m.controller.operatorController.AddOperator(operator.NewAddDispatcherOperator(
			m.controller.spanController,
			replicaSet,
			selfNodeID,
			heartbeatpb.OperatorType_O_Add,
			m.controller.currentMaintainerEpoch(),
		)))

		m.removing.Store(true)
		m.controller.EnterRemovingMode(m.ddlSpan.ID)
		m.checkpointTsByCapture.Set(selfNodeID, heartbeatpb.Watermark{
			CheckpointTs: 100,
			ResolvedTs:   100,
		})

		newWatermark, canUpdate := m.calculateNewCheckpointTs()

		require.True(t, canUpdate)
		require.NotNil(t, newWatermark)
		require.Equal(t, uint64(10), newWatermark.CheckpointTs)
		require.Equal(t, uint64(10), newWatermark.ResolvedTs)
	})
}

func TestMaintainerIgnoresRedoMessagesWhenRedoIsDisabled(t *testing.T) {
	m, selfNodeID := newMaintainerForCheckpointCalculationTest(t)
	m.initialized.Store(true)

	require.NotPanics(t, func() {
		m.onBlockStateRequest(&messaging.TargetMessage{
			From: selfNodeID,
			Type: messaging.TypeBlockStatusRequest,
			Message: []messaging.IOTypeT{&heartbeatpb.BlockStatusRequest{
				ChangefeedID: m.changefeedID.ToPB(),
				Mode:         common.RedoMode,
			}},
		})
	})

	require.NotPanics(t, func() {
		m.controller.handleStatus(selfNodeID, []*heartbeatpb.TableSpanStatus{{
			ID:              common.NewDispatcherID().ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    1,
			Mode:            common.RedoMode,
		}}, true)
	})
}

func TestMaintainerCalCheckpointTsSkipsInvalidGlobalCheckpoint(t *testing.T) {
	m, selfNodeID := newMaintainerForCheckpointCalculationTest(t)
	m.initialized.Store(true)
	m.watermark.Watermark = &heartbeatpb.Watermark{
		CheckpointTs: 1,
		ResolvedTs:   1,
	}
	m.checkpointTsByCapture.Set(selfNodeID, heartbeatpb.Watermark{
		CheckpointTs: math.MaxUint64,
		ResolvedTs:   math.MaxUint64,
	})

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		m.calCheckpointTs(ctx)
	}()

	require.Never(t, func() bool {
		watermark := m.getWatermark()
		return m.controller.spanController.GetMaintainerCommittedCheckpointTs() != 1 ||
			watermark.CheckpointTs != 1 ||
			watermark.ResolvedTs != 1
	}, 250*time.Millisecond, 50*time.Millisecond)

	m.checkpointTsByCapture.Set(selfNodeID, heartbeatpb.Watermark{
		CheckpointTs: 2,
		ResolvedTs:   2,
	})
	require.Eventually(t, func() bool {
		watermark := m.getWatermark()
		return m.controller.spanController.GetMaintainerCommittedCheckpointTs() == 2 &&
			watermark.CheckpointTs == 2 &&
			watermark.ResolvedTs == 2
	}, time.Second, 50*time.Millisecond)

	cancel()
	wg.Wait()
}

func TestMaintainerCheckpointDuringAddTable(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			m, self := newMaintainerForRedoCheckpointCalculationTest(t)
			m.initialized.Store(true)
			m.mc = messaging.NewMockMessageCenter()
			spans := m.controller.getSpanController(mode)
			watermarks := m.checkpointTsByCapture
			calculate := m.calculateNewCheckpointTs
			if common.IsRedoMode(mode) {
				watermarks = m.redoTsByCapture
				calculate = m.calculateNewRedoCheckpointTs
			}

			// Exercise the calculation independently of the outer PiTR admission lock.
			// Run the handoff after sampling the scheduler, before reading all captures.
			calculateDuring := func(handoff func()) (*heartbeatpb.Watermark, bool) {
				t.Helper()
				const hook = "github.com/pingcap/ticdc/maintainer/afterCheckpointSchedulerConstraint"
				observed := false
				require.NoError(t, failpoint.EnableCall(hook, func(current *Maintainer) {
					if current == m {
						observed = true
						handoff()
					}
				}))
				defer func() { require.NoError(t, failpoint.Disable(hook)) }()
				watermark, ok := calculate()
				if !observed {
					t.Skip("requires failpoint instrumentation")
				}
				return watermark, ok
			}

			// A first heartbeat arriving mid-calculation cannot protect the earlier reads.
			_, ok := calculateDuring(func() {
				watermarks.Set(self, heartbeatpb.Watermark{Seq: 1, CheckpointTs: 90, ResolvedTs: 90})
			})
			require.False(t, ok)

			// A newer generation can report a lower watermark after an add.
			watermark, ok := calculateDuring(func() {
				watermarks.Set(self, heartbeatpb.Watermark{Seq: 2, CheckpointTs: 80, ResolvedTs: 85})
			})
			require.True(t, ok)
			require.EqualValues(t, 80, watermark.CheckpointTs)
			require.EqualValues(t, 85, watermark.ResolvedTs)

			// The trigger is capped at DDL commitTs - 1 until it receives the ACK.
			const ddlTs uint64 = 100
			watermarks.Set(self, heartbeatpb.Watermark{Seq: 2, CheckpointTs: ddlTs - 1, ResolvedTs: 200})
			watermark, ok = calculateDuring(func() {
				req := &heartbeatpb.BlockStatusRequest{
					ChangefeedID: m.changefeedID.ToPB(),
					Mode:         mode,
					BlockStatuses: []*heartbeatpb.TableSpanBlockStatus{{
						ID:   spans.GetDDLDispatcherID().ToPB(),
						Mode: mode,
						State: &heartbeatpb.State{
							BlockTs:         ddlTs,
							NeedAddedTables: []*heartbeatpb.Table{{SchemaID: 1, TableID: 20}},
						},
					}},
				}
				m.onBlockStateRequest(&messaging.TargetMessage{From: self, Message: []messaging.IOTypeT{req}})
				watermarks.Set(self, heartbeatpb.Watermark{Seq: 2, CheckpointTs: 200, ResolvedTs: 200})
			})
			require.True(t, ok)
			spans.AdvanceMaintainerCommittedCheckpointTs(watermark.CheckpointTs)
			tasks := spans.GetTasksByTableID(20)
			require.Len(t, tasks, 1)
			msg := tasks[0].NewAddDispatcherMessage(self, heartbeatpb.OperatorType_O_Add, 1)
			require.Equal(t, ddlTs, msg.Message[0].(*heartbeatpb.ScheduleDispatcherRequest).Config.StartTs)
			require.Equal(t, ddlTs-1, watermark.CheckpointTs)

			// The new span takes over the constraint on the next calculation.
			watermark, ok = calculate()
			require.True(t, ok)
			require.Equal(t, ddlTs, watermark.CheckpointTs)
		})
	}
}

func TestMaintainerHeartbeatWatermarkGenerationOrdering(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			m, captureID := newMaintainerForRedoCheckpointCalculationTest(t)
			m.initialized.Store(true)
			nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
			nodeManager.GetAliveNodes()[captureID] = &node.Info{ID: captureID}
			spans := m.controller.getSpanController(mode)
			operators := m.controller.getOperatorController(mode)
			watermarks := m.checkpointTsByCapture
			calculate := m.calculateNewCheckpointTs
			if common.IsRedoMode(mode) {
				watermarks = m.redoTsByCapture
				calculate = m.calculateNewRedoCheckpointTs
			}
			id := common.NewDispatcherID()
			replicaSet := replica.NewSpanReplication(m.changefeedID, id, 1, testutil.GetTableSpanByID(101), 100, mode, false)
			spans.AddAbsentReplicaSet(replicaSet)
			op := operator.NewAddDispatcherOperator(spans, replicaSet, captureID, heartbeatpb.OperatorType_O_Add, 1)
			require.True(t, operators.AddOperator(op))
			send := func(seq, checkpoint uint64, statuses ...*heartbeatpb.TableSpanStatus) {
				watermark := &heartbeatpb.Watermark{Seq: seq, CheckpointTs: checkpoint, ResolvedTs: checkpoint}
				req := &heartbeatpb.HeartBeatRequest{ChangefeedID: m.changefeedID.ToPB(), Statuses: statuses}
				if common.IsRedoMode(mode) {
					req.RedoWatermark = watermark
				} else {
					req.Watermark = watermark
				}
				m.onHeartbeatRequest(&messaging.TargetMessage{
					From: captureID, Type: messaging.TypeHeartBeatRequest, Message: []messaging.IOTypeT{req},
				})
			}
			check := func(seq, checkpoint, globalCheckpoint uint64) {
				watermark, ok := watermarks.Get(captureID)
				require.True(t, ok)
				require.Equal(t, seq, watermark.Seq)
				require.Equal(t, checkpoint, watermark.CheckpointTs)
				global, ok := calculate()
				require.True(t, ok)
				require.Equal(t, globalCheckpoint, global.CheckpointTs)
			}
			send(1, 500)
			check(1, 500, 100) // The pending add still constrains global progress.
			require.False(t, op.IsFinished())
			observed := false
			const point = "github.com/pingcap/ticdc/maintainer/beforeHandleHeartbeatStatuses"
			require.NoError(t, failpoint.EnableCall(point, func(req *heartbeatpb.HeartBeatRequest) {
				if len(req.Statuses) == 0 {
					return
				}
				observed = true
				check(2, 100, 100)
				require.False(t, op.IsFinished(), "the new watermark must be installed before Working finishes the operator")
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
			send(2, 100, &heartbeatpb.TableSpanStatus{
				ID: id.ToPB(), ComponentStatus: heartbeatpb.ComponentState_Working, CheckpointTs: 100, Mode: mode,
			})
			require.True(t, op.IsFinished())
			require.Equal(t, heartbeatpb.ComponentState_Working, replicaSet.GetStatus().ComponentStatus)
			operators.Execute() // Finish scheduling and release the operator's checkpoint constraint.
			require.Zero(t, operators.OperatorSize())
			check(2, 100, 100)
			send(1, 500)
			check(2, 100, 100)
			send(2, 200)
			check(2, 200, 200)
			send(2, 100)
			check(2, 200, 200)
			if !observed {
				t.Skip("requires failpoint instrumentation")
			}
		})
	}
}

func TestMaintainerCheckpointUpdateNotification(t *testing.T) {
	m := &Maintainer{
		checkpointUpdateCh: make(chan struct{}, 1),
		info:               &config.ChangeFeedInfo{Config: config.GetDefaultReplicaConfig()},
	}
	m.notifyCheckpointUpdate()
	require.Empty(t, m.checkpointUpdateCh)

	m.info.Config.PerformanceMode = util.AddressOf(config.PerformanceModeLowLatency)
	m.notifyCheckpointUpdate()
	m.notifyCheckpointUpdate()
	require.Len(t, m.checkpointUpdateCh, 1)
}

func TestMaintainerStatusChangedNotification(t *testing.T) {
	heartbeatCh := make(chan struct{}, 1)
	m := &Maintainer{
		statusChanged:      atomic.NewBool(false),
		managerHeartbeatCh: heartbeatCh,
		info:               &config.ChangeFeedInfo{Config: config.GetDefaultReplicaConfig()},
	}
	m.markStatusChanged()
	require.True(t, m.statusChanged.Load())
	require.Empty(t, heartbeatCh)

	m.info.Config.PerformanceMode = util.AddressOf(config.PerformanceModeLowLatency)
	m.markStatusChanged()
	m.markStatusChanged()
	require.Len(t, heartbeatCh, 1)
}

func TestMaintainerSetWatermarkReportsChanges(t *testing.T) {
	m := &Maintainer{}
	m.watermark.Watermark = &heartbeatpb.Watermark{CheckpointTs: 1, ResolvedTs: 1}
	require.False(t, m.setWatermark(heartbeatpb.Watermark{CheckpointTs: 1, ResolvedTs: 1}))
	require.True(t, m.setWatermark(heartbeatpb.Watermark{CheckpointTs: 2, ResolvedTs: 1}))
	require.True(t, m.setWatermark(heartbeatpb.Watermark{CheckpointTs: 2, ResolvedTs: 3}))
}

func TestMaintainerHandleRedoMetaTsMessageUsesRedoCheckpointForRedoController(t *testing.T) {
	m, selfNodeID := newMaintainerForRedoCheckpointCalculationTest(t)
	m.initialized.Store(true)
	m.watermark.Watermark = &heartbeatpb.Watermark{
		CheckpointTs: 100,
		ResolvedTs:   100,
	}

	m.redoTsByCapture.Set(selfNodeID, heartbeatpb.Watermark{
		CheckpointTs: 40,
		ResolvedTs:   40,
	})

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		m.handleRedoMetaTsMessage(ctx)
	}()

	require.Eventually(t, func() bool {
		return m.controller.redoSpanController.GetMaintainerCommittedCheckpointTs() == 40
	}, 2*time.Second, 50*time.Millisecond)

	cancel()
	wg.Wait()
}

func newMaintainerForCheckpointCalculationTest(t testing.TB) (*Maintainer, node.ID) {
	t.Helper()
	testutil.SetUpTestServices(t)

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	selfNode := node.NewInfo("127.0.0.1:8300", "")
	_, ddlSpan := newDDLSpan(common.DefaultKeyspaceID, cfID, 1, selfNode, common.DefaultMode)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	operatorController := operator.NewOperatorController(cfID, spanController, 1, common.DefaultMode)

	controller := &Controller{
		spanController:     spanController,
		operatorController: operatorController,
	}
	controller.barrier = NewBarrier(spanController, operatorController, false, nil, common.DefaultMode, nil)

	bootstrapper := bootstrap.NewBootstrapper[heartbeatpb.MaintainerBootstrapResponse](
		"test",
		func(id node.ID, addr string) *messaging.TargetMessage { return nil },
	)
	_, _, _, _ = bootstrapper.HandleNodesChange(map[node.ID]*node.Info{selfNode.ID: selfNode})

	m := &Maintainer{
		changefeedID:          cfID,
		selfNode:              selfNode,
		controller:            controller,
		ddlSpan:               ddlSpan,
		pdClock:               pdutil.NewClock4Test(),
		bootstrapper:          bootstrapper,
		checkpointTsByCapture: newWatermarkCaptureMap(),
		checkpointTsGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "test_checkpoint_ts",
		}),
		checkpointTsLagGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "test_checkpoint_ts_lag",
		}),
		resolvedTsGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "test_resolved_ts",
		}),
		resolvedTsLagGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "test_resolved_ts_lag",
		}),
	}
	m.watermark.Watermark = heartbeatpb.NewMaxWatermark()
	return m, selfNode.ID
}

func newMaintainerForRedoCheckpointCalculationTest(t testing.TB) (*Maintainer, node.ID) {
	t.Helper()
	testutil.SetUpTestServices(t)

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	selfNode := node.NewInfo("127.0.0.1:8300", "")
	_, ddlSpan := newDDLSpan(common.DefaultKeyspaceID, cfID, 1, selfNode, common.DefaultMode)
	_, redoDDLSpan := newDDLSpan(common.DefaultKeyspaceID, cfID, 1, selfNode, common.RedoMode)
	spanController := span.NewController(cfID, ddlSpan, nil, nil, nil, common.DefaultKeyspaceID, common.DefaultMode)
	operatorController := operator.NewOperatorController(cfID, spanController, 1, common.DefaultMode)
	redoSpanController := span.NewController(cfID, redoDDLSpan, nil, nil, nil, common.DefaultKeyspaceID, common.RedoMode)
	redoOperatorController := operator.NewOperatorController(cfID, redoSpanController, 1, common.RedoMode)

	controller := &Controller{
		spanController:         spanController,
		operatorController:     operatorController,
		redoSpanController:     redoSpanController,
		redoOperatorController: redoOperatorController,
		enableRedo:             true,
	}
	controller.barrier = NewBarrier(spanController, operatorController, false, nil, common.DefaultMode, nil)
	controller.redoBarrier = NewBarrier(redoSpanController, redoOperatorController, false, nil, common.RedoMode, nil)

	bootstrapper := bootstrap.NewBootstrapper[heartbeatpb.MaintainerBootstrapResponse](
		"test",
		func(id node.ID, addr string) *messaging.TargetMessage { return nil },
	)
	_, _, _, _ = bootstrapper.HandleNodesChange(map[node.ID]*node.Info{selfNode.ID: selfNode})

	m := &Maintainer{
		changefeedID:          cfID,
		selfNode:              selfNode,
		controller:            controller,
		mc:                    appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter),
		pdClock:               pdutil.NewClock4Test(),
		bootstrapper:          bootstrapper,
		checkpointTsByCapture: newWatermarkCaptureMap(),
		redoTsByCapture:       newWatermarkCaptureMap(),
		redoMetaTs: &heartbeatpb.RedoMetaMessage{
			ChangefeedID: cfID.ToPB(),
			CheckpointTs: 1,
			ResolvedTs:   1,
		},
		enableRedo: true,
		checkpointTsGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "test_redo_checkpoint_ts",
		}),
		checkpointTsLagGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "test_redo_checkpoint_ts_lag",
		}),
		resolvedTsGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "test_redo_resolved_ts",
		}),
		resolvedTsLagGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "test_redo_resolved_ts_lag",
		}),
	}
	m.watermark.Watermark = heartbeatpb.NewMaxWatermark()
	return m, selfNode.ID
}

func TestUpdateMetricsSyncPoint(t *testing.T) {
	cfID := common.NewChangeFeedIDWithName("test-syncpoint-metrics", common.DefaultKeyspaceName)
	newGauge := func(name string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: name})
	}
	barrier := &Barrier{}
	m := &Maintainer{
		changefeedID:         cfID,
		controller:           &Controller{barrier: barrier},
		pdClock:              pdutil.NewClock4Test(),
		checkpointTsGauge:    newGauge("test_syncpoint_checkpoint_ts"),
		checkpointTsLagGauge: newGauge("test_syncpoint_checkpoint_ts_lag"),
		resolvedTsGauge:      newGauge("test_syncpoint_resolved_ts"),
		resolvedTsLagGauge:   newGauge("test_syncpoint_resolved_ts_lag"),
	}
	m.watermark.Watermark = &heartbeatpb.Watermark{CheckpointTs: 1, ResolvedTs: 1}

	// The vecs are global, so compare against the series count left by other tests.
	tsSeries := func() int { return promtestutil.CollectAndCount(maintainerSyncPointTsGauge) }
	lagSeries := func() int { return promtestutil.CollectAndCount(maintainerSyncPointTsLagGauge) }
	baseTs, baseLag := tsSeries(), lagSeries()

	// no syncpoint written by this maintainer yet: no series
	m.updateMetrics()
	require.Nil(t, m.syncPointTsGauge)
	require.Nil(t, m.syncPointTsLagGauge)
	require.Equal(t, baseTs, tsSeries())
	require.Equal(t, baseLag, lagSeries())

	physical := time.Now().Add(-time.Minute)
	barrier.updateLastSyncPointTs(oracle.GoTimeToTS(physical))
	m.updateMetrics()
	require.Equal(t, baseTs+1, tsSeries())
	require.Equal(t, baseLag+1, lagSeries())
	require.Equal(t, float64(physical.UnixMilli()), promtestutil.ToFloat64(m.syncPointTsGauge))
	lag := promtestutil.ToFloat64(m.syncPointTsLagGauge)
	require.GreaterOrEqual(t, lag, 59.0)
	require.Less(t, lag, 70.0)

	// cleanup must delete the same labels updateMetrics created, otherwise the series leaks
	m.cleanupMetrics()
	require.Equal(t, baseTs, tsSeries())
	require.Equal(t, baseLag, lagSeries())
	require.False(t, maintainerSyncPointTsGauge.DeleteLabelValues(cfID.Keyspace(), cfID.Name()))
	require.False(t, maintainerSyncPointTsLagGauge.DeleteLabelValues(cfID.Keyspace(), cfID.Name()))
}

func TestMaintainerGetDispatcherCountAndTablesWithNilRedoController(t *testing.T) {
	t.Parallel()

	m := &Maintainer{
		controller: &Controller{},
	}
	require.Equal(t, 0, m.GetDispatcherCount(common.RedoMode))
	require.Nil(t, m.GetTables(common.RedoMode))
	require.Equal(t, 0, m.GetDispatcherCount(common.DefaultMode))
	require.Nil(t, m.GetTables(common.DefaultMode))

	mNil := &Maintainer{}
	require.Equal(t, 0, mNil.GetDispatcherCount(common.RedoMode))
	require.Nil(t, mNil.GetTables(common.RedoMode))
}

func TestPitrCheckpointSamplingSerializedWithAdmission(t *testing.T) {
	m, self := newMaintainerForCheckpointCalculationTest(t)
	m.initialized.Store(true)
	m.mc = messaging.NewMockMessageCenter()
	m.checkpointTsByCapture.Set(self, heartbeatpb.Watermark{CheckpointTs: 90, ResolvedTs: 90})
	m.controller.spanController.AdvanceMaintainerCommittedCheckpointTs(90)
	m.checkpointUpdateCh = make(chan struct{}, 1)
	sampled := make(chan bool, 1)
	release := make(chan struct{})
	var once, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	const hook = "github.com/pingcap/ticdc/maintainer/afterCheckpointSchedulerConstraint"
	require.NoError(t, failpoint.EnableCall(hook, func(current *Maintainer) {
		if current != m {
			return
		}
		once.Do(func() {
			protected := !m.checkpointAdmissionMu.TryLock()
			if !protected {
				m.checkpointAdmissionMu.Unlock()
			}
			sampled <- protected
			<-release
		})
	}))
	defer func() { require.NoError(t, failpoint.Disable(hook)) }()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); m.calCheckpointTs(ctx) }()
	defer func() { unblock(); cancel(); <-done }()
	select {
	case protected := <-sampled:
		require.True(t, protected, "admission must not run between constraint sampling and checkpoint publication")
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint hook was not reached")
	}
	admitted := make(chan struct{})
	go func() {
		defer close(admitted)
		m.onBlockStateRequest(&messaging.TargetMessage{From: self, Message: []messaging.IOTypeT{&heartbeatpb.BlockStatusRequest{
			ChangefeedID: m.changefeedID.ToPB(), Mode: common.DefaultMode,
			BlockStatuses: []*heartbeatpb.TableSpanBlockStatus{{ID: m.ddlSpan.ID.ToPB(), State: &heartbeatpb.State{
				BlockTs: 100, NeedAddedTables: []*heartbeatpb.Table{{SchemaID: 1, TableID: 20, Restored: true}},
			}}},
		}}})
	}()
	unblock()
	select {
	case <-admitted:
	case <-time.After(5 * time.Second):
		t.Fatal("restored admission did not finish")
	}
	require.True(t, m.controller.spanController.IsTableExists(20))
	m.checkpointTsByCapture.Set(self, heartbeatpb.Watermark{CheckpointTs: 200, ResolvedTs: 200})
	m.checkpointUpdateCh <- struct{}{}
	require.Eventually(t, func() bool { return m.getWatermark().CheckpointTs == 100 }, 5*time.Second, time.Millisecond)
	require.Equal(t, uint64(100), m.controller.spanController.GetMaintainerCommittedCheckpointTs())
	tasks := m.controller.spanController.GetTasksByTableID(20)
	require.Len(t, tasks, 1)
	message := tasks[0].NewAddDispatcherMessage(self, heartbeatpb.OperatorType_O_Add, 1)
	require.Equal(t, uint64(100), message.Message[0].(*heartbeatpb.ScheduleDispatcherRequest).Config.StartTs)
}
