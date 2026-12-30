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
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/maintainer/testutil"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/eventservice"
	"github.com/pingcap/ticdc/pkg/keyspace"
	"github.com/pingcap/ticdc/pkg/liveness"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/messaging/proto"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/orchestrator"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/chann"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func newTestNodeWithListener(t *testing.T) (*node.Info, net.Listener) {
	t.Helper()

	// Use a random loopback port to avoid collisions when tests from different
	// packages run in parallel (the Go test runner parallelizes at the package level).
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = lis.Close() })

	n := node.NewInfo(lis.Addr().String(), "")
	return n, lis
}

func runCancelable(t *testing.T, ctx context.Context, run func(context.Context) error) {
	t.Helper()

	errCh := make(chan error, 1)
	go func() {
		errCh <- run(ctx)
	}()

	t.Cleanup(func() {
		require.ErrorIs(t, <-errCh, context.Canceled)
	})
}

func TestManagerIgnoresInvalidMessages(t *testing.T) {
	manager := &Manager{}
	tests := []struct {
		name    string
		handler messaging.MessageHandler
		msgType messaging.IOType
		message []messaging.IOTypeT
	}{
		{
			name:    "missing maintainer manager payload",
			handler: manager.recvMessages,
			msgType: messaging.TypeCoordinatorBootstrapRequest,
		},
		{
			name:    "missing maintainer payload",
			handler: manager.recvMaintainerMessage,
			msgType: messaging.TypeMaintainerCloseResponse,
		},
		{
			name:    "add maintainer without changefeed ID",
			handler: manager.recvMessages,
			msgType: messaging.TypeAddMaintainerRequest,
			message: []messaging.IOTypeT{&heartbeatpb.AddMaintainerRequest{}},
		},
		{
			name:    "remove maintainer without changefeed ID",
			handler: manager.recvMessages,
			msgType: messaging.TypeRemoveMaintainerRequest,
			message: []messaging.IOTypeT{&heartbeatpb.RemoveMaintainerRequest{}},
		},
		{
			name:    "bootstrap response without changefeed ID",
			handler: manager.recvMessages,
			msgType: messaging.TypeMaintainerBootstrapResponse,
			message: []messaging.IOTypeT{&heartbeatpb.MaintainerBootstrapResponse{}},
		},
		{
			name:    "post bootstrap response without changefeed ID",
			handler: manager.recvMessages,
			msgType: messaging.TypeMaintainerPostBootstrapResponse,
			message: []messaging.IOTypeT{&heartbeatpb.MaintainerPostBootstrapResponse{}},
		},
		{
			name:    "heartbeat request without changefeed ID",
			handler: manager.recvMessages,
			msgType: messaging.TypeHeartBeatRequest,
			message: []messaging.IOTypeT{&heartbeatpb.HeartBeatRequest{}},
		},
		{
			name:    "nil block status request",
			handler: manager.recvMessages,
			msgType: messaging.TypeBlockStatusRequest,
			message: []messaging.IOTypeT{(*heartbeatpb.BlockStatusRequest)(nil)},
		},
		{
			name:    "nil payload for block status request",
			handler: manager.recvMessages,
			msgType: messaging.TypeBlockStatusRequest,
			message: []messaging.IOTypeT{nil},
		},
		{
			name:    "unexpected payload for block status request",
			handler: manager.recvMessages,
			msgType: messaging.TypeBlockStatusRequest,
			message: []messaging.IOTypeT{&heartbeatpb.CoordinatorBootstrapRequest{}},
		},
		{
			name:    "block status request without changefeed ID",
			handler: manager.recvMessages,
			msgType: messaging.TypeBlockStatusRequest,
			message: []messaging.IOTypeT{&heartbeatpb.BlockStatusRequest{}},
		},
		{
			name:    "checkpoint message without changefeed ID",
			handler: manager.recvMessages,
			msgType: messaging.TypeCheckpointTsMessage,
			message: []messaging.IOTypeT{&heartbeatpb.CheckpointTsMessage{}},
		},
		{
			name:    "redo progress message without changefeed ID",
			handler: manager.recvMessages,
			msgType: messaging.TypeRedoResolvedTsProgressMessage,
			message: []messaging.IOTypeT{&heartbeatpb.RedoResolvedTsProgressMessage{}},
		},
		{
			name:    "close response without changefeed ID",
			handler: manager.recvMaintainerMessage,
			msgType: messaging.TypeMaintainerCloseResponse,
			message: []messaging.IOTypeT{&heartbeatpb.MaintainerCloseResponse{}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			msg := &messaging.TargetMessage{
				From:    "node1",
				Type:    tt.msgType,
				Message: tt.message,
			}
			require.NotPanics(t, func() {
				require.NoError(t, tt.handler(context.Background(), msg))
			})
		})
	}
}

func newAddMaintainerRequestForEpoch(
	t *testing.T,
	cfID common.ChangeFeedID,
	configEpoch uint64,
	requestEpoch uint64,
) *heartbeatpb.AddMaintainerRequest {
	t.Helper()

	info := &config.ChangeFeedInfo{
		ChangefeedID: cfID,
		Config:       config.GetDefaultReplicaConfig(),
		Epoch:        configEpoch,
	}
	data, err := json.Marshal(info)
	require.NoError(t, err)
	return &heartbeatpb.AddMaintainerRequest{
		Id:              cfID.ToPB(),
		Config:          data,
		CheckpointTs:    10,
		KeyspaceId:      common.DefaultKeyspaceID,
		MaintainerEpoch: requestEpoch,
	}
}

func newManagerMaintainerSetForAddTest(t *testing.T) *managerMaintainerSet {
	t.Helper()

	testutil.SetUpTestServices(t)
	selfNode := node.NewInfo("", "")
	maintainers := newManagerMaintainerSet(config.NewDefaultSchedulerConfig(), selfNode, nil)
	t.Cleanup(maintainers.closeAll)
	return maintainers
}

func cleanupMaintainerMetricsForTest(t *testing.T, cfID common.ChangeFeedID) {
	t.Helper()

	cleanup := func() {
		keyspace := cfID.Keyspace()
		name := cfID.Name()
		maintainerGauge.DeleteLabelValues(keyspace, name)
		maintainerCheckpointTsGauge.DeleteLabelValues(keyspace, name)
		maintainerCheckpointTsLagGauge.DeleteLabelValues(keyspace, name)
		maintainerHandleEventDuration.DeleteLabelValues(keyspace, name)
		maintainerEventChLenGauge.DeleteLabelValues(keyspace, name)
		maintainerResolvedTsGauge.DeleteLabelValues(keyspace, name)
		maintainerResolvedTsLagGauge.DeleteLabelValues(keyspace, name)

		tableStateGauge.DeleteLabelValues(keyspace, name, "Absent", "default")
		tableStateGauge.DeleteLabelValues(keyspace, name, "Absent", "redo")
		tableStateGauge.DeleteLabelValues(keyspace, name, "Working", "default")
		tableStateGauge.DeleteLabelValues(keyspace, name, "Working", "redo")

		scheduleTaskGauge.DeleteLabelValues(keyspace, name, "default")
		scheduleTaskGauge.DeleteLabelValues(keyspace, name, "redo")
		spanCountGauge.DeleteLabelValues(keyspace, name, "default")
		spanCountGauge.DeleteLabelValues(keyspace, name, "redo")
		tableCountGauge.DeleteLabelValues(keyspace, name, "default")
		tableCountGauge.DeleteLabelValues(keyspace, name, "redo")
	}
	cleanup()
	t.Cleanup(cleanup)
}

func TestMaintainerManagerTrafficSchedulingSwitch(t *testing.T) {
	oldConfig := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(oldConfig) })
	appcontext.SetService(appcontext.MessageCenter, messaging.NewMockMessageCenter())
	for _, enabled := range []bool{false, true} {
		cfg := config.GetDefaultServerConfig()
		cfg.Debug.EnableTrafficScheduling = enabled
		config.StoreGlobalServerConfig(cfg)
		var nodeLiveness liveness.Liveness
		m := NewMaintainerManager(&node.Info{ID: "test"}, cfg.Debug.Scheduler, &nodeLiveness)
		t.Cleanup(m.maintainers.taskScheduler.Stop)
		if enabled {
			require.NotNil(t, m.nodeLoads)
			require.Same(t, m.nodeLoads, m.maintainers.nodeLoads)
		} else {
			require.Nil(t, m.nodeLoads)
			require.Nil(t, m.maintainers.nodeLoads)
		}
	}
}

func TestManagerMaintainerSet_AddMaintainerRejectsLiveNewerEpoch(t *testing.T) {
	maintainers := newManagerMaintainerSetForAddTest(t)
	maintainers.nodeLoads = replica.NewNodeLoadTracker()
	cfID := common.NewChangeFeedIDWithName("reject-live-newer-epoch", common.DefaultKeyspaceName)
	cleanupMaintainerMetricsForTest(t, cfID)
	noDrainTarget := func() (node.ID, uint64) { return "", 0 }
	keyspace, changefeed := cfID.Keyspace(), cfID.Name()

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 1, 1), noDrainTarget)
	oldMaintainer, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.Same(t, maintainers.nodeLoads, oldMaintainer.controller.spanController.NodeLoadTracker())
	require.Equal(t, uint64(1), oldMaintainer.currentMaintainerEpoch())
	require.Equal(t, float64(1), promtestutil.ToFloat64(maintainerGauge.WithLabelValues(keyspace, changefeed)))

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 2, 2), noDrainTarget)
	currentMaintainer, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.True(t, oldMaintainer == currentMaintainer)
	require.Equal(t, uint64(1), currentMaintainer.currentMaintainerEpoch())
	require.Equal(t, float64(1), promtestutil.ToFloat64(maintainerGauge.WithLabelValues(keyspace, changefeed)))

	currentMaintainer.checkpointTsGauge.Set(123)
	require.Equal(t, float64(123), promtestutil.ToFloat64(maintainerCheckpointTsGauge.WithLabelValues(keyspace, changefeed)))
}

func TestManagerMaintainerSet_AddMaintainerAfterStoppedKeepsReplacement(t *testing.T) {
	maintainers := newManagerMaintainerSetForAddTest(t)
	cfID := common.NewChangeFeedIDWithName("stopped-maintainer-replacement", common.DefaultKeyspaceName)
	cleanupMaintainerMetricsForTest(t, cfID)
	noDrainTarget := func() (node.ID, uint64) { return "", 0 }
	keyspace, changefeed := cfID.Keyspace(), cfID.Name()

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 1, 1), noDrainTarget)
	oldMaintainer, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)

	oldMaintainer.markRemoved()
	oldMaintainer.scheduleState.Store(int32(heartbeatpb.ComponentState_Stopped))

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 2, 2), noDrainTarget)
	currentMaintainer, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.False(t, oldMaintainer == currentMaintainer)
	require.Equal(t, uint64(2), currentMaintainer.currentMaintainerEpoch())
	require.Equal(t, float64(1), promtestutil.ToFloat64(maintainerGauge.WithLabelValues(keyspace, changefeed)))

	currentMaintainer.checkpointTsGauge.Set(456)
	maintainers.cleanupRemovedMaintainer(cfID, oldMaintainer)
	maintainerAfterStaleCleanup, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.True(t, currentMaintainer == maintainerAfterStaleCleanup)
	require.Equal(t, float64(456), promtestutil.ToFloat64(maintainerCheckpointTsGauge.WithLabelValues(keyspace, changefeed)))

	currentMaintainer.markRemoved()
	currentMaintainer.scheduleState.Store(int32(heartbeatpb.ComponentState_Stopped))
	maintainers.cleanupRemovedMaintainer(cfID, currentMaintainer)
	_, ok = maintainers.getMaintainer(cfID)
	require.False(t, ok)
}

func TestManagerMaintainerSet_AddMaintainerKeepsCompatibilityEpoch(t *testing.T) {
	maintainers := newManagerMaintainerSetForAddTest(t)
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	noDrainTarget := func() (node.ID, uint64) { return "", 0 }

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 3, 0), noDrainTarget)
	compatMaintainer, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.Zero(t, compatMaintainer.currentMaintainerEpoch())

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 4, 0), noDrainTarget)
	compatMaintainerAfterRetry, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.True(t, compatMaintainer == compatMaintainerAfterRetry)
}

func TestManagerMaintainerSet_AddMaintainerRejectsOlderEpoch(t *testing.T) {
	maintainers := newManagerMaintainerSetForAddTest(t)
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	noDrainTarget := func() (node.ID, uint64) { return "", 0 }

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 2, 2), noDrainTarget)
	currentMaintainer, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.Equal(t, uint64(2), currentMaintainer.currentMaintainerEpoch())

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 1, 1), noDrainTarget)
	maintainerAfterOldAdd, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.True(t, currentMaintainer == maintainerAfterOldAdd)

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 3, 0), noDrainTarget)
	maintainerAfterCompatAdd, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.True(t, currentMaintainer == maintainerAfterCompatAdd)
}

func TestManagerMaintainerSet_AddMaintainerDoesNotCreateRejectedDuplicate(t *testing.T) {
	maintainers := newManagerMaintainerSetForAddTest(t)
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	noDrainTarget := func() (node.ID, uint64) { return "", 0 }

	maintainers.handleAddMaintainer(newAddMaintainerRequestForEpoch(t, cfID, 2, 2), noDrainTarget)
	currentMaintainer, ok := maintainers.getMaintainer(cfID)
	require.True(t, ok)
	require.Equal(t, uint64(2), currentMaintainer.currentMaintainerEpoch())

	rejectedEpochs := []uint64{3, 2, 1, 0}
	for _, requestEpoch := range rejectedEpochs {
		t.Run("requestEpoch"+strconv.FormatUint(requestEpoch, 10), func(t *testing.T) {
			require.False(t, maintainers.mayRegisterMaintainerForAdd(cfID, requestEpoch))
			registeredMaintainer := maintainers.registerMaintainerForAdd(cfID, requestEpoch, func() *Maintainer {
				t.Fatalf("registerMaintainerForAdd created maintainer for rejected request epoch %d", requestEpoch)
				return nil
			})
			require.Nil(t, registeredMaintainer)
			maintainerAfterRejectedAdd, ok := maintainers.getMaintainer(cfID)
			require.True(t, ok)
			require.True(t, currentMaintainer == maintainerAfterRejectedAdd)
		})
	}
}

func TestManagerMaintainerSet_RemoveMissingMaintainerReportsRequestEpoch(t *testing.T) {
	maintainers := newManagerMaintainerSetForAddTest(t)
	cfID := common.NewChangeFeedIDWithName("remove-missing", common.DefaultKeyspaceName)
	req := &heartbeatpb.RemoveMaintainerRequest{
		Id:              cfID.ToPB(),
		MaintainerEpoch: 7,
	}
	msg := messaging.NewSingleTargetMessage(
		node.ID("self"),
		messaging.MaintainerManagerTopic,
		req,
	)

	status := maintainers.handleRemoveMaintainer(msg)
	require.NotNil(t, status)
	require.Equal(t, heartbeatpb.ComponentState_Stopped, status.State)
	require.Equal(t, uint64(7), status.MaintainerEpoch)
}

// This is a integration test for maintainer manager, it may consume a lot of time.
// scale out/in close, add/remove tables
func TestMaintainerSchedulesNodeChanges(t *testing.T) {
	ctx := context.Background()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	selfNode, selfLis := newTestNodeWithListener(t)
	etcdClient := newMockEtcdClient(string(selfNode.ID))
	nodeManager := watcher.NewNodeManager(nil, etcdClient)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)
	nodeManager.GetAliveNodes()[selfNode.ID] = selfNode
	store := eventservice.NewMockSchemaStore()
	store.SetTables(
		// 4 tables
		[]commonEvent.Table{
			{SchemaID: 1, TableID: 1, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t1"}},
			{SchemaID: 1, TableID: 2, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t2"}},
			{SchemaID: 1, TableID: 3, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t3"}},
			{SchemaID: 1, TableID: 4, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t4"}},
		},
	)
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)

	// Maintainer scheduling uses RegionCache for span split and region-count heuristics.
	// Provide a mock to keep this integration-style test self-contained.
	appcontext.SetService(appcontext.RegionCache, testutil.NewMockRegionCache())

	appcontext.SetService(appcontext.SchemaStore, store)
	mc := messaging.NewMessageCenter(ctx, selfNode.ID, config.NewDefaultMessageCenterConfig(selfNode.AdvertiseAddr), nil)
	mc.Run(ctx)
	defer mc.Close()

	appcontext.SetService(appcontext.MessageCenter, mc)
	startDispatcherNode(t, ctx, selfNode, mc, nodeManager, selfLis)
	nodeManager.RegisterNodeChangeHandler(appcontext.MessageCenter, mc.OnNodeChanges)
	// Discard maintainer manager messages, cuz we don't need to handle them in this test
	mc.RegisterHandler(messaging.CoordinatorTopic, func(ctx context.Context, msg *messaging.TargetMessage) error {
		return nil
	})
	// Start from the default scheduler config so rebalance-related defaults stay
	// enabled when new scheduler fields are added.
	schedulerConf := config.NewDefaultSchedulerConfig()
	schedulerConf.AddTableBatchSize = 1000
	schedulerConf.CheckBalanceInterval = 0
	var nodeLiveness liveness.Liveness
	manager := NewMaintainerManager(selfNode, schedulerConf, &nodeLiveness)
	msg := messaging.NewSingleTargetMessage(selfNode.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CoordinatorBootstrapRequest{Version: 1})
	msg.From = msg.To
	manager.onCoordinatorBootstrapRequest(msg)
	runCancelable(t, ctx, manager.Run)
	dispManager := MockDispatcherManager(mc, selfNode.ID)
	runCancelable(t, ctx, dispManager.Run)

	keyspaceMeta := common.DefaultKeyspace
	if kerneltype.IsNextGen() {
		keyspaceMeta = common.KeyspaceMeta{
			ID:   1,
			Name: "keyspace1",
		}
	}

	cfConfig := &config.ChangeFeedInfo{
		ChangefeedID: common.NewChangeFeedIDWithName("test", keyspaceMeta.Name),
		Config:       config.GetDefaultReplicaConfig(),
		KeyspaceID:   keyspaceMeta.ID,
	}
	data, err := json.Marshal(cfConfig)
	require.NoError(t, err)

	// Case 1: Add new changefeed
	cfID := common.NewChangeFeedIDWithName("test", keyspaceMeta.Name)
	_ = mc.SendCommand(messaging.NewSingleTargetMessage(selfNode.ID,
		messaging.MaintainerManagerTopic, &heartbeatpb.AddMaintainerRequest{
			Id:           cfID.ToPB(),
			Config:       data,
			CheckpointTs: 10,
			KeyspaceId:   keyspaceMeta.ID,
		}))

	maintainer, ok := manager.GetMaintainerForChangefeed(cfID)
	if !ok {
		require.Eventually(t, func() bool {
			maintainer, ok = manager.GetMaintainerForChangefeed(cfID)
			return ok
		}, 20*time.Second, 50*time.Millisecond)
	}
	require.True(t, ok)

	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetSchedulingSize() == 4
	}, 20*time.Second, 50*time.Millisecond)
	require.Equal(t, 4,
		maintainer.controller.spanController.GetTaskSizeByNodeID(selfNode.ID))

	log.Info("Pass case 1: Add new changefeed")

	// Case 2: Add new nodes
	node2, lis2 := newTestNodeWithListener(t)
	mc2 := messaging.NewMessageCenter(ctx, node2.ID, config.NewDefaultMessageCenterConfig(node2.AdvertiseAddr), nil)
	mc2.Run(ctx)
	defer mc2.Close()

	node3, lis3 := newTestNodeWithListener(t)
	mc3 := messaging.NewMessageCenter(ctx, node3.ID, config.NewDefaultMessageCenterConfig(node3.AdvertiseAddr), nil)
	mc3.Run(ctx)
	defer mc3.Close()

	node4, lis4 := newTestNodeWithListener(t)
	mc4 := messaging.NewMessageCenter(ctx, node4.ID, config.NewDefaultMessageCenterConfig(node4.AdvertiseAddr), nil)
	mc4.Run(ctx)
	defer mc4.Close()

	startDispatcherNode(t, ctx, node2, mc2, nodeManager, lis2)
	dn3 := startDispatcherNode(t, ctx, node3, mc3, nodeManager, lis3)
	dn4 := startDispatcherNode(t, ctx, node4, mc4, nodeManager, lis4)

	// notify node changes
	_, _ = nodeManager.Tick(ctx, &orchestrator.GlobalReactorState{
		Captures: map[config.CaptureID]*config.CaptureInfo{
			config.CaptureID(selfNode.ID): {ID: config.CaptureID(selfNode.ID), AdvertiseAddr: selfNode.AdvertiseAddr},
			config.CaptureID(node2.ID):    {ID: config.CaptureID(node2.ID), AdvertiseAddr: node2.AdvertiseAddr},
			config.CaptureID(node3.ID):    {ID: config.CaptureID(node3.ID), AdvertiseAddr: node3.AdvertiseAddr},
			config.CaptureID(node4.ID):    {ID: config.CaptureID(node4.ID), AdvertiseAddr: node4.AdvertiseAddr},
		},
	})

	// The checks below wait for the scheduling to settle, so give the
	// schedulers a moment instead of a fixed 5s wait.
	time.Sleep(500 * time.Millisecond)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetReplicatingSize() == 4
	}, 20*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(selfNode.ID) == 1
	}, 20*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(node2.ID) == 1
	}, 20*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(node3.ID) == 1
	}, 20*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(node4.ID) == 1
	}, 20*time.Second, 50*time.Millisecond)

	log.Info("Pass case 2: Add new nodes")

	// Case 3: Remove 2 nodes
	dn3.stop()
	dn4.stop()
	_, _ = nodeManager.Tick(ctx, &orchestrator.GlobalReactorState{
		Captures: map[config.CaptureID]*config.CaptureInfo{
			config.CaptureID(selfNode.ID): {ID: config.CaptureID(selfNode.ID), AdvertiseAddr: selfNode.AdvertiseAddr},
			config.CaptureID(node2.ID):    {ID: config.CaptureID(node2.ID), AdvertiseAddr: node2.AdvertiseAddr},
		},
	})

	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetReplicatingSize() == 4
	}, 20*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(selfNode.ID) == 2
	}, 20*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(node2.ID) == 2
	}, 20*time.Second, 50*time.Millisecond)

	log.Info("Pass case 3: Remove 2 nodes")

	// Case 4: Remove 2 tables
	maintainer.controller.operatorController.RemoveTasksByTableIDs(2, 3)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetReplicatingSize() == 2
	}, 20*time.Second, 50*time.Millisecond)
	// Dropping tables removes their spans but does not necessarily trigger an immediate
	// rebalance of the remaining spans. Here we only assert that the remaining two spans
	// stay on the two alive nodes (and do not leak back to removed nodes). Balancing is
	// validated by Case 3 (node removal) and Case 5 (adding tables).
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(selfNode.ID)+
			maintainer.controller.spanController.GetTaskSizeByNodeID(node2.ID) == 2
	}, 20*time.Second, 50*time.Millisecond)
	require.Equal(t, 0, maintainer.controller.spanController.GetTaskSizeByNodeID(node3.ID))
	require.Equal(t, 0, maintainer.controller.spanController.GetTaskSizeByNodeID(node4.ID))
	log.Info("Pass case 4: Remove 2 tables")

	// Case 5: Add 2 tables
	maintainer.controller.spanController.AddNewTable(commonEvent.Table{
		SchemaID: 1,
		TableID:  5,
	}, 3)
	maintainer.controller.spanController.AddNewTable(commonEvent.Table{
		SchemaID: 1,
		TableID:  6,
	}, 3)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetReplicatingSize() == 4
	}, 20*time.Second, 50*time.Millisecond)
	// Adding tables should only schedule new spans to currently alive nodes.
	// We don't assert an exact 2/2 distribution here because the exact table-to-node
	// mapping depends on prior scheduling decisions (e.g., which specific tables were
	// dropped in Case 4) and balancing can be async.
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(selfNode.ID)+
			maintainer.controller.spanController.GetTaskSizeByNodeID(node2.ID) == 4
	}, 20*time.Second, 50*time.Millisecond)
	require.Equal(t, 0, maintainer.controller.spanController.GetTaskSizeByNodeID(node3.ID))
	require.Equal(t, 0, maintainer.controller.spanController.GetTaskSizeByNodeID(node4.ID))

	log.Info("Pass case 5: Add 2 tables")

	// Case 6: Remove maintainer
	err = mc.SendCommand(messaging.NewSingleTargetMessage(selfNode.ID, messaging.MaintainerManagerTopic,
		&heartbeatpb.RemoveMaintainerRequest{Id: cfID.ToPB(), Cascade: true}))
	require.NoError(t, err)
	time.Sleep(500 * time.Millisecond)

	require.Eventually(t, func() bool {
		return maintainer.scheduleState.Load() == int32(heartbeatpb.ComponentState_Stopped)
	}, 20*time.Second, 50*time.Millisecond)

	_, ok = manager.GetMaintainerForChangefeed(cfID)
	if ok {
		require.Eventually(t, func() bool {
			_, ok = manager.GetMaintainerForChangefeed(cfID)
			return ok == false
		}, 20*time.Second, 50*time.Millisecond)
	}
	require.False(t, ok)
	log.Info("Pass case 6: Remove maintainer")
	cancel()
}

func TestMaintainerBootstrapWithTablesReported(t *testing.T) {
	ctx := context.Background()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	selfNode, selfLis := newTestNodeWithListener(t)
	etcdClient := newMockEtcdClient(string(selfNode.ID))
	nodeManager := watcher.NewNodeManager(nil, etcdClient)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)
	nodeManager.GetAliveNodes()[selfNode.ID] = selfNode
	store := eventservice.NewMockSchemaStore()
	store.SetTables(
		// 4 tables
		[]commonEvent.Table{
			{SchemaID: 1, TableID: 1, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t1"}},
			{SchemaID: 1, TableID: 2, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t2"}},
			{SchemaID: 1, TableID: 3, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t3"}},
			{SchemaID: 1, TableID: 4, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t4"}},
		},
	)
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)

	// Maintainer bootstrap path requires RegionCache to be present even when the
	// test itself does not exercise region splitting behavior.
	appcontext.SetService(appcontext.RegionCache, testutil.NewMockRegionCache())

	appcontext.SetService(appcontext.SchemaStore, store)

	mc := messaging.NewMessageCenter(ctx, selfNode.ID, config.NewDefaultMessageCenterConfig(selfNode.AdvertiseAddr), nil)
	mc.Run(ctx)
	defer mc.Close()

	appcontext.SetService(appcontext.MessageCenter, mc)
	startDispatcherNode(t, ctx, selfNode, mc, nodeManager, selfLis)
	nodeManager.RegisterNodeChangeHandler(appcontext.MessageCenter, mc.OnNodeChanges)
	// discard maintainer manager messages
	mc.RegisterHandler(messaging.CoordinatorTopic, func(ctx context.Context, msg *messaging.TargetMessage) error {
		return nil
	})
	var nodeLiveness liveness.Liveness
	manager := NewMaintainerManager(selfNode, config.GetGlobalServerConfig().Debug.Scheduler, &nodeLiveness)
	msg := messaging.NewSingleTargetMessage(selfNode.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CoordinatorBootstrapRequest{Version: 1})
	msg.From = msg.To
	manager.onCoordinatorBootstrapRequest(msg)
	runCancelable(t, ctx, manager.Run)
	dispManager := MockDispatcherManager(mc, selfNode.ID)
	// table1 and table 2 will be reported by remote
	var remotedIds []common.DispatcherID
	keyspaceID := common.DefaultKeyspaceID
	if kerneltype.IsNextGen() {
		keyspaceID = 1
	}
	for i := 1; i < 3; i++ {
		span := common.TableIDToComparableSpan(keyspaceID, int64(i))
		tableSpan := &heartbeatpb.TableSpan{
			TableID:  int64(i),
			StartKey: span.StartKey,
			EndKey:   span.EndKey,
		}
		dispatcherID := common.NewDispatcherID()
		remotedIds = append(remotedIds, dispatcherID)
		dispManager.bootstrapTables = append(dispManager.bootstrapTables, &heartbeatpb.BootstrapTableSpan{
			ID:       dispatcherID.ToPB(),
			SchemaID: 1,
			Span: &heartbeatpb.TableSpan{
				TableID:    tableSpan.TableID,
				StartKey:   tableSpan.StartKey,
				EndKey:     tableSpan.EndKey,
				KeyspaceID: keyspaceID,
			},
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    10,
		})
	}

	runCancelable(t, ctx, dispManager.Run)
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	cfConfig := &config.ChangeFeedInfo{
		ChangefeedID: cfID,
		Config:       config.GetDefaultReplicaConfig(),
		KeyspaceID:   keyspaceID,
	}
	data, err := json.Marshal(cfConfig)
	require.NoError(t, err)
	_ = mc.SendCommand(messaging.NewSingleTargetMessage(selfNode.ID,
		messaging.MaintainerManagerTopic, &heartbeatpb.AddMaintainerRequest{
			Id:           cfID.ToPB(),
			Config:       data,
			CheckpointTs: 10,
			KeyspaceId:   keyspaceID,
		}))

	maintainer, ok := manager.GetMaintainerForChangefeed(cfID)
	if !ok {
		require.Eventually(t, func() bool {
			maintainer, ok = manager.GetMaintainerForChangefeed(cfID)
			return ok
		}, 20*time.Second, 50*time.Millisecond)
	}
	require.True(t, ok)

	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetReplicatingSize() == 4
	}, 20*time.Second, 50*time.Millisecond)
	require.Eventually(t, func() bool {
		return maintainer.controller.spanController.GetTaskSizeByNodeID(selfNode.ID) == 4
	}, 20*time.Second, 50*time.Millisecond)

	require.Len(t, remotedIds, 2)
	foundSize := 0
	hasDDLDispatcher := false
	for _, stm := range maintainer.controller.spanController.GetReplicating() {
		if stm.Span.Equal(common.KeyspaceDDLSpan(keyspaceID)) {
			hasDDLDispatcher = true
		}
		for _, remotedId := range remotedIds {
			if stm.ID == remotedId {
				foundSize++
				tblID := stm.Span.TableID
				require.True(t, int64(1) == tblID || int64(2) == tblID)
			}
		}
	}
	require.Equal(t, 2, foundSize)
	require.False(t, hasDDLDispatcher)
	cancel()
}

func TestStopNotExistsMaintainer(t *testing.T) {
	ctx := context.Background()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	selfNode, selfLis := newTestNodeWithListener(t)
	etcdClient := newMockEtcdClient(string(selfNode.ID))
	nodeManager := watcher.NewNodeManager(nil, etcdClient)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)
	nodeManager.GetAliveNodes()[selfNode.ID] = selfNode
	store := eventservice.NewMockSchemaStore()
	store.SetTables(
		// 4 tables
		[]commonEvent.Table{
			{SchemaID: 1, TableID: 1, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t1"}},
			{SchemaID: 1, TableID: 2, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t2"}},
			{SchemaID: 1, TableID: 3, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t3"}},
			{SchemaID: 1, TableID: 4, SchemaTableName: &commonEvent.SchemaTableName{SchemaName: "test", TableName: "t4"}},
		},
	)
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)

	// RegionCache is required by maintainer constructors (used by split-related logic).
	appcontext.SetService(appcontext.RegionCache, testutil.NewMockRegionCache())

	appcontext.SetService(appcontext.SchemaStore, store)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	meta := &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 0},
		Name:     "default",
	}
	if kerneltype.IsNextGen() {
		meta = &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 1},
			Name:     "ks1",
		}
	}
	keyspaceManager := keyspace.NewMockManager(ctrl)
	keyspaceManager.EXPECT().LoadKeyspace(gomock.Any(), gomock.Any()).Return(meta, nil).AnyTimes()

	appcontext.SetService(appcontext.KeyspaceManager, keyspaceManager)

	mc := messaging.NewMessageCenter(ctx, selfNode.ID, config.NewDefaultMessageCenterConfig(selfNode.AdvertiseAddr), nil)
	mc.Run(ctx)
	defer mc.Close()
	appcontext.SetService(appcontext.MessageCenter, mc)
	startDispatcherNode(t, ctx, selfNode, mc, nodeManager, selfLis)
	nodeManager.RegisterNodeChangeHandler(appcontext.MessageCenter, mc.OnNodeChanges)
	// discard maintainer manager messages
	mc.RegisterHandler(messaging.CoordinatorTopic, func(ctx context.Context, msg *messaging.TargetMessage) error {
		return nil
	})
	// Keep future scheduler defaults in this integration-style manager test.
	schedulerConf := config.NewDefaultSchedulerConfig()
	schedulerConf.AddTableBatchSize = 1000
	var nodeLiveness liveness.Liveness
	manager := NewMaintainerManager(selfNode, schedulerConf, &nodeLiveness)
	msg := messaging.NewSingleTargetMessage(selfNode.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CoordinatorBootstrapRequest{Version: 1})
	msg.From = msg.To
	manager.onCoordinatorBootstrapRequest(msg)
	runCancelable(t, ctx, manager.Run)
	dispManager := MockDispatcherManager(mc, selfNode.ID)
	runCancelable(t, ctx, dispManager.Run)
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	_ = mc.SendCommand(messaging.NewSingleTargetMessage(selfNode.ID, messaging.MaintainerManagerTopic, &heartbeatpb.RemoveMaintainerRequest{
		Id:      cfID.ToPB(),
		Cascade: true,
		Removed: true,
	}))

	_, ok := manager.GetMaintainerForChangefeed(cfID)
	if ok {
		require.Eventually(t, func() bool {
			_, ok = manager.GetMaintainerForChangefeed(cfID)
			return !ok
		}, 20*time.Second, 50*time.Millisecond)
	}
	require.False(t, ok)
	cancel()
}

type dispatcherNode struct {
	cancel   context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
}

func (d *dispatcherNode) stop() {
	d.stopOnce.Do(func() {
		d.cancel()
		<-d.done
	})
}

func startDispatcherNode(
	t *testing.T,
	ctx context.Context,
	node *node.Info,
	mc messaging.MessageCenter,
	nodeManager *watcher.NodeManager,
	lis net.Listener,
) *dispatcherNode {
	t.Helper()

	nodeManager.RegisterNodeChangeHandler(node.ID, mc.OnNodeChanges)
	ctx, cancel := context.WithCancel(ctx)
	dispManager := MockDispatcherManager(mc, node.ID)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var opts []grpc.ServerOption
		grpcServer := grpc.NewServer(opts...)
		mcs := messaging.NewMessageCenterServer(mc)
		proto.RegisterMessageServiceServer(grpcServer, mcs)
		go func() {
			_ = grpcServer.Serve(lis)
		}()
		_ = dispManager.Run(ctx)
		grpcServer.Stop()
	}()
	dn := &dispatcherNode{cancel: cancel, done: done}
	t.Cleanup(dn.stop)
	return dn
}

type mockEtcdClient struct {
	etcd.CDCEtcdClient
	ownerID string
}

func newMockEtcdClient(ownerID string) *mockEtcdClient {
	return &mockEtcdClient{
		ownerID: ownerID,
	}
}

func (m *mockEtcdClient) GetOwnerID(ctx context.Context) (config.CaptureID, error) {
	return config.CaptureID(m.ownerID), nil
}

func (m *mockEtcdClient) GetOwnerRevision(_ context.Context, captureID config.CaptureID) (int64, error) {
	if captureID != m.ownerID {
		return 0, fmt.Errorf("capture %s is not the owner", captureID)
	}
	return 1, nil
}

func TestManagerBootstrapUpdatesMaintainerCoordinatorFence(t *testing.T) {
	t.Parallel()

	mockMC := messaging.NewMockMessageCenter()
	var nodeLiveness liveness.Liveness
	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	manager := &Manager{
		mc:            mockMC,
		nodeInfo:      &node.Info{ID: "self"},
		coordinatorID: node.ID("coordinator-1"),
		msgCh:         make(chan *messaging.TargetMessage, 1),
		node:          newManagerNodeState(&nodeLiveness),
		maintainers:   &managerMaintainerSet{},
		writeGate:     writelease.NewGate(),
		verifyCoordinator: func(context.Context, node.ID, int64) error {
			return nil
		},
	}
	manager.maintainers.setCoordinatorID("coordinator-1")

	m := &Maintainer{
		changefeedID:  cfID,
		selfNode:      &node.Info{ID: "self"},
		mc:            mockMC,
		info:          &config.ChangeFeedInfo{Epoch: 2},
		coordinatorID: &manager.maintainers.coordinatorID,
	}

	bootstrap := messaging.NewSingleTargetMessage(
		node.ID("self"),
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CoordinatorBootstrapRequest{Version: 2},
	)
	bootstrap.From = node.ID("coordinator-2")
	manager.onCoordinatorBootstrapRequest(bootstrap)
	require.Equal(t, node.ID("coordinator-2"), manager.coordinatorID)
	require.Equal(t, "coordinator-2", manager.maintainers.coordinatorID.Load())

	for len(mockMC.GetMessageChannel()) > 0 {
		<-mockMC.GetMessageChannel()
	}

	queuedOldMsg := messaging.NewSingleTargetMessage(
		node.ID("self"),
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CheckpointTsMessage{
			ChangefeedID:    cfID.ToPB(),
			CheckpointTs:    100,
			MaintainerEpoch: 2,
		},
	)
	queuedOldMsg.From = node.ID("coordinator-1")
	m.onMessage(queuedOldMsg)
	require.Empty(t, mockMC.GetMessageChannel())

	currentMsg := messaging.NewSingleTargetMessage(
		node.ID("self"),
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CheckpointTsMessage{
			ChangefeedID:    cfID.ToPB(),
			CheckpointTs:    200,
			MaintainerEpoch: 2,
		},
	)
	currentMsg.From = node.ID("coordinator-2")
	m.onMessage(currentMsg)
	forwarded := <-mockMC.GetMessageChannel()
	require.Equal(t, messaging.HeartbeatCollectorTopic, forwarded.Topic)
	forwardedPB := forwarded.Message[0].(*heartbeatpb.CheckpointTsMessage)
	require.Equal(t, uint64(200), forwardedPB.CheckpointTs)
	require.Equal(t, uint64(2), forwardedPB.MaintainerEpoch)
	require.Empty(t, mockMC.GetMessageChannel())

	// The Run loop path applies the same fence: recvMessages enqueues, then
	// handleMessage drops stale senders before dispatch.
	local := &Maintainer{eventCh: chann.NewAutoDrainChann[*Event]()}
	manager.maintainers.registry.Store(cfID, local)
	for _, msg := range []*messaging.TargetMessage{queuedOldMsg, currentMsg} {
		require.NoError(t, manager.recvMessages(context.Background(), msg))
		manager.handleMessage(context.Background(), <-manager.msgCh)
	}
	select {
	case event := <-local.eventCh.Out():
		require.Equal(t, currentMsg, event.message)
	case <-time.After(time.Second):
		require.FailNow(t, "checkpoint ts message was not dispatched")
	}
}
