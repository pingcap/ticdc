// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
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
	"math"
	"testing"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/liveness"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/stretchr/testify/require"
)

func TestSetNodeLivenessRejectEpochMismatch(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.coordinatorID = node.ID("coordinator")
	m.coordinatorVersion = 1

	req := &heartbeatpb.SetNodeLivenessRequest{
		Target:    heartbeatpb.NodeLiveness_DRAINING,
		NodeEpoch: m.node.nodeEpoch + 1,
	}
	msg := messaging.NewSingleTargetMessage(m.nodeInfo.ID, messaging.MaintainerManagerTopic, req)
	msg.From = m.coordinatorID

	m.onSetNodeLivenessRequest(msg)

	out := <-mc.GetMessageChannel()
	require.Equal(t, messaging.TypeSetNodeLivenessResponse, out.Type)
	resp := out.Message[0].(*heartbeatpb.SetNodeLivenessResponse)
	require.Equal(t, heartbeatpb.NodeLiveness_ALIVE, resp.Applied)
	require.Equal(t, m.node.nodeEpoch, resp.NodeEpoch)
	require.Equal(t, liveness.CaptureAlive, nodeLiveness.Load())
}

func TestSetNodeLivenessApplyTransition(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.coordinatorID = node.ID("coordinator")
	m.coordinatorVersion = 1

	req := &heartbeatpb.SetNodeLivenessRequest{
		Target:    heartbeatpb.NodeLiveness_DRAINING,
		NodeEpoch: m.node.nodeEpoch,
	}
	msg := messaging.NewSingleTargetMessage(m.nodeInfo.ID, messaging.MaintainerManagerTopic, req)
	msg.From = m.coordinatorID

	m.onSetNodeLivenessRequest(msg)

	// Successful transition sends both a node heartbeat and a response.
	first := <-mc.GetMessageChannel()
	second := <-mc.GetMessageChannel()
	require.ElementsMatch(t,
		[]messaging.IOType{messaging.TypeNodeHeartbeatRequest, messaging.TypeSetNodeLivenessResponse},
		[]messaging.IOType{first.Type, second.Type},
	)
	require.Equal(t, liveness.CaptureDraining, nodeLiveness.Load())
}

func TestSetDispatcherDrainTargetApplyAndClear(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.coordinatorID = node.ID("coordinator")

	msg := messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.SetDispatcherDrainTargetRequest{
			TargetNodeId: "n2",
			TargetEpoch:  1,
		},
	)
	msg.From = m.coordinatorID
	m.onSetDispatcherDrainTargetRequest(msg)
	target, epoch := m.getDispatcherDrainTarget()
	require.Equal(t, node.ID("n2"), target)
	require.Equal(t, uint64(1), epoch)

	msg = messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.SetDispatcherDrainTargetRequest{
			TargetNodeId: "",
			TargetEpoch:  1,
		},
	)
	msg.From = m.coordinatorID
	m.onSetDispatcherDrainTargetRequest(msg)
	target, epoch = m.getDispatcherDrainTarget()
	require.Equal(t, node.ID(""), target)
	require.Equal(t, uint64(1), epoch)
}

func TestSetDispatcherDrainTargetRejectStaleUpdate(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.coordinatorID = node.ID("coordinator")

	apply := func(target string, epoch uint64) {
		msg := messaging.NewSingleTargetMessage(
			m.nodeInfo.ID,
			messaging.MaintainerManagerTopic,
			&heartbeatpb.SetDispatcherDrainTargetRequest{
				TargetNodeId: target,
				TargetEpoch:  epoch,
			},
		)
		msg.From = m.coordinatorID
		m.onSetDispatcherDrainTargetRequest(msg)
	}

	apply("n2", 1)
	apply("", 1)
	apply("n2", 1) // stale reactivation at the same epoch should be ignored.
	target, epoch := m.getDispatcherDrainTarget()
	require.Equal(t, node.ID(""), target)
	require.Equal(t, uint64(1), epoch)

	apply("n3", 0) // stale lower epoch.
	target, epoch = m.getDispatcherDrainTarget()
	require.Equal(t, node.ID(""), target)
	require.Equal(t, uint64(1), epoch)

	apply("n4", 2) // new epoch should be accepted.
	target, epoch = m.getDispatcherDrainTarget()
	require.Equal(t, node.ID("n4"), target)
	require.Equal(t, uint64(2), epoch)
}

func TestSetDispatcherDrainTargetSendsNodeHeartbeatAck(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.coordinatorID = node.ID("coordinator")
	m.coordinatorVersion = 1

	apply := func(target string, epoch uint64) *heartbeatpb.NodeHeartbeat {
		msg := messaging.NewSingleTargetMessage(
			m.nodeInfo.ID,
			messaging.MaintainerManagerTopic,
			&heartbeatpb.SetDispatcherDrainTargetRequest{
				TargetNodeId: target,
				TargetEpoch:  epoch,
			},
		)
		msg.From = m.coordinatorID
		m.onSetDispatcherDrainTargetRequest(msg)

		out := <-mc.GetMessageChannel()
		require.Equal(t, messaging.TypeNodeHeartbeatRequest, out.Type)
		return out.Message[0].(*heartbeatpb.NodeHeartbeat)
	}

	hb := apply("n2", 1)
	require.Equal(t, "n2", hb.DispatcherDrainTargetNodeId)
	require.Equal(t, uint64(1), hb.DispatcherDrainTargetEpoch)

	hb = apply("", 1)
	require.Equal(t, "", hb.DispatcherDrainTargetNodeId)
	require.Equal(t, uint64(1), hb.DispatcherDrainTargetEpoch)

	// Same-epoch reactivation is rejected locally, but retries should still get
	// an immediate heartbeat that reflects the latest applied snapshot.
	hb = apply("n2", 1)
	require.Equal(t, "", hb.DispatcherDrainTargetNodeId)
	require.Equal(t, uint64(1), hb.DispatcherDrainTargetEpoch)
}

func TestCoordinatorBootstrapResponseIncludesDispatcherDrainTarget(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.verifyCoordinator = func(context.Context, node.ID, int64) error { return nil }
	require.True(t, m.node.tryUpdateDispatcherDrainTarget(node.ID("n2"), 7))

	req := messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CoordinatorBootstrapRequest{Version: 1},
	)
	req.From = node.ID("coordinator")
	m.onCoordinatorBootstrapRequest(req)

	out := <-mc.GetMessageChannel()
	require.Equal(t, messaging.TypeCoordinatorBootstrapResponse, out.Type)
	resp := out.Message[0].(*heartbeatpb.CoordinatorBootstrapResponse)
	require.Equal(t, "n2", resp.DispatcherDrainTargetNodeId)
	require.Equal(t, uint64(7), resp.DispatcherDrainTargetEpoch)
	require.Equal(t, uint32(2), resp.DrainProtocolVersion)
	require.Equal(t, heartbeatpb.CurrentWriteLeaseProtocolVersion, resp.WriteLeaseProtocolVersion)
	require.Equal(t, heartbeatpb.CurrentNodeLoadProtocolVersion, resp.NodeLoadProtocolVersion)
}

func TestCoordinatorBootstrapNegotiatesP2PWriteLease(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)
	gate := writelease.NewGate()
	appcontext.SetService(appcontext.CaptureWriteGate, gate)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.verifyCoordinator = func(context.Context, node.ID, int64) error { return nil }
	require.True(t, gate.RenewEtcd(time.Now(), writelease.EtcdProofDuration))
	require.True(t, gate.IsWritable())

	bootstrap := func(coordinator node.ID, protocolVersion uint32) {
		message := messaging.NewSingleTargetMessage(
			m.nodeInfo.ID,
			messaging.MaintainerManagerTopic,
			&heartbeatpb.CoordinatorBootstrapRequest{
				Version:                   1,
				WriteLeaseProtocolVersion: protocolVersion,
			},
		)
		message.From = coordinator
		m.onCoordinatorBootstrapRequest(message)
		// Bootstrap response and the forced node heartbeat.
		<-mc.GetMessageChannel()
		<-mc.GetMessageChannel()
	}

	bootstrap(node.ID("new-coordinator"), heartbeatpb.CurrentWriteLeaseProtocolVersion)
	require.True(t, gate.Status().P2PRequired)
	require.False(t, gate.IsWritable())

	bootstrap(node.ID("legacy-coordinator"), heartbeatpb.LegacyWriteLeaseProtocolVersion)
	require.False(t, gate.Status().P2PRequired)
	require.True(t, gate.IsWritable())

	bootstrap(node.ID("future-coordinator"), heartbeatpb.CurrentWriteLeaseProtocolVersion+1)
	require.False(t, gate.Status().P2PRequired)
	require.True(t, gate.IsWritable())
}

func TestCoordinatorBootstrapRequiresElectionOwner(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.verifyCoordinator = func(_ context.Context, id node.ID, version int64) error {
		if id != node.ID("coordinator") || version != 7 {
			return fmt.Errorf("not the current election owner")
		}
		return nil
	}

	forged := messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CoordinatorBootstrapRequest{Version: math.MaxInt64},
	)
	forged.From = node.ID("attacker")
	m.onCoordinatorBootstrapRequest(forged)
	require.True(t, m.coordinatorID.IsEmpty())
	require.Zero(t, m.coordinatorVersion)
	require.Empty(t, mc.GetMessageChannel())

	valid := messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.CoordinatorBootstrapRequest{Version: 7},
	)
	valid.From = node.ID("coordinator")
	m.onCoordinatorBootstrapRequest(valid)
	require.Equal(t, node.ID("coordinator"), m.coordinatorID)
	require.Equal(t, int64(7), m.coordinatorVersion)
}

func TestNodeHeartbeatResponseRenewsP2PWriteLease(t *testing.T) {
	oldConfig := config.GetGlobalServerConfig()
	cfg := oldConfig.Clone()
	cfg.Debug.EnableTrafficScheduling = true
	config.StoreGlobalServerConfig(cfg)
	t.Cleanup(func() { config.StoreGlobalServerConfig(oldConfig) })

	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)
	gate := writelease.NewGate()
	appcontext.SetService(appcontext.CaptureWriteGate, gate)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.nodeStats = resource.NewNodeStats()
	require.True(t, m.nodeLoads.CountOnly(), "start with count balancing before the first grant")
	m.coordinatorID = node.ID("coordinator")
	m.coordinatorVersion = 10
	gate.SetP2PRequired(true)
	require.True(t, gate.RenewEtcd(time.Now(), writelease.EtcdProofDuration))

	m.sendNodeHeartbeat(true)
	heartbeatMessage := <-mc.GetMessageChannel()
	heartbeat := heartbeatMessage.Message[0].(*heartbeatpb.NodeHeartbeat)
	require.Equal(t, heartbeatpb.CurrentWriteLeaseProtocolVersion, heartbeat.WriteLeaseProtocolVersion)
	require.NotZero(t, heartbeat.WriteLeaseRequestSeq)
	require.NotNil(t, heartbeat.NodeLoad)
	require.Zero(t, heartbeat.NodeLoad.SampleSeq)
	require.Empty(t, heartbeat.NodeLoad.Resources)

	load := resource.Load{resource.Sink: 1234}
	responseMessage := messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.NodeHeartbeatResponse{
			CoordinatorVersion:      10,
			TargetNodeEpoch:         m.node.nodeEpoch,
			RequestSeq:              heartbeat.WriteLeaseRequestSeq,
			LeaseDurationMs:         uint64(writelease.P2PLeaseDuration.Milliseconds()),
			NodeLoads:               []*heartbeatpb.NodeLoad{load.ToNodeLoad("n1", load)},
			NodeLoadProtocolVersion: heartbeatpb.CurrentNodeLoadProtocolVersion,
		},
	)
	responseMessage.From = m.coordinatorID
	m.onNodeHeartbeatResponse(responseMessage)

	require.True(t, gate.IsWritable())
	snapshot, ok := m.nodeLoads.Snapshot(map[node.ID]*node.Info{"n1": {ID: "n1"}}, time.Now())
	require.True(t, ok)
	require.Equal(t, float64(1234), snapshot.Rates["n1"][resource.Sink])

	// An old coordinator response cannot renew a new request.
	m.writeGate.InvalidateP2P()
	responseMessage.Message[0].(*heartbeatpb.NodeHeartbeatResponse).CoordinatorVersion = 9
	responseMessage.Message[0].(*heartbeatpb.NodeHeartbeatResponse).NodeLoadProtocolVersion = 0
	responseMessage.Message[0].(*heartbeatpb.NodeHeartbeatResponse).NodeLoads[0].Resources[0].BytesPerSecond = 9999
	m.onNodeHeartbeatResponse(responseMessage)
	require.False(t, gate.IsWritable())
	snapshot, _ = m.nodeLoads.Snapshot(map[node.ID]*node.Info{"n1": {ID: "n1"}}, time.Now())
	require.Equal(t, float64(1234), snapshot.Rates["n1"][resource.Sink], "stale coordinator cannot replace node load")

	// Replaying an already applied sequence from the current coordinator is also rejected.
	responseMessage.Message[0].(*heartbeatpb.NodeHeartbeatResponse).CoordinatorVersion = 10
	m.onNodeHeartbeatResponse(responseMessage)
	require.False(t, gate.IsWritable())
	snapshot, _ = m.nodeLoads.Snapshot(map[node.ID]*node.Info{"n1": {ID: "n1"}}, time.Now())
	require.Equal(t, float64(1234), snapshot.Rates["n1"][resource.Sink], "replayed response cannot replace node load")

	// A lease-only grant must renew write access without clearing the snapshot.
	m.sendNodeHeartbeat(true)
	next := (<-mc.GetMessageChannel()).Message[0].(*heartbeatpb.NodeHeartbeat)
	grant := responseMessage.Message[0].(*heartbeatpb.NodeHeartbeatResponse)
	require.False(t, m.nodeLoads.CountOnly(), "a rejected grant cannot change capability")
	skipped := *grant
	skipped.NodeLoadProtocolVersion = heartbeatpb.CurrentNodeLoadProtocolVersion
	skipped.RequestSeq = next.WriteLeaseRequestSeq
	skipped.NodeLoads = nil
	leaseOnly := messaging.NewSingleTargetMessage(m.nodeInfo.ID, messaging.MaintainerManagerTopic, &skipped)
	leaseOnly.From = m.coordinatorID
	m.onNodeHeartbeatResponse(leaseOnly)
	require.True(t, gate.IsWritable())
	snapshot, ok = m.nodeLoads.Snapshot(map[node.ID]*node.Info{"n1": {ID: "n1"}}, time.Now())
	require.True(t, ok)
	require.Equal(t, float64(1234), snapshot.Rates["n1"][resource.Sink])

	// Failover must discard the old view even while it is still fresh.
	m.verifyCoordinator = func(context.Context, node.ID, int64) error { return nil }
	bootstrap := messaging.NewSingleTargetMessage(m.nodeInfo.ID, messaging.MaintainerManagerTopic,
		&heartbeatpb.CoordinatorBootstrapRequest{Version: 11})
	bootstrap.From = "new-coordinator"
	m.onCoordinatorBootstrapRequest(bootstrap)
	_, ok = m.nodeLoads.Snapshot(map[node.ID]*node.Info{"n1": {ID: "n1"}}, time.Now())
	require.False(t, ok)
	require.True(t, m.nodeLoads.CountOnly(), "switch to count balancing until the new coordinator confirms support")
}

func TestNodeHeartbeatResponseUpdatesClusterP2PMode(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)
	gate := writelease.NewGate()
	appcontext.SetService(appcontext.CaptureWriteGate, gate)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.coordinatorID = node.ID("coordinator")
	m.coordinatorVersion = 10
	require.True(t, gate.RenewEtcd(time.Now(), writelease.EtcdProofDuration))

	m.sendNodeHeartbeat(true)
	heartbeatMessage := <-mc.GetMessageChannel()
	heartbeat := heartbeatMessage.Message[0].(*heartbeatpb.NodeHeartbeat)
	grant := messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.NodeHeartbeatResponse{
			CoordinatorVersion: 10,
			TargetNodeEpoch:    m.node.nodeEpoch,
			RequestSeq:         heartbeat.WriteLeaseRequestSeq,
			LeaseDurationMs:    uint64(writelease.P2PLeaseDuration.Milliseconds()),
		},
	)
	grant.From = m.coordinatorID
	m.onNodeHeartbeatResponse(grant)
	require.True(t, gate.Status().P2PRequired)
	require.True(t, gate.IsWritable())

	m.sendNodeHeartbeat(true)
	heartbeatMessage = <-mc.GetMessageChannel()
	heartbeat = heartbeatMessage.Message[0].(*heartbeatpb.NodeHeartbeat)
	disable := messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.NodeHeartbeatResponse{
			CoordinatorVersion: 10,
			TargetNodeEpoch:    m.node.nodeEpoch,
			RequestSeq:         heartbeat.WriteLeaseRequestSeq,
			LeaseDurationMs:    0,
		},
	)
	disable.From = m.coordinatorID
	m.onNodeHeartbeatResponse(disable)
	require.False(t, gate.Status().P2PRequired)
	require.True(t, gate.IsWritable())
}

func TestNodeHeartbeatResponseEchoesWitnessChallenge(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)
	appcontext.SetService(appcontext.CaptureWriteGate, writelease.NewGate())

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)
	m.coordinatorID = node.ID("coordinator")
	m.coordinatorVersion = 10
	m.nodeStats = resource.NewNodeStats()
	m.nodeStats.Snapshot(time.Now().Add(-resource.SampleInterval))
	m.sendNodeHeartbeat(true)
	first := (<-mc.GetMessageChannel()).Message[0].(*heartbeatpb.NodeHeartbeat)
	require.NotZero(t, first.GetNodeLoad().GetSampleSeq())

	challenge := &heartbeatpb.WriteLeaseWitnessChallenge{
		CoordinatorVersion:   10,
		CoordinatorNodeEpoch: 11,
		SelfRequestSeq:       7,
		WitnessNodeEpoch:     m.node.nodeEpoch,
		Nonce:                []byte("nonce"),
	}
	message := messaging.NewSingleTargetMessage(
		m.nodeInfo.ID,
		messaging.MaintainerManagerTopic,
		&heartbeatpb.NodeHeartbeatResponse{
			CoordinatorVersion: 10,
			TargetNodeEpoch:    m.node.nodeEpoch,
			WitnessChallenge:   challenge,
		},
	)
	message.From = m.coordinatorID
	m.onNodeHeartbeatResponse(message)

	heartbeatMessage := <-mc.GetMessageChannel()
	heartbeat := heartbeatMessage.Message[0].(*heartbeatpb.NodeHeartbeat)
	require.Greater(t, heartbeat.WriteLeaseRequestSeq, first.WriteLeaseRequestSeq)
	require.Nil(t, heartbeat.NodeLoad, "a forced witness ack must not resend the last completed sample")
	ack := heartbeat.GetWriteLeaseWitnessAck()
	require.NotNil(t, ack)
	require.Equal(t, challenge.CoordinatorVersion, ack.CoordinatorVersion)
	require.Equal(t, challenge.CoordinatorNodeEpoch, ack.CoordinatorNodeEpoch)
	require.Equal(t, challenge.SelfRequestSeq, ack.SelfRequestSeq)
	require.Equal(t, challenge.WitnessNodeEpoch, ack.WitnessNodeEpoch)
	require.Equal(t, challenge.Nonce, ack.Nonce)
}

func TestAddMaintainerIgnoreInvalidConfig(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)

	changefeedID := common.NewChangeFeedIDWithName("cf-invalid-config", common.DefaultKeyspaceName)
	status := m.onAddMaintainerRequest(&heartbeatpb.AddMaintainerRequest{
		Id:           changefeedID.ToPB(),
		Config:       []byte("not-json"),
		CheckpointTs: 10,
	})
	require.Nil(t, status)

	_, ok := m.GetMaintainerForChangefeed(changefeedID)
	require.False(t, ok)
}

func TestAddMaintainerIgnoreInvalidCheckpointTs(t *testing.T) {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	var nodeLiveness liveness.Liveness
	m := NewMaintainerManager(&node.Info{ID: node.ID("n1")}, &config.SchedulerConfig{}, &nodeLiveness)

	changefeedID := common.NewChangeFeedIDWithName("cf-invalid-checkpoint", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{
		ChangefeedID: changefeedID,
		Config:       config.GetDefaultReplicaConfig(),
	}
	data, err := json.Marshal(info)
	require.NoError(t, err)

	status := m.onAddMaintainerRequest(&heartbeatpb.AddMaintainerRequest{
		Id:           changefeedID.ToPB(),
		Config:       data,
		CheckpointTs: 0,
	})
	require.Nil(t, status)

	_, ok := m.GetMaintainerForChangefeed(changefeedID)
	require.False(t, ok)
}
