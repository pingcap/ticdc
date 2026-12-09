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
	"fmt"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/liveness"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/ticdc/server/watcher"
	"go.uber.org/zap"
)

const (
	defaultManagerHeartbeatInterval = 200 * time.Millisecond
)

// Manager is the manager of all changefeed maintainer in a ticdc server, each ticdc server will
// start a Manager when the ticdc server is startup. It responsible for:
// 1. Handle bootstrap command from coordinator and report all changefeed maintainer status.
// 2. Handle other commands from coordinator: like add or remove changefeed maintainer
// 3. Manage maintainers lifetime
type Manager struct {
	mc messaging.MessageCenter

	coordinatorID      node.ID
	coordinatorVersion int64

	nodeInfo *node.Info

	// msgCh is used to cache messages from coordinator.
	msgCh chan *messaging.TargetMessage
	// heartbeatCh coalesces prompt reports from low-latency maintainers.
	heartbeatCh chan struct{}
	// node holds node-scoped liveness and drain state that applies to the whole capture.
	node      *managerNodeState
	nodeLoads *replica.NodeLoadTracker
	nodeStats *resource.NodeStats
	// maintainers holds changefeed-scoped state and lifecycle operations.
	maintainers *managerMaintainerSet
	writeGate   *writelease.Gate

	verifyCoordinator func(context.Context, node.ID, int64) error
}

// NewMaintainerManager create a changefeed maintainer manager instance
// and register message handler to message center.
//
// liveness must not be nil because it is shared with the server-wide node
// liveness state for scheduling and election decisions.
func NewMaintainerManager(
	nodeInfo *node.Info,
	conf *config.SchedulerConfig,
	nodeLiveness *liveness.Liveness,
) *Manager {
	mc := appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	heartbeatCh := make(chan struct{}, 1)
	writeGate, ok := appcontext.TryGetService[*writelease.Gate](appcontext.CaptureWriteGate)
	if !ok {
		writeGate = writelease.NewGate()
	}
	m := &Manager{
		mc:          mc,
		nodeInfo:    nodeInfo,
		msgCh:       make(chan *messaging.TargetMessage, 1024),
		heartbeatCh: heartbeatCh,
		node:        newManagerNodeState(nodeLiveness),
		maintainers: newManagerMaintainerSet(conf, nodeInfo, heartbeatCh),
		writeGate:   writeGate,
		verifyCoordinator: func(ctx context.Context, id node.ID, version int64) error {
			nodeManager, ok := appcontext.TryGetService[*watcher.NodeManager](watcher.NodeManagerName)
			if !ok || nodeManager == nil {
				return fmt.Errorf("node manager is unavailable")
			}
			revision, err := nodeManager.GetCoordinatorRevision(ctx, id)
			if err != nil {
				return err
			}
			if revision != version {
				return fmt.Errorf("coordinator revision mismatch: expected %d, got %d", revision, version)
			}
			return nil
		},
	}
	m.nodeStats, _ = appcontext.TryGetService[*resource.NodeStats](appcontext.NodeResourceStats)
	// A nil tracker retains count balancing while node reports remain available
	// to captures that have enabled traffic scheduling.
	if config.GetGlobalServerConfig().Debug.EnableTrafficScheduling {
		m.nodeLoads = replica.NewNodeLoadTracker()
	}
	m.maintainers.nodeLoads = m.nodeLoads

	mc.RegisterHandler(messaging.MaintainerManagerTopic, m.recvMessages)
	mc.RegisterHandler(messaging.MaintainerTopic, m.recvMaintainerMessage)
	return m
}

func (m *Manager) recvMaintainerMessage(ctx context.Context, msg *messaging.TargetMessage) error {
	if len(msg.Message) == 0 {
		log.Warn("ignore invalid maintainer message",
			zap.Stringer("from", msg.From),
			zap.String("type", msg.Type.String()),
			zap.String("reason", "missing payload"))
		return nil
	}
	req, ok := msg.Message[0].(*heartbeatpb.MaintainerCloseResponse)
	if !ok {
		log.Warn("ignore invalid maintainer message",
			zap.Stringer("from", msg.From),
			zap.String("type", msg.Type.String()),
			zap.String("reason", "unexpected payload type"))
		return nil
	}
	if req.ChangefeedID == nil {
		log.Warn("ignore invalid maintainer message",
			zap.Stringer("from", msg.From),
			zap.String("type", msg.Type.String()),
			zap.String("reason", "missing changefeed ID"))
		return nil
	}
	return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
}

// recvMessages is the message handler for maintainer manager.
func (m *Manager) recvMessages(ctx context.Context, msg *messaging.TargetMessage) error {
	if len(msg.Message) == 0 {
		log.Warn("ignore invalid maintainer message",
			zap.Stringer("from", msg.From),
			zap.String("type", msg.Type.String()),
			zap.String("reason", "missing payload"))
		return nil
	}
	switch msg.Type {
	// Coordinator related messages.
	case messaging.TypeAddMaintainerRequest,
		messaging.TypeRemoveMaintainerRequest,
		messaging.TypeCoordinatorBootstrapRequest,
		messaging.TypeSetNodeLivenessRequest,
		messaging.TypeSetDispatcherDrainTargetRequest,
		messaging.TypeNodeHeartbeatResponse,
		messaging.TypeCheckpointTsMessage:
		var (
			cfID                *heartbeatpb.ChangefeedID
			requireChangefeedID bool
		)
		switch msg.Type {
		case messaging.TypeAddMaintainerRequest:
			cfID = msg.Message[0].(*heartbeatpb.AddMaintainerRequest).Id
			requireChangefeedID = true
		case messaging.TypeRemoveMaintainerRequest:
			cfID = msg.Message[0].(*heartbeatpb.RemoveMaintainerRequest).Id
			requireChangefeedID = true
		case messaging.TypeCheckpointTsMessage:
			cfID = msg.Message[0].(*heartbeatpb.CheckpointTsMessage).ChangefeedID
			requireChangefeedID = true
		}
		if requireChangefeedID && cfID == nil {
			log.Warn("ignore invalid maintainer message",
				zap.Stringer("from", msg.From),
				zap.String("type", msg.Type.String()),
				zap.String("reason", "missing changefeed ID"))
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case m.msgCh <- msg:
		}
		return nil
	// Receive bootstrap response message from the dispatcher manager.
	case messaging.TypeMaintainerBootstrapResponse:
		req := msg.Message[0].(*heartbeatpb.MaintainerBootstrapResponse)
		if req.ChangefeedID == nil {
			log.Warn("ignore invalid maintainer message",
				zap.Stringer("from", msg.From),
				zap.String("type", msg.Type.String()),
				zap.String("reason", "missing changefeed ID"))
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	case messaging.TypeMaintainerPostBootstrapResponse:
		req := msg.Message[0].(*heartbeatpb.MaintainerPostBootstrapResponse)
		if req.ChangefeedID == nil {
			log.Warn("ignore invalid maintainer message",
				zap.Stringer("from", msg.From),
				zap.String("type", msg.Type.String()),
				zap.String("reason", "missing changefeed ID"))
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	// Receive heartbeat message from dispatchers.
	case messaging.TypeHeartBeatRequest:
		req := msg.Message[0].(*heartbeatpb.HeartBeatRequest)
		if req.ChangefeedID == nil {
			log.Warn("ignore invalid maintainer message",
				zap.Stringer("from", msg.From),
				zap.String("type", msg.Type.String()),
				zap.String("reason", "missing changefeed ID"))
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	case messaging.TypeBlockStatusRequest:
		req, ok := msg.Message[0].(*heartbeatpb.BlockStatusRequest)
		if !ok || req == nil || req.ChangefeedID == nil {
			log.Warn("ignore invalid maintainer message",
				zap.Stringer("from", msg.From),
				zap.String("type", msg.Type.String()),
				zap.String("reason", "missing changefeed ID"))
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	case messaging.TypeRedoResolvedTsProgressMessage:
		req := msg.Message[0].(*heartbeatpb.RedoResolvedTsProgressMessage)
		if req.ChangefeedID == nil {
			log.Warn("ignore invalid maintainer message",
				zap.Stringer("from", msg.From),
				zap.String("type", msg.Type.String()),
				zap.String("reason", "missing changefeed ID"))
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	default:
		log.Warn("unknown message type, ignore it",
			zap.String("type", msg.Type.String()))
	}
	return nil
}

func (m *Manager) Name() string {
	return appcontext.MaintainerManager
}

func (m *Manager) Run(ctx context.Context) error {
	ticker := time.NewTicker(defaultManagerHeartbeatInterval)
	defer ticker.Stop()
	nodeHeartbeatTicker := time.NewTicker(writelease.NodeHeartbeatInterval)
	defer nodeHeartbeatTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg := <-m.msgCh:
			m.handleMessage(ctx, msg)
		case <-m.heartbeatCh:
			m.sendHeartbeat()
		case <-ticker.C:
			m.sendHeartbeat()
			m.cleanupRemovedMaintainers()
		case <-nodeHeartbeatTicker.C:
			m.sendNodeHeartbeat(false)
		}
	}
}

func (m *Manager) newCoordinatorTopicMessage(msg messaging.IOTypeT) *messaging.TargetMessage {
	return messaging.NewSingleTargetMessage(
		m.coordinatorID,
		messaging.CoordinatorTopic,
		msg,
	)
}

func (m *Manager) sendMessages(msg *heartbeatpb.MaintainerHeartbeat) {
	target := m.newCoordinatorTopicMessage(msg)
	err := m.mc.SendCommand(target)
	if err != nil {
		log.Warn("send command failed",
			zap.Stringer("from", m.nodeInfo.ID),
			zap.Stringer("target", target.To),
			zap.Error(err))
	}
}

// Close blocks until all local maintainers stop.
func (m *Manager) Close(_ context.Context) error {
	m.maintainers.closeAll()
	return nil
}

func (m *Manager) onCoordinatorBootstrapRequest(msg *messaging.TargetMessage) {
	req := msg.Message[0].(*heartbeatpb.CoordinatorBootstrapRequest)
	verifyCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := m.verifyCoordinator(verifyCtx, msg.From, req.Version); err != nil {
		log.Warn("ignore coordinator bootstrap that does not match the election owner",
			zap.Stringer("from", msg.From),
			zap.Int64("version", req.Version),
			zap.Error(err))
		return
	}
	if m.coordinatorVersion > req.Version {
		log.Warn("ignore invalid coordinator version",
			zap.Int64("coordinatorVersion", m.coordinatorVersion),
			zap.Int64("version", req.Version))
		return
	}
	if m.coordinatorID != msg.From || m.coordinatorVersion != req.Version {
		m.writeGate.InvalidateP2P()
		m.node.resetWriteLeaseRequests()
		m.nodeLoads.Replace(nil, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE)
	}
	m.writeGate.SetP2PRequired(
		req.GetWriteLeaseProtocolVersion() == heartbeatpb.CurrentWriteLeaseProtocolVersion,
	)
	if req.GetWriteLeaseProtocolVersion() != heartbeatpb.CurrentWriteLeaseProtocolVersion {
		// Older coordinators do not send node heartbeat responses. Retain count
		// balancing instead of waiting indefinitely for a resource snapshot.
		m.nodeLoads.Replace(nil, heartbeatpb.NodeLoadStatus_LOAD_UNSUPPORTED)
	}
	m.coordinatorID = msg.From
	m.coordinatorVersion = req.Version
	if m.maintainers != nil {
		m.maintainers.setCoordinatorID(msg.From)
	}

	response := m.maintainers.buildBootstrapResponse()
	drainTarget, drainEpoch := m.getDispatcherDrainTarget()
	response.DispatcherDrainTargetNodeId = drainTarget.String()
	response.DispatcherDrainTargetEpoch = drainEpoch
	msg = m.newCoordinatorTopicMessage(response)
	err := m.mc.SendCommand(msg)
	if err != nil {
		log.Warn("send bootstrap response failed",
			zap.Stringer("coordinatorID", m.coordinatorID),
			zap.Int64("coordinatorVersion", m.coordinatorVersion),
			zap.Error(err))
	}

	log.Info("new coordinator online, bootstrap response already sent",
		zap.Stringer("coordinatorID", m.coordinatorID),
		zap.Int64("version", m.coordinatorVersion))

	m.sendNodeHeartbeat(true)
}

func (m *Manager) handleMessage(ctx context.Context, msg *messaging.TargetMessage) {
	switch msg.Type {
	case messaging.TypeCoordinatorBootstrapRequest:
		m.onCoordinatorBootstrapRequest(msg)
	case messaging.TypeAddMaintainerRequest,
		messaging.TypeRemoveMaintainerRequest:
		if m.isBootstrap() {
			status := m.onDispatchMaintainerRequest(msg)
			if status == nil {
				return
			}
			response := &heartbeatpb.MaintainerHeartbeat{
				Statuses: []*heartbeatpb.MaintainerStatus{status},
			}
			m.sendMessages(response)
		}
	case messaging.TypeCheckpointTsMessage:
		req := msg.Message[0].(*heartbeatpb.CheckpointTsMessage)
		if m.coordinatorID != msg.From {
			log.Warn("ignore checkpoint ts message from invalid coordinator",
				zap.Stringer("changefeedID", common.NewChangefeedIDFromPB(req.ChangefeedID)),
				zap.Stringer("coordinatorID", m.coordinatorID),
				zap.Stringer("from", msg.From))
			return
		}
		_ = m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	case messaging.TypeSetNodeLivenessRequest:
		m.onSetNodeLivenessRequest(msg)
	case messaging.TypeSetDispatcherDrainTargetRequest:
		m.onSetDispatcherDrainTargetRequest(msg)
	case messaging.TypeNodeHeartbeatResponse:
		m.onNodeHeartbeatResponse(msg)
	default:
	}
}

func (m *Manager) GetMaintainerForChangefeed(changefeedID common.ChangeFeedID) (*Maintainer, bool) {
	return m.maintainers.getMaintainer(changefeedID)
}

func (m *Manager) ListMaintainers() []*Maintainer {
	return m.maintainers.listMaintainers()
}

func (m *Manager) isBootstrap() bool {
	return m.coordinatorVersion > 0
}
