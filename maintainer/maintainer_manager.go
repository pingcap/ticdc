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
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/liveness"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/writelease"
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
	node *managerNodeState
	// maintainers holds changefeed-scoped state and lifecycle operations.
	maintainers *managerMaintainerSet
	writeGate   *writelease.Gate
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
	writeGate, ok := appcontext.TryGetService[*writelease.Gate](appcontext.CaptureWriteGate)
	if !ok {
		writeGate = writelease.NewGate()
	}
	heartbeatCh := make(chan struct{}, 1)
	m := &Manager{
		mc:          mc,
		nodeInfo:    nodeInfo,
		msgCh:       make(chan *messaging.TargetMessage, 1024),
		heartbeatCh: heartbeatCh,
		node:        newManagerNodeState(nodeLiveness),
		maintainers: newManagerMaintainerSet(conf, nodeInfo, heartbeatCh),
		writeGate:   writeGate,
	}

	mc.RegisterHandler(messaging.MaintainerManagerTopic, m.recvMessages)
	mc.RegisterHandler(messaging.MaintainerTopic, m.recvMaintainerMessage)
	return m
}

func logInvalidMaintainerMessage(msg *messaging.TargetMessage, reason string) {
	log.Warn("ignore invalid maintainer message",
		zap.String("from", msg.From.String()),
		zap.String("type", msg.Type.String()),
		zap.String("reason", reason))
}

func (m *Manager) recvMaintainerMessage(ctx context.Context, msg *messaging.TargetMessage) error {
	if len(msg.Message) == 0 {
		logInvalidMaintainerMessage(msg, "missing payload")
		return nil
	}
	req := msg.Message[0].(*heartbeatpb.MaintainerCloseResponse)
	if req == nil || req.ChangefeedID == nil {
		logInvalidMaintainerMessage(msg, "missing changefeed ID")
		return nil
	}
	return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
}

// recvMessages is the message handler for maintainer manager.
func (m *Manager) recvMessages(ctx context.Context, msg *messaging.TargetMessage) error {
	if len(msg.Message) == 0 {
		logInvalidMaintainerMessage(msg, "missing payload")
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
<<<<<<< HEAD
			if msg.Message[0].(*heartbeatpb.AddMaintainerRequest).Id == nil {
				logInvalidMaintainerMessage(msg, "missing changefeed ID")
				return nil
			}
		case messaging.TypeRemoveMaintainerRequest:
			if msg.Message[0].(*heartbeatpb.RemoveMaintainerRequest).Id == nil {
				logInvalidMaintainerMessage(msg, "missing changefeed ID")
				return nil
			}
=======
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
>>>>>>> 3315efd99 (maintainer,dispatcher: fence CheckpointTsMessage by maintainer epoch (#7039))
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
			logInvalidMaintainerMessage(msg, "missing changefeed ID")
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	case messaging.TypeMaintainerPostBootstrapResponse:
		req := msg.Message[0].(*heartbeatpb.MaintainerPostBootstrapResponse)
		if req.ChangefeedID == nil {
			logInvalidMaintainerMessage(msg, "missing changefeed ID")
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	// Receive heartbeat message from dispatchers.
	case messaging.TypeHeartBeatRequest:
		req := msg.Message[0].(*heartbeatpb.HeartBeatRequest)
		if req.ChangefeedID == nil {
			logInvalidMaintainerMessage(msg, "missing changefeed ID")
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	case messaging.TypeBlockStatusRequest:
		req, ok := msg.Message[0].(*heartbeatpb.BlockStatusRequest)
		if !ok || req == nil || req.ChangefeedID == nil {
			logInvalidMaintainerMessage(msg, "missing changefeed ID")
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
<<<<<<< HEAD
	case messaging.TypeCheckpointTsMessage:
		req := msg.Message[0].(*heartbeatpb.CheckpointTsMessage)
		if req.ChangefeedID == nil {
			logInvalidMaintainerMessage(msg, "missing changefeed ID")
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
=======
>>>>>>> 3315efd99 (maintainer,dispatcher: fence CheckpointTsMessage by maintainer epoch (#7039))
	case messaging.TypeRedoResolvedTsProgressMessage:
		req := msg.Message[0].(*heartbeatpb.RedoResolvedTsProgressMessage)
		if req.ChangefeedID == nil {
			logInvalidMaintainerMessage(msg, "missing changefeed ID")
			return nil
		}
		return m.dispatcherMaintainerMessage(ctx, common.NewChangefeedIDFromPB(req.ChangefeedID), msg)
	default:
		log.Warn("unknown message type, ignore it",
			zap.String("type", msg.Type.String()),
			zap.Any("message", msg.Message))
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
	if m.coordinatorVersion > req.Version {
		log.Warn("ignore invalid coordinator version",
			zap.Int64("coordinatorVersion", m.coordinatorVersion),
			zap.Int64("version", req.Version))
		return
	}
	if m.coordinatorID != msg.From || m.coordinatorVersion != req.Version {
		m.writeGate.InvalidateP2P()
		m.node.resetWriteLeaseRequests()
	}
	m.writeGate.SetP2PRequired(
		req.GetWriteLeaseProtocolVersion() == heartbeatpb.CurrentWriteLeaseProtocolVersion,
	)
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
