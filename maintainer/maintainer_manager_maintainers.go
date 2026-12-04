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

package maintainer

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/liveness"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/utils/threadpool"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

// managerMaintainerSet owns the changefeed-scoped part of a maintainer manager.
// It tracks the local changefeedID -> maintainer registry, creates and removes
// maintainers, routes maintainer-bound messages, and aggregates maintainer
// heartbeats back to coordinator.
//
// In contrast, managerNodeState owns node-scoped state shared by the whole
// capture, such as liveness, node epoch, and the latest manager-level drain
// target. The Manager combines both layers: managerNodeState is the single
// node-wide source of truth, while managerMaintainerSet fans that node-scoped
// state out to individual maintainers and manages their per-changefeed
// lifecycles.
type managerMaintainerSet struct {
	// conf is shared scheduler configuration for newly created maintainers.
	conf *config.SchedulerConfig

	// nodeInfo identifies the current capture for new maintainer instances.
	nodeInfo *node.Info
	// taskScheduler is shared by all local maintainers to run background tasks.
	taskScheduler threadpool.ThreadPool
	// heartbeatCh coalesces prompt reports from low-latency maintainers.
	heartbeatCh chan<- struct{}

	// registryMu serializes registry mutations that create, replace, or fully
	// close maintainers because maintainer metrics share changefeed labels across
	// epochs.
	registryMu sync.Mutex
	// registry is the in-memory changefeedID -> maintainer mapping.
	registry sync.Map

	coordinatorID atomic.String
}

func (p *managerMaintainerSet) setCoordinatorID(id node.ID) {
	p.coordinatorID.Store(id.String())
}

// newManagerMaintainerSet initializes the changefeed-scoped state owned by a manager.
func newManagerMaintainerSet(
	conf *config.SchedulerConfig,
	nodeInfo *node.Info,
	heartbeatCh chan<- struct{},
) *managerMaintainerSet {
	return &managerMaintainerSet{
		conf:          conf,
		nodeInfo:      nodeInfo,
		taskScheduler: threadpool.NewThreadPoolDefault(),
		heartbeatCh:   heartbeatCh,
	}
}

// onAddMaintainerRequest enforces node-scoped admission rules before creating
// a changefeed-scoped maintainer.
func (m *Manager) onAddMaintainerRequest(req *heartbeatpb.AddMaintainerRequest) *heartbeatpb.MaintainerStatus {
	// Allow AddMaintainer while draining so in-flight operators can still
	// converge during liveness propagation. Only STOPPING hard-rejects new adds.
	currentLiveness := liveness.CaptureAlive
	if m.node.liveness != nil {
		currentLiveness = m.node.liveness.Load()
	}
	if currentLiveness == liveness.CaptureStopping {
		changefeedID := common.NewChangefeedIDFromPB(req.Id)
		log.Info("reject add maintainer request because node is stopping",
			zap.String("keyspace", changefeedID.Keyspace()),
			zap.String("changefeedID", changefeedID.Name()),
			zap.Stringer("nodeID", m.nodeInfo.ID))
		return nil
	}

	return m.maintainers.handleAddMaintainer(req, m.getDispatcherDrainTarget)
}

// onRemoveMaintainerRequest delegates changefeed removal to the maintainer part.
func (m *Manager) onRemoveMaintainerRequest(msg *messaging.TargetMessage) *heartbeatpb.MaintainerStatus {
	return m.maintainers.handleRemoveMaintainer(msg)
}

// onDispatchMaintainerRequest validates coordinator ownership before handling
// changefeed-scoped add/remove requests.
func (m *Manager) onDispatchMaintainerRequest(
	msg *messaging.TargetMessage,
) *heartbeatpb.MaintainerStatus {
	if m.coordinatorID != msg.From {
		fields := []zap.Field{
			zap.String("type", msg.Type.String()),
			zap.Stringer("coordinatorID", m.coordinatorID),
			zap.Stringer("from", msg.From),
		}
		switch msg.Type {
		case messaging.TypeAddMaintainerRequest:
			changefeedID := common.NewChangefeedIDFromPB(msg.Message[0].(*heartbeatpb.AddMaintainerRequest).Id)
			fields = append(fields,
				zap.String("keyspace", changefeedID.Keyspace()),
				zap.String("changefeedID", changefeedID.Name()))
		case messaging.TypeRemoveMaintainerRequest:
			changefeedID := common.NewChangefeedIDFromPB(msg.Message[0].(*heartbeatpb.RemoveMaintainerRequest).Id)
			fields = append(fields,
				zap.String("keyspace", changefeedID.Keyspace()),
				zap.String("changefeedID", changefeedID.Name()))
		}
		log.Warn("ignore invalid coordinator id", fields...)
		return nil
	}
	switch msg.Type {
	case messaging.TypeAddMaintainerRequest:
		req := msg.Message[0].(*heartbeatpb.AddMaintainerRequest)
		return m.onAddMaintainerRequest(req)
	case messaging.TypeRemoveMaintainerRequest:
		return m.onRemoveMaintainerRequest(msg)
	default:
		log.Warn("unknown message type")
	}
	return nil
}

// sendHeartbeat reports maintainer-scoped status updates to coordinator.
func (m *Manager) sendHeartbeat() {
	if !m.isBootstrap() {
		return
	}
	response := m.maintainers.buildHeartbeat()
	if response == nil || len(response.Statuses) == 0 {
		return
	}
	m.sendMessages(response)
}

// cleanupRemovedMaintainers closes and unregisters maintainers that have fully stopped.
func (m *Manager) cleanupRemovedMaintainers() {
	m.maintainers.cleanupRemovedMaintainers()
}

// dispatcherMaintainerMessage routes dispatcher-originated messages to the
// target maintainer if it still exists locally.
func (m *Manager) dispatcherMaintainerMessage(
	ctx context.Context, changefeed common.ChangeFeedID, msg *messaging.TargetMessage,
) error {
	return m.maintainers.dispatchMaintainerMessage(ctx, changefeed, msg)
}

// closeAll stops every local maintainer during manager shutdown.
func (p *managerMaintainerSet) closeAll() {
	p.registry.Range(func(_, value interface{}) bool {
		value.(*Maintainer).Close()
		return true
	})
}

// buildBootstrapResponse snapshots all local maintainer states for coordinator bootstrap.
func (p *managerMaintainerSet) buildBootstrapResponse() *heartbeatpb.CoordinatorBootstrapResponse {
	response := &heartbeatpb.CoordinatorBootstrapResponse{
		DrainProtocolVersion:      heartbeatpb.CurrentDrainProtocolVersion,
		WriteLeaseProtocolVersion: heartbeatpb.CurrentWriteLeaseProtocolVersion,
	}
	p.registry.Range(func(_, value interface{}) bool {
		maintainer := value.(*Maintainer)
		// Clear the observed dirty state before taking the snapshot. Any update
		// racing with the snapshot remains dirty for the next heartbeat.
		maintainer.statusChanged.Store(false)
		status := maintainer.GetMaintainerStatus()
		response.Statuses = append(response.Statuses, status)
		maintainer.lastReportTime = time.Now()
		return true
	})
	return response
}

// handleAddMaintainer decodes the request, creates the maintainer, and seeds it
// with the latest node-scoped dispatcher drain target.
func (p *managerMaintainerSet) handleAddMaintainer(
	req *heartbeatpb.AddMaintainerRequest,
	getDrainTarget func() (node.ID, uint64),
) *heartbeatpb.MaintainerStatus {
	changefeedID := common.NewChangefeedIDFromPB(req.Id)
	if req.CheckpointTs == 0 {
		log.Error("ignore add maintainer request with invalid checkpointTs",
			zap.String("keyspace", changefeedID.Keyspace()),
			zap.String("changefeedID", changefeedID.Name()),
			zap.Uint64("checkpointTs", req.CheckpointTs))
		return nil
	}
	requestEpoch := req.MaintainerEpoch
	if !p.mayRegisterMaintainerForAdd(changefeedID, requestEpoch) {
		return nil
	}
	info := &config.ChangeFeedInfo{}
	if err := json.Unmarshal(req.Config, info); err != nil {
		log.Error("ignore add maintainer request with invalid config",
			zap.String("keyspace", changefeedID.Keyspace()),
			zap.String("changefeedID", changefeedID.Name()),
			zap.Int("configBytes", len(req.Config)),
			zap.Error(err))
		return nil
	}
	// The wire epoch is the sender capability signal. If an old coordinator sends
	// epoch 0, keep the maintainer in compatibility mode even when the serialized
	// config still carries a non-zero ChangeFeedInfo epoch.
	info.Epoch = requestEpoch
	// Create the maintainer only after epoch admission so normal duplicate
	// add retries do not start short-lived goroutines or metrics.
	newMaintainer := func() *Maintainer {
		maintainer := NewMaintainer(changefeedID, p.conf, info, p.nodeInfo, p.taskScheduler, req.CheckpointTs, req.IsNewChangefeed, req.KeyspaceId)
		maintainer.managerHeartbeatCh = p.heartbeatCh
		maintainer.coordinatorID = &p.coordinatorID
		return maintainer
	}
	registeredMaintainer := p.registerMaintainerForAdd(changefeedID, requestEpoch, newMaintainer)
	if registeredMaintainer == nil {
		return nil
	}
	// Register the maintainer before seeding the drain snapshot so concurrent
	// manager-level drain fanout can always observe it in the registry.
	target, epoch := getDrainTarget()
	registeredMaintainer.SetDispatcherDrainTarget(target, epoch)
	registeredMaintainer.pushEvent(&Event{changefeedID: changefeedID, eventType: EventInit})
	return nil
}

// mayRegisterMaintainerForAdd performs a cheap admission check before decoding
// config and constructing a maintainer.
func (p *managerMaintainerSet) mayRegisterMaintainerForAdd(
	changefeedID common.ChangeFeedID,
	requestEpoch uint64,
) bool {
	registered, loaded := p.registry.Load(changefeedID)
	if !loaded {
		return true
	}
	existing := registered.(*Maintainer)
	allowed := canRegisterAfterExistingMaintainer(existing, requestEpoch)
	if !allowed {
		logRejectedAddMaintainer(changefeedID, existing, requestEpoch)
	}
	return allowed
}

// registerMaintainerForAdd installs a newly created maintainer after rechecking
// epoch and stopped-state admission under the registry mutation lock.
func (p *managerMaintainerSet) registerMaintainerForAdd(
	changefeedID common.ChangeFeedID,
	requestEpoch uint64,
	newMaintainer func() *Maintainer,
) *Maintainer {
	p.registryMu.Lock()
	defer p.registryMu.Unlock()

	registered, loaded := p.registry.Load(changefeedID)
	if !loaded {
		maintainer := newMaintainer()
		p.registry.Store(changefeedID, maintainer)
		return maintainer
	}
	existing := registered.(*Maintainer)
	if !canRegisterAfterExistingMaintainer(existing, requestEpoch) {
		logRejectedAddMaintainer(changefeedID, existing, requestEpoch)
		return nil
	}
	// The old maintainer has fully stopped, so it is safe to release the
	// shared metric labels before the new maintainer creates its own metric
	// children for the same changefeed.
	existing.Close()
	maintainer := newMaintainer()
	p.registry.Store(changefeedID, maintainer)
	return maintainer
}

// canRegisterAfterExistingMaintainer reports whether an add request can replace
// the existing local maintainer without overlapping two live owners.
func canRegisterAfterExistingMaintainer(existing *Maintainer, requestEpoch uint64) bool {
	if !isMaintainerFullyStopped(existing) {
		return false
	}
	return isNewerMaintainerEpoch(existing.currentMaintainerEpoch(), requestEpoch)
}

// isNewerMaintainerEpoch applies strict epoch ordering for replacement adds.
func isNewerMaintainerEpoch(existingEpoch, requestEpoch uint64) bool {
	if requestEpoch == 0 {
		return false
	}
	if existingEpoch == 0 {
		return true
	}
	return requestEpoch > existingEpoch
}

// isMaintainerFullyStopped reports whether the old maintainer has finished its
// remove flow and released scheduler ownership.
func isMaintainerFullyStopped(maintainer *Maintainer) bool {
	return maintainer.removed.Load() &&
		heartbeatpb.ComponentState(maintainer.scheduleState.Load()) == heartbeatpb.ComponentState_Stopped
}

// logRejectedAddMaintainer emits detail only for newer requests blocked by a
// still-running local maintainer.
func logRejectedAddMaintainer(changefeedID common.ChangeFeedID, existing *Maintainer, requestEpoch uint64) {
	existingEpoch := existing.currentMaintainerEpoch()
	if requestEpoch <= existingEpoch || isMaintainerFullyStopped(existing) {
		return
	}
	log.Warn("reject add maintainer request because existing maintainer is still running",
		zap.String("keyspace", changefeedID.Keyspace()),
		zap.String("changefeedID", changefeedID.Name()),
		zap.Uint64("requestMaintainerEpoch", requestEpoch),
		zap.Uint64("existingMaintainerEpoch", existingEpoch),
		zap.Bool("existingRemoved", existing.removed.Load()),
		zap.String("existingState", heartbeatpb.ComponentState(existing.scheduleState.Load()).String()))
}

// handleRemoveMaintainer handles both normal remove and cascade-remove flows.
func (p *managerMaintainerSet) handleRemoveMaintainer(msg *messaging.TargetMessage) *heartbeatpb.MaintainerStatus {
	req := msg.Message[0].(*heartbeatpb.RemoveMaintainerRequest)
	changefeedID := common.NewChangefeedIDFromPB(req.GetId())
	maintainer, ok := p.registry.Load(changefeedID)
	if !ok {
		if !req.Cascade {
			log.Warn("ignore remove maintainer request, "+
				"since the maintainer not found",
				zap.String("keyspace", changefeedID.Keyspace()),
				zap.String("changefeedID", changefeedID.Name()),
				zap.Any("request", req))
			return &heartbeatpb.MaintainerStatus{
				ChangefeedID:    req.GetId(),
				State:           heartbeatpb.ComponentState_Stopped,
				MaintainerEpoch: req.MaintainerEpoch,
			}
		}

		// It's cascade remove, we should remove the dispatcher from all node.
		// Here we create a maintainer to run the remove dispatcher logic.
		p.registryMu.Lock()
		maintainer, ok = p.registry.Load(changefeedID)
		if !ok {
			removeMaintainer := NewMaintainerForRemove(
				changefeedID,
				p.conf,
				p.nodeInfo,
				p.taskScheduler,
				req.KeyspaceId,
				req.MaintainerEpoch,
			)
			removeMaintainer.coordinatorID = &p.coordinatorID
			maintainer = removeMaintainer
			p.registry.Store(changefeedID, removeMaintainer)
		}
		p.registryMu.Unlock()
	}
	maintainer.(*Maintainer).pushEvent(&Event{
		changefeedID: changefeedID,
		eventType:    EventMessage,
		message:      msg,
	})
	log.Info("received remove maintainer request",
		zap.String("keyspace", changefeedID.Keyspace()),
		zap.String("changefeedID", changefeedID.Name()))
	return nil
}

// buildHeartbeat collects status changes and periodic reports from local maintainers.
func (p *managerMaintainerSet) buildHeartbeat() *heartbeatpb.MaintainerHeartbeat {
	response := &heartbeatpb.MaintainerHeartbeat{}
	p.registry.Range(func(_, value interface{}) bool {
		cfMaintainer := value.(*Maintainer)
		if cfMaintainer.statusChanged.Swap(false) ||
			time.Since(cfMaintainer.lastReportTime) > time.Second {
			mStatus := cfMaintainer.GetMaintainerStatus()
			response.Statuses = append(response.Statuses, mStatus)
			cfMaintainer.lastReportTime = time.Now()
		}
		return true
	})
	if len(response.Statuses) == 0 {
		return nil
	}
	return response
}

// cleanupRemovedMaintainers closes maintainers after their remove flow has finished.
func (p *managerMaintainerSet) cleanupRemovedMaintainers() {
	p.registry.Range(func(key, value interface{}) bool {
		p.cleanupRemovedMaintainer(key, value)
		return true
	})
}

// cleanupRemovedMaintainer removes only the registry entry that still owns the
// shared changefeed metric labels observed by Range.
func (p *managerMaintainerSet) cleanupRemovedMaintainer(key, value interface{}) {
	p.registryMu.Lock()
	defer p.registryMu.Unlock()

	cf := value.(*Maintainer)
	if !cf.removed.Load() {
		return
	}
	// Range can observe a removed maintainer just before a newer epoch replaces it.
	// Only the value still stored in the registry owns the shared metric labels.
	if !p.registry.CompareAndDelete(key, cf) {
		return
	}
	cf.Close()
	log.Info("maintainer removed, remove it from dynamic stream",
		zap.String("keyspace", cf.changefeedID.Keyspace()),
		zap.String("changefeedID", cf.changefeedID.Name()),
		zap.Uint64("checkpointTs", cf.getWatermark().CheckpointTs),
	)
}

// applyDispatcherDrainTarget fans out the latest node-scoped drain target to
// every currently active maintainer.
func (p *managerMaintainerSet) applyDispatcherDrainTarget(target node.ID, epoch uint64) {
	p.registry.Range(func(_, value interface{}) bool {
		value.(*Maintainer).SetDispatcherDrainTarget(target, epoch)
		return true
	})
}

// dispatchMaintainerMessage pushes a dispatcher-originated message into the
// target maintainer event loop.
func (p *managerMaintainerSet) dispatchMaintainerMessage(
	ctx context.Context, changefeed common.ChangeFeedID, msg *messaging.TargetMessage,
) error {
	c, ok := p.registry.Load(changefeed)
	if !ok {
		log.Warn("maintainer is not found",
			zap.String("keyspace", changefeed.Keyspace()),
			zap.String("changefeedID", changefeed.Name()),
			zap.String("message", msg.String()))
		return nil
	}
	select {
	case <-ctx.Done():
		return errors.Trace(ctx.Err())
	default:
		maintainer := c.(*Maintainer)
		maintainer.pushEvent(&Event{
			changefeedID: changefeed,
			eventType:    EventMessage,
			message:      msg,
		})
	}
	return nil
}

// getMaintainer returns the local maintainer for the given changefeed, if any.
func (p *managerMaintainerSet) getMaintainer(changefeedID common.ChangeFeedID) (*Maintainer, bool) {
	c, ok := p.registry.Load(changefeedID)
	if !ok {
		return nil, false
	}
	return c.(*Maintainer), true
}

// listMaintainers returns a snapshot of all currently registered maintainers.
func (p *managerMaintainerSet) listMaintainers() []*Maintainer {
	maintainers := make([]*Maintainer, 0)
	p.registry.Range(func(_, value interface{}) bool {
		maintainers = append(maintainers, value.(*Maintainer))
		return true
	})
	return maintainers
}
