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

package coordinator

import (
	"cmp"
	"context"
	"iter"
	"maps"
	"math"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/coordinator/changefeed"
	"github.com/pingcap/ticdc/coordinator/gccleaner"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/server"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/chann"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/constants"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

// Message Flow in Coordinator:
// (from maintainer)
// External Messages         Coordinator                Controller              Storage
//      |                        |                          |                     |
//      |   ----message----->    |                          |                     |
//      |                        |                          |                     |
//      |                        |  ---event.message---->   |                     |
//      |                        |                          |                     |
//      |                        |  <---state change-----   |                     |
//      |                        |                          |                     |
//      |                        |  ----update state---------------->             |
//      |                        |                          |                     |
//      |                        |  <---checkpoint ts----   |                     |
//      |                        |                          |                     |
//      |                        |  ----save checkpoint ts------------->          |
//      |                        |                          |                     |
//
// Flow Description:
// 1. External messages arrive at Coordinator via MessageCenter
// 2. Coordinator forwards messages as events to Controller
// 3. Controller processes events and reports state changes back
// 4. Coordinator updates state in meta store
// 5. Controller reports checkpoint TS
// 6. Coordinator saves checkpoint TS to meta store

const gcBarrierCleanupTimeout = 5 * time.Second

// coordinator implements the Coordinator interface
type coordinator struct {
	nodeInfo     *node.Info
	version      int64
	lastTickTime time.Time

	controller *Controller
	backend    changefeed.Backend

	mc             messaging.MessageCenter
	gcManager      gc.Manager
	gcTickInterval time.Duration
	gcCleaner      *gccleaner.Cleaner

	// Serialize Classic safepoint updates and deletions, allowing the removal
	// request to stop waiting when its cleanup deadline expires.
	classicGCLock *semaphore.Weighted
	// Serialize Next-Gen barrier updates and deletions.
	gcMu sync.Mutex
	// Includes keyspaces that may still have a barrier. Remember the last
	// resolved scope to detect a change on the next cleanup attempt.
	knownKeyspaceGCBarriers map[common.KeyspaceMeta]*uint32
	lastGCCleanupLookupID   uint32

	// Removal requests hand off cleanup without waiting for PD or gcMu.
	gcCleanupMu        sync.Mutex
	removedGCKeyspaces map[common.KeyspaceMeta]struct{}
	gcCleanupCh        chan struct{}

	pdClient pd.Client
	pdClock  pdutil.Clock

	// eventCh is used to receive the event from message center, basically these messages
	// are from maintainer.
	eventCh *chann.DrainableChann[*Event]
	// changefeedChangeCh is used to receive the changefeed change from the controller
	changefeedChangeCh chan []*changefeedChange

	// msgGuardWaitGroup guards Add/Wait so Stop never races with new recv handlers.
	msgGuardWaitGroup util.GuardedWaitGroup

	cancel func()
	closed atomic.Bool
}

func New(node *node.Info,
	pdClient pd.Client,
	backend changefeed.Backend,
	gcServiceID string,
	version int64,
	batchSize int,
	balanceCheckInterval time.Duration,
) server.Coordinator {
	mc := appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	c := &coordinator{
		version:        version,
		nodeInfo:       node,
		gcManager:      gc.NewManager(gcServiceID, pdClient),
		gcCleaner:      gccleaner.New(pdClient),
		gcTickInterval: time.Minute,
		gcCleanupCh:    make(chan struct{}, 1),
		classicGCLock:  semaphore.NewWeighted(1),
		lastTickTime:   time.Now(),

		eventCh:            chann.NewAutoDrainChann[*Event](),
		pdClient:           pdClient,
		pdClock:            appcontext.GetService[pdutil.Clock](appcontext.DefaultPDClock),
		mc:                 mc,
		changefeedChangeCh: make(chan []*changefeedChange, 1024),
		backend:            backend,
	}
	// handle messages from message center
	mc.RegisterHandler(messaging.CoordinatorTopic, c.recvMessages)
	c.controller = NewController(
		c.version,
		c.nodeInfo,
		c.changefeedChangeCh,
		c.backend,
		c.eventCh,
		batchSize,
		balanceCheckInterval,
		c.pdClient,
	)

	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
	nodeManager.RegisterOwnerChangeHandler(
		string(c.nodeInfo.ID),
		func(newCoordinatorID string) {
			if newCoordinatorID != string(c.nodeInfo.ID) {
				log.Info("Coordinator changed, and I am not the coordinator, stop myself",
					zap.String("selfID", string(c.nodeInfo.ID)),
					zap.String("newCoordinatorID", newCoordinatorID))
				c.Stop()
			}
		})

	return c
}

func (c *coordinator) recvMessages(ctx context.Context, msg *messaging.TargetMessage) error {
	if !c.msgGuardWaitGroup.AddIf(func() bool {
		return !c.closed.Load()
	}) {
		return nil
	}
	defer c.msgGuardWaitGroup.Done()

	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case c.eventCh.In() <- &Event{message: msg}:
	}

	return nil
}

// Run spawns two goroutines to handle messages and run the coordinator.
func (c *coordinator) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		return c.run(ctx)
	})
	eg.Go(func() error {
		return c.runHandleEvent(ctx)
	})
	eg.Go(func() error {
		return c.gcCleaner.Run(ctx)
	})

	eg.Go(func() error {
		return c.controller.collectMetrics(ctx)
	})

	return eg.Wait()
}

// run handles the following:
// 1. update the gc safepoint to PD
// 2. store the changefeed checkpointTs to meta store
// 3. handle the state changed event
func (c *coordinator) run(ctx context.Context) error {
	failpoint.Inject("InjectUpdateGCTickerInterval", func(val failpoint.Value) {
		c.gcTickInterval = time.Duration(val.(int) * int(time.Second))
	})
	failpoint.Inject("coordinator-run-with-error", func() error {
		return errors.New("coordinator run with error")
	})

	gcTicker := time.NewTicker(c.gcTickInterval)
	defer gcTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-gcTicker.C:
			_ = c.updateGCSafepoint(ctx)
			now := time.Now()
			coordinatorCounter.Add(float64(now.Sub(c.lastTickTime)) / float64(time.Second))
			c.lastTickTime = now
		case <-c.gcCleanupCh:
			c.cleanupGCBarriers(ctx)
		case changes := <-c.changefeedChangeCh:
			if err := c.saveCheckpointTs(ctx, changes); err != nil {
				return errors.Trace(err)
			}
			for _, change := range changes {
				if change.changeType == ChangeState || change.changeType == ChangeStateAndTs {
					if err := c.handleStateChange(ctx, change); err != nil {
						return errors.Trace(err)
					}
				}
			}
		}
	}
}

// runHandleEvent handles messages from the other modules.
func (c *coordinator) runHandleEvent(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case event := <-c.eventCh.Out():
			c.controller.HandleEvent(ctx, event)
		}
	}
}

func (c *coordinator) handleStateChange(
	ctx context.Context,
	event *changefeedChange,
) error {
	// Serialize info writes with API operations and the bootstrap acknowledgement.
	c.controller.apiLock.Lock()
	defer c.controller.apiLock.Unlock()
	cf := c.controller.getChangefeed(event.changefeedID)
	if cf == nil {
		log.Warn("changefeed not found", zap.String("changefeed", event.changefeedID.String()))
		return nil
	}
	currentInfo := cf.GetInfo()
	if currentInfo == nil {
		log.Warn("changefeed info is nil, skip state change",
			zap.String("changefeed", event.changefeedID.String()),
			zap.String("state", string(event.state)))
		return nil
	}
	if isUnchangedRuntimeState(currentInfo, event.state, event.err) {
		log.Debug("skip persisting unchanged changefeed runtime state",
			zap.String("changefeed", event.changefeedID.String()),
			zap.String("state", string(event.state)))
		return nil
	}

	if event.state == config.StateWarning {
		warningState := config.StateWarning
		currentMaintainerEpoch := currentInfo.Epoch
		if err := c.controller.updateChangefeedEpoch(ctx, event.changefeedID, changefeed.EpochBumpOptions{
			State:       &warningState,
			Error:       event.err,
			UpdateError: true,
		}); err != nil {
			return errors.Trace(err)
		}
		c.controller.operatorController.StopChangefeedWithMaintainerEpoch(ctx, event.changefeedID, false, currentMaintainerEpoch)
		c.controller.moveChangefeedToSchedulingQueue(event.changefeedID, false, false)
		return nil
	}

	cfInfo, err := currentInfo.Clone()
	if err != nil {
		return errors.Trace(err)
	}
	cfInfo.State = event.state
	cfInfo.Error = event.err
	progress := config.ProgressNone
	if event.state == config.StateFailed || event.state == config.StateFinished {
		progress = config.ProgressStopping
	}
	if err = c.backend.UpdateChangefeed(ctx, cfInfo, cf.GetStatus().CheckpointTs, progress); err != nil {
		log.Error("failed to update changefeed state",
			zap.Error(err))
		return errors.Trace(err)
	}
	cf.SetInfo(cfInfo)

	if event.state == config.StateFailed || event.state == config.StateFinished {
		failpoint.Inject("BlockBeforeStopChangefeed", func() {})
		c.controller.operatorController.StopChangefeed(ctx, event.changefeedID, false)
	}
	return nil
}

// checkStaleCheckpointTs checks if the checkpointTs is stale, if it is, it will send a state change event to the stateChangedCh
func (c *coordinator) checkStaleCheckpointTs(ctx context.Context, changefeed *changefeed.Changefeed, checkpointTs uint64) {
	id := changefeed.ID
	err := c.gcManager.CheckStaleCheckpointTs(changefeed.GetKeyspaceID(), id, checkpointTs)
	if err == nil {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	errCode, _ := errors.RFCCode(err)
	state := config.StateWarning
	if errors.IsChangefeedGCFastFailErrorCode(errCode) {
		state = config.StateFailed
	}

	change := newChangefeedChange(changefeed, state, ChangeState, &config.RunningError{
		Code:    string(errCode),
		Message: err.Error(),
	})

	select {
	case <-ctx.Done():
		log.Warn("Failed to send state change event to stateChangedCh since context timeout, "+
			"there may be a lot of state need to be handled. Try next time",
			zap.String("changefeed", id.String()),
			zap.Error(context.Cause(ctx)))
	case c.changefeedChangeCh <- []*changefeedChange{change}:
	}
}

// checkStaleCheckpoints also checks non-running changefeeds because their
// checkpoints no longer advance and cannot trigger the heartbeat-driven check.
func (c *coordinator) checkStaleCheckpoints(ctx context.Context) {
	for _, cf := range c.controller.changefeedDB.GetAllChangefeeds() {
		info := cf.GetInfo()
		if info == nil || !info.NeedBlockGC() {
			continue
		}
		c.checkStaleCheckpointTs(ctx, cf, cf.GetLastSavedCheckPointTs())
	}
}

func (c *coordinator) saveCheckpointTs(ctx context.Context, changes []*changefeedChange) error {
	// Keep the checkpoint snapshot, persistence, and GC bookkeeping in the same
	// critical section as resume, which can change the committed checkpoint.
	c.controller.apiLock.RLock()
	statusMap := make(map[common.ChangeFeedID]uint64)
	cfsMap := make(map[common.ChangeFeedID]*changefeed.Changefeed)
	for _, change := range changes {
		if change.changeType == ChangeState || c.controller.getChangefeed(change.changefeed.ID) != change.changefeed {
			continue
		}
		upCf := change.changefeed
		reportedCheckpointTs := upCf.GetStatus().CheckpointTs
		if upCf.GetLastSavedCheckPointTs() < reportedCheckpointTs {
			statusMap[upCf.ID] = reportedCheckpointTs
			cfsMap[upCf.ID] = upCf
		}
	}
	if len(statusMap) == 0 {
		c.controller.apiLock.RUnlock()
		return nil
	}
	err := c.controller.updateChangefeedCheckpointTs(ctx, statusMap)
	if err != nil {
		c.controller.apiLock.RUnlock()
		log.Error("failed to update checkpointTs", zap.Error(err))
		return errors.Trace(err)
	}
	for id, cp := range statusMap {
		cfsMap[id].SetLastSavedCheckPointTs(cp)
	}
	c.controller.apiLock.RUnlock()
	for id, cp := range statusMap {
		cf := cfsMap[id]
		c.checkStaleCheckpointTs(ctx, cf, cp)
		if cf.NeedCheckpointTsMessage() {
			msg := cf.NewCheckpointTsMessage(cf.GetLastSavedCheckPointTs())
			c.sendMessages([]*messaging.TargetMessage{msg})
		}
	}
	return nil
}

func (c *coordinator) CreateChangefeed(ctx context.Context, info *config.ChangeFeedInfo, gcServiceID string) error {
	if err := c.controller.CreateChangefeed(ctx, info); err != nil {
		return err
	}

	if gcServiceID != "" {
		c.trackTemporaryGCProtection(info.ChangefeedID, info.KeyspaceID, gcServiceID)
	}
	return nil
}

func (c *coordinator) trackTemporaryGCProtection(id common.ChangeFeedID, keyspaceID uint32, serviceID string) {
	c.gcCleaner.Add(id, keyspaceID, serviceID)

	// The changefeed can be removed between committing create or resume and
	// handing its temporary protection to the cleaner.
	if c.controller.getChangefeed(id) == nil {
		// GetOperator takes the same lock that guards removing the feed from the
		// scheduler and installing its stop operator.
		op := c.controller.operatorController.GetOperator(id)
		if op == nil || op.IsFinished() {
			c.gcCleaner.OnChangefeedRemoved(id)
		}
	}
}

func (c *coordinator) RemoveChangefeed(ctx context.Context, id common.ChangeFeedID) (uint64, error) {
	cf := c.controller.getChangefeed(id)
	checkpointTs, err := c.controller.RemoveChangefeed(ctx, id)
	if err == nil {
		c.gcCleaner.OnChangefeedRemoved(id)
	}

	if kerneltype.IsClassic() {
		if err != nil {
			return 0, err
		}
		// Attempt deletion before returning in case the last TiCDC node stops
		// immediately after removing the final changefeed.
		deleteCtx, cancel := context.WithTimeout(ctx, gcBarrierCleanupTimeout)
		defer cancel()
		if err := c.deleteGlobalGCSafepointIfUnused(deleteCtx); err != nil {
			log.Warn("failed to delete unused global gc safepoint, will retry", zap.Error(err))
		}
		return checkpointTs, nil
	}

	// A request can time out after the stop operator removed the feed from
	// the scheduler. Queue cleanup in that case as well.
	if cf != nil && (err == nil || c.controller.getChangefeed(id) == nil) {
		c.gcCleanupMu.Lock()
		if c.removedGCKeyspaces == nil {
			c.removedGCKeyspaces = make(map[common.KeyspaceMeta]struct{})
		}
		c.removedGCKeyspaces[common.KeyspaceMeta{ID: cf.GetKeyspaceID(), Name: id.Keyspace()}] = struct{}{}
		c.gcCleanupMu.Unlock()
		select {
		case c.gcCleanupCh <- struct{}{}:
		default:
		}
	}
	return checkpointTs, err
}

func (c *coordinator) PauseChangefeed(ctx context.Context, id common.ChangeFeedID) error {
	return c.controller.PauseChangefeed(ctx, id)
}

func (c *coordinator) ResumeChangefeed(ctx context.Context, id common.ChangeFeedID, newCheckpointTs uint64, overwriteCheckpointTs bool, gcServiceID string) error {
	cf := c.controller.getChangefeed(id)
	if err := c.controller.ResumeChangefeed(ctx, id, newCheckpointTs, overwriteCheckpointTs, gcServiceID); err != nil {
		return err
	}
	if gcServiceID != "" && cf != nil {
		c.trackTemporaryGCProtection(id, cf.GetKeyspaceID(), gcServiceID)
	}
	return nil
}

func (c *coordinator) UpdateChangefeed(ctx context.Context, change *config.ChangeFeedInfo) error {
	return c.controller.UpdateChangefeed(ctx, change)
}

func (c *coordinator) ListChangefeeds(ctx context.Context, keyspace string) ([]*config.ChangeFeedInfo, []*config.ChangeFeedStatus, error) {
	return c.controller.ListChangefeeds(ctx, keyspace)
}

func (c *coordinator) GetChangefeed(ctx context.Context, changefeedDisplayName common.ChangeFeedDisplayName) (*config.ChangeFeedInfo, *config.ChangeFeedStatus, error) {
	return c.controller.GetChangefeed(ctx, changefeedDisplayName)
}

func (c *coordinator) GetPersistedChangefeedInfo(ctx context.Context, id common.ChangeFeedID) (*config.ChangeFeedInfo, error) {
	return c.controller.GetPersistedChangefeedInfo(ctx, id)
}

func (c *coordinator) DrainNode(ctx context.Context, target node.ID) (int, error) {
	return c.controller.DrainNode(ctx, target)
}

func (c *coordinator) Initialized() bool {
	return c.controller.initialized.Load()
}

func (c *coordinator) Stop() {
	if c.closed.CompareAndSwap(false, true) {
		c.mc.DeRegisterHandler(messaging.CoordinatorTopic)
		// Ensure no handler is still writing to eventCh before closing it.
		c.msgGuardWaitGroup.Wait()
		c.controller.Stop()
		c.cancel()
		// close eventCh after cancel, to avoid send or get event from the channel
		c.eventCh.CloseAndDrain()
	}
}

func (c *coordinator) RequestResolvedTsFromLogCoordinator(ctx context.Context, changefeedDisplayName common.ChangeFeedDisplayName) {
	c.controller.RequestResolvedTsFromLogCoordinator(ctx, changefeedDisplayName)
}

func (c *coordinator) sendMessages(msgs []*messaging.TargetMessage) {
	for _, msg := range msgs {
		err := c.mc.SendCommand(msg)
		if err != nil {
			log.Error("failed to send coordinator request", zap.Any("msg", msg), zap.Error(err))
			continue
		}
	}
}

func (c *coordinator) cleanupGCBarriers(ctx context.Context) {
	if !c.Initialized() {
		return
	}
	c.gcMu.Lock()
	defer c.gcMu.Unlock()
	c.collectRemovedGCKeyspaces()
	c.clearUnusedKeyspaceGCBarriers(ctx, make(map[uint32]gcScopeResolution))
}

func (c *coordinator) deleteGlobalGCSafepointIfUnused(ctx context.Context) error {
	if err := c.classicGCLock.Acquire(ctx, 1); err != nil {
		return err
	}
	defer c.classicGCLock.Release(1)
	if !c.controller.apiLock.TryRLock() {
		// A concurrent API operation may be creating or resuming a changefeed.
		// The GC tick will recheck the safepoint if cleanup is still needed.
		return nil
	}
	defer c.controller.apiLock.RUnlock()
	if c.controller.calculateGlobalGCSafepoint() != math.MaxUint64 {
		return nil
	}
	return c.gcManager.TryDeleteServiceGCSafepoint(ctx)
}

func (c *coordinator) updateGlobalGcSafepoint(ctx context.Context) (uint64, error) {
	if err := c.classicGCLock.Acquire(ctx, 1); err != nil {
		return math.MaxUint64, err
	}
	defer c.classicGCLock.Release(1)
	c.controller.apiLock.RLock()
	minCheckpointTs := c.controller.calculateGlobalGCSafepoint()
	if minCheckpointTs == math.MaxUint64 {
		// Once there is no changefeed left, TiCDC should remove the cluster-level
		// service safepoint instead of refreshing it to "now - 1".
		defer c.controller.apiLock.RUnlock()
		deleteCtx, cancel := context.WithTimeout(ctx, gcBarrierCleanupTimeout)
		defer cancel()
		return math.MaxUint64, c.gcManager.TryDeleteServiceGCSafepoint(deleteCtx)
	}
	c.controller.apiLock.RUnlock()
	// When the changefeed starts up, CDC will do a snapshot read at
	// (checkpointTs - 1) from TiKV, so (checkpointTs - 1) should be an upper
	// bound for the GC safepoint.
	gcSafepointUpperBound := minCheckpointTs - 1
	protected, err := c.gcManager.TryUpdateServiceGCSafepoint(ctx, gcSafepointUpperBound)
	if !protected {
		return math.MaxUint64, errors.Trace(err)
	}
	return gcSafepointUpperBound, errors.Trace(err)
}

type gcScopeBarrier struct {
	keyspaces    []common.KeyspaceMeta
	checkpointTs uint64
}

type gcScopeResolution struct {
	scopeID uint32
	err     error
}

func (c *coordinator) resolveGCScope(ctx context.Context, resolved map[uint32]gcScopeResolution, keyspaceID uint32) (uint32, error) {
	result, ok := resolved[keyspaceID]
	if !ok {
		result.scopeID, result.err = c.gcManager.ResolveKeyspaceGCScope(ctx, keyspaceID)
		resolved[keyspaceID] = result
	}
	return result.scopeID, result.err
}

func (c *coordinator) updateAllKeyspaceGcBarriers(ctx context.Context) (map[uint32]uint64, error) {
	c.gcMu.Lock()
	defer c.gcMu.Unlock()
	c.collectRemovedGCKeyspaces()
	barrierMap := c.controller.calculateKeyspaceGCBarrier()
	for meta := range barrierMap {
		c.knownKeyspaceGCBarriers[meta] = nil
	}
	resolved := make(map[uint32]gcScopeResolution, len(barrierMap))
	barriers, err := c.updateGCScopeBarriers(ctx, maps.All(barrierMap), resolved)
	if len(c.knownKeyspaceGCBarriers) > len(barrierMap) {
		c.clearUnusedKeyspaceGCBarriers(ctx, resolved)
	}
	return barriers, err
}

func (c *coordinator) updateGCScopeBarriers(ctx context.Context, checkpoints iter.Seq2[common.KeyspaceMeta, uint64], resolved map[uint32]gcScopeResolution) (map[uint32]uint64, error) {
	barriers := make(map[uint32]uint64)
	scopes := make(map[uint32]*gcScopeBarrier)
	var scopeErr error
	for meta, checkpointTs := range checkpoints {
		scopeID, err := c.resolveGCScope(ctx, resolved, meta.ID)
		if err != nil {
			log.Warn("resolve keyspace gc scope failed", zap.Uint32("keyspaceID", meta.ID), zap.Error(err))
			scopeErr = err
			continue
		}
		barrier := scopes[scopeID]
		if barrier == nil {
			barrier = &gcScopeBarrier{checkpointTs: checkpointTs}
			scopes[scopeID] = barrier
		}
		barrier.checkpointTs = min(barrier.checkpointTs, checkpointTs)
		barrier.keyspaces = append(barrier.keyspaces, meta)
	}

	retErr := scopeErr
	if scopeErr != nil {
		// An unresolved keyspace may share this scope and need an older snapshot.
		// Keep the existing barrier alive and leave temporary protections pending.
		if err := c.gcManager.RenewSharedGCBarrier(ctx); err != nil {
			log.Warn("failed to renew shared gc barrier during scope discovery", zap.Error(err))
			retErr = err
		}
	}
	for scopeID, barrier := range scopes {
		if scopeID == constants.NullKeyspaceID && scopeErr != nil {
			continue
		}
		protected, err := c.gcManager.TryUpdateKeyspaceGCBarrier(ctx, scopeID, barrier.keyspaces, barrier.checkpointTs-1)
		if err != nil {
			retErr = err
		}
		if protected {
			for _, keyspace := range barrier.keyspaces {
				barriers[keyspace.ID] = barrier.checkpointTs - 1
			}
		}
	}
	return barriers, retErr
}

// collectRemovedGCKeyspaces also includes keyspaces restored with terminal feeds.
// gcMu must be held.
func (c *coordinator) collectRemovedGCKeyspaces() {
	if c.knownKeyspaceGCBarriers == nil {
		c.knownKeyspaceGCBarriers = make(map[common.KeyspaceMeta]*uint32)
		for _, cf := range c.controller.changefeedDB.GetAllChangefeeds() {
			c.knownKeyspaceGCBarriers[common.KeyspaceMeta{ID: cf.GetKeyspaceID(), Name: cf.ID.Keyspace()}] = nil
		}
	}

	c.gcCleanupMu.Lock()
	removed := c.removedGCKeyspaces
	c.removedGCKeyspaces = nil
	c.gcCleanupMu.Unlock()
	for meta := range removed {
		if _, ok := c.knownKeyspaceGCBarriers[meta]; !ok {
			c.knownKeyspaceGCBarriers[meta] = nil
		}
	}
}

// clearUnusedKeyspaceGCBarriers runs with gcMu held.
func (c *coordinator) clearUnusedKeyspaceGCBarriers(ctx context.Context, resolved map[uint32]gcScopeResolution) {
	if len(c.knownKeyspaceGCBarriers) == 0 || ctx.Err() != nil {
		return
	}

	// Discovery and deletion have separate budgets so a slow lookup cannot
	// delay all deletions. Resume discovery after the last attempted keyspace.
	discoveryCtx, cancelDiscovery := context.WithTimeout(ctx, gcBarrierCleanupTimeout)
	defer cancelDiscovery()
	active := c.controller.calculateKeyspaceGCBarrier()
	candidates := make(map[uint32][]common.KeyspaceMeta)
	var inactive []common.KeyspaceMeta
	for meta := range c.knownKeyspaceGCBarriers {
		if _, ok := active[meta]; !ok {
			inactive = append(inactive, meta)
		}
	}
	slices.SortFunc(inactive, func(a, b common.KeyspaceMeta) int { return cmp.Compare(a.ID, b.ID) })
	start := sort.Search(len(inactive), func(i int) bool { return inactive[i].ID > c.lastGCCleanupLookupID })
	for i := range inactive {
		if discoveryCtx.Err() != nil {
			break
		}
		meta := inactive[(start+i)%len(inactive)]
		c.lastGCCleanupLookupID = meta.ID
		scopeID, err := c.resolveGCScope(discoveryCtx, resolved, meta.ID)
		if err != nil {
			log.Warn("resolve unused keyspace gc scope failed, will retry", zap.Uint32("keyspaceID", meta.ID), zap.Error(err))
			continue
		}
		previousScope := c.knownKeyspaceGCBarriers[meta]
		c.knownKeyspaceGCBarriers[meta] = &scopeID
		if previousScope != nil && *previousScope != scopeID {
			// Reevaluate the keyspace in its new scope on the next pass.
			continue
		}
		candidates[scopeID] = append(candidates[scopeID], meta)
	}
	if len(candidates) != 0 {
		for meta := range active {
			if discoveryCtx.Err() != nil {
				break
			}
			_, _ = c.resolveGCScope(discoveryCtx, resolved, meta.ID)
		}
	}
	cancelDiscovery()

	deleteCtx, cancelDelete := context.WithTimeout(ctx, gcBarrierCleanupTimeout)
	defer cancelDelete()
	for scopeID, keyspaces := range candidates {
		if deleteCtx.Err() != nil {
			return
		}
		deleted, err := c.deleteUnusedGCScope(deleteCtx, scopeID, keyspaces, resolved)
		if err != nil {
			log.Warn("failed to delete unused keyspace gc barrier, will retry", zap.Uint32("scopeID", scopeID), zap.Error(err))
		}
		if deleted {
			for _, meta := range keyspaces {
				delete(c.knownKeyspaceGCBarriers, meta)
			}
		}
	}
}

func (c *coordinator) deleteUnusedGCScope(ctx context.Context, scopeID uint32, keyspaces []common.KeyspaceMeta, resolved map[uint32]gcScopeResolution) (bool, error) {
	c.controller.apiLock.RLock()
	defer c.controller.apiLock.RUnlock()
	// Recheck current changefeeds after discovery. A keyspace-level barrier can
	// only be used by its own keyspace. PD can redirect to the unified scope,
	// so also preserve the record if that scope may still be in use.
	for meta := range c.controller.calculateKeyspaceGCBarrier() {
		result, ok := resolved[meta.ID]
		if meta.ID == scopeID || !ok || result.err != nil ||
			result.scopeID == scopeID || result.scopeID == constants.NullKeyspaceID {
			return false, nil
		}
	}
	err := c.gcManager.DeleteKeyspaceGCBarrier(ctx, scopeID, keyspaces)
	return err == nil, err
}

func (c *coordinator) finishGCTick(barrierForKeyspace func(uint32) (uint64, bool)) {
	c.controller.apiLock.RLock()
	defer c.controller.apiLock.RUnlock()
	c.gcCleaner.OnGCTickFinished(func(id common.ChangeFeedID, keyspaceID uint32) bool {
		cf := c.controller.getChangefeed(id)
		if cf == nil || !cf.GetInfo().NeedBlockGC() {
			return true
		}
		// Resume resets this durable checkpoint to the actual restart point.
		// A later persisted checkpoint can safely subsume that protection.
		barrierTS, installed := barrierForKeyspace(keyspaceID)
		return installed && barrierTS < cf.GetLastSavedCheckPointTs()
	})
}

// updateGCSafepoint update the gc safepoint
// On next gen, we should update the gc barrier for all keyspaces
// Otherwise we should update the global gc safepoint
func (c *coordinator) updateGCSafepoint(ctx context.Context) error {
	// Until bootstrap finishes, the in-memory set of changefeeds is incomplete.
	if !c.Initialized() {
		return nil
	}
	failpoint.Inject("SkipGCSafepointUpdate", func() {
		failpoint.Return(nil)
	})
	// Cleanup added during this tick must wait for a later successful update.
	c.gcCleaner.BeginGCTick()
	var err error
	if kerneltype.IsNextGen() {
		var barriers map[uint32]uint64
		barriers, err = c.updateAllKeyspaceGcBarriers(ctx)
		c.finishGCTick(func(keyspaceID uint32) (uint64, bool) {
			ts, ok := barriers[keyspaceID]
			return ts, ok
		})
	} else {
		var barrierTS uint64
		barrierTS, err = c.updateGlobalGcSafepoint(ctx)
		if err == nil {
			c.finishGCTick(func(uint32) (uint64, bool) { return barrierTS, barrierTS != math.MaxUint64 })
		}
	}
	if err != nil {
		return err
	}
	c.checkStaleCheckpoints(ctx)
	return nil
}
