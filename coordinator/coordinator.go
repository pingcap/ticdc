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
	"context"
	"maps"
	"math"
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
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/chann"
	pd "github.com/tikv/pd/client"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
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

const (
	gcBarrierCleanupTimeout     = time.Second
	keyspaceGCDeleteTimeout     = 5 * time.Second
	gcBarrierRefreshConcurrency = 8
)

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

	// Serialize Classic safepoint refresh and deletion.
	gcLock chan struct{}
	// The GC worker owns this set of active keyspaces and pending retries.
	trackedKeyspaces map[common.KeyspaceMeta]struct{}
	gcCleanupCh      chan struct{}

	pdClient pd.Client
	pdClock  pdutil.Clock

	// eventCh is used to receive the event from message center, basically these messages
	// are from maintainer.
	eventCh *chann.DrainableChann[*Event]
	// changefeedChangeCh is used to receive the changefeed change from the controller
	changefeedChangeCh chan []*changefeedChange
	// Only run accesses this map. Keep the latest failed check per feed
	// without sending back to the channel that run itself must drain.
	pendingGCFailures map[common.ChangeFeedID]*changefeedChange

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
		gcLock:         make(chan struct{}, 1),
		gcCleanupCh:    make(chan struct{}, 1),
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
	// Keep PD latency off the checkpoint and state persistence path.
	gcCtx, cancelGC := context.WithCancel(ctx)
	gcRefreshed := make(chan map[uint32]keyspaceGCRefresh, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.runGC(gcCtx, gcTicker.C, gcRefreshed)
	}()
	defer func() {
		cancelGC()
		<-done
	}()
	// Make one pending failure selectable alongside heartbeats and GC ticks.
	ready := make(chan struct{})
	close(ready)
	for {
		var gcFailureReady <-chan struct{}
		if len(c.pendingGCFailures) > 0 {
			gcFailureReady = ready
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case states := <-gcRefreshed:
			c.checkStaleCheckpoints(states)
		case <-gcFailureReady:
			for id, change := range c.pendingGCFailures {
				delete(c.pendingGCFailures, id)
				if err := c.handleStateChange(ctx, change); err != nil {
					return errors.Trace(err)
				}
				break
			}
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

func (c *coordinator) runGC(ctx context.Context, ticks <-chan time.Time, refreshed chan map[uint32]keyspaceGCRefresh) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-c.gcCleanupCh:
			if c.Initialized() {
				c.cleanupKeyspaceBarriers(ctx, nil)
			}
		case <-ticks:
			check, states, _ := c.refreshGCSafepoint(ctx)
			if check {
				// Only this worker publishes. Merge undrained partial successes
				// and keep the latest result for each keyspace.
				select {
				case pending := <-refreshed:
					maps.Copy(pending, states)
					states = pending
				default:
				}
				refreshed <- states
			}
			c.recordGCTick()
		}
	}
}

func (c *coordinator) recordGCTick() {
	now := time.Now()
	coordinatorCounter.Add(float64(now.Sub(c.lastTickTime)) / float64(time.Second))
	c.lastTickTime = now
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
	if check := event.gcCheck; check != nil {
		// A recovery heartbeat updates status before its checkpoint is persisted.
		// Let that batch save and check the newer checkpoint first.
		if cf != event.changefeed || currentInfo.Epoch != check.epoch ||
			cf.GetLastSavedCheckPointTs() != check.checkpointTs || !currentInfo.NeedBlockGC() ||
			(shouldRunChangefeed(currentInfo.State) && cf.GetStatus().CheckpointTs > check.checkpointTs) {
			return nil
		}
	} else if event.changeType == ChangeStateAndTs {
		if cf != event.changefeed || !shouldRunChangefeed(currentInfo.State) {
			return nil
		}
		// EtcdBackend advances every persisted epoch past its predecessor,
		// even when the PD candidate is below a prior local-clock fallback.
		// A manual resume invalidates all queued state changes from earlier runs.
		// A warning also bumps the owner epoch, but its queued recovery is still valid.
		if event.heartbeatEpoch < cf.LastResumeEpoch() {
			return nil
		}
	}
	// An identical startup failure from the next snapshot maintainer still
	// needs a stop/requeue. Ignore duplicate notifications from the old epoch.
	retrySnapshot := event.changeType == ChangeStateAndTs && event.state == config.StateWarning &&
		event.err != nil && currentInfo.Config != nil && currentInfo.Config.Snapshot != nil
	if retrySnapshot && event.heartbeatEpoch != currentInfo.Epoch {
		return nil
	}
	if !retrySnapshot && isUnchangedRuntimeState(currentInfo, event.state, event.err) {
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

type gcCheckSnapshot struct {
	epoch        uint64
	checkpointTs uint64
}

// checkStaleCheckpointTs queues a failure for the durable checkpoint it checked.
func (c *coordinator) checkStaleCheckpointTs(changefeed *changefeed.Changefeed) {
	id := changefeed.ID
	info := changefeed.GetInfo()
	checkpointTs := changefeed.GetLastSavedCheckPointTs()
	err := c.gcManager.CheckStaleCheckpointTs(info.KeyspaceID, id, checkpointTs)
	if err == nil {
		return
	}

	errCode, _ := errors.RFCCode(err)
	state := config.StateWarning
	if errors.IsChangefeedGCFastFailErrorCode(errCode) {
		state = config.StateFailed
	}

	change := newChangefeedChange(changefeed, state, ChangeState, &config.RunningError{
		Code:    string(errCode),
		Message: err.Error(),
	})
	change.gcCheck = &gcCheckSnapshot{epoch: info.Epoch, checkpointTs: checkpointTs}

	if c.pendingGCFailures == nil {
		c.pendingGCFailures = make(map[common.ChangeFeedID]*changefeedChange)
	}
	c.pendingGCFailures[id] = change
}

// checkStaleCheckpoints also checks non-running changefeeds because their
// checkpoints no longer advance and cannot trigger the heartbeat-driven check.
func (c *coordinator) checkStaleCheckpoints(states map[uint32]keyspaceGCRefresh) {
	for _, cf := range c.controller.changefeedDB.GetAllChangefeeds() {
		info := cf.GetInfo()
		if info == nil || !info.NeedBlockGC() {
			continue
		}
		if _, refreshed := states[info.KeyspaceID]; kerneltype.IsNextGen() && !refreshed {
			continue
		}
		c.checkStaleCheckpointTs(cf)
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
	for id := range statusMap {
		cf := cfsMap[id]
		c.checkStaleCheckpointTs(cf)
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

	c.gcCleaner.Add(info.ChangefeedID, info.KeyspaceID, gcServiceID)
	return nil
}

func (c *coordinator) RemoveChangefeed(ctx context.Context, id common.ChangeFeedID) (uint64, error) {
	checkpointTs, err := c.controller.RemoveChangefeed(ctx, id)
	if err != nil {
		return 0, err
	}
	c.gcCleaner.OnChangefeedRemoved(id)
	if kerneltype.IsClassic() {
		// The last node may stop before the next tick.
		c.deleteGlobalGCSafepointIfUnused(ctx)
	} else {
		// Coalesce removals without blocking the API on PD or racing a refresh.
		select {
		case c.gcCleanupCh <- struct{}{}:
		default:
		}
	}
	return checkpointTs, nil
}

func (c *coordinator) PauseChangefeed(ctx context.Context, id common.ChangeFeedID) error {
	return c.controller.PauseChangefeed(ctx, id)
}

func (c *coordinator) ResumeChangefeed(ctx context.Context, id common.ChangeFeedID, newCheckpointTs uint64, overwriteCheckpointTs bool, gcServiceID string) error {
	cf := c.controller.getChangefeed(id)
	if err := c.controller.ResumeChangefeed(ctx, id, newCheckpointTs, overwriteCheckpointTs, gcServiceID); err != nil {
		return err
	}
	if cf != nil {
		c.gcCleaner.Add(id, cf.GetKeyspaceID(), gcServiceID)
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
	info, status, err := c.controller.GetChangefeed(ctx, changefeedDisplayName)
	if err != nil {
		return nil, nil, err
	}
	if info.Config != nil && info.Config.Snapshot != nil {
		if backend, ok := c.backend.(bootstrap.Repository); ok {
			status.Snapshot, err = backend.LoadSnapshot(ctx, info.ChangefeedID, info.Epoch)
			if err != nil {
				return nil, nil, err
			}
		}
	}
	return info, status, nil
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

func (c *coordinator) deleteGlobalGCSafepointIfUnused(ctx context.Context) {
	select {
	case c.gcLock <- struct{}{}:
	default:
		// Only the last removal needs to wait for an in-flight refresh,
		// which could otherwise restore the safepoint after deletion.
		if c.controller.calculateGlobalGCSafepoint() != math.MaxUint64 {
			return
		}
		select {
		case c.gcLock <- struct{}{}:
		case <-ctx.Done():
			return
		}
	}
	defer func() { <-c.gcLock }()
	// A changefeed may have been created or resumed while waiting.
	if ctx.Err() == nil && c.controller.calculateGlobalGCSafepoint() == math.MaxUint64 {
		c.deleteGlobalGCSafepoint(ctx)
	}
}

func (c *coordinator) deleteGlobalGCSafepoint(ctx context.Context) {
	deleteCtx, cancel := context.WithTimeout(ctx, gcBarrierCleanupTimeout)
	defer cancel()
	// The manager logs failures. Unused protection can expire by TTL.
	_ = c.gcManager.TryDeleteServiceGCSafepoint(deleteCtx)
}

func (c *coordinator) updateGlobalGcSafepoint(ctx context.Context) (uint64, error) {
	select {
	case c.gcLock <- struct{}{}:
	case <-ctx.Done():
		return math.MaxUint64, ctx.Err()
	}
	defer func() { <-c.gcLock }()
	minCheckpointTs := c.controller.calculateGlobalGCSafepoint()
	if minCheckpointTs == math.MaxUint64 {
		c.deleteGlobalGCSafepoint(ctx)
		return math.MaxUint64, nil
	}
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

// A rejected barrier can still yield fresh PD state for detecting a lost
// snapshot. Only installed barriers allow temporary protection to be released.
type keyspaceGCRefresh struct {
	barrierTS uint64
	protected bool
}

func (c *coordinator) updateAllKeyspaceGcBarriers(ctx context.Context) (map[uint32]keyspaceGCRefresh, error) {
	checkpoints := c.controller.calculateKeyspaceGCBarrier()
	barriers := make(map[uint32]keyspaceGCRefresh, len(checkpoints))
	var barriersMu sync.Mutex
	var refreshes errgroup.Group
	refreshes.SetLimit(gcBarrierRefreshConcurrency)
	for keyspace, checkpointTs := range checkpoints {
		refreshes.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			protected, err := c.gcManager.TryUpdateKeyspaceGCBarrier(ctx, keyspace, checkpointTs-1)
			if err == nil {
				barriersMu.Lock()
				barriers[keyspace.ID] = keyspaceGCRefresh{barrierTS: checkpointTs - 1, protected: protected}
				barriersMu.Unlock()
			}
			return err
		})
	}
	err := refreshes.Wait()
	c.cleanupKeyspaceBarriers(ctx, checkpoints)
	return barriers, err
}

func (c *coordinator) cleanupKeyspaceBarriers(ctx context.Context, checkpoints map[common.KeyspaceMeta]uint64) {
	db := c.controller.changefeedDB
	cleanup := db.TakePendingKeyspaceGCCleanup()
	maps.Copy(cleanup, c.trackedKeyspaces)
	for meta := range checkpoints {
		cleanup[meta] = struct{}{}
	}

	// Recheck after PD refreshes, including creates and resumes that raced
	// the snapshot. On the first pass a previous coordinator may also have
	// left barriers for feeds that reached a terminal state before restart.
	first := c.trackedKeyspaces == nil
	c.trackedKeyspaces = make(map[common.KeyspaceMeta]struct{}, len(checkpoints))
	db.Foreach(func(cf *changefeed.Changefeed) {
		info := cf.GetInfo()
		if info == nil {
			return
		}
		meta := common.KeyspaceMeta{ID: info.KeyspaceID, Name: cf.ID.Keyspace()}
		if info.NeedBlockGC() {
			c.trackedKeyspaces[meta] = struct{}{}
		} else if first {
			cleanup[meta] = struct{}{}
		}
	})
	for meta := range c.trackedKeyspaces {
		delete(cleanup, meta)
	}
	if len(cleanup) == 0 {
		return
	}
	// Keep failed and unprocessed candidates for the next pass. A later
	// create or resume has independent temporary protection until refresh.
	maps.Copy(c.trackedKeyspaces, cleanup)
	var deletions errgroup.Group
	deletions.SetLimit(gcBarrierRefreshConcurrency)
	var mu sync.Mutex
	// A large backlog during a PD outage must not delay the next refresh
	// by one timeout per batch. In-flight deletes keep their full timeout.
	start := time.Now()
	for meta := range cleanup {
		if ctx.Err() != nil || time.Since(start) >= keyspaceGCDeleteTimeout {
			break
		}
		deletions.Go(func() error {
			deleteCtx, cancel := context.WithTimeout(ctx, keyspaceGCDeleteTimeout)
			defer cancel()
			if err := c.gcManager.DeleteKeyspaceGCBarrier(deleteCtx, meta); err != nil {
				return err
			}
			mu.Lock()
			delete(c.trackedKeyspaces, meta)
			mu.Unlock()
			return nil
		})
	}
	if err := deletions.Wait(); err != nil && ctx.Err() == nil {
		log.Warn("failed to delete unused keyspace gc barriers, will retry",
			zap.Int("candidateCount", len(cleanup)))
	}
}

func (c *coordinator) finishGCTick(barrierForKeyspace func(uint32) (uint64, bool)) {
	// Releasing temporary protection can wait for the next tick. Do not
	// delay GC refreshes behind an API operation.
	if !c.controller.apiLock.TryRLock() {
		return
	}
	defer c.controller.apiLock.RUnlock()
	c.gcCleaner.OnGCTickFinished(func(id common.ChangeFeedID, keyspaceID uint32) bool {
		cf := c.controller.getChangefeed(id)
		if cf == nil {
			return true
		}
		if info := cf.GetInfo(); info == nil || !info.NeedBlockGC() {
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
	check, states, err := c.refreshGCSafepoint(ctx)
	if check {
		c.checkStaleCheckpoints(states)
	}
	return err
}

// refreshGCSafepoint reports whether to check stale checkpoints and, in
// Next-Gen, which keyspaces have fresh GC state even on partial failure.
func (c *coordinator) refreshGCSafepoint(ctx context.Context) (bool, map[uint32]keyspaceGCRefresh, error) {
	// Until bootstrap finishes, the in-memory set of changefeeds is incomplete.
	if !c.Initialized() {
		return false, nil, nil
	}
	failpoint.Inject("SkipGCSafepointUpdate", func() {
		failpoint.Return(false, nil, nil)
	})
	// Cleanup added during this tick must wait for a later successful update.
	c.gcCleaner.BeginGCTick()
	if kerneltype.IsNextGen() {
		states, err := c.updateAllKeyspaceGcBarriers(ctx)
		c.finishGCTick(func(keyspaceID uint32) (uint64, bool) {
			state := states[keyspaceID]
			return state.barrierTS, state.protected
		})
		return len(states) > 0, states, err
	}
	barrierTS, err := c.updateGlobalGcSafepoint(ctx)
	if err == nil {
		c.finishGCTick(func(uint32) (uint64, bool) { return barrierTS, barrierTS != math.MaxUint64 })
	}
	return err == nil, nil, err
}

// GetRuntimeChangefeed serves progress-only requests from coordinator memory.
func (c *coordinator) GetRuntimeChangefeed(
	ctx context.Context, id common.ChangeFeedDisplayName,
) (*config.ChangeFeedInfo, *config.ChangeFeedStatus, error) {
	return c.controller.GetChangefeed(ctx, id)
}
