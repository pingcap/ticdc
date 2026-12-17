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

package eventcollector

import (
	"slices"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/downstreamadapter/syncpoint"
	"github.com/pingcap/ticdc/eventpb"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/progress"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
)

const localReadyMaxLag = 5 * time.Second

// dispatcherConnState owns the EventService registration state for one dispatcher.
// It does not send messages. Its job is to apply atomic state transitions and
// return the side-effect inputs that dispatcherSession should execute.
//
// The state machine tracks three independent EventService registration facts:
//  1. currentEventServiceID: the event service currently trusted for data.
//  2. localReadyPending: whether the local registration is still waiting for
//     local ready.
//  3. pendingRemoteEventServiceID: the remote reuse probe currently waiting for
//     ready or not reusable.
//
// This lets the collector represent the common startup path correctly when remote read is enabled:
//   - after add: current="", localReadyPending=true, pendingRemoteEventServiceID=""
//   - after choosing a remote candidate: current="", localReadyPending=true,
//     pendingRemoteEventServiceID="<remote>"
//   - after remote ready first: current="<remote>", localReadyPending=true,
//     pendingRemoteEventServiceID=""
//   - after local ready later: current="<local>", localReadyPending=false,
//     pendingRemoteEventServiceID=""
//
// This means local registration and remote probing can overlap. A remote service
// may serve data first. A local ready moves the dispatcher back to local and
// cleans up remote registrations. When progress is available, local must be no
// more than localReadyMaxLag behind the catch-up target before switching.
type dispatcherConnState struct {
	sync.RWMutex
	// removed marks the session as terminal after removal starts. New
	// registrations, resets, and late signal events are ignored once it is set.
	removed bool
	// currentEventServiceID is the event service whose ready signal has been
	// accepted and whose data or heartbeat progress is currently trusted.
	currentEventServiceID node.ID
	// localReadyPending means the local register request has been sent but local
	// ready has not been accepted. It may be true while a remote service is
	// already current; local ready wins once the catch-up gate is satisfied.
	localReadyPending bool
	// pendingRemoteEventServiceID is the remote EventService currently being
	// probed for reuse. It waits for either ready or not reusable, and only one
	// remote probe is active at a time.
	pendingRemoteEventServiceID node.ID
	// remoteCandidates are the remaining remote EventServices to probe after the
	// current pending remote reports not reusable.
	remoteCandidates []string
	// remoteReadyResolvedTs is the progress reported by the accepted remote ready.
	// Use it as the catch-up baseline until the remote delivers its first events.
	remoteReadyResolvedTs uint64
}

// Registration state transitions.
func (d *dispatcherConnState) beginRegisterToLocal() bool {
	d.Lock()
	defer d.Unlock()
	if d.removed {
		return false
	}
	d.localReadyPending = true
	return true
}

// beginRegisterToRemote records that the dispatcher is attempting to register to
// a specific remote EventService.
func (d *dispatcherConnState) beginRegisterToRemote(serverID node.ID) bool {
	d.Lock()
	defer d.Unlock()
	if d.removed {
		return false
	}
	d.pendingRemoteEventServiceID = serverID
	return true
}

type cleanupTargets []node.ID

// appendCleanupTargetUnique appends target into the cleanup list if it is
// non-empty, not equal to skip, and not already present.
func (t *cleanupTargets) appendCleanupTargetUnique(target node.ID, skip node.ID) {
	if target.IsEmpty() || target == skip {
		return
	}
	if slices.Contains(*t, target) {
		return
	}
	*t = append(*t, target)
}

// readyDecision describes what dispatcherSession should do after receiving a
// ready event from an EventService.
//
// commitTarget is the EventService whose ready is accepted and should receive a
// reset request. cleanupTargets are EventServices that should receive remove
// requests to clean up stale registrations.
type readyDecision struct {
	commitTarget   node.ID
	cleanupTargets cleanupTargets
}

// Signal-event state transitions.
//
// acceptReady enforces the ready acceptance rules:
//  1. once local is already serving, any later remote ready is stale and should
//     only trigger cleanup;
//  2. local ready can be accepted while local registration is still pending;
//     if a remote is serving and progress is available, local may lag the
//     catch-up target by at most localReadyMaxLag;
//  3. remote ready is accepted only from the single remote candidate currently
//     being probed.
//
// sourceResolvedTs is the progress reported by this ready event. Zero means
// progress is unavailable, so preserve the legacy behavior of switching immediately.
// catchUpTargetTs is the remote progress used as the catch-up baseline. Local
// may take over when its physical timestamp is no more than localReadyMaxLag behind.
func (d *dispatcherConnState) acceptReady(
	from node.ID,
	localServerID node.ID,
	sourceResolvedTs uint64,
	catchUpTargetTs uint64,
) readyDecision {
	d.Lock()
	defer d.Unlock()
	if d.removed {
		return readyDecision{}
	}

	if from == localServerID {
		if !d.localReadyPending {
			return readyDecision{}
		}
		// A reusable remote may start serving first during dispatcher relocation
		// or a rolling restart. Local ready can arrive while the new local
		// subscription is still far behind. Switching then could stall replication,
		// so keep reading from remote until local progress is no more
		// than localReadyMaxLag behind the catch-up target. Local may also be ahead.
		if sourceResolvedTs != 0 && !d.currentEventServiceID.IsEmpty() && d.currentEventServiceID != localServerID {
			lagMs := oracle.ExtractPhysical(catchUpTargetTs) - oracle.ExtractPhysical(sourceResolvedTs)
			if lagMs > localReadyMaxLag.Milliseconds() {
				return readyDecision{}
			}
		}

		decision := readyDecision{
			commitTarget:   localServerID,
			cleanupTargets: make(cleanupTargets, 0, 2),
		}
		decision.cleanupTargets.appendCleanupTargetUnique(d.currentEventServiceID, localServerID)
		decision.cleanupTargets.appendCleanupTargetUnique(d.pendingRemoteEventServiceID, localServerID)

		d.currentEventServiceID = localServerID
		d.localReadyPending = false
		d.pendingRemoteEventServiceID = ""
		d.remoteCandidates = nil
		d.remoteReadyResolvedTs = 0
		return decision
	}

	// Once local is serving, any ready from a remote EventService can only be
	// stale and should be cleaned up. Another local ready does not change state
	// unless a local re-register is pending, which is handled above.
	if d.currentEventServiceID == localServerID {
		decision := readyDecision{
			cleanupTargets: make(cleanupTargets, 0, 1),
		}
		decision.cleanupTargets.appendCleanupTargetUnique(from, "")
		return decision
	}

	if d.pendingRemoteEventServiceID != from {
		return readyDecision{}
	}

	d.currentEventServiceID = from
	// Keep localReadyPending unchanged so local can take over after catching up.
	d.pendingRemoteEventServiceID = ""
	d.remoteCandidates = nil
	d.remoteReadyResolvedTs = sourceResolvedTs
	return readyDecision{
		commitTarget: from,
	}
}

func (d *dispatcherConnState) beginRemove(localServerID node.ID) ([]node.ID, bool) {
	d.Lock()
	defer d.Unlock()
	if d.removed {
		return nil, true
	}
	targets := make(cleanupTargets, 0, 3)
	targets.appendCleanupTargetUnique(localServerID, "")
	targets.appendCleanupTargetUnique(d.currentEventServiceID, "")
	targets.appendCleanupTargetUnique(d.pendingRemoteEventServiceID, "")
	d.removed = true
	d.currentEventServiceID = ""
	d.localReadyPending = false
	d.pendingRemoteEventServiceID = ""
	d.remoteCandidates = nil
	d.remoteReadyResolvedTs = 0
	return []node.ID(targets), false
}

// Read-only state queries used by session orchestration and other collector
// components.
func (d *dispatcherConnState) getCurrentEventServiceID() node.ID {
	d.RLock()
	defer d.RUnlock()
	return d.currentEventServiceID
}

func (d *dispatcherConnState) getRemoteReadyResolvedTs() uint64 {
	d.RLock()
	defer d.RUnlock()
	return d.remoteReadyResolvedTs
}

func (d *dispatcherConnState) isReceivingDataEvent() bool {
	d.RLock()
	defer d.RUnlock()
	return !d.currentEventServiceID.IsEmpty()
}

func (d *dispatcherConnState) isRemoved() bool {
	d.RLock()
	defer d.RUnlock()
	return d.removed
}

func (d *dispatcherConnState) hasRegistration(serverID, localServerID node.ID) bool {
	d.RLock()
	defer d.RUnlock()
	return !d.removed && !serverID.IsEmpty() && (d.currentEventServiceID == serverID ||
		d.pendingRemoteEventServiceID == serverID || (d.localReadyPending && serverID == localServerID))
}

func (d *dispatcherConnState) pendingRegistrations(localServerID node.ID) []node.ID {
	d.RLock()
	defer d.RUnlock()
	if d.removed {
		return nil
	}
	var targets []node.ID
	if d.localReadyPending {
		targets = append(targets, localServerID)
	}
	if !d.pendingRemoteEventServiceID.IsEmpty() {
		targets = append(targets, d.pendingRemoteEventServiceID)
	}
	return targets
}

// Remote-probing transitions.
//
// beginRemoteProbing starts remote reuse probing using a list of candidates. It
// seeds pendingRemoteEventServiceID with the first candidate and keeps the
// remaining nodes in remoteCandidates.
func (d *dispatcherConnState) beginRemoteProbing(nodes []string) (node.ID, bool) {
	d.Lock()
	defer d.Unlock()
	if d.removed {
		return "", false
	}
	// If the dispatcher is already reading from an event service or checking
	// remotes, ignore the new candidates.
	if !d.currentEventServiceID.IsEmpty() || !d.pendingRemoteEventServiceID.IsEmpty() {
		return "", false
	}
	if len(nodes) == 0 {
		return "", false
	}
	candidate := node.ID(nodes[0])
	d.pendingRemoteEventServiceID = candidate
	d.remoteCandidates = nodes[1:]
	return candidate, true
}

// advanceRemoteProbeAfterNotReusable accepts only the not reusable response
// from the active remote probe and advances the fallback chain one candidate at
// a time.
func (d *dispatcherConnState) advanceRemoteProbeAfterNotReusable(from node.ID) (node.ID, bool) {
	d.Lock()
	defer d.Unlock()
	if d.removed || d.pendingRemoteEventServiceID != from {
		return "", false
	}
	if len(d.remoteCandidates) == 0 {
		d.pendingRemoteEventServiceID = ""
		return "", true
	}
	candidate := node.ID(d.remoteCandidates[0])
	d.remoteCandidates = d.remoteCandidates[1:]
	d.pendingRemoteEventServiceID = candidate
	return candidate, true
}

// dispatcherSession owns side-effect orchestration for one dispatcher. It asks
// dispatcherConnState to apply atomic state transitions, then turns the results
// into register/remove/reset requests.
type dispatcherSession struct {
	// requestMu serializes connState transitions and the dispatcher requests
	// emitted by this session. Lock ordering: requestMu -> connState.
	requestMu sync.Mutex
	// target provides immutable dispatcher metadata used by register/reset/remove requests.
	target dispatcher.DispatcherService
	// localServerID identifies the collector side when talking to EventService.
	localServerID node.ID
	// sendMessage delivers dispatcher requests generated by this session.
	// It is called while requestMu is held, so it must only enqueue or delegate
	// the message and must not perform network I/O or other long-blocking work.
	sendMessage func(*messaging.TargetMessage)
	// advanceEpochForReset advances the dispatcher's epoch and returns the new value.
	advanceEpochForReset func(resetTs uint64) uint64
	// readyCallback is only set during the initial local registration path.
	readyCallback func()
	// connState tracks which EventService this session is currently talking to.
	connState dispatcherConnState
	// progressTracker tracks unfinished registration attempts for this dispatcher.
	progressTracker *progress.Tracker
}

func newDispatcherSession(
	target dispatcher.DispatcherService,
	localServerID node.ID,
	sendMessage func(*messaging.TargetMessage),
	advanceEpochForReset func(resetTs uint64) uint64,
	readyCallback func(),
	progressTracker *progress.Tracker,
) *dispatcherSession {
	return &dispatcherSession{
		target:               target,
		localServerID:        localServerID,
		sendMessage:          sendMessage,
		advanceEpochForReset: advanceEpochForReset,
		readyCallback:        readyCallback,
		progressTracker:      progressTracker,
	}
}

func (s *dispatcherSession) progressFields(extra ...zap.Field) []zap.Field {
	fields := []zap.Field{
		zap.Stringer("changefeedID", s.target.GetChangefeedID()),
		zap.Stringer("dispatcherID", s.target.GetId()),
		zap.Int64("tableID", s.target.GetTableSpan().GetTableID()),
		zap.Uint64("startTs", s.target.GetStartTs()),
		zap.Int64("mode", s.target.GetMode()),
	}
	if eventServiceID := s.getEventServiceID(); !eventServiceID.IsEmpty() {
		fields = append(fields, zap.Stringer("currentEventServiceID", eventServiceID))
	}
	return append(fields, extra...)
}

func (s *dispatcherSession) startRegistrationProgress() {
	if s.progressTracker == nil {
		return
	}
	cf := s.target.GetChangefeedID()
	s.progressTracker.Start(s.target.GetId().String(), cf.Keyspace(), cf.Name(), "register_request",
		s.progressFields()...)
}

func (s *dispatcherSession) startRegistrationRetryProgress(stage string, extra ...zap.Field) {
	if s.progressTracker == nil {
		return
	}
	cf := s.target.GetChangefeedID()
	s.progressTracker.Start(s.target.GetId().String(), cf.Keyspace(), cf.Name(), stage,
		s.progressFields(extra...)...)
}

func (s *dispatcherSession) progressStage(stage string, extra ...zap.Field) {
	if s.progressTracker == nil {
		return
	}
	s.progressTracker.Stage(s.target.GetId().String(), stage, s.progressFields(extra...)...)
}

func (s *dispatcherSession) progressFinish(result string) {
	if s.progressTracker == nil {
		return
	}
	s.progressTracker.Finish(s.target.GetId().String(), result, s.progressFields()...)
}

func (s *dispatcherSession) skipRegistrationProgress(reason string) {
	if s.progressTracker == nil {
		return
	}
	s.progressTracker.Skip(s.target.GetId().String(), reason, s.progressFields()...)
}

// Register/reset/remove request entry points.

func (s *dispatcherSession) startLocalRegistration() {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	if !s.beginRegister(s.localServerID) {
		return
	}
	s.progressStage("register_local", zap.Stringer("eventServiceID", s.localServerID))
	s.sendRegisterRequest(s.localServerID)
}

func (s *dispatcherSession) retryCurrentRegistrationIfRemovedFrom(serverID node.ID) bool {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	if !s.connState.hasRegistration(serverID, s.localServerID) {
		return false
	}
	log.Info("dispatcher removed in current event service, retry registration",
		zap.Stringer("changefeedID", s.target.GetChangefeedID()),
		zap.Stringer("dispatcherID", s.target.GetId()),
		zap.Stringer("eventServiceID", serverID))
	if !s.beginRegister(serverID) {
		return false
	}
	s.startRegistrationRetryProgress("register_retry", zap.Stringer("eventServiceID", serverID))
	s.sendRegisterRequest(serverID)
	return true
}

func (s *dispatcherSession) sendRegisterRequest(serverID node.ID) {
	// For local registration, OnlyReuse is set to false which means the target may initialize a new
	// source if needed.
	// For remote probing, OnlyReuse is set to true which means the target should
	// only accept the dispatcher if it can reuse an existing source.
	onlyReuse := serverID != s.localServerID
	msg := messaging.NewSingleTargetMessage(
		serverID,
		messaging.EventServiceTopic,
		s.newDispatcherRegisterRequest(s.localServerID.String(), onlyReuse),
	)
	s.sendMessage(msg)
}

// beginRegister records the in-flight registrations before the register request
// is sent. Local and remote registration are tracked independently because a
// dispatcher may wait for local ready and a remote reusable candidate at the
// same time.
func (s *dispatcherSession) beginRegister(serverID node.ID) bool {
	if serverID == s.localServerID {
		return s.connState.beginRegisterToLocal()
	}
	return s.connState.beginRegisterToRemote(serverID)
}

// commitLocalRegistration commits the accepted local registration by sending
// RESET to the local EventService.
func (s *dispatcherSession) commitLocalRegistration() {
	s.doReset(s.localServerID, s.target.GetCheckpointTs())
}

func (s *dispatcherSession) resetCurrentEventService() {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	if s.connState.isRemoved() {
		return
	}
	serverID := s.connState.getCurrentEventServiceID()
	if serverID.IsEmpty() {
		log.Warn("skip reset because current event service is empty",
			zap.Stringer("changefeedID", s.target.GetChangefeedID()),
			zap.Stringer("dispatcherID", s.target.GetId()))
		return
	}
	s.doResetLocked(serverID, s.target.GetCheckpointTs())
}

// doReset sends RESET to the target event service and advances the
// collector epoch for the new stream.
func (s *dispatcherSession) doReset(serverID node.ID, resetTs uint64) {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	if s.connState.isRemoved() {
		return
	}
	s.doResetLocked(serverID, resetTs)
}

func (s *dispatcherSession) doResetLocked(serverID node.ID, resetTs uint64) {
	epoch := s.advanceEpochForReset(resetTs)
	resetRequest := s.newDispatcherResetRequest(
		s.localServerID.String(),
		resetTs,
		epoch,
	)
	msg := messaging.NewSingleTargetMessage(serverID, messaging.EventServiceTopic, resetRequest)
	s.sendMessage(msg)
	log.Info("send reset dispatcher request to event service",
		zap.Stringer("changefeedID", s.target.GetChangefeedID()),
		zap.Stringer("dispatcherID", s.target.GetId()),
		zap.Stringer("eventServiceID", serverID),
		zap.Uint64("epoch", epoch),
		zap.Uint64("resetTs", resetTs))
}

// remove marks the session as terminal, snapshots all cleanup targets, then
// sends remove requests outside the state lock.
func (s *dispatcherSession) remove() {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	cleanupTargets, alreadyRemoved := s.connState.beginRemove(s.localServerID)
	if alreadyRemoved {
		return
	}
	for _, target := range cleanupTargets {
		s.removeFromLocked(target)
	}
}

// removeFromLocked sends REMOVE to the target event service. The request may
// represent either terminal removal of the dispatcher session or best-effort
// cleanup of a stale registration on another event service.
func (s *dispatcherSession) removeFromLocked(serverID node.ID) {
	log.Info("send remove dispatcher request to event service",
		zap.Stringer("changefeedID", s.target.GetChangefeedID()),
		zap.Stringer("dispatcherID", s.target.GetId()),
		zap.Stringer("eventServiceID", serverID))
	msg := messaging.NewSingleTargetMessage(
		serverID,
		messaging.EventServiceTopic,
		s.newDispatcherRemoveRequest(s.localServerID.String()),
	)
	s.sendMessage(msg)
}

func (s *dispatcherSession) handleSignalEvent(event dispatcher.DispatcherEvent) {
	if s.connState.isRemoved() {
		return
	}
	from := *event.From
	switch event.GetType() {
	case commonEvent.TypeReadyEvent:
		s.handleReadyEvent(from, event.GetCommitTs())
	case commonEvent.TypeNotReusableEvent:
		if from == s.localServerID {
			log.Panic("should not happen: local event service should not send not reusable event")
		}
		s.requestMu.Lock()
		defer s.requestMu.Unlock()
		nextCandidate, accepted := s.connState.advanceRemoteProbeAfterNotReusable(from)
		if !accepted {
			return
		}
		if nextCandidate.IsEmpty() {
			s.progressStage("waiting_local_ready")
			return
		}
		s.progressStage("remote_probe", zap.Stringer("eventServiceID", nextCandidate))
		s.sendRegisterRequest(nextCandidate)
	default:
		log.Panic("should not happen: unknown signal event type", zap.Int("eventType", event.GetType()))
	}
}

// handleReadyEvent applies the ready decision produced by connState: clean up
// any stale registrations, then commit whichever target won the ready race.
func (s *dispatcherSession) handleReadyEvent(from node.ID, sourceResolvedTs uint64) {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	checkpointTs := s.target.GetCheckpointTs()
	catchUpTargetTs := max(checkpointTs, s.target.GetResolvedTs())
	// Before remote delivers data, the dispatcher still reports startTs.
	// Use the remote ready progress so a barely initialized local source
	// cannot immediately take over.
	if catchUpTargetTs <= s.target.GetStartTs() {
		catchUpTargetTs = max(catchUpTargetTs, s.connState.getRemoteReadyResolvedTs())
	}
	// connState decides whether this ready should be accepted and which stale
	// registrations must be cleaned up. Session supplies dispatcher progress
	// and applies the side effects.
	accepted := s.connState.acceptReady(
		from,
		s.localServerID,
		sourceResolvedTs,
		catchUpTargetTs,
	)
	for _, target := range accepted.cleanupTargets {
		s.removeFromLocked(target)
	}
	if accepted.commitTarget.IsEmpty() {
		return
	}
	if accepted.commitTarget == s.localServerID {
		s.handleAcceptedLocalReadyLocked(checkpointTs)
		return
	}
	s.handleAcceptedRemoteReadyLocked(accepted.commitTarget)
}

func (s *dispatcherSession) handleAcceptedLocalReadyLocked(resetTs uint64) {
	if s.readyCallback != nil {
		// This path is used during the initial add flow before the dispatcher is
		// committed. Local is still authoritative, so any speculative remote
		// registration must already be canceled above.
		readyCallback := s.readyCallback
		s.readyCallback = nil
		readyCallback()
		s.progressFinish("local_ready")
		return
	}
	log.Info("received ready signal from local event service, prepare to reset the dispatcher",
		zap.Stringer("changefeedID", s.target.GetChangefeedID()),
		zap.Stringer("dispatcherID", s.target.GetId()))
	s.progressStage("reset", zap.Stringer("eventServiceID", s.localServerID))
	s.doResetLocked(s.localServerID, resetTs)
	s.progressFinish("local_ready")
}

func (s *dispatcherSession) handleAcceptedRemoteReadyLocked(serverID node.ID) {
	if s.readyCallback != nil {
		log.Panic("ready callback should be nil when accepting remote ready",
			zap.Stringer("changefeedID", s.target.GetChangefeedID()),
			zap.Stringer("dispatcherID", s.target.GetId()),
			zap.Stringer("eventServiceID", serverID))
	}
	log.Info("received ready signal from remote event service, prepare to reset the dispatcher",
		zap.Stringer("changefeedID", s.target.GetChangefeedID()),
		zap.Stringer("dispatcherID", s.target.GetId()),
		zap.Stringer("eventServiceID", serverID))
	s.progressStage("reset", zap.Stringer("eventServiceID", serverID))
	s.doResetLocked(serverID, s.target.GetCheckpointTs())
	s.progressFinish("remote_ready")
}

// Dispatcher request builders.
func (s *dispatcherSession) newDispatcherRegisterRequest(serverID string, onlyReuse bool) *messaging.DispatcherRequest {
	startTs := s.target.GetStartTs()
	syncPointInterval := s.target.GetSyncPointInterval()
	return &messaging.DispatcherRequest{
		DispatcherRequest: &eventpb.DispatcherRequest{
			ChangefeedId: s.target.GetChangefeedID().ToPB(),
			DispatcherId: s.target.GetId().ToPB(),
			TableSpan:    s.target.GetTableSpan(),
			StartTs:      startTs,
			TargetTs:     s.target.GetTargetTs(),
			// ServerId is the id of the request sender.
			ServerId:                      serverID,
			ActionType:                    eventpb.ActionType_ACTION_TYPE_REGISTER,
			FilterConfig:                  s.target.GetFilterConfig(),
			EnableSyncPoint:               s.target.EnableSyncPoint(),
			SyncPointInterval:             uint64(syncPointInterval.Seconds()),
			SyncPointTs:                   syncpoint.CalculateStartSyncPointTs(startTs, syncPointInterval, s.target.GetSkipSyncpointAtStartTs()),
			OnlyReuse:                     onlyReuse,
			BdrMode:                       s.target.GetBDRMode(),
			Mode:                          s.target.GetMode(),
			Epoch:                         0,
			Integrity:                     s.target.GetIntegrityConfig(),
			OutputRawChangeEvent:          s.target.IsOutputRawChangeEvent(),
			TxnAtomicity:                  string(s.target.GetTxnAtomicity()),
			EnableIgnoreUpdateOnlyColumns: s.target.EnableIgnoreUpdateOnlyColumns(),
			LowLatencyMode:                s.target.IsLowLatencyMode(),
		},
	}
}

func (s *dispatcherSession) newDispatcherResetRequest(serverID string, resetTs uint64, epoch uint64) *messaging.DispatcherRequest {
	syncPointInterval := s.target.GetSyncPointInterval()

	// After reset during normal runtime, redundant syncpoints can be filtered at
	// the event collector side, so only the case that resetTs equals startTs
	// needs special handling.
	skipSyncpointSameAsResetTs := false
	if resetTs == s.target.GetStartTs() {
		skipSyncpointSameAsResetTs = s.target.GetSkipSyncpointAtStartTs()
	}
	return &messaging.DispatcherRequest{
		DispatcherRequest: &eventpb.DispatcherRequest{
			ChangefeedId: s.target.GetChangefeedID().ToPB(),
			DispatcherId: s.target.GetId().ToPB(),
			TableSpan:    s.target.GetTableSpan(),
			StartTs:      resetTs,
			TargetTs:     s.target.GetTargetTs(),
			// ServerId is the id of the request sender.
			ServerId:          serverID,
			ActionType:        eventpb.ActionType_ACTION_TYPE_RESET,
			FilterConfig:      s.target.GetFilterConfig(),
			EnableSyncPoint:   s.target.EnableSyncPoint(),
			SyncPointInterval: uint64(syncPointInterval.Seconds()),
			SyncPointTs:       syncpoint.CalculateStartSyncPointTs(resetTs, syncPointInterval, skipSyncpointSameAsResetTs),
			// OnlyReuse:         false,
			BdrMode:                       s.target.GetBDRMode(),
			Mode:                          s.target.GetMode(),
			Epoch:                         epoch,
			Integrity:                     s.target.GetIntegrityConfig(),
			OutputRawChangeEvent:          s.target.IsOutputRawChangeEvent(),
			TxnAtomicity:                  string(s.target.GetTxnAtomicity()),
			EnableIgnoreUpdateOnlyColumns: s.target.EnableIgnoreUpdateOnlyColumns(),
			LowLatencyMode:                s.target.IsLowLatencyMode(),
		},
	}
}

func (s *dispatcherSession) newDispatcherRemoveRequest(serverID string) *messaging.DispatcherRequest {
	return &messaging.DispatcherRequest{
		DispatcherRequest: &eventpb.DispatcherRequest{
			ChangefeedId: s.target.GetChangefeedID().ToPB(),
			DispatcherId: s.target.GetId().ToPB(),
			TableSpan:    s.target.GetTableSpan(),
			// ServerId is the id of the request sender.
			ServerId:   serverID,
			ActionType: eventpb.ActionType_ACTION_TYPE_REMOVE,
			Mode:       s.target.GetMode(),
		},
	}
}

// startRemoteProbing begins probing reusable remote event services one by one.
func (s *dispatcherSession) startRemoteProbing(nodes []string) {
	s.requestMu.Lock()
	defer s.requestMu.Unlock()
	candidate, ok := s.connState.beginRemoteProbing(nodes)
	if !ok {
		return
	}
	log.Info("set remote candidates",
		zap.Stringer("changefeedID", s.target.GetChangefeedID()),
		zap.Stringer("dispatcherID", s.target.GetId()),
		zap.Int64("tableID", s.target.GetTableSpan().TableID),
		zap.Strings("nodes", nodes))
	s.progressStage("remote_probe", zap.Stringer("eventServiceID", candidate), zap.Int("candidateCount", len(nodes)))
	s.sendRegisterRequest(candidate)
}

// Read-only session queries.
func (s *dispatcherSession) getEventServiceID() node.ID {
	return s.connState.getCurrentEventServiceID()
}

func (s *dispatcherSession) isReceivingDataEvent() bool {
	return s.connState.isReceivingDataEvent()
}
