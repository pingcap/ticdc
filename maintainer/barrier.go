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
	"slices"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/operator"
	"github.com/pingcap/ticdc/maintainer/span"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/routing"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

// Barrier manage the block events for the changefeed
// note: the dispatcher will guarantee the order of the block event.
// the block event processing logic:
// 1. dispatcher report an event to maintainer, like ddl, sync point
// 2. maintainer wait for all dispatchers reporting block event (all dispatchers must report the same event)
// 3. maintainer choose one dispatcher to write(tack an action) the event to downstream, (resend logic is needed)
// 4. maintainer wait for the selected dispatcher reporting event(write) done message (resend logic is needed)
// 5. maintainer send pass action to all other dispatchers. (resend logic is needed)
// 6. maintainer wait for all dispatchers reporting event(pass) done message
// 7. maintainer clear the event, and schedule block event? todo: what if we schedule first then wait for all dispatchers?
type Barrier struct {
	blockedEvents      *BlockedEventMap         // tracks all block events that still wait for dispatcher progress
	pendingEvents      *pendingScheduleEventMap // pending DDL events that require scheduling order
	spanController     *span.Controller
	operatorController *operator.Controller
	splitTableEnabled  bool
	// mode identifies which replication pipeline this barrier belongs to
	// (common.DefaultMode or common.RedoMode). Barrier state, resend messages,
	// and logs must stay in the same mode.
	mode int64

	// routeAdmin gates route-affecting DDLs before Barrier emits WRITE/PASS
	// actions. A nil value keeps Barrier on the normal non-route path.
	routeAdmin *routing.Admin

	// The table trigger waits for earlier scheduling ACKs before reporting a
	// removal. An older add arriving afterwards can only be an in-flight retry.
	addsAckedBefore uint64

	// lastSyncPointTs is the commitTs of the latest syncpoint whose writer dispatcher
	// reported it done, i.e. it has been written to the downstream. It is read by the
	// maintainer's checkpoint goroutine for metrics, so it must be atomic.
	lastSyncPointTs atomic.Uint64
}

// NewBarrier create a new barrier for the changefeed
func NewBarrier(spanController *span.Controller,
	operatorController *operator.Controller,
	splitTableEnabled bool,
	bootstrapRespMap map[node.ID]*heartbeatpb.MaintainerBootstrapResponse,
	mode int64,
	admin *routing.Admin,
) *Barrier {
	barrier := Barrier{
		blockedEvents:      NewBlockEventMap(),
		pendingEvents:      newPendingScheduleEventMap(),
		spanController:     spanController,
		operatorController: operatorController,
		splitTableEnabled:  splitTableEnabled,
		mode:               mode,
		routeAdmin:         admin,
	}
	barrier.handleBootstrapResponse(bootstrapRespMap)
	return &barrier
}

// HandleStatus handle the block status from dispatcher manager
func (b *Barrier) HandleStatus(from node.ID,
	request *heartbeatpb.BlockStatusRequest,
) []*messaging.TargetMessage {
	if request == nil || request.ChangefeedID == nil {
		log.Warn("ignore invalid block status request",
			zap.String("from", from.String()),
			zap.Int64("mode", b.mode))
		return nil
	}
	eventDispatcherIDsMap := make(map[*BarrierEvent][]*heartbeatpb.DispatcherID)
	actions := map[node.ID][]*heartbeatpb.DispatcherStatus{}
	var dispatcherStatus []*heartbeatpb.DispatcherStatus
	invalidStatusCount := 0
	for _, status := range request.BlockStatuses {
		if status == nil || status.ID == nil || status.State == nil || status.State.BlockTs == 0 ||
			(status.State.IsBlocked &&
				status.State.Stage != heartbeatpb.BlockStage_DONE &&
				status.State.BlockTables == nil) {
			invalidStatusCount++
			continue
		}
		// only receive block status from the replicating dispatcher
		dispatcherID := common.NewDispatcherIDFromPB(status.ID)
		task := b.spanController.GetTaskByID(dispatcherID)
		if task == nil {
			log.Info("Get block status from unexisted dispatcher, ignore it",
				zap.String("changefeed", request.ChangefeedID.GetName()),
				zap.String("dispatcherID", dispatcherID.String()),
				zap.Uint64("commitTs", status.State.BlockTs),
				zap.Int64("mode", b.mode))
			continue
		}
		ownerNodeID := task.GetNodeID()
		if ownerNodeID != from {
			log.Warn("ignore block status from non-owner dispatcher",
				zap.String("changefeed", request.ChangefeedID.GetName()),
				zap.String("dispatcherID", dispatcherID.String()),
				zap.String("ownerNodeID", ownerNodeID.String()),
				zap.String("fromNodeID", from.String()),
				zap.Uint64("commitTs", status.State.BlockTs),
				zap.Int64("mode", b.mode))
			continue
		}
		if dispatcherID != b.spanController.GetDDLDispatcherID() {
			if !b.spanController.IsReplicating(task) {
				log.Info("Get block status from unreplicating dispatcher, ignore it",
					zap.String("changefeed", request.ChangefeedID.GetName()),
					zap.String("dispatcherID", dispatcherID.String()),
					zap.Uint64("commitTs", status.State.BlockTs),
					zap.Int64("mode", b.mode))
				// A newly added dispatcher may report its first WAITING barrier before the add
				// operator moves it from scheduling to replicating. We still cannot admit that
				// status into barrier, but silently dropping it would leave dispatcher waiting
				// for the slow 5s resend timer. Return IgnoredBlockStatus so it keeps the live
				// WAITING state locally and schedules a fast retry instead.
				dispatcherStatus = append(dispatcherStatus, &heartbeatpb.DispatcherStatus{
					InfluencedDispatchers: &heartbeatpb.InfluencedDispatchers{
						InfluenceType: heartbeatpb.InfluenceType_Normal,
						DispatcherIDs: []*heartbeatpb.DispatcherID{status.ID},
					},
					IgnoredBlockStatus: &heartbeatpb.IgnoredBlockStatus{
						CommitTs:    status.State.BlockTs,
						IsSyncPoint: status.State.IsSyncPoint,
					},
				})
				continue
			}
		}

		// Only replicating non-DDL dispatchers can reach handleOneStatus.
		// handleOneStatus updates SpanReplication directly instead of going
		// through spanController.UpdateStatus, so admitting absent or scheduling
		// spans here would bypass nonReplicatingCheckpointTs maintenance.
		// Keep the filter above in sync with that invariant.
		//
		// deal with block status, and check whether need to return action.
		// we need to deal with the block status in order, otherwise scheduler may have problem
		// e.g. TODO（truncate + create table)
		event, action, targetID, needACK := b.handleOneStatus(request.ChangefeedID, status)
		if event == nil {
			// should not happen
			log.Error("handle block status failed, event is nil",
				zap.String("from", from.String()),
				zap.String("changefeed", request.ChangefeedID.GetName()),
				zap.String("detail", status.String()),
				zap.Uint64("commitTs", status.State.BlockTs),
				zap.Int64("mode", b.mode))
			continue
		}
		if needACK {
			eventDispatcherIDsMap[event] = append(eventDispatcherIDsMap[event], status.ID)
			if action != nil && targetID != "" {
				actions[targetID] = append(actions[targetID], action)
			}
		}
	}
	if invalidStatusCount > 0 {
		log.Warn("ignore invalid block statuses",
			zap.String("from", from.String()),
			zap.String("changefeed", request.ChangefeedID.GetName()),
			zap.Int("invalidStatusCount", invalidStatusCount),
			zap.Int64("mode", b.mode))
	}
	for event, dispatchers := range eventDispatcherIDsMap {
		dispatcherStatus = append(dispatcherStatus, &heartbeatpb.DispatcherStatus{
			InfluencedDispatchers: &heartbeatpb.InfluencedDispatchers{
				InfluenceType: heartbeatpb.InfluenceType_Normal,
				DispatcherIDs: dispatchers,
			},
			Ack: ackEvent(event.commitTs, event.isSyncPoint),
		})
	}
	dispatcherStatus = append(dispatcherStatus, actions[from]...)
	if len(dispatcherStatus) <= 0 {
		log.Warn("no dispatcher status to send",
			zap.String("from", from.String()),
			zap.String("changefeed", request.ChangefeedID.String()),
			zap.Int64("mode", b.mode))
	}

	// send ack or write action message to dispatcher
	msg := messaging.NewSingleTargetMessage(from,
		messaging.HeartbeatCollectorTopic,
		&heartbeatpb.HeartBeatResponse{
			ChangefeedID:       request.ChangefeedID,
			DispatcherStatuses: dispatcherStatus,
			Mode:               b.mode,
			MaintainerEpoch:    b.operatorController.MaintainerEpoch(),
		})
	msgs := []*messaging.TargetMessage{msg}

	for id, action := range actions {
		if id != from && len(action) != 0 {
			msg := messaging.NewSingleTargetMessage(id,
				messaging.HeartbeatCollectorTopic,
				&heartbeatpb.HeartBeatResponse{
					ChangefeedID:       request.ChangefeedID,
					DispatcherStatuses: action,
					Mode:               b.mode,
					MaintainerEpoch:    b.operatorController.MaintainerEpoch(),
				})
			msgs = append(msgs, msg)
		}
	}
	return msgs
}

// handleBootstrapResponse rebuild the block event from the bootstrap response
func (b *Barrier) handleBootstrapResponse(bootstrapRespMap map[node.ID]*heartbeatpb.MaintainerBootstrapResponse) {
	doneDispatchers := make(map[eventKey][]common.DispatcherID)
	for _, resp := range bootstrapRespMap {
		for _, span := range resp.Spans {
			if b.mode != span.Mode {
				continue
			}
			// we only care about the WAITING, WRITING and DONE stage
			if span.BlockState == nil || span.BlockState.Stage == heartbeatpb.BlockStage_NONE {
				continue
			}

			id := common.NewDispatcherIDFromPB(span.ID)
			if b.spanController.GetTaskByID(id) == nil {
				// As in HandleStatus, ignore retired dispatchers. A PASS for
				// their barrier would target the new owner of the table ID.
				continue
			}
			blockState := span.BlockState
			b.observeRemoval(id, blockState)
			key := getEventKey(blockState.BlockTs, blockState.IsSyncPoint)
			event := b.getOrInsertNewEvent(common.NewChangefeedIDFromPB(resp.ChangefeedID), id, key, blockState)
			switch blockState.Stage {
			case heartbeatpb.BlockStage_WAITING:
				// it's the dispatcher's responsibility to resend the block event
			case heartbeatpb.BlockStage_WRITING:
				// WRITING also covers PASS. If the table trigger participates,
				// only the trigger can write, so a table is already passing.
				event.selected.Store(true)
				id := common.NewDispatcherIDFromPB(span.ID)
				tables := blockState.BlockTables
				triggerWrites := tables != nil && (tables.InfluenceType == heartbeatpb.InfluenceType_DB ||
					tables.InfluenceType == heartbeatpb.InfluenceType_All || slices.Contains(tables.TableIDs, common.DDLSpanTableID))
				if triggerWrites && !b.spanController.IsDDLDispatcher(id) {
					event.writerDispatcherAdvanced = true
				} else {
					event.writerDispatcher = id
				}
			case heartbeatpb.BlockStage_DONE:
				// it's the maintainer's responsibility to resend the pass action
				event.selected.Store(true)
				event.writerDispatcherAdvanced = true
				doneDispatchers[key] = append(doneDispatchers[key], id)
			}
			event.markDispatcherEventDone(id)
		}
	}
	// Here we iter the block event, to check each whether each blockTable each the target state.
	//
	// Because the maintainer is restarted, some dispatcher may finish push forward the ddl state
	// For example, a rename table1 ddl, which block the NodeA's table trigger, and NodeB's table1,
	// and sink is mysql-class.
	// If NodeA offline when it just write the rename ddl, but not report to the maintainer.
	// Then the maintainer will be restarted, and due to the ddl is finished into mysql,
	// from ddl-ts, we can find the table trigger event dispatcher is reach the ddl's commit,
	// so it will not block by the ddl, and can continue to handle the following events.
	// While for the table1 in NodeB, it's still wait the pass action.
	// So we need to check the block event when the maintainer is restarted to help block event decide its state.
	b.blockedEvents.Range(func(key eventKey, barrierEvent *BarrierEvent) bool {
		if barrierEvent.selected.Load() {
			// Bootstrap responses can arrive in any order. Once any span is
			// WRITING/DONE, only DONE reports count toward completion; the
			// WAITING/WRITING coverage above only established readiness.
			clear(barrierEvent.reportedDispatchers)
			if barrierEvent.rangeChecker != nil {
				barrierEvent.rangeChecker.Reset()
			}
			for _, dispatcherID := range doneDispatchers[key] {
				barrierEvent.markDispatcherEventDone(dispatcherID)
			}
		}
		if barrierEvent.allDispatcherReported() {
			// it means the dispatchers involved in the block event are all in the cached resp, not restarted.
			// so we don't do special check for this event
			// just use usual logic to handle it
			// Besides, is the dispatchers are all reported waiting status, it means at least one dispatcher
			// is not get acked, so it must be resent by dispatcher later.
			return true
		}
		barrierEvent.checkBlockedDispatchers()
		return true
	})
}

// Resend resends the message to the dispatcher manger, the pass action is handle here
func (b *Barrier) Resend() []*messaging.TargetMessage {
	var msgs []*messaging.TargetMessage

	eventList := make([]*BarrierEvent, 0)
	b.blockedEvents.Range(func(key eventKey, barrierEvent *BarrierEvent) bool {
		eventList = append(eventList, barrierEvent)
		return true
	})
	if b.routeAdmin != nil {
		// blockedEvents is map-backed. Route replay must scan recovered events in
		// barrier event order before resend can emit WRITE/PASS actions. Syncpoint
		// is part of the barrier key only to disambiguate events with the same ts;
		// route precheck/apply still skips syncpoint events.
		sortBarrierEventsByKey(eventList)
	}
	for _, barrierEvent := range eventList {
		if !b.prepareEventForResend(barrierEvent) {
			continue
		}
		// todo: we can limit the number of messages to send in one round here
		msgs = append(msgs, barrierEvent.resend(b.mode)...)
	}

	for _, event := range eventList {
		if event != nil {
			// check the event is finished or not
			b.checkEventFinish(event)
		}
	}
	return msgs
}

func sortBarrierEventsByKey(eventList []*BarrierEvent) {
	slices.SortFunc(eventList, func(a, b *BarrierEvent) int {
		return compareEventKey(
			getEventKey(a.commitTs, a.isSyncPoint),
			getEventKey(b.commitTs, b.isSyncPoint),
		)
	})
}

func (b *Barrier) prepareEventForResend(event *BarrierEvent) bool {
	if b.routeAdmin == nil && !event.restorePending {
		return true
	}
	if !event.selected.Load() {
		// checkBlockedDispatchers may promote a recovered WAITING event when
		// one related dispatcher has already checkpointed past this DDL.
		event.checkBlockedDispatchers()
	}
	if !event.selected.Load() {
		return true
	}
	if event.restorePending {
		trigger := b.spanController.GetDDLDispatcher()
		if trigger == nil {
			return false
		}
		if event.commitTs < b.addsAckedBefore || forwardBarrierEvent(trigger, event) {
			// The trigger has a newer catalog. Replaying an old addition here
			// could resurrect a table removed by a later refresh.
			event.restorePending = false
		} else if !event.tableTriggerDispatcherRelated {
			// Wait for the trigger's own report, including its route changes.
			return false
		}
	}
	if !b.precheckRouteEvent(event) {
		return false
	}
	if !event.writerDispatcherAdvanced {
		return true
	}
	if !b.applyRouteEvent(event) {
		return false
	}
	return !event.restorePending || event.restoreMissingTables()
}

// ShouldBlockCheckpointTs returns ture if there is a block event need block the checkpoint ts forwarding
// currently, when the block event is a create table event, we should block the checkpoint ts forwarding
// because on the complete checkpointTs calculation should consider the new dispatcher.
func (b *Barrier) ShouldBlockCheckpointTs() bool {
	flag := false
	b.blockedEvents.RangeWithoutLock(func(key eventKey, barrierEvent *BarrierEvent) bool {
		if barrierEvent.hasNewTable {
			flag = true
			return false
		}
		return true
	})
	return flag
}

// GetMinBlockedCheckpointTsForNewTables returns the minimum checkpoint ts for the new tables
func (b *Barrier) GetMinBlockedCheckpointTsForNewTables(minCheckpointTs uint64) uint64 {
	b.blockedEvents.Range(func(key eventKey, barrierEvent *BarrierEvent) bool {
		if barrierEvent.hasNewTable && minCheckpointTs > barrierEvent.commitTs {
			minCheckpointTs = barrierEvent.commitTs
		}
		return true
	})
	return minCheckpointTs
}

func (b *Barrier) observeRemoval(id common.DispatcherID, state *heartbeatpb.State) {
	// A table dispatcher may reach the removal while the trigger still has
	// earlier adds in flight. Only the trigger's own report proves receipt.
	if state.IsBlocked && state.NeedDroppedTables != nil && b.spanController.IsDDLDispatcher(id) {
		b.addsAckedBefore = max(b.addsAckedBefore, state.BlockTs)
	}
}

func (b *Barrier) handleOneStatus(changefeedID *heartbeatpb.ChangefeedID, status *heartbeatpb.TableSpanBlockStatus) (*BarrierEvent, *heartbeatpb.DispatcherStatus, node.ID, bool) {
	if changefeedID == nil || status == nil || status.ID == nil || status.State == nil || status.State.BlockTs == 0 {
		return nil, nil, "", false
	}
	cfID := common.NewChangefeedIDFromPB(changefeedID)
	dispatcherID := common.NewDispatcherIDFromPB(status.ID)
	state := status.State
	if !state.IsBlocked && len(state.NeedAddedTables) > 0 && state.BlockTs < b.addsAckedBefore &&
		b.spanController.IsDDLDispatcher(dispatcherID) {
		// ACK without overwriting the trigger's current block state or scheduling again.
		return &BarrierEvent{commitTs: state.BlockTs, isSyncPoint: state.IsSyncPoint}, nil, "", true
	}
	b.observeRemoval(dispatcherID, state)

	// when a span send a block event, its checkpint must reached status.State.BlockTs - 1,
	// so here we forward the span's checkpoint ts to status.State.BlockTs - 1
	span := b.spanController.GetTaskByID(dispatcherID)
	if span != nil {
		span.UpdateStatus(&heartbeatpb.TableSpanStatus{
			ID:              status.ID,
			CheckpointTs:    status.State.BlockTs - 1,
			ComponentStatus: heartbeatpb.ComponentState_Working,
			Mode:            status.Mode,
		})
		span.UpdateBlockState(*status.State)
	}
	if status.State.Stage == heartbeatpb.BlockStage_DONE {
		return b.handleEventDone(cfID, dispatcherID, status), nil, "", true
	}
	return b.handleBlockState(cfID, dispatcherID, status)
}

func (b *Barrier) handleEventDone(changefeedID common.ChangeFeedID, dispatcherID common.DispatcherID, status *heartbeatpb.TableSpanBlockStatus) *BarrierEvent {
	key := getEventKey(status.State.BlockTs, status.State.IsSyncPoint)
	event, ok := b.blockedEvents.Get(key)
	if !ok {
		log.Debug("No block event found, ignore the event done message",
			zap.String("changefeed", changefeedID.Name()),
			zap.String("dispatcherID", dispatcherID.String()),
			zap.Uint64("commitTs", status.State.BlockTs),
			zap.Any("state", status.State),
			zap.Bool("isSyncPoint", status.State.IsSyncPoint),
			zap.Int64("mode", b.mode),
		)
		return nil
	}

	// there is a block event and the dispatcher write or pass action already
	// which means we have sent pass or write action to it
	// the writer already synced ddl to downstream
	if event.writerDispatcher == dispatcherID {
		// Do not consume writer DONE until this route transition is ready. A false
		// precheck may mean an earlier route event is still pending; real route
		// conflicts are reported through routeAdmin.
		if !b.precheckRouteEvent(event) {
			return event
		}
		if !b.applyRouteEvent(event) {
			return event
		}
		if event.needSchedule {
			// we need do schedule when writerDispatcherAdvanced
			// Otherwise, if we do schedule when just selected = true, then ask dispatcher execute ddl
			// when meeting truncate table,
			// there is possible that dml for the new table will arrive before truncate ddl executed.
			// that will lead to data loss
			scheduled := b.tryScheduleEvent(event)
			if !scheduled {
				// not scheduled yet, just return, wait for next resend
				return event
			}
		} else {
			// the pass action will be sent periodically in resend logic if not acked
			event.writerDispatcherAdvanced = true
			event.lastResendTime = time.Now().Add(-20 * time.Second)
		}
		if event.isSyncPoint {
			b.updateLastSyncPointTs(event.commitTs)
		}
	}

	// checkpoint ts is advanced, clear the map, so do not need to resend message anymore
	event.markDispatcherEventDone(dispatcherID)
	b.checkEventFinish(event)
	return event
}

func (b *Barrier) handleBlockState(changefeedID common.ChangeFeedID,
	dispatcherID common.DispatcherID,
	status *heartbeatpb.TableSpanBlockStatus,
) (*BarrierEvent, *heartbeatpb.DispatcherStatus, node.ID, bool) {
	blockState := status.State
	if blockState.IsBlocked {
		key := getEventKey(blockState.BlockTs, blockState.IsSyncPoint)
		// insert an event, or get the old one event check if the event is already tracked
		event := b.getOrInsertNewEvent(changefeedID, dispatcherID, key, blockState)
		if dispatcherID == b.spanController.GetDDLDispatcherID() {
			// A table dispatcher may create the BarrierEvent before the table
			// trigger dispatcher reports the same DDL. Route admissions are only
			// carried by the table trigger dispatcher, so refresh them here when
			// that authoritative status arrives.
			if len(event.routeAdmissions) == 0 && len(blockState.RouteTableAdmissions) > 0 {
				event.routeAdmissions = routeTableAdmissionsFromPB(blockState.RouteTableAdmissions)
			}
			log.Info("the block event is sent by ddl dispatcher",
				zap.String("changefeed", changefeedID.Name()),
				zap.String("dispatcherID", dispatcherID.String()),
				zap.Uint64("commitTs", blockState.BlockTs),
				zap.Int64("mode", b.mode))
		}
		if event.selected.Load() {
			// the event already in the selected state, ignore the block event just sent ack
			log.Debug("the block event already selected, ignore the block event",
				zap.String("changefeed", changefeedID.Name()),
				zap.String("dispatcherID", dispatcherID.String()),
				zap.Uint64("commitTs", blockState.BlockTs),
				zap.Int64("mode", b.mode),
			)
			// check whether the event can be finished.
			b.checkEventFinish(event)
			return event, nil, "", true
		}

		// For DB/All block events (including syncpoint), maintainer creates the range checker based on
		// spanController's current task snapshot when it receives the table trigger dispatcher's report
		// (see BarrierEvent.markDispatcherEventDone -> createRangeCheckerForTypeDB/All).
		//
		// If there are pending schedule-required events (e.g. TRUNCATE TABLE) that have finished writing
		// but not finished scheduling yet, this snapshot may miss newly added tables and lead to an
		// incomplete range checker, allowing the DB/All event to advance too early.
		//
		// To avoid this race, when the table trigger dispatcher reports a DB/All block event and there
		// are still pending schedule-required events, we intentionally do NOT ack or act on this report.
		// The table trigger dispatcher will resend the block status later, after scheduling is done.
		if dispatcherID == b.spanController.GetDDLDispatcherID() &&
			blockState.BlockTables != nil &&
			(blockState.BlockTables.InfluenceType != heartbeatpb.InfluenceType_Normal) {
			if pending := b.pendingEvents.Len(); pending > 0 {
				log.Debug("discard db/all block event from ddl dispatcher due to pending schedule events, wait next resend",
					zap.String("changefeed", changefeedID.Name()),
					zap.String("dispatcherID", dispatcherID.String()),
					zap.Uint64("commitTs", blockState.BlockTs),
					zap.Bool("isSyncPoint", blockState.IsSyncPoint),
					zap.Int("pendingScheduleEvents", pending),
					zap.Int64("mode", b.mode))
				return event, nil, "", false
			}
		}

		// The table trigger dispatcher is the authoritative source of route
		// admissions. Check them as soon as they arrive so conflicts can be
		// reported early; WRITE is still gated by allDispatcherReported below.
		if dispatcherID == b.spanController.GetDDLDispatcherID() {
			if !b.precheckRouteEvent(event) {
				return event, nil, "", false
			}
		}

		// the block event, and check whether we need to send write action
		event.markDispatcherEventDone(dispatcherID)
		if event.allDispatcherReported() {
			// Re-precheck when all dispatchers have reported. Between the DDL dispatcher's
			// first report and now, an earlier route transition may have been applied
			// (releasing the old owner), which can make this event pass a check it previously failed.
			if !b.precheckRouteEvent(event) {
				return event, nil, "", false
			}
		}
		status, targetID := event.checkEventAction(dispatcherID)
		if status != nil && event.needSchedule {
			// scheduling is only required for ddl that changes tables, enqueue the event
			b.pendingEvents.add(event)
		}
		return event, status, targetID, true
	}
	// Non-blocking metadata updates are reported by the table trigger dispatcher
	// after it has written the DDL downstream. Route admission precheck here is
	// a maintainer-side fence: on conflict, do not apply the route registry
	// transition and do not schedule newly added dispatchers.
	//
	// These events still need maintainer ACK for table scheduling and/or route
	// admission.
	// if ack failed, dispatcher will send a heartbeat again, so we do not need to care about resend message here
	//
	// Besides, we need to add the event into the blockedEvents map first, and then delete after finish scheduler
	// that make scheduleBlockEvent can calculate correctly.
	key := getEventKey(blockState.BlockTs, blockState.IsSyncPoint)
	event := b.getOrInsertNewEvent(changefeedID, dispatcherID, key, blockState)
	event.writerDispatcher = dispatcherID
	if !b.precheckRouteEvent(event) {
		b.blockedEvents.Delete(getEventKey(event.commitTs, event.isSyncPoint))
		return event, nil, "", false
	}
	if !b.applyRouteEvent(event) {
		b.blockedEvents.Delete(getEventKey(event.commitTs, event.isSyncPoint))
		return event, nil, "", false
	}
	if !event.needSchedule {
		b.blockedEvents.Delete(getEventKey(event.commitTs, event.isSyncPoint))
		return event, nil, "", true
	}
	// enqueue ddl that needs scheduling so the table trigger dispatcher can process in order
	// otherwise the barrier may receive the first status of "recover table t_a" before it sees the
	// "truncate table t_a" done status when intermediate messages are lost, and the recover ddl would
	// be scheduled before truncate finishes, re-adding the table before drop completes and risking data loss.
	b.pendingEvents.add(event)
	scheduled := b.tryScheduleEvent(event)
	if !scheduled {
		b.blockedEvents.Delete(getEventKey(event.commitTs, event.isSyncPoint))
		return event, nil, "", false
	}
	b.blockedEvents.Delete(getEventKey(event.commitTs, event.isSyncPoint))
	return event, nil, "", true
}

// updateLastSyncPointTs advances lastSyncPointTs to ts if ts is larger.
// The writer DONE status can be resent, so this must be idempotent and never move backwards.
func (b *Barrier) updateLastSyncPointTs(ts uint64) {
	for {
		old := b.lastSyncPointTs.Load()
		if ts <= old || b.lastSyncPointTs.CompareAndSwap(old, ts) {
			return
		}
	}
}

// GetLastSyncPointTs returns the commitTs of the latest syncpoint written to the downstream,
// or 0 if no syncpoint has been written since the barrier was created.
func (b *Barrier) GetLastSyncPointTs() uint64 {
	return b.lastSyncPointTs.Load()
}

// getOrInsertNewEvent get the block event from the map, if not found, create a new one
func (b *Barrier) getOrInsertNewEvent(changefeedID common.ChangeFeedID, dispatcherID common.DispatcherID,
	key eventKey, blockState *heartbeatpb.State,
) *BarrierEvent {
	event, ok := b.blockedEvents.Get(key)
	if !ok {
		event = NewBlockEvent(changefeedID, dispatcherID, b.spanController, b.operatorController, blockState, b.splitTableEnabled, b.mode)
		b.blockedEvents.Set(key, event)
	}
	if b.spanController.IsDDLDispatcher(dispatcherID) {
		event.tableTriggerDispatcherRelated = true
	}
	return event
}

// check whether the event is get all the done message from dispatchers
// if so, remove the event from blockedTs, not need to resend message anymore
func (b *Barrier) checkEventFinish(be *BarrierEvent) {
	if be.restorePending || !be.allDispatcherReported() {
		return
	}
	if be.selected.Load() {
		log.Info("all dispatchers reported event done, remove event",
			zap.String("changefeed", be.cfID.Name()),
			zap.Uint64("commitTs", be.commitTs),
			zap.Int64("mode", b.mode))
		// already selected a dispatcher to write, now all dispatchers reported the block event
		b.blockedEvents.Delete(getEventKey(be.commitTs, be.isSyncPoint))
	}
}

func (b *Barrier) tryScheduleEvent(event *BarrierEvent) bool {
	if !event.needSchedule {
		return true
	}
	log.Info("event trySchedule",
		zap.String("changefeed", event.cfID.Name()),
		zap.String("dispatcherID", event.writerDispatcher.String()),
		zap.Uint64("EventCommitTs", event.commitTs),
		zap.Int64("mode", b.mode))
	// pending queue ensures ddl with the same eventKey only schedules once and in order
	ready, candidate := b.pendingEvents.popIfHead(event)
	if !ready {
		if candidate == nil {
			log.Info("no candidate here, skip",
				zap.String("changefeed", event.cfID.Name()),
				zap.String("dispatcherID", event.writerDispatcher.String()),
				zap.Uint64("EventCommitTs", event.commitTs),
				zap.Bool("isSyncPoint", event.isSyncPoint),
				zap.Int64("mode", b.mode))
		} else {
			log.Info("event waits for a smaller commitTs before scheduling",
				zap.String("changefeed", event.cfID.Name()),
				zap.String("dispatcherID", event.writerDispatcher.String()),
				zap.Uint64("EventCommitTs", event.commitTs),
				zap.Bool("isSyncPoint", event.isSyncPoint),
				zap.Uint64("blockingEventCommitTs", candidate.commitTs),
				zap.Bool("blockingEventIsSyncPoint", candidate.isSyncPoint),
				zap.Int64("mode", b.mode))
		}
		return false
	}
	event.scheduleBlockEvent()
	event.writerDispatcherAdvanced = true
	event.lastResendTime = time.Now().Add(-20 * time.Second)
	return true
}

func (b *Barrier) precheckRouteEvent(event *BarrierEvent) bool {
	if b.routeAdmin == nil || event.isSyncPoint {
		return true
	}
	return b.routeAdmin.Precheck(event.commitTs, event.routeAdmissions)
}

func (b *Barrier) applyRouteEvent(event *BarrierEvent) bool {
	if b.routeAdmin == nil || event.isSyncPoint {
		return true
	}
	return b.routeAdmin.Apply(event.commitTs, event.routeAdmissions)
}

// ackEvent creates an ack event
func ackEvent(commitTs uint64, isSyncPoint bool) *heartbeatpb.ACK {
	return &heartbeatpb.ACK{
		CommitTs:    commitTs,
		IsSyncPoint: isSyncPoint,
	}
}
