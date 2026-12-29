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
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/operator"
	"github.com/pingcap/ticdc/maintainer/range_checker"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/maintainer/span"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/routing"
	"github.com/pingcap/ticdc/server/watcher"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

// fanoutPassResendQuietInterval throttles repeated DB/All pass resends after
// the first fanout pass is sent. Fanout actions touch many captures at once, so
// we first give recently received DONE statuses a short chance to converge
// before broadcasting another identical pass wave.
const fanoutPassResendQuietInterval = time.Second

// BarrierEvent is a barrier event that reported by dispatchers, note is a block multiple dispatchers
// all of these dispatchers should report the same event
type BarrierEvent struct {
	cfID               common.ChangeFeedID
	commitTs           uint64
	spanController     *span.Controller
	operatorController *operator.Controller
	nodeManager        *watcher.NodeManager
	selected           atomic.Bool
	hasNewTable        atomic.Bool
	// table trigger dispatcher reported the block event, we should use it as the writer
	tableTriggerDispatcherRelated bool
	writerDispatcher              common.DispatcherID
	writerDispatcherAdvanced      bool

	blockedDispatchers *heartbeatpb.InfluencedTables
	// Before the trigger reports, each catalog participant knows only its
	// own table. Keep the union for PASS recovery if the trigger has advanced.
	participantTables map[int64]struct{}
	dropDispatchers   *heartbeatpb.InfluencedTables
	newTables         []*heartbeatpb.Table
	routeAdmissions   []routing.Admission
	schemaIDChange    []*heartbeatpb.SchemaIDChange
	isSyncPoint       bool
	needSchedule      bool
	// mode is inherited from the owning Barrier and keeps this event's
	// scheduling, resend messages, and logs within the same replication pipeline
	// (common.DefaultMode or common.RedoMode).
	mode int64
	// if the split table is enable for this changefeed, if not we can use tableID to check coverage
	dynamicSplitEnabled bool

	// Used to record reported dispatchers and has two main functions:
	// 1. To facilitate subsequent verification of the dispatcher's existence (refer allDispatcherReported())
	// 2. When BlockTables.InfluenceType is not Normal, we should store reported dispatchers first
	//    and wait get the reported from table trigger event dispatcher(all/db type must have table trigger event dispatcher)
	//    then create the rangeChecker and update the reported dispatchers.
	//    Why we need to wait table trigger event dispatcher?
	//    because we need to consider the add/drop tables in the other ddls.
	//    so only we use table trigger to create rangeChecker can ensure the coverage is correct.
	reportedDispatchers map[common.DispatcherID]struct{}
	// rangeChecker is used to check if all the dispatchers reported the block events
	rangeChecker   range_checker.RangeChecker
	lastResendTime time.Time
	// lastStatusReceivedTime is refreshed after the event enters selected state.
	// It lets resend distinguish "still receiving fresh DONE progress" from
	// "stalled, must rebroadcast pass/write again".
	lastStatusReceivedTime time.Time
	// passActionSent tracks whether resend has already emitted at least one pass
	// action for the selected stage. The quiet interval only applies after that
	// first fanout pass exists.
	passActionSent bool

	lastWarningLogTime time.Time
}

func NewBlockEvent(cfID common.ChangeFeedID,
	dispatcherID common.DispatcherID,
	spanController *span.Controller,
	operatorController *operator.Controller,
	status *heartbeatpb.State,
	dynamicSplitEnabled bool,
	mode int64,
) *BarrierEvent {
	event := &BarrierEvent{
		cfID:               cfID,
		commitTs:           status.BlockTs,
		spanController:     spanController,
		operatorController: operatorController,
		nodeManager:        appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName),
		selected:           atomic.Bool{},
		isSyncPoint:        status.IsSyncPoint,
		mode:               mode,
		// if the split table is enable for this changefeed, if not we can use tableID to check coverage
		dynamicSplitEnabled: dynamicSplitEnabled,
		reportedDispatchers: make(map[common.DispatcherID]struct{}),
		lastResendTime:      time.Time{},

		lastStatusReceivedTime: time.Now(),
		lastWarningLogTime:     time.Now(),
	}
	// A table reporting [trigger, self] cannot tell us whether other tables
	// participate. Even a two-party DDL must wait for the trigger's scope.
	if tables := status.BlockTables; !spanController.IsDDLDispatcher(dispatcherID) &&
		tables.GetInfluenceType() == heartbeatpb.InfluenceType_Normal &&
		len(tables.TableIDs) == 2 && tables.TableIDs[0] == common.DDLSpanTableID {
		event.participantTables = make(map[int64]struct{})
		event.blockedDispatchers = &heartbeatpb.InfluencedTables{InfluenceType: heartbeatpb.InfluenceType_Normal}
		event.addParticipantTables(tables)
		// Until the trigger reports, the schedule may include additions.
		event.hasNewTable.Store(true)
	} else {
		event.setSchedule(status)
	}

	log.Info("new block event is created",
		zap.String("changefeedID", cfID.Name()),
		zap.String("dispatcherID", dispatcherID.String()),
		zap.Uint64("blockTs", event.commitTs),
		zap.Bool("syncPoint", event.isSyncPoint),
		zap.Bool("needSchedule", event.needSchedule),
		zap.Int64("mode", event.mode),
		zap.String("blockedType", status.BlockTables.GetInfluenceType().String()),
		zap.Int("blockedTableCount", len(status.BlockTables.GetTableIDs())),
		zap.Int64("blockedSchemaID", status.BlockTables.GetSchemaID()),
		zap.String("dropType", status.NeedDroppedTables.GetInfluenceType().String()),
		zap.Int("dropTableCount", len(status.NeedDroppedTables.GetTableIDs())),
		zap.Int64("dropSchemaID", status.NeedDroppedTables.GetSchemaID()),
		zap.Int("addTableCount", len(status.NeedAddedTables)),
		zap.Int("schemaChangeCount", len(status.UpdatedSchemas)),
		zap.Int("routeAdmissionCount", len(status.RouteTableAdmissions)),
	)
	return event
}

// setSchedule installs the full schedule before counting earlier reports.
func (be *BarrierEvent) setSchedule(status *heartbeatpb.State) {
	be.participantTables = nil
	be.blockedDispatchers = status.BlockTables
	be.dropDispatchers = status.NeedDroppedTables
	be.newTables = status.NeedAddedTables
	be.hasNewTable.Store(len(status.NeedAddedTables) > 0)
	be.schemaIDChange = status.UpdatedSchemas
	be.routeAdmissions = routeTableAdmissionsFromPB(status.RouteTableAdmissions)
	be.needSchedule = needSchedule(status)
	if be.blockedDispatchers.GetInfluenceType() == heartbeatpb.InfluenceType_Normal {
		be.createRangeCheckerForTypeNormal()
		be.addDispatchersToRangeChecker()
	}
}

func (be *BarrierEvent) addParticipantTables(tables *heartbeatpb.InfluencedTables) {
	for _, id := range tables.GetTableIDs() {
		if _, seen := be.participantTables[id]; seen {
			continue
		}
		be.participantTables[id] = struct{}{}
		be.blockedDispatchers.TableIDs = append(be.blockedDispatchers.TableIDs, id)
		// Build coverage once the trigger reports or recovery proves completion.
		be.rangeChecker = nil
	}
}

func (be *BarrierEvent) createRangeCheckerForTypeNormal() {
	if be.dynamicSplitEnabled {
		be.rangeChecker = range_checker.NewTableSpanRangeChecker(be.spanController.GetkeyspaceID(), be.blockedDispatchers.TableIDs)
	} else {
		be.rangeChecker = range_checker.NewTableCountChecker(be.blockedDispatchers.TableIDs)
	}
}

func routeTableAdmissionsFromPB(admissions []*heartbeatpb.RouteTableAdmission) []routing.Admission {
	if len(admissions) == 0 {
		return nil
	}
	result := make([]routing.Admission, 0, len(admissions))
	for _, item := range admissions {
		if item == nil {
			continue
		}
		switch item.Action {
		case heartbeatpb.RouteTableAdmissionAction_ADMIT:
			result = append(result, routing.Admission{
				Action: routing.Admit,
				Binding: routing.NewRouteBinding(
					item.SourceSchemaName,
					item.SourceTableName,
					item.TargetSchemaName,
					item.TargetTableName,
				),
			})
		case heartbeatpb.RouteTableAdmissionAction_RELEASE:
			result = append(result, routing.Admission{
				Action: routing.Release,
				Source: routing.TableKey{
					Schema: item.SourceSchemaName,
					Table:  item.SourceTableName,
				},
			})
		case heartbeatpb.RouteTableAdmissionAction_RELEASE_SCHEMA:
			result = append(result, routing.Admission{
				Action: routing.ReleaseSchema,
				Source: routing.TableKey{Schema: item.SourceSchemaName},
			})
		default:
		}
	}
	return result
}

func needSchedule(state *heartbeatpb.State) bool {
	if state.NeedDroppedTables != nil {
		return true
	}
	if len(state.NeedAddedTables) > 0 {
		return true
	}
	if len(state.UpdatedSchemas) > 0 {
		return true
	}
	return false
}

func (be *BarrierEvent) createRangeCheckerForTypeAll() {
	reps := be.spanController.GetAllTasks()
	tbls := make([]int64, 0, len(reps))
	for _, rep := range reps {
		tbls = append(tbls, rep.Span.TableID)
	}
	if be.dynamicSplitEnabled {
		be.rangeChecker = range_checker.NewTableSpanRangeChecker(be.spanController.GetkeyspaceID(), tbls)
	} else {
		be.rangeChecker = range_checker.NewTableCountChecker(tbls)
	}
	log.Info("create range checker for block event", zap.Any("influcenceType", be.blockedDispatchers.InfluenceType), zap.Any("commitTs", be.commitTs), zap.Int64("mode", be.mode))
}

func (be *BarrierEvent) createRangeCheckerForTypeDB() {
	reps := be.spanController.GetTasksBySchemaID(be.blockedDispatchers.SchemaID)
	tbls := make([]int64, 0, len(reps))
	for _, rep := range reps {
		tbls = append(tbls, rep.Span.TableID)
	}

	tbls = append(tbls, common.DDLSpanTableID)
	if be.dynamicSplitEnabled {
		be.rangeChecker = range_checker.NewTableSpanRangeChecker(be.spanController.GetkeyspaceID(), tbls)
	} else {
		be.rangeChecker = range_checker.NewTableCountChecker(tbls)
	}
	log.Info("create range checker for block event", zap.Any("influcenceType", be.blockedDispatchers.InfluenceType), zap.Any("commitTs", be.commitTs), zap.Int64("mode", be.mode))
}

func (be *BarrierEvent) checkEventAction(dispatcherID common.DispatcherID) (*heartbeatpb.DispatcherStatus, node.ID) {
	if !be.allDispatcherReported() {
		return nil, ""
	}
	return be.onAllDispatcherReportedBlockEvent(dispatcherID)
}

// onAllDispatcherReportedBlockEvent is called when all dispatcher reported the block event
// it will select a dispatcher as the writer, reset the range checker ,and move the event to the selected state
// returns the dispatcher status to the dispatcher manager
func (be *BarrierEvent) onAllDispatcherReportedBlockEvent(dispatcherID common.DispatcherID) (*heartbeatpb.DispatcherStatus, node.ID) {
	var dispatcher common.DispatcherID
	switch be.blockedDispatchers.InfluenceType {
	case heartbeatpb.InfluenceType_DB, heartbeatpb.InfluenceType_All:
		// for all and db type, we always use the table trigger event dispatcher as the writer
		log.Info("use table trigger event as the writer dispatcher",
			zap.String("changefeed", be.cfID.Name()),
			zap.String("dispatcherID", be.spanController.GetDDLDispatcherID().String()),
			zap.Uint64("commitTs", be.commitTs),
			zap.Int64("mode", be.mode))
		dispatcher = be.spanController.GetDDLDispatcherID()
	default:
		selected := dispatcherID.ToPB()
		if be.tableTriggerDispatcherRelated {
			// select the last one as the writer
			// or the table trigger event dispatcher if it's one of the blocked dispatcher
			selected = be.spanController.GetDDLDispatcherID().ToPB()
			log.Info("use table trigger event as the writer dispatcher",
				zap.String("changefeed", be.cfID.Name()),
				zap.String("dispatcherID", selected.String()),
				zap.Uint64("commitTs", be.commitTs),
				zap.Int64("mode", be.mode))
		}
		dispatcher = common.NewDispatcherIDFromPB(selected)
	}

	// Once the event enters selected state, we start a new reporting phase that
	// tracks completion after write/pass rather than the initial WAITING
	// coverage. Reset both structures so DONE reports are measured from scratch.
	be.rangeChecker.Reset()
	be.reportedDispatchers = make(map[common.DispatcherID]struct{})

	be.selected.Store(true)
	be.writerDispatcher = dispatcher
	be.lastResendTime = time.Now()
	be.passActionSent = false
	log.Info("all dispatcher reported heartbeat, schedule it, and select one to write",
		zap.String("changefeed", be.cfID.Name()),
		zap.String("dispatcherID", be.writerDispatcher.String()),
		zap.Uint64("commitTs", be.commitTs),
		zap.String("barrierType", be.blockedDispatchers.InfluenceType.String()),
		zap.Int64("mode", be.mode))
	stm := be.spanController.GetTaskByID(be.writerDispatcher)
	return &heartbeatpb.DispatcherStatus{
		InfluencedDispatchers: &heartbeatpb.InfluencedDispatchers{
			InfluenceType: heartbeatpb.InfluenceType_Normal,
			DispatcherIDs: []*heartbeatpb.DispatcherID{be.writerDispatcher.ToPB()},
		},
		Action: be.action(heartbeatpb.Action_Write),
	}, stm.GetNodeID()
}

func (be *BarrierEvent) scheduleBlockEvent() {
	log.Info("schedule block event", zap.Uint64("commitTs", be.commitTs), zap.Int64("mode", be.mode))
	// dispatcher notify us to drop some tables, by dispatcher ID or schema ID
	if be.dropDispatchers != nil {
		switch be.dropDispatchers.InfluenceType {
		case heartbeatpb.InfluenceType_DB:
			be.operatorController.RemoveTasksBySchemaID(be.dropDispatchers.SchemaID)
			log.Info("remove table",
				zap.String("changefeed", be.cfID.Name()),
				zap.Uint64("commitTs", be.commitTs),
				zap.Int64("schema", be.dropDispatchers.SchemaID),
				zap.Int64("mode", be.mode))
		case heartbeatpb.InfluenceType_Normal:
			be.operatorController.RemoveTasksByTableIDs(be.dropDispatchers.TableIDs...)
			log.Info("remove table",
				zap.String("changefeed", be.cfID.Name()),
				zap.Uint64("commitTs", be.commitTs),
				zap.Int64s("table", be.dropDispatchers.TableIDs),
				zap.Int64("mode", be.mode))
		case heartbeatpb.InfluenceType_All:
			log.Panic("invalid influence type meet drop dispatchers",
				zap.Any("blockedDispatchers", be.blockedDispatchers),
				zap.Any("changefeed", be.cfID.Name()),
				zap.Any("commitTs", be.commitTs),
				zap.Int64("mode", be.mode),
			)
		}
	}
	for _, add := range be.newTables {
		log.Info("add new table",
			zap.Uint64("commitTs", be.commitTs),
			zap.String("changefeed", be.cfID.Name()),
			zap.Int64("schema", add.SchemaID),
			zap.Int64("table", add.TableID),
			zap.Int64("mode", be.mode))
		be.spanController.AddNewTable(commonEvent.Table{
			SchemaID:  add.SchemaID,
			TableID:   add.TableID,
			Splitable: add.Splitable,
			Restored:  add.Restored,
		}, be.commitTs)
	}

	for _, change := range be.schemaIDChange {
		log.Info("update schemaID for table",
			zap.String("changefeed", be.cfID.Name()),
			zap.Uint64("commitTs", be.commitTs),
			zap.Int64("newSchema", change.OldSchemaID),
			zap.Int64("oldSchema", change.NewSchemaID),
			zap.Int64("table", change.TableID),
			zap.Int64("mode", be.mode))
		be.spanController.UpdateSchemaID(change.TableID, change.NewSchemaID)
	}
}

func (be *BarrierEvent) markTableDone(tableID int64) {
	be.rangeChecker.AddSubRange(tableID, nil, nil)
}

func (be *BarrierEvent) markStatusReceived() {
	be.lastStatusReceivedTime = time.Now()
}

func (be *BarrierEvent) addDispatchersToRangeChecker() {
	for dispatcher := range be.reportedDispatchers {
		replicaSpan := be.spanController.GetTaskByID(dispatcher)
		if replicaSpan == nil {
			log.Info("dispatcher not found, ignore",
				zap.String("changefeed", be.cfID.Name()),
				zap.String("dispatcherID", dispatcher.String()),
				zap.Int64("mode", be.mode))
			continue
		}
		be.rangeChecker.AddSubRange(replicaSpan.Span.TableID, replicaSpan.Span.StartKey, replicaSpan.Span.EndKey)
	}
}

func (be *BarrierEvent) markDispatcherEventDone(dispatcherID common.DispatcherID) {
	if be.selected.Load() {
		// After selection, every accepted status means the chosen write/pass path
		// is still making progress, so quiet fanout resend for a short interval.
		be.markStatusReceived()
	}
	replicaSpan := be.spanController.GetTaskByID(dispatcherID)
	if replicaSpan == nil {
		log.Warn("dispatcher not found, ignore",
			zap.String("changefeed", be.cfID.Name()),
			zap.String("dispatcherID", dispatcherID.String()),
			zap.Int64("mode", be.mode))
		return
	}

	be.reportedDispatchers[dispatcherID] = struct{}{}
	if be.rangeChecker == nil && be.participantTables != nil {
		return
	}
	if be.rangeChecker == nil {
		// rangeChecker is not created
		if be.spanController.IsDDLDispatcher(dispatcherID) {
			// create rangeChecker
			switch be.blockedDispatchers.InfluenceType {
			case heartbeatpb.InfluenceType_Normal:
				log.Panic("influence type should not be normal when range checker is nil", zap.Int64("mode", be.mode))
			case heartbeatpb.InfluenceType_DB:
				// create range checker first
				be.createRangeCheckerForTypeDB()
				be.addDispatchersToRangeChecker()
			case heartbeatpb.InfluenceType_All:
				// create range checker first
				be.createRangeCheckerForTypeAll()
				be.addDispatchersToRangeChecker()
			}
		}
	} else {
		be.rangeChecker.AddSubRange(replicaSpan.Span.TableID, replicaSpan.Span.StartKey, replicaSpan.Span.EndKey)
	}
}

func (be *BarrierEvent) allDispatcherReported() bool {
	if be.rangeChecker == nil {
		return false
	}

	if !be.rangeChecker.IsFullyCovered() {
		return false
	}

	needDoubleCheck := false

	// we need to double check whether there are some unexisted dispatcherID in reported Dispatchers
	// There is a example to show the necessary for the double check
	// 1. Table A was first split into dispatchers A, B, C, and D.
	//    A received the DDL (ts=10) first and reported it to the maintainer.
	// 2. At this point, table A underwent some merge and split operations,
	//    becoming dispatchers E, F, G, and H, which continued to synchronize.
	// 3. Meanwhile, dispatchers E, F, and G also received the DDL and reported it to the maintainer.
	//    The spans of A, E, F, and G met the spanChecker, causing the DDL to begin execution.
	// 4. However, H had not yet received the corresponding DDL and was still executing the preceding DML.
	//    Because the DDL was executed before the DML, the DML execution failed.
	// 5. Therefore, when checking the reported status, we need to check for expired dispatchers
	//    to avoid this situation.
	ddlDispatcherExist := true
	for dispatcherID := range be.reportedDispatchers {
		task := be.spanController.GetTaskByID(dispatcherID)
		if task == nil {
			log.Info("unexisted dispatcher, remove it from barrier event",
				zap.String("changefeed", be.cfID.Name()),
				zap.String("dispatcherID", dispatcherID.String()),
				zap.Uint64("commitTs", be.commitTs),
				zap.Int64("mode", be.mode),
			)
			needDoubleCheck = true
			delete(be.reportedDispatchers, dispatcherID)
			if be.spanController.IsDDLDispatcher(dispatcherID) {
				ddlDispatcherExist = false
			}
		} else if !be.spanController.IsDDLDispatcher(dispatcherID) && !be.spanController.IsReplicating(task) { // TODO:fix ddlReplicating status
			log.Info("unreplicating dispatcher, remove it from barrier event",
				zap.String("changefeed", be.cfID.Name()),
				zap.String("dispatcherID", dispatcherID.String()),
				zap.Uint64("commitTs", be.commitTs),
				zap.Int64("mode", be.mode),
			)
			needDoubleCheck = true
			delete(be.reportedDispatchers, dispatcherID)
		}
	}

	if needDoubleCheck {
		be.rangeChecker.Reset()

		if ddlDispatcherExist {
			switch be.blockedDispatchers.InfluenceType {
			case heartbeatpb.InfluenceType_Normal:
				be.createRangeCheckerForTypeNormal()
			case heartbeatpb.InfluenceType_DB:
				be.createRangeCheckerForTypeDB()
			case heartbeatpb.InfluenceType_All:
				be.createRangeCheckerForTypeAll()
			}

			be.addDispatchersToRangeChecker()

			return be.rangeChecker.IsFullyCovered()
		} else {
			return false
		}
	}

	return true
}

// send pass action to the related dispatchers, if find the related dispatchers are all removed, mark rangeCheck done
// else return pass action messages
func (be *BarrierEvent) sendPassAction(mode int64) []*messaging.TargetMessage {
	if be.blockedDispatchers == nil {
		return []*messaging.TargetMessage{}
	}
	msgMap := make(map[node.ID]*messaging.TargetMessage)
	switch be.blockedDispatchers.InfluenceType {
	case heartbeatpb.InfluenceType_DB:
		spans := be.spanController.GetTasksBySchemaID(be.blockedDispatchers.SchemaID)
		if len(spans) == 0 {
			// means tables are removed, mark the event done
			be.rangeChecker.MarkCovered()
			return nil
		} else {
			// DB barriers also include the table trigger dispatcher, even when
			// recovery established completion without selecting a writer.
			writerDispatcherTask := be.spanController.GetTaskByID(be.spanController.GetDDLDispatcherID())
			if writerDispatcherTask != nil {
				spans = append(spans, writerDispatcherTask)
			}

			for _, stm := range spans {
				nodeID := stm.GetNodeID()
				if nodeID == "" {
					continue
				}
				_, ok := msgMap[nodeID]
				if !ok {
					msgMap[nodeID] = be.newPassActionMessage(nodeID, mode)
				}
			}
		}
	case heartbeatpb.InfluenceType_All:
		// all type will not have drop-type ddl.
		for _, n := range getAllNodes(be.nodeManager) {
			msgMap[n] = be.newPassActionMessage(n, mode)
		}
	case heartbeatpb.InfluenceType_Normal:
		for _, tableID := range be.blockedDispatchers.TableIDs {
			spans := be.spanController.GetTasksByTableID(tableID)
			if len(spans) == 0 {
				be.markTableDone(tableID)
			} else {
				for _, stm := range spans {
					nodeID := stm.GetNodeID()
					dispatcherID := stm.ID
					msg, ok := msgMap[nodeID]
					if !ok {
						msg = be.newPassActionMessage(nodeID, mode)
						msgMap[nodeID] = msg
					}
					influencedDispatchers := msg.Message[0].(*heartbeatpb.HeartBeatResponse).DispatcherStatuses[0].InfluencedDispatchers
					influencedDispatchers.DispatcherIDs = append(influencedDispatchers.DispatcherIDs, dispatcherID.ToPB())
				}
			}
		}
	}
	msgs := make([]*messaging.TargetMessage, 0, len(msgMap))
	for _, msg := range msgMap {
		msgs = append(msgs, msg)
	}
	return msgs
}

func (be *BarrierEvent) recoverFromDDLCompletion(replication *replica.SpanReplication) bool {
	if be.isSyncPoint || replication == nil || !forwardBarrierEvent(replication, be) {
		return false
	}
	if !be.selected.Load() {
		// WAITING coverage proves readiness to write, not completion of PASS.
		// Rebuild completion coverage so surviving WAITING dispatchers cannot
		// make checkEventFinish remove the barrier before they receive PASS.
		clear(be.reportedDispatchers)
		if be.rangeChecker != nil {
			be.rangeChecker.Reset()
		}
	}
	if be.rangeChecker == nil {
		if be.participantTables != nil {
			be.createRangeCheckerForTypeNormal()
		} else if be.blockedDispatchers.InfluenceType == heartbeatpb.InfluenceType_DB {
			be.createRangeCheckerForTypeDB()
		} else {
			be.createRangeCheckerForTypeAll()
		}
		// A selected event may already have bootstrap DONE reports even if
		// the table trigger dispatcher was absent from the responses.
		be.addDispatchersToRangeChecker()
	}
	be.selected.Store(true)
	be.writerDispatcherAdvanced = true
	be.markDispatcherEventDone(replication.ID)
	return true
}

// check all related blocked dispatchers progress, to forward the progress of some block event,
// to avoid the corner case that some dispatcher has forward checkpointTs.
// See forwardBarrierEvent for the exact forwarding rules.
//
// For example, there are two nodes A and B, and there are two dispatchers A1 and B1, maintainer is also running on A.
// One ddl event E need the evolve of A1 and B1, and A1 finish flushing the event E downstream.
// While before A1 report the checkpointTs, node A crash.
// Then maintainer transfer to node B, and B1 report the block event.
// And new A1 will be created as startTs = E.commitTs, because the ddl_ts in sink is E.commitTs.
// while in HandleBootstrapResponse, the replication checkpointTs of A1 is still smaller than E.commitTs.(not finish reporting new checkpointTs of A1)
// so we will still have a block event, waiting for the report of A1.
//
// So we add this check in resend, to provide a safety check for ddl event, avoid a block event is always blocked.
func (be *BarrierEvent) checkBlockedDispatchers() {
	// DB/All barriers always include the table trigger dispatcher, whose schema
	// ID is not part of the affected database. Its recovered checkpoint restores
	// the range checker when only a surviving table reported WAITING.
	if !be.isSyncPoint && be.blockedDispatchers.InfluenceType != heartbeatpb.InfluenceType_Normal {
		ddl := be.spanController.GetTaskByID(be.spanController.GetDDLDispatcherID())
		if be.recoverFromDDLCompletion(ddl) {
			return
		}
	}
	switch be.blockedDispatchers.InfluenceType {
	case heartbeatpb.InfluenceType_Normal:
		for _, tableId := range be.blockedDispatchers.TableIDs {
			replications := be.spanController.GetTasksByTableID(tableId)
			for _, replication := range replications {
				if be.recoverFromDDLCompletion(replication) {
					return
				}
				if forwardBarrierEvent(replication, be) {
					// one related table has forward checkpointTs, means the block event can be advanced
					be.selected.Store(true)
					be.writerDispatcherAdvanced = true
					log.Info("one related dispatcher has forward checkpointTs, means the block event can be advanced",
						zap.String("changefeed", be.cfID.Name()),
						zap.Uint64("commitTs", be.commitTs),
						zap.Int64("tableId", tableId),
						zap.Uint64("checkpointTs", replication.GetStatus().CheckpointTs),
						zap.String("dispatcherID", replication.ID.String()),
						zap.Int64("mode", be.mode),
					)
					return
				}
			}
		}
	case heartbeatpb.InfluenceType_DB:
		schemaID := be.blockedDispatchers.SchemaID
		replications := be.spanController.GetTasksBySchemaID(schemaID)
		for _, replication := range replications {
			if be.recoverFromDDLCompletion(replication) {
				return
			}
			if forwardBarrierEvent(replication, be) {
				// One related dispatcher has moved past the barrier, so the block event can advance.
				be.selected.Store(true)
				be.writerDispatcherAdvanced = true
				log.Info("one related dispatcher has forward checkpointTs, means the block event can be advanced",
					zap.String("changefeed", be.cfID.Name()),
					zap.Uint64("commitTs", be.commitTs),
					zap.Int64("schemaID", schemaID),
					zap.Uint64("checkpointTs", replication.GetStatus().CheckpointTs),
					zap.String("dispatcherID", replication.ID.String()),
					zap.Int64("mode", be.mode),
				)
				return
			}
		}
	case heartbeatpb.InfluenceType_All:
		replications := be.spanController.GetAllTasks()
		for _, replication := range replications {
			if be.recoverFromDDLCompletion(replication) {
				return
			}
			if forwardBarrierEvent(replication, be) {
				// One related dispatcher has moved past the barrier, so the block event can advance.
				be.selected.Store(true)
				be.writerDispatcherAdvanced = true
				log.Info("one related dispatcher has forward checkpointTs, means the block event can be advanced",
					zap.String("changefeed", be.cfID.Name()),
					zap.Uint64("commitTs", be.commitTs),
					zap.Uint64("checkpointTs", replication.GetStatus().CheckpointTs),
					zap.String("dispatcherID", replication.ID.String()),
					zap.Int64("mode", be.mode),
				)
				return
			}
		}
	}
}

// forwardBarrierEvent returns true if `replication` is known to have passed `event`.
//
// A working dispatcher's checkpoint at a DDL timestamp includes that DDL. In
// MySQL recovery, an unfinished DDL at T restarts at T-1, while a completed DDL
// restarts at T. An unfinished syncpoint may restart at T as well, so equality
// must never establish syncpoint completion. Initializing dispatchers only have
// a requested start position and cannot establish completion through equality.
func forwardBarrierEvent(replication *replica.SpanReplication, event *BarrierEvent) bool {
	status := replication.GetStatus()
	if status.CheckpointTs > event.commitTs {
		return true
	}
	if !event.isSyncPoint && status.ComponentStatus == heartbeatpb.ComponentState_Working &&
		status.CheckpointTs == event.commitTs {
		return true
	}

	blockState := replication.GetBlockState()
	if blockState != nil {
		if blockState.BlockTs > event.commitTs {
			return true
		} else if blockState.BlockTs == event.commitTs {
			// If the replication is already blocked by a syncpoint at the same ts, it must have
			// processed the DDL barrier at that ts already (barrier events are ordered by (commitTs, isSyncPoint)).
			if blockState.IsSyncPoint && !event.isSyncPoint {
				return true
			}
		}
	}
	return false
}

func (be *BarrierEvent) resend(mode int64) []*messaging.TargetMessage {
	now := time.Now()
	if now.Sub(be.lastResendTime) < time.Second {
		return nil
	}
	var msgs []*messaging.TargetMessage
	defer func() {
		if time.Since(be.lastWarningLogTime) > time.Second*10 {
			if be.rangeChecker != nil {
				log.Warn("barrier event is not resolved",
					zap.String("changefeed", be.cfID.Name()),
					zap.Uint64("commitTs", be.commitTs),
					zap.Bool("isSyncPoint", be.isSyncPoint),
					zap.Bool("selected", be.selected.Load()),
					zap.Bool("writerDispatcherAdvanced", be.writerDispatcherAdvanced),
					zap.String("coverage", be.rangeChecker.Detail()),
					zap.Any("blocker", be.blockedDispatchers),
					zap.Any("resend", msgs),
					zap.Int64("mode", be.mode),
				)
			} else {
				log.Warn("barrier event is not resolved",
					zap.String("changefeed", be.cfID.Name()),
					zap.Uint64("commitTs", be.commitTs),
					zap.Bool("isSyncPoint", be.isSyncPoint),
					zap.Bool("selected", be.selected.Load()),
					zap.Bool("writerDispatcherAdvanced", be.writerDispatcherAdvanced),
					zap.Any("blocker", be.blockedDispatchers),
					zap.Any("resend", msgs),
					zap.Int64("mode", be.mode),
				)
			}
			be.lastWarningLogTime = time.Now()
		}
	}()

	// still waiting for all dispatcher to reach the block commit ts
	if !be.selected.Load() {
		if time.Since(be.lastWarningLogTime) > time.Second*10 {
			log.Info("barrier event is not being selected",
				zap.String("changefeed", be.cfID.Name()),
				zap.Uint64("commitTs", be.commitTs),
				zap.Bool("isSyncPoint", be.isSyncPoint),
				zap.Bool("selected", be.selected.Load()),
				zap.Bool("writerDispatcherAdvanced", be.writerDispatcherAdvanced),
				zap.Any("blocker", be.blockedDispatchers),
				zap.Int64("mode", be.mode))
		}
		be.checkBlockedDispatchers()
		return nil
	}
	// we select a dispatcher as the writer, still waiting for that dispatcher advance its checkpoint ts
	if !be.writerDispatcherAdvanced {
		be.lastResendTime = now
		// resend write action
		stm := be.spanController.GetTaskByID(be.writerDispatcher)
		if stm == nil || stm.GetNodeID() == "" {
			log.Warn("writer dispatcher not found",
				zap.String("changefeed", be.cfID.Name()),
				zap.String("dispatcherID", be.writerDispatcher.String()),
				zap.Uint64("commitTs", be.commitTs),
				zap.Bool("isSyncPoint", be.isSyncPoint),
				zap.Int64("mode", be.mode))

			// choose a new one as the writer
			// it only can happen then the split and merge happens to a table, and the writeDispatcher is not the table trigger event dispatcher
			// So the block event influence type is must normal, we just need to select one dispatcher in the block dispatchers
			if be.blockedDispatchers.InfluenceType != heartbeatpb.InfluenceType_Normal || len(be.blockedDispatchers.TableIDs) == 0 {
				log.Panic("influence type should be normal when writer dispatcher not found",
					zap.String("changefeed", be.cfID.Name()),
					zap.Any("event", be),
					zap.String("dispatcherID", be.writerDispatcher.String()),
					zap.Uint64("commitTs", be.commitTs),
					zap.Bool("isSyncPoint", be.isSyncPoint),
					zap.Int64("mode", be.mode))
			}

			tableID := be.blockedDispatchers.TableIDs[0]
			replications := be.spanController.GetTasksByTableID(tableID)

			if len(replications) == 0 {
				log.Panic("replications for this block event should not be empty",
					zap.String("changefeed", be.cfID.Name()),
					zap.Int64("tableID", tableID),
					zap.Any("event", be),
					zap.String("dispatcherID", be.writerDispatcher.String()),
					zap.Uint64("commitTs", be.commitTs),
					zap.Bool("isSyncPoint", be.isSyncPoint),
					zap.Int64("mode", be.mode))
			}

			be.writerDispatcher = replications[0].ID
			return nil
		}

		msgs = []*messaging.TargetMessage{be.newWriterActionMessage(stm.GetNodeID(), mode)}
	} else {
		// the writer dispatcher is advanced, resend pass action
		if be.passActionSent && be.isFanoutPassAction() &&
			// DB/All pass actions can fan out to many captures. If new statuses
			// are still arriving shortly after the previous fanout pass, wait for
			// that progress to settle before broadcasting another identical wave.
			now.Sub(be.lastStatusReceivedTime) < fanoutPassResendQuietInterval {
			return nil
		}
		// More waiting tables can report after recovery but before PASS.
		if be.participantTables != nil && be.rangeChecker == nil {
			be.createRangeCheckerForTypeNormal()
			be.addDispatchersToRangeChecker()
		}
		be.passActionSent = true
		be.lastResendTime = now
		return be.sendPassAction(mode)
	}
	return msgs
}

func (be *BarrierEvent) isFanoutPassAction() bool {
	if be.blockedDispatchers == nil {
		return false
	}
	// Normal barriers target an explicit dispatcher list and are cheap to retry.
	// Only DB/All barriers benefit from the extra quiet window because they
	// broadcast the same pass action to many captures at once.
	return be.blockedDispatchers.InfluenceType == heartbeatpb.InfluenceType_All ||
		be.blockedDispatchers.InfluenceType == heartbeatpb.InfluenceType_DB
}

func (be *BarrierEvent) newWriterActionMessage(capture node.ID, mode int64) *messaging.TargetMessage {
	msg := messaging.NewSingleTargetMessage(capture, messaging.HeartbeatCollectorTopic,
		&heartbeatpb.HeartBeatResponse{
			ChangefeedID: be.cfID.ToPB(),
			DispatcherStatuses: []*heartbeatpb.DispatcherStatus{
				{
					Action: be.action(heartbeatpb.Action_Write),
					InfluencedDispatchers: &heartbeatpb.InfluencedDispatchers{
						InfluenceType: heartbeatpb.InfluenceType_Normal,
						DispatcherIDs: []*heartbeatpb.DispatcherID{
							be.writerDispatcher.ToPB(),
						},
					},
				},
			},
			Mode:            mode,
			MaintainerEpoch: be.operatorController.MaintainerEpoch(),
		})
	return msg
}

func (be *BarrierEvent) newPassActionMessage(capture node.ID, mode int64) *messaging.TargetMessage {
	influenced := &heartbeatpb.InfluencedDispatchers{
		InfluenceType: be.blockedDispatchers.InfluenceType,
		SchemaID:      be.blockedDispatchers.SchemaID,
	}
	if be.blockedDispatchers.InfluenceType != heartbeatpb.InfluenceType_Normal {
		// ExcludeDispatcherId is deprecated. It is kept only for rolling upgrade compatibility:
		// older dispatcher managers unconditionally dereference this field for DB/All types.
		// New dispatcher managers should ignore it.
		influenced.ExcludeDispatcherId = &heartbeatpb.DispatcherID{}
	}
	return messaging.NewSingleTargetMessage(capture, messaging.HeartbeatCollectorTopic,
		&heartbeatpb.HeartBeatResponse{
			ChangefeedID: be.cfID.ToPB(),
			DispatcherStatuses: []*heartbeatpb.DispatcherStatus{
				{
					Action:                be.action(heartbeatpb.Action_Pass),
					InfluencedDispatchers: influenced,
				},
			},
			Mode:            mode,
			MaintainerEpoch: be.operatorController.MaintainerEpoch(),
		})
}

func (be *BarrierEvent) action(action heartbeatpb.Action) *heartbeatpb.DispatcherAction {
	return &heartbeatpb.DispatcherAction{
		Action:      action,
		CommitTs:    be.commitTs,
		IsSyncPoint: be.isSyncPoint,
	}
}

// GetAllNodes returns all alive nodes
func getAllNodes(nodeManager *watcher.NodeManager) []node.ID {
	aliveNodes := nodeManager.GetAliveNodes()
	nodes := make([]node.ID, 0, len(aliveNodes))
	for id := range aliveNodes {
		nodes = append(nodes, id)
	}
	return nodes
}
