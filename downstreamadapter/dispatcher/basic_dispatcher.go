// Copyright 2025 PingCAP, Inc.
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

package dispatcher

import (
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink"
	"github.com/pingcap/ticdc/eventpb"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/progress"
	"github.com/pingcap/ticdc/pkg/routing"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	tidbTypes "github.com/pingcap/tidb/pkg/types"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

// DispatcherService defines the interface for providing dispatcher information and basic event handling.
type DispatcherService interface {
	GetId() common.DispatcherID
	GetMode() int64
	GetStartTs() uint64
	GetTargetTs() uint64
	GetBDRMode() bool
	GetChangefeedID() common.ChangeFeedID
	IsLowLatencyMode() bool
	GetEventCollectorBatchConfig() (batchCount int, batchBytes int)
	GetTableSpan() *heartbeatpb.TableSpan
	GetRouter() routing.Router
	GetIntegrityConfig() *eventpb.IntegrityConfig
	GetFilterConfig() *eventpb.FilterConfig
	EnableSyncPoint() bool
	GetSyncPointInterval() time.Duration
	GetSkipSyncpointAtStartTs() bool
	GetTxnAtomicity() config.AtomicityLevel
	GetResolvedTs() uint64
	GetCheckpointTs() uint64
	ShouldPauseScan() bool
	HandleEvents(events []DispatcherEvent, wakeCallback func()) (block bool)
	IsOutputRawChangeEvent() bool
	EnableIgnoreUpdateOnlyColumns() bool
}

// Dispatcher defines the interface for event dispatchers that are responsible for receiving events
// from EventCollector and dispatching them to Sink components. It extends DispatcherService with
// additional lifecycle management and capabilities for handling block events (DDL/SyncPoint)
// CloseBlockerInfo describes why a dispatcher cannot be closed yet.
type CloseBlockerInfo struct {
	SinkIsNormal                 bool
	TableProgressEmpty           bool
	DuringHandleEvents           bool
	AddTableCheckpointBlockerLen int
	TableProgressLen             int
	TableProgressMaxCommitTs     uint64
}

type Dispatcher interface {
	DispatcherService
	GetSchemaID() int64
	HandleDispatcherStatus(*heartbeatpb.DispatcherStatus) (await bool)
	HandleError(err error)
	SetStartTs(startTs uint64)
	SetCurrentPDTs(currentPDTs uint64)
	SetSkipSyncpointAtStartTs(skipSyncpointAtStartTs bool)
	SetSkipDMLAsStartTs(skipDMLAsStartTs bool)
	SetComponentStatus(status heartbeatpb.ComponentState)
	GetRemovingStatus() bool
	GetTryRemoving() bool
	SetTryRemoving()
	GetHeartBeatInfo(h *HeartBeatInfo)
	GetComponentStatus() heartbeatpb.ComponentState
	GetBlockEventStatus() *heartbeatpb.State
	GetCloseBlockerInfo() CloseBlockerInfo
	GetEventSizePerSecond() float32
	IsTableTriggerDispatcher() bool
	DealWithBlockEvent(event commonEvent.BlockEvent)
	EnableActiveActive() bool
	TryClose() (w heartbeatpb.Watermark, ok bool)
	Remove()
}

/*
BasicDispatcher is responsible for getting events from Event Service and sending them to Sink in appropriate order.
Each dispatcher only deal with the events of one tableSpan in one changefeed.
Each DispatcherManager will have multiple dispatchers.

All dispatchers will communicate with the Maintainer about self progress and whether can push down the blocked ddl event.

Because Sink does not flush events to the downstream in strict order.
the dispatcher can't send event to Sink continuously all the time,
1. The ddl event/sync point event can be sent to Sink only when the previous event has been flushed to downstream successfully.
2. Only when the ddl event/sync point event is flushed to downstream successfully, the dispatcher can send the following event to Sink.
3. For the cross table ddl event/sync point event, dispatcher needs to negotiate with the maintainer to decide whether and when send it to Sink.

The workflow related to the dispatcher is as follows:

	+--------------+       +----------------+       +------------+       +--------+        +------------+
	| EventService |  -->  | EventCollector |  -->  | Dispatcher |  -->  |  Sink  |  -->   | Downstream |
	+--------------+       +----------------+       +------------+       +--------+        +------------+
	                                                        |
										  HeartBeatResponse | HeartBeatRequest
										   DispatcherStatus | BlockStatus
	                                              +--------------------+
	                                              | HeartBeatCollector |
												  +--------------------+
												            |
															|
												      +------------+
	                                                  | Maintainer |
												      +------------+
*/

type BasicDispatcher struct {
	id       common.DispatcherID
	schemaID int64

	tableSpan *heartbeatpb.TableSpan
	// isCompleteTable indicates whether this dispatcher is responsible for a complete table
	// or just a part of the table (span). When true, the dispatcher handles the entire table;
	// when false, it only handles a portion of the table.
	isCompleteTable bool

	// startTs is the timestamp that the dispatcher need to receive and flush events.
	startTs uint64

	// skipSyncpointAtStartTs is used to determine whether we need to skip the syncpoint event which is same as the startTs
	// skipSyncpointAtStartTs only maybe true in MysqlSink.
	// it's used to deal with the corner case when ddl commitTs is same as the syncpointTs commitTs
	// For example, syncpointInterval = 10, ddl commitTs = 20, syncpointTs = 20
	// case 1: ddl and syncpoint is flushed successfully, and then restart --> startTs = 20, skipSyncpointAtStartTs = true
	// case 2: ddl is flushed successfully, syncpointTs not and then restart --> startTs = 20, skipSyncpointAtStartTs = false --> receive syncpoint first
	skipSyncpointAtStartTs bool
	// skipDMLAsStartTs indicates whether to skip DML events at startTs+1 timestamp.
	// When true, the dispatcher should filter out DML events with commitTs == startTs+1, but keep DDL events.
	// This flag is set to true in two scenarios:
	// 1. when is_syncpoint=false AND finished=0 in ddl-ts table (non-syncpoint DDL not finished).
	//    In this case, we return startTs = ddlTs-1 to replay the DDL, and skip the already-written DML at ddlTs
	//    to avoid duplicate writes while ensuring the DDL is replayed.
	// Note: When is_syncpoint=true AND finished=0 (DDL finished but syncpoint not finished),
	// skipDMLAsStartTs is false because the DDL is already completed and DML should be processed normally.
	// 2. maintainer asks dispatcher manager to move/recreate a dispatcher while this dispatcher is still
	//    in the WAITING stage of a DDL barrier.
	//    In this case, we also return startTs = ddlTs-1 to replay the DDL but skip the DMLs at ddlTs.
	skipDMLAsStartTs bool
	// The ts from pdClock when the dispatcher is created.
	// when downstream is mysql-class, for dml event we need to compare the commitTs with this ts
	// to determine whether the insert event should use `Replace` or just `Insert`
	// Because when the dispatcher scheduled or the node restarts, there may be some dml events to receive twice.
	// So we need to use `Replace` to avoid duplicate key error.
	// Table Trigger Event Dispatcher doesn't need this, because it doesn't deal with dml events.
	creationPDTs uint64
	// componentStatus is the status of the dispatcher, such as working, removing, stopped.
	componentStatus *ComponentStateWithMutex

	// schemaIDToDispatchers is shared in the DispatcherManager
	schemaIDToDispatchers *SchemaIDToDispatchers

	// Shared info containing all common configuration and resources
	sharedInfo *SharedInfo

	// normal event dispatchers set them by the shared defaults.
	// redo dispatchers set them by the redo specific defaults.
	eventCollectorBatchCount int
	eventCollectorBatchBytes int

	// sink is the sink for this dispatcher
	sink sink.Sink

	// the max resolvedTs received by the dispatcher
	resolvedTs atomic.Uint64

	// blockEventStatus is used to store the current pending ddl/sync point event and its block status.
	blockEventStatus BlockEventStatus

	// tableProgress is used to calculate the checkpointTs of the dispatcher
	tableProgress *TableProgress

	// addTableCheckpointBlocker caps the table-trigger checkpoint after an
	// add-table DDL is flushed locally and before maintainer ACK confirms that
	// the new table has joined checkpoint calculation. This remains outside
	// TableProgress because it is driven by maintainer ACKs rather than sink
	// flush progress. It is nil for ordinary table/span dispatchers to keep
	// checkpoint reads allocation and lock free.
	addTableCheckpointBlocker *checkpointBlocker

	// resendTaskMap is store all the resend task of ddl/sync point event current.
	// When we meet a block event that need to report to maintainer, we will create a resend task and store it in the map(avoid message lost)
	// When we receive the ack from maintainer, we will cancel the resend task.
	resendTaskMap *ResendTaskMap

	// pendingACKCount is only used by the table trigger dispatcher.
	//
	// It tracks the number of events reported to the maintainer by the table trigger dispatcher that are awaiting an ACK.
	pendingACKCount atomic.Int64

	// holdingBlockEvent is only used by the table trigger dispatcher.
	//
	// It is a single-slot in-memory buffer for holding a non-normal (DB/All) block event
	// when pendingACKCount > 0 (typically from non-blocking DDLs that add/drop tables).
	//
	// This avoids a race where maintainer creates a DB/All range checker based on an incomplete
	// spanController task snapshot, allowing the DB/All event (e.g. syncpoint, drop database)
	// to advance before the new dispatchers are created, which can lead to incorrect startTs
	// selection during downstream crash recovery.
	holdingBlockEventMu sync.Mutex
	holdingBlockEvent   commonEvent.BlockEvent

	// tableSchemaStore only exist when the dispatcher is a table trigger event dispatcher
	// tableSchemaStore store the schema infos for all the table in the event dispatcher manager
	// it's used for sink to calculate the tableNames or TableIds
	tableSchemaStore *commonEvent.TableSchemaStore

	// try to remove the dispatcher, but dispatcher may not able to be removed now
	tryRemoving atomic.Bool
	// is able to remove, and removing now
	isRemoving atomic.Bool
	// duringHandleEvents is used to indicate whether the dispatcher is currently handling events.
	// This field prevents a race condition where TryClose is called while events are being processed.
	// In this corner case, `tableProgress` might be empty, which could lead to the dispatcher being removed prematurely.
	duringHandleEvents atomic.Bool
	mode               int64

	BootstrapState bootstrapState

	// tableModeCompatibilityChecked indicates whether we have already validated the newest
	// table schema is compatible with the current replication mode configuration.
	// Only when the initial case or a ddl event is received, we will reset tableModeCompatibilityChecked to check the compatibility.
	tableModeCompatibilityChecked bool
}

func NewBasicDispatcher(
	id common.DispatcherID,
	tableSpan *heartbeatpb.TableSpan,
	startTs uint64,
	schemaID int64,
	schemaIDToDispatchers *SchemaIDToDispatchers,
	skipSyncpointAtStartTs bool,
	skipDMLAsStartTs bool,
	eventCollectorBatchCount int,
	eventCollectorBatchBytes int,
	currentPDTs uint64,
	mode int64,
	sink sink.Sink,
	sharedInfo *SharedInfo,
) *BasicDispatcher {
	dispatcher := &BasicDispatcher{
		id:                       id,
		tableSpan:                tableSpan,
		isCompleteTable:          common.IsCompleteSpan(tableSpan),
		startTs:                  startTs,
		skipSyncpointAtStartTs:   skipSyncpointAtStartTs,
		skipDMLAsStartTs:         skipDMLAsStartTs,
		sharedInfo:               sharedInfo,
		eventCollectorBatchCount: eventCollectorBatchCount,
		eventCollectorBatchBytes: eventCollectorBatchBytes,
		sink:                     sink,
		componentStatus:          newComponentStateWithMutex(heartbeatpb.ComponentState_Initializing),
		isRemoving:               atomic.Bool{},
		duringHandleEvents:       atomic.Bool{},
		blockEventStatus:         BlockEventStatus{blockPendingEvent: nil},
		tableProgress:            NewTableProgress(),
		schemaID:                 schemaID,
		schemaIDToDispatchers:    schemaIDToDispatchers,
		resendTaskMap:            newResendTaskMap(),
		creationPDTs:             currentPDTs,
		mode:                     mode,
		BootstrapState:           BootstrapFinished,
	}
	if dispatcher.IsTableTriggerDispatcher() {
		dispatcher.addTableCheckpointBlocker = newCheckpointBlocker()
	}
	dispatcher.resolvedTs.Store(startTs)

	return dispatcher
}

// AddDMLEventsToSink filters events for special tables, registers batch wake
// callbacks, and returns true when at least one event remains to be written to
// the downstream sink.
func (d *BasicDispatcher) AddDMLEventsToSink(events []*commonEvent.DMLEvent, wakeCallback func()) bool {
	// Normal DML dispatch: most tables just pass through this function unchanged.
	// Active-active or soft-delete tables are processed by FilterDMLEvent before
	// being handed over to the sink (delete rows dropped; soft-delete transitions may
	// be rewritten into deletes when enable-active-active is disabled).
	filteredEvents := make([]*commonEvent.DMLEvent, 0, len(events))
	for _, event := range events {
		// FilterDMLEvent returns the original event for normal tables and only
		// allocates a new event when the table needs active-active or soft-delete
		// processing. Skip is true when every row in the event is dropped, or when
		// the event contains unexpected schema issues that have been reported via
		// HandleError.
		filtered, skip := commonEvent.FilterDMLEvent(event, d.sharedInfo.enableActiveActive, d.HandleError)
		if skip || filtered == nil {
			continue
		}
		filteredEvents = append(filteredEvents, filtered)
	}
	if len(filteredEvents) == 0 {
		// Nothing left to flush. Caller will treat this batch as non-blocking.
		return false
	}

	var remaining atomic.Int64
	remaining.Store(int64(len(filteredEvents)))
	for _, event := range filteredEvents {
		event.AddPostEnqueueFunc(func() {
			if remaining.Dec() == 0 {
				wakeCallback()
			}
		})
	}

	// for one batch events, we need to add all them in table progress first, then add them to sink
	// to avoid checkpoint jumping while events are being enqueued/flushed.
	for _, event := range filteredEvents {
		d.tableProgress.Add(event)
	}
	for _, event := range filteredEvents {
		d.sink.AddDMLEvent(event)
		failpoint.Inject("BlockAddDMLEvents", nil)
	}
	return true
}

// InitializeTableSchemaStore initializes the tableSchemaStore for the table trigger event dispatcher.
// It returns true if the tableSchemaStore is initialized successfully, otherwise returns fals
func (d *BasicDispatcher) InitializeTableSchemaStore(schemaInfo []*heartbeatpb.SchemaInfo) (ok bool, err error) {
	// Only the table trigger event dispatcher need to create a tableSchemaStore
	// Because we only need to calculate the tableNames or TableIds in the sink
	// when the event dispatcher manager have table trigger event dispatcher
	if !d.IsTableTriggerDispatcher() {
		log.Error("InitializeTableSchemaStore should only be received by table trigger dispatcher", zap.Any("dispatcherID", d.id))
		return false, errors.ErrChangefeedInitTableTriggerDispatcherFailed.
			GenWithStackByArgs("InitializeTableSchemaStore should only be received by table trigger dispatcher")
	}

	if d.tableSchemaStore != nil {
		log.Info("tableSchemaStore has already been initialized", zap.Stringer("dispatcherID", d.id))
		return false, nil
	}

	d.tableSchemaStore = commonEvent.NewTableSchemaStore(schemaInfo, d.sink.SinkType(), d.EnableActiveActive())
	d.sink.SetTableSchemaStore(d.tableSchemaStore)
	return true, nil
}

func (d *BasicDispatcher) ddlProgressTracker() *progress.Tracker {
	if d.sharedInfo == nil {
		return nil
	}
	return d.sharedInfo.ddlProgressTracker
}

func (d *BasicDispatcher) ddlProgressEventID(event commonEvent.BlockEvent) (string, []zap.Field, bool) {
	ddl, ok := event.(*commonEvent.DDLEvent)
	if !ok {
		return "", nil, false
	}
	return fmt.Sprintf("%s:%d:%d", d.id.String(), ddl.GetCommitTs(), ddl.GetSeq()), []zap.Field{
		zap.Stringer("dispatcherID", d.id),
		zap.Int64("tableID", d.GetTableSpan().GetTableID()),
		zap.Uint64("commitTs", ddl.GetCommitTs()),
		zap.Uint64("seq", ddl.GetSeq()),
		zap.Uint8("ddlType", ddl.Type),
		zap.String("schema", ddl.SchemaName),
		zap.String("table", ddl.TableName),
		zap.String("query", ddl.Query),
	}, true
}

func (d *BasicDispatcher) startDDLProgress(event commonEvent.BlockEvent) {
	tracker := d.ddlProgressTracker()
	if tracker == nil {
		return
	}
	id, fields, ok := d.ddlProgressEventID(event)
	if !ok {
		return
	}
	tracker.Start(id, d.GetChangefeedID().Keyspace(), d.GetChangefeedID().Name(), "received", fields...)
}

func (d *BasicDispatcher) stageDDLProgress(event commonEvent.BlockEvent, stage string) {
	tracker := d.ddlProgressTracker()
	if tracker == nil {
		return
	}
	id, _, ok := d.ddlProgressEventID(event)
	if !ok {
		return
	}
	tracker.Stage(id, stage)
}

func (d *BasicDispatcher) finishDDLProgress(event commonEvent.BlockEvent, result string, fields ...zap.Field) {
	tracker := d.ddlProgressTracker()
	if tracker == nil {
		return
	}
	id, _, ok := d.ddlProgressEventID(event)
	if !ok {
		return
	}
	tracker.Finish(id, result, fields...)
}

func (d *BasicDispatcher) failDDLProgress(event commonEvent.BlockEvent, reason string, err error) {
	tracker := d.ddlProgressTracker()
	if tracker == nil {
		return
	}
	id, _, ok := d.ddlProgressEventID(event)
	if !ok {
		return
	}
	if err != nil {
		tracker.Fail(id, reason, zap.Error(err))
		return
	}
	tracker.Fail(id, reason)
}

// AddBlockEventToSink writes a block event to downstream.
// Must make sure the previous events have been flushed to downstream before calling this function
func (d *BasicDispatcher) AddBlockEventToSink(event commonEvent.BlockEvent) error {
	// For ddl event, we need to check whether it should be sent to downstream.
	// It may be marked as not sync by filter when building the event.
	if event.GetType() == commonEvent.TypeDDLEvent {
		ddl := event.(*commonEvent.DDLEvent)
		// If NotSync is true, it means the DDL should not be sent to downstream.
		// So we just call PassBlockEventToSink to update the table progress and call the postFlush func.
		if ddl.NotSync {
			log.Info("ignore DDL by NotSync", zap.Stringer("dispatcherID", d.id), zap.String("ddl", ddl.GetDDLQuery()))
			d.stageDDLProgress(event, "pass_ddl")
			d.PassBlockEventToSink(event)
			return nil
		}
	}
	d.tableProgress.Add(event)
	d.stageDDLProgress(event, "write_ddl")
	err := d.sink.WriteBlockEvent(event)
	if err != nil {
		d.failDDLProgress(event, "write_ddl_failed", err)
		return err
	}
	d.stageDDLProgress(event, "waiting_flush")
	return nil
}

// PassBlockEventToSink advances local progress for a block event without writing it downstream.
// Must make sure the previous events have been flushed to downstream before calling this function
func (d *BasicDispatcher) PassBlockEventToSink(event commonEvent.BlockEvent) {
	d.tableProgress.Pass(event)
	event.PostFlush()
}

// ensureActiveActiveTableInfo validates the table schema requirements for active-active mode.
//
// When enable-active-active is enabled, TiCDC relies on `_tidb_origin_ts` and
// `_tidb_softdelete_time` to implement last-write-wins replication and to prevent
// replication loops. Delete rows for active-active tables are filtered out by
// FilterDMLEvent, and hard deletes are expected to keep `_tidb_softdelete_time`
// as NULL for observability and safety checks.
func (d *BasicDispatcher) ensureActiveActiveTableInfo(tableInfo *common.TableInfo) error {
	if !d.sharedInfo.enableActiveActive {
		return nil
	}
	if tableInfo == nil {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			fmt.Sprintf("table info is nil for dispatcher %s in active-active mode", d.id.String()))
	}
	if !tableInfo.IsActiveActiveTable() {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			fmt.Sprintf("table %s.%s(id=%d) in dispatcher %s is not active-active but enable-active-active is true",
				tableInfo.GetSchemaName(), tableInfo.GetTableName(), tableInfo.TableName.TableID, d.id.String()))
	}

	if _, ok := tableInfo.GetColumnInfoByName(commonEvent.OriginTsColumn); !ok {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			fmt.Sprintf("table %s.%s(id=%d) in dispatcher %s missing required column %s for enable-active-active",
				tableInfo.GetSchemaName(), tableInfo.GetTableName(), tableInfo.TableName.TableID, d.id.String(), commonEvent.OriginTsColumn))
	}

	if _, ok := tableInfo.GetColumnOffsetByName(commonEvent.SoftDeleteTimeColumn); !ok {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			fmt.Sprintf("table %s.%s(id=%d) in dispatcher %s missing required column offset %s for enable-active-active",
				tableInfo.GetSchemaName(), tableInfo.GetTableName(), tableInfo.TableName.TableID, d.id.String(), commonEvent.SoftDeleteTimeColumn))
	}

	softDeleteCol, ok := tableInfo.GetColumnInfoByName(commonEvent.SoftDeleteTimeColumn)
	if !ok {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			fmt.Sprintf("table %s.%s(id=%d) in dispatcher %s missing required column %s for enable-active-active",
				tableInfo.GetSchemaName(), tableInfo.GetTableName(), tableInfo.TableName.TableID, d.id.String(), commonEvent.SoftDeleteTimeColumn))
	}
	notNull := mysql.HasNotNullFlag(softDeleteCol.GetFlag())
	if softDeleteCol.GetType() != mysql.TypeTimestamp || softDeleteCol.FieldType.GetDecimal() != tidbTypes.MaxFsp || notNull {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(fmt.Sprintf(
			"table %s.%s(id=%d) in dispatcher %s invalid column %s, expect TIMESTAMP(6) NULL, got type %d fsp %d notNull %t",
			tableInfo.GetSchemaName(),
			tableInfo.GetTableName(),
			tableInfo.TableName.TableID,
			d.id.String(),
			commonEvent.SoftDeleteTimeColumn,
			softDeleteCol.GetType(),
			softDeleteCol.FieldType.GetDecimal(),
			notNull,
		))
	}
	return nil
}

// checkTableModeCompatibility validates that the newest table schema matches the current replication mode configuration.
// It prevents misconfigurations where a special table (active-active / soft-delete) is replicated with
// incompatible settings.
func (d *BasicDispatcher) checkTableModeCompatibility(event commonEvent.Event) error {
	defer func() {
		d.tableModeCompatibilityChecked = true
	}()

	switch ev := event.(type) {
	case *commonEvent.DMLEvent:
		return d.ensureTableModeCompatibility(ev.TableInfo)
	default:
		log.Error("unexpected event type for table mode compatibility check", zap.Int("eventType", event.GetType()))
	}
	return nil
}

func (d *BasicDispatcher) ensureTableModeCompatibility(tableInfo *common.TableInfo) error {
	if tableInfo == nil {
		return nil
	}

	if d.sharedInfo.enableActiveActive {
		return d.ensureActiveActiveTableInfo(tableInfo)
	}

	// If downstream is non-tidb mysql class, and enableActiveActive is false,
	// then the table must not be active-active or soft delete.
	if d.sink.SinkType() != common.MysqlSinkType {
		return nil
	}

	if tableInfo.IsActiveActiveTable() {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			fmt.Sprintf("table %s.%s(id=%d) in dispatcher %s is active-active but enable-active-active is false",
				tableInfo.GetSchemaName(), tableInfo.GetTableName(), tableInfo.TableName.TableID, d.id.String()))
	}
	if tableInfo.IsSoftDeleteTable() {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			fmt.Sprintf("table %s.%s(id=%d) in dispatcher %s is soft delete but enable-active-active is false",
				tableInfo.GetSchemaName(), tableInfo.GetTableName(), tableInfo.TableName.TableID, d.id.String()))
	}
	return nil
}

func (d *BasicDispatcher) isFirstEvent(event commonEvent.Event) bool {
	if d.componentStatus.Get() == heartbeatpb.ComponentState_Initializing {
		switch event.GetType() {
		case commonEvent.TypeDMLEvent, commonEvent.TypeDDLEvent:
			if event.GetCommitTs() > d.startTs {
				return true
			}
		// the first syncpoint event can be same as startTs
		case commonEvent.TypeResolvedEvent, commonEvent.TypeSyncPointEvent:
			if event.GetCommitTs() >= d.startTs {
				return true
			}
		}
	}
	return false
}

func (d *BasicDispatcher) GetHeartBeatInfo(h *HeartBeatInfo) {
	h.CheckpointTs = d.GetCheckpointTs()
	h.ResolvedTs = d.GetResolvedTs()
	h.LastSyncedTs = d.GetLastSyncedTs()
	h.Id = d.GetId()
	h.ComponentStatus = d.GetComponentStatus()
	h.IsRemoving = d.GetRemovingStatus()
}

func (d *BasicDispatcher) GetResolvedTs() uint64 {
	return d.resolvedTs.Load()
}

func (d *BasicDispatcher) GetLastSyncedTs() uint64 {
	return d.tableProgress.GetLastSyncedTs()
}

func (d *BasicDispatcher) GetCheckpointTs() uint64 {
	// Event handling adds DML to tableProgress before advancing resolvedTs.
	// Read resolvedTs first so an empty progress list cannot be combined with
	// a newer resolvedTs that includes DML added after the progress read.
	resolvedTs := d.GetResolvedTs()
	checkpointTs, isEmpty := d.tableProgress.GetCheckpointTs()
	failpoint.Inject("afterReadTableProgress", func() {
		failpoint.Call("github.com/pingcap/ticdc/downstreamadapter/dispatcher/afterReadTableProgress", d)
	})
	if checkpointTs == 0 {
		// This means the dispatcher has never send events to the sink,
		// so we use resolvedTs as checkpointTs
		checkpointTs = resolvedTs
	} else if isEmpty {
		checkpointTs = max(checkpointTs, resolvedTs)
	}

	if d.addTableCheckpointBlocker != nil {
		return d.addTableCheckpointBlocker.capCheckpointTs(checkpointTs)
	}
	return checkpointTs
}

// updateDispatcherStatusToWorking updates the dispatcher status to working and adds it to status dynamic stream
func (d *BasicDispatcher) updateDispatcherStatusToWorking() {
	log.Info("update dispatcher status to working",
		zap.Stringer("changefeedID", d.sharedInfo.changefeedID),
		zap.Stringer("dispatcherID", d.id),
		zap.Uint64("checkpointTs", d.GetCheckpointTs()),
		zap.Uint64("resolvedTs", d.GetResolvedTs()),
	)
	// only when we receive the first event, we can regard the dispatcher begin syncing data
	// then add it to status dynamic stream to receive dispatcher status from maintainer
	addToStatusDynamicStream(d)
	// set the dispatcher to working status
	d.componentStatus.Set(heartbeatpb.ComponentState_Working)
	d.sharedInfo.statusesChan <- &heartbeatpb.TableSpanStatus{
		ID:              d.id.ToPB(),
		ComponentStatus: heartbeatpb.ComponentState_Working,
		CheckpointTs:    d.GetCheckpointTs(),
		Mode:            d.GetMode(),
	}
}

// HandleError will report the error to the error channel in sharedInfo
// to report the error to maintainer, leading to the reconstruction of the dispatcher manager.
func (d *BasicDispatcher) HandleError(err error) {
	select {
	case d.sharedInfo.errCh <- err:
	default:
		log.Error("error channel is full, discard error",
			zap.Stringer("changefeedID", d.sharedInfo.changefeedID),
			zap.Stringer("dispatcherID", d.id),
			zap.Error(err))
	}
}

func (d *BasicDispatcher) HandleEvents(dispatcherEvents []DispatcherEvent, wakeCallback func()) (block bool) {
	log.Panic("should not call this")
	return false
}

// handleEvents processes one batch for one dispatcher.
// the next batch of events can only be handled after the current batch is enqueued or flushed.
// A batch may mix DML and resolved-ts events; Block events are expected to be handled one by one.
//   - Block events, such as DDL / Syncpoint, is sent to the sink synchronously,
//     the dispatcher is blocked until the block event is flushed.
//   - DML events is sent to the sink asynchronously.
//   - Storage sink, the dispatcher wake up after all DML events is guaranteed enqueued.
//   - Non-storage sink, the dispatche wake up after all DML events is guaranteed flushed.
//
// Return true if should block the dispatcher.
func (d *BasicDispatcher) handleEvents(dispatcherEvents []DispatcherEvent, wakeCallback func()) bool {
	if d.GetRemovingStatus() {
		log.Warn("dispatcher is removing", zap.Any("dispatcherID", d.id))
		return true
	}

	d.duringHandleEvents.Store(true)
	defer d.duringHandleEvents.Store(false)

	// Only return false when all events are resolvedTs Event.
	block := false
	dmlEvents := make([]*commonEvent.DMLEvent, 0, len(dispatcherEvents))
	latestResolvedTs := uint64(0)
	// Dispatcher is ready, handle the events
	for _, dispatcherEvent := range dispatcherEvents {
		failpoint.Inject("HandleEventsSlowly", func() {
			lag := time.Duration(rand.Intn(5000)) * time.Millisecond
			log.Warn("handle events slowly", zap.Duration("lag", lag))
			time.Sleep(lag)
		})

		event := dispatcherEvent.Event
		// Pre-check, make sure the event is not stale
		if event.GetCommitTs() < d.GetResolvedTs() {
			log.Warn("Received a stale event, should ignore it",
				zap.Uint64("dispatcherResolvedTs", d.GetResolvedTs()),
				zap.Uint64("eventCommitTs", event.GetCommitTs()),
				zap.Uint64("seq", event.GetSeq()),
				zap.Int("eventType", event.GetType()),
				zap.Stringer("dispatcherID", d.id))
			continue
		}

		// only when we receive the first event, we can regard the dispatcher begin syncing data
		// then turning into working status.
		if d.isFirstEvent(event) {
			d.updateDispatcherStatusToWorking()
		}

		switch event.GetType() {
		case commonEvent.TypeResolvedEvent:
			latestResolvedTs = event.(commonEvent.ResolvedEvent).ResolvedTs
		case commonEvent.TypeDMLEvent:
			if !d.tableModeCompatibilityChecked {
				if err := d.checkTableModeCompatibility(event); err != nil {
					d.HandleError(err)
					return block
				}
			}
			dml := event.(*commonEvent.DMLEvent)
			if dml.Len() == 0 {
				continue
			}

			// Skip DML events at startTs+1 when skipDMLAsStartTs is true.
			// This flag is used when a dispatcher starts from (blockTs-1) to replay the DDL at blockTs,
			// while avoiding potential duplicate DML writes at blockTs.
			if d.skipDMLAsStartTs && event.GetCommitTs() == d.startTs+1 {
				log.Info("skip DML event at startTs+1 due to skipDMLAsStartTs",
					zap.Stringer("dispatcherID", d.id),
					zap.Uint64("startTs", d.startTs),
					zap.Uint64("dmlCommitTs", event.GetCommitTs()),
					zap.Uint64("seq", event.GetSeq()))
				continue
			}

			block = true
			dml.ReplicatingTs = d.creationPDTs
			dmlEvents = append(dmlEvents, dml)
		case commonEvent.TypeDDLEvent:
			if len(dispatcherEvents) != 1 {
				log.Panic("ddl event should only be singly handled",
					zap.Stringer("dispatcherID", d.id))
			}
			// reset the tableModeCompatibilityChecked when receive a ddl event,
			// because ddl event may change the table schema,
			// which may cause the table not compatible with current replication mode anymore.
			d.tableModeCompatibilityChecked = false

			failpoint.Inject("BlockOrWaitBeforeDealWithDDL", nil)
			block = true
			ddl := event.(*commonEvent.DDLEvent)
			d.startDDLProgress(ddl)

			// Some DDL have some problem to sync to downstream, such as rename table with inappropriate filter
			// such as https://docs.pingcap.com/zh/tidb/stable/ticdc-ddl#rename-table-%E7%B1%BB%E5%9E%8B%E7%9A%84-ddl-%E6%B3%A8%E6%84%8F%E4%BA%8B%E9%A1%B9
			// so we need report the error to maintainer.
			err := ddl.GetError()
			if err != nil {
				d.failDDLProgress(ddl, "invalid_ddl", err)
				d.HandleError(err)
				return block
			}
			// if the dispatcher is not for a complete table,
			// we need to check whether the ddl event will break the splittability of this table
			// if it breaks, we need to report the error to the maintainer.
			if !d.isCompleteTable {
				if !commonEvent.IsSplitable(ddl.TableInfo) && d.sharedInfo.enableSplittableCheck {
					err := errors.ErrTableAfterDDLNotSplitable.GenWithStackByArgs("unexpected ddl event; This ddl event will break splitable of this table. Only table with pk and no uk can be split.")
					d.failDDLProgress(ddl, "not_splittable", err)
					d.HandleError(err)
					return block
				}
			}

			now := time.Now()
			ddl.AddPostFlushFunc(func() {
				if d.tableSchemaStore != nil {
					d.tableSchemaStore.AddEvent(ddl)
				}
				wakeCallback()
				cost := time.Since(now)
				d.sharedInfo.metricHandleDDLHis.Observe(cost.Seconds())
				d.finishDDLProgress(ddl, "flushed")
			})
			d.DealWithBlockEvent(ddl)
		case commonEvent.TypeSyncPointEvent:
			if common.IsRedoMode(d.GetMode()) {
				continue
			}
			if len(dispatcherEvents) != 1 {
				log.Panic("sync point event should only be singly handled",
					zap.Stringer("dispatcherID", d.id))
			}
			block = true
			syncPoint := event.(*commonEvent.SyncPointEvent)
			log.Info("dispatcher receive sync point event",
				zap.Stringer("dispatcherID", d.id),
				zap.Uint64("commitTs", syncPoint.GetCommitTs()),
				zap.Uint64("seq", event.GetSeq()))

			syncPoint.AddPostFlushFunc(func() {
				wakeCallback()
			})
			d.DealWithBlockEvent(syncPoint)
		case commonEvent.TypeHandshakeEvent:
			log.Warn("Receive handshake event unexpectedly",
				zap.Stringer("dispatcherID", d.id),
				zap.Any("event", event))
		default:
			log.Panic("Unexpected event type",
				zap.Int("eventType", event.GetType()),
				zap.Stringer("dispatcherID", d.id),
				zap.Uint64("commitTs", event.GetCommitTs()))
		}
	}
	// resolvedTs and dml events can be in the same batch,
	// We need to update the resolvedTs after all the dml events are added to sink.
	//
	// If resolvedTs updated first, and then dml events are added to sink,
	// the checkpointTs may be incorrect set as the new resolvedTs,
	// due to the tableProgress is empty before dml events add into sink.
	if len(dmlEvents) > 0 {
		hasDMLToFlush := d.AddDMLEventsToSink(dmlEvents, wakeCallback)
		if !hasDMLToFlush {
			// All DML events were filtered out, so they no longer block dispatcher progress.
			block = false
		}
	}
	if latestResolvedTs > 0 {
		d.resolvedTs.Store(latestResolvedTs)
	}
	return block
}

// HandleDispatcherStatus handles the dispatcher status from the maintainer to process block events.
// Each dispatcher status may contain an ACK info, an ignored-block hint, or a dispatcher action.
// If we get an ack info, we need to check whether the ack is for the ddl event in resend task map. If so, we can cancel the resend task.
// If we get an ignored-block hint for the current waiting event, we schedule one fast retry while keeping the slow fallback resend task.
// If we get a dispatcher action, we need to check whether the action is for the current pending ddl event. If so, we can deal the ddl event based on the action.
// 1. If the action is a write, we need to add the ddl event to the sink for writing to downstream.
// 2. If the action is a pass, we just need to pass the event
//
// For block actions (write/pass), execution may involve downstream IO.
// To avoid blocking the dispatcher status dynamic stream handler, we execute the action asynchronously
// and return await=true.
// The status path will be waked up after the action finishes.
func (d *BasicDispatcher) HandleDispatcherStatus(dispatcherStatus *heartbeatpb.DispatcherStatus) (await bool) {
	// Step1: deal with the ack info
	ack := dispatcherStatus.GetAck()
	if ack != nil {
		identifier := BlockEventIdentifier{
			CommitTs:    ack.CommitTs,
			IsSyncPoint: ack.IsSyncPoint,
		}
		d.cancelResendTask(identifier)
	}

	// Step2: deal with the ignored block status
	ignoredBlockStatus := dispatcherStatus.GetIgnoredBlockStatus()
	if ignoredBlockStatus != nil && d.blockEventStatus.ignoredStatusMatches(ignoredBlockStatus) {
		identifier := BlockEventIdentifier{
			CommitTs:    ignoredBlockStatus.CommitTs,
			IsSyncPoint: ignoredBlockStatus.IsSyncPoint,
		}
		if task := d.resendTaskMap.Get(identifier); task != nil {
			_ = task.Execute()
		} else {
			log.Info("resendTask not found; fast resend path cannot be executed.", zap.Uint64("CommitTs", ignoredBlockStatus.CommitTs), zap.Bool("IsSyncPoint", ignoredBlockStatus.IsSyncPoint))
		}
		return false
	}

	// Step3: deal with the dispatcher action
	action := dispatcherStatus.GetAction()
	if action != nil {
		pendingEvent := d.blockEventStatus.getEvent()
		if pendingEvent == nil && action.CommitTs > d.GetResolvedTs() {
			// we have not received the block event, and the action is for the future event, so just ignore
			log.Debug("pending event is nil, and the action's commit is larger than dispatchers resolvedTs",
				zap.Uint64("resolvedTs", d.GetResolvedTs()),
				zap.Uint64("actionCommitTs", action.CommitTs),
				zap.Stringer("dispatcherID", d.id))
			// we have not received the block event, and the action is for the future event, so just ignore
			return false
		}
		if d.blockEventStatus.actionMatchs(action) {
			log.Info("pending event get the action",
				zap.Stringer("dispatcherID", d.id),
				zap.Int64("mode", d.mode),
				zap.Any("action", action),
				zap.Any("innerAction", int(action.Action)),
				zap.Uint64("pendingEventCommitTs", pendingEvent.GetCommitTs()))
			actionCommitTs := action.CommitTs
			actionIsSyncPoint := action.IsSyncPoint
			d.blockEventStatus.updateBlockStage(heartbeatpb.BlockStage_WRITING)
			switch action.Action {
			case heartbeatpb.Action_Write:
				d.stageDDLProgress(pendingEvent, "waiting_write_worker")
				pendingEvent.PushFrontFlushFunc(func() {
					// clear blockEventStatus should be before wake ds.
					// otherwise, there may happen:
					// 1. wake ds
					// 2. get new ds and set new pending event
					// 3. clear blockEventStatus(should be the old pending event, but clear the new one)
					d.blockEventStatus.clear()
				})
				d.sharedInfo.GetBlockEventExecutor().Submit(d, func() {
					d.ExecuteBlockEventDDL(pendingEvent, actionCommitTs, actionIsSyncPoint)
				})
				return true
			case heartbeatpb.Action_Pass:
				d.stageDDLProgress(pendingEvent, "passing_ddl")
				pendingEvent.PushFrontFlushFunc(func() {
					// clear blockEventStatus should be before wake ds.
					// otherwise, there may happen:
					// 1. wake ds
					// 2. get new ds and set new pending event
					// 3. clear blockEventStatus(should be the old pending event, but clear the new one)
					d.blockEventStatus.clear()
				})
				d.sharedInfo.GetBlockEventExecutor().Submit(d, func() {
					d.PassBlockEvent(pendingEvent, actionCommitTs, actionIsSyncPoint)
				})
				return true
			default:
				log.Error("unsupported action type",
					zap.Stringer("dispatcherID", d.id),
					zap.Int("action", int(action.Action)),
					zap.Uint64("commitTs", action.CommitTs),
					zap.Bool("isSyncPoint", action.IsSyncPoint))
				d.blockEventStatus.updateBlockStage(heartbeatpb.BlockStage_WAITING)
				return false
			}
		} else {
			ts, ok := d.blockEventStatus.getEventCommitTs()
			if ok && action.CommitTs > ts {
				log.Debug("pending event's commitTs is smaller than the action's commitTs, just ignore it",
					zap.Uint64("pendingEventCommitTs", ts),
					zap.Uint64("actionCommitTs", action.CommitTs),
					zap.Stringer("dispatcherID", d.id))
				return false
			}
		}

		// Step4: whether the outdate message or not, we need to return message show we have finished the event.
		d.offerDoneBlockStatus(action.CommitTs, action.IsSyncPoint)
	}
	return false
}

// ExecuteBlockEventDDL writes the block event to the sink and then reports DONE to the maintainer.
//
// It is invoked via the block-event executor to avoid blocking the dynamic stream goroutine on downstream IO
// (DDL execution / syncpoint flush). Keeping the write-report-wake sequence in a dedicated method also makes it
// easier for tests and failpoints to control interleavings around block events.
func (d *BasicDispatcher) ExecuteBlockEventDDL(pendingEvent commonEvent.BlockEvent, actionCommitTs uint64, actionIsSyncPoint bool) {
	failpoint.Inject("BlockOrWaitBeforeWrite", nil)
	d.stageDDLProgress(pendingEvent, "write_ddl")
	err := d.AddBlockEventToSink(pendingEvent)
	if err != nil {
		d.HandleError(err)
		return
	}
	failpoint.Inject("BlockOrWaitReportAfterWrite", nil)
	d.reportBlockedEventDone(actionCommitTs, actionIsSyncPoint)
}

// PassBlockEvent executes maintainer Action_Pass on a block event whose prior DMLs
// were already drained before it entered WAITING.
func (d *BasicDispatcher) PassBlockEvent(pendingEvent commonEvent.BlockEvent, actionCommitTs uint64, actionIsSyncPoint bool) {
	failpoint.Inject("BlockOrWaitBeforePass", nil)
	d.PassBlockEventToSink(pendingEvent)
	failpoint.Inject("BlockAfterPass", nil)
	d.reportBlockedEventDone(actionCommitTs, actionIsSyncPoint)
}

// reportBlockedEventDone sends DONE status and wakes dispatcher-status stream path
// so the next status for this dispatcher can be handled.
func (d *BasicDispatcher) reportBlockedEventDone(
	actionCommitTs uint64,
	actionIsSyncPoint bool,
) {
	d.offerDoneBlockStatus(actionCommitTs, actionIsSyncPoint)
	GetDispatcherStatusDynamicStream().Wake(d.id)
}

// cloneInfluencedTablesPB breaks the alias between the source event and the
// protobuf reused by resend tasks.
func cloneInfluencedTablesPB(
	influencedTables *commonEvent.InfluencedTables,
) *heartbeatpb.InfluencedTables {
	status := influencedTables.ToPB()
	if status != nil && status.TableIDs != nil {
		status.TableIDs = append([]int64(nil), status.TableIDs...)
	}
	return status
}

// routeTableAdmissionsForBlockState attaches name-level table route transitions
// to a block state so maintainer routeAdmin can update its route registry.
//
// Only the table trigger dispatcher reports these admissions, because DDLs
// with TableNameChange (populated by the event builder for RENAME TABLE,
// DROP TABLE, etc.) are written to the table-trigger DDL history.
// TableNameChange carries the AddName / DropName / DropDatabaseName that
// describe the upstream name lifecycle change.
func (d *BasicDispatcher) routeTableAdmissionsForBlockState(event commonEvent.BlockEvent) []*heartbeatpb.RouteTableAdmission {
	router := d.sharedInfo.GetRouter()
	if !router.HasTableRoute() {
		return nil
	}

	if !d.IsTableTriggerDispatcher() {
		return nil
	}
	ddlEvent, ok := event.(*commonEvent.DDLEvent)
	if !ok {
		return nil
	}
	nameChange := ddlEvent.TableNameChange
	if nameChange == nil {
		return nil
	}

	capacity := len(nameChange.AddName) + len(nameChange.DropName) + 1
	admissions := make([]*heartbeatpb.RouteTableAdmission, 0, capacity)
	if nameChange.DropDatabaseName != "" {
		admissions = append(admissions, &heartbeatpb.RouteTableAdmission{
			SourceSchemaName: nameChange.DropDatabaseName,
			Action:           heartbeatpb.RouteTableAdmissionAction_RELEASE_SCHEMA,
		})
	}
	for _, name := range nameChange.DropName {
		admissions = append(admissions, &heartbeatpb.RouteTableAdmission{
			SourceSchemaName: name.SchemaName,
			SourceTableName:  name.TableName,
			Action:           heartbeatpb.RouteTableAdmissionAction_RELEASE,
		})
	}
	for _, name := range nameChange.AddName {
		binding := router.RouteTable(name.SchemaName, name.TableName)
		if binding.Source.Schema == "" || binding.Source.Table == "" {
			return nil
		}
		admissions = append(admissions, &heartbeatpb.RouteTableAdmission{
			SourceSchemaName: binding.Source.Schema,
			SourceTableName:  binding.Source.Table,
			TargetSchemaName: binding.Target.Schema,
			TargetTableName:  binding.Target.Table,
			Action:           heartbeatpb.RouteTableAdmissionAction_ADMIT,
		})
	}
	if len(admissions) == 0 {
		return nil
	}
	return admissions
}

// shouldBlock check whether the event should be blocked(to wait maintainer response)
// For the ddl event with more than one blockedTable, it should block.
// For the ddl event with only one blockedTable, it should block only if the table is not complete span.
// Sync point event should always block.
func (d *BasicDispatcher) shouldBlock(event commonEvent.BlockEvent) bool {
	switch event.GetType() {
	case commonEvent.TypeDDLEvent:
		ddlEvent := event.(*commonEvent.DDLEvent)
		blockTables := ddlEvent.GetBlockedTables()
		if blockTables == nil {
			return false
		}
		switch blockTables.InfluenceType {
		case commonEvent.InfluenceTypeNormal:
			if !d.isCompleteTable {
				// if the table is split, even the blockTable only itself, it should block
				return true
			}
			return len(blockTables.TableIDs) > 1
		case commonEvent.InfluenceTypeDB, commonEvent.InfluenceTypeAll:
			return true
		}
	case commonEvent.TypeSyncPointEvent:
		return true
	default:
		log.Error("invalid event type", zap.Any("eventType", event.GetType()))
	}
	return false
}

// Hold DB/All block events on the table trigger dispatcher until there are no pending
// resend tasks(by pendingACKCount, because some ddl's resend task set is after write downstream).
// This ensures maintainer observes all schedule-related DDLs (e.g. create table)
// and updates spanController tasks before it builds a DB/All range checker for this event.
//
// Note: We only hold InfluenceType_DB/All. InfluenceType_Normal does not require a global
// task snapshot to build its range checker.
func (d *BasicDispatcher) shouldHoldBlockEvent(event commonEvent.BlockEvent) bool {
	blockedTables := event.GetBlockedTables()
	return d.IsTableTriggerDispatcher() &&
		d.pendingACKCount.Load() > 0 &&
		blockedTables != nil &&
		blockedTables.InfluenceType != commonEvent.InfluenceTypeNormal
}

func hasTableScheduleChanges(
	needAddedTables []commonEvent.Table,
	needDroppedTables *commonEvent.InfluencedTables,
) bool {
	if len(needAddedTables) > 0 {
		return true
	}
	if needDroppedTables == nil {
		return false
	}
	// Normal drop-table payloads must name at least one table. DB/All payloads
	// carry their scope outside TableIDs, so a non-nil value is meaningful there.
	return needDroppedTables.InfluenceType != commonEvent.InfluenceTypeNormal ||
		len(needDroppedTables.TableIDs) > 0
}

// DealWithBlockEvent handles DDL and sync-point events.
//
// The event goes through one of three paths:
//
//  1. Held blocking path.
//     Some DB/All blocking events on the table-trigger dispatcher are held first
//     and will be released later by tryDealWithHeldBlockEvent.
//
//  2. Non-blocking path.
//     The dispatcher flushes prior DMLs, then handles the event locally.
//     If the DDL adds or drops tables, the table-trigger dispatcher also reports
//     it to the maintainer for scheduling and checkpoint tracking.
//
//  3. Blocking path.
//     The dispatcher flushes prior DMLs, then reports WAITING to the
//     maintainer. The maintainer will later coordinate Write/Pass for this event.
func (d *BasicDispatcher) DealWithBlockEvent(event commonEvent.BlockEvent) {
	shouldBlock := d.shouldBlock(event)
	shouldHoldBlocked := d.shouldHoldBlockEvent(event)
	if shouldBlock && shouldHoldBlocked {
		d.stageDDLProgress(event, "held")
		d.holdBlockEvent(event)
		return
	}
	// Non-blocking DDLs are not coordinated through barrier WRITE/PASS, so
	// they keep the original DDL fast path and write downstream before the
	// maintainer sees this status. Table Route functionality does not change
	// this behavior; route admission conflicts reported here stop maintainer-side
	// route registry updates and scheduling new dispatchers to prevent dispatchers
	// from different logical tables writing to the same downstream table.
	//
	// NeedAddedTables/NeedDroppedTables covers physical table dispatcher
	// scheduling. routeAdmissions covers name-only route ownership changes,
	// for example RENAME TABLE where the table ID stays alive but the upstream
	// source name owning a routed target must be released/admitted in routeAdmin.
	var routeAdmissions []*heartbeatpb.RouteTableAdmission
	if !shouldBlock {
		routeAdmissions = d.routeTableAdmissionsForBlockState(event)
	}
	needAddedTables := event.GetNeedAddedTables()
	needDroppedTables := event.GetNeedDroppedTables()
	hasNeedAddedTables := len(needAddedTables) > 0
	hasScheduleTableChanges := hasTableScheduleChanges(needAddedTables, needDroppedTables)
	needsScheduleStatus := !shouldBlock && (hasScheduleTableChanges || len(routeAdmissions) > 0)
	needsMaintainerACK := !shouldBlock && d.IsTableTriggerDispatcher() &&
		needsScheduleStatus
	needsAddTableCheckpointBlocker := !shouldBlock && d.IsTableTriggerDispatcher() && hasNeedAddedTables
	identifier := BlockEventIdentifier{
		CommitTs:    event.GetCommitTs(),
		IsSyncPoint: false,
	}
	if needsMaintainerACK {
		// Register maintainer-visible DDLs before submitting downstream IO so
		// following DB/All DDLs cannot pass this pending schedule update.
		d.pendingACKCount.Add(1)
	}
	if needsAddTableCheckpointBlocker {
		// The blocker covers the window after this add-table DDL is flushed locally
		// but before the maintainer ACK confirms that the new table dispatcher has
		// joined checkpoint calculation. Install it before submitting async IO because
		// the write can be delayed while heartbeat reporting continues.
		d.addTableCheckpointBlocker.add(identifier)
	}
	// Writing a block event may involve downstream IO (e.g. executing DDL), so it must not block
	// the dynamic stream goroutine.
	if shouldBlock {
		d.stageDDLProgress(event, "waiting_block_worker")
	} else {
		d.stageDDLProgress(event, "waiting_ddl_worker")
	}
	d.sharedInfo.GetBlockEventExecutor().Submit(d, func() {
		if shouldBlock {
			failpoint.Inject("BlockOrWaitBeforeFlush", nil)
		}
		d.stageDDLProgress(event, "flush_dml")
		// Keep block-event write/pass order with prior DML.
		// For storage sink this waits all previous enqueued DML events flushed.
		// For non-storage sinks it is usually a no-op.
		if err := d.sink.FlushDMLBeforeBlock(event); err != nil {
			if needsAddTableCheckpointBlocker {
				d.addTableCheckpointBlocker.remove(identifier)
			}
			if needsMaintainerACK {
				d.pendingACKCount.Add(-1)
			}
			d.failDDLProgress(event, "flush_dml_failed", err)
			d.HandleError(err)
			return
		}
		if shouldBlock {
			failpoint.Inject("BlockAfterFlush", nil)
			d.stageDDLProgress(event, "waiting_maintainer_action")
			d.reportBlockedEventToMaintainer(event)
			return
		}
		err := d.AddBlockEventToSink(event)
		if err != nil {
			if needsAddTableCheckpointBlocker {
				d.addTableCheckpointBlocker.remove(identifier)
			}
			if needsMaintainerACK {
				d.pendingACKCount.Add(-1)
			}
			d.HandleError(err)
			return
		}
		if !needsScheduleStatus {
			return
		}

		// This protobuf may be resent for a long time, so every slice-backed field
		// must be detached from the mutable source event before we enqueue it.
		status := &heartbeatpb.TableSpanBlockStatus{
			ID: d.id.ToPB(),
			State: &heartbeatpb.State{
				BlockTs:              event.GetCommitTs(),
				NeedDroppedTables:    cloneInfluencedTablesPB(needDroppedTables),
				NeedAddedTables:      commonEvent.ToTablesPB(needAddedTables),
				RouteTableAdmissions: routeAdmissions,
				Stage:                heartbeatpb.BlockStage_NONE,
			},
			Mode: d.GetMode(),
		}
		d.resendTaskMap.Set(identifier, newResendTask(d, status, nil))
		d.offerBlockStatus(status)
	})

	// dealing with events which update schema ids
	// Only rename table and rename tables may update schema ids(rename db1.table1 to db2.table2)
	// Here we directly update schema id of dispatcher when we begin to handle the ddl event,
	// but not waiting maintainer response for ready to write/pass the ddl event.
	// Because the schemaID of each dispatcher is only use to dealing with the db-level ddl event(like drop db) or drop table.
	// Both the rename table/rename tables, drop table and db-level ddl event will be send to the table trigger event dispatcher in order.
	// So there won't be a related db-level ddl event is in dealing when we get update schema id events.
	// Thus, whether to update schema id before or after current ddl event is not important.
	// To make it easier, we choose to directly update schema id here.
	if event.GetUpdatedSchemas() != nil && !d.IsTableTriggerDispatcher() {
		for _, schemaIDChange := range event.GetUpdatedSchemas() {
			if schemaIDChange.TableID == d.tableSpan.TableID {
				if schemaIDChange.OldSchemaID != d.schemaID {
					log.Error("Wrong Schema ID",
						zap.Stringer("dispatcherID", d.id),
						zap.Int64("exceptSchemaID", schemaIDChange.OldSchemaID),
						zap.Int64("actualSchemaID", d.schemaID))
					return
				} else {
					d.schemaID = schemaIDChange.NewSchemaID
					d.schemaIDToDispatchers.Update(schemaIDChange.OldSchemaID, schemaIDChange.NewSchemaID)
					return
				}
			}
		}
	}
}

func (d *BasicDispatcher) cancelResendTask(identifier BlockEventIdentifier) {
	task := d.resendTaskMap.Get(identifier)
	if task == nil {
		return
	}

	if d.addTableCheckpointBlocker != nil {
		d.addTableCheckpointBlocker.remove(identifier)
	}
	task.Cancel()
	d.resendTaskMap.Delete(identifier)

	log.Info("cancel resend task",
		zap.Stringer("dispatcherID", d.id),
		zap.Any("identifier", identifier))

	if d.IsTableTriggerDispatcher() {
		d.pendingACKCount.Add(-1)
		d.tryDealWithHeldBlockEvent()
	}
}

func (d *BasicDispatcher) tryDealWithHeldBlockEvent() {
	// If there is a held DB/All block event, report it as soon as all resend tasks are ACKed.
	// For schedule-related non-blocking DDLs, the maintainer only ACKs after scheduling is done.
	// For schedule-related blocking DDLs, the maintainer will only begin dealing with them after there are
	// no pending scheduling tasks.
	// Thus, we ensure DB/All block events can generate correct range checkers.
	if d.pendingACKCount.Load() == 0 {
		if holding := d.popHoldingBlockEvent(); holding != nil {
			d.flushBlockedEventAndReportToMaintainer(holding)
		}
	} else if d.pendingACKCount.Load() < 0 {
		d.HandleError(errors.ErrDispatcherFailed.GenWithStackByArgs(
			fmt.Sprintf("pendingACKCount should not be negative, dispatcherID: %s, pendingACKCount: %d", d.id, d.pendingACKCount.Load()),
		))
	}
}

func (d *BasicDispatcher) holdBlockEvent(event commonEvent.BlockEvent) {
	d.holdingBlockEventMu.Lock()
	// The event stream is blocked by this block event, so at most one such event can be pending here.
	if d.holdingBlockEvent != nil {
		d.HandleError(errors.ErrDispatcherFailed.GenWithStackByArgs(
			"hold non-normal block event failed: holdingBlockEvent is already occupied",
		))
		d.holdingBlockEventMu.Unlock()
		return
	}

	d.holdingBlockEvent = event
	d.holdingBlockEventMu.Unlock()
	log.Info("dispatcher hold block event", zap.Stringer("dispatcherID", d.id), zap.Uint64("commitTs", event.GetCommitTs()))

	// double check here to avoid pendingACKCount becomes zero before we hold the event
	d.tryDealWithHeldBlockEvent()
}

func (d *BasicDispatcher) popHoldingBlockEvent() commonEvent.BlockEvent {
	d.holdingBlockEventMu.Lock()
	defer d.holdingBlockEventMu.Unlock()
	event := d.holdingBlockEvent
	d.holdingBlockEvent = nil
	if event != nil {
		log.Info("dispatcher pop the holding block event", zap.Stringer("dispatcherID", d.id), zap.Uint64("commitTs", event.GetCommitTs()))
	}
	return event
}

func (d *BasicDispatcher) reportBlockedEventToMaintainer(event commonEvent.BlockEvent) {
	if d.IsTableTriggerDispatcher() {
		// If this is a table trigger event dispatcher, we need to increment pendingACKCount
		// for any block event reported to the maintainer to track un-ACKed events.
		d.pendingACKCount.Add(1)
	}
	d.blockEventStatus.setBlockEvent(event, heartbeatpb.BlockStage_WAITING)
	identifier := BlockEventIdentifier{
		CommitTs:    event.GetCommitTs(),
		IsSyncPoint: event.GetType() == commonEvent.TypeSyncPointEvent,
	}
	// WAITING retries reuse this protobuf object, so clone mutable metadata once
	// here and keep resend on the same immutable payload.
	status := &heartbeatpb.TableSpanBlockStatus{
		ID: d.id.ToPB(),
		State: &heartbeatpb.State{
			IsBlocked:            true,
			BlockTs:              event.GetCommitTs(),
			BlockTables:          cloneInfluencedTablesPB(event.GetBlockedTables()),
			NeedDroppedTables:    cloneInfluencedTablesPB(event.GetNeedDroppedTables()),
			NeedAddedTables:      commonEvent.ToTablesPB(event.GetNeedAddedTables()),
			RouteTableAdmissions: d.routeTableAdmissionsForBlockState(event),
			UpdatedSchemas:       commonEvent.ToSchemaIDChangePB(event.GetUpdatedSchemas()),
			IsSyncPoint:          event.GetType() == commonEvent.TypeSyncPointEvent,
			Stage:                heartbeatpb.BlockStage_WAITING,
		},
		Mode: d.GetMode(),
	}
	d.resendTaskMap.Set(identifier, newResendTask(d, status, nil))
	d.offerBlockStatus(status)
}

func (d *BasicDispatcher) flushBlockedEventAndReportToMaintainer(event commonEvent.BlockEvent) {
	d.stageDDLProgress(event, "waiting_block_worker")
	d.sharedInfo.GetBlockEventExecutor().Submit(d, func() {
		failpoint.Inject("BlockOrWaitBeforeFlush", nil)
		d.stageDDLProgress(event, "flush_dml")
		if err := d.sink.FlushDMLBeforeBlock(event); err != nil {
			d.failDDLProgress(event, "flush_dml_failed", err)
			d.HandleError(err)
			return
		}
		failpoint.Inject("BlockAfterFlush", nil)
		d.stageDDLProgress(event, "waiting_maintainer_action")
		d.reportBlockedEventToMaintainer(event)
	})
}

// GetBlockEventStatus returns the current in-flight *blocking* barrier state for bootstrap.
//
// We only report statuses for events that actually block the event stream
// (multi-table DDLs, split-span DDLs, and syncpoints). Non-blocking DDLs report
// maintainer-side metadata updates through a separate ACK path; after maintainer
// failover, those updates are reconstructed from the table trigger dispatcher's
// startTs and the current route snapshot rather than from bootstrap block state.
func (d *BasicDispatcher) GetBlockEventStatus() *heartbeatpb.State {
	pendingEvent, blockStage := d.blockEventStatus.getEventAndStage()

	// we only need to report the block status for the ddl that block others and not finished.
	if pendingEvent == nil || !d.shouldBlock(pendingEvent) {
		return nil
	}

	return &heartbeatpb.State{
		IsBlocked:            true,
		BlockTs:              pendingEvent.GetCommitTs(),
		BlockTables:          pendingEvent.GetBlockedTables().ToPB(),
		NeedDroppedTables:    pendingEvent.GetNeedDroppedTables().ToPB(),
		NeedAddedTables:      commonEvent.ToTablesPB(pendingEvent.GetNeedAddedTables()),
		RouteTableAdmissions: d.routeTableAdmissionsForBlockState(pendingEvent),
		UpdatedSchemas:       commonEvent.ToSchemaIDChangePB(pendingEvent.GetUpdatedSchemas()),
		IsSyncPoint:          pendingEvent.GetType() == commonEvent.TypeSyncPointEvent,
		Stage:                blockStage,
	}
}

// ShouldPauseScan reports a syncpoint already being handled by this dispatcher.
// Redo dispatchers must keep scanning to advance the redo watermark.
func (d *BasicDispatcher) ShouldPauseScan() bool {
	if common.IsRedoMode(d.GetMode()) {
		return false
	}
	pending, stage := d.blockEventStatus.getEventAndStage()
	return pending != nil && pending.GetType() == commonEvent.TypeSyncPointEvent &&
		(stage == heartbeatpb.BlockStage_WAITING || stage == heartbeatpb.BlockStage_WRITING)
}

func (d *BasicDispatcher) Remove() {
	log.Panic("should not call this")
}

// TryClose should be called before Remove(), because the dispatcher may still wait the dispatcher status from maintainer.
// TryClose will return the watermark of current dispatcher, and return true when the dispatcher finished sending events to sink.
// DispatcherManager will clean the dispatcher info after Remove() is called.
func (d *BasicDispatcher) TryClose() (w heartbeatpb.Watermark, ok bool) {
	failpoint.Inject("NotReadyToCloseDispatcher", func() {
		failpoint.Return(w, false)
	})
	addTableCheckpointBlockerEmpty := d.addTableCheckpointBlocker == nil || d.addTableCheckpointBlocker.empty()
	// If sink is normal(not meet error), we need to wait all the events in sink to flushed downstream successfully
	// If sink is not normal, we can close the dispatcher immediately.
	if !d.sink.IsNormal() || (d.tableProgress.Empty() && addTableCheckpointBlockerEmpty && !d.duringHandleEvents.Load()) {
		w.CheckpointTs = d.GetCheckpointTs()
		w.ResolvedTs = d.GetResolvedTs()

		if d.IsTableTriggerDispatcher() && d.tableSchemaStore != nil {
			d.tableSchemaStore.Clear()
		}
		return w, true
	}
	return w, false
}

// GetCloseBlockerInfo returns the current close blockers for progress reporting.
func (d *BasicDispatcher) GetCloseBlockerInfo() CloseBlockerInfo {
	addTableCheckpointBlockerLen := 0
	if d.addTableCheckpointBlocker != nil {
		addTableCheckpointBlockerLen = d.addTableCheckpointBlocker.len()
	}
	return CloseBlockerInfo{
		SinkIsNormal:                 d.sink.IsNormal(),
		TableProgressEmpty:           d.tableProgress.Empty(),
		DuringHandleEvents:           d.duringHandleEvents.Load(),
		AddTableCheckpointBlockerLen: addTableCheckpointBlockerLen,
		TableProgressLen:             d.tableProgress.Len(),
		TableProgressMaxCommitTs:     d.tableProgress.MaxCommitTs(),
	}
}

// It removes the dispatcher from status dynamic stream to stop receiving status info from maintainer.
func (d *BasicDispatcher) removeDispatcher() {
	dispatcherStatusDS := GetDispatcherStatusDynamicStream()
	err := dispatcherStatusDS.RemovePath(d.id)
	if err != nil {
		log.Error("remove dispatcher from dynamic stream failed",
			zap.Stringer("changefeedID", d.sharedInfo.changefeedID),
			zap.Stringer("dispatcherID", d.id),
			zap.Uint64("checkpointTs", d.GetCheckpointTs()),
			zap.Uint64("resolvedTs", d.GetResolvedTs()),
			zap.Error(err))
	}

	// remove unfinished resend task
	identifiers := d.resendTaskMap.Keys()
	for _, identifier := range identifiers {
		d.cancelResendTask(identifier)
	}
}
