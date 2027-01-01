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
	"context"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/ticdc/downstreamadapter/sink"
	"github.com/pingcap/ticdc/downstreamadapter/syncpoint"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/routing"
	"github.com/pingcap/ticdc/utils/threadpool"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

var defaultAtomicity = config.DefaultAtomicityLevel()

func takeBlockStatusWithTimeout(
	t *testing.T,
	dispatcher *EventDispatcher,
	timeout time.Duration,
) (*heartbeatpb.TableSpanBlockStatus, bool) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	status := dispatcher.TakeBlockStatus(ctx)
	if status == nil {
		return nil, false
	}
	return status, true
}

func newTestSyncPointConfig() *syncpoint.SyncPointConfig {
	return &syncpoint.SyncPointConfig{
		SyncPointInterval:  5 * time.Second,
		SyncPointRetention: 10 * time.Minute,
	}
}

func newAddTableDDL(commitTs uint64, tableID int64) *commonEvent.DDLEvent {
	return &commonEvent.DDLEvent{
		FinishedTs: commitTs,
		StartTs:    commitTs,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{
			{
				SchemaID: 1,
				TableID:  tableID,
			},
		},
	}
}

func ackBlockEvent(dispatcher *EventDispatcher, commitTs uint64) {
	dispatcher.HandleDispatcherStatus(&heartbeatpb.DispatcherStatus{
		Ack: &heartbeatpb.ACK{
			CommitTs:    commitTs,
			IsSyncPoint: false,
		},
	})
}

func TestHasTableScheduleChanges(t *testing.T) {
	for _, tc := range []struct {
		name              string
		needAddedTables   []commonEvent.Table
		needDroppedTables *commonEvent.InfluencedTables
		expected          bool
	}{
		{
			name:     "no add drop payload",
			expected: false,
		},
		{
			name:            "empty add payload",
			needAddedTables: make([]commonEvent.Table, 0),
			expected:        false,
		},
		{
			name:            "non empty add payload",
			needAddedTables: []commonEvent.Table{{SchemaID: 1, TableID: 1}},
			expected:        true,
		},
		{
			name: "empty normal drop payload",
			needDroppedTables: &commonEvent.InfluencedTables{
				InfluenceType: commonEvent.InfluenceTypeNormal,
			},
			expected: false,
		},
		{
			name: "non empty normal drop payload",
			needDroppedTables: &commonEvent.InfluencedTables{
				InfluenceType: commonEvent.InfluenceTypeNormal,
				TableIDs:      []int64{1},
			},
			expected: true,
		},
		{
			name: "db drop payload",
			needDroppedTables: &commonEvent.InfluencedTables{
				InfluenceType: commonEvent.InfluenceTypeDB,
			},
			expected: true,
		},
		{
			name: "all drop payload",
			needDroppedTables: &commonEvent.InfluencedTables{
				InfluenceType: commonEvent.InfluenceTypeAll,
			},
			expected: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, hasTableScheduleChanges(tc.needAddedTables, tc.needDroppedTables))
		})
	}
}

func newTestSharedInfo(
	enableSplittableCheck bool,
	syncPointConfig *syncpoint.SyncPointConfig,
) *SharedInfo {
	return NewSharedInfo(
		common.NewChangefeedID(common.DefaultKeyspaceName),
		0,
		false,
		false,
		false,
		nil,
		nil,
		syncPointConfig,
		&defaultAtomicity,
		enableSplittableCheck,
		0,
		0,
		routing.Router{},
		make(chan *heartbeatpb.TableSpanStatus, 128),
		128,
		make(chan error, 1),
	)
}

func getCompleteTableSpanWithTableID(keyspaceID uint32, tableID int64) (*heartbeatpb.TableSpan, error) {
	tableSpan := &heartbeatpb.TableSpan{
		KeyspaceID: keyspaceID,
		TableID:    tableID,
	}
	startKey, endKey, err := common.GetKeyspaceTableRange(keyspaceID, tableSpan.TableID)
	if err != nil {
		return nil, err
	}
	tableSpan.StartKey = common.ToComparableKey(startKey)
	tableSpan.EndKey = common.ToComparableKey(endKey)
	return tableSpan, nil
}

func getTestingKeyspaceID() uint32 {
	if kerneltype.IsClassic() {
		return 0
	}
	return 1
}

func getCompleteTableSpan(keyspaceID uint32) (*heartbeatpb.TableSpan, error) {
	return getCompleteTableSpanWithTableID(keyspaceID, 1)
}

func getUncompleteTableSpan() *heartbeatpb.TableSpan {
	return &heartbeatpb.TableSpan{
		TableID: 1,
	}
}

func newDispatcherForTest(sink sink.Sink, tableSpan *heartbeatpb.TableSpan) *EventDispatcher {
	var redoTs atomic.Uint64
	redoTs.Store(math.MaxUint64)
	sharedInfo := newTestSharedInfo(false, newTestSyncPointConfig())
	return NewEventDispatcher(
		common.NewDispatcherID(),
		tableSpan,
		common.Ts(0), // startTs
		1,            // schemaID
		NewSchemaIDToDispatchers(),
		false,        // skipSyncpointAtStartTs
		false,        // skipDMLAsStartTs
		common.Ts(0), // pdTs
		sink,
		sharedInfo,
		false,
		&redoTs,
	)
}

var count atomic.Int32

func callback() {
	count.Add(1)
}

func TestTxnOrderDDLErrorReachesDispatcher(t *testing.T) {
	span := common.TableIDToComparableSpan(getTestingKeyspaceID(), 1)
	dispatcher := newDispatcherForTest(newDispatcherTestSink(t, common.MysqlSinkType).Sink(), &span)
	validationErr := errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
		"sink.mysql-config.txn-order-tables does not support partitioned table test.ordered")
	ddl := &commonEvent.DDLEvent{
		FinishedTs: dispatcher.startTs + 1,
		Err:        errors.WrapChangefeedUnretryableErr(validationErr).Error(),
	}
	require.True(t, dispatcher.handleEvents([]DispatcherEvent{{Event: ddl}}, func() {
		t.Fatal("a validation error must not wake the dispatcher")
	}))
	select {
	case err := <-dispatcher.sharedInfo.errCh:
		require.ErrorContains(t, err, "txn-order-tables does not support partitioned table")
		require.True(t, errors.ShouldFailChangefeed(err))
	default:
		t.Fatal("expected the validation failure in the dispatcher error channel")
	}
}

func TestDispatcherActivationAtStartTs(t *testing.T) {
	for _, tc := range []struct {
		name            string
		startTs         uint64
		targetTs        uint64
		activateAtStart bool
	}{
		{name: "at target", startTs: 100, targetTs: 100, activateAtStart: true},
		{name: "before target", startTs: 100, targetTs: 200},
		{name: "unbounded", startTs: 0, targetTs: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			span := common.TableIDToComparableSpan(getTestingKeyspaceID(), 1)
			d := newDispatcherForTest(newDispatcherTestSink(t, common.MysqlSinkType).Sink(), &span)
			d.SetStartTs(tc.startTs)
			d.sharedInfo.targetTs = tc.targetTs
			statuses := d.sharedInfo.GetStatusesChan()
			from := node.NewID()
			sendResolved := func(ts uint64) {
				event := commonEvent.NewResolvedEvent(ts, d.GetId(), 1)
				d.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&from, event)}, func() {})
			}

			sendResolved(tc.startTs)
			if !tc.activateAtStart {
				require.Equal(t, heartbeatpb.ComponentState_Initializing, d.GetComponentStatus())
				require.Empty(t, statuses)
				sendResolved(tc.startTs + 1)
			}
			require.Equal(t, heartbeatpb.ComponentState_Working, d.GetComponentStatus())
			defer d.Remove()
			require.Len(t, statuses, 1)
			status := <-statuses
			require.Equal(t, heartbeatpb.ComponentState_Working, status.ComponentStatus)
			if tc.activateAtStart {
				require.Equal(t, tc.targetTs, status.CheckpointTs)
				// Repeated terminal watermarks must not report Working again.
				sendResolved(tc.startTs)
				require.Empty(t, statuses)
			}
		})
	}
}

// test different events can be correctly handled by the dispatcher
func TestDispatcherHandleEvents(t *testing.T) {
	count.Swap(0)
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	ddlJob := helper.DDL2Job("create table t(id int primary key, v int)")
	require.NotNil(t, ddlJob)

	dmlEvent := helper.DML2Event("test", "t", "insert into t values(1, 1)")
	require.NotNil(t, dmlEvent)
	dmlEvent.CommitTs = 2
	dmlEvent.Length = 1

	tableInfo := dmlEvent.TableInfo

	testSink := newDispatcherTestSink(t, common.MysqlSinkType)
	tableSpan, err := getCompleteTableSpan(getTestingKeyspaceID())
	require.NoError(t, err)
	dispatcher := newDispatcherForTest(testSink.Sink(), tableSpan)
	require.Equal(t, uint64(0), dispatcher.GetCheckpointTs())
	require.Equal(t, uint64(0), dispatcher.GetResolvedTs())
	tableProgress := dispatcher.tableProgress

	checkpointTs, isEmpty := tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(0), checkpointTs)

	// ===== dml event =====
	nodeID := node.NewID()
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dmlEvent)}, callback)
	require.Equal(t, true, block)
	require.Equal(t, 1, len(testSink.GetDMLs()))

	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, false, isEmpty)
	require.Equal(t, uint64(1), checkpointTs)
	require.Equal(t, int32(0), count.Load())

	// flush
	testSink.FlushDMLs()
	require.Equal(t, 0, len(testSink.GetDMLs()))
	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(1), checkpointTs)
	require.Equal(t, int32(1), count.Load())

	// ===== ddl event =====
	// 1. non-block ddl event, and don't need to communicate with maintainer
	ddlEvent := &commonEvent.DDLEvent{
		FinishedTs: 2,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		TableInfo: tableInfo,
	}

	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent)}, callback)
	require.Equal(t, true, block)
	require.Equal(t, 0, len(testSink.GetDMLs()))
	// The block event is written by the async block event executor and reports
	// completion through the post-flush callback, so wait for that signal.
	require.Eventually(t, func() bool {
		return count.Load() == int32(2)
	}, 3*time.Second, 100*time.Millisecond)
	// no pending event
	blockPendingEvent, blockStage := dispatcher.blockEventStatus.getEventAndStage()
	require.Nil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_NONE)

	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(1), checkpointTs)
	require.Equal(t, int32(2), count.Load())

	// 2.1 non-block ddl event, but need to communicate with maintainer(drop table)
	ddlEvent21 := &commonEvent.DDLEvent{
		FinishedTs: 3,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedDroppedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{1},
		},
		TableInfo: tableInfo,
	}
	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent21)}, callback)
	require.Equal(t, true, block)
	require.Equal(t, 0, len(testSink.GetDMLs()))
	require.Eventually(t, func() bool {
		return count.Load() == int32(3) && dispatcher.resendTaskMap.Len() == 1
	}, 3*time.Second, 100*time.Millisecond)
	// no pending event
	blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
	require.Nil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_NONE)

	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(2), checkpointTs)
	require.Equal(t, int32(3), count.Load())

	require.Equal(t, 1, dispatcher.resendTaskMap.Len())

	// receive the ack info
	dispatcherStatus := &heartbeatpb.DispatcherStatus{
		Ack: &heartbeatpb.ACK{
			CommitTs:    ddlEvent21.FinishedTs,
			IsSyncPoint: false,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Equal(t, 0, dispatcher.resendTaskMap.Len())

	// 2.2 block ddl event, but need to communicate with maintainer(add table)
	ddlEvent2 := &commonEvent.DDLEvent{
		FinishedTs: 4,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{
			{
				SchemaID: 1,
				TableID:  1,
			},
		},
		TableInfo: tableInfo,
	}
	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent2)}, callback)
	require.Equal(t, true, block)
	require.Equal(t, 0, len(testSink.GetDMLs()))
	require.Eventually(t, func() bool {
		return count.Load() == int32(4) && dispatcher.resendTaskMap.Len() == 1
	}, 3*time.Second, 100*time.Millisecond)
	// no pending event
	blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
	require.Nil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_NONE)
	// but block dispatcher checkpoint until ack
	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(3), checkpointTs)
	require.Equal(t, uint64(3), dispatcher.GetCheckpointTs())
	require.Equal(t, int32(4), count.Load())

	require.Equal(t, 1, dispatcher.resendTaskMap.Len())

	// receive the ack info
	// ack for previous ddl event, not cancel this task
	dispatcherStatusPrev := &heartbeatpb.DispatcherStatus{
		Ack: &heartbeatpb.ACK{
			CommitTs:    ddlEvent.FinishedTs,
			IsSyncPoint: false,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatusPrev)
	require.Equal(t, 1, dispatcher.resendTaskMap.Len())

	dispatcherStatus = &heartbeatpb.DispatcherStatus{
		Ack: &heartbeatpb.ACK{
			CommitTs:    ddlEvent2.FinishedTs,
			IsSyncPoint: false,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Equal(t, 0, dispatcher.resendTaskMap.Len())

	// release the checkpoint blocker when receiving the ack
	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(3), checkpointTs)
	require.Equal(t, uint64(3), dispatcher.GetCheckpointTs())

	// 3. block ddl event
	ddlEvent3 := &commonEvent.DDLEvent{
		FinishedTs: 5,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0, 1},
		},
		TableInfo: tableInfo,
	}
	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent3)}, callback)
	require.Equal(t, true, block)
	require.Equal(t, 0, len(testSink.GetDMLs()))
	// The dispatcher reports the block status after it decides to hold the ddl,
	// waiting for it is enough to know the ddl was not written to the sink.
	require.Eventually(t, func() bool {
		blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
		return blockPendingEvent != nil && blockStage == heartbeatpb.BlockStage_WAITING &&
			dispatcher.resendTaskMap.Len() == 1
	}, 3*time.Second, 100*time.Millisecond)
	// pending event
	require.NotNil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_WAITING)

	// the ddl is not available for write to sink
	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(3), checkpointTs)
	require.Equal(t, int32(4), count.Load())

	require.Equal(t, 1, dispatcher.resendTaskMap.Len())

	// receive the ack info
	dispatcherStatus = &heartbeatpb.DispatcherStatus{
		Ack: &heartbeatpb.ACK{
			CommitTs:    ddlEvent3.FinishedTs,
			IsSyncPoint: false,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Equal(t, 0, dispatcher.resendTaskMap.Len())
	// pending event
	blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
	require.NotNil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_WAITING)

	// the ddl is still not available for write to sink
	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(3), checkpointTs)

	// receive the action info
	dispatcherStatus = &heartbeatpb.DispatcherStatus{
		Action: &heartbeatpb.DispatcherAction{
			Action:      heartbeatpb.Action(2),
			CommitTs:    ddlEvent3.FinishedTs,
			IsSyncPoint: false,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Eventually(t, func() bool {
		blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
		if blockPendingEvent == nil || blockStage != heartbeatpb.BlockStage_WAITING {
			return false
		}
		checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
		if !isEmpty || checkpointTs != uint64(3) {
			return false
		}
		return count.Load() == int32(4)
	}, 5*time.Second, 10*time.Millisecond)

	// receive the write action info
	dispatcherStatus = &heartbeatpb.DispatcherStatus{
		Action: &heartbeatpb.DispatcherAction{
			Action:      heartbeatpb.Action_Write,
			CommitTs:    ddlEvent3.FinishedTs,
			IsSyncPoint: false,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Eventually(t, func() bool {
		checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
		if !isEmpty || checkpointTs != uint64(4) {
			return false
		}
		blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
		if blockPendingEvent != nil || blockStage != heartbeatpb.BlockStage_NONE {
			return false
		}
		return count.Load() == int32(5)
	}, 5*time.Second, 10*time.Millisecond)

	// ===== sync point event =====

	syncPointEvent := &commonEvent.SyncPointEvent{
		CommitTs: 6,
	}
	var pausedAtSyncPointWake atomic.Bool
	pausedAtSyncPointWake.Store(true)
	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, syncPointEvent)}, func() {
		pausedAtSyncPointWake.Store(dispatcher.ShouldPauseScan())
		callback()
	})
	require.Equal(t, true, block)
	require.Eventually(t, func() bool {
		blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
		return blockPendingEvent != nil && blockStage == heartbeatpb.BlockStage_WAITING
	}, 3*time.Second, 100*time.Millisecond)
	require.Equal(t, 0, len(testSink.GetDMLs()))
	// pending event
	blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
	require.NotNil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_WAITING)

	require.True(t, dispatcher.ShouldPauseScan())
	// not available for write to sink
	checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
	require.Equal(t, true, isEmpty)
	require.Equal(t, uint64(4), checkpointTs)

	// receive the ack info
	dispatcherStatus = &heartbeatpb.DispatcherStatus{
		Ack: &heartbeatpb.ACK{
			CommitTs:    syncPointEvent.GetCommitTs(),
			IsSyncPoint: true,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Equal(t, 0, dispatcher.resendTaskMap.Len())
	// pending event
	blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
	require.NotNil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_WAITING)

	// receive the action info
	dispatcherStatus = &heartbeatpb.DispatcherStatus{
		Action: &heartbeatpb.DispatcherAction{
			Action:      heartbeatpb.Action_Pass,
			CommitTs:    syncPointEvent.GetCommitTs(),
			IsSyncPoint: true,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Eventually(t, func() bool {
		checkpointTs, isEmpty = tableProgress.GetCheckpointTs()
		if !isEmpty || checkpointTs != uint64(5) {
			return false
		}
		return count.Load() == int32(6)
	}, 5*time.Second, 10*time.Millisecond)

	require.False(t, pausedAtSyncPointWake.Load(), "successful Pass must clear the pause before Wake")
	require.False(t, dispatcher.ShouldPauseScan())

	// ===== resolved event =====
	checkpointTs = dispatcher.GetCheckpointTs()
	require.Equal(t, uint64(5), checkpointTs)
	resolvedEvent := commonEvent.ResolvedEvent{
		ResolvedTs: 7,
	}
	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, resolvedEvent)}, callback)
	require.Equal(t, false, block)
	require.Equal(t, 0, len(testSink.GetDMLs()))
	require.Equal(t, uint64(7), dispatcher.GetResolvedTs())
	checkpointTs = dispatcher.GetCheckpointTs()
	require.Equal(t, uint64(7), checkpointTs)
	t.Run("cloud storage wake callback after batch enqueue", verifyDMLWakeCallbackStorageAfterBatchEnqueue)
}

func TestBlockingDDLFlushBeforeWaitingAndWriteDoesNotFlushAgain(t *testing.T) {
	keyspaceID := getTestingKeyspaceID()
	tableSpan := getUncompleteTableSpan()
	tableSpan.KeyspaceID = keyspaceID
	mockSink := newDispatcherTestSink(t, common.MysqlSinkType)

	var flushCalls atomic.Int32
	flushStarted := make(chan struct{}, 1)
	flushRelease := make(chan struct{})
	mockSink.SetFlushBeforeBlockHook(func(event commonEvent.BlockEvent) error {
		if event.GetCommitTs() != 10 {
			return nil
		}
		if flushCalls.Add(1) == 1 {
			select {
			case flushStarted <- struct{}{}:
			default:
			}
			<-flushRelease
		}
		return nil
	})

	dispatcher := newDispatcherForTest(mockSink.Sink(), tableSpan)
	nodeID := node.NewID()
	ddlEvent := &commonEvent.DDLEvent{
		FinishedTs: 10,
		StartTs:    10,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{1},
		},
	}

	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent)}, func() {})
	require.True(t, block)

	select {
	case <-flushStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "expected local flush to start for blocking DDL")
	}

	pendingEvent, blockStage := dispatcher.blockEventStatus.getEventAndStage()
	require.Nil(t, pendingEvent)
	require.Equal(t, heartbeatpb.BlockStage_NONE, blockStage)

	msg, ok := takeBlockStatusWithTimeout(t, dispatcher, 200*time.Millisecond)
	require.False(t, ok, "unexpected block status before local flush finishes: %v", msg)

	close(flushRelease)

	msg, ok = takeBlockStatusWithTimeout(t, dispatcher, time.Second)
	require.True(t, ok, "expected blocking DDL to enter WAITING after local flush")
	require.True(t, msg.State.IsBlocked)
	require.Equal(t, uint64(10), msg.State.BlockTs)
	require.Equal(t, heartbeatpb.BlockStage_WAITING, msg.State.Stage)

	pendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
	require.Same(t, ddlEvent, pendingEvent)
	require.Equal(t, heartbeatpb.BlockStage_WAITING, blockStage)
	require.Equal(t, int32(1), flushCalls.Load())

	await := dispatcher.HandleDispatcherStatus(&heartbeatpb.DispatcherStatus{
		Action: &heartbeatpb.DispatcherAction{
			Action:      heartbeatpb.Action_Write,
			CommitTs:    ddlEvent.FinishedTs,
			IsSyncPoint: false,
		},
	})
	require.True(t, await)

	msg, ok = takeBlockStatusWithTimeout(t, dispatcher, time.Second)
	require.True(t, ok, "expected DONE after write action")
	require.True(t, msg.State.IsBlocked)
	require.Equal(t, uint64(10), msg.State.BlockTs)
	require.Equal(t, heartbeatpb.BlockStage_DONE, msg.State.Stage)

	require.Eventually(t, func() bool {
		pendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
		return pendingEvent == nil && blockStage == heartbeatpb.BlockStage_NONE
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, int32(1), flushCalls.Load())
}

func TestDispatcherIgnoresStaleIgnoredBlockStatus(t *testing.T) {
	tableSpan := getUncompleteTableSpan()
	tableSpan.KeyspaceID = getTestingKeyspaceID()
	dispatcher := newDispatcherForTest(newDispatcherTestSink(t, common.MysqlSinkType).Sink(), tableSpan)

	previousScheduler := GetDispatcherTaskScheduler()
	taskScheduler := threadpool.NewThreadPool(1)
	SetDispatcherTaskScheduler(taskScheduler)
	defer func() {
		SetDispatcherTaskScheduler(previousScheduler)
		taskScheduler.Stop()
	}()

	ddlEvent := &commonEvent.DDLEvent{
		FinishedTs: 30,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{1},
		},
	}
	dispatcher.blockEventStatus.setBlockEvent(ddlEvent, heartbeatpb.BlockStage_WRITING)
	identifier := BlockEventIdentifier{CommitTs: ddlEvent.FinishedTs}
	dispatcher.resendTaskMap.Set(identifier, newResendTask(
		dispatcher,
		&heartbeatpb.TableSpanBlockStatus{
			ID: dispatcher.id.ToPB(),
			State: &heartbeatpb.State{
				IsBlocked:   true,
				BlockTs:     ddlEvent.GetCommitTs(),
				BlockTables: cloneInfluencedTablesPB(ddlEvent.GetBlockedTables()),
				IsSyncPoint: false,
				Stage:       heartbeatpb.BlockStage_WAITING,
			},
			Mode: dispatcher.GetMode(),
		},
		nil,
	))
	defer dispatcher.cancelResendTask(identifier)

	await := dispatcher.HandleDispatcherStatus(&heartbeatpb.DispatcherStatus{
		IgnoredBlockStatus: &heartbeatpb.IgnoredBlockStatus{
			CommitTs: ddlEvent.FinishedTs,
		},
	})
	require.False(t, await)

	if msg, ok := takeBlockStatusWithTimeout(t, dispatcher, 200*time.Millisecond); ok {
		require.FailNow(t, "unexpected fast retry for stale ignored block status", "msg=%v", msg)
	}
}

// Test that an incomplete table span handles DDL events correctly.
func TestIncompleteSpanDispatcher(t *testing.T) {
	count.Swap(0)
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	ddlJob := helper.DDL2Job("create table t(id int primary key, v int)")
	require.NotNil(t, ddlJob)

	testSink := newDispatcherTestSink(t, common.MysqlSinkType)
	tableSpan := getUncompleteTableSpan()
	dispatcher := newDispatcherForTest(testSink.Sink(), tableSpan)

	dmlEvent := helper.DML2Event("test", "t", "insert into t values(1, 1)")
	require.NotNil(t, dmlEvent)
	tableInfo := dmlEvent.TableInfo

	// basic ddl event
	ddlEvent := &commonEvent.DDLEvent{
		FinishedTs: 2,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		TableInfo: tableInfo,
	}

	nodeID := node.NewID()
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent)}, callback)
	require.Equal(t, true, block)
	require.Eventually(t, func() bool {
		pendingEvent, stage := dispatcher.blockEventStatus.getEventAndStage()
		return pendingEvent != nil && stage == heartbeatpb.BlockStage_WAITING &&
			dispatcher.resendTaskMap.Len() == 1
	}, 3*time.Second, 100*time.Millisecond)
	// pending event
	blockPendingEvent, blockStage := dispatcher.blockEventStatus.getEventAndStage()
	require.NotNil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_WAITING)
	require.Equal(t, 1, dispatcher.resendTaskMap.Len())

	checkpointTs := dispatcher.GetCheckpointTs()
	require.Equal(t, uint64(0), checkpointTs)
	require.Equal(t, int32(0), count.Load())

	// receive the ack info
	dispatcherStatus := &heartbeatpb.DispatcherStatus{
		Ack: &heartbeatpb.ACK{
			CommitTs:    ddlEvent.FinishedTs,
			IsSyncPoint: false,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Equal(t, 0, dispatcher.resendTaskMap.Len())
	// pending event
	blockPendingEvent, blockStage = dispatcher.blockEventStatus.getEventAndStage()
	require.NotNil(t, blockPendingEvent)
	require.Equal(t, blockStage, heartbeatpb.BlockStage_WAITING)

	// the ddl is still not available for write to sink
	checkpointTs = dispatcher.GetCheckpointTs()
	require.Equal(t, uint64(0), checkpointTs)
	require.Equal(t, int32(0), count.Load())

	// receive the action info
	dispatcherStatus = &heartbeatpb.DispatcherStatus{
		Action: &heartbeatpb.DispatcherAction{
			Action:      heartbeatpb.Action_Write,
			CommitTs:    ddlEvent.FinishedTs,
			IsSyncPoint: false,
		},
	}
	dispatcher.HandleDispatcherStatus(dispatcherStatus)
	require.Eventually(t, func() bool {
		checkpointTs = dispatcher.GetCheckpointTs()
		return checkpointTs == uint64(1) && count.Load() == int32(1)
	}, 5*time.Second, 10*time.Millisecond)
}

func TestTableTriggerEventDispatcherInMysql(t *testing.T) {
	count.Swap(0)

	ddlTableSpan := common.KeyspaceDDLSpan(common.DefaultKeyspaceID)
	testSink := newDispatcherTestSink(t, common.MysqlSinkType)
	tableTriggerEventDispatcher := newDispatcherForTest(testSink.Sink(), ddlTableSpan)
	require.Nil(t, tableTriggerEventDispatcher.tableSchemaStore)

	ok, err := tableTriggerEventDispatcher.InitializeTableSchemaStore([]*heartbeatpb.SchemaInfo{})
	require.NoError(t, err)
	require.True(t, ok)

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	ddlJob := helper.DDL2Job("create table t(id int primary key, v int)")
	require.NotNil(t, ddlJob)

	dmlEvent := helper.DML2Event("test", "t", "insert into t values(1, 1)")
	require.NotNil(t, dmlEvent)
	tableInfo := dmlEvent.TableInfo

	// basic ddl event(non-block)
	ddlEvent := &commonEvent.DDLEvent{
		FinishedTs: 2,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		TableInfo: tableInfo,
	}

	nodeID := node.NewID()
	block := tableTriggerEventDispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent)}, callback)
	require.Equal(t, true, block)
	require.Eventually(t, func() bool {
		return count.Load() == int32(1)
	}, 3*time.Second, 100*time.Millisecond)
	// no pending event
	blockPendingEvent := tableTriggerEventDispatcher.blockEventStatus.getEvent()
	require.Nil(t, blockPendingEvent)
	require.Equal(t, int32(1), count.Load())

	tableIds := tableTriggerEventDispatcher.tableSchemaStore.GetAllTableIds()
	require.Equal(t, 1, len(tableIds))
	require.Equal(t, int64(0), tableIds[0])

	// ddl influences tableSchemaStore
	ddlEvent = &commonEvent.DDLEvent{
		FinishedTs: 4,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{
			{
				SchemaID: 1,
				TableID:  1,
			},
		},
		TableNameChange: &commonEvent.TableNameChange{
			AddName: []commonEvent.SchemaTableName{
				{
					SchemaName: "test",
					TableName:  "t1",
				},
			},
		},
		TableInfo: tableInfo,
	}

	block = tableTriggerEventDispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent)}, callback)
	require.Equal(t, true, block)
	require.Eventually(t, func() bool {
		return count.Load() == int32(2)
	}, 3*time.Second, 100*time.Millisecond)
	// no pending event
	blockPendingEvent = tableTriggerEventDispatcher.blockEventStatus.getEvent()
	require.Nil(t, blockPendingEvent)
	require.Equal(t, int32(2), count.Load())

	tableIds = tableTriggerEventDispatcher.tableSchemaStore.GetAllTableIds()
	require.Equal(t, int(2), len(tableIds))
	require.Equal(t, int64(1), tableIds[0])
	require.Equal(t, int64(0), tableIds[1])
}

func TestTableTriggerEventDispatcherInKafka(t *testing.T) {
	count.Swap(0)

	ddlTableSpan := common.KeyspaceDDLSpan(common.DefaultKeyspaceID)
	testSink := newDispatcherTestSink(t, common.KafkaSinkType)
	tableTriggerEventDispatcher := newDispatcherForTest(testSink.Sink(), ddlTableSpan)
	require.Nil(t, tableTriggerEventDispatcher.tableSchemaStore)

	ok, err := tableTriggerEventDispatcher.InitializeTableSchemaStore([]*heartbeatpb.SchemaInfo{})
	require.NoError(t, err)
	require.True(t, ok)

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	ddlJob := helper.DDL2Job("create table t(id int primary key, v int)")
	require.NotNil(t, ddlJob)

	dmlEvent := helper.DML2Event("test", "t", "insert into t values(1, 1)")
	require.NotNil(t, dmlEvent)
	tableInfo := dmlEvent.TableInfo

	// basic ddl event(non-block)
	ddlEvent := &commonEvent.DDLEvent{
		FinishedTs: 2,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		TableInfo: tableInfo,
	}

	nodeID := node.NewID()
	block := tableTriggerEventDispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent)}, callback)
	require.Equal(t, true, block)
	require.Eventually(t, func() bool {
		return count.Load() == int32(1)
	}, 3*time.Second, 100*time.Millisecond)
	// no pending event
	blockPendingEvent := tableTriggerEventDispatcher.blockEventStatus.getEvent()
	require.Nil(t, blockPendingEvent)
	require.Equal(t, int32(1), count.Load())

	tableNames := tableTriggerEventDispatcher.tableSchemaStore.GetAllTableNames(2)
	require.Equal(t, int(0), len(tableNames))

	// ddl influences tableSchemaStore
	ddlEvent = &commonEvent.DDLEvent{
		FinishedTs: 4,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{
			{
				SchemaID: 1,
				TableID:  1,
			},
		},
		TableNameChange: &commonEvent.TableNameChange{
			AddName: []commonEvent.SchemaTableName{
				{
					SchemaName: "test",
					TableName:  "t1",
				},
			},
		},
		TableInfo: tableInfo,
	}

	block = tableTriggerEventDispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddlEvent)}, callback)
	require.Equal(t, true, block)
	require.Eventually(t, func() bool {
		return count.Load() == int32(2)
	}, 3*time.Second, 100*time.Millisecond)
	// no pending event
	blockPendingEvent = tableTriggerEventDispatcher.blockEventStatus.getEvent()
	require.Nil(t, blockPendingEvent)
	require.Equal(t, int32(2), count.Load())

	tableNames = tableTriggerEventDispatcher.tableSchemaStore.GetAllTableNames(3)
	require.Equal(t, int(0), len(tableNames))
	tableNames = tableTriggerEventDispatcher.tableSchemaStore.GetAllTableNames(4)
	require.Equal(t, int(1), len(tableNames))
	require.Equal(t, commonEvent.SchemaTableName{SchemaName: "test", TableName: "t1"}, *tableNames[0])
}

// ensure the dispatcher will be closed when no dml events is in sink
func TestDispatcherClose(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	ddlJob := helper.DDL2Job("create table t(id int primary key, v int)")
	require.NotNil(t, ddlJob)

	dmlEvent := helper.DML2Event("test", "t", "insert into t values(1, 1)")
	require.NotNil(t, dmlEvent)
	dmlEvent.CommitTs = 2
	dmlEvent.Length = 1

	{
		testSink := newDispatcherTestSink(t, common.MysqlSinkType)
		tableSpan, err := getCompleteTableSpan(getTestingKeyspaceID())
		require.NoError(t, err)
		dispatcher := newDispatcherForTest(testSink.Sink(), tableSpan)

		// ===== dml event =====
		nodeID := node.NewID()
		dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dmlEvent)}, callback)

		_, ok := dispatcher.TryClose()
		require.Equal(t, false, ok)

		// flush
		testSink.FlushDMLs()

		watermark, ok := dispatcher.TryClose()
		require.Equal(t, true, ok)
		require.Equal(t, uint64(1), watermark.CheckpointTs)
		require.Equal(t, uint64(0), watermark.ResolvedTs)
	}

	// test sink is not normal
	{
		testSink := newDispatcherTestSink(t, common.MysqlSinkType)
		tableSpan, err := getCompleteTableSpan(getTestingKeyspaceID())
		require.NoError(t, err)
		dispatcher := newDispatcherForTest(testSink.Sink(), tableSpan)

		// ===== dml event =====
		nodeID := node.NewID()
		dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dmlEvent)}, callback)

		_, ok := dispatcher.TryClose()
		require.Equal(t, false, ok)

		testSink.SetIsNormal(false)

		watermark, ok := dispatcher.TryClose()
		require.Equal(t, true, ok)
		require.Equal(t, uint64(1), watermark.CheckpointTs)
		require.Equal(t, uint64(0), watermark.ResolvedTs)
	}
}

// TestBatchDMLEventsPartialFlush tests that wakeCallback is called correctly
// when DML events are flushed partially in multiple batches.
func TestBatchDMLEventsPartialFlush(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	ddlJob := helper.DDL2Job("create table t(id int primary key, v int)")
	require.NotNil(t, ddlJob)

	// Create multiple DML events with different commit timestamps
	dmlEvent1 := helper.DML2Event("test", "t", "insert into t values(1, 1)")
	require.NotNil(t, dmlEvent1)
	dmlEvent1.CommitTs = 10
	dmlEvent1.Length = 1

	dmlEvent2 := helper.DML2Event("test", "t", "insert into t values(2, 2)")
	require.NotNil(t, dmlEvent2)
	dmlEvent2.CommitTs = 11
	dmlEvent2.Length = 1

	dmlEvent3 := helper.DML2Event("test", "t", "insert into t values(3, 3)")
	require.NotNil(t, dmlEvent3)
	dmlEvent3.CommitTs = 12
	dmlEvent3.Length = 1

	testSink := newDispatcherTestSink(t, common.MysqlSinkType)
	tableSpan, err := getCompleteTableSpan(getTestingKeyspaceID())
	require.NoError(t, err)
	dispatcher := newDispatcherForTest(testSink.Sink(), tableSpan)

	nodeID := node.NewID()
	var callbackCalled atomic.Bool
	dispatcherEvents := []DispatcherEvent{
		NewDispatcherEvent(&nodeID, dmlEvent1),
		NewDispatcherEvent(&nodeID, dmlEvent2),
		NewDispatcherEvent(&nodeID, dmlEvent3),
	}

	require.NoError(t, failpoint.Enable("github.com/pingcap/ticdc/downstreamadapter/dispatcher/BlockAddDMLEvents", `pause`))
	failpointEnabled := true
	defer func() {
		if failpointEnabled {
			require.NoError(t, failpoint.Disable("github.com/pingcap/ticdc/downstreamadapter/dispatcher/BlockAddDMLEvents"))
		}
	}()

	resultCh := make(chan bool, 1)
	go func() {
		resultCh <- dispatcher.HandleEvents(dispatcherEvents, func() {
			callbackCalled.Store(true)
		})
	}()

	require.Eventually(t, func() bool {
		return len(testSink.GetDMLs()) == 1
	}, 5*time.Second, 10*time.Millisecond)

	testSink.FlushDMLs()
	require.False(t, callbackCalled.Load())

	require.NoError(t, failpoint.Disable("github.com/pingcap/ticdc/downstreamadapter/dispatcher/BlockAddDMLEvents"))
	failpointEnabled = false

	require.Eventually(t, func() bool {
		return len(testSink.GetDMLs()) == 2
	}, 5*time.Second, 10*time.Millisecond)

	testSink.FlushDMLs()
	require.Eventually(t, func() bool {
		return callbackCalled.Load()
	}, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		return len(testSink.GetDMLs()) == 0
	}, 5*time.Second, 10*time.Millisecond)
	require.True(t, <-resultCh)
	require.True(t, dispatcher.tableProgress.Empty())
}

func verifyDMLWakeCallbackStorageAfterBatchEnqueue(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	ddlJob := helper.DDL2Job("create table t(id int primary key, v int)")
	require.NotNil(t, ddlJob)

	buildDMLEvent := func(commitTs uint64) *commonEvent.DMLEvent {
		event := helper.DML2Event(
			"test",
			"t",
			fmt.Sprintf("insert into t values(%d, %d)", commitTs, commitTs),
		)
		require.NotNil(t, event)
		event.CommitTs = commitTs
		return event
	}

	testSink := newDispatcherTestSink(t, common.CloudStorageSinkType)
	tableSpan, err := getCompleteTableSpan(getTestingKeyspaceID())
	require.NoError(t, err)
	dispatcher := newDispatcherForTest(testSink.Sink(), tableSpan)

	dmlEvent1 := buildDMLEvent(110)
	dmlEvent2 := buildDMLEvent(111)
	dmlEvent3 := buildDMLEvent(112)
	nodeID := node.NewID()
	dispatcherEvents := []DispatcherEvent{
		NewDispatcherEvent(&nodeID, dmlEvent1),
		NewDispatcherEvent(&nodeID, dmlEvent2),
		NewDispatcherEvent(&nodeID, dmlEvent3),
	}

	var callbackCalled atomic.Bool
	block := dispatcher.HandleEvents(dispatcherEvents, func() {
		callbackCalled.Store(true)
	})
	require.True(t, block)
	require.False(t, callbackCalled.Load())

	capturedDMLs := testSink.GetDMLs()
	require.Len(t, capturedDMLs, 3)

	capturedDMLs[0].PostEnqueue()
	require.False(t, callbackCalled.Load())

	capturedDMLs[1].PostEnqueue()
	require.False(t, callbackCalled.Load())

	capturedDMLs[2].PostEnqueue()
	require.True(t, callbackCalled.Load())
}

// TestDispatcherSplittableCheck tests that a split table dispatcher with enableSplittableCheck=true
// correctly reports an error when receiving a DDL that breaks splittable
func TestDispatcherSplittableCheck(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	// Create a table with primary key and unique key (not splittable)
	ddlJob := helper.DDL2Job("CREATE TABLE t (id INT PRIMARY KEY, email VARCHAR(100) UNIQUE)")
	require.NotNil(t, ddlJob)

	// Get table info from the DDL job
	tableInfo := helper.GetModelTableInfo(ddlJob)
	require.NotNil(t, tableInfo)

	// Convert to common.TableInfo
	commonTableInfo := common.WrapTableInfo("test", tableInfo)
	require.NotNil(t, commonTableInfo)

	// Verify that this table is not splittable
	require.False(t, commonEvent.IsSplitable(commonTableInfo))

	// Create a mock sink
	testSink := newDispatcherTestSink(t, common.MysqlSinkType)

	// Create an incomplete table span (split table)
	tableSpan := getUncompleteTableSpan()

	// Create shared info with enableSplittableCheck=true
	sharedInfo := newTestSharedInfo(true, newTestSyncPointConfig())

	// Create dispatcher with the split table span
	var redoTs atomic.Uint64
	redoTs.Store(math.MaxUint64)
	dispatcher := NewEventDispatcher(
		common.NewDispatcherID(),
		tableSpan,
		common.Ts(0), // startTs
		1,            // schemaID
		NewSchemaIDToDispatchers(),
		false,        // skipSyncpointAtStartTs
		false,        // skipDMLAsStartTs
		common.Ts(0), // pdTs
		testSink.Sink(),
		sharedInfo,
		false,
		&redoTs,
	)

	// Verify that the dispatcher is not a complete table (it's split)
	require.False(t, dispatcher.isCompleteTable)

	// Create a DDL event that will break splittable
	ddlEvent := &commonEvent.DDLEvent{
		FinishedTs: 2,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{1},
		},
		TableInfo: commonTableInfo,
		Query:     "ALTER TABLE t ADD COLUMN new_col INT",
	}

	// Create dispatcher event
	nodeID := node.NewID()
	dispatcherEvent := NewDispatcherEvent(&nodeID, ddlEvent)

	// Create a channel to capture errors
	errCh := make(chan error, 1)

	// Replace the error channel in shared info to capture errors
	dispatcher.sharedInfo.errCh = errCh

	// Handle the DDL event
	block := dispatcher.HandleEvents([]DispatcherEvent{dispatcherEvent}, func() {})

	// The event should be blocked
	require.True(t, block)

	// Check that an error was reported
	select {
	case err := <-errCh:
		// Verify that the error is the expected splittable error
		require.Contains(t, err.Error(), "unexpected ddl event; This ddl event will break splitable of this table. Only table with pk and no uk can be split.")
	case <-time.After(1 * time.Second):
		require.Fail(t, "Expected error to be reported within 1 second")
	}
}

// TestDispatcher_SkipDMLAsStartTs_FilterCorrectly tests DML filtering during DDL crash recovery.
// When skipDMLAsStartTs=true and startTs=99, DML events at commitTs=100 (startTs+1) should be skipped.
func TestDispatcher_SkipDMLAsStartTs_FilterCorrectly(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	helper.DDL2Job("create table t(id int primary key, v int)")

	// Create DML events with different commitTs
	dmlEvent99 := helper.DML2Event("test", "t", "insert into t values(1, 1)")
	dmlEvent99.CommitTs = 99
	dmlEvent99.Length = 1

	dmlEvent100 := helper.DML2Event("test", "t", "insert into t values(2, 2)")
	dmlEvent100.CommitTs = 100
	dmlEvent100.Length = 1

	dmlEvent101 := helper.DML2Event("test", "t", "insert into t values(3, 3)")
	dmlEvent101.CommitTs = 101
	dmlEvent101.Length = 1

	mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
	tableSpan, err := getCompleteTableSpan(getTestingKeyspaceID())
	require.NoError(t, err)

	// Create dispatcher with skipDMLAsStartTs=true, startTs=99
	// This simulates DDL crash recovery where:
	// - DDL commitTs = 100
	// - We start from ddlTs-1 = 99
	// - Need to skip DML at commitTs = 100 (already written before crash)
	var redoTs atomic.Uint64
	redoTs.Store(math.MaxUint64)
	sharedInfo := newTestSharedInfo(false, newTestSyncPointConfig())

	dispatcher := NewEventDispatcher(
		common.NewDispatcherID(),
		tableSpan,
		common.Ts(99), // startTs = 99 (ddlTs - 1)
		1,             // schemaID
		NewSchemaIDToDispatchers(),
		false, // skipSyncpointAtStartTs
		true,  // skipDMLAsStartTs = true (KEY: enable DML filtering)
		common.Ts(99),
		mockSink.Sink(),
		sharedInfo,
		false,
		&redoTs,
	)

	nodeID := node.NewID()

	// Test 1: DML at commitTs=99 should NOT be skipped (less than startTs+1)
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dmlEvent99)}, func() {})
	require.True(t, block)
	require.Equal(t, 1, len(mockSink.GetDMLs()), "DML at commitTs=99 should be processed")
	mockSink.FlushDMLs()

	// Test 2: DML at commitTs=100 SHOULD be skipped (equals startTs+1)
	// This is the critical test - DML at ddlTs should be filtered
	dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dmlEvent100)}, func() {})
	// Note: block return value may be false when event is skipped
	require.Equal(t, 0, len(mockSink.GetDMLs()), "DML at commitTs=100 should be skipped (already written before crash)")

	// Test 3: DML at commitTs=101 should NOT be skipped (greater than startTs+1)
	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dmlEvent101)}, func() {})
	require.True(t, block)
	require.Equal(t, 1, len(mockSink.GetDMLs()), "DML at commitTs=101 should be processed")
	mockSink.FlushDMLs()

	// Verify checkpoint advances correctly
	checkpointTs, isEmpty := dispatcher.GetCheckpointTs(), false
	require.False(t, isEmpty)
	require.Greater(t, checkpointTs, uint64(99), "Checkpoint should advance beyond startTs")
}

// TestDispatcher_SkipDMLAsStartTs_Disabled tests that DML is not filtered when skipDMLAsStartTs=false
func TestDispatcher_SkipDMLAsStartTs_Disabled(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	helper.DDL2Job("create table t(id int primary key, v int)")

	// Create DML event at commitTs=100
	dmlEvent100 := helper.DML2Event("test", "t", "insert into t values(2, 2)")
	dmlEvent100.CommitTs = 100
	dmlEvent100.Length = 1

	mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
	tableSpan, err := getCompleteTableSpan(getTestingKeyspaceID())
	require.NoError(t, err)

	// Create dispatcher with skipDMLAsStartTs=false
	var redoTs atomic.Uint64
	redoTs.Store(math.MaxUint64)
	sharedInfo := newTestSharedInfo(false, newTestSyncPointConfig())

	dispatcher := NewEventDispatcher(
		common.NewDispatcherID(),
		tableSpan,
		common.Ts(99), // startTs = 99
		1,
		NewSchemaIDToDispatchers(),
		false, // skipSyncpointAtStartTs
		false, // skipDMLAsStartTs = false (KEY: DML filtering disabled)
		common.Ts(99),
		mockSink.Sink(),
		sharedInfo,
		false,
		&redoTs,
	)

	nodeID := node.NewID()

	// DML at commitTs=100 should NOT be skipped when skipDMLAsStartTs=false
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dmlEvent100)}, func() {})
	require.True(t, block)
	require.Equal(t, 1, len(mockSink.GetDMLs()), "DML at commitTs=100 should be processed when skipDMLAsStartTs=false")
}

func TestHoldBlockEventUntilNoResendTasks(t *testing.T) {
	keyspaceID := getTestingKeyspaceID()
	ddlTableSpan := common.KeyspaceDDLSpan(keyspaceID)
	mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
	flushStarted := make(chan struct{}, 1)
	flushRelease := make(chan struct{})
	mockSink.SetFlushBeforeBlockHook(func(event commonEvent.BlockEvent) error {
		if event.GetCommitTs() != 20 {
			return nil
		}
		select {
		case flushStarted <- struct{}{}:
		default:
		}
		<-flushRelease
		return nil
	})
	dispatcher := newDispatcherForTest(mockSink.Sink(), ddlTableSpan)

	nodeID := node.NewID()

	// A non-blocking DDL that adds a new table is tracked in resendTaskMap until maintainer ACKs
	// (ACK implies scheduling is completed).
	createTableDDL := &commonEvent.DDLEvent{
		FinishedTs: 10,
		StartTs:    10,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{
			{SchemaID: 1, TableID: 101},
		},
	}
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, createTableDDL)}, func() {})
	require.True(t, block)

	msg, ok := takeBlockStatusWithTimeout(t, dispatcher, time.Second)
	require.True(t, ok, "expected add-table block status")
	require.False(t, msg.State.IsBlocked)
	require.False(t, msg.State.IsSyncPoint)
	require.Equal(t, uint64(10), msg.State.BlockTs)
	require.Empty(t, msg.State.RouteTableAdmissions)
	require.Equal(t, 1, dispatcher.resendTaskMap.Len())

	// A DB/All block event must be deferred until resendTaskMap becomes empty,
	// otherwise maintainer may build an incomplete range checker.
	dropDBDDL := &commonEvent.DDLEvent{
		FinishedTs: 20,
		StartTs:    20,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeDB,
			SchemaID:      1,
		},
	}
	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dropDBDDL)}, func() {})
	require.True(t, block)

	msg, ok = takeBlockStatusWithTimeout(t, dispatcher, 200*time.Millisecond)
	require.False(t, ok, "unexpected block status: %v", msg)

	// Simulate maintainer ACK for the create table scheduling message.
	dispatcher.HandleDispatcherStatus(&heartbeatpb.DispatcherStatus{
		Ack: &heartbeatpb.ACK{
			CommitTs:    10,
			IsSyncPoint: false,
		},
	})

	select {
	case <-flushStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "expected deferred DB-level flush to start")
	}

	msg, ok = takeBlockStatusWithTimeout(t, dispatcher, 200*time.Millisecond)
	require.False(t, ok, "unexpected block status before local flush finishes: %v", msg)

	close(flushRelease)

	msg, ok = takeBlockStatusWithTimeout(t, dispatcher, time.Second)
	require.True(t, ok, "expected deferred DB-level block status")
	require.True(t, msg.State.IsBlocked)
	require.False(t, msg.State.IsSyncPoint)
	require.Equal(t, uint64(20), msg.State.BlockTs)
	require.Equal(t, heartbeatpb.InfluenceType_DB, msg.State.BlockTables.InfluenceType)
	require.Equal(t, int64(1), msg.State.BlockTables.SchemaID)
	require.Equal(t, heartbeatpb.BlockStage_WAITING, msg.State.Stage)
}

func TestAddTableCheckpointBlockerWaitsForMaintainerACK(t *testing.T) {
	for _, notSync := range []bool{false, true} {
		t.Run(fmt.Sprint("metadataOnly=", notSync), func(t *testing.T) {
			keyspaceID := getTestingKeyspaceID()
			ddlTableSpan := common.KeyspaceDDLSpan(keyspaceID)
			mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
			dispatcher := newDispatcherForTest(mockSink.Sink(), ddlTableSpan)

			nodeID := node.NewID()
			var flushCount atomic.Int32
			addTableDDL := newAddTableDDL(100, 101)
			addTableDDL.NotSync = notSync
			block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, addTableDDL)}, func() {
				flushCount.Add(1)
			})
			require.True(t, block)

			msg, ok := takeBlockStatusWithTimeout(t, dispatcher, time.Second)
			require.True(t, ok, "expected add-table block status")
			require.False(t, msg.State.IsBlocked)
			require.Equal(t, uint64(100), msg.State.BlockTs)
			require.Equal(t, int32(1), flushCount.Load())
			require.Equal(t, 1, dispatcher.resendTaskMap.Len())
			require.Equal(t, 1, dispatcher.addTableCheckpointBlocker.len())

			resolvedEvent := commonEvent.NewResolvedEvent(200, dispatcher.GetId(), 0)
			block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, resolvedEvent)}, func() {})
			require.False(t, block)
			require.Equal(t, uint64(200), dispatcher.GetResolvedTs())
			require.Equal(t, uint64(99), dispatcher.GetCheckpointTs())

			ackBlockEvent(dispatcher, 100)
			require.Equal(t, 0, dispatcher.resendTaskMap.Len())
			require.Equal(t, 0, dispatcher.addTableCheckpointBlocker.len())
			require.Equal(t, uint64(200), dispatcher.GetCheckpointTs())
		})
	}
}

func TestAddTableCheckpointBlockerInstalledBeforeAsyncWrite(t *testing.T) {
	keyspaceID := getTestingKeyspaceID()
	ddlTableSpan := common.KeyspaceDDLSpan(keyspaceID)
	mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
	dispatcher := newDispatcherForTest(mockSink.Sink(), ddlTableSpan)

	executorStarted := make(chan struct{})
	executorRelease := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(executorRelease)
		}
	}()
	dispatcher.sharedInfo.GetBlockEventExecutor().Submit(dispatcher.BasicDispatcher, func() {
		close(executorStarted)
		<-executorRelease
	})

	select {
	case <-executorStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "expected blocking executor task to start")
	}

	nodeID := node.NewID()
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, newAddTableDDL(100, 101))}, func() {})
	require.True(t, block)
	require.Equal(t, 1, dispatcher.addTableCheckpointBlocker.len())
	require.Equal(t, int64(1), dispatcher.pendingACKCount.Load())
	require.Equal(t, 0, dispatcher.resendTaskMap.Len())

	ackBlockEvent(dispatcher, 100)
	require.Equal(t, 1, dispatcher.addTableCheckpointBlocker.len())
	require.Equal(t, int64(1), dispatcher.pendingACKCount.Load())

	close(executorRelease)
	released = true
	msg, ok := takeBlockStatusWithTimeout(t, dispatcher, time.Second)
	require.True(t, ok, "expected add-table block status")
	require.Equal(t, uint64(100), msg.State.BlockTs)
	require.Equal(t, 1, dispatcher.resendTaskMap.Len())

	ackBlockEvent(dispatcher, 100)
	require.Equal(t, 0, dispatcher.addTableCheckpointBlocker.len())
	require.Equal(t, int64(0), dispatcher.pendingACKCount.Load())
}

func TestAddTableCheckpointBlockerUsesSmallestPendingBlockTs(t *testing.T) {
	keyspaceID := getTestingKeyspaceID()
	ddlTableSpan := common.KeyspaceDDLSpan(keyspaceID)
	mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
	dispatcher := newDispatcherForTest(mockSink.Sink(), ddlTableSpan)

	nodeID := node.NewID()
	for _, ddl := range []*commonEvent.DDLEvent{
		newAddTableDDL(100, 101),
		newAddTableDDL(120, 102),
		newAddTableDDL(140, 103),
	} {
		block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddl)}, func() {})
		require.True(t, block)
		msg, ok := takeBlockStatusWithTimeout(t, dispatcher, time.Second)
		require.True(t, ok, "expected add-table block status")
		require.Equal(t, ddl.GetCommitTs(), msg.State.BlockTs)
	}
	require.Equal(t, 3, dispatcher.addTableCheckpointBlocker.len())

	resolvedEvent := commonEvent.NewResolvedEvent(200, dispatcher.GetId(), 0)
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, resolvedEvent)}, func() {})
	require.False(t, block)
	require.Equal(t, uint64(99), dispatcher.GetCheckpointTs())

	ackBlockEvent(dispatcher, 120)
	require.Equal(t, 2, dispatcher.addTableCheckpointBlocker.len())
	require.Equal(t, uint64(99), dispatcher.GetCheckpointTs())

	ackBlockEvent(dispatcher, 100)
	require.Equal(t, 1, dispatcher.addTableCheckpointBlocker.len())
	require.Equal(t, uint64(139), dispatcher.GetCheckpointTs())

	ackBlockEvent(dispatcher, 140)
	require.Equal(t, 0, dispatcher.addTableCheckpointBlocker.len())
	require.Equal(t, uint64(200), dispatcher.GetCheckpointTs())
}

func TestAddTableCheckpointBlockerCleanedOnLocalErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		hook func(*dispatcherTestSink)
	}{
		{
			name: "flush error",
			hook: func(mockSink *dispatcherTestSink) {
				mockSink.SetFlushBeforeBlockHook(func(commonEvent.BlockEvent) error {
					return errors.ErrDispatcherFailed.GenWithStackByArgs("flush failed")
				})
			},
		},
		{
			name: "write error",
			hook: func(mockSink *dispatcherTestSink) {
				mockSink.SetWriteBlockEventHook(func(commonEvent.BlockEvent) error {
					return errors.ErrDispatcherFailed.GenWithStackByArgs("write failed")
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keyspaceID := getTestingKeyspaceID()
			ddlTableSpan := common.KeyspaceDDLSpan(keyspaceID)
			mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
			tc.hook(mockSink)
			dispatcher := newDispatcherForTest(mockSink.Sink(), ddlTableSpan)

			nodeID := node.NewID()
			block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, newAddTableDDL(100, 101))}, func() {})
			require.True(t, block)

			select {
			case err := <-dispatcher.sharedInfo.errCh:
				require.Error(t, err)
			case <-time.After(time.Second):
				require.FailNow(t, "expected local add-table error")
			}
			require.Equal(t, int64(0), dispatcher.pendingACKCount.Load())
			require.Equal(t, 0, dispatcher.addTableCheckpointBlocker.len())
			require.Equal(t, 0, dispatcher.resendTaskMap.Len())
		})
	}
}

func TestEmptyAddDropPayloadsDoNotNeedScheduleACK(t *testing.T) {
	keyspaceID := getTestingKeyspaceID()
	ddlTableSpan := common.KeyspaceDDLSpan(keyspaceID)
	mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
	dispatcher := newDispatcherForTest(mockSink.Sink(), ddlTableSpan)

	nodeID := node.NewID()
	var flushCount atomic.Int32
	ddl := &commonEvent.DDLEvent{
		FinishedTs:      100,
		StartTs:         100,
		NeedAddedTables: make([]commonEvent.Table, 0),
		NeedDroppedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
		},
	}
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddl)}, func() {
		flushCount.Add(1)
	})
	require.True(t, block)

	require.Eventually(t, func() bool {
		return flushCount.Load() == 1
	}, time.Second, 10*time.Millisecond)
	require.Equal(t, int64(0), dispatcher.pendingACKCount.Load())
	require.Equal(t, 0, dispatcher.addTableCheckpointBlocker.len())
	require.Equal(t, 0, dispatcher.resendTaskMap.Len())

	msg, ok := takeBlockStatusWithTimeout(t, dispatcher, 200*time.Millisecond)
	require.False(t, ok, "unexpected empty add/drop block status: %v", msg)
}

func TestPitrRestoreAfterFilterChange(t *testing.T) {
	for _, kind := range []common.SinkType{common.MysqlSinkType, common.KafkaSinkType} {
		sink := newDispatcherTestSink(t, kind)
		d := newDispatcherForTest(sink.Sink(), common.KeyspaceDDLSpan(getTestingKeyspaceID()))
		var writes []uint64
		sink.SetWriteBlockEventHook(func(event commonEvent.BlockEvent) error {
			writes = append(writes, event.GetCommitTs())
			event.PostFlush()
			return nil
		})
		for _, ddl := range []*commonEvent.DDLEvent{
			{
				Type: byte(model.ActionRefreshMeta), FinishedTs: 100, NotSync: true,
				NeedAddedTables: []commonEvent.Table{{TableID: 20, Restored: true}},
			},
			{Type: byte(model.ActionRefreshMeta), FinishedTs: 110, NotSync: true},
			{
				Type: byte(model.ActionCreateTable), FinishedTs: 120, NotSync: true,
				NeedAddedTables: []commonEvent.Table{{TableID: 21}},
			},
		} {
			require.NoError(t, d.AddBlockEventToSink(ddl))
		}
		if kind == common.MysqlSinkType {
			require.Equal(t, []uint64{100}, writes)
		} else {
			require.Empty(t, writes)
		}
	}
}

func TestPitrRemovalWaitsForAddACKs(t *testing.T) {
	for _, acks := range [][]uint64{{100, 110}, {110, 100}} {
		d := newDispatcherForTest(newDispatcherTestSink(t, common.MysqlSinkType).Sink(), common.KeyspaceDDLSpan(getTestingKeyspaceID()))
		for i, ts := range []uint64{100, 110} {
			add := newAddTableDDL(ts, int64(20+i))
			add.Type = byte(model.ActionRefreshMeta)
			add.NotSync = true
			add.NeedAddedTables[0].Restored = true
			d.DealWithBlockEvent(add)
			status, ok := takeBlockStatusWithTimeout(t, d, time.Second)
			require.True(t, ok)
			require.Equal(t, ts, status.State.BlockTs)
		}
		drop := &commonEvent.DDLEvent{
			Type: byte(model.ActionRefreshMeta), FinishedTs: 120, NotSync: true,
			BlockedTables:     &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{0, 20}},
			NeedDroppedTables: &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{20}},
		}
		d.DealWithBlockEvent(drop)
		require.Same(t, drop, d.holdingBlockEvent)
		// A lost DONE for an earlier DDL can hold up both ACKs. No new
		// resolved event can arrive until this removal is released.
		require.Less(t, d.GetResolvedTs(), uint64(90))
		for _, ts := range []uint64{130, 120, 90} {
			d.HandleDispatcherStatus(&heartbeatpb.DispatcherStatus{
				Action: &heartbeatpb.DispatcherAction{Action: heartbeatpb.Action_Write, CommitTs: ts},
			})
		}
		done, ok := takeBlockStatusWithTimeout(t, d, time.Second)
		require.True(t, ok)
		require.EqualValues(t, 90, done.State.BlockTs)
		require.Equal(t, heartbeatpb.BlockStage_DONE, done.State.Stage)
		ackBlockEvent(d, acks[0])
		require.Same(t, drop, d.holdingBlockEvent)
		ackBlockEvent(d, acks[1])
		status, ok := takeBlockStatusWithTimeout(t, d, time.Second)
		require.True(t, ok)
		require.EqualValues(t, 120, status.State.BlockTs)
		require.Equal(t, heartbeatpb.BlockStage_WAITING, status.State.Stage)
		ackBlockEvent(d, 120)
	}
}

func TestPitrSplitSpanRetirement(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	helper.DDL2Job("create table t(id int primary key clustered, v int not null)")
	dml := helper.DML2Event("test", "t", "insert into t values(1, 1)")
	dml.CommitTs = 90
	job := helper.DDL2Job("alter table t add unique key uk(v)")
	info := common.WrapTableInfo("test", helper.GetModelTableInfo(job))
	require.False(t, commonEvent.IsSplitable(info))
	nodeID := node.NewID()
	for _, retiring := range []bool{false, true} {
		sink := newDispatcherTestSink(t, common.MysqlSinkType)
		d := newDispatcherForTest(sink.Sink(), getUncompleteTableSpan())
		d.sharedInfo.enableSplittableCheck = true
		require.False(t, d.isCompleteTable)
		dropID := int64(2)
		if retiring {
			dropID = d.GetTableSpan().TableID
			var flushed atomic.Bool
			require.True(t, d.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, dml)}, func() { flushed.Store(true) }))
			require.Len(t, sink.GetDMLs(), 1)
			require.Less(t, d.GetCheckpointTs(), uint64(90))
			require.False(t, flushed.Load())
			sink.FlushDMLs()
			require.True(t, flushed.Load())
		}
		ddl := &commonEvent.DDLEvent{
			Type: byte(model.ActionRefreshMeta), FinishedTs: 100, NotSync: true, TableInfo: info,
			BlockedTables:     &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{0, 1, 2}},
			NeedDroppedTables: &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{dropID}},
		}
		require.True(t, d.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, ddl)}, func() {}))
		if !retiring {
			select {
			case err := <-d.sharedInfo.errCh:
				require.ErrorIs(t, err, errors.ErrTableAfterDDLNotSplitable)
			default:
				t.Fatal("surviving span accepted an unsplittable schema")
			}
			continue
		}
		status, ok := takeBlockStatusWithTimeout(t, d, time.Second)
		require.True(t, ok)
		require.Equal(t, heartbeatpb.BlockStage_WAITING, status.State.Stage)
		require.Equal(t, []int64{1}, status.State.NeedDroppedTables.TableIDs)
		ackBlockEvent(d, 100)
	}
}

func TestAddTableCheckpointBlockerControlsTryClose(t *testing.T) {
	keyspaceID := getTestingKeyspaceID()
	ddlTableSpan := common.KeyspaceDDLSpan(keyspaceID)
	mockSink := newDispatcherTestSink(t, common.MysqlSinkType)
	dispatcher := newDispatcherForTest(mockSink.Sink(), ddlTableSpan)

	nodeID := node.NewID()
	addTableDDL := newAddTableDDL(100, 101)
	block := dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, addTableDDL)}, func() {})
	require.True(t, block)
	_, ok := takeBlockStatusWithTimeout(t, dispatcher, time.Second)
	require.True(t, ok, "expected add-table block status")

	resolvedEvent := commonEvent.NewResolvedEvent(200, dispatcher.GetId(), 0)
	block = dispatcher.HandleEvents([]DispatcherEvent{NewDispatcherEvent(&nodeID, resolvedEvent)}, func() {})
	require.False(t, block)
	require.Equal(t, uint64(99), dispatcher.GetCheckpointTs())

	_, ok = dispatcher.TryClose()
	require.False(t, ok)

	mockSink.SetIsNormal(false)
	watermark, ok := dispatcher.TryClose()
	require.True(t, ok)
	require.Equal(t, uint64(99), watermark.CheckpointTs)
	require.Equal(t, uint64(200), watermark.ResolvedTs)
}
