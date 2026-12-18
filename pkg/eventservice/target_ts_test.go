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

package eventservice

import (
	"fmt"
	"testing"
	"time"

	"github.com/pingcap/ticdc/logservice/eventstore"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestEventServiceTargetTsScanRange(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		target, received, schema, end uint64
		blocked                       bool
	}{
		{name: "unbounded", received: 120, schema: 120, end: 120},
		{name: "target", target: 100, received: 120, schema: 120, end: 100},
		{name: "eventstore behind", target: 100, received: 90, schema: 120, end: 90},
		{name: "schema behind", target: 100, received: 120, schema: 90, end: 90, blocked: true},
		{name: "schema at target", target: 100, received: 120, schema: 100, end: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, _, schema, _ := newEventBrokerForTest()
			broker.close()
			info := newMockDispatcherInfoForTest(t)
			info.startTs, info.targetTs, info.epoch, info.lowLatencyMode = 80, tc.target, 1, true
			status := broker.getOrSetChangefeedStatus(info)
			stat := newDispatcherStat(info, 1, 1, nil, status)
			stat.setHandshaked()
			stat.receivedResolvedTs.Store(tc.received)
			stat.eventStoreCommitTs.Store(tc.received)
			schema.resolvedTs, schema.maxDDLCommitTs = tc.schema, 120
			result := broker.getScanTaskRequestResult(stat)
			require.True(t, result.needScan)
			require.Equal(t, tc.end, result.request.Range.CommitTsEnd)
			require.Equal(t, tc.blocked, result.schemaBlocked)
			require.Equal(t, tc.received, stat.receivedResolvedTs.Load(), "retain the real source frontier")
		})
	}
}

func TestEventServiceTargetTsWindowFallback(t *testing.T) {
	for _, syncPoint := range []bool{false, true} {
		t.Run(fmt.Sprint("syncpoint=", syncPoint), func(t *testing.T) {
			broker, _, schema, _ := newEventBrokerForTest()
			broker.close()
			base := time.Unix(1700000000, 0)
			info := newMockDispatcherInfoForTest(t)
			info.startTs = oracle.GoTimeToTS(base.Add(20 * time.Second))
			info.targetTs = oracle.GoTimeToTS(base.Add(20500*time.Millisecond)) | 7
			info.epoch = 1
			status := broker.getOrSetChangefeedStatus(info)
			status.minSentTs.Store(oracle.GoTimeToTS(base))
			status.scanInterval.Store(int64(time.Second))
			stat := newDispatcherStat(info, 1, 1, nil, status)
			stat.setHandshaked()
			frontier := oracle.GoTimeToTS(base.Add(40 * time.Second))
			stat.receivedResolvedTs.Store(frontier)
			stat.eventStoreCommitTs.Store(frontier)
			schema.resolvedTs, schema.maxDDLCommitTs = frontier, frontier
			if syncPoint {
				stat.enableSyncPoint = true
				stat.nextSyncPoint.Store(info.targetTs)
				stat.receivedResolvedTs.Store(info.targetTs)
				schema.resolvedTs, schema.maxDDLCommitTs = info.targetTs, 0
			}
			result := broker.getScanTaskRequestResult(stat)
			require.True(t, result.needScan)
			require.Equal(t, info.targetTs, result.request.Range.CommitTsEnd)
		})
	}
}

func TestEventServiceTargetTsNoData(t *testing.T) {
	broker, store, schema, _ := newEventBrokerForTest()
	broker.close()
	info := newMockDispatcherInfoForTest(t)
	info.startTs, info.targetTs, info.epoch = 80, 100, 1
	stat := newDispatcherStat(info, 1, 1, nil, broker.getOrSetChangefeedStatus(info))
	stat.setHandshaked()
	stat.receivedResolvedTs.Store(120)
	schema.resolvedTs, schema.maxDDLCommitTs = 120, 0
	store.getIteratorHook = func(eventstore.ScanRequest) { t.Fatal("empty interval must not scan") }
	require.False(t, broker.getScanTaskRequestResult(stat).needScan)
	message := <-broker.getMessageCh(stat.messageWorkerIndex, false)
	require.Equal(t, uint64(100), message.resolvedTsEvent.ResolvedTs)
	require.Equal(t, uint64(100), stat.sentResolvedTs.Load())
}

func TestEventServiceTargetTsCursor(t *testing.T) {
	for _, position := range []eventstore.ScanPosition{nil, []byte("row cursor")} {
		t.Run(fmt.Sprint("row=", position != nil), func(t *testing.T) {
			broker, _, schema, _ := newEventBrokerForTest()
			broker.close()
			info := newMockDispatcherInfoForTest(t)
			info.startTs, info.targetTs, info.epoch = 80, 100, 1
			stat := newDispatcherStat(info, 1, 1, nil, broker.getOrSetChangefeedStatus(info))
			stat.setHandshaked()
			stat.receivedResolvedTs.Store(120)
			stat.eventStoreCommitTs.Store(120)
			stat.updateScanRangeWithPosition(100, 90, position)
			schema.resolvedTs = 120
			result := broker.getScanTaskRequestResult(stat)
			require.True(t, result.needScan)
			require.Equal(t, uint64(100), result.request.Range.CommitTsStart)
			require.Equal(t, uint64(100), result.request.Range.CommitTsEnd)
			require.Equal(t, uint64(90), result.request.Cursor.TxnStartTs)
			require.Equal(t, position, result.request.Cursor.Position)
			stat.updateSentResolvedTs(100)
			schema.onGetTableDDLEventState = func() { t.Fatal("target already complete") }
			require.False(t, broker.getScanTaskRequestResult(stat).needScan)
		})
	}
}

func TestEventServiceTargetTsTerminal(t *testing.T) {
	for _, tableTrigger := range []bool{false, true} {
		for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
			t.Run(fmt.Sprintf("trigger=%t/mode=%d", tableTrigger, mode), func(t *testing.T) {
				broker, _, schema, _ := newEventBrokerForTest()
				broker.close()
				info := newMockDispatcherInfoForTest(t)
				info.startTs, info.targetTs, info.epoch, info.mode = 100, 100, 1, mode
				info.enableSyncPoint, info.nextSyncPoint, info.syncPointInterval = true, 100, time.Second
				if tableTrigger {
					info.span = common.KeyspaceDDLSpan(0)
				}
				stat := newDispatcherStat(info, 1, 1, nil, broker.getOrSetChangefeedStatus(info))
				stat.availableMemoryQuota.Store(0)
				schema.onGetTableDDLEventState = func() { t.Fatal("terminal progress must not query DDL state") }
				schema.onFetchTableTrigger = func() { t.Fatal("terminal progress must not fetch DDL") }
				if tableTrigger {
					broker.sendTableTriggerEvents(t.Context(), stat)
				} else {
					stat.scanState = dispatcherScanQueued
					broker.doScan(t.Context(), stat)
				}
				messages := broker.getMessageCh(stat.messageWorkerIndex, common.IsRedoMode(mode))
				require.Len(t, messages, 3)
				require.Equal(t, event.TypeHandshakeEvent, (<-messages).msgType)
				sync := (<-messages).e.(*event.SyncPointEvent)
				require.Equal(t, event.TypeSyncPointEvent, sync.GetType())
				require.Equal(t, uint64(100), sync.GetCommitTs())
				resolved := (<-messages).resolvedTsEvent
				require.Equal(t, event.TypeResolvedEvent, resolved.GetType())
				require.Equal(t, uint64(100), resolved.GetCommitTs())
				require.Equal(t, sync.GetSeq(), resolved.GetSeq())
				// Repeated terminal progress must not duplicate the syncpoint.
				stat.lastSentResolvedTsTime.Store(time.Now().Add(-defaultSendResolvedTsInterval))
				broker.sendSignalResolvedTs(stat)
				require.Len(t, messages, 1)
				require.Equal(t, event.TypeResolvedEvent, (<-messages).msgType)
			})
		}
	}
}

func TestEventServiceTargetTsTableTrigger(t *testing.T) {
	broker, _, schema, _ := newEventBrokerForTest()
	broker.close()
	info := newMockDispatcherInfoForTest(t)
	info.span, info.startTs, info.targetTs, info.epoch = common.KeyspaceDDLSpan(0), 80, 250, 1
	stat := newDispatcherStat(info, 1, 1, nil, broker.getOrSetChangefeedStatus(info))
	stat.setHandshaked()
	schema.tableTriggerResolvedTs = 300
	for ts := uint64(81); ts <= 280; ts++ {
		ddl := event.DDLEvent{FinishedTs: ts}
		if ts > info.targetTs {
			ddl.Err = "outside target"
		}
		schema.DDLEvents[common.DDLSpanTableID] = append(schema.DDLEvents[common.DDLSpanTableID], ddl)
	}
	fetches := 0
	schema.onFetchTableTrigger = func() { fetches++ }
	messages := broker.getMessageCh(stat.messageWorkerIndex, false)
	broker.sendTableTriggerEvents(t.Context(), stat)
	require.Equal(t, uint64(180), stat.sentResolvedTs.Load(), "the first page must not claim T")
	require.Len(t, messages, 101)
	for ts := uint64(81); ts <= 180; ts++ {
		require.Equal(t, ts, (<-messages).e.(*event.DDLEvent).GetCommitTs())
	}
	require.Equal(t, uint64(180), (<-messages).resolvedTsEvent.GetCommitTs())
	broker.sendTableTriggerEvents(t.Context(), stat)
	require.Len(t, messages, 71)
	for ts := uint64(181); ts <= 250; ts++ {
		ddl := (<-messages).e.(*event.DDLEvent)
		require.Equal(t, ts, ddl.FinishedTs)
		require.Empty(t, ddl.Err)
	}
	resolved := (<-messages).resolvedTsEvent
	require.Equal(t, event.TypeResolvedEvent, resolved.GetType())
	require.Equal(t, uint64(250), resolved.GetCommitTs())
	broker.sendTableTriggerEvents(t.Context(), stat)
	require.Equal(t, 2, fetches, "stop fetching after T")
	require.Empty(t, messages)
	// Another changefeed sharing this SchemaStore remains unbounded.
	unbounded := *info
	unbounded.id = common.NewDispatcherID()
	unbounded.changefeedID = common.NewChangefeedID4Test("default", "unbounded")
	unbounded.targetTs = 0
	other := newDispatcherStat(&unbounded, 1, 1, nil, broker.getOrSetChangefeedStatus(&unbounded))
	other.setHandshaked()
	broker.sendTableTriggerEvents(t.Context(), other)
	broker.sendTableTriggerEvents(t.Context(), other)
	require.Len(t, messages, 202)
	ddls := 0
	for len(messages) > 0 {
		if message := <-messages; message.msgType == event.TypeDDLEvent {
			ddls++
		}
	}
	require.Equal(t, 200, ddls)
	require.Equal(t, uint64(280), other.sentResolvedTs.Load())
}

func TestEventServiceTargetTsTableTriggerEmptyAndError(t *testing.T) {
	broker, _, schema, _ := newEventBrokerForTest()
	broker.close()
	info := newMockDispatcherInfoForTest(t)
	info.span, info.startTs, info.targetTs, info.epoch = common.KeyspaceDDLSpan(0), 80, 100, 1
	stat := newDispatcherStat(info, 1, 1, nil, broker.getOrSetChangefeedStatus(info))
	stat.setHandshaked()
	schema.tableTriggerResolvedTs = 120
	schema.tableTriggerFetchError = errors.ErrInvalidReplicaConfig.GenWithStackByArgs("fetch failed")
	broker.sendTableTriggerEvents(t.Context(), stat)
	messages := broker.getMessageCh(stat.messageWorkerIndex, false)
	require.Empty(t, messages)
	require.Equal(t, uint64(80), stat.sentResolvedTs.Load(), "fetch failure cannot establish progress")
	schema.tableTriggerFetchError = nil
	schema.tableTriggerResolvedTs = 90
	broker.sendTableTriggerEvents(t.Context(), stat)
	require.Equal(t, uint64(90), (<-messages).resolvedTsEvent.GetCommitTs())
	schema.tableTriggerResolvedTs = 120
	broker.sendTableTriggerEvents(t.Context(), stat)
	require.Equal(t, uint64(100), (<-messages).resolvedTsEvent.GetCommitTs())
}

func TestEventServiceTargetTsScanContinuation(t *testing.T) {
	setLargeTxnThresholdForTest(t, 0)
	helper := event.NewEventTestHelper(t)
	t.Cleanup(helper.Close)
	ddl, rows := genEvents(helper, "create table test.target_rows(id int primary key)",
		"insert into test.target_rows values (1)", "insert into test.target_rows values (2)", "insert into test.target_rows values (3)")
	target := rows[0].CRTs
	rows[1].StartTs, rows[1].CRTs = rows[0].StartTs, target
	rows[2].StartTs, rows[2].CRTs = rows[0].StartTs+1, target
	future := *rows[2]
	future.StartTs, future.CRTs = target, target+1
	broker, store, schema, _ := newEventBrokerForTest()
	broker.close()
	info := newMockDispatcherInfoForTest(t)
	info.startTs, info.targetTs, info.epoch = ddl.FinishedTs, target, 1
	require.NoError(t, broker.addDispatcher(info))
	stat := broker.getDispatcher(info.id).Load()
	stat.setHandshaked()
	schema.AppendDDLEvent(info.span.TableID, ddl)
	require.NoError(t, store.AppendEvents(info.id, target+1, append(rows, &future)...))
	stat.receivedResolvedTs.Store(target + 1)
	stat.eventStoreCommitTs.Store(target + 1)
	requests := 0
	store.getIteratorHook = func(request eventstore.ScanRequest) {
		requests++
		require.Equal(t, target, request.Range.CommitTsEnd)
	}
	scanner := newEventScanner(store, schema, &mockMounter{}, 0)
	count, done := 0, false
	for round := 0; round < 10 && !done; round++ {
		result := broker.getScanTaskRequestResult(stat)
		require.True(t, result.needScan)
		_, events, progress, _, err := scanner.scan(t.Context(), stat, result.request, scanLimit{maxDMLBytes: 1, isInUnitTest: true})
		require.NoError(t, err)
		for _, e := range events {
			require.LessOrEqual(t, e.GetCommitTs(), target)
			switch e := e.(type) {
			case *event.BatchDMLEvent:
				count += int(e.Len())
			case event.ResolvedEvent:
				if e.ResolvedTs == target {
					require.Equal(t, 3, count, "all transactions and rows at T must be consumed")
					stat.updateSentResolvedTs(target)
					done = true
				}
			}
		}
		if progress.valid {
			stat.updateScanRangeWithPosition(progress.txnCommitTs, progress.txnStartTs, progress.rowLevelScanPosition)
		}
	}
	require.True(t, done)
	require.Greater(t, requests, 1)
	require.False(t, broker.getScanTaskRequestResult(stat).needScan)
	// The producer also retains the actual upstream frontier after completion.
	require.Equal(t, target+1, stat.receivedResolvedTs.Load())
}
