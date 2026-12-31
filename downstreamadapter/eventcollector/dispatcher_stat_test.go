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

package eventcollector

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/eventpb"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/routing"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

var mockChangefeedID = common.NewChangeFeedIDWithName("dispatcher_stat_test", common.DefaultKeyspaceName)

// mockDispatcher implements the dispatcher.EventDispatcher interface for testing
type mockDispatcher struct {
	dispatcher.EventDispatcher
	startTs        uint64
	targetTs       uint64
	id             common.DispatcherID
	changefeedID   common.ChangeFeedID
	handleEvents   func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool)
	handleError    func(err error)
	events         []dispatcher.DispatcherEvent
	checkPointTs   uint64
	resolvedTs     uint64
	tableSpan      *heartbeatpb.TableSpan
	lowLatencyMode bool

	skipSyncpointAtStartTs        bool
	router                        routing.Router
	enableIgnoreUpdateOnlyColumns bool
}

func newMockDispatcher(id common.DispatcherID, startTs uint64) *mockDispatcher {
	return &mockDispatcher{
		id:           id,
		startTs:      startTs,
		changefeedID: mockChangefeedID,
		checkPointTs: startTs,
	}
}

func newDispatcherStatForTest(target dispatcher.DispatcherService, readyCallback func()) *dispatcherStat {
	return newDispatcherStatInternal(
		target,
		nil,
		"",
		func(*messaging.TargetMessage) {},
		readyCallback,
	)
}

func (m *mockDispatcher) GetStartTs() uint64 {
	return m.startTs
}

func (m *mockDispatcher) GetTargetTs() uint64 {
	return m.targetTs
}

func (m *mockDispatcher) GetMode() int64 {
	return common.DefaultMode
}

func (m *mockDispatcher) GetId() common.DispatcherID {
	return m.id
}

func (m *mockDispatcher) GetChangefeedID() common.ChangeFeedID {
	return m.changefeedID
}

func (m *mockDispatcher) IsLowLatencyMode() bool {
	return m.lowLatencyMode
}

func (m *mockDispatcher) GetEventCollectorBatchConfig() (batchCount int, batchBytes int) {
	return 0, 0
}

func (m *mockDispatcher) GetTableSpan() *heartbeatpb.TableSpan {
	if m.tableSpan != nil {
		return m.tableSpan
	}
	return &heartbeatpb.TableSpan{
		TableID: 1,
	}
}

func (m *mockDispatcher) GetBDRMode() bool {
	return false
}

func (m *mockDispatcher) GetFilterConfig() *eventpb.FilterConfig {
	return &eventpb.FilterConfig{}
}

func (m *mockDispatcher) EnableSyncPoint() bool {
	return false
}

func (m *mockDispatcher) GetSyncPointInterval() time.Duration {
	return time.Second * 10
}

func (m *mockDispatcher) GetSkipSyncpointAtStartTs() bool {
	return m.skipSyncpointAtStartTs
}

func (m *mockDispatcher) GetResolvedTs() uint64 {
	if m.resolvedTs != 0 {
		return m.resolvedTs
	}
	return m.startTs
}

func (m *mockDispatcher) GetCheckpointTs() uint64 {
	return m.checkPointTs
}

func (m *mockDispatcher) GetTxnAtomicity() config.AtomicityLevel {
	return config.DefaultAtomicityLevel()
}

func (m *mockDispatcher) HandleEvents(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
	if m.handleEvents == nil {
		return false
	}
	m.events = append(m.events, events...)
	m.checkPointTs = m.events[len(m.events)-1].GetCommitTs()
	return m.handleEvents(m.events, wakeCallback)
}

func (m *mockDispatcher) GetIntegrityConfig() *eventpb.IntegrityConfig {
	return &eventpb.IntegrityConfig{}
}

func (m *mockDispatcher) IsOutputRawChangeEvent() bool {
	return false
}

func (m *mockDispatcher) EnableIgnoreUpdateOnlyColumns() bool {
	return m.enableIgnoreUpdateOnlyColumns
}

func (m *mockDispatcher) GetRouter() routing.Router {
	return m.router
}

func (m *mockDispatcher) HandleError(err error) {
	if m.handleError != nil {
		m.handleError(err)
	}
}

// mockEvent implements the Event interface for testing
type mockEvent struct {
	eventType    int
	seq          uint64
	dispatcherID common.DispatcherID
	commitTs     common.Ts
	startTs      common.Ts
	size         int64
	isPaused     bool
	len          int32
	epoch        uint64
}

func (m *mockEvent) GetType() int {
	return m.eventType
}

func (m *mockEvent) GetSeq() uint64 {
	return m.seq
}

func (m *mockEvent) GetEpoch() uint64 {
	return m.epoch
}

func (m *mockEvent) GetDispatcherID() common.DispatcherID {
	return m.dispatcherID
}

func (m *mockEvent) GetCommitTs() common.Ts {
	return m.commitTs
}

func (m *mockEvent) GetStartTs() common.Ts {
	return m.startTs
}

func (m *mockEvent) GetSize() int64 {
	return m.size
}

func (m *mockEvent) IsPaused() bool {
	return m.isPaused
}

func (m *mockEvent) Len() int32 {
	return m.len
}

// newTestEventCollector creates an EventCollector instance for testing
func newTestEventCollector(localServerID node.ID) *EventCollector {
	mc := messaging.NewMessageCenter(context.TODO(), localServerID, config.NewDefaultMessageCenterConfig("127.0.0.1:18300"), nil)
	appcontext.SetService(appcontext.MessageCenter, mc)
	return New(localServerID)
}

func TestVerifyEventSequence(t *testing.T) {
	tests := []struct {
		name           string
		lastEventSeq   uint64
		event          dispatcher.DispatcherEvent
		expectedResult bool
	}{
		{
			name:         "first event is handshake",
			lastEventSeq: 0,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeHandshakeEvent,
					seq:       1,
				},
			},
			expectedResult: true,
		},
		{
			name:         "first event is not handshake",
			lastEventSeq: 0,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDMLEvent,
					seq:       1,
				},
			},
			expectedResult: false,
		},
		{
			name:         "continuous DML event sequence",
			lastEventSeq: 1,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDMLEvent,
					seq:       2,
				},
			},
			expectedResult: true,
		},
		{
			name:         "discontinuous DML event sequence",
			lastEventSeq: 1,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDMLEvent,
					seq:       3,
				},
			},
			expectedResult: false,
		},
		{
			name:         "continuous DDL event sequence",
			lastEventSeq: 2,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDDLEvent,
					seq:       3,
				},
			},
			expectedResult: true,
		},
		{
			name:         "discontinuous DDL event sequence",
			lastEventSeq: 2,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDDLEvent,
					seq:       4,
				},
			},
			expectedResult: false,
		},
		{
			name:         "continuous batch DML event sequence",
			lastEventSeq: 3,
			event: dispatcher.DispatcherEvent{
				Event: &commonEvent.BatchDMLEvent{
					DMLEvents: []*commonEvent.DMLEvent{
						{Seq: 4},
						{Seq: 5},
					},
				},
			},
			expectedResult: true,
		},
		{
			name:         "discontinuous batch DML event sequence",
			lastEventSeq: 3,
			event: dispatcher.DispatcherEvent{
				Event: &commonEvent.BatchDMLEvent{
					DMLEvents: []*commonEvent.DMLEvent{
						{Seq: 5},
						{Seq: 6},
					},
				},
			},
			expectedResult: false,
		},
		{
			name:         "discontinuous sync point event sequence",
			lastEventSeq: 3,
			event: dispatcher.DispatcherEvent{
				Event: &commonEvent.SyncPointEvent{
					CommitTs: 100,
					Seq:      5,
				},
			},
			expectedResult: false,
		},
		{
			name:         "continuous resolved ts event sequence",
			lastEventSeq: 4,
			event: dispatcher.DispatcherEvent{
				Event: &commonEvent.ResolvedEvent{
					DispatcherID: common.NewDispatcherID(),
					ResolvedTs:   100,
					Version:      1,
					Epoch:        1,
					Seq:          4, // ResolvedEvent seq should equal lastEventSeq
				},
			},
			expectedResult: true,
		},
		{
			name:         "discontinuous resolved ts event sequence",
			lastEventSeq: 4,
			event: dispatcher.DispatcherEvent{
				Event: &commonEvent.ResolvedEvent{
					DispatcherID: common.NewDispatcherID(),
					ResolvedTs:   100,
					Version:      1,
					Epoch:        1,
					Seq:          3, // ResolvedEvent seq should equal lastEventSeq, but it's 3 instead of 4
				},
			},
			expectedResult: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stat := newDispatcherStatForTest(newMockDispatcher(common.NewDispatcherID(), 0), nil)
			state := stat.loadCurrentEpochState()
			state.lastEventSeq.Store(tt.lastEventSeq)
			result := stat.verifyEventSequence(tt.event, state)
			require.Equal(t, tt.expectedResult, result)
		})
	}
}

func TestFilterAndUpdateEventByCommitTs(t *testing.T) {
	tests := []struct {
		name              string
		lastEventCommitTs uint64
		gotDDLOnTs        bool
		gotSyncpointOnTS  bool
		event             dispatcher.DispatcherEvent
		expectedResult    bool
		expectedDDLOnTs   bool
		expectedSyncOnTs  bool
		expectedCommitTs  uint64
	}{
		{
			name:              "event with commit ts less than last commit ts",
			lastEventCommitTs: 100,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDMLEvent,
					commitTs:  90,
				},
			},
			expectedResult:   false,
			expectedDDLOnTs:  false,
			expectedSyncOnTs: false,
			expectedCommitTs: 100,
		},
		{
			name:              "DDL event with same commit ts and already got DDL",
			lastEventCommitTs: 100,
			gotDDLOnTs:        true,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDDLEvent,
					commitTs:  100,
				},
			},
			expectedResult:   false,
			expectedDDLOnTs:  true,
			expectedSyncOnTs: false,
			expectedCommitTs: 100,
		},
		{
			name:              "DDL event with same commit ts and not got DDL",
			lastEventCommitTs: 100,
			gotDDLOnTs:        false,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDDLEvent,
					commitTs:  100,
				},
			},
			expectedResult:   true,
			expectedDDLOnTs:  true,
			expectedSyncOnTs: false,
			expectedCommitTs: 100,
		},
		{
			name:              "SyncPoint event with same commit ts and already got SyncPoint",
			lastEventCommitTs: 101,
			gotSyncpointOnTS:  true,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeSyncPointEvent,
					commitTs:  101,
				},
			},
			expectedResult:   false,
			expectedDDLOnTs:  false,
			expectedSyncOnTs: true,
			expectedCommitTs: 101,
		},
		{
			name:              "SyncPoint event with same commit ts and not got SyncPoint",
			lastEventCommitTs: 101,
			gotSyncpointOnTS:  false,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeSyncPointEvent,
					commitTs:  101,
				},
			},
			expectedResult:   true,
			expectedDDLOnTs:  false,
			expectedSyncOnTs: true,
			expectedCommitTs: 101,
		},

		{
			name:              "DML event with larger commit ts",
			lastEventCommitTs: 100,
			gotDDLOnTs:        true,
			gotSyncpointOnTS:  true,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDMLEvent,
					commitTs:  110,
				},
			},
			expectedResult:   true,
			expectedDDLOnTs:  false,
			expectedSyncOnTs: false,
			expectedCommitTs: 110,
		},
		{
			name:              "BatchDML event with larger commit ts",
			lastEventCommitTs: 100,
			gotDDLOnTs:        true,
			gotSyncpointOnTS:  true,
			event: dispatcher.DispatcherEvent{
				Event: &commonEvent.BatchDMLEvent{
					DMLEvents: []*commonEvent.DMLEvent{
						{CommitTs: 110},
						{CommitTs: 110},
					},
				},
			},
			expectedResult:   true,
			expectedDDLOnTs:  false,
			expectedSyncOnTs: false,
			expectedCommitTs: 110,
		},
		{
			name:              "Resolved event with larger commit ts",
			lastEventCommitTs: 100,
			gotDDLOnTs:        true,
			gotSyncpointOnTS:  true,
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeResolvedEvent,
					commitTs:  110,
				},
			},
			expectedResult:   true,
			expectedDDLOnTs:  false,
			expectedSyncOnTs: false,
			expectedCommitTs: 100, // Resolved event should not update lastEventCommitTs
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stat := newDispatcherStatForTest(newMockDispatcher(common.NewDispatcherID(), 0), nil)
			stat.lastEventCommitTs.Store(tt.lastEventCommitTs)
			stat.gotDDLOnTs.Store(tt.gotDDLOnTs)
			stat.gotSyncpointOnTS.Store(tt.gotSyncpointOnTS)

			state := stat.loadCurrentEpochState()
			result := stat.shouldForwardEventByCommitTs(tt.event)
			if result {
				stat.updateCommitTsStateByEvents(state, []dispatcher.DispatcherEvent{tt.event})
			}
			require.Equal(t, tt.expectedResult, result)
			require.Equal(t, tt.expectedDDLOnTs, stat.gotDDLOnTs.Load())
			require.Equal(t, tt.expectedSyncOnTs, stat.gotSyncpointOnTS.Load())
			require.Equal(t, tt.expectedCommitTs, stat.lastEventCommitTs.Load())
		})
	}
}

func TestUpdateCommitTsStateByEvents(t *testing.T) {
	t.Parallel()

	stat := newDispatcherStatForTest(newMockDispatcher(common.NewDispatcherID(), 0), nil)
	stat.lastEventCommitTs.Store(100)
	stat.gotDDLOnTs.Store(true)
	stat.gotSyncpointOnTS.Store(true)
	state := stat.loadCurrentEpochState()
	state.maxEventTs.Store(100)

	stat.updateCommitTsStateByEvents(state, []dispatcher.DispatcherEvent{
		{
			Event: &mockEvent{
				eventType: commonEvent.TypeResolvedEvent,
				commitTs:  105,
			},
		},
		{
			Event: &mockEvent{
				eventType: commonEvent.TypeDMLEvent,
				commitTs:  110,
			},
		},
	})

	require.Equal(t, uint64(110), stat.lastEventCommitTs.Load())
	require.False(t, stat.gotDDLOnTs.Load())
	require.False(t, stat.gotSyncpointOnTS.Load())
	require.Equal(t, uint64(110), state.maxEventTs.Load())
}

func TestHandleSignalEvent(t *testing.T) {
	localServerID := node.ID("local-server")
	remoteServerID := node.ID("remote-server")
	anotherRemoteServerID := node.ID("another-remote-server")

	tests := []struct {
		name                        string
		event                       dispatcher.DispatcherEvent
		initialState                func(*dispatcherStat)
		expectedEventServiceID      node.ID
		expectedReceivingData       bool
		expectedAwaitingLocalReady  bool
		expectedPendingRemoteTarget node.ID
		expectedPanic               bool
	}{
		{
			name: "ignore signal event when already connected to local server",
			event: dispatcher.DispatcherEvent{
				From: &localServerID,
				Event: &mockEvent{
					eventType: commonEvent.TypeReadyEvent,
				},
			},
			initialState: func(stat *dispatcherStat) {
				setSessionState(stat.session, localServerID, false, "")
			},
			expectedEventServiceID:      localServerID,
			expectedReceivingData:       true,
			expectedAwaitingLocalReady:  false,
			expectedPendingRemoteTarget: "",
		},
		{
			name: "ignore signal event from unknown server",
			event: dispatcher.DispatcherEvent{
				From: &anotherRemoteServerID,
				Event: &mockEvent{
					eventType: commonEvent.TypeReadyEvent,
				},
			},
			initialState: func(stat *dispatcherStat) {
				setSessionState(stat.session, "", true, remoteServerID)
			},
			expectedEventServiceID:      "",
			expectedReceivingData:       false,
			expectedAwaitingLocalReady:  true,
			expectedPendingRemoteTarget: remoteServerID,
		},
		{
			name: "handle ready event from local server with callback",
			event: dispatcher.DispatcherEvent{
				From: &localServerID,
				Event: &mockEvent{
					eventType: commonEvent.TypeReadyEvent,
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionRegistering(stat.session, localServerID)
				setSessionReadyCallback(stat.session, func() {})
			},
			expectedEventServiceID:      localServerID,
			expectedReceivingData:       true,
			expectedAwaitingLocalReady:  false,
			expectedPendingRemoteTarget: "",
		},
		{
			name: "handle ready event from local server without callback",
			event: dispatcher.DispatcherEvent{
				From: &localServerID,
				Event: &mockEvent{
					eventType: commonEvent.TypeReadyEvent,
				},
			},
			initialState: func(stat *dispatcherStat) {
				setSessionState(stat.session, "", true, remoteServerID)
			},
			expectedEventServiceID:      localServerID,
			expectedReceivingData:       true,
			expectedAwaitingLocalReady:  false,
			expectedPendingRemoteTarget: "",
		},
		{
			name: "handle ready event from remote server",
			event: dispatcher.DispatcherEvent{
				From: &remoteServerID,
				Event: &mockEvent{
					eventType: commonEvent.TypeReadyEvent,
				},
			},
			initialState: func(stat *dispatcherStat) {
				setSessionState(stat.session, "", true, remoteServerID)
			},
			expectedEventServiceID:      remoteServerID,
			expectedReceivingData:       true,
			expectedAwaitingLocalReady:  true,
			expectedPendingRemoteTarget: "",
		},
		{
			name: "ignore duplicate ready event from remote server",
			event: dispatcher.DispatcherEvent{
				From: &remoteServerID,
				Event: &mockEvent{
					eventType: commonEvent.TypeReadyEvent,
				},
			},
			initialState: func(stat *dispatcherStat) {
				setSessionState(stat.session, remoteServerID, true, "")
			},
			expectedEventServiceID:      remoteServerID,
			expectedReceivingData:       true,
			expectedAwaitingLocalReady:  true,
			expectedPendingRemoteTarget: "",
		},
		{
			name: "handle not reusable event from remote server",
			event: dispatcher.DispatcherEvent{
				From: &remoteServerID,
				Event: &mockEvent{
					eventType: commonEvent.TypeNotReusableEvent,
				},
			},
			initialState: func(stat *dispatcherStat) {
				setSessionState(stat.session, "", true, remoteServerID)
				setSessionRemoteCandidates(stat.session, []string{anotherRemoteServerID.String()})
			},
			expectedEventServiceID:      "",
			expectedReceivingData:       false,
			expectedAwaitingLocalReady:  true,
			expectedPendingRemoteTarget: anotherRemoteServerID,
		},
		{
			name: "panic on not reusable event from local server",
			event: dispatcher.DispatcherEvent{
				From: &localServerID,
				Event: &mockEvent{
					eventType: commonEvent.TypeNotReusableEvent,
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionRegistering(stat.session, remoteServerID)
			},
			expectedPanic: true,
		},
		{
			name: "panic on unknown signal event type",
			event: dispatcher.DispatcherEvent{
				From: &localServerID,
				Event: &mockEvent{
					eventType: -1, // Unknown event type
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionRegistering(stat.session, remoteServerID)
			},
			expectedPanic: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stat := newDispatcherStat(newMockDispatcher(common.NewDispatcherID(), 0), newTestEventCollector(localServerID), nil)
			if tt.initialState != nil {
				tt.initialState(stat)
			}

			if tt.expectedPanic {
				require.Panics(t, func() {
					stat.handleSignalEvent(tt.event)
				})
				return
			}

			stat.handleSignalEvent(tt.event)
			currentEventServiceID, localReadyPending, pendingRemoteTarget := sessionState(stat.session)
			require.Equal(t, tt.expectedEventServiceID, currentEventServiceID)
			require.Equal(t, tt.expectedReceivingData, stat.session.isReceivingDataEvent())
			require.Equal(t, tt.expectedAwaitingLocalReady, localReadyPending)
			require.Equal(t, tt.expectedPendingRemoteTarget, pendingRemoteTarget)
		})
	}
}

func TestRemoteReadyClearsRemoteCandidates(t *testing.T) {
	localServerID := node.ID("local-server")
	remoteServerID := node.ID("remote-server")
	fallbackRemoteServerID := node.ID("fallback-remote-server")

	newSignalEvent := func(from node.ID, eventType int) dispatcher.DispatcherEvent {
		return dispatcher.DispatcherEvent{
			From: &from,
			Event: &mockEvent{
				eventType: eventType,
			},
		}
	}

	mockDisp := newMockDispatcher(common.NewDispatcherID(), 0)
	mockEventCollector := newTestEventCollector(localServerID)
	stat := newDispatcherStat(mockDisp, mockEventCollector, nil)

	// Remote probing has a fallback queue. Once a remote ready is accepted, the
	// fallback candidates must be cleared so later re-register failures do not
	// fall back to stale nodes.
	setSessionState(stat.session, "", true, remoteServerID)
	setSessionRemoteCandidates(stat.session, []string{fallbackRemoteServerID.String()})

	stat.handleSignalEvent(newSignalEvent(remoteServerID, commonEvent.TypeReadyEvent))
	requireDispatcherRequests(
		t,
		readDispatcherRequests(t, mockEventCollector, 1),
		dispatcherRequestRecord{to: remoteServerID, action: eventpb.ActionType_ACTION_TYPE_RESET},
	)

	stat.session.retryCurrentRegistrationIfRemovedFrom(remoteServerID)
	requireDispatcherRequests(
		t,
		readDispatcherRequests(t, mockEventCollector, 1),
		dispatcherRequestRecord{to: remoteServerID, action: eventpb.ActionType_ACTION_TYPE_REGISTER},
	)

	// If remoteCandidates is not cleared by the earlier ready acceptance, this
	// not reusable event would incorrectly trigger a register to the fallback
	// candidate.
	stat.handleSignalEvent(newSignalEvent(remoteServerID, commonEvent.TypeNotReusableEvent))
	requireNoDispatcherRequest(t, mockEventCollector)
}

func TestHandleLocalReadyEventCleansUpRemoteRegistrations(t *testing.T) {
	localServerID := node.ID("local-server")
	remoteServerID := node.ID("remote-server")
	anotherRemoteServerID := node.ID("another-remote-server")
	dispatcherID := common.NewDispatcherID()

	newReadyEvent := func(from node.ID) dispatcher.DispatcherEvent {
		return dispatcher.DispatcherEvent{
			From: &from,
			Event: &mockEvent{
				eventType: commonEvent.TypeReadyEvent,
			},
		}
	}

	t.Run("local ready removes pending remote register and resets local", func(t *testing.T) {
		mockDisp := newMockDispatcher(dispatcherID, 0)
		mockEventCollector := newTestEventCollector(localServerID)
		stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
		setSessionState(stat.session, "", true, remoteServerID)

		stat.handleSignalEvent(newReadyEvent(localServerID))

		requireDispatcherRequests(
			t,
			readDispatcherRequests(t, mockEventCollector, 2),
			dispatcherRequestRecord{to: remoteServerID, action: eventpb.ActionType_ACTION_TYPE_REMOVE},
			dispatcherRequestRecord{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_RESET},
		)
		requireNoDispatcherRequest(t, mockEventCollector)
	})

	t.Run("local ready removes current remote and pending remote without duplicates", func(t *testing.T) {
		mockDisp := newMockDispatcher(dispatcherID, 0)
		mockEventCollector := newTestEventCollector(localServerID)
		stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
		setSessionState(stat.session, remoteServerID, true, anotherRemoteServerID)

		stat.handleSignalEvent(newReadyEvent(localServerID))

		requireDispatcherRequests(
			t,
			readDispatcherRequests(t, mockEventCollector, 3),
			dispatcherRequestRecord{to: remoteServerID, action: eventpb.ActionType_ACTION_TYPE_REMOVE},
			dispatcherRequestRecord{to: anotherRemoteServerID, action: eventpb.ActionType_ACTION_TYPE_REMOVE},
			dispatcherRequestRecord{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_RESET},
		)
		requireNoDispatcherRequest(t, mockEventCollector)
	})

	t.Run("local ready with callback still removes speculative remote register", func(t *testing.T) {
		mockDisp := newMockDispatcher(dispatcherID, 0)
		mockEventCollector := newTestEventCollector(localServerID)
		stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
		setSessionState(stat.session, "", true, remoteServerID)
		setSessionReadyCallback(stat.session, func() {})

		stat.handleSignalEvent(newReadyEvent(localServerID))

		requireDispatcherRequests(
			t,
			readDispatcherRequests(t, mockEventCollector, 1),
			dispatcherRequestRecord{to: remoteServerID, action: eventpb.ActionType_ACTION_TYPE_REMOVE},
		)
		requireNoDispatcherRequest(t, mockEventCollector)
	})
}

func TestLocalReadyWaitsForRemoteProgress(t *testing.T) {
	localServerID := node.ID("local-server")
	remoteServerID := node.ID("remote-server")
	tests := []struct {
		name          string
		remoteReadyMs int64
		checkpointMs  int64
		deliveredMs   int64
		baselineMs    int64
		localLagMs    int64
		legacyLocal   bool
	}{
		{
			name:          "remote ready is the baseline before data arrives",
			remoteReadyMs: 160000, checkpointMs: 100000, deliveredMs: 100000,
			baselineMs: 160000, localLagMs: 5000,
		},
		{
			name:          "delivered progress replaces the remote ready baseline",
			remoteReadyMs: 160000, checkpointMs: 110000, deliveredMs: 130000,
			baselineMs: 130000, localLagMs: 5000,
		},
		{
			name:          "delivered progress advances beyond remote ready",
			remoteReadyMs: 160000, checkpointMs: 110000, deliveredMs: 190000,
			baselineMs: 190000, localLagMs: 5000,
		},
		{
			name:          "checkpoint is ahead of delivered resolved ts",
			remoteReadyMs: 160000, checkpointMs: 140000, deliveredMs: 130000,
			baselineMs: 140000, localLagMs: 5000,
		},
		{
			name:          "legacy remote ready uses dispatcher progress",
			remoteReadyMs: 0, checkpointMs: 110000, deliveredMs: 130000,
			baselineMs: 130000, localLagMs: 5000,
		},
		{
			name:          "local is less than five seconds behind",
			remoteReadyMs: 160000, checkpointMs: 110000, deliveredMs: 130000,
			baselineMs: 130000, localLagMs: 4999,
		},
		{
			name:          "local has the same physical timestamp",
			remoteReadyMs: 160000, checkpointMs: 110000, deliveredMs: 130000,
			baselineMs: 130000, localLagMs: 0,
		},
		{
			name:          "local is ahead of remote by more than five seconds",
			remoteReadyMs: 160000, checkpointMs: 110000, deliveredMs: 130000,
			baselineMs: 130000, localLagMs: -10000,
		},
		{
			name:          "legacy local ready switches before remote data arrives",
			remoteReadyMs: 160000, checkpointMs: 100000, deliveredMs: 100000,
			baselineMs: 160000, localLagMs: 5000, legacyLocal: true,
		},
		{
			name:          "legacy local ready switches after legacy remote delivers data",
			remoteReadyMs: 0, checkpointMs: 110000, deliveredMs: 130000,
			baselineMs: 130000, localLagMs: 5000, legacyLocal: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockDisp := newMockDispatcher(common.NewDispatcherID(), oracle.ComposeTS(100000, 0))
			var messages []*messaging.TargetMessage
			stat := newDispatcherStatInternal(mockDisp, nil, localServerID, func(msg *messaging.TargetMessage) {
				messages = append(messages, msg)
			}, nil)
			setSessionState(stat.session, "", true, remoteServerID)
			sendReady := func(from node.ID, resolvedTs uint64) {
				ready := commonEvent.NewReadyEvent(mockDisp.id, resolvedTs)
				if tt.legacyLocal && from == localServerID {
					payload, err := commonEvent.MarshalEventWithHeader(
						commonEvent.TypeReadyEvent, commonEvent.ReadyEventVersion1, mockDisp.id.Marshal())
					require.NoError(t, err)
					require.NoError(t, ready.Unmarshal(payload))
					require.Zero(t, ready.ResolvedTs)
				}
				stat.handleSignalEvent(dispatcher.DispatcherEvent{From: &from, Event: &ready})
			}
			sendReady(remoteServerID, oracle.ComposeTS(tt.remoteReadyMs, 0))
			require.Equal(t, remoteServerID, stat.session.getEventServiceID())
			require.Len(t, messages, 1)
			require.Equal(t, remoteServerID, messages[0].To)
			require.Equal(t, eventpb.ActionType_ACTION_TYPE_RESET, messages[0].Message[0].(*messaging.DispatcherRequest).ActionType)
			messages = nil

			// Model the progress delivered after remote takes over. Logical TSO
			// bits must not affect the inclusive five-second physical-time limit.
			mockDisp.checkPointTs = oracle.ComposeTS(tt.checkpointMs, 0)
			mockDisp.resolvedTs = oracle.ComposeTS(tt.deliveredMs, 0)
			if mockDisp.resolvedTs > mockDisp.startTs {
				mockDisp.resolvedTs += 20
			}
			epoch := stat.loadCurrentEpochState().epoch
			// Enforce the lag limit only when local reports progress. Legacy ready
			// payloads omit it and must retain the original immediate switch.
			if !tt.legacyLocal {
				sendReady(localServerID, oracle.ComposeTS(tt.baselineMs-5001, 0))
				current, pendingLocal, pendingRemote := sessionState(stat.session)
				require.Equal(t, remoteServerID, current)
				require.True(t, pendingLocal)
				require.Empty(t, pendingRemote)
				require.Empty(t, messages)
				require.Equal(t, epoch, stat.loadCurrentEpochState().epoch)
			}

			localResolvedTs := oracle.ComposeTS(tt.baselineMs-tt.localLagMs, 0)
			sendReady(localServerID, localResolvedTs)
			current, pendingLocal, pendingRemote := sessionState(stat.session)
			require.Equal(t, localServerID, current)
			require.False(t, pendingLocal)
			require.Empty(t, pendingRemote)
			require.Len(t, messages, 2)
			require.Equal(t, remoteServerID, messages[0].To)
			require.Equal(t, eventpb.ActionType_ACTION_TYPE_REMOVE, messages[0].Message[0].(*messaging.DispatcherRequest).ActionType)
			require.Equal(t, localServerID, messages[1].To)
			reset := messages[1].Message[0].(*messaging.DispatcherRequest)
			require.Equal(t, eventpb.ActionType_ACTION_TYPE_RESET, reset.ActionType)
			require.Equal(t, mockDisp.checkPointTs, reset.StartTs)
			require.Equal(t, epoch+1, reset.Epoch)
			require.Zero(t, stat.session.connState.getRemoteReadyResolvedTs())

			messages = nil
			sendReady(localServerID, localResolvedTs)
			require.Empty(t, messages)
		})
	}
}

func TestInitialLocalReadyCallbackIsOneShot(t *testing.T) {
	localServerID := node.ID("local-server")
	dispatcherID := common.NewDispatcherID()

	newReadyEvent := func(from node.ID) dispatcher.DispatcherEvent {
		return dispatcher.DispatcherEvent{
			From: &from,
			Event: &mockEvent{
				eventType: commonEvent.TypeReadyEvent,
			},
		}
	}

	mockDisp := newMockDispatcher(dispatcherID, 0)
	mockEventCollector := newTestEventCollector(localServerID)
	stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
	callbackCount := 0
	setSessionState(stat.session, "", true, "")
	setSessionReadyCallback(stat.session, func() {
		callbackCount++
	})

	stat.handleSignalEvent(newReadyEvent(localServerID))
	require.Equal(t, 1, callbackCount)
	require.Nil(t, stat.session.readyCallback)
	requireNoDispatcherRequest(t, mockEventCollector)

	stat.session.commitLocalRegistration()
	requireDispatcherRequests(
		t,
		readDispatcherRequests(t, mockEventCollector, 1),
		dispatcherRequestRecord{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_RESET},
	)

	require.True(t, stat.session.retryCurrentRegistrationIfRemovedFrom(localServerID))
	requireDispatcherRequests(
		t,
		readDispatcherRequests(t, mockEventCollector, 1),
		dispatcherRequestRecord{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_REGISTER},
	)

	stat.handleSignalEvent(newReadyEvent(localServerID))
	require.Equal(t, 1, callbackCount)
	requireDispatcherRequests(
		t,
		readDispatcherRequests(t, mockEventCollector, 1),
		dispatcherRequestRecord{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_RESET},
	)
	requireNoDispatcherRequest(t, mockEventCollector)
}

func TestIsFromCurrentEpoch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		event          dispatcher.DispatcherEvent
		epoch          uint64
		lastEventSeq   uint64
		expectedResult bool
	}{
		{
			name: "first event is not handshake but epoch matches",
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeResolvedEvent,
					epoch:     1,
				},
			},
			epoch:          1,
			lastEventSeq:   0,
			expectedResult: true,
		},
		{
			name: "first event is handshake",
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeHandshakeEvent,
					epoch:     1,
				},
			},
			epoch:          1,
			lastEventSeq:   0,
			expectedResult: true,
		},
		{
			name: "subsequent event with correct epoch",
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeDMLEvent,
					epoch:     1,
				},
			},
			epoch:          1,
			lastEventSeq:   1,
			expectedResult: true,
		},
		{
			name: "stale epoch event",
			event: dispatcher.DispatcherEvent{
				Event: &mockEvent{
					eventType: commonEvent.TypeResolvedEvent,
					epoch:     1,
				},
			},
			epoch:          2, // dispatcher epoch is 2, event epoch is 1
			lastEventSeq:   1,
			expectedResult: false,
		},
		{
			name: "batch dml with correct epoch",
			event: dispatcher.DispatcherEvent{
				Event: &commonEvent.BatchDMLEvent{
					DMLEvents: []*commonEvent.DMLEvent{
						{Epoch: 2},
						{Epoch: 2},
					},
				},
			},
			epoch:          2,
			lastEventSeq:   5,
			expectedResult: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stat := newDispatcherStatForTest(newMockDispatcher(common.NewDispatcherID(), 0), nil)
			state := newDispatcherEpochState(tt.epoch, tt.lastEventSeq, stat.target.GetStartTs())
			stat.currentEpoch.Store(state)
			result := stat.isFromCurrentEpoch(tt.event, state)
			require.Equal(t, tt.expectedResult, result)
		})
	}
}

func TestHandleDataEvents(t *testing.T) {
	localServerID := node.ID("local-server")
	remoteServerID := node.ID("remote-server")

	normalHandleEvents := func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
		return len(events) > 0
	}

	tests := []struct {
		name           string
		events         []dispatcher.DispatcherEvent
		initialState   func(*dispatcherStat)
		handleEvents   func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool)
		expectedResult bool
	}{
		{
			name: "return false when event epoch is stale",
			events: []dispatcher.DispatcherEvent{
				{
					From: &remoteServerID,
					Event: &mockEvent{
						eventType: commonEvent.TypeDMLEvent,
						seq:       2,
						epoch:     1,
						commitTs:  100,
					},
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionReceiving(stat.session, remoteServerID)
				stat.currentEpoch.Store(newDispatcherEpochState(2, 1, stat.target.GetStartTs()))
			},
			handleEvents:   normalHandleEvents,
			expectedResult: false,
		},
		{
			name: "handle DML events normally",
			events: []dispatcher.DispatcherEvent{
				{
					From: &remoteServerID,
					Event: &mockEvent{
						eventType: commonEvent.TypeDMLEvent,
						seq:       2,
						epoch:     2,
						commitTs:  100,
					},
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionReceiving(stat.session, remoteServerID)
				stat.currentEpoch.Store(newDispatcherEpochState(2, 1, stat.target.GetStartTs()))
				stat.lastEventCommitTs.Store(50)
			},
			handleEvents:   normalHandleEvents,
			expectedResult: true,
		},
		{
			name: "return false when event sequence is discontinuous",
			events: []dispatcher.DispatcherEvent{
				{
					From: &remoteServerID,
					Event: &mockEvent{
						eventType: commonEvent.TypeDMLEvent,
						seq:       3,
						epoch:     10,
						commitTs:  100,
					},
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionReceiving(stat.session, remoteServerID)
				stat.currentEpoch.Store(newDispatcherEpochState(10, 1, stat.target.GetStartTs()))
				stat.lastEventCommitTs.Store(50)
			},
			handleEvents:   normalHandleEvents,
			expectedResult: false,
		},
		{
			name: "handle DDL event normally",
			events: []dispatcher.DispatcherEvent{
				{
					From: &remoteServerID,
					Event: &commonEvent.DDLEvent{
						Version:    commonEvent.DDLEventVersion1,
						FinishedTs: 100,
						Epoch:      10,
						Seq:        2,
						TableInfo:  &common.TableInfo{},
					},
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionReceiving(stat.session, remoteServerID)
				stat.currentEpoch.Store(newDispatcherEpochState(10, 1, stat.target.GetStartTs()))
				stat.lastEventCommitTs.Store(50)
			},
			handleEvents:   normalHandleEvents,
			expectedResult: true,
		},
		{
			name: "handle BatchDML event normally",
			events: []dispatcher.DispatcherEvent{
				{
					From: &remoteServerID,
					Event: &commonEvent.BatchDMLEvent{
						Rows:    chunk.NewEmptyChunk(nil),
						RawRows: []byte("test batchDML event"),
						DMLEvents: []*commonEvent.DMLEvent{
							{
								Seq:      2,
								Epoch:    10,
								CommitTs: 100,
							},
							{
								Seq:      3,
								Epoch:    10,
								CommitTs: 100,
							},
						},
					},
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionReceiving(stat.session, remoteServerID)
				stat.currentEpoch.Store(newDispatcherEpochState(10, 1, stat.target.GetStartTs()))
				stat.lastEventCommitTs.Store(50)
				stat.tableInfo.Store(&common.TableInfo{})
			},
			handleEvents:   normalHandleEvents,
			expectedResult: true,
		},
		{
			name: "handle Resolved event normally",
			events: []dispatcher.DispatcherEvent{
				{
					From: &remoteServerID,
					Event: &mockEvent{
						eventType: commonEvent.TypeResolvedEvent,
						seq:       1,
						epoch:     10,
						commitTs:  100,
					},
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionReceiving(stat.session, remoteServerID)
				stat.currentEpoch.Store(newDispatcherEpochState(10, 1, stat.target.GetStartTs()))
				stat.lastEventCommitTs.Store(50)
			},
			handleEvents:   normalHandleEvents,
			expectedResult: true,
		},
		{
			name: "ignore events with commit ts less than last commit ts",
			events: []dispatcher.DispatcherEvent{
				{
					From: &remoteServerID,
					Event: &mockEvent{
						eventType: commonEvent.TypeDMLEvent,
						seq:       2,
						epoch:     20,
						commitTs:  40,
					},
				},
			},
			initialState: func(stat *dispatcherStat) {
				markSessionReceiving(stat.session, remoteServerID)
				stat.currentEpoch.Store(newDispatcherEpochState(20, 1, stat.target.GetStartTs()))
				stat.lastEventCommitTs.Store(50)
			},
			handleEvents:   normalHandleEvents,
			expectedResult: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stat := newDispatcherStat(newMockDispatcher(common.NewDispatcherID(), 0), newTestEventCollector(localServerID), nil)
			stat.target.(*mockDispatcher).handleEvents = tt.handleEvents

			if tt.initialState != nil {
				tt.initialState(stat)
			}

			result := stat.handleDataEvents(tt.events...)
			require.Equal(t, tt.expectedResult, result)
		})
	}
}

func createNodeID(id string) *node.ID {
	nid := node.ID(id)
	return &nid
}

func TestHandleBatchDataEvents(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		events         []dispatcher.DispatcherEvent
		currentService node.ID
		lastSeq        uint64
		lastCommitTs   uint64
		epoch          uint64
		want           bool
	}{
		{
			name: "valid events from current service",
			events: []dispatcher.DispatcherEvent{
				{
					From:  createNodeID("service1"),
					Event: &commonEvent.DMLEvent{Seq: 4, Epoch: 3, CommitTs: 100},
				},
				{
					From:  createNodeID("service1"),
					Event: &commonEvent.DMLEvent{Seq: 5, Epoch: 3, CommitTs: 101},
				},
			},
			currentService: node.ID("service1"),
			lastSeq:        3,
			lastCommitTs:   99,
			epoch:          3,
			want:           true,
		},
		{
			name: "invalid sequence",
			events: []dispatcher.DispatcherEvent{
				{
					From:  createNodeID("service1"),
					Event: &commonEvent.DMLEvent{Seq: 5, Epoch: 3, CommitTs: 100},
				},
			},
			currentService: node.ID("service1"),
			lastSeq:        3,
			lastCommitTs:   99,
			epoch:          3,
			want:           false,
		},
		{
			name: "stale events mixed with valid events",
			events: []dispatcher.DispatcherEvent{
				{
					From:  createNodeID("service2"),
					Event: &commonEvent.DMLEvent{Seq: 1, Epoch: 2, CommitTs: 100},
				},
				{
					From:  createNodeID("service1"),
					Event: &commonEvent.DMLEvent{Seq: 2, Epoch: 3, CommitTs: 101},
				},
			},
			currentService: node.ID("service1"),
			lastSeq:        1,
			lastCommitTs:   99,
			epoch:          3,
			want:           true,
		},
	}

	normalHandleEvents := func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
		return len(events) > 0
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDisp := newMockDispatcher(common.NewDispatcherID(), 0)
			mockDisp.handleEvents = normalHandleEvents
			mockEventCollector := newTestEventCollector(tt.currentService)
			stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
			stat.loadCurrentEpochState().lastEventSeq.Store(tt.lastSeq)
			stat.lastEventCommitTs.Store(tt.lastCommitTs)
			state := stat.loadCurrentEpochState()
			stat.currentEpoch.Store(newDispatcherEpochState(tt.epoch, state.lastEventSeq.Load(), state.maxEventTs.Load()))
			markSessionReceiving(stat.session, tt.currentService)

			got := stat.handleBatchDataEvents(tt.events)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestInjectResetDispatcherAfterBatchDataEvents(t *testing.T) {
	failpointName := "github.com/pingcap/ticdc/downstreamadapter/eventcollector/InjectResetDispatcherAfterBatchDataEvents"
	require.NoError(t, failpoint.Enable(failpointName, `1*return(true)`))
	defer func() {
		require.NoError(t, failpoint.Disable(failpointName))
	}()

	localServerID := node.ID("local-server")
	dispatcherID := common.NewDispatcherID()
	mockDisp := newMockDispatcher(dispatcherID, 100)
	mockDisp.handleEvents = func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
		return len(events) > 0
	}
	collector := newTestEventCollector(localServerID)
	stat := newDispatcherStat(mockDisp, collector, nil)
	stat.currentEpoch.Store(newDispatcherEpochState(1, 1, stat.target.GetStartTs()))
	stat.lastEventCommitTs.Store(100)
	markSessionReceiving(stat.session, localServerID)

	require.True(t, stat.handleBatchDataEvents([]dispatcher.DispatcherEvent{
		{
			From: &localServerID,
			Event: &commonEvent.DMLEvent{
				Seq:      2,
				Epoch:    1,
				CommitTs: 101,
			},
		},
	}))
	requireDispatcherRequests(
		t,
		readDispatcherRequests(t, collector, 1),
		dispatcherRequestRecord{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_RESET},
	)
	require.Equal(t, uint64(2), stat.loadCurrentEpochState().epoch)
	require.Equal(t, uint64(101), stat.loadCurrentEpochState().maxEventTs.Load())
}

func TestHandleSingleDataEvents(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		events         []dispatcher.DispatcherEvent
		currentService node.ID
		lastSeq        uint64
		lastCommitTs   uint64
		epoch          uint64
		want           bool
	}{
		{
			name: "multiple events",
			events: []dispatcher.DispatcherEvent{
				{Event: &commonEvent.DDLEvent{}},
				{Event: &commonEvent.DDLEvent{}},
			},
			currentService: node.ID("service1"),
			lastSeq:        1,
			want:           false,
		},
		{
			name: "stale service",
			events: []dispatcher.DispatcherEvent{
				{
					From:  createNodeID("service2"),
					Event: &commonEvent.DDLEvent{Seq: 2, Epoch: 9},
				},
			},
			currentService: node.ID("service1"),
			lastSeq:        1,
			epoch:          10,
			want:           false,
		},
		{
			name: "invalid sequence",
			events: []dispatcher.DispatcherEvent{
				{
					From:  createNodeID("service1"),
					Event: &commonEvent.DDLEvent{Seq: 3, Epoch: 10},
				},
			},
			currentService: node.ID("service1"),
			lastSeq:        1,
			epoch:          10,
			want:           false,
		},
		{
			name: "valid DDL event",
			events: []dispatcher.DispatcherEvent{
				{
					From:  createNodeID("service1"),
					Event: &commonEvent.DDLEvent{Seq: 2, Epoch: 10, FinishedTs: 100},
				},
			},
			currentService: node.ID("service1"),
			lastSeq:        1,
			lastCommitTs:   99,
			epoch:          10,
			want:           true,
		},
	}

	normalHandleEvents := func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
		return len(events) > 0
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDisp := newMockDispatcher(common.NewDispatcherID(), 0)
			mockDisp.handleEvents = normalHandleEvents
			mockEventCollector := newTestEventCollector(tt.currentService)
			stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
			stat.loadCurrentEpochState().lastEventSeq.Store(tt.lastSeq)
			stat.lastEventCommitTs.Store(tt.lastCommitTs)
			state := stat.loadCurrentEpochState()
			stat.currentEpoch.Store(newDispatcherEpochState(tt.epoch, state.lastEventSeq.Load(), state.maxEventTs.Load()))
			markSessionReceiving(stat.session, tt.currentService)

			// Special handling for multiple events test case - it should panic
			if tt.name == "multiple events" {
				require.Panics(t, func() {
					stat.handleSingleDataEvents(tt.events)
				})
			} else {
				got := stat.handleSingleDataEvents(tt.events)
				require.Equal(t, tt.want, got)
			}
		})
	}
}

func TestHandleSingleDataEventsUpdatesDDLStateAndDedupsSameTsDDL(t *testing.T) {
	t.Parallel()

	mockDisp := newMockDispatcher(common.NewDispatcherID(), 0)
	mockDisp.handleEvents = func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
		return len(events) > 0
	}

	currentService := node.ID("service1")
	stat := newDispatcherStatForTest(mockDisp, nil)
	stat.lastEventCommitTs.Store(99)
	stat.currentEpoch.Store(newDispatcherEpochState(10, 1, stat.target.GetStartTs()))
	markSessionReceiving(stat.session, currentService)

	firstDDL := dispatcher.DispatcherEvent{
		From: createNodeID("service1"),
		Event: &commonEvent.DDLEvent{
			Seq:        2,
			Epoch:      10,
			FinishedTs: 100,
		},
	}
	secondDDL := dispatcher.DispatcherEvent{
		From: createNodeID("service1"),
		Event: &commonEvent.DDLEvent{
			Seq:        3,
			Epoch:      10,
			FinishedTs: 100,
		},
	}

	require.True(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{firstDDL}))
	require.Equal(t, uint64(100), stat.lastEventCommitTs.Load())
	require.True(t, stat.gotDDLOnTs.Load())
	require.False(t, stat.gotSyncpointOnTS.Load())
	require.Len(t, mockDisp.events, 1)

	require.False(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{secondDDL}))
	require.Equal(t, uint64(100), stat.lastEventCommitTs.Load())
	require.True(t, stat.gotDDLOnTs.Load())
	require.False(t, stat.gotSyncpointOnTS.Load())
	require.Len(t, mockDisp.events, 1)
}

func TestHandleDDLErrorWithTableRouting(t *testing.T) {
	mock := newMockDispatcher(common.NewDispatcherID(), 0)
	mock.tableSpan = &heartbeatpb.TableSpan{TableID: 1}
	var err error
	mock.router, err = routing.NewRouter(mock.changefeedID, false, []*config.DispatchRule{
		{Matcher: []string{"test.*"}, TargetSchema: "destination"},
	})
	require.NoError(t, err)
	mock.handleEvents = func([]dispatcher.DispatcherEvent, func()) bool { return true }
	stat := newDispatcherStatForTest(mock, nil)
	stat.currentEpoch.Store(newDispatcherEpochState(10, 1, 0))
	markSessionReceiving(stat.session, node.ID("service1"))
	stat.lastEventCommitTs.Store(100)
	stat.tableInfoVersion.Store(90)
	stat.gotDDLOnTs.Store(true)
	ddl := &commonEvent.DDLEvent{Seq: 2, Epoch: 10, FinishedTs: 100, Err: "partitioned table is unsupported"}
	require.True(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{
		dispatcher.NewDispatcherEvent(createNodeID("service1"), ddl),
	}))
	require.Len(t, mock.events, 1)
	require.Same(t, ddl, mock.events[0].Event)
	require.Equal(t, uint64(90), stat.tableInfoVersion.Load())
}

func TestHandleSingleDataEventsUpdatesSyncPointStateAndDedupsSameTsSyncPoint(t *testing.T) {
	t.Parallel()

	mockDisp := newMockDispatcher(common.NewDispatcherID(), 0)
	mockDisp.handleEvents = func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
		return len(events) > 0
	}

	currentService := node.ID("service1")
	stat := newDispatcherStatForTest(mockDisp, nil)
	stat.lastEventCommitTs.Store(199)
	stat.currentEpoch.Store(newDispatcherEpochState(10, 1, stat.target.GetStartTs()))
	markSessionReceiving(stat.session, currentService)

	firstSyncPoint := dispatcher.DispatcherEvent{
		From: createNodeID("service1"),
		Event: &commonEvent.SyncPointEvent{
			Seq:      2,
			Epoch:    10,
			CommitTs: 200,
		},
	}
	secondSyncPoint := dispatcher.DispatcherEvent{
		From: createNodeID("service1"),
		Event: &commonEvent.SyncPointEvent{
			Seq:      3,
			Epoch:    10,
			CommitTs: 200,
		},
	}

	require.True(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{firstSyncPoint}))
	require.Equal(t, uint64(200), stat.lastEventCommitTs.Load())
	require.False(t, stat.gotDDLOnTs.Load())
	require.True(t, stat.gotSyncpointOnTS.Load())
	require.Len(t, mockDisp.events, 1)

	require.False(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{secondSyncPoint}))
	require.Equal(t, uint64(200), stat.lastEventCommitTs.Load())
	require.False(t, stat.gotDDLOnTs.Load())
	require.True(t, stat.gotSyncpointOnTS.Load())
	require.Len(t, mockDisp.events, 1)
}

func TestHandleBatchDMLEvent(t *testing.T) {
	normalHandleEvents := func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
		return len(events) > 0
	}

	tests := []struct {
		name         string
		events       []dispatcher.DispatcherEvent
		tableInfo    *common.TableInfo
		lastCommitTs uint64
		epoch        uint64
		lastSeq      uint64
		want         bool
	}{
		{
			name: "valid batch DML",
			events: []dispatcher.DispatcherEvent{
				{
					Event: &commonEvent.BatchDMLEvent{
						Rows:    chunk.NewEmptyChunk(nil),
						RawRows: []byte("test batch DML event"),
						DMLEvents: []*commonEvent.DMLEvent{
							{Seq: 2, Epoch: 10, CommitTs: 100},
							{Seq: 3, Epoch: 10, CommitTs: 100},
						},
					},
					From: createNodeID("service1"),
				},
				{
					Event: &commonEvent.BatchDMLEvent{
						Rows:    chunk.NewEmptyChunk(nil),
						RawRows: []byte("test batch DML event"),
						DMLEvents: []*commonEvent.DMLEvent{
							{Seq: 4, Epoch: 10, CommitTs: 200},
							{Seq: 5, Epoch: 10, CommitTs: 200},
						},
					},
					From: createNodeID("service1"),
				},
			},
			tableInfo:    &common.TableInfo{},
			lastCommitTs: 96,
			epoch:        10,
			lastSeq:      1,
			want:         true,
		},
		{
			name: "nil table info",
			events: []dispatcher.DispatcherEvent{
				{
					Event: &commonEvent.BatchDMLEvent{
						Rows:    chunk.NewEmptyChunk(nil),
						RawRows: []byte("test batch DML event"),
						DMLEvents: []*commonEvent.DMLEvent{
							{Seq: 3, Epoch: 10, CommitTs: 100},
							{Seq: 4, Epoch: 10, CommitTs: 100},
						},
					},
					From: createNodeID("service1"),
				},
			},
			epoch:   10,
			lastSeq: 2,
			want:    false,
		},
		{
			name: "stale commit ts",
			events: []dispatcher.DispatcherEvent{
				{
					Event: &commonEvent.BatchDMLEvent{
						Rows:    chunk.NewEmptyChunk(nil),
						RawRows: []byte("test batch DML event"),
						DMLEvents: []*commonEvent.DMLEvent{
							{Seq: 3, Epoch: 10, CommitTs: 98},
						},
					},
					From: createNodeID("service1"),
				},
			},
			tableInfo:    &common.TableInfo{},
			lastCommitTs: 99,
			epoch:        10,
			lastSeq:      2,
			want:         false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mockDisp := newMockDispatcher(common.NewDispatcherID(), 0)
			mockDisp.handleEvents = normalHandleEvents
			stat := newDispatcherStatForTest(mockDisp, nil)
			stat.lastEventCommitTs.Store(tt.lastCommitTs)
			stat.currentEpoch.Store(newDispatcherEpochState(tt.epoch, tt.lastSeq, stat.target.GetStartTs()))
			if tt.tableInfo != nil {
				stat.tableInfo.Store(tt.tableInfo)
			}
			if stat.tableInfo.Load() == nil {
				require.Panics(t, func() {
					stat.handleBatchDataEvents(tt.events)
				})
			} else {
				got := stat.handleBatchDataEvents(tt.events)
				require.Equal(t, tt.want, got)
			}
		})
	}
}

func TestHandleBatchDataEventsDoesNotAdvanceCommitTsWhenNoValidEvents(t *testing.T) {
	t.Parallel()

	mockDisp := newMockDispatcher(common.NewDispatcherID(), 0)
	mockDisp.handleEvents = func(events []dispatcher.DispatcherEvent, wakeCallback func()) (block bool) {
		return false
	}

	stat := newDispatcherStatForTest(mockDisp, nil)
	stat.lastEventCommitTs.Store(50)
	stat.currentEpoch.Store(newDispatcherEpochState(10, 1, stat.target.GetStartTs()))

	events := []dispatcher.DispatcherEvent{
		{
			Event: &mockEvent{
				eventType: commonEvent.TypeDMLEvent,
				seq:       2,
				epoch:     10,
				commitTs:  40,
			},
			From: createNodeID("service1"),
		},
	}

	require.False(t, stat.handleBatchDataEvents(events))
	require.Equal(t, uint64(50), stat.lastEventCommitTs.Load())
	require.Empty(t, mockDisp.events)
}

func TestNewDispatcherResetRequest(t *testing.T) {
	syncPointInterval := 10 * time.Second
	startTs := oracle.GoTimeToTS(time.Unix(0, 0).Add(1000 * syncPointInterval))
	nextSyncpointTs := oracle.GoTimeToTS(time.Unix(0, 0).Add(1001 * syncPointInterval))

	cases := []struct {
		name                   string
		resetTs                uint64
		skipSyncpointAtStartTs bool
		expectedSyncPointTs    uint64
	}{
		{
			name:                   "reset at startTs, skipSyncpointAtStartTs is true",
			resetTs:                startTs,
			skipSyncpointAtStartTs: true,
			expectedSyncPointTs:    nextSyncpointTs,
		},
		{
			name:                   "reset at startTs, skipSyncpointAtStartTs is false",
			resetTs:                startTs,
			skipSyncpointAtStartTs: false,
			expectedSyncPointTs:    startTs,
		},
		{
			name:                   "reset at nextSyncpointTs, skipSyncpointAtStartTs is true",
			resetTs:                nextSyncpointTs,
			skipSyncpointAtStartTs: true,
			expectedSyncPointTs:    nextSyncpointTs,
		},
		{
			name:                   "reset at nextSyncpointTs, skipSyncpointAtStartTs is false",
			resetTs:                nextSyncpointTs,
			skipSyncpointAtStartTs: false,
			expectedSyncPointTs:    nextSyncpointTs,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mockDisp := newMockDispatcher(common.NewDispatcherID(), startTs)
			mockDisp.skipSyncpointAtStartTs = tc.skipSyncpointAtStartTs
			stat := newDispatcherStatForTest(mockDisp, nil)
			resetReq := stat.session.newDispatcherResetRequest("local", tc.resetTs, 1)
			require.Equal(t, tc.expectedSyncPointTs, resetReq.SyncPointTs)
			registerReq := stat.session.newDispatcherRegisterRequest("local", false, tc.resetTs)
			require.Equal(t, tc.expectedSyncPointTs, registerReq.SyncPointTs)
		})
	}
}

func TestDispatcherRequestsCarryLowLatencyMode(t *testing.T) {
	mockDisp := newMockDispatcher(common.NewDispatcherID(), 100)
	mockDisp.lowLatencyMode = true
	stat := newDispatcherStatForTest(mockDisp, nil)

	require.True(t, stat.session.newDispatcherRegisterRequest("local", false, 100).LowLatencyMode)
	require.True(t, stat.session.newDispatcherResetRequest("local", 100, 1).LowLatencyMode)
}

func TestDispatcherRequestsCarryTargetTs(t *testing.T) {
	mock := newMockDispatcher(common.NewDispatcherID(), 80)
	mock.targetTs = 100
	stat := newDispatcherStatForTest(mock, nil)
	for _, request := range []*messaging.DispatcherRequest{
		stat.session.newDispatcherRegisterRequest("local", false, 80),
		stat.session.newDispatcherRegisterRequest("remote", true, 80),
		stat.session.newDispatcherResetRequest("remote", 90, 2),
	} {
		encoded, err := request.Marshal()
		require.NoError(t, err)
		decoded := messaging.DispatcherRequest{DispatcherRequest: &eventpb.DispatcherRequest{}}
		require.NoError(t, decoded.Unmarshal(encoded))
		require.Equal(t, uint64(100), decoded.GetTargetTs())
		require.Equal(t, request.StartTs, decoded.StartTs)
		require.Equal(t, request.OnlyReuse, decoded.OnlyReuse)
	}
	// An older sender without the field still means unbounded replication.
	encoded, err := (&eventpb.DispatcherRequest{StartTs: 80}).Marshal()
	require.NoError(t, err)
	var decoded eventpb.DispatcherRequest
	require.NoError(t, decoded.Unmarshal(encoded))
	require.Zero(t, decoded.GetTargetTs())
}

func TestCheckpointTsForEventServiceUsesCollectorObservedMaxTs(t *testing.T) {
	t.Parallel()

	dispatcherID := common.NewDispatcherID()
	mockDisp := newMockDispatcher(dispatcherID, 100)
	mockDisp.checkPointTs = 220
	stat := newDispatcherStat(mockDisp, newTestEventCollector(node.ID("local")), nil)
	markSessionReceiving(stat.session, node.ID("local"))
	getHeartbeatCheckpoint := func() uint64 {
		_, checkpointTs, _, ok := stat.getHeartbeatReport()
		require.True(t, ok)
		return checkpointTs
	}

	require.Equal(t, uint64(100), stat.loadCurrentEpochState().maxEventTs.Load())
	require.Equal(t, uint64(100), getHeartbeatCheckpoint())

	stat.session.doReset(node.ID("event-service-1"), 150)
	require.Equal(t, uint64(150), stat.loadCurrentEpochState().maxEventTs.Load())
	require.Equal(t, uint64(150), getHeartbeatCheckpoint())

	handshake := commonEvent.NewHandshakeEvent(dispatcherID, 180, 1, &common.TableInfo{})
	stat.handleHandshakeEvent(dispatcher.DispatcherEvent{
		Event: &handshake,
	})
	require.Equal(t, uint64(180), stat.loadCurrentEpochState().maxEventTs.Load())
	require.Equal(t, uint64(180), getHeartbeatCheckpoint())

	mockDisp.checkPointTs = 170
	require.Equal(t, uint64(170), getHeartbeatCheckpoint())

	mockDisp.checkPointTs = 220
	resolved := commonEvent.NewResolvedEvent(200, dispatcherID, 1)
	resolved.Seq = 1
	stat.handleDataEvents(dispatcher.DispatcherEvent{Event: resolved})
	require.Equal(t, uint64(200), stat.loadCurrentEpochState().maxEventTs.Load())
	require.Equal(t, uint64(200), getHeartbeatCheckpoint())

	dml := &mockEvent{
		eventType: commonEvent.TypeDMLEvent,
		seq:       2,
		epoch:     1,
		commitTs:  210,
	}
	stat.handleDataEvents(dispatcher.DispatcherEvent{Event: dml})
	require.Equal(t, uint64(210), stat.loadCurrentEpochState().maxEventTs.Load())
	require.Equal(t, uint64(210), getHeartbeatCheckpoint())
}

func TestRegistrationEntrypoints(t *testing.T) {
	localServerID := node.ID("local-server")
	remoteServerID := node.ID("remote-server")
	dispatcherID := common.NewDispatcherID()

	// Create a mock dispatcher and event collector
	mockDisp := newMockDispatcher(dispatcherID, 100)
	mockDisp.checkPointTs = 300
	mockDisp.enableIgnoreUpdateOnlyColumns = true
	mockEventCollector := newTestEventCollector(localServerID)
	stat := newDispatcherStat(mockDisp, mockEventCollector, nil)

	t.Run("start local registration", func(t *testing.T) {
		stat.run()

		select {
		case msg := <-mockEventCollector.dispatcherMessageChan.Out():
			require.Equal(t, localServerID, msg.Message.To)
			req, ok := msg.Message.Message[0].(*messaging.DispatcherRequest)
			require.True(t, ok)
			require.Equal(t, eventpb.ActionType_ACTION_TYPE_REGISTER, req.ActionType)
			require.False(t, req.OnlyReuse, "OnlyReuse should be false for local registration")
			require.Equal(t, mockDisp.GetStartTs(), req.StartTs)
			require.Equal(t, dispatcherID.ToPB(), req.DispatcherId)
			require.True(t, req.EnableIgnoreUpdateOnlyColumns())
		case <-time.After(1 * time.Second):
			require.Fail(t, "timed out waiting for message")
		}
	})

	t.Run("start remote probing", func(t *testing.T) {
		stat.startRemoteProbing([]string{remoteServerID.String()})

		select {
		case msg := <-mockEventCollector.dispatcherMessageChan.Out():
			require.Equal(t, remoteServerID, msg.Message.To)
			req, ok := msg.Message.Message[0].(*messaging.DispatcherRequest)
			require.True(t, ok)
			require.Equal(t, eventpb.ActionType_ACTION_TYPE_REGISTER, req.ActionType)
			require.True(t, req.OnlyReuse, "OnlyReuse should be true for remote registration")
			require.Equal(t, mockDisp.GetStartTs(), req.StartTs)
			require.Equal(t, dispatcherID.ToPB(), req.DispatcherId)
			require.True(t, req.EnableIgnoreUpdateOnlyColumns())
		case <-time.After(1 * time.Second):
			require.Fail(t, "timed out waiting for message")
		}
	})

	t.Run("retry current registration", func(t *testing.T) {
		setSessionState(stat.session, remoteServerID, true, "")

		stat.session.retryCurrentRegistrationIfRemovedFrom(remoteServerID)

		select {
		case msg := <-mockEventCollector.dispatcherMessageChan.Out():
			require.Equal(t, remoteServerID, msg.Message.To)
			req, ok := msg.Message.Message[0].(*messaging.DispatcherRequest)
			require.True(t, ok)
			require.Equal(t, eventpb.ActionType_ACTION_TYPE_REGISTER, req.ActionType)
			require.True(t, req.OnlyReuse, "OnlyReuse should be true for remote registration retry")
			require.Equal(t, mockDisp.GetCheckpointTs(), req.StartTs)
			require.Equal(t, dispatcherID.ToPB(), req.DispatcherId)
		case <-time.After(1 * time.Second):
			require.Fail(t, "timed out waiting for message")
		}
	})
}

func TestRegisterAndRemoveRequestOrder(t *testing.T) {
	localServerID := node.ID("local-server")
	remoteServerID := node.ID("remote-server")
	dispatcherID := common.NewDispatcherID()

	registerStarted := make(chan struct{})
	allowRegister := make(chan struct{})
	var closeRegisterStarted sync.Once
	var mu sync.Mutex
	var requests []dispatcherRequestRecord
	sendMessage := func(msg *messaging.TargetMessage) {
		req, ok := msg.Message[0].(*messaging.DispatcherRequest)
		if !ok {
			t.Errorf("expected DispatcherRequest, got %T", msg.Message[0])
			closeRegisterStarted.Do(func() {
				close(registerStarted)
			})
			return
		}
		if req.ActionType == eventpb.ActionType_ACTION_TYPE_REGISTER {
			closeRegisterStarted.Do(func() {
				close(registerStarted)
			})
			<-allowRegister
		}
		mu.Lock()
		defer mu.Unlock()
		requests = append(requests, dispatcherRequestRecord{
			to:     msg.To,
			action: req.ActionType,
		})
	}
	stat := newDispatcherStatInternal(
		newMockDispatcher(dispatcherID, 0),
		nil,
		localServerID,
		sendMessage,
		nil,
	)

	registerDone := make(chan struct{})
	go func() {
		stat.startRemoteProbing([]string{remoteServerID.String()})
		close(registerDone)
	}()

	select {
	case <-registerStarted:
	case <-time.After(1 * time.Second):
		require.FailNow(t, "timed out waiting for register request")
	}

	removeDone := make(chan struct{})
	go func() {
		stat.remove()
		close(removeDone)
	}()

	select {
	case <-removeDone:
		require.FailNow(t, "remove should wait for in-flight register request")
	case <-time.After(100 * time.Millisecond):
	}

	close(allowRegister)
	select {
	case <-registerDone:
	case <-time.After(1 * time.Second):
		require.FailNow(t, "timed out waiting for register to finish")
	}
	select {
	case <-removeDone:
	case <-time.After(1 * time.Second):
		require.FailNow(t, "timed out waiting for remove to finish")
	}

	require.Equal(t, []dispatcherRequestRecord{
		{to: remoteServerID, action: eventpb.ActionType_ACTION_TYPE_REGISTER},
		{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_REMOVE},
		{to: remoteServerID, action: eventpb.ActionType_ACTION_TYPE_REMOVE},
	}, requests)
}

func TestLocalHeartbeatRemovedReregisterReadySendsReset(t *testing.T) {
	localServerID := node.ID("local-server")
	dispatcherID := common.NewDispatcherID()
	mockDisp := newMockDispatcher(dispatcherID, 0)
	mockEventCollector := newTestEventCollector(localServerID)
	stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
	mockEventCollector.dispatcherMap.Store(dispatcherID, stat)
	markSessionReceiving(stat.session, localServerID)

	response := commonEvent.NewDispatcherHeartbeatResponse()
	response.Append(commonEvent.NewDispatcherState(dispatcherID, commonEvent.DSStateRemoved))
	msg := messaging.NewSingleTargetMessage(localServerID, messaging.EventCollectorTopic, response)
	msg.From = localServerID

	mockEventCollector.handleDispatcherHeartbeatResponse(msg.From, response)
	requireDispatcherRequests(
		t,
		readDispatcherRequests(t, mockEventCollector, 1),
		dispatcherRequestRecord{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_REGISTER},
	)

	stat.handleSignalEvent(dispatcher.DispatcherEvent{
		From: &localServerID,
		Event: &mockEvent{
			eventType: commonEvent.TypeReadyEvent,
		},
	})

	requireDispatcherRequests(
		t,
		readDispatcherRequests(t, mockEventCollector, 1),
		dispatcherRequestRecord{to: localServerID, action: eventpb.ActionType_ACTION_TYPE_RESET},
	)
	requireNoDispatcherRequest(t, mockEventCollector)
	currentEventServiceID, localReadyPending, pendingRemoteTarget := sessionState(stat.session)
	require.Equal(t, localServerID, currentEventServiceID)
	require.False(t, localReadyPending)
	require.Equal(t, node.ID(""), pendingRemoteTarget)
}

func TestHandleDDLEventTableInfoUpdate(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")

	tableDDL := helper.DDL2Event("CREATE TABLE `products` (`id` INT PRIMARY KEY)")
	viewDDL := helper.DDL2Event("CREATE VIEW `transient_view` AS SELECT 1 AS `id`")

	localServerID := node.ID("local")
	remoteServerID := node.ID("remote")

	mockDisp := newMockDispatcher(common.NewDispatcherID(), 0)
	mockDisp.tableSpan = &heartbeatpb.TableSpan{TableID: tableDDL.TableInfo.TableName.TableID}
	mockDisp.handleEvents = func(events []dispatcher.DispatcherEvent, wakeCallback func()) bool {
		return false
	}

	stat := newDispatcherStat(mockDisp, newTestEventCollector(localServerID), nil)
	markSessionReceiving(stat.session, remoteServerID)
	stat.currentEpoch.Store(newDispatcherEpochState(10, 1, stat.target.GetStartTs()))
	stat.lastEventCommitTs.Store(50)

	tableDDL.Epoch = 10
	tableDDL.Seq = 2
	stat.handleDataEvents(dispatcher.DispatcherEvent{From: &remoteServerID, Event: tableDDL})

	storedTableInfo := stat.tableInfo.Load().(*common.TableInfo)
	require.NotNil(t, storedTableInfo)
	require.Same(t, tableDDL.TableInfo, storedTableInfo)
	require.Equal(t, "test", storedTableInfo.TableName.Schema)
	require.Equal(t, "products", storedTableInfo.TableName.Table)
	require.Equal(t, tableDDL.TableInfo.TableName.TableID, storedTableInfo.TableName.TableID)
	require.Equal(t, tableDDL.FinishedTs, stat.tableInfoVersion.Load())
	require.Len(t, mockDisp.events, 1)
	require.Same(t, tableDDL, mockDisp.events[0].Event)

	viewDDL.Epoch = 10
	viewDDL.Seq = 3
	stat.handleDataEvents(dispatcher.DispatcherEvent{From: &remoteServerID, Event: viewDDL})

	storedTableInfo = stat.tableInfo.Load().(*common.TableInfo)
	require.Same(t, tableDDL.TableInfo, storedTableInfo)
	require.Equal(t, viewDDL.FinishedTs, stat.tableInfoVersion.Load())
	require.Len(t, mockDisp.events, 2)
	require.Same(t, viewDDL, mockDisp.events[1].Event)
}

func TestRemove(t *testing.T) {
	localServerID := node.ID("local-server")
	remoteServerID := node.ID("remote-server")
	anotherRemoteServerID := node.ID("another-remote-server")
	dispatcherID := common.NewDispatcherID()

	t.Run("remove local and current remote", func(t *testing.T) {
		mockDisp := newMockDispatcher(dispatcherID, 0)
		mockEventCollector := newTestEventCollector(localServerID)
		stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
		setSessionState(stat.session, remoteServerID, true, "")

		stat.remove()

		requireRemoveTargets(
			t,
			readRemoveTargets(t, mockEventCollector, 2),
			localServerID,
			remoteServerID,
		)
	})

	t.Run("remove local and pending remote even if remote not ready", func(t *testing.T) {
		mockDisp := newMockDispatcher(dispatcherID, 0)
		mockEventCollector := newTestEventCollector(localServerID)
		stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
		setSessionState(stat.session, "", true, remoteServerID)

		stat.remove()

		requireRemoveTargets(
			t,
			readRemoveTargets(t, mockEventCollector, 2),
			localServerID,
			remoteServerID,
		)
	})

	t.Run("remove local current remote and another pending remote without duplicates", func(t *testing.T) {
		mockDisp := newMockDispatcher(dispatcherID, 0)
		mockEventCollector := newTestEventCollector(localServerID)
		stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
		setSessionState(stat.session, remoteServerID, true, anotherRemoteServerID)

		stat.remove()

		requireRemoveTargets(
			t,
			readRemoveTargets(t, mockEventCollector, 3),
			localServerID,
			remoteServerID,
			anotherRemoteServerID,
		)
	})

	t.Run("late signal is ignored after remove", func(t *testing.T) {
		mockDisp := newMockDispatcher(dispatcherID, 0)
		mockEventCollector := newTestEventCollector(localServerID)
		stat := newDispatcherStat(mockDisp, mockEventCollector, nil)
		setSessionState(stat.session, "", true, remoteServerID)

		stat.remove()
		stat.handleSignalEvent(dispatcher.DispatcherEvent{
			From: &localServerID,
			Event: &mockEvent{
				eventType: commonEvent.TypeReadyEvent,
			},
		})

		currentEventServiceID, localReadyPending, pendingRemoteTarget := sessionState(stat.session)
		require.Equal(t, node.ID(""), currentEventServiceID)
		require.False(t, stat.session.isReceivingDataEvent())
		require.False(t, localReadyPending)
		require.Equal(t, node.ID(""), pendingRemoteTarget)
	})
}

func requireRemoveTargets(t *testing.T, got []node.ID, expected ...node.ID) {
	t.Helper()
	require.Len(t, got, len(expected))
	gotSet := make(map[node.ID]struct{}, len(got))
	for _, id := range got {
		gotSet[id] = struct{}{}
	}
	for _, id := range expected {
		_, ok := gotSet[id]
		require.True(t, ok, "missing remove target %s", id)
	}
}

type dispatcherRequestRecord struct {
	to     node.ID
	action eventpb.ActionType
}

func requireDispatcherRequests(t *testing.T, got []dispatcherRequestRecord, expected ...dispatcherRequestRecord) {
	t.Helper()
	require.Len(t, got, len(expected))
	gotSet := make(map[dispatcherRequestRecord]struct{}, len(got))
	for _, record := range got {
		gotSet[record] = struct{}{}
	}
	for _, record := range expected {
		_, ok := gotSet[record]
		require.True(
			t,
			ok,
			"missing request action=%s target=%s",
			record.action.String(),
			record.to,
		)
	}
}

func readDispatcherRequests(t *testing.T, collector *EventCollector, count int) []dispatcherRequestRecord {
	t.Helper()
	requests := make([]dispatcherRequestRecord, 0, count)
	for range count {
		select {
		case msg := <-collector.dispatcherMessageChan.Out():
			req, ok := msg.Message.Message[0].(*messaging.DispatcherRequest)
			require.True(t, ok)
			requests = append(requests, dispatcherRequestRecord{
				to:     msg.Message.To,
				action: req.ActionType,
			})
		case <-time.After(1 * time.Second):
			require.FailNow(t, "timed out waiting for dispatcher request")
		}
	}
	return requests
}

func requireNoDispatcherRequest(t *testing.T, collector *EventCollector) {
	t.Helper()
	select {
	case msg := <-collector.dispatcherMessageChan.Out():
		req, ok := msg.Message.Message[0].(*messaging.DispatcherRequest)
		require.True(t, ok)
		require.FailNowf(
			t,
			"unexpected dispatcher request",
			"action=%s target=%s",
			req.ActionType.String(),
			msg.Message.To,
		)
	case <-time.After(100 * time.Millisecond):
	}
}

func readRemoveTargets(t *testing.T, collector *EventCollector, count int) []node.ID {
	t.Helper()
	targets := make([]node.ID, 0, count)
	for range count {
		select {
		case msg := <-collector.dispatcherMessageChan.Out():
			req, ok := msg.Message.Message[0].(*messaging.DispatcherRequest)
			require.True(t, ok)
			require.Equal(t, eventpb.ActionType_ACTION_TYPE_REMOVE, req.ActionType)
			targets = append(targets, msg.Message.To)
		case <-time.After(1 * time.Second):
			require.FailNow(t, "timed out waiting for remove message")
		}
	}
	return targets
}

func TestExchangeDMLRouting(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.DDL2Job("CREATE DATABASE normal_db")
	helper.DDL2Job("CREATE DATABASE partition_db")
	normal := helper.DDL2Job("CREATE TABLE normal_db.nt (id INT PRIMARY KEY)")
	partition := helper.DDL2Job("CREATE TABLE partition_db.pt (id INT PRIMARY KEY) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN MAXVALUE)")
	oldNormal := common.WrapTableInfo("normal_db", normal.BinlogInfo.TableInfo)
	oldPartition := common.WrapTableInfo("partition_db", partition.BinlogInfo.TableInfo)
	partitionID := partition.BinlogInfo.TableInfo.Partition.Definitions[0].ID
	job := helper.DDL2Job("ALTER TABLE partition_db.pt EXCHANGE PARTITION p0 WITH TABLE normal_db.nt")
	for _, tc := range []struct {
		schema, table string
		physical      int64
		old           *common.TableInfo
		row           int64
	}{
		{"partition_db", "pt", normal.TableID, oldNormal, 7},
		{"normal_db", "nt", partitionID, oldPartition, 8},
	} {
		table, err := domain.GetDomain(helper.Tk().Session()).InfoSchema().TableByName(t.Context(), ast.NewCIStr(tc.schema), ast.NewCIStr(tc.table))
		require.NoError(t, err)
		helper.ApplyJob(&model.Job{SchemaName: tc.schema, BinlogInfo: &model.HistoryInfo{TableInfo: table.Meta()}})
		next := common.WrapTableInfo(tc.schema, table.Meta())
		var dml *commonEvent.DMLEvent
		if tc.table == "pt" {
			dml = helper.DML2Event4PartitionTable(tc.schema, tc.table, "p0", "INSERT INTO partition_db.pt VALUES (7)")
		} else {
			dml = helper.DML2Event(tc.schema, tc.table, "INSERT INTO normal_db.nt VALUES (8)")
		}
		require.Equal(t, tc.physical, dml.PhysicalTableID)
		batch := &commonEvent.BatchDMLEvent{Version: commonEvent.BatchDMLEventVersion1, DMLEvents: []*commonEvent.DMLEvent{dml}, Rows: dml.Rows, TableInfo: dml.TableInfo}
		data, err := batch.Marshal()
		require.NoError(t, err)
		for _, route := range []bool{false, true} {
			for _, local := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/route=%t/local=%t", tc.table, route, local), func(t *testing.T) {
					mock := newMockDispatcher(common.NewDispatcherID(), 0)
					mock.tableSpan = &heartbeatpb.TableSpan{TableID: tc.physical}
					mock.handleEvents = func([]dispatcher.DispatcherEvent, func()) bool { return true }
					if route {
						mock.router, err = routing.NewRouter(mock.changefeedID, false, []*config.DispatchRule{
							{Matcher: []string{"normal_db.*"}, TargetSchema: "normal_target"},
							{Matcher: []string{"partition_db.*"}, TargetSchema: "partition_target"},
						})
						require.NoError(t, err)
					}
					stat := newDispatcherStatForTest(mock, nil)
					stat.currentEpoch.Store(newDispatcherEpochState(1, 0, 0))
					from := createNodeID("service1")
					handshake := commonEvent.NewHandshakeEvent(mock.id, 0, 1, tc.old)
					stat.handleHandshakeEvent(dispatcher.NewDispatcherEvent(from, &handshake))
					ddl := &commonEvent.DDLEvent{
						Version: commonEvent.DDLEventVersion1, Type: byte(model.ActionExchangeTablePartition), TableInfo: next, FinishedTs: job.BinlogInfo.FinishedTS,
						Query: job.Query, SchemaName: "normal_db", TableName: "nt", ExtraSchemaName: "partition_db", ExtraTableName: "pt",
						DispatcherID: mock.id, Epoch: 1, Seq: 2,
						BlockedTables: &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{normal.TableID, partitionID, common.DDLSpanTableID}},
						// The schema store describes the state of the physical table that
						// fetched the event, so the collector can apply it without knowing
						// the DDL type.
						TableStateChange: &commonEvent.TableStateChange{PhysicalTableID: tc.physical, Kind: commonEvent.TableStateUpdated},
					}
					// A remote DDL carries the same table identity as a local DDL.
					if !local {
						encoded, err := ddl.Marshal()
						require.NoError(t, err)
						ddl = &commonEvent.DDLEvent{}
						require.NoError(t, ddl.Unmarshal(encoded))
					}
					require.True(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(from, ddl)}))
					incoming := &commonEvent.BatchDMLEvent{}
					require.NoError(t, incoming.Unmarshal(data))
					if local {
						incoming.AssembleRows(next)
					}
					incoming.DMLEvents[0].Seq = 3
					incoming.DMLEvents[0].Epoch = 1
					incoming.DMLEvents[0].CommitTs = ddl.FinishedTs + 1
					incoming.DMLEvents[0].DispatcherID = mock.id
					require.True(t, stat.handleBatchDataEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(from, incoming)}))
					received := mock.events[len(mock.events)-1].Event.(*commonEvent.DMLEvent)
					expected, err := mock.router.ApplyToTableInfo(next)
					require.NoError(t, err)
					require.Equal(t, expected.GetSchemaName(), received.TableInfo.GetSchemaName())
					require.Equal(t, expected.GetTableName(), received.TableInfo.GetTableName())
					require.Equal(t, expected.GetTargetSchemaName(), received.TableInfo.GetTargetSchemaName())
					require.Equal(t, expected.GetTargetTableName(), received.TableInfo.GetTargetTableName())
					require.Equal(t, expected.TableName.TableID, received.TableInfo.TableName.TableID)
					require.Equal(t, tc.row, received.Rows.GetRow(0).GetInt64(0))
					require.Equal(t, ddl.FinishedTs, stat.tableInfoVersion.Load())
					stat.currentEpoch.Store(newDispatcherEpochState(2, 0, 0))
					recovered := commonEvent.NewHandshakeEvent(mock.id, ddl.FinishedTs, 2, next)
					stat.handleHandshakeEvent(dispatcher.NewDispatcherEvent(from, &recovered))
					require.Equal(t, expected.TableName, stat.tableInfo.Load().(*common.TableInfo).TableName)
				})
			}
		}
	}
}

func TestUpdateTableInfoByDDLStateChange(t *testing.T) {
	current := &common.TableInfo{TableName: common.TableName{TableID: 100}}
	updated := &common.TableInfo{TableName: common.TableName{TableID: 101}}
	unrelated := &common.TableInfo{TableName: common.TableName{TableID: 200}}

	for _, tc := range []struct {
		name string
		ddl  *commonEvent.DDLEvent
		// stored is the table info the dispatcher must cache after the DDL.
		// nil means the cached table info must stay unchanged.
		stored *common.TableInfo
	}{
		{
			name: "updated state replaces the cached table info",
			ddl: &commonEvent.DDLEvent{
				TableInfo: updated, FinishedTs: 10,
				TableStateChange: &commonEvent.TableStateChange{PhysicalTableID: 101, Kind: commonEvent.TableStateUpdated},
			},
			stored: updated,
		},
		{
			name: "updated state for another physical table is ignored",
			ddl: &commonEvent.DDLEvent{
				TableInfo: updated, FinishedTs: 10,
				TableStateChange: &commonEvent.TableStateChange{PhysicalTableID: 102, Kind: commonEvent.TableStateUpdated},
			},
		},
		{
			name: "unchanged state keeps the cached table info",
			ddl: &commonEvent.DDLEvent{
				TableInfo: unrelated, FinishedTs: 10,
				TableStateChange: &commonEvent.TableStateChange{PhysicalTableID: 101, Kind: commonEvent.TableStateUnchanged},
			},
		},
		{
			name:   "event without state keeps the legacy identity check",
			ddl:    &commonEvent.DDLEvent{TableInfo: current, FinishedTs: 10},
			stored: current,
		},
		{
			name: "event without state for another table is ignored",
			ddl:  &commonEvent.DDLEvent{TableInfo: unrelated, FinishedTs: 10},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMockDispatcher(common.NewDispatcherID(), 0)
			mock.tableSpan = &heartbeatpb.TableSpan{TableID: 101}
			stat := newDispatcherStatForTest(mock, nil)
			stat.tableInfo.Store(current)

			stat.updateTableInfoByDDL(tc.ddl)

			require.Equal(t, uint64(10), stat.tableInfoVersion.Load())
			if tc.stored == nil {
				require.Same(t, current, stat.tableInfo.Load())
			} else {
				require.Same(t, tc.stored, stat.tableInfo.Load())
			}
		})
	}
}

func (m *mockDispatcher) ShouldPauseScan() bool { return false }

func TestRegistrationFailureBeforeHandshake(t *testing.T) {
	mock := newMockDispatcher(common.NewDispatcherID(), 100)
	var reported []string
	mock.handleError = func(err error) { reported = append(reported, err.Error()) }
	stat := newDispatcherStatInternal(mock, nil, node.ID("B"), func(*messaging.TargetMessage) {}, nil)
	stat.run()
	failure := &commonEvent.DDLEvent{DispatcherID: mock.GetId(), FinishedTs: mock.GetStartTs(), Err: "snapshot lost"}
	send := func(from string) { stat.handleDataEvents(dispatcher.NewDispatcherEvent(createNodeID(from), failure)) }
	send("A")
	require.Empty(t, reported)
	send("B")
	require.Equal(t, []string{"snapshot lost"}, reported)
	stat.session.remove()
	send("B")
	require.Len(t, reported, 1)
}

func TestLocalRegistrationFailureFromSchemaIngestion(t *testing.T) {
	local := node.ID("local")
	mock := newMockDispatcher(common.NewDispatcherID(), 100)
	var reported error
	mock.handleError = func(err error) { reported = err }
	stat := newDispatcherStatInternal(mock, nil, local, func(*messaging.TargetMessage) {}, nil)
	stat.run()
	stat.session.handleReadyEvent(local, 100)
	mock.checkPointTs = 300
	require.True(t, stat.session.retryCurrentRegistrationIfRemovedFrom(local))
	mock.checkPointTs = 400
	// Skipping the failed snapshot cannot repair a permanently fenced catalog.
	err := errors.WrapChangefeedUnretryableErr(errors.ErrSnapshotLostByGC.GenWithStackByArgs(150, 200))
	failure := &commonEvent.DDLEvent{DispatcherID: mock.GetId(), FinishedTs: 300, Err: err.Error()}
	stat.handleDataEvents(dispatcher.NewDispatcherEvent(&local, failure))
	require.EqualError(t, reported, err.Error())
}

func TestLocalReregistrationFailureAfterReset(t *testing.T) {
	local := node.ID("B")
	id := common.NewDispatcherID()
	mock := newMockDispatcher(id, 100)
	var reported []string
	mock.handleError = func(err error) { reported = append(reported, err.Error()) }
	ec := &EventCollector{serverId: local}
	var requests []*messaging.DispatcherRequest
	stat := newDispatcherStatInternal(mock, ec, local, func(msg *messaging.TargetMessage) {
		require.Equal(t, local, msg.To)
		requests = append(requests, msg.Message[0].(*messaging.DispatcherRequest))
	}, nil)
	ec.dispatcherMap.Store(id, stat)
	stat.run()
	stat.session.handleReadyEvent(local, 110)
	require.Len(t, requests, 2)
	require.Equal(t, eventpb.ActionType_ACTION_TYPE_REGISTER, requests[0].ActionType)
	require.Equal(t, mock.GetStartTs(), requests[0].StartTs)
	require.Equal(t, eventpb.ActionType_ACTION_TYPE_RESET, requests[1].ActionType)
	require.Positive(t, stat.loadCurrentEpochState().epoch)

	// The original snapshot at 100 is gone, but replay from 300 is safe.
	mock.checkPointTs = 300
	response := commonEvent.NewDispatcherHeartbeatResponse()
	response.Append(commonEvent.NewDispatcherState(id, commonEvent.DSStateRemoved))
	ec.handleDispatcherHeartbeatResponse(local, response)
	require.Len(t, requests, 3)
	require.Equal(t, eventpb.ActionType_ACTION_TYPE_REGISTER, requests[2].ActionType)
	require.Equal(t, uint64(300), requests[2].StartTs)
	require.Zero(t, requests[2].Epoch)
	require.False(t, requests[2].OnlyReuse)

	fail := func(from node.ID, startTs, gcTs uint64) string {
		err := errors.ErrSnapshotLostByGC.GenWithStackByArgs(startTs, gcTs)
		failure := &commonEvent.DDLEvent{DispatcherID: id, FinishedTs: startTs, Err: err.Error()}
		stat.handleDataEvents(dispatcher.NewDispatcherEvent(&from, failure))
		return failure.Err
	}
	fail(local, 100, 200)
	fail("A", 300, 350)
	require.Empty(t, reported)
	require.Len(t, requests, 3)

	// In-flight writes finish while REGISTER is outstanding. Retry at the
	// newer checkpoint and ignore late failures for the old request.
	mock.checkPointTs = 400
	fail(local, 300, 350)
	require.Len(t, requests, 4)
	require.Equal(t, eventpb.ActionType_ACTION_TYPE_REGISTER, requests[3].ActionType)
	require.Equal(t, uint64(400), requests[3].StartTs)
	fail(local, 300, 350)
	require.Empty(t, reported)
	require.Len(t, requests, 4)

	// A heartbeat can supersede that retry before its response arrives.
	mock.checkPointTs = 500
	ec.handleDispatcherHeartbeatResponse(local, response)
	require.Len(t, requests, 5)
	require.Equal(t, uint64(500), requests[4].StartTs)
	fail(local, 400, 450)
	require.Empty(t, reported)
	lost := fail(local, 500, 550)
	require.Equal(t, []string{lost}, reported)
	require.Len(t, requests, 5)
}
