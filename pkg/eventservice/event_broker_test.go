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

package eventservice

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/ticdc/eventpb"
	"github.com/pingcap/ticdc/logservice/eventstore"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/integrity"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/atomic"
	"golang.org/x/time/rate"
)

const testTableTriggerKeyspaceID uint32 = 1

func newEventBrokerForTest() (*eventBroker, *mockEventStore, *mockSchemaStore, chan *messaging.TargetMessage) {
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)
	es := newMockEventStore(100)
	ss := NewMockSchemaStore()
	mc := messaging.NewMockMessageCenter()
	outputCh := mc.GetMessageChannel()
	return newEventBroker(context.Background(), 1, es, ss, mc, time.UTC), es, ss, outputCh
}

func newMockDispatcherInfoForTest(t *testing.T) *mockDispatcherInfo {
	did := common.NewDispatcherID()
	return newMockDispatcherInfo(t, 300, did, 100, eventpb.ActionType_ACTION_TYPE_REGISTER)
}

func TestChangefeedStatusUsesOwnMounter(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	broker.close()

	first := newMockDispatcherInfoForTest(t)
	first.changefeedID = common.NewChangefeedID4Test("default", "first")
	first.integrity = &integrity.Config{
		IntegrityCheckLevel:   util.AddressOf(integrity.CheckLevelNone),
		CorruptionHandleLevel: util.AddressOf(integrity.CorruptionHandleLevelWarn),
	}
	firstStatus := broker.getOrSetChangefeedStatus(first)

	firstReplica := newMockDispatcherInfoForTest(t)
	firstReplica.changefeedID = first.changefeedID
	firstReplica.integrity = first.integrity
	require.Same(t, firstStatus, broker.getOrSetChangefeedStatus(firstReplica))

	second := newMockDispatcherInfoForTest(t)
	second.changefeedID = common.NewChangefeedID4Test("default", "second")
	second.integrity = &integrity.Config{
		IntegrityCheckLevel:   util.AddressOf(integrity.CheckLevelCorrectness),
		CorruptionHandleLevel: util.AddressOf(integrity.CorruptionHandleLevelError),
	}
	secondStatus := broker.getOrSetChangefeedStatus(second)

	require.NotSame(t, firstStatus.mounter, secondStatus.mounter)
}

func TestTryGetOrSetChangefeedStatusRejectsInvalidFilter(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.filterConfig = nil
	status, err := broker.tryGetOrSetChangefeedStatus(info)
	require.Error(t, err)
	require.Nil(t, status)

	info.filterConfig = &eventpb.FilterConfig{FilterConfig: &eventpb.InnerFilterConfig{
		Rules: []string{"["},
	}}
	status, err = broker.tryGetOrSetChangefeedStatus(info)
	require.Error(t, err)
	require.Nil(t, status)

	info.filterConfig = &eventpb.FilterConfig{
		FilterConfig:   &eventpb.InnerFilterConfig{Rules: []string{"*.*"}},
		TxnOrderTables: []string{"invalid"},
	}
	status, err = broker.tryGetOrSetChangefeedStatus(info)
	require.ErrorContains(t, err, "txn-order-tables")
	require.Nil(t, status)
}

func popScanTask(t *testing.T, broker *eventBroker, workerIndex int) scanTask {
	t.Helper()
	task, ok := broker.scanTaskQueues[workerIndex].pop()
	require.True(t, ok)
	return task
}

func TestScanRequestCoalescing(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.startTs = 100
	changefeedStatus := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
	disp.receivedResolvedTs.Store(102)
	disp.eventStoreCommitTs.Store(101)

	const requestCount = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range requestCount {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			broker.requestScan(disp)
		}()
	}
	close(start)
	wg.Wait()
	require.True(t, disp.isScanBusy())
	require.Equal(t, 1, broker.scanTaskQueues[0].len())
	require.Empty(t, broker.messageCh[0])
	task := popScanTask(t, broker, 0)
	broker.doScan(context.Background(), task)
	require.False(t, disp.isScanBusy())
	e := <-broker.messageCh[0]
	require.Equal(t, event.TypeReadyEvent, e.msgType)
	ready, ok := e.e.(*event.ReadyEvent)
	require.True(t, ok)
	require.Equal(t, uint64(102), ready.ResolvedTs)

	// While waiting for RESET, retries must carry the latest progress.
	disp.receivedResolvedTs.Store(103)
	disp.lastReadySendTime.Store(0)
	require.False(t, broker.checkAndSendReady(disp))
	e = <-broker.messageCh[0]
	require.Equal(t, uint64(103), e.e.(*event.ReadyEvent).ResolvedTs)
}

type scanLifecycleTrackingContext struct {
	context.Context
	doneCalls atomic.Int64
}

func (c *scanLifecycleTrackingContext) Done() <-chan struct{} {
	c.doneCalls.Inc()
	return c.Context.Done()
}

func TestNoScanTaskDoesNotCreateActiveScanLifecycle(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)
	disp.setHandshaked()
	disp.receivedResolvedTs.Store(200)
	disp.eventStoreCommitTs.Store(0)
	schemaStore.resolvedTs = 200
	schemaStore.maxDDLCommitTs = 0

	broker.requestScan(disp)
	task := popScanTask(t, broker, disp.scanWorkerIndex)
	ctx := &scanLifecycleTrackingContext{Context: context.Background()}
	broker.doScan(ctx, task)

	require.Zero(t, ctx.doneCalls.Load())
	require.Equal(t, uint64(200), disp.sentResolvedTs.Load())
	require.False(t, disp.isScanBusy())
}

func TestGetOrSetChangefeedStatusInitializesFilter(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	info := newMockDispatcherInfoForTest(t)

	status := broker.getOrSetChangefeedStatus(info)
	require.NotNil(t, status.filter)

	reused := broker.getOrSetChangefeedStatus(info)
	require.Same(t, status, reused)
	require.Same(t, status.filter, reused.filter)
}

func TestOnNotify(t *testing.T) {
	broker, _, ss, _ := newEventBrokerForTest()
	// Close the broker, so we can catch all message in the test.
	broker.close()

	disInfo := newMockDispatcherInfoForTest(t)
	disInfo.epoch = 1
	disInfo.startTs = 100

	err := broker.addDispatcher(disInfo)
	require.NoError(t, err)

	disp := broker.getDispatcher(disInfo.GetID()).Load()
	require.NotNil(t, disp)
	require.Equal(t, disInfo.GetID(), disp.id)

	err = broker.resetDispatcher(disInfo)
	require.Nil(t, err)
	require.Equal(t, disp.loadScanProgress().txnCommitTs, uint64(100))
	require.Equal(t, disp.loadScanProgress().txnStartTs, uint64(0))

	disp.setHandshaked()

	broker.onNotify(disp, 101, 1)
	broker.onNotify(disp, 102, 101)
	broker.onNotify(disp, 103, 101)
	require.Equal(t, uint64(103), disp.receivedResolvedTs.Load())
	require.True(t, disp.isScanBusy())
	require.Equal(t, 1, broker.scanTaskQueues[disp.scanWorkerIndex].len())
	task := popScanTask(t, broker, disp.scanWorkerIndex)
	require.Equal(t, task.id, disp.id)

	status := broker.getOrSetChangefeedStatus(disInfo)
	status.availableMemoryQuota.Store(node.ID(task.info.GetServerID()), atomic.NewUint64(broker.scanLimitInBytes))
	broker.doScan(context.TODO(), task)
	require.False(t, disp.isScanBusy())
	require.Equal(t, uint64(103), disp.sentResolvedTs.Load())

	// Set the schemaStore's maxDDLCommitTs to the sentResolvedTs, so the broker will not scan the schemaStore.
	ss.maxDDLCommitTs = disp.sentResolvedTs.Load()
	broker.onNotify(disp, 104, 101)
	require.Zero(t, broker.scanTaskQueues[disp.scanWorkerIndex].len())
	require.Equal(t, uint64(104), disp.sentResolvedTs.Load())
	require.False(t, disp.isScanBusy())
}

func TestNotifyFastPathSerializesRunningNotification(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()
	broker.close()
	schemaStore.maxDDLCommitTs = 0

	info := newMockDispatcherInfoForTest(t)
	info.lowLatencyMode = true
	info.epoch = 1
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)
	disp.setHandshaked()

	messageCh := make(chan *wrapEvent, 1)
	messageCh <- nil
	broker.messageCh[disp.messageWorkerIndex] = messageCh

	// The schema lookup happens after the scan range is captured. Observing
	// Running alone does not guarantee that the first notification captured 200.
	scanRangeReady := make(chan struct{})
	schemaStore.onGetTableDDLEventState = sync.OnceFunc(func() {
		close(scanRangeReady)
	})

	done := make(chan struct{})
	go func() {
		broker.onNotify(disp, 200, 0)
		close(done)
	}()

	select {
	case <-scanRangeReady:
	case <-time.After(time.Second):
		t.Fatal("first notification did not capture its scan range")
	}

	broker.onNotify(disp, 201, 0)
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanRunningPending, disp.scanState)
	disp.scanMu.Unlock()
	require.Equal(t, uint64(201), disp.receivedResolvedTs.Load())

	require.Nil(t, <-messageCh)
	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, time.Second, time.Millisecond)

	resolved := <-messageCh
	require.Equal(t, uint64(200), resolved.resolvedTsEvent.GetCommitTs())
	require.Equal(t, 1, broker.scanTaskQueues[disp.scanWorkerIndex].len())

	task := popScanTask(t, broker, disp.scanWorkerIndex)
	broker.doScan(context.Background(), task)
	resolved = <-messageCh
	require.Equal(t, uint64(201), resolved.resolvedTsEvent.GetCommitTs())
	require.Equal(t, uint64(201), disp.sentResolvedTs.Load())
	require.False(t, disp.isScanBusy())
	require.Zero(t, broker.scanTaskQueues[disp.scanWorkerIndex].len())
}

func TestNotifyFastPathPreservesSyncPointOrder(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()
	broker.close()
	schemaStore.maxDDLCommitTs = 0

	baseTime := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
	startTs := oracle.GoTimeToTS(baseTime)
	nextSyncPointTs := oracle.GoTimeToTS(baseTime.Add(time.Second))
	resolvedTs := oracle.GoTimeToTS(baseTime.Add(2 * time.Second))

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	info.startTs = startTs
	info.enableSyncPoint = true
	info.nextSyncPoint = nextSyncPointTs
	info.syncPointInterval = 10 * time.Second
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)
	disp.setHandshaked()

	broker.onNotify(disp, resolvedTs, 0)

	syncPoint := <-broker.messageCh[disp.messageWorkerIndex]
	require.Equal(t, event.TypeSyncPointEvent, syncPoint.msgType)
	require.Equal(t, nextSyncPointTs, syncPoint.e.(*event.SyncPointEvent).GetCommitTs())

	resolved := <-broker.messageCh[disp.messageWorkerIndex]
	require.Equal(t, event.TypeResolvedEvent, resolved.msgType)
	require.Equal(t, resolvedTs, resolved.resolvedTsEvent.GetCommitTs())
	require.Equal(t, resolvedTs, disp.sentResolvedTs.Load())
	require.Zero(t, broker.scanTaskQueues[disp.scanWorkerIndex].len())
	require.False(t, disp.isScanBusy())
}

func TestLowLatencyScanRequestWhileRunningSchedulesContinuation(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.lowLatencyMode = true
	info.epoch = 1
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)

	broker.requestScan(disp)
	task := popScanTask(t, broker, 0)
	require.True(t, task.beginScan())

	broker.onNotify(disp, 200, 0)
	broker.onNotify(disp, 201, 0)
	require.Equal(t, uint64(201), disp.receivedResolvedTs.Load())
	require.Zero(t, broker.scanTaskQueues[0].len())
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanRunningPending, disp.scanState)
	disp.scanMu.Unlock()

	broker.finishScan(disp, false, false, 0)
	require.True(t, disp.isScanBusy())
	require.Equal(t, 1, broker.scanTaskQueues[0].len())

	task = popScanTask(t, broker, 0)
	require.True(t, task.beginScan())
	broker.finishScan(disp, false, false, 0)
	require.False(t, disp.isScanBusy())
}

func TestThroughputModeDoesNotContinueScanRequestWhileRunning(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)

	broker.requestScan(disp)
	task := popScanTask(t, broker, 0)
	require.True(t, task.beginScan())

	broker.onNotify(disp, 200, 0)
	require.Equal(t, uint64(200), disp.receivedResolvedTs.Load())
	require.Zero(t, broker.scanTaskQueues[0].len())
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanRunning, disp.scanState)
	disp.scanMu.Unlock()

	broker.finishScan(disp, false, false, 0)
	require.False(t, disp.isScanBusy())
	require.Zero(t, broker.scanTaskQueues[0].len())
}

func TestLowLatencyScanContinuationIsQueued(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()
	broker.close()
	schemaStore.maxDDLCommitTs = 0

	info := newMockDispatcherInfoForTest(t)
	info.lowLatencyMode = true
	info.epoch = 1
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)

	broker.requestScan(disp)
	task := popScanTask(t, broker, 0)
	require.True(t, task.beginScan())
	broker.onNotify(disp, 200, 0)

	broker.finishScan(disp, false, false, 0)
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanQueued, disp.scanState)
	disp.scanMu.Unlock()
	require.Equal(t, 1, broker.scanTaskQueues[0].len())
	require.Equal(t, uint64(200), disp.receivedResolvedTs.Load())

	broker.onNotify(disp, 201, 0)
	task = popScanTask(t, broker, 0)
	broker.doScan(context.Background(), task)
	require.Equal(t, uint64(201), disp.sentResolvedTs.Load())
	require.False(t, disp.isScanBusy())
	require.Zero(t, broker.scanTaskQueues[0].len())
	require.Len(t, broker.messageCh[disp.messageWorkerIndex], 2)
}

func TestRunningNotifyParksAtSchemaBlock(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.lowLatencyMode = true
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)
	disp.scanState = dispatcherScanRunning

	broker.onNotify(disp, 200, 0)
	broker.finishScan(disp, false, true, 100)

	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanSchemaBlocked, disp.scanState)
	require.Equal(t, uint64(100), disp.schemaBlockedUntilTs)
	disp.scanMu.Unlock()
	require.Zero(t, broker.scanTaskQueues[0].len())

	keyspaceMeta := common.KeyspaceMeta{
		ID:   info.GetTableSpan().KeyspaceID,
		Name: info.GetChangefeedID().Keyspace(),
	}
	value, ok := broker.schemaBlockedByKeyspace.Load(keyspaceMeta)
	require.True(t, ok)
	_, ok = value.(*schemaBlockedDispatcherBucket).dispatchers.Load(disp)
	require.True(t, ok)
}

func TestNotifyEnqueuesWithoutBlockingOrDuplicatingTask(t *testing.T) {
	for _, testCase := range []struct {
		name           string
		lowLatencyMode bool
	}{
		{name: "throughput"},
		{name: "low-latency", lowLatencyMode: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			broker, _, _, _ := newEventBrokerForTest()
			broker.close()

			info := newMockDispatcherInfoForTest(t)
			info.lowLatencyMode = testCase.lowLatencyMode
			info.epoch = 1
			info.startTs = 100
			status := broker.getOrSetChangefeedStatus(info)
			disp := newDispatcherStat(info, 1, 1, nil, status)

			done := make(chan struct{})
			go func() {
				broker.onNotify(disp, 200, 0)
				close(done)
			}()

			require.Eventually(t, func() bool {
				select {
				case <-done:
					return true
				default:
					return false
				}
			}, time.Second, time.Millisecond)

			broker.onNotify(disp, 201, 0)
			require.Equal(t, 1, broker.scanTaskQueues[disp.scanWorkerIndex].len())
			task := popScanTask(t, broker, disp.scanWorkerIndex)
			require.Same(t, disp, task)
			_, ok := broker.scanTaskQueues[disp.scanWorkerIndex].pop()
			require.False(t, ok)
			require.Equal(t, uint64(201), disp.receivedResolvedTs.Load())
			require.True(t, task.beginScan())
			broker.finishScan(task, false, false, 0)
			require.False(t, disp.isScanBusy())
			require.Zero(t, broker.scanTaskQueues[disp.scanWorkerIndex].len())
		})
	}
}

func TestScanWorkerDrainsQueuedNotify(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)
	broker.onNotify(disp, 200, 0)
	require.True(t, disp.isScanBusy())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = broker.runScanWorker(ctx, 0)
		close(done)
	}()
	require.Eventually(t, func() bool { return !disp.isScanBusy() }, time.Second, time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("scan worker did not stop")
	}
}

func TestInterruptedScanIsQueuedAgain(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()
	broker.close()
	schemaStore.maxDDLCommitTs = 0

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)
	broker.requestScan(disp)
	task := popScanTask(t, broker, 0)
	require.True(t, task.beginScan())
	broker.onNotify(disp, 200, 0)
	broker.finishScan(disp, true, false, 0)

	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanQueued, disp.scanState)
	disp.scanMu.Unlock()
	require.Equal(t, 1, broker.scanTaskQueues[0].len())
	require.Equal(t, uint64(200), disp.receivedResolvedTs.Load())

	broker.onNotify(disp, 201, 0)
	task = popScanTask(t, broker, 0)
	broker.doScan(context.Background(), task)
	require.Equal(t, uint64(201), disp.sentResolvedTs.Load())
	require.False(t, disp.isScanBusy())
	require.Zero(t, broker.scanTaskQueues[0].len())
	require.Len(t, broker.messageCh[disp.messageWorkerIndex], 2)
}

func TestLowLatencySchemaBlockedRetriesWithoutNotify(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.lowLatencyMode = true
	info.epoch = 1
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, uint64(len(broker.scanTaskQueues)), 1, nil, status)
	disp.setHandshaked()
	schemaStore.resolvedTs = 100
	schemaStore.maxDDLCommitTs = 0
	broker.onNotify(disp, 300, 0)

	keyspaceMeta := common.KeyspaceMeta{
		ID:   info.GetTableSpan().KeyspaceID,
		Name: info.GetChangefeedID().Keyspace(),
	}
	value, ok := broker.schemaBlockedByKeyspace.Load(keyspaceMeta)
	require.True(t, ok)
	bucket := value.(*schemaBlockedDispatcherBucket)
	_, ok = bucket.dispatchers.Load(disp)
	require.True(t, ok)
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanSchemaBlocked, disp.scanState)
	require.Equal(t, uint64(100), disp.schemaBlockedUntilTs)
	disp.scanMu.Unlock()

	lastSchemaResolvedTs := make(map[common.KeyspaceMeta]uint64)
	schemaStore.resolvedTs = 200
	broker.scanSchemaBlockedDispatchers(lastSchemaResolvedTs)
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanQueued, disp.scanState)
	disp.scanMu.Unlock()
	_, ok = bucket.dispatchers.Load(disp)
	require.False(t, ok)
	require.Equal(t, 1, broker.scanTaskQueues[disp.scanWorkerIndex].len())

	task := popScanTask(t, broker, disp.scanWorkerIndex)
	broker.doScan(context.Background(), task)
	require.Equal(t, uint64(200), disp.sentResolvedTs.Load())
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanSchemaBlocked, disp.scanState)
	require.Equal(t, uint64(200), disp.schemaBlockedUntilTs)
	disp.scanMu.Unlock()

	schemaStore.resolvedTs = 300
	broker.scanSchemaBlockedDispatchers(lastSchemaResolvedTs)
	task = popScanTask(t, broker, disp.scanWorkerIndex)
	broker.doScan(context.Background(), task)
	require.Equal(t, uint64(300), disp.sentResolvedTs.Load())
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanIdle, disp.scanState)
	disp.scanMu.Unlock()
	_, ok = bucket.dispatchers.Load(disp)
	require.False(t, ok)

	resolvedEvent := <-broker.messageCh[disp.messageWorkerIndex]
	require.Equal(t, uint64(200), resolvedEvent.resolvedTsEvent.GetCommitTs())
	resolvedEvent = <-broker.messageCh[disp.messageWorkerIndex]
	require.Equal(t, uint64(300), resolvedEvent.resolvedTsEvent.GetCommitTs())
	require.Empty(t, broker.messageCh[disp.messageWorkerIndex])
}

func TestParkedDispatcherObservesTerminalSchemaError(t *testing.T) {
	broker, _, store, _ := newEventBrokerForTest()
	broker.close()
	// Stop background workers, but keep sendDDL live for the manual scan.
	broker.ctx = t.Context()
	info := newMockDispatcherInfoForTest(t)
	info.lowLatencyMode, info.epoch, info.startTs = true, 1, 100
	disp := newDispatcherStat(info, uint64(len(broker.scanTaskQueues)), 1, nil, broker.getOrSetChangefeedStatus(info))
	disp.setHandshaked()
	store.resolvedTs = 100
	broker.onNotify(disp, 300, 0)
	last := make(map[common.KeyspaceMeta]uint64)
	broker.scanSchemaBlockedDispatchers(last)
	require.Equal(t, dispatcherScanSchemaBlocked, disp.scanState)

	// A lost snapshot at 101 leaves the frontier at 100. No notification
	// or higher resolved timestamp is available to wake this dispatcher.
	store.ddlStateError = errors.ErrChangefeedUnretryable.GenWithStack("snapshot lost")
	broker.scanSchemaBlockedDispatchers(last)
	require.Equal(t, dispatcherScanQueued, disp.scanState)
	broker.doScan(t.Context(), popScanTask(t, broker, disp.scanWorkerIndex))
	require.EqualValues(t, 100, disp.sentResolvedTs.Load())
	require.Len(t, broker.messageCh[disp.messageWorkerIndex], 1)
	msg := <-broker.messageCh[disp.messageWorkerIndex]
	require.NotEmpty(t, msg.e.(*event.DDLEvent).Err)
}

func TestThroughputModeDoesNotParkSchemaBlockedDispatcher(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	info.startTs = 100
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, uint64(len(broker.scanTaskQueues)), 1, nil, status)
	disp.setHandshaked()
	disp.receivedResolvedTs.Store(300)
	schemaStore.resolvedTs = 100
	schemaStore.maxDDLCommitTs = 0
	requestResult := broker.getScanTaskRequestResult(disp)
	require.False(t, requestResult.schemaBlocked)
	require.Zero(t, requestResult.schemaBlockedUntilTs)

	broker.requestScan(disp)
	task := popScanTask(t, broker, disp.scanWorkerIndex)
	broker.doScan(context.Background(), task)
	disp.scanMu.Lock()
	require.Equal(t, dispatcherScanIdle, disp.scanState)
	disp.scanMu.Unlock()
	_, ok := broker.schemaBlockedByKeyspace.Load(common.KeyspaceMeta{
		ID:   info.GetTableSpan().KeyspaceID,
		Name: info.GetChangefeedID().Keyspace(),
	})
	require.False(t, ok)
}

func TestResetSchemaBlockedDispatcherRemovesOldEpoch(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()

	info := newMockDispatcherInfoForTest(t)
	info.lowLatencyMode = true
	info.epoch = 1
	info.startTs = 100
	require.NoError(t, broker.addDispatcher(info))
	broker.close()

	dispPtr := broker.getDispatcher(info.GetID())
	require.NotNil(t, dispPtr)
	oldStat := dispPtr.Load()
	oldStat.setHandshaked()
	oldStat.receivedResolvedTs.Store(300)
	schemaStore.resolvedTs = 100
	schemaStore.maxDDLCommitTs = 0

	broker.requestScan(oldStat)
	task := popScanTask(t, broker, oldStat.scanWorkerIndex)
	broker.doScan(context.Background(), task)
	keyspaceMeta := common.KeyspaceMeta{
		ID:   info.GetTableSpan().KeyspaceID,
		Name: info.GetChangefeedID().Keyspace(),
	}
	value, ok := broker.schemaBlockedByKeyspace.Load(keyspaceMeta)
	require.True(t, ok)
	bucket := value.(*schemaBlockedDispatcherBucket)
	_, ok = bucket.dispatchers.Load(oldStat)
	require.True(t, ok)

	resetInfo := newMockDispatcherInfo(t, 100, info.GetID(), info.GetTableSpan().TableID, eventpb.ActionType_ACTION_TYPE_RESET)
	resetInfo.lowLatencyMode = true
	resetInfo.epoch = 2
	require.NoError(t, broker.resetDispatcher(resetInfo))
	newStat := dispPtr.Load()
	require.NotSame(t, oldStat, newStat)
	require.True(t, oldStat.isRemoved.Load())
	require.False(t, oldStat.isScanBusy())
	_, ok = bucket.dispatchers.Load(oldStat)
	require.False(t, ok)
	require.True(t, newStat.isScanBusy())
}

func TestUnhandshakedRegistrationExpiresWithoutConsumerHeartbeats(t *testing.T) {
	for name, tableTrigger := range map[string]bool{"ordinary": false, "table trigger": true} {
		t.Run(name, func(t *testing.T) {
			broker, _, _, _ := newEventBrokerForTest()
			broker.close()
			orphan := newMockDispatcherInfoForTest(t)
			orphan.onlyReuse = true
			live := newMockDispatcherInfoForTest(t)
			if tableTrigger {
				orphan.span = common.KeyspaceDDLSpan(0)
				live.span = common.KeyspaceDDLSpan(1)
			}
			for _, info := range []*mockDispatcherInfo{orphan, live} {
				require.NoError(t, broker.addDispatcher(info))
				stat := broker.getDispatcher(info.id).Load()
				require.False(t, stat.isHandshaked())
				stat.lastReceivedHeartbeatTime.Store(time.Now().Add(-2 * heartbeatTimeout).Unix())
			}
			// The live consumer is still waiting for ready and renews epoch zero.
			heartbeat := event.NewDispatcherHeartbeat()
			heartbeat.AddDispatcherProgress(live.id, 0, 0)
			broker.handleDispatcherHeartbeat(&DispatcherHeartBeatWithServerID{serverID: live.serverID, heartbeat: heartbeat})
			service := &eventService{brokers: map[uint64]*eventBroker{broker.tidbClusterID: broker}}
			service.StopAcceptingRegistrations()
			// The other consumer was removed before RESET and all REMOVE attempts
			// were lost. No more heartbeat can renew that registration.
			broker.removeInactiveDispatchers()
			require.Equal(t, int64(1), broker.dispatcherCount.Load())
			require.Nil(t, broker.getDispatcher(orphan.id))
			require.NotNil(t, broker.getDispatcher(live.id))
			broker.removeDispatcher(live)
			require.Zero(t, broker.dispatcherCount.Load())
		})
	}
}

func TestAddDispatcherCountDuringRegistration(t *testing.T) {
	for _, tc := range []struct {
		name              string
		replace           bool
		eventStoreSuccess bool
		schemaStoreError  error
	}{
		{name: "success", eventStoreSuccess: true},
		{name: "event store failure"},
		{name: "schema store failure", eventStoreSuccess: true, schemaStoreError: errors.New("register schema store failed")},
		{name: "replacement", replace: true, eventStoreSuccess: true},
		{name: "replacement event store failure", replace: true},
		{name: "replacement schema store failure", replace: true, eventStoreSuccess: true, schemaStoreError: errors.New("register schema store failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, es, ss, _ := newEventBrokerForTest()
			broker.close()
			service := &eventService{brokers: map[uint64]*eventBroker{broker.tidbClusterID: broker}}
			info := newMockDispatcherInfoForTest(t)
			var original *dispatcherStat
			if tc.replace {
				require.NoError(t, broker.addDispatcher(info))
				original = broker.getDispatcher(info.GetID()).Load()
			}

			countBeforeActivation := make(chan int, 1)
			es.registerDispatcherHook = func() bool {
				countBeforeActivation <- service.GetDispatcherCount()
				return tc.eventStoreSuccess
			}
			schemaRegistrationStarted := make(chan struct{})
			resumeRegistration := make(chan struct{})
			ss.registerTableError = tc.schemaStoreError
			ss.registerTableHook = func() {
				close(schemaRegistrationStarted)
				<-resumeRegistration
			}
			releaseRegistration := sync.OnceFunc(func() { close(resumeRegistration) })
			var wg sync.WaitGroup
			t.Cleanup(func() { releaseRegistration(); wg.Wait() })
			registered := make(chan struct{})
			wg.Go(func() {
				service.registerDispatcher(t.Context(), info)
				close(registered)
			})

			// RegisterDispatcher may activate its notifier before it returns.
			require.Equal(t, 1, <-countBeforeActivation)
			if tc.replace {
				// The old registration has been fully removed. The in-flight
				// replacement must still prevent a zero drain report.
				require.True(t, original.isRemoved.Load())
				require.Equal(t, uint64(1), es.unregisterCount.Load())
			}
			if tc.eventStoreSuccess {
				<-schemaRegistrationStarted
				_, ok := es.dispatcherMap.Load(info.GetID())
				require.True(t, ok)
				// The heartbeat must count the active dispatcher while schema
				// registration is blocked, even though it is not published yet.
				require.Nil(t, broker.getDispatcher(info.GetID()))
				require.Equal(t, 1, service.GetDispatcherCount())
				require.NoError(t, es.AppendEvents(info.GetID(), info.GetStartTs()+1))
				require.Equal(t, 1, service.GetDispatcherCount())
			}
			releaseRegistration()
			<-registered

			if tc.eventStoreSuccess && tc.schemaStoreError == nil {
				require.Equal(t, 1, service.GetDispatcherCount())
				broker.removeDispatcher(info)
			}
			require.Zero(t, service.GetDispatcherCount())
			require.Nil(t, broker.getDispatcher(info.GetID()))
			_, ok := es.spansMap.Load(info.GetTableSpan())
			require.False(t, ok)
			var expectedUnregisters uint64
			if tc.replace {
				expectedUnregisters++
			}
			if tc.eventStoreSuccess {
				expectedUnregisters++
			}
			require.Equal(t, expectedUnregisters, es.unregisterCount.Load())
		})
	}
}

func TestDoScanReleasesChangefeedQuotaOnDispatcherQuotaFailure(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	status := broker.getOrSetChangefeedStatus(info)

	disp := newDispatcherStat(info, 1, 1, nil, status)
	disp.receivedResolvedTs.Store(102)
	disp.eventStoreCommitTs.Store(101)
	disp.availableMemoryQuota.Store(minScanLimitInBytes - 1)

	serverID := node.ID(info.GetServerID())
	changefeedQuota := atomic.NewUint64(minScanLimitInBytes * 2)
	status.availableMemoryQuota.Store(serverID, changefeedQuota)

	disp.scanState = dispatcherScanQueued
	broker.doScan(context.Background(), disp)

	require.Equal(t, uint64(minScanLimitInBytes*2), changefeedQuota.Load())
}

func TestDoScanReleasesChangefeedQuotaOnScanError(t *testing.T) {
	broker, eventStore, schemaStore, _ := newEventBrokerForTest()
	defer broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	require.NoError(t, broker.addDispatcher(info))

	disp := broker.getDispatcher(info.GetID()).Load()
	require.NotNil(t, disp)
	disp.receivedResolvedTs.Store(102)
	disp.eventStoreCommitTs.Store(101)
	disp.availableMemoryQuota.Store(minScanLimitInBytes * 2)

	status := broker.getOrSetChangefeedStatus(info)
	serverID := node.ID(info.GetServerID())
	changefeedQuota := atomic.NewUint64(minScanLimitInBytes * 2)
	status.availableMemoryQuota.Store(serverID, changefeedQuota)

	schemaStore.getTableInfoError = errors.New("mock get table info error")
	require.NoError(t, eventStore.AppendEvents(info.GetID(), 102, &common.RawKVEntry{
		StartTs: 101,
		CRTs:    101,
		Key:     []byte("key"),
		Value:   []byte("value"),
	}))

	disp.scanState = dispatcherScanQueued
	broker.doScan(context.Background(), disp)

	require.Equal(t, uint64(minScanLimitInBytes*2), changefeedQuota.Load())
}

func TestDispatcherCountOnReplacement(t *testing.T) {
	for name, tableTrigger := range map[string]bool{"ordinary": false, "table trigger": true} {
		t.Run(name, func(t *testing.T) {
			broker, es, ss, _ := newEventBrokerForTest()
			broker.close()
			var schemaRegistrations, schemaUnregistrations int
			ss.registerTableHook = func() { schemaRegistrations++ }
			ss.unregisterTableHook = func() { schemaUnregistrations++ }
			info := newMockDispatcherInfoForTest(t)
			if tableTrigger {
				info.span = common.KeyspaceDDLSpan(testTableTriggerKeyspaceID)
			}
			baseline := testutil.ToFloat64(metrics.EventServiceDispatcherGauge.WithLabelValues("1"))
			require.NoError(t, broker.addDispatcher(info))
			require.Equal(t, int64(1), broker.dispatcherCount.Load())
			require.InDelta(t, baseline+1, testutil.ToFloat64(metrics.EventServiceDispatcherGauge.WithLabelValues("1")), 1e-9)

			original := broker.getDispatcher(info.GetID()).Load()
			require.NoError(t, broker.addDispatcher(info))
			require.NotSame(t, original, broker.getDispatcher(info.GetID()).Load())
			require.True(t, original.isRemoved.Load())
			require.Equal(t, int64(1), broker.dispatcherCount.Load())
			require.InDelta(t, baseline+1, testutil.ToFloat64(metrics.EventServiceDispatcherGauge.WithLabelValues("1")), 1e-9)

			broker.removeDispatcher(info)
			require.Zero(t, broker.dispatcherCount.Load())
			require.InDelta(t, baseline, testutil.ToFloat64(metrics.EventServiceDispatcherGauge.WithLabelValues("1")), 1e-9)
			expectedRegistrations := 2
			if tableTrigger {
				expectedRegistrations = 0
			}
			require.Equal(t, expectedRegistrations, schemaRegistrations)
			require.Equal(t, expectedRegistrations, schemaUnregistrations)
			require.Equal(t, uint64(expectedRegistrations), es.unregisterCount.Load())
		})
	}
}

func TestInactiveDispatcherCleanupAfterRegistrationChanges(t *testing.T) {
	for _, action := range []string{"replace", "reset", "heartbeat"} {
		t.Run(action, func(t *testing.T) {
			broker, es, _, _ := newEventBrokerForTest()
			broker.close()
			broker.stopping.Store(true)
			info := newMockDispatcherInfoForTest(t)
			require.NoError(t, broker.addDispatcher(info))
			original := broker.getDispatcher(info.id).Load()
			expired := time.Now().Add(-2 * heartbeatTimeout).Unix()
			original.lastReceivedHeartbeatTime.Store(expired)
			require.True(t, broker.isInactiveDispatcher(original))

			// Requests processed before the cleanup tick must take effect before
			// cleanup checks the current registration and its heartbeat time.
			switch action {
			case "replace":
				require.NoError(t, broker.addDispatcher(info))
			case "reset":
				reset := *info
				reset.epoch = 1
				require.NoError(t, broker.resetDispatcher(&reset))
			case "heartbeat":
				original.lastReceivedHeartbeatTime.Store(time.Now().Unix())
			}
			current := broker.getDispatcher(info.id).Load()
			unregisters := es.unregisterCount.Load()
			broker.removeInactiveDispatchers()
			require.Same(t, current, broker.getDispatcher(info.id).Load())
			require.False(t, current.isRemoved.Load())
			require.Equal(t, int64(1), broker.dispatcherCount.Load())
			require.Equal(t, unregisters, es.unregisterCount.Load())

			current.lastReceivedHeartbeatTime.Store(expired)
			broker.removeInactiveDispatchers()
			require.Nil(t, broker.getDispatcher(info.id))
			require.Zero(t, broker.dispatcherCount.Load())
			require.Equal(t, unregisters+1, es.unregisterCount.Load())
		})
	}
}

func TestScanRangeCappedByScanWindow(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	// Close the broker, so we can catch all message in the test.
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	changefeedStatus := broker.getOrSetChangefeedStatus(info)

	disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
	disp.seq.Store(1)

	dispPtr := &atomic.Pointer[dispatcherStat]{}
	dispPtr.Store(disp)
	changefeedStatus.addDispatcher(disp.id, dispPtr)

	baseTime := time.Now()
	baseTs := oracle.GoTimeToTS(baseTime)
	disp.sentResolvedTs.Store(baseTs)
	disp.receivedResolvedTs.Store(oracle.GoTimeToTS(baseTime.Add(20 * time.Second)))
	disp.eventStoreCommitTs.Store(oracle.GoTimeToTS(baseTime.Add(15 * time.Second)))
	changefeedStatus.refreshMinSentResolvedTs()

	result := broker.getScanTaskRequestResult(disp)
	require.True(t, result.needScan)
	require.False(t, result.schemaBlocked)
	require.Equal(t, oracle.GoTimeToTS(baseTime.Add(defaultScanInterval)), result.request.Range.CommitTsEnd)
}

func TestGetScanTaskRequestKeepsTxnCursorInsideShrunkWindow(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	// Close the broker, so we can catch all message in the test.
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	changefeedStatus := broker.getOrSetChangefeedStatus(info)

	disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
	disp.seq.Store(1)

	baseTime := time.Now()
	baseTs := oracle.GoTimeToTS(baseTime)
	commitStart := oracle.GoTimeToTS(baseTime.Add(20 * time.Second))
	lastStartTs := commitStart - 1

	disp.sentResolvedTs.Store(baseTs)
	disp.receivedResolvedTs.Store(oracle.GoTimeToTS(baseTime.Add(40 * time.Second)))
	disp.eventStoreCommitTs.Store(commitStart)
	disp.updateScanRange(commitStart, lastStartTs)

	changefeedStatus.minSentTs.Store(baseTs)
	changefeedStatus.scanInterval.Store(int64(defaultScanInterval))

	needScan, request := broker.getScanTaskRequest(disp)
	require.True(t, needScan)
	require.Equal(t, commitStart, request.Range.CommitTsStart)
	require.Equal(t, commitStart, request.Range.CommitTsEnd)
	require.Equal(t, lastStartTs, request.Cursor.TxnStartTs)
	require.Empty(t, request.Cursor.Position)
	require.Equal(t, commitStart, disp.loadScanProgress().txnCommitTs)
	require.Equal(t, lastStartTs, disp.loadScanProgress().txnStartTs)
}

func TestGetScanTaskRequestKeepsRowCursorInsideShrunkWindow(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()
	// Close the broker, so we can catch all messages in the test.
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	changefeedStatus := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
	disp.seq.Store(1)

	baseTime := time.Now()
	baseTs := oracle.GoTimeToTS(baseTime)
	cursorCommitTs := oracle.GoTimeToTS(baseTime.Add(20 * time.Second))
	resolvedTs := oracle.GoTimeToTS(baseTime.Add(40 * time.Second))
	position := eventstore.ScanPosition("row-cursor")

	disp.sentResolvedTs.Store(baseTs)
	disp.receivedResolvedTs.Store(resolvedTs)
	disp.eventStoreCommitTs.Store(cursorCommitTs)
	disp.updateScanRangeWithPosition(cursorCommitTs, cursorCommitTs-1, position)
	changefeedStatus.minSentTs.Store(baseTs)
	changefeedStatus.scanInterval.Store(int64(defaultScanInterval))
	schemaStore.resolvedTs = resolvedTs

	needScan, request := broker.getScanTaskRequest(disp)
	require.True(t, needScan)
	require.Equal(t, cursorCommitTs, request.Range.CommitTsStart)
	require.Equal(t, cursorCommitTs, request.Range.CommitTsEnd)
	require.Equal(t, position, request.Cursor.Position)
}

func TestGetScanTaskDataRangeEmptyAfterCappingWithPendingDDLEventUsesLocalWindow(t *testing.T) {
	broker, _, ss, _ := newEventBrokerForTest()
	// Close the broker, so we can catch all message in the test.
	broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	changefeedStatus := broker.getOrSetChangefeedStatus(info)

	disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
	disp.seq.Store(1)

	baseTime := time.Now()
	baseTs := oracle.GoTimeToTS(baseTime)
	commitStart := oracle.GoTimeToTS(baseTime.Add(20 * time.Second))
	ddlCommitTs := oracle.GoTimeToTS(baseTime.Add(23 * time.Second))
	resolvedTs := oracle.GoTimeToTS(baseTime.Add(40 * time.Second))

	disp.sentResolvedTs.Store(baseTs)
	disp.receivedResolvedTs.Store(resolvedTs)
	disp.eventStoreCommitTs.Store(commitStart)
	disp.updateScanRange(commitStart, commitStart-1)

	changefeedStatus.minSentTs.Store(baseTs)
	changefeedStatus.scanInterval.Store(int64(defaultScanInterval))

	ss.resolvedTs = resolvedTs
	ss.maxDDLCommitTs = ddlCommitTs

	needScan, dataRange := broker.getScanTaskRequest(disp)
	require.True(t, needScan)
	require.Equal(t, commitStart, dataRange.Range.CommitTsStart)
	require.Equal(t, oracle.GoTimeToTS(oracle.GetTimeFromTS(commitStart).Add(defaultScanInterval)), dataRange.Range.CommitTsEnd)
}

func TestGetScanTaskDataRangeEmptyAfterCappingWithPendingSyncPointCrossesSyncPoint(t *testing.T) {
	broker, _, ss, _ := newEventBrokerForTest()
	// Close the broker, so we can catch all message in the test.
	broker.close()

	baseTime := time.Now()
	baseTs := oracle.GoTimeToTS(baseTime)
	commitStart := oracle.GoTimeToTS(baseTime.Add(20 * time.Second))
	nextSyncPointTs := oracle.GoTimeToTS(baseTime.Add(23 * time.Second))
	resolvedTs := oracle.GoTimeToTS(baseTime.Add(40 * time.Second))

	info := newMockDispatcherInfoForTest(t)
	info.epoch = 1
	info.enableSyncPoint = true
	info.nextSyncPoint = nextSyncPointTs
	info.syncPointInterval = 10 * time.Second
	changefeedStatus := broker.getOrSetChangefeedStatus(info)

	disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
	disp.seq.Store(1)

	disp.sentResolvedTs.Store(baseTs)
	disp.receivedResolvedTs.Store(resolvedTs)
	disp.eventStoreCommitTs.Store(commitStart)
	disp.updateScanRange(commitStart, commitStart-1)

	changefeedStatus.minSentTs.Store(baseTs)
	changefeedStatus.scanInterval.Store(int64(time.Second))

	ss.resolvedTs = resolvedTs
	ss.maxDDLCommitTs = 0

	needScan, dataRange := broker.getScanTaskRequest(disp)
	require.True(t, needScan)
	require.Equal(t, commitStart, dataRange.Range.CommitTsStart)
	require.Equal(t, nextSyncPointTs+1, dataRange.Range.CommitTsEnd)
}

func TestGetScanTaskDataRangeRingWaitWithThreeDispatchersCanAdvancePendingDDL(t *testing.T) {
	broker, _, ss, _ := newEventBrokerForTest()
	// Close the broker, so we can catch all message in the test.
	broker.close()

	changefeedID := common.NewChangefeedID4Test("default", "test")
	changefeedStatus := addChangefeedStatusToBrokerForTest(t, broker, changefeedID, 0)
	changefeedStatus.scanInterval.Store(int64(1 * time.Second))

	baseTime := time.Now()
	ts100 := oracle.GoTimeToTS(baseTime)
	ts101 := oracle.GoTimeToTS(baseTime.Add(1 * time.Second))
	ts102 := oracle.GoTimeToTS(baseTime.Add(2 * time.Second))
	ts103 := oracle.GoTimeToTS(baseTime.Add(3 * time.Second))
	ts110 := oracle.GoTimeToTS(baseTime.Add(10 * time.Second))

	newDispatcher := func(tableID int64, sentTs uint64) *dispatcherStat {
		info := newMockDispatcherInfo(t, ts100, common.NewDispatcherID(), tableID, eventpb.ActionType_ACTION_TYPE_REGISTER)
		info.epoch = 1
		mustInitChangefeedStatusFilter(t, changefeedStatus, info, broker.timezone)
		disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
		disp.seq.Store(1)
		disp.sentResolvedTs.Store(sentTs)
		disp.lastReceivedHeartbeatTime.Store(time.Now().Unix())

		dispPtr := &atomic.Pointer[dispatcherStat]{}
		dispPtr.Store(disp)
		changefeedStatus.addDispatcher(disp.id, dispPtr)
		return disp
	}

	// D0(table trigger) and D2(other table) form the same changefeed.
	// D0 lags at ts100, so global scan window base is pinned at ts100.
	_ = newDispatcher(common.DDLSpanTableID, ts100)
	// D1 is the blocked table waiting to cross a truncate ddl barrier at ts103.
	d1 := newDispatcher(1313112, ts101)
	_ = newDispatcher(1313999, ts110)

	changefeedStatus.refreshMinSentResolvedTs()
	require.Equal(t, ts100, changefeedStatus.minSentTs.Load())

	d1.receivedResolvedTs.Store(ts110)
	d1.eventStoreCommitTs.Store(ts103)
	d1.updateScanRange(ts101, ts101-1)

	ss.resolvedTs = ts110
	ss.maxDDLCommitTs = ts103

	// Round 1: global cap makes range empty (end=ts101), fallback should locally move it to ts102.
	needScan, dataRange := broker.getScanTaskRequest(d1)
	require.True(t, needScan)
	require.Equal(t, ts101, dataRange.Range.CommitTsStart)
	require.Equal(t, ts102, dataRange.Range.CommitTsEnd)

	// Round 2: still globally capped by ts100, but fallback should continue moving to ts103,
	// which allows this dispatcher to eventually reach the pending truncate ddl barrier.
	d1.updateScanRange(ts102, 0)
	needScan, dataRange = broker.getScanTaskRequest(d1)
	require.True(t, needScan)
	require.Equal(t, ts102, dataRange.Range.CommitTsStart)
	require.Equal(t, ts103, dataRange.Range.CommitTsEnd)
}

func TestHandleCongestionControlV2DoesNotResetScanIntervalOnMemoryRelease(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	changefeedID := common.NewChangefeedID4Test("default", "test")
	status := addChangefeedStatusToBrokerForTest(t, broker, changefeedID, time.Second*10)

	status.scanInterval.Store(int64(40 * time.Second))

	control := event.NewCongestionControlWithVersion(event.CongestionControlVersion2)
	control.AddAvailableMemoryWithDispatchersAndUsageAndReleaseCount(changefeedID.ID(), 0, 0.5, nil, 1)
	broker.handleCongestionControl(node.ID("event-collector-1"), control)

	require.Equal(t, int64(40*time.Second), status.scanInterval.Load())
}

func TestHandleCongestionControlV1DoesNotAdjustScanInterval(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	changefeedID := common.NewChangefeedID4Test("default", "test")
	status := addChangefeedStatusToBrokerForTest(t, broker, changefeedID, time.Second*10)

	status.scanInterval.Store(int64(40 * time.Second))

	control := event.NewCongestionControl()
	control.AddAvailableMemoryWithDispatchers(changefeedID.ID(), 0, nil)
	broker.handleCongestionControl(node.ID("event-collector-1"), control)

	require.Equal(t, int64(40*time.Second), status.scanInterval.Load())
}

func TestDoScanSkipWhenChangefeedStatusNotFound(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	broker.close()

	disInfo := newMockDispatcherInfoForTest(t)
	disInfo.epoch = 1
	disInfo.startTs = 100
	require.NoError(t, broker.addDispatcher(disInfo))

	disp := broker.getDispatcher(disInfo.GetID()).Load()
	require.NotNil(t, disp)
	disp.setHandshaked()

	broker.onNotify(disp, 102, 101)
	require.True(t, disp.isScanBusy())
	task := popScanTask(t, broker, disp.scanWorkerIndex)

	// Simulate a race where the changefeed status is deleted while a scan task is still running.
	broker.changefeedMap.Delete(disInfo.GetChangefeedID())

	require.NotPanics(t, func() {
		broker.doScan(context.Background(), task)
	})
	require.False(t, disp.isScanBusy())
}

func TestDoScanKeepsRowLevelProgressAfterSendingFragment(t *testing.T) {
	setLargeTxnThresholdForTest(t, 0)

	broker, mockStore, mockSchemaStore, _ := newEventBrokerForTest()
	broker.close()

	helper := event.NewEventTestHelper(t)
	defer helper.Close()
	ddlEvent, kvEvents := genEvents(helper, `create table test.t_do_scan_split(id int primary key, c char(50))`, []string{
		`insert into test.t_do_scan_split(id,c) values (0, "c0")`,
		`insert into test.t_do_scan_split(id,c) values (1, "c1")`,
	}...)
	require.Len(t, kvEvents, 2)
	kvEvents[1].StartTs = kvEvents[0].StartTs
	kvEvents[1].CRTs = kvEvents[0].CRTs
	resolvedTs := kvEvents[0].CRTs

	dispInfo := newMockDispatcherInfoForTest(t)
	dispInfo.epoch = 1
	dispInfo.startTs = ddlEvent.FinishedTs
	require.NoError(t, broker.addDispatcher(dispInfo))

	disp := broker.getDispatcher(dispInfo.GetID()).Load()
	require.NotNil(t, disp)
	disp.setHandshaked()
	disp.currentScanLimitInBytes.Store(1)
	disp.receivedResolvedTs.Store(resolvedTs)
	disp.eventStoreCommitTs.Store(resolvedTs)

	status := broker.getOrSetChangefeedStatus(dispInfo)
	status.availableMemoryQuota.Store(node.ID(dispInfo.GetServerID()), atomic.NewUint64(broker.scanLimitInBytes))

	mockSchemaStore.AppendDDLEvent(dispInfo.GetTableSpan().TableID, ddlEvent)
	require.NoError(t, mockStore.AppendEvents(dispInfo.GetID(), resolvedTs, kvEvents...))

	disp.scanState = dispatcherScanQueued
	broker.doScan(context.Background(), disp)

	require.Equal(t, resolvedTs, disp.loadScanProgress().txnCommitTs)
	require.Equal(t, kvEvents[0].StartTs, disp.loadScanProgress().txnStartTs)
	require.NotEmpty(t, disp.loadScanProgress().rowLevelScanPosition)
	require.True(t, disp.isScanBusy())
}

func TestCURDDispatcher(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	dispInfo := newMockDispatcherInfoForTest(t)
	// Case 1: Add and get a dispatcher.
	err := broker.addDispatcher(dispInfo)
	require.Nil(t, err)
	require.Equal(t, int64(1), broker.dispatcherCount.Load())
	disp := broker.getDispatcher(dispInfo.GetID()).Load()
	require.NotNil(t, disp)
	// Check changefeedStatus after adding a dispatcher
	cfStatus, ok := broker.changefeedMap.Load(dispInfo.GetChangefeedID())
	require.True(t, ok, "changefeedStatus should exist after adding a dispatcher")
	require.False(t, cfStatus.(*changefeedStatus).isEmpty(), "changefeedStatus should not be empty")

	require.Equal(t, disp.id, dispInfo.GetID())

	// Case 2: Reset a dispatcher.
	dispInfo.startTs = 1002
	dispInfo.epoch = 2
	err = broker.resetDispatcher(dispInfo)
	require.Nil(t, err)
	require.Equal(t, int64(1), broker.dispatcherCount.Load())
	disp = broker.getDispatcher(dispInfo.GetID()).Load()
	require.NotNil(t, disp)
	require.Equal(t, disp.id, dispInfo.GetID())
	// Check the resetTs is updated.
	// Check changefeedStatus after resetting a dispatcher
	cfStatus, ok = broker.changefeedMap.Load(dispInfo.GetChangefeedID())
	require.True(t, ok, "changefeedStatus should still exist after resetting")
	require.False(t, cfStatus.(*changefeedStatus).isEmpty(), "changefeedStatus should not be empty after resetting")
	require.Equal(t, disp.startTs, dispInfo.GetStartTs())

	// Case 3: Remove a dispatcher.
	broker.removeDispatcher(dispInfo)
	require.Zero(t, broker.dispatcherCount.Load())
	dispPtr := broker.getDispatcher(dispInfo.GetID())
	require.Nil(t, dispPtr)
	// Check changefeedStatus after removing the only dispatcher
	_, ok = broker.changefeedMap.Load(dispInfo.GetChangefeedID())
	require.False(t, ok, "changefeedStatus should be removed after the last dispatcher is removed")
}

func TestRemoveDispatcherCleansUpSharedFilter(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	dispInfo := newMockDispatcherInfoForTest(t)
	dispInfo.changefeedID = common.NewChangefeedID4Test("default", t.Name())
	filterStorage := filter.GetSharedFilterStorage()
	filterStorage.RemoveFilter(dispInfo.GetChangefeedID())
	t.Cleanup(func() {
		filterStorage.RemoveFilter(dispInfo.GetChangefeedID())
	})

	err := broker.addDispatcher(dispInfo)
	require.NoError(t, err)

	dispPtr := broker.getDispatcher(dispInfo.GetID())
	require.NotNil(t, dispPtr)
	disp := dispPtr.Load()
	require.NotNil(t, disp)
	require.NotNil(t, disp.filter)

	broker.removeDispatcher(dispInfo)

	_, ok := broker.changefeedMap.Load(dispInfo.GetChangefeedID())
	require.False(t, ok, "changefeedStatus should be removed after the last dispatcher is removed")

	recreated, err := filterStorage.GetOrSetFilter(dispInfo.GetChangefeedID(), dispInfo.GetFilterConfig(), broker.timezone)
	require.NoError(t, err)
	require.NotSame(t, disp.filter, recreated)
}

func TestResetDispatcher(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	// 1. Reset a non-existent dispatcher.
	dispInfo := newMockDispatcherInfoForTest(t)
	err := broker.resetDispatcher(dispInfo)
	require.Nil(t, err, "resetting a non-existent dispatcher should not return an error")
	dispPtr := broker.getDispatcher(dispInfo.GetID())
	require.Nil(t, dispPtr, "dispatcher should not be created after a failed reset")

	// 2. Add a dispatcher first.
	err = broker.addDispatcher(dispInfo)
	require.Nil(t, err)
	dispPtr = broker.getDispatcher(dispInfo.GetID())
	require.NotNil(t, dispPtr)
	oldStat := dispPtr.Load()
	require.Equal(t, uint64(0), oldStat.epoch)
	require.Equal(t, dispInfo.startTs, oldStat.startTs)

	// 3. Reset with a stale epoch.
	staleDispInfo := newMockDispatcherInfo(t, 400, dispInfo.GetID(), 100, eventpb.ActionType_ACTION_TYPE_RESET)
	staleDispInfo.epoch = 0 // same as oldStat.epoch
	err = broker.resetDispatcher(staleDispInfo)
	require.Nil(t, err)
	currentStat := dispPtr.Load()
	require.Same(t, oldStat, currentStat, "dispatcherStat should not be replaced with a stale epoch")

	// 4. Successful reset.
	resetDispInfo := newMockDispatcherInfo(t, 500, dispInfo.GetID(), 100, eventpb.ActionType_ACTION_TYPE_RESET)
	resetDispInfo.epoch = 1 // new epoch

	// Set some statistics to check if they are copied.
	oldStat.checkpointTs.Store(120)
	oldStat.hasReceivedFirstResolvedTs.Store(true)
	oldStat.currentScanLimitInBytes.Store(2048)

	err = broker.resetDispatcher(resetDispInfo)
	require.Nil(t, err)

	newStat := dispPtr.Load()
	require.NotSame(t, oldStat, newStat, "dispatcherStat should be replaced")
	require.True(t, oldStat.isRemoved.Load(), "old dispatcherStat should be marked as removed")

	require.Equal(t, uint64(1), newStat.epoch)
	require.Equal(t, uint64(500), newStat.startTs)
	require.Equal(t, dispInfo.GetID(), newStat.id)
}

func TestDispatcherLifecycleCleansLargeTxnState(t *testing.T) {
	t.Run("reset", func(t *testing.T) {
		broker, _, _, _ := newEventBrokerForTest()
		defer broker.close()

		dispInfo := newMockDispatcherInfoForTest(t)
		require.NoError(t, broker.addDispatcher(dispInfo))

		dispPtr := broker.getDispatcher(dispInfo.GetID())
		require.NotNil(t, dispPtr)
		oldStat := dispPtr.Load()
		spillPath := mustCreateLargeTxnState(t, oldStat, dispInfo.GetTableSpan().TableID)

		resetInfo := newMockDispatcherInfo(t, 500, dispInfo.GetID(), dispInfo.GetTableSpan().TableID, eventpb.ActionType_ACTION_TYPE_RESET)
		resetInfo.epoch = oldStat.epoch + 1
		require.NoError(t, broker.resetDispatcher(resetInfo))

		require.Nil(t, oldStat.getLargeTxnState())
		_, err := os.Stat(spillPath)
		require.True(t, os.IsNotExist(err))
	})

	t.Run("remove", func(t *testing.T) {
		broker, _, _, _ := newEventBrokerForTest()
		defer broker.close()

		dispInfo := newMockDispatcherInfoForTest(t)
		require.NoError(t, broker.addDispatcher(dispInfo))

		dispPtr := broker.getDispatcher(dispInfo.GetID())
		require.NotNil(t, dispPtr)
		stat := dispPtr.Load()
		spillPath := mustCreateLargeTxnState(t, stat, dispInfo.GetTableSpan().TableID)

		broker.removeDispatcher(dispInfo)

		require.Nil(t, stat.getLargeTxnState())
		_, err := os.Stat(spillPath)
		require.True(t, os.IsNotExist(err))
	})
}

type blockingEncryptionManager struct {
	started chan struct{}
	once    sync.Once
}

func (m *blockingEncryptionManager) EncryptData(
	ctx context.Context, _ uint32, _ []byte,
) ([]byte, error) {
	m.once.Do(func() {
		close(m.started)
	})
	<-ctx.Done()
	return nil, context.Cause(ctx)
}

func (*blockingEncryptionManager) DecryptData(
	_ context.Context, _ uint32, data []byte,
) ([]byte, error) {
	return data, nil
}

func TestDispatcherLifecycleCancelsActiveScanBeforeCleanup(t *testing.T) {
	for _, action := range []string{"reset", "remove", "replace"} {
		t.Run(action, func(t *testing.T) {
			broker, _, _, _ := newEventBrokerForTest()
			defer broker.close()

			dispInfo := newMockDispatcherInfoForTest(t)
			require.NoError(t, broker.addDispatcher(dispInfo))
			stat := broker.getDispatcher(dispInfo.GetID()).Load()

			manager := &blockingEncryptionManager{started: make(chan struct{})}
			spill, err := newLargeTxnInsertSpillWithEncryption(
				t.TempDir(), dispInfo.GetTableSpan().KeyspaceID, manager)
			require.NoError(t, err)
			state := &largeTxnScanState{
				startTs:  90,
				commitTs: 100,
				tableID:  dispInfo.GetTableSpan().TableID,
				spill:    spill,
			}
			stat.largeTxnStateMu.Lock()
			stat.largeTxnState = state
			stat.largeTxnStateMu.Unlock()
			spillPath := spill.file.Path()

			scanCtx, finishScan := stat.beginActiveScan(context.Background())
			defer finishScan()
			appendErrCh := make(chan error, 1)
			go func() {
				appendErrCh <- state.appendInsert(scanCtx, newTestSpillRawKVEntry(1))
			}()

			select {
			case <-manager.started:
			case <-time.After(5 * time.Second):
				t.Fatal("spill encryption did not start")
			}

			lifecycleErrCh := make(chan error, 1)
			go func() {
				if action == "reset" {
					resetInfo := newMockDispatcherInfo(
						t, 500, dispInfo.GetID(), dispInfo.GetTableSpan().TableID,
						eventpb.ActionType_ACTION_TYPE_RESET)
					resetInfo.epoch = stat.epoch + 1
					lifecycleErrCh <- broker.resetDispatcher(resetInfo)
					return
				}
				if action == "replace" {
					lifecycleErrCh <- broker.addDispatcher(dispInfo)
					return
				}
				broker.removeDispatcher(dispInfo)
				lifecycleErrCh <- nil
			}()

			select {
			case err := <-lifecycleErrCh:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("dispatcher lifecycle operation did not cancel active scan")
			}
			require.ErrorIs(t, <-appendErrCh, context.Canceled)
			require.Nil(t, stat.getLargeTxnState())
			require.NoFileExists(t, spillPath)
		})
	}
}

func TestDispatcherLifecycleRetriesFailedLargeTxnCleanup(t *testing.T) {
	for _, action := range []string{"reset", "remove"} {
		t.Run(action, func(t *testing.T) {
			broker, _, _, _ := newEventBrokerForTest()
			defer broker.close()

			dispInfo := newMockDispatcherInfoForTest(t)
			require.NoError(t, broker.addDispatcher(dispInfo))
			stat := broker.getDispatcher(dispInfo.GetID()).Load()
			spillPath := mustCreateLargeTxnState(
				t, stat, dispInfo.GetTableSpan().TableID)
			require.NoError(t, os.Remove(spillPath))
			require.NoError(t, os.Mkdir(spillPath, 0o700))
			childPath := filepath.Join(spillPath, "child")
			require.NoError(t, os.WriteFile(
				childPath, []byte("keep directory non-empty"), 0o600))
			t.Cleanup(func() {
				_ = os.RemoveAll(spillPath)
			})

			if action == "reset" {
				resetInfo := newMockDispatcherInfo(
					t, 500, dispInfo.GetID(), dispInfo.GetTableSpan().TableID,
					eventpb.ActionType_ACTION_TYPE_RESET)
				resetInfo.epoch = stat.epoch + 1
				require.NoError(t, broker.resetDispatcher(resetInfo))
			} else {
				broker.removeDispatcher(dispInfo)
			}

			require.NotNil(t, stat.getLargeTxnState())
			_, pending := broker.pendingLargeTxnCleanup.Load(stat)
			require.True(t, pending)

			require.NoError(t, os.Remove(childPath))
			broker.retryPendingLargeTxnCleanup()

			require.Nil(t, stat.getLargeTxnState())
			_, pending = broker.pendingLargeTxnCleanup.Load(stat)
			require.False(t, pending)
			require.NoFileExists(t, spillPath)
		})
	}
}

func mustCreateLargeTxnState(t *testing.T, stat *dispatcherStat, tableID int64) string {
	t.Helper()

	state, err := stat.getOrCreateLargeTxnState(t.TempDir(), tableID, nil, 90, 100)
	require.NoError(t, err)
	require.NoError(t, state.appendInsert(context.Background(), newTestSpillRawKVEntry(1)))
	return state.spill.file.Path()
}

func TestResetDispatcherSendsHandshakeWithoutNextNotify(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()

	dispInfo := newMockDispatcherInfoForTest(t)
	require.NoError(t, broker.addDispatcher(dispInfo))
	broker.close()

	dispPtr := broker.getDispatcher(dispInfo.GetID())
	require.NotNil(t, dispPtr)
	oldStat := dispPtr.Load()
	oldStat.receivedResolvedTs.Store(500)
	oldStat.hasReceivedFirstResolvedTs.Store(true)
	schemaStore.resolvedTs = 500
	schemaStore.maxDDLCommitTs = 0

	resetInfo := newMockDispatcherInfo(t, dispInfo.GetStartTs(), dispInfo.GetID(), dispInfo.GetTableSpan().TableID, eventpb.ActionType_ACTION_TYPE_RESET)
	resetInfo.epoch = oldStat.epoch + 1
	require.NoError(t, broker.resetDispatcher(resetInfo))

	newStat := dispPtr.Load()
	require.NotSame(t, oldStat, newStat)
	require.True(t, newStat.isScanBusy())
	task := popScanTask(t, broker, newStat.scanWorkerIndex)
	broker.doScan(context.Background(), task)
	require.Equal(t, uint64(1), newStat.seq.Load())

	handshake := <-broker.messageCh[newStat.messageWorkerIndex]
	require.Equal(t, event.TypeHandshakeEvent, handshake.msgType)
	require.Equal(t, resetInfo.GetEpoch(), handshake.e.(*event.HandshakeEvent).GetEpoch())

	resolved := <-broker.messageCh[newStat.messageWorkerIndex]
	require.Equal(t, event.TypeResolvedEvent, resolved.msgType)
	require.Equal(t, uint64(500), resolved.resolvedTsEvent.GetCommitTs())
}

func TestResetDispatcherIsQueuedWithoutNextNotify(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()

	dispInfo := newMockDispatcherInfoForTest(t)
	require.NoError(t, broker.addDispatcher(dispInfo))
	broker.close()

	dispPtr := broker.getDispatcher(dispInfo.GetID())
	require.NotNil(t, dispPtr)
	oldStat := dispPtr.Load()
	oldStat.receivedResolvedTs.Store(500)
	oldStat.hasReceivedFirstResolvedTs.Store(true)
	schemaStore.resolvedTs = 501
	schemaStore.maxDDLCommitTs = 0

	resetInfo := newMockDispatcherInfo(t, dispInfo.GetStartTs(), dispInfo.GetID(), dispInfo.GetTableSpan().TableID, eventpb.ActionType_ACTION_TYPE_RESET)
	resetInfo.epoch = oldStat.epoch + 1
	require.NoError(t, broker.resetDispatcher(resetInfo))

	newStat := dispPtr.Load()
	require.NotSame(t, oldStat, newStat)
	newStat.scanMu.Lock()
	require.Equal(t, dispatcherScanQueued, newStat.scanState)
	newStat.scanMu.Unlock()
	require.Equal(t, 1, broker.scanTaskQueues[newStat.scanWorkerIndex].len())
	require.Equal(t, uint64(0), newStat.seq.Load())

	task := popScanTask(t, broker, newStat.scanWorkerIndex)
	broker.doScan(context.Background(), task)
	require.Equal(t, uint64(500), newStat.sentResolvedTs.Load())
	require.False(t, newStat.isScanBusy())
	require.Zero(t, broker.scanTaskQueues[newStat.scanWorkerIndex].len())

	handshake := <-broker.messageCh[newStat.messageWorkerIndex]
	require.Equal(t, event.TypeHandshakeEvent, handshake.msgType)
	require.Equal(t, resetInfo.GetEpoch(), handshake.e.(*event.HandshakeEvent).GetEpoch())

	resolved := <-broker.messageCh[newStat.messageWorkerIndex]
	require.Equal(t, event.TypeResolvedEvent, resolved.msgType)
	require.Equal(t, uint64(500), resolved.resolvedTsEvent.GetCommitTs())
	require.Empty(t, broker.messageCh[newStat.messageWorkerIndex])
}

func TestResetTableTriggerDispatcherDoesNotUseNormalScan(t *testing.T) {
	broker, _, schemaStore, _ := newEventBrokerForTest()

	dispInfo := newMockDispatcherInfo(t, 100, common.NewDispatcherID(), common.DDLSpanTableID, eventpb.ActionType_ACTION_TYPE_REGISTER)
	dispInfo.span = common.KeyspaceDDLSpan(testTableTriggerKeyspaceID)
	require.NoError(t, broker.addDispatcher(dispInfo))
	broker.close()

	dispPtr := broker.getDispatcher(dispInfo.GetID())
	require.NotNil(t, dispPtr)
	oldStat := dispPtr.Load()
	oldStat.receivedResolvedTs.Store(500)
	oldStat.hasReceivedFirstResolvedTs.Store(true)
	schemaStore.resolvedTs = 500
	schemaStore.maxDDLCommitTs = 0

	resetInfo := newMockDispatcherInfo(t, 100, dispInfo.GetID(), common.DDLSpanTableID, eventpb.ActionType_ACTION_TYPE_RESET)
	resetInfo.span = common.KeyspaceDDLSpan(testTableTriggerKeyspaceID)
	resetInfo.epoch = oldStat.epoch + 1
	require.NoError(t, broker.resetDispatcher(resetInfo))

	newStat := dispPtr.Load()
	require.NotSame(t, oldStat, newStat)
	require.Equal(t, uint64(0), newStat.seq.Load())
	require.Equal(t, uint64(100), newStat.sentResolvedTs.Load())
	require.Equal(t, uint64(100), newStat.loadScanProgress().txnCommitTs)
	require.False(t, newStat.isScanBusy())
	require.Empty(t, broker.messageCh[newStat.messageWorkerIndex])
}

func TestResetDispatcherConcurrently(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	// 1. Add a dispatcher first.
	dispInfo := newMockDispatcherInfoForTest(t)
	err := broker.addDispatcher(dispInfo)
	require.NoError(t, err)

	dispPtr := broker.getDispatcher(dispInfo.GetID())
	require.NotNil(t, dispPtr)
	initialStat := dispPtr.Load()
	require.Equal(t, uint64(0), initialStat.epoch)

	// 2. Prepare for concurrent resets.
	concurrency := 10
	var wg sync.WaitGroup
	wg.Add(concurrency)

	maxEpoch := uint64(concurrency)

	// 3. Spawn goroutines to reset concurrently.
	for i := 1; i <= concurrency; i++ {
		go func(epoch uint64) {
			defer wg.Done()
			resetInfo := newMockDispatcherInfo(t, 500+epoch, dispInfo.GetID(), 100, eventpb.ActionType_ACTION_TYPE_RESET)
			resetInfo.epoch = epoch
			err := broker.resetDispatcher(resetInfo)
			require.NoError(t, err)
		}(uint64(i))
	}

	// 4. Wait for all goroutines to finish.
	wg.Wait()

	// 5. Verify the final state has the max epoch.
	finalStat := dispPtr.Load()
	require.Equal(t, maxEpoch, finalStat.epoch, "the final epoch should be the maximum one")
	require.Equal(t, 500+maxEpoch, finalStat.startTs, "the final startTs should correspond to the max epoch")
}

func TestHandleResolvedTs(t *testing.T) {
	broker, _, _, outputCh := newEventBrokerForTest()
	defer broker.close()

	dispInfo := newMockDispatcherInfoForTest(t)
	err := broker.addDispatcher(dispInfo)
	require.Nil(t, err)
	disp := broker.getDispatcher(dispInfo.GetID()).Load()
	require.NotNil(t, disp)
	require.Equal(t, disp.id, dispInfo.GetID())

	ctx := context.Background()
	cacheMap := make(map[node.ID]*resolvedTsCache)
	// handle resolvedTsCacheSize resolvedTs events, so the cache is full.
	for i := 0; i < resolvedTsCacheSize+1; i++ {
		// handleResolvedTs releases the event back to the pool, so each
		// iteration needs its own event instead of reusing one.
		wrapEvent := &wrapEvent{
			serverID:        "test",
			resolvedTsEvent: event.NewResolvedEvent(100, dispInfo.GetID(), 0),
		}
		broker.handleResolvedTs(ctx, cacheMap, wrapEvent, disp.messageWorkerIndex, messaging.EventCollectorTopic)
	}

	msg := <-outputCh
	require.Equal(t, msg.Type, messaging.TypeBatchResolvedTs)
}

func TestHandleDispatcherHeartbeat_InactiveDispatcherCleanup(t *testing.T) {
	broker, _, _, outputCh := newEventBrokerForTest()
	defer broker.close()

	// Create a dispatcher and add it to the broker
	dispInfo := newMockDispatcherInfoForTest(t)
	err := broker.addDispatcher(dispInfo)
	require.NoError(t, err)

	// Verify dispatcher exists
	dispatcher := broker.getDispatcher(dispInfo.GetID()).Load()
	require.NotNil(t, dispatcher)
	require.Equal(t, dispatcher.id, dispInfo.GetID())
	dispatcher.setHandshaked()

	// Create a heartbeat with progress for the existing dispatcher
	heartbeat := &DispatcherHeartBeatWithServerID{
		serverID: "test-server-1",
		heartbeat: &event.DispatcherHeartbeat{
			Version:         event.DispatcherHeartbeatVersion1,
			ClusterID:       0,
			DispatcherCount: 1,
			DispatcherProgressesLegacy: []event.DispatcherProgressLegacy{
				{
					DispatcherID: dispInfo.GetID(),
					CheckpointTs: 100,
				},
			},
		},
	}

	// Handle heartbeat - should update the dispatcher's heartbeat time and checkpoint
	broker.handleDispatcherHeartbeat(heartbeat)

	// Verify the dispatcher's checkpoint and heartbeat time were updated
	// The checkpoint should be updated to the higher value (from heartbeat)
	require.GreaterOrEqual(t, dispatcher.checkpointTs.Load(), uint64(100))
	require.Greater(t, dispatcher.lastReceivedHeartbeatTime.Load(), int64(0))

	// Now Set this dispatcher lastReceivedHeartbeatTime to a time in the past
	// it should be considered as inactive and removed
	dispatcher.lastReceivedHeartbeatTime.Store(time.Now().Add(-heartbeatTimeout * 2).Unix())
	broker.removeInactiveDispatchers()

	// Create a heartbeat for the now-removed (inactive) dispatcher
	heartbeatForInactiveDispatcher := &DispatcherHeartBeatWithServerID{
		serverID: "test-server-1",
		heartbeat: &event.DispatcherHeartbeat{
			Version:         event.DispatcherHeartbeatVersion1,
			ClusterID:       0,
			DispatcherCount: 1,
			DispatcherProgressesLegacy: []event.DispatcherProgressLegacy{
				{
					DispatcherID: dispInfo.GetID(), // Same dispatcher ID but it's removed
					CheckpointTs: 200,
				},
			},
		},
	}

	// Mock the message center to capture the response
	// Handle heartbeat for the removed dispatcher
	// This should generate a response indicating the dispatcher should be removed
	broker.handleDispatcherHeartbeat(heartbeatForInactiveDispatcher)

	// Verify dispatcher is removed
	removedDispatcher := broker.getDispatcher(dispInfo.GetID())
	require.Nil(t, removedDispatcher)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Verify that a response was sent indicating the dispatcher is removed
	select {
	case msg := <-outputCh:
		require.Equal(t, messaging.TypeDispatcherHeartbeatResponse, msg.Type)
		// The response should contain a dispatcher state indicating removal
		require.Len(t, msg.Message, 1)
		response := msg.Message[0].(*event.DispatcherHeartbeatResponse)
		require.NotNil(t, response)
		states := response.DispatcherStates
		require.Len(t, states, 1)
		require.Equal(t, dispInfo.GetID(), states[0].DispatcherID)
		require.Equal(t, event.DSStateRemoved, states[0].State)
	case <-ctx.Done():
		require.Fail(t, "Expected to receive a dispatcher heartbeat response")
	}
}

func TestHandleDispatcherHeartbeatEpochFilter(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()

	dispInfo := newMockDispatcherInfoForTest(t)
	err := broker.addDispatcher(dispInfo)
	require.NoError(t, err)

	dispatcher := broker.getDispatcher(dispInfo.GetID()).Load()
	require.NotNil(t, dispatcher)
	dispatcher.epoch = 3
	dispatcher.checkpointTs.Store(100)
	dispatcher.lastReceivedHeartbeatTime.Store(0)

	staleHeartbeat := &DispatcherHeartBeatWithServerID{
		serverID: "test-server-1",
		heartbeat: &event.DispatcherHeartbeat{
			Version:         event.DispatcherHeartbeatVersion2,
			ClusterID:       0,
			DispatcherCount: 1,
			DispatcherProgresses: []event.DispatcherProgress{{
				Version:      event.DispatcherProgressVersion1,
				DispatcherID: dispInfo.GetID(),
				CheckpointTs: 200,
				Epoch:        2,
			}},
		},
	}
	broker.handleDispatcherHeartbeat(staleHeartbeat)
	require.Equal(t, uint64(100), dispatcher.checkpointTs.Load())
	require.Equal(t, int64(0), dispatcher.lastReceivedHeartbeatTime.Load())

	futureHeartbeat := &DispatcherHeartBeatWithServerID{
		serverID: "test-server-1",
		heartbeat: &event.DispatcherHeartbeat{
			Version:         event.DispatcherHeartbeatVersion2,
			ClusterID:       0,
			DispatcherCount: 1,
			DispatcherProgresses: []event.DispatcherProgress{{
				Version:      event.DispatcherProgressVersion1,
				DispatcherID: dispInfo.GetID(),
				CheckpointTs: 220,
				Epoch:        4,
			}},
		},
	}
	broker.handleDispatcherHeartbeat(futureHeartbeat)
	require.Equal(t, uint64(100), dispatcher.checkpointTs.Load())
	require.Equal(t, int64(0), dispatcher.lastReceivedHeartbeatTime.Load())

	v1Heartbeat := &DispatcherHeartBeatWithServerID{
		serverID: "test-server-1",
		heartbeat: &event.DispatcherHeartbeat{
			Version:         event.DispatcherHeartbeatVersion1,
			ClusterID:       0,
			DispatcherCount: 1,
			DispatcherProgressesLegacy: []event.DispatcherProgressLegacy{{
				DispatcherID: dispInfo.GetID(),
				CheckpointTs: 180,
			}},
		},
	}
	broker.handleDispatcherHeartbeat(v1Heartbeat)
	require.Equal(t, uint64(180), dispatcher.checkpointTs.Load())
	require.Greater(t, dispatcher.lastReceivedHeartbeatTime.Load(), int64(0))

	dispatcher.lastReceivedHeartbeatTime.Store(0)
	currentHeartbeat := &DispatcherHeartBeatWithServerID{
		serverID: "test-server-1",
		heartbeat: &event.DispatcherHeartbeat{
			Version:         event.DispatcherHeartbeatVersion2,
			ClusterID:       0,
			DispatcherCount: 1,
			DispatcherProgresses: []event.DispatcherProgress{{
				Version:      event.DispatcherProgressVersion1,
				DispatcherID: dispInfo.GetID(),
				CheckpointTs: 220,
				Epoch:        3,
			}},
		},
	}
	broker.handleDispatcherHeartbeat(currentHeartbeat)
	require.Equal(t, uint64(220), dispatcher.checkpointTs.Load())
	require.Greater(t, dispatcher.lastReceivedHeartbeatTime.Load(), int64(0))
}

// TestSendHandshakeIfNeedConcurrency tests the concurrent safety of sendHandshakeIfNeed method
func TestSendHandshakeIfNeedConcurrency(t *testing.T) {
	broker, _, _, outputCh := newEventBrokerForTest()
	defer broker.close()

	// Create a mock dispatcher info
	dispInfo := newMockDispatcherInfoForTest(t)
	changefeedStatus := broker.getOrSetChangefeedStatus(dispInfo)

	// Test 1: Sequential calls should only send one handshake
	t.Run("Sequential calls", func(t *testing.T) {
		info := newMockDispatcherInfoForTest(t)
		info.startTs = 100
		disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
		disp.epoch = 1

		// Clear all message channels
		for i := range broker.messageCh {
			for len(broker.messageCh[i]) > 0 {
				<-broker.messageCh[i]
			}
		}

		// Call sendHandshakeIfNeed multiple times sequentially
		broker.sendHandshakeIfNeed(disp)
		broker.sendHandshakeIfNeed(disp)
		broker.sendHandshakeIfNeed(disp)

		// Give a small delay for messages to be processed
		time.Sleep(10 * time.Millisecond)

		// Should only receive one handshake event
		handshakeCount := 0
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
	LOOP:
		for {
			select {
			case e := <-outputCh:
				if e.Type == messaging.TypeHandshakeEvent {
					handshakeCount++
				}
			case <-ctx.Done():
				break LOOP
			}
		}

		require.Equal(t, 1, handshakeCount, "Should only send one handshake event")
		require.True(t, disp.isHandshaked(), "Dispatcher should be marked as handshaked")
	})

	// Test 2: Concurrent calls - this is the critical test
	t.Run("Concurrent calls", func(t *testing.T) {
		// Create a new dispatcher
		info := newMockDispatcherInfoForTest(t)
		info.startTs = 100
		disp := newDispatcherStat(info, 1, 1, nil, changefeedStatus)
		disp.epoch = 1

		// Clear all message channels
		for i := range broker.messageCh {
			for len(broker.messageCh[i]) > 0 {
				<-broker.messageCh[i]
			}
		}

		const numGoroutines = 100
		var wg sync.WaitGroup
		var startBarrier sync.WaitGroup
		startBarrier.Add(1)

		// Launch multiple goroutines to call sendHandshakeIfNeed concurrently
		for i := 0; i < numGoroutines; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// Wait for all goroutines to be ready
				startBarrier.Wait()
				// Call the method
				broker.sendHandshakeIfNeed(disp)
			}()
		}

		// Start all goroutines at the same time
		startBarrier.Done()

		// Wait for all goroutines to complete
		wg.Wait()

		// Give a small delay for messages to be processed
		time.Sleep(10 * time.Millisecond)

		// Count handshake events
		handshakeCount := 0
		ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
		defer cancel()
	LOOP:
		for {
			select {
			case e := <-outputCh:
				if e.Type == messaging.TypeHandshakeEvent {
					handshakeCount++
				}
			case <-ctx.Done():
				break LOOP
			}
		}
		// The handshake should only be sent once, even with concurrent calls
		require.Equal(t, 1, handshakeCount, "Expected exactly 1 handshake event")
		require.True(t, disp.isHandshaked(), "Dispatcher should be marked as handshaked")
	})
}

func TestSendHandshakeUsesStartTs(t *testing.T) {
	broker, _, _, outputCh := newEventBrokerForTest()
	defer broker.close()

	info := newMockDispatcherInfoForTest(t)
	info.startTs = 100
	info.epoch = 1

	initialTableInfo := &common.TableInfo{
		TableName: common.TableName{Schema: "test", Table: "t1", TableID: info.GetTableSpan().GetTableID()},
		UpdateTS:  100,
	}

	changefeedStatus := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, initialTableInfo, changefeedStatus)
	disp.checkpointTs.Store(200)

	broker.sendHandshakeIfNeed(disp)

	select {
	case msg := <-outputCh:
		require.Len(t, msg.Message, 1)
		handshake, ok := msg.Message[0].(*event.HandshakeEvent)
		require.True(t, ok)
		require.Equal(t, uint64(100), handshake.ResolvedTs)
		require.NotNil(t, handshake.TableInfo)
		require.Equal(t, uint64(100), handshake.TableInfo.GetUpdateTS())
	case <-time.After(5 * time.Second):
		require.Fail(t, "expected handshake event")
	}

	require.Equal(t, uint64(100), disp.sentResolvedTs.Load())
	require.Equal(t, uint64(100), disp.loadScanProgress().txnCommitTs)
	require.Equal(t, uint64(0), disp.loadScanProgress().txnStartTs)
}

func TestAddDispatcherFailure(t *testing.T) {
	broker, _, ss, _ := newEventBrokerForTest()
	defer broker.close()

	// Simulate schema store failure
	ss.registerTableError = errors.New("mock error")

	dispInfo := newMockDispatcherInfoForTest(t)
	err := broker.addDispatcher(dispInfo)
	require.Error(t, err)

	_, ok := broker.changefeedMap.Load(dispInfo.GetChangefeedID())
	require.False(t, ok, "changefeedStatus should be removed after failed registration")
}

func TestZeroDispatcherQuotaDoesNotSpendScanTokens(t *testing.T) {
	broker, _, _, _ := newEventBrokerForTest()
	defer broker.close()
	info := newMockDispatcherInfoForTest(t)
	info.startTs = 100
	info.epoch = 1
	status := broker.getOrSetChangefeedStatus(info)
	disp := newDispatcherStat(info, 1, 1, nil, status)
	disp.receivedResolvedTs.Store(102)
	disp.eventStoreCommitTs.Store(101)
	disp.availableMemoryQuota.Store(0)
	shared := atomic.NewUint64(minScanLimitInBytes * 2)
	status.availableMemoryQuota.Store(node.ID(info.GetServerID()), shared)
	broker.scanRateLimiter = rate.NewLimiter(0, minScanLimitInBytes*2)
	needScan, _ := broker.getScanTaskRequest(disp)
	require.True(t, needScan)
	before := broker.scanRateLimiter.Tokens()
	cursor := disp.sentResolvedTs.Load()
	disp.scanState = dispatcherScanQueued
	broker.doScan(context.Background(), disp)
	require.Equal(t, before, broker.scanRateLimiter.Tokens())
	require.Equal(t, uint64(minScanLimitInBytes*2), shared.Load())
	require.Equal(t, cursor, disp.sentResolvedTs.Load(), "unsent DML must not be bypassed by a resolved signal")
}

func TestDispatcherQuotaRecoverySchedulesScan(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state dispatcherScanState
	}{
		{name: "idle", state: dispatcherScanIdle},
		{name: "running", state: dispatcherScanRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			broker, _, _, _ := newEventBrokerForTest()
			defer broker.close()
			info := newMockDispatcherInfoForTest(t)
			info.startTs = 100
			status := broker.getOrSetChangefeedStatus(info)
			disp := newDispatcherStat(info, 1, 1, nil, status)
			disp.availableMemoryQuota.Store(0)
			disp.scanState = tc.state
			ptr := &atomic.Pointer[dispatcherStat]{}
			ptr.Store(disp)
			broker.dispatchers.Store(info.id, ptr)

			control := event.NewCongestionControl()
			control.AddAvailableMemoryWithDispatchers(status.changefeedID.ID(), minScanLimitInBytes,
				map[common.DispatcherID]uint64{info.id: minScanLimitInBytes})
			broker.handleCongestionControl(node.ID(info.GetServerID()), control)
			if tc.state == dispatcherScanRunning {
				require.Equal(t, dispatcherScanRunningPending, disp.scanState)
				broker.finishScan(disp, false, false, 0)
			}
			require.Equal(t, dispatcherScanQueued, disp.scanState)
			require.Equal(t, 1, broker.scanTaskQueues[disp.scanWorkerIndex].len())
		})
	}
}
