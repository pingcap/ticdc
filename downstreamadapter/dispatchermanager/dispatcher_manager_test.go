// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.
package dispatchermanager

import (
	"context"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/downstreamadapter/eventcollector"
	"github.com/pingcap/ticdc/downstreamadapter/sink"
	"github.com/pingcap/ticdc/downstreamadapter/sink/mock"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/schemastore"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/routing"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/utils/threadpool"
	"github.com/stretchr/testify/require"
)

func newDispatcherManagerTestSink(t *testing.T, sinkType common.SinkType) sink.Sink {
	t.Helper()

	ctrl := gomock.NewController(t)
	mockSink := mock.NewMockSink(ctrl)
	mockSink.EXPECT().SinkType().Return(sinkType).AnyTimes()
	mockSink.EXPECT().IsNormal().Return(true).AnyTimes()
	mockSink.EXPECT().AddDMLEvent(gomock.Any()).AnyTimes()
	mockSink.EXPECT().FlushDMLBeforeBlock(gomock.Any()).Return(nil).AnyTimes()
	mockSink.EXPECT().WriteBlockEvent(gomock.Any()).DoAndReturn(func(blockEvent event.BlockEvent) error {
		blockEvent.PostFlush()
		return nil
	}).AnyTimes()
	mockSink.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()
	mockSink.EXPECT().SetTableSchemaStore(gomock.Any()).AnyTimes()
	mockSink.EXPECT().Close().AnyTimes()
	mockSink.EXPECT().Run(gomock.Any()).Return(nil).AnyTimes()
	return mockSink
}

// createTestDispatcher creates a test dispatcher with given parameters
func createTestDispatcher(t *testing.T, manager *DispatcherManager, id common.DispatcherID, tableID int64, startKey, endKey []byte) *dispatcher.EventDispatcher {
	t.Helper()

	span := &heartbeatpb.TableSpan{
		TableID:  tableID,
		StartKey: startKey,
		EndKey:   endKey,
	}
	var redoTs atomic.Uint64
	redoTs.Store(math.MaxUint64)
	require.NotNil(t, manager.sharedInfo)
	d := dispatcher.NewEventDispatcher(
		id,
		span,
		0,
		0,
		dispatcher.NewSchemaIDToDispatchers(),
		false, // skipSyncpointAtStartTs
		false, // skipDMLAsStartTs
		0,     // currentPDTs
		manager.sink,
		manager.sharedInfo,
		false,
		&redoTs,
	)
	d.SetComponentStatus(heartbeatpb.ComponentState_Working)
	return d
}

// createTestManager creates a test DispatcherManager
func createTestManager(t *testing.T) *DispatcherManager {
	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	testSink := newDispatcherManagerTestSink(t, common.BlackHoleSinkType)
	manager := &DispatcherManager{
		changefeedID:            changefeedID,
		dispatcherMap:           newDispatcherMap[*dispatcher.EventDispatcher](),
		heartbeatRequestQueue:   NewHeartbeatRequestQueue(),
		blockStatusRequestQueue: NewBlockStatusRequestQueue(),
		sink:                    testSink,
		schemaIDToDispatchers:   dispatcher.NewSchemaIDToDispatchers(),
		sinkQuota:               util.GetOrZero(config.GetDefaultReplicaConfig().MemoryQuota),
		latestWatermark:         NewWatermark(0),
		latestRedoWatermark:     NewWatermark(0),
		closing:                 atomic.Bool{},
		pdClock:                 pdutil.NewClock4Test(),
		config: &config.ChangefeedConfig{
			BDRMode: true,
		},
		metricEventDispatcherCount: metrics.EventDispatcherGauge.WithLabelValues(changefeedID.Keyspace(), changefeedID.Name(), "eventDispatcher"),
		metricCheckpointTs:         metrics.DispatcherManagerCheckpointTsGauge.WithLabelValues(changefeedID.Keyspace(), changefeedID.Name()),
		metricResolvedTs:           metrics.DispatcherManagerResolvedTsGauge.WithLabelValues(changefeedID.Keyspace(), changefeedID.Name()),
		metricCheckpointTsLag:      metrics.DispatcherManagerCheckpointTsLagGauge.WithLabelValues(changefeedID.Keyspace(), changefeedID.Name()),
		metricResolvedTsLag:        metrics.DispatcherManagerResolvedTsLagGauge.WithLabelValues(changefeedID.Keyspace(), changefeedID.Name()),
		metricBlockStatusesChanLen: metrics.DispatcherManagerBlockStatusesChanLenGauge.WithLabelValues(changefeedID.Keyspace(), changefeedID.Name()),
	}

	// Create shared info for the test manager
	defaultAtomicity := config.DefaultAtomicityLevel()
	manager.sharedInfo = dispatcher.NewSharedInfo(
		manager.changefeedID,
		false,
		"system",
		manager.config.BDRMode,
		manager.config.EnableActiveActive,
		false, // outputRawChangeEvent
		nil,   // integrityConfig
		nil,   // filterConfig
		nil,   // syncPointConfig
		&defaultAtomicity,
		false,
		routing.Router{},
		0,
		0,
		make(chan dispatcher.TableSpanStatusWithSeq, 8192),
		blockStatusBufferSize,
		make(chan error, 1),
	)
	nodeID := node.NewID()
	messageCenter, _, _ := messaging.NewMessageCenterForTest(t)
	appcontext.SetService(appcontext.MessageCenter, messageCenter)
	ec := eventcollector.New(nodeID)
	appcontext.SetService(appcontext.EventCollector, ec)
	return manager
}

func TestCountIgnoreUpdateOnlyColumnsRules(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		filter *config.FilterConfig
		count  int
	}{
		{
			name: "nil filter",
		},
		{
			name: "nil event filter rule",
			filter: &config.FilterConfig{
				EventFilters: []*config.EventFilterRule{nil},
			},
		},
		{
			name: "empty ignore update only columns",
			filter: &config.FilterConfig{
				EventFilters: []*config.EventFilterRule{
					{Matcher: []string{"test.t"}},
				},
			},
		},
		{
			name: "configured rules",
			filter: &config.FilterConfig{
				EventFilters: []*config.EventFilterRule{
					{Matcher: []string{"test.t1"}, IgnoreUpdateOnlyColumns: []string{"version"}},
					{Matcher: []string{"test.t2"}},
					{Matcher: []string{"test.t3"}, IgnoreUpdateOnlyColumns: []string{"updated_at"}},
				},
			},
			count: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.count, countIgnoreUpdateOnlyColumnsRules(tc.filter))
		})
	}
}

type bootstrapSchemaStoreForTest struct{}

func (s *bootstrapSchemaStoreForTest) Name() string { return "bootstrap-schema-store-for-test" }

func (s *bootstrapSchemaStoreForTest) Run(ctx context.Context) error { return nil }

func (s *bootstrapSchemaStoreForTest) Close(ctx context.Context) error { return nil }

func (s *bootstrapSchemaStoreForTest) GetAllPhysicalTables(
	ctx context.Context,
	keyspaceMeta common.KeyspaceMeta,
	snapTs uint64,
	filter filter.Filter,
	txnOrderMatcher *ordering.TxnOrderMatcher,
) ([]event.Table, error) {
	return nil, nil
}

func (s *bootstrapSchemaStoreForTest) RegisterTable(
	ctx context.Context,
	keyspaceMeta common.KeyspaceMeta,
	tableID int64,
	startTs uint64,
) error {
	return nil
}

func (s *bootstrapSchemaStoreForTest) UnregisterTable(
	keyspaceMeta common.KeyspaceMeta,
	tableID int64,
) error {
	return nil
}

func (s *bootstrapSchemaStoreForTest) GetTableInfo(
	ctx context.Context,
	keyspaceMeta common.KeyspaceMeta,
	tableID int64,
	ts uint64,
) (*common.TableInfo, error) {
	return &common.TableInfo{
		TableName: common.TableName{
			Schema:  "test",
			Table:   "t",
			TableID: tableID,
		},
	}, nil
}

func (s *bootstrapSchemaStoreForTest) GetTableDDLEventState(
	keyspaceMeta common.KeyspaceMeta,
	tableID int64,
) (schemastore.DDLEventState, error) {
	return schemastore.DDLEventState{}, nil
}

func (s *bootstrapSchemaStoreForTest) FetchTableDDLEvents(
	keyspaceMeta common.KeyspaceMeta,
	dispatcherID common.DispatcherID,
	tableID int64,
	tableFilter filter.Filter,
	txnOrderMatcher *ordering.TxnOrderMatcher,
	start uint64,
	end uint64,
) ([]event.DDLEvent, error) {
	return nil, nil
}

func (s *bootstrapSchemaStoreForTest) FetchTableTriggerDDLEvents(
	keyspaceMeta common.KeyspaceMeta,
	dispatcherID common.DispatcherID,
	tableFilter filter.Filter,
	txnOrderMatcher *ordering.TxnOrderMatcher,
	start uint64,
	limit int,
) ([]event.DDLEvent, uint64, error) {
	return nil, 0, nil
}

func (s *bootstrapSchemaStoreForTest) RegisterKeyspace(
	ctx context.Context,
	keyspaceMeta common.KeyspaceMeta,
) error {
	return nil
}

func TestCollectComponentStatusWhenChangedWatermarkSeqNoFallback(t *testing.T) {
	manager := createTestManager(t)

	manager.latestWatermark.Set(&heartbeatpb.Watermark{
		CheckpointTs: 1000,
		ResolvedTs:   1000,
		Seq:          100,
	})
	manager.latestRedoWatermark.Set(&heartbeatpb.Watermark{
		CheckpointTs: 1000,
		ResolvedTs:   1000,
		Seq:          200,
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		manager.collectComponentStatusWhenChanged(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	statusesChan := manager.sharedInfo.GetStatusesChan()
	statusesChan <- dispatcher.TableSpanStatusWithSeq{
		TableSpanStatus: &heartbeatpb.TableSpanStatus{
			ID:              common.NewDispatcherID().ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    900,
			Mode:            common.DefaultMode,
		},
		Seq: 10,
	}

	dequeueCtx, cancelDequeue := context.WithTimeout(context.Background(), time.Second)
	req := manager.heartbeatRequestQueue.Dequeue(dequeueCtx)
	cancelDequeue()

	require.NotNil(t, req)
	require.NotNil(t, req.Request)
	require.NotNil(t, req.Request.Watermark)
	require.Equal(t, uint64(100), req.Request.Watermark.Seq)
	require.Equal(t, uint64(1000), req.Request.Watermark.CheckpointTs)

	statusesChan <- dispatcher.TableSpanStatusWithSeq{
		TableSpanStatus: &heartbeatpb.TableSpanStatus{
			ID:              common.NewDispatcherID().ToPB(),
			ComponentStatus: heartbeatpb.ComponentState_Working,
			CheckpointTs:    800,
			Mode:            common.RedoMode,
		},
		Seq: 20,
	}

	dequeueCtx, cancelDequeue = context.WithTimeout(context.Background(), time.Second)
	req = manager.heartbeatRequestQueue.Dequeue(dequeueCtx)
	cancelDequeue()

	require.NotNil(t, req)
	require.NotNil(t, req.Request)
	require.NotNil(t, req.Request.RedoWatermark)
	require.Equal(t, uint64(200), req.Request.RedoWatermark.Seq)
	require.Equal(t, uint64(1000), req.Request.RedoWatermark.CheckpointTs)
}

func TestCollectComponentStatusWhenChangedIncludesNewDispatchers(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := createTestManager(t)
			cached := &manager.latestWatermark
			if common.IsRedoMode(mode) {
				manager.redoEnabled = true
				manager.redoReady.Store(true)
				manager.redoSink = manager.sink
				manager.redoDispatcherMap = newDispatcherMap[*dispatcher.RedoDispatcher]()
				manager.redoSchemaIDToDispatchers = dispatcher.NewSchemaIDToDispatchers()
				cached = &manager.latestRedoWatermark
			}
			cached.Set(&heartbeatpb.Watermark{CheckpointTs: 500, ResolvedTs: 500})

			addDispatcher := func(tableID int64, startTs uint64) (*dispatcher.BasicDispatcher, uint64) {
				id := common.NewDispatcherID()
				span := common.TableIDToComparableSpan(1, tableID)
				if common.IsRedoMode(mode) {
					d := dispatcher.NewRedoDispatcher(id, &span,
						startTs, 0, manager.redoSchemaIDToDispatchers, false, false, 0, 0,
						manager.sink, manager.sharedInfo)
					d.SetComponentStatus(heartbeatpb.ComponentState_Working)
					return d.BasicDispatcher, manager.redoDispatcherMap.Set(id, d)
				}
				d := dispatcher.NewEventDispatcher(id, &span, startTs, 0,
					manager.schemaIDToDispatchers, false, false, 0,
					manager.sink, manager.sharedInfo, false, nil)
				d.SetComponentStatus(heartbeatpb.ComponentState_Working)
				return d.BasicDispatcher, manager.dispatcherMap.Set(id, d)
			}

			// The cached aggregate predates both new dispatchers. The moved table
			// still has an unflushed DML, even though it has received a later resolved ts.
			moved, _ := addDispatcher(1, 100)
			pending := &event.DMLEvent{StartTs: 90, CommitTs: 101}
			require.True(t, moved.AddDMLEventsToSink([]*event.DMLEvent{pending}, func() {}))
			moved.SetStartTs(800)
			preparing, _ := addDispatcher(3, 0)
			preparing.SetComponentStatus(heartbeatpb.ComponentState_Preparing)
			other, seq := addDispatcher(2, 900)

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				manager.collectComponentStatusWhenChanged(ctx)
			}()
			defer func() {
				cancel()
				<-done
			}()

			collect := func() *heartbeatpb.HeartBeatRequest {
				manager.sharedInfo.GetStatusesChan() <- dispatcher.TableSpanStatusWithSeq{
					TableSpanStatus: &heartbeatpb.TableSpanStatus{
						ID: other.GetId().ToPB(), ComponentStatus: heartbeatpb.ComponentState_Working,
						CheckpointTs: other.GetCheckpointTs(), Mode: mode,
					},
					Seq: seq,
				}
				dequeueCtx, cancelDequeue := context.WithTimeout(ctx, time.Second)
				defer cancelDequeue()
				request := manager.heartbeatRequestQueue.Dequeue(dequeueCtx)
				require.NotNil(t, request)
				require.Len(t, request.Request.Statuses, 1)
				return request.Request
			}
			watermark := func(request *heartbeatpb.HeartBeatRequest) *heartbeatpb.Watermark {
				if common.IsRedoMode(mode) {
					return request.RedoWatermark
				}
				return request.Watermark
			}

			got := watermark(collect())
			require.Equal(t, seq, got.Seq)
			require.Equal(t, uint64(100), got.CheckpointTs)
			require.Equal(t, uint64(800), got.ResolvedTs)

			// Once the pending DML is acknowledged, the same generation can advance.
			preparing.SetComponentStatus(heartbeatpb.ComponentState_MergeReady)
			pending.PostFlush()
			got = watermark(collect())
			require.Equal(t, seq, got.Seq)
			require.Equal(t, uint64(800), got.CheckpointTs)

			// A periodic aggregate covering this generation can be reused unchanged,
			// including its last-synced timestamp.
			periodic := watermark(manager.aggregateDispatcherHeartbeats(false))
			got = watermark(collect())
			require.Equal(t, periodic, got)
			if common.IsDefaultMode(mode) {
				require.Equal(t, uint64(101), got.LastSyncedTs)
			}
		})
	}
}

func TestDispatcherRegisteredBeforeReceivingEvents(t *testing.T) {
	for _, mode := range []int64{common.DefaultMode, common.RedoMode} {
		t.Run(common.StringMode(mode), func(t *testing.T) {
			manager := createTestManager(t)
			manager.metricCreateDispatcherDuration = createDispatcherDuration.WithLabelValues("default", "test", "eventDispatcher")
			manager.metricRedoCreateDispatcherDuration = createDispatcherDuration.WithLabelValues("default", "test", "redoDispatcher")
			manager.metricRedoEventDispatcherCount = eventDispatcherGauge.WithLabelValues("default", "test", "redoDispatcher")
			manager.redoSink = manager.sink
			manager.redoQuota = manager.sinkQuota
			manager.redoDispatcherMap = newDispatcherMap[*dispatcher.RedoDispatcher]()
			manager.redoSchemaIDToDispatchers = dispatcher.NewSchemaIDToDispatchers()
			manager.sink.(*mock.MockSink).EXPECT().BatchCount().Return(0).AnyTimes()
			manager.sink.(*mock.MockSink).EXPECT().BatchBytes().Return(0).AnyTimes()
			manager.latestWatermark.Set(&heartbeatpb.Watermark{CheckpointTs: 500, ResolvedTs: 500})
			manager.latestRedoWatermark.Set(&heartbeatpb.Watermark{CheckpointTs: 500, ResolvedTs: 500})

			var target dispatcher.Dispatcher
			var statusSeq, checkpoint uint64
			registered := false
			const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/beforeRegisterDispatcher"
			require.NoError(t, failpoint.EnableCall(point, func(d dispatcher.Dispatcher) {
				target = d
				resolved := event.NewResolvedEvent(100, d.GetId(), 0)
				d.HandleEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(nil, resolved)}, func() {})
				status := <-manager.sharedInfo.GetStatusesChan()
				statusSeq = status.Seq
				if common.IsRedoMode(mode) {
					_, registered = manager.redoDispatcherMap.Get(d.GetId())
					checkpoint = getStatusWatermark(&manager.latestRedoWatermark, manager.redoDispatcherMap, status.Seq).CheckpointTs
				} else {
					_, registered = manager.dispatcherMap.Get(d.GetId())
					checkpoint = getStatusWatermark(&manager.latestWatermark, manager.dispatcherMap, status.Seq).CheckpointTs
				}
			}))
			t.Cleanup(func() {
				require.NoError(t, failpoint.Disable(point))
				if manager.heartBeatTask != nil {
					manager.heartBeatTask.Cancel()
				}
				if target != nil {
					appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector).RemoveDispatcher(target)
					target.Remove()
				}
			})
			id := common.NewDispatcherID()
			span := common.TableIDToComparableSpan(1, 1)
			infos := map[common.DispatcherID]dispatcherCreateInfo{
				id: {ID: id, TableSpan: &span, StartTs: 100},
			}
			if common.IsRedoMode(mode) {
				require.NoError(t, manager.newRedoDispatchers(infos, false))
			} else {
				require.NoError(t, manager.newEventDispatchers(infos, false))
			}
			if target == nil {
				t.Skip("requires failpoint instrumentation")
			}
			require.Equal(t, uint64(100), checkpoint, "registered=%t, status seq=%d", registered, statusSeq)
			require.True(t, registered, "dispatcher must join checkpoint calculation before it can report Working")
			require.Positive(t, statusSeq)
		})
	}
}

func TestCollectBlockStatusRequestSplitsOversizedMessages(t *testing.T) {
	manager := createTestManager(t)

	for i := range maxBlockStatusesPerRequest + 2 {
		manager.sharedInfo.OfferBlockStatus(newWaitingBlockStatus(common.DefaultMode, uint64(i+1)))
	}
	for i := range maxBlockStatusesPerRequest + 1 {
		manager.sharedInfo.OfferBlockStatus(newWaitingBlockStatus(common.RedoMode, uint64(i+10000)))
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		manager.collectBlockStatusRequest(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	dequeueRequest := func() *BlockStatusRequestWithTargetID {
		t.Helper()
		dequeueCtx, cancelDequeue := context.WithTimeout(context.Background(), time.Second)
		defer cancelDequeue()
		req := manager.blockStatusRequestQueue.Dequeue(dequeueCtx)
		require.NotNil(t, req)
		require.NotNil(t, req.Request)
		return req
	}

	defaultFirst := dequeueRequest()
	defaultSecond := dequeueRequest()
	redoFirst := dequeueRequest()
	redoSecond := dequeueRequest()

	require.Equal(t, common.DefaultMode, defaultFirst.Request.Mode)
	require.Len(t, defaultFirst.Request.BlockStatuses, maxBlockStatusesPerRequest)
	require.Equal(t, uint64(1), defaultFirst.Request.BlockStatuses[0].State.BlockTs)
	require.Equal(t, uint64(maxBlockStatusesPerRequest), defaultFirst.Request.BlockStatuses[maxBlockStatusesPerRequest-1].State.BlockTs)

	require.Equal(t, common.DefaultMode, defaultSecond.Request.Mode)
	require.Len(t, defaultSecond.Request.BlockStatuses, 2)
	require.Equal(t, uint64(maxBlockStatusesPerRequest+1), defaultSecond.Request.BlockStatuses[0].State.BlockTs)
	require.Equal(t, uint64(maxBlockStatusesPerRequest+2), defaultSecond.Request.BlockStatuses[1].State.BlockTs)

	require.Equal(t, common.RedoMode, redoFirst.Request.Mode)
	require.Len(t, redoFirst.Request.BlockStatuses, maxBlockStatusesPerRequest)
	require.Equal(t, uint64(10000), redoFirst.Request.BlockStatuses[0].State.BlockTs)
	require.Equal(t, uint64(10000+maxBlockStatusesPerRequest-1), redoFirst.Request.BlockStatuses[maxBlockStatusesPerRequest-1].State.BlockTs)

	require.Equal(t, common.RedoMode, redoSecond.Request.Mode)
	require.Len(t, redoSecond.Request.BlockStatuses, 1)
	require.Equal(t, uint64(10000+maxBlockStatusesPerRequest), redoSecond.Request.BlockStatuses[0].State.BlockTs)

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	require.Nil(t, manager.blockStatusRequestQueue.Dequeue(shortCtx))
}

func TestCollectBlockStatusRequestKeepsLateArrivalInSameBatch(t *testing.T) {
	manager := createTestManager(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		manager.collectBlockStatusRequest(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		<-done
	}()

	manager.sharedInfo.OfferBlockStatus(newWaitingBlockStatus(common.DefaultMode, 1))
	require.Eventually(t, func() bool {
		return manager.sharedInfo.BlockStatusLen() == 0
	}, time.Second, time.Millisecond)
	manager.sharedInfo.OfferBlockStatus(newWaitingBlockStatus(common.DefaultMode, 2))

	dequeueCtx, cancelDequeue := context.WithTimeout(context.Background(), time.Second)
	defer cancelDequeue()
	req := manager.blockStatusRequestQueue.Dequeue(dequeueCtx)
	require.NotNil(t, req)
	require.NotNil(t, req.Request)
	require.Equal(t, common.DefaultMode, req.Request.Mode)
	require.Len(t, req.Request.BlockStatuses, 2)
	require.Equal(t, uint64(1), req.Request.BlockStatuses[0].State.BlockTs)
	require.Equal(t, uint64(2), req.Request.BlockStatuses[1].State.BlockTs)

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer shortCancel()
	require.Nil(t, manager.blockStatusRequestQueue.Dequeue(shortCtx))
}

func newWaitingBlockStatus(mode int64, blockTs uint64) *heartbeatpb.TableSpanBlockStatus {
	return &heartbeatpb.TableSpanBlockStatus{
		ID: common.NewDispatcherID().ToPB(),
		State: &heartbeatpb.State{
			IsBlocked: true,
			BlockTs:   blockTs,
			Stage:     heartbeatpb.BlockStage_WAITING,
		},
		Mode: mode,
	}
}

func TestMergeDispatcherNormal(t *testing.T) {
	manager := createTestManager(t)

	// Create two adjacent dispatchers
	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("m"),
		[]byte("z"),
	)

	// Add dispatchers to manager
	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)

	// Execute merge
	mergedID := common.NewDispatcherID()
	manager.mergeEventDispatcher([]common.DispatcherID{dispatcher1.GetId(), dispatcher2.GetId()}, mergedID)

	// Verify merged state
	mergedDispatcher, exists := manager.dispatcherMap.Get(mergedID)
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_Preparing, mergedDispatcher.GetComponentStatus())
	require.Equal(t, []byte("a"), mergedDispatcher.GetTableSpan().StartKey)
	require.Equal(t, []byte("z"), mergedDispatcher.GetTableSpan().EndKey)
}

func TestMergeDispatcherInvalidIDs(t *testing.T) {
	manager := createTestManager(t)

	// Test case with only one dispatcherID
	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("z"),
	)
	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)

	mergedID := common.NewDispatcherID()
	manager.mergeEventDispatcher([]common.DispatcherID{dispatcher1.GetId()}, mergedID)

	// Verify no new dispatcher is created
	_, exists := manager.dispatcherMap.Get(mergedID)
	require.False(t, exists)
}

func TestTryCloseRemovedRequestAfterClosedReturnsImmediatelyAndTriggersCleanup(t *testing.T) {
	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	manager := &DispatcherManager{
		changefeedID: changefeedID,
		sink:         newDispatcherManagerTestSink(t, common.BlackHoleSinkType),
	}
	manager.closed.Store(true)

	// Preserve the historical close contract: once the manager is already closed,
	// late remove requests should not delay TryClose success.
	closed := manager.TryClose(true)
	require.True(t, closed)
	require.True(t, manager.removeChangefeedRequested.Load())
	require.Eventually(t, func() bool {
		return manager.removeChangefeedCleaned.Load()
	}, time.Second, 10*time.Millisecond)
	require.True(t, manager.TryClose(true))
}

func TestLocalFenceCancelsWritePathWithoutWaitingForCleanup(t *testing.T) {
	manager := createTestManager(t)
	require.False(t, manager.IsClosingOrClosed())
	ctx, cancel := context.WithCancel(context.Background())
	manager.ctx = ctx
	manager.cancel = cancel

	manager.wg.Add(1)
	done := make(chan struct{})
	go func() {
		manager.LocalFence()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		require.FailNow(t, "local fence should not wait for dispatcher manager cleanup")
	}
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.True(t, manager.IsClosingOrClosed())
	require.False(t, manager.TryClose(false))

	manager.wg.Done()
	require.Eventually(t, func() bool {
		return manager.TryClose(false)
	}, time.Second, 10*time.Millisecond)
	require.True(t, manager.IsClosingOrClosed())
}

func TestLocalFenceDoesNotWaitForBootstrapWriteBlockEvent(t *testing.T) {
	manager := createTestManager(t)
	appcontext.SetService(appcontext.SchemaStore, &bootstrapSchemaStoreForTest{})
	heartbeatCollector := &HeartBeatCollector{}
	heartbeatCollector.isClosed.Store(true)
	appcontext.SetService(appcontext.HeartbeatCollector, heartbeatCollector)

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	writeStarted := make(chan struct{})
	releaseWrite := make(chan struct{})
	mockSink := mock.NewMockSink(ctrl)
	mockSink.EXPECT().SinkType().Return(common.KafkaSinkType).AnyTimes()
	mockSink.EXPECT().IsNormal().Return(true).AnyTimes()
	mockSink.EXPECT().SetTableSchemaStore(gomock.Any()).AnyTimes()
	mockSink.EXPECT().Close().AnyTimes()
	mockSink.EXPECT().WriteBlockEvent(gomock.Any()).DoAndReturn(func(blockEvent event.BlockEvent) error {
		close(writeStarted)
		<-releaseWrite
		blockEvent.PostFlush()
		return nil
	}).Times(1)
	manager.sink = mockSink

	dispatcherID := common.NewDispatcherID()
	var redoTs atomic.Uint64
	redoTs.Store(math.MaxUint64)
	tableTriggerDispatcher := dispatcher.NewEventDispatcher(
		dispatcherID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID),
		1,
		0,
		manager.schemaIDToDispatchers,
		false,
		false,
		0,
		manager.sink,
		manager.sharedInfo,
		false,
		&redoTs,
	)
	tableTriggerDispatcher.BootstrapState = dispatcher.BootstrapNotStarted
	manager.SetTableTriggerEventDispatcher(tableTriggerDispatcher)
	manager.dispatcherMap.Set(dispatcherID, tableTriggerDispatcher)

	initErrCh := make(chan error, 1)
	go func() {
		initErrCh <- manager.InitalizeTableTriggerEventDispatcher([]*heartbeatpb.SchemaInfo{
			{
				SchemaID:   1,
				SchemaName: "test",
				Tables: []*heartbeatpb.TableInfo{
					{TableID: 11, TableName: "t"},
				},
			},
		})
	}()

	select {
	case <-writeStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "bootstrap should reach WriteBlockEvent")
	}

	fenceDone := make(chan struct{})
	go func() {
		manager.LocalFence()
		close(fenceDone)
	}()
	select {
	case <-fenceDone:
	case <-time.After(100 * time.Millisecond):
		require.FailNow(t, "local fence should not wait for blocked bootstrap WriteBlockEvent")
	}

	close(releaseWrite)
	select {
	case err := <-initErrCh:
		require.True(t, IsWritePathClosedError(err))
	case <-time.After(time.Second):
		require.FailNow(t, "bootstrap initialization should return after write unblocks")
	}
	require.False(t, appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector).HasDispatcher(dispatcherID))
}

func TestNewDispatcherManagerReturnsFenceErrorWhenInitializingRegistrationRejected(t *testing.T) {
	appcontext.SetService(appcontext.DefaultPDClock, pdutil.NewClock4Test())

	replicaConfig := config.GetDefaultReplicaConfig()
	cfConfig := &config.ChangefeedConfig{
		SinkURI:     "blackhole://",
		SinkConfig:  replicaConfig.Sink,
		Filter:      replicaConfig.Filter,
		MemoryQuota: util.GetOrZero(replicaConfig.MemoryQuota),
		TimeZone:    "system",
		Consistent:  replicaConfig.Consistent,
	}
	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	var hookCalled atomic.Bool
	var initializingManager *DispatcherManager

	manager, err := NewDispatcherManager(
		common.DefaultKeyspaceID,
		changefeedID,
		cfConfig,
		nil,
		nil,
		1,
		node.ID("maintainer"),
		1,
		true,
		func(manager *DispatcherManager) bool {
			hookCalled.Store(true)
			initializingManager = manager
			return false
		},
	)

	require.Nil(t, manager)
	require.True(t, hookCalled.Load())
	require.NotNil(t, initializingManager)
	require.True(t, IsWritePathClosedError(err))
	require.True(t, initializingManager.writePathClosed.Load())
	require.Eventually(t, func() bool {
		return initializingManager.TryClose(false)
	}, time.Second, 10*time.Millisecond)
}

func TestCheckpointTsMessageHandlerSkipsWriteAfterLocalFence(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockSink := mock.NewMockSink(ctrl)
	mockSink.EXPECT().SinkType().Return(common.MysqlSinkType).AnyTimes()
	mockSink.EXPECT().Close().AnyTimes()
	mockSink.EXPECT().AddCheckpointTs(gomock.Any()).Times(0)

	manager := createTestManager(t)
	manager.sink = mockSink
	manager.SetTableTriggerEventDispatcher(&dispatcher.EventDispatcher{})
	heartbeatCollector := &HeartBeatCollector{}
	heartbeatCollector.isClosed.Store(true)
	appcontext.SetService(appcontext.HeartbeatCollector, heartbeatCollector)

	handlerStarted := make(chan struct{})
	proceed := make(chan struct{})
	handlerDone := make(chan struct{})
	go func() {
		close(handlerStarted)
		<-proceed
		handler := &CheckpointTsMessageHandler{}
		handler.Handle(manager, NewCheckpointTsMessage(&heartbeatpb.CheckpointTsMessage{
			ChangefeedID: manager.changefeedID.ToPB(),
			CheckpointTs: 100,
		}))
		close(handlerDone)
	}()

	select {
	case <-handlerStarted:
	case <-time.After(time.Second):
		require.FailNow(t, "handler goroutine should start")
	}
	manager.LocalFence()
	close(proceed)
	select {
	case <-handlerDone:
	case <-time.After(time.Second):
		require.FailNow(t, "handler should return without writing checkpoint ts")
	}
}

func TestLocalFenceWithRedoEnabledBeforeRedoSinkInitialized(t *testing.T) {
	manager := createTestManager(t)
	manager.redoEnabled = true
	manager.redoSink = nil

	require.NotPanics(t, func() {
		manager.LocalFence()
	})
	require.Eventually(t, func() bool {
		return manager.TryClose(false)
	}, time.Second, 10*time.Millisecond)
}

func TestNewTableTriggerDispatchersReturnFenceErrorWhenWritePathClosed(t *testing.T) {
	manager := createTestManager(t)
	manager.writePathClosed.Store(true)

	dispatcherID := common.NewDispatcherID()
	require.NotPanics(t, func() {
		err := manager.NewTableTriggerEventDispatcher(dispatcherID.ToPB(), 1, false)
		require.True(t, IsWritePathClosedError(err))
	})
	require.Nil(t, manager.GetTableTriggerEventDispatcher())

	redoDispatcherID := common.NewDispatcherID()
	require.NotPanics(t, func() {
		err := manager.NewTableTriggerRedoDispatcher(redoDispatcherID.ToPB(), 1, false)
		require.True(t, IsWritePathClosedError(err))
	})
	require.Nil(t, manager.GetTableTriggerRedoDispatcher())
}

func TestInitializeTableTriggerEventDispatcherReturnsFenceErrorWhenWritePathClosed(t *testing.T) {
	manager := createTestManager(t)
	dispatcherID := common.NewDispatcherID()
	var redoTs atomic.Uint64
	redoTs.Store(math.MaxUint64)
	tableTriggerDispatcher := dispatcher.NewEventDispatcher(
		dispatcherID,
		common.KeyspaceDDLSpan(common.DefaultKeyspaceID),
		1,
		0,
		manager.schemaIDToDispatchers,
		false,
		false,
		0,
		manager.sink,
		manager.sharedInfo,
		false,
		&redoTs,
	)
	manager.SetTableTriggerEventDispatcher(tableTriggerDispatcher)
	manager.dispatcherMap.Set(dispatcherID, tableTriggerDispatcher)
	manager.writePathClosed.Store(true)

	err := manager.InitalizeTableTriggerEventDispatcher(nil)
	require.True(t, IsWritePathClosedError(err))

	err = manager.InitalizeTableTriggerRedoDispatcher(nil)
	require.True(t, IsWritePathClosedError(err))

	eventCollector := appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector)
	require.False(t, eventCollector.HasDispatcher(dispatcherID))
}

func TestFencedCreateRetainsOperator(t *testing.T) {
	manager := createTestManager(t)
	manager.meta.maintainerID = "maintainer"
	manager.writePathClosed.Store(true)
	dispatcherID := common.NewDispatcherID()
	createReq := NewSchedulerDispatcherRequest(node.ID("maintainer"), &heartbeatpb.ScheduleDispatcherRequest{
		ChangefeedID: manager.changefeedID.ToPB(),
		Config: &heartbeatpb.DispatcherConfig{
			DispatcherID: dispatcherID.ToPB(),
			Span: &heartbeatpb.TableSpan{
				TableID: 1,
			},
			StartTs: 1,
			Mode:    common.DefaultMode,
		},
		ScheduleAction: heartbeatpb.ScheduleAction_Create,
		OperatorType:   heartbeatpb.OperatorType_O_Add,
	})
	(&SchedulerDispatcherRequestHandler{}).Handle(manager, createReq)

	// Failed creation must retain the request for the next maintainer's bootstrap.
	_, dispatcherExists := manager.dispatcherMap.Get(dispatcherID)
	require.False(t, dispatcherExists)
	operator, operatorExists := manager.currentOperatorMap.Load(dispatcherID)
	require.True(t, operatorExists)
	require.Equal(t, createReq, operator)
}

func TestMergeDispatcherExistingID(t *testing.T) {
	manager := createTestManager(t)

	// Create an existing dispatcher
	existingDispatcher := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("z"),
	)
	manager.dispatcherMap.Set(existingDispatcher.GetId(), existingDispatcher)

	// Try to merge using existing ID
	manager.mergeEventDispatcher([]common.DispatcherID{existingDispatcher.GetId()}, existingDispatcher.GetId())

	// Verify state remains unchanged
	dispatcher, exists := manager.dispatcherMap.Get(existingDispatcher.GetId())
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_Working, dispatcher.GetComponentStatus())
}

func TestMergeDispatcherNonExistent(t *testing.T) {
	manager := createTestManager(t)

	// Use non-existent dispatcherID
	nonExistentID := common.NewDispatcherID()
	mergedID := common.NewDispatcherID()
	manager.mergeEventDispatcher([]common.DispatcherID{nonExistentID}, mergedID)

	// Verify no new dispatcher is created
	_, exists := manager.dispatcherMap.Get(mergedID)
	require.False(t, exists)
}

func TestMergeDispatcherNotWorking(t *testing.T) {
	manager := createTestManager(t)

	// Create a dispatcher not in working state
	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("z"),
	)
	dispatcher1.SetComponentStatus(heartbeatpb.ComponentState_Stopped)
	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)

	mergedID := common.NewDispatcherID()
	manager.mergeEventDispatcher([]common.DispatcherID{dispatcher1.GetId()}, mergedID)

	// Verify no new dispatcher is created
	_, exists := manager.dispatcherMap.Get(mergedID)
	require.False(t, exists)
}

func TestMergeDispatcherNonAdjacent(t *testing.T) {
	manager := createTestManager(t)

	// Create two non-adjacent dispatchers
	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("n"), // Note: this is not adjacent to dispatcher1's EndKey
		[]byte("z"),
	)

	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)

	mergedID := common.NewDispatcherID()
	manager.mergeEventDispatcher([]common.DispatcherID{dispatcher1.GetId(), dispatcher2.GetId()}, mergedID)

	// Verify no new dispatcher is created
	_, exists := manager.dispatcherMap.Get(mergedID)
	require.False(t, exists)
}

func TestMergeDispatcherThreeDispatchers(t *testing.T) {
	manager := createTestManager(t)

	// Create three adjacent dispatchers
	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("m"),
		[]byte("t"),
	)
	dispatcher3 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("t"),
		[]byte("z"),
	)

	// Add dispatchers to manager
	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)
	manager.dispatcherMap.Set(dispatcher3.GetId(), dispatcher3)

	// Execute merge
	mergedID := common.NewDispatcherID()
	manager.mergeEventDispatcher([]common.DispatcherID{
		dispatcher1.GetId(),
		dispatcher2.GetId(),
		dispatcher3.GetId(),
	}, mergedID)

	// Verify merged state
	mergedDispatcher, exists := manager.dispatcherMap.Get(mergedID)
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_Preparing, mergedDispatcher.GetComponentStatus())
	require.Equal(t, []byte("a"), mergedDispatcher.GetTableSpan().StartKey)
	require.Equal(t, []byte("z"), mergedDispatcher.GetTableSpan().EndKey)

	// Verify original dispatchers are in waiting merge state
	dispatcher1After, exists := manager.dispatcherMap.Get(dispatcher1.GetId())
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_WaitingMerge, dispatcher1After.GetComponentStatus())

	dispatcher2After, exists := manager.dispatcherMap.Get(dispatcher2.GetId())
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_WaitingMerge, dispatcher2After.GetComponentStatus())

	dispatcher3After, exists := manager.dispatcherMap.Get(dispatcher3.GetId())
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_WaitingMerge, dispatcher3After.GetComponentStatus())
}

func TestDoMerge(t *testing.T) {
	manager := createTestManager(t)

	// Create two adjacent dispatchers
	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("m"),
		[]byte("z"),
	)

	// Add resolved event to dispatcher1 to update the checkpointTs
	resolvedEvent1 := event.NewResolvedEvent(300, dispatcher1.GetId(), 0)
	dispatcher1.HandleEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(nil, resolvedEvent1)}, func() {})

	// Add resolved event to dispatcher2 to update the checkpointTs
	resolvedEvent2 := event.NewResolvedEvent(200, dispatcher2.GetId(), 0)
	dispatcher2.HandleEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(nil, resolvedEvent2)}, func() {})

	// Add dispatchers to manager
	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)
	other := createTestDispatcher(t, manager, common.NewDispatcherID(), 2, []byte("a"), []byte("z"))
	other.SetStartTs(500)
	manager.dispatcherMap.Set(other.GetId(), other)

	mergedID := common.NewDispatcherID()
	task := manager.mergeEventDispatcher([]common.DispatcherID{
		dispatcher1.GetId(),
		dispatcher2.GetId(),
	}, mergedID)
	// Activate the merged dispatcher and clean its sources while a status scan
	// has already skipped it. Depending on Range order, this scan can miss both
	// sources too, so it must retain a generation older than the Working status.
	mergedDuringScan := false
	const point = "github.com/pingcap/ticdc/downstreamadapter/dispatchermanager/afterSkipMergeDispatcher"
	require.NoError(t, failpoint.EnableCall(point, func(d dispatcher.Dispatcher) {
		if d.GetId() != mergedID {
			return
		}
		doMerge(task, manager.dispatcherMap)
		manager.aggregateDispatcherHeartbeats(false)
		mergedDuringScan = true
	}))
	t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
	inFlightWatermark := getStatusWatermark(&manager.latestWatermark, manager.dispatcherMap, manager.dispatcherMap.GetSeq())
	if !mergedDuringScan {
		// Keep the merge assertions useful without failpoint instrumentation too.
		doMerge(task, manager.dispatcherMap)
	}

	// Verify merged dispatcher state
	mergedDispatcherAfter, exists := manager.dispatcherMap.Get(mergedID)
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_Initializing, mergedDispatcherAfter.GetComponentStatus())
	// Verify startTs is set to the minimum checkpointTs
	require.Equal(t, uint64(200), mergedDispatcherAfter.GetStartTs())

	// Verify original dispatchers are removed
	manager.aggregateDispatcherHeartbeats(false) // use heartbeat collector to remove merged dispatchers
	_, exists = manager.dispatcherMap.Get(dispatcher1.GetId())
	require.False(t, exists)
	_, exists = manager.dispatcherMap.Get(dispatcher2.GetId())
	require.False(t, exists)

	t.Cleanup(mergedDispatcherAfter.Remove)
	resolved := event.NewResolvedEvent(200, mergedID, 0)
	mergedDispatcherAfter.HandleEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(nil, resolved)}, func() {})
	status := <-manager.sharedInfo.GetStatusesChan()
	watermark := getStatusWatermark(&manager.latestWatermark, manager.dispatcherMap, status.Seq)
	require.Equal(t, uint64(200), watermark.CheckpointTs)
	require.Greater(t, status.Seq, inFlightWatermark.Seq, "activation must invalidate scans that excluded the merged dispatcher")
}

// TestDoMergeKeepsMergeJournalUntilSourcesAreCleaned covers maintainer failover between merged
// dispatcher commit and source dispatcher cleanup. The test tracks a merge request, runs doMerge,
// verifies the journal is still reported while sources are being removed, then marks the merged
// dispatcher Working and expects heartbeat cleanup to drop the finished journal.
func TestDoMergeKeepsMergeJournalUntilSourcesAreCleaned(t *testing.T) {
	manager := createTestManager(t)

	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("m"),
		[]byte("z"),
	)

	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)

	mergedID := common.NewDispatcherID()
	mergeReq := &heartbeatpb.MergeDispatcherRequest{
		ChangefeedID:       manager.changefeedID.ToPB(),
		DispatcherIDs:      []*heartbeatpb.DispatcherID{dispatcher1.GetId().ToPB(), dispatcher2.GetId().ToPB()},
		MergedDispatcherID: mergedID.ToPB(),
		Mode:               common.DefaultMode,
	}
	manager.TrackMergeOperator(mergeReq)
	task := manager.mergeEventDispatcher([]common.DispatcherID{
		dispatcher1.GetId(),
		dispatcher2.GetId(),
	}, mergedID)
	require.NotNil(t, task)

	doMerge(task, task.manager.dispatcherMap)
	require.Len(t, manager.GetMergeOperators(), 1)

	manager.aggregateDispatcherHeartbeats(false)
	require.Len(t, manager.GetMergeOperators(), 1)
	_, exists := manager.dispatcherMap.Get(dispatcher1.GetId())
	require.False(t, exists)
	_, exists = manager.dispatcherMap.Get(dispatcher2.GetId())
	require.False(t, exists)

	mergedDispatcher, exists := manager.dispatcherMap.Get(mergedID)
	require.True(t, exists)
	mergedDispatcher.SetComponentStatus(heartbeatpb.ComponentState_Working)
	manager.aggregateDispatcherHeartbeats(false)
	require.Empty(t, manager.GetMergeOperators())
}

func TestMergeDispatcherRequestRecvDoesNotTrackStaleMaintainerEpoch(t *testing.T) {
	// Scenario: an old maintainer sends a delayed merge request after dispatcher manager
	// ownership has moved to a newer epoch.
	// Steps: receive the request through HeartBeatCollector and verify the journal is not
	// updated before the dynamic stream handler applies its epoch fence.
	manager := createTestManager(t)
	require.True(t, manager.TryUpdateMaintainer("current-maintainer", 2))

	collector := &HeartBeatCollector{
		mergeDispatcherRequestDynamicStream: newMergeDispatcherRequestDynamicStream(),
	}
	defer collector.mergeDispatcherRequestDynamicStream.Close()
	require.NoError(t, collector.mergeDispatcherRequestDynamicStream.AddPath(manager.changefeedID.Id, manager))

	mergeReq := &heartbeatpb.MergeDispatcherRequest{
		ChangefeedID: manager.changefeedID.ToPB(),
		DispatcherIDs: []*heartbeatpb.DispatcherID{
			common.NewDispatcherID().ToPB(),
			common.NewDispatcherID().ToPB(),
		},
		MergedDispatcherID: common.NewDispatcherID().ToPB(),
		Mode:               common.DefaultMode,
		MaintainerEpoch:    1,
	}
	msg := messaging.NewSingleTargetMessage(
		"receiver",
		messaging.HeartbeatCollectorTopic,
		mergeReq,
	)
	msg.From = "old-maintainer"

	require.NoError(t, collector.RecvMessages(context.Background(), msg))
	require.Empty(t, manager.GetMergeOperators())
}

// TestTrackMergeOperatorClonesRequest verifies that the merge journal owns its request data.
// It mutates the original request and one returned snapshot, then confirms later reads retain
// the tracked epoch and nested dispatcher IDs.
func TestTrackMergeOperatorClonesRequest(t *testing.T) {
	manager := createTestManager(t)
	sourceDispatcherID := common.NewDispatcherID()
	mergeReq := &heartbeatpb.MergeDispatcherRequest{
		ChangefeedID: manager.changefeedID.ToPB(),
		DispatcherIDs: []*heartbeatpb.DispatcherID{
			sourceDispatcherID.ToPB(),
			common.NewDispatcherID().ToPB(),
		},
		MergedDispatcherID: common.NewDispatcherID().ToPB(),
		Mode:               common.DefaultMode,
		MaintainerEpoch:    7,
	}

	manager.TrackMergeOperator(mergeReq)
	mergeReq.MaintainerEpoch = 8
	mergeReq.DispatcherIDs[0].Low ^= 1

	operators := manager.GetMergeOperators()
	require.Len(t, operators, 1)
	require.Equal(t, uint64(7), operators[0].MaintainerEpoch)
	require.Equal(t, sourceDispatcherID.ToPB(), operators[0].DispatcherIDs[0])

	operators[0].MaintainerEpoch = 9
	operators[0].DispatcherIDs[0].Low ^= 1
	operators = manager.GetMergeOperators()
	require.Len(t, operators, 1)
	require.Equal(t, uint64(7), operators[0].MaintainerEpoch)
	require.Equal(t, sourceDispatcherID.ToPB(), operators[0].DispatcherIDs[0])
}

// TestTrackMergeOperatorRejectsZeroMergedDispatcherID covers a malformed merge request.
// The test tracks a request with an all-zero merged ID and verifies it cannot occupy the shared
// zero-value map key or appear in later bootstrap responses.
func TestTrackMergeOperatorRejectsZeroMergedDispatcherID(t *testing.T) {
	manager := createTestManager(t)
	manager.TrackMergeOperator(&heartbeatpb.MergeDispatcherRequest{
		ChangefeedID:       manager.changefeedID.ToPB(),
		DispatcherIDs:      []*heartbeatpb.DispatcherID{common.NewDispatcherID().ToPB(), common.NewDispatcherID().ToPB()},
		MergedDispatcherID: (&common.DispatcherID{}).ToPB(),
		Mode:               common.DefaultMode,
	})
	require.Empty(t, manager.GetMergeOperators())
}

func TestDoMergeWithThreeDispatchers(t *testing.T) {
	manager := createTestManager(t)

	// Create three adjacent dispatchers
	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("m"),
		[]byte("t"),
	)
	dispatcher3 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("t"),
		[]byte("z"),
	)

	// Add resolved event to dispatcher1 to update the checkpointTs
	resolvedEvent1 := event.NewResolvedEvent(300, dispatcher1.GetId(), 0)
	dispatcher1.HandleEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(nil, resolvedEvent1)}, func() {})

	// Add resolved event to dispatcher2 to update the checkpointTs
	resolvedEvent2 := event.NewResolvedEvent(100, dispatcher2.GetId(), 0)
	dispatcher2.HandleEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(nil, resolvedEvent2)}, func() {})

	// Add resolved event to dispatcher3 to update the checkpointTs
	resolvedEvent3 := event.NewResolvedEvent(200, dispatcher3.GetId(), 0)
	dispatcher3.HandleEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(nil, resolvedEvent3)}, func() {})

	// Add dispatchers to manager
	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)
	manager.dispatcherMap.Set(dispatcher3.GetId(), dispatcher3)

	// merge dispatcher
	mergedID := common.NewDispatcherID()
	task := manager.mergeEventDispatcher([]common.DispatcherID{
		dispatcher1.GetId(),
		dispatcher2.GetId(),
		dispatcher3.GetId(),
	}, mergedID)

	// Execute DoMerge
	doMerge(task, task.manager.dispatcherMap)

	// Verify merged dispatcher state
	mergedDispatcherAfter, exists := manager.dispatcherMap.Get(mergedID)
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_Initializing, mergedDispatcherAfter.GetComponentStatus())
	// Verify startTs is set to the minimum checkpointTs
	require.Equal(t, uint64(100), mergedDispatcherAfter.GetStartTs())

	// Verify original dispatchers are removed
	manager.aggregateDispatcherHeartbeats(false) // use heartbeat collector to remove merged dispatchers
	_, exists = manager.dispatcherMap.Get(dispatcher1.GetId())
	require.False(t, exists)
	_, exists = manager.dispatcherMap.Get(dispatcher2.GetId())
	require.False(t, exists)
	_, exists = manager.dispatcherMap.Get(dispatcher3.GetId())
	require.False(t, exists)
}

func TestDoMergeAbortWhenSourceDispatcherMissing(t *testing.T) {
	manager := createTestManager(t)

	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("m"),
		[]byte("z"),
	)

	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)

	mergedID := common.NewDispatcherID()
	task := manager.mergeEventDispatcher([]common.DispatcherID{
		dispatcher1.GetId(),
		dispatcher2.GetId(),
	}, mergedID)
	require.NotNil(t, task)

	manager.dispatcherMap.Delete(dispatcher1.GetId())

	require.NotPanics(t, func() {
		doMerge(task, task.manager.dispatcherMap)
	})

	mergedDispatcher, exists := manager.dispatcherMap.Get(mergedID)
	require.True(t, exists)
	require.True(t, mergedDispatcher.GetTryRemoving())

	dispatcher2After, exists := manager.dispatcherMap.Get(dispatcher2.GetId())
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_Working, dispatcher2After.GetComponentStatus())
}

func TestDoMergeAbortWhenSourceDispatcherRemoving(t *testing.T) {
	manager := createTestManager(t)

	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("m"),
		[]byte("z"),
	)

	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)

	mergedID := common.NewDispatcherID()
	task := manager.mergeEventDispatcher([]common.DispatcherID{
		dispatcher1.GetId(),
		dispatcher2.GetId(),
	}, mergedID)
	require.NotNil(t, task)

	dispatcher1.SetTryRemoving()

	require.NotPanics(t, func() {
		doMerge(task, task.manager.dispatcherMap)
	})

	mergedDispatcher, exists := manager.dispatcherMap.Get(mergedID)
	require.True(t, exists)
	require.True(t, mergedDispatcher.GetTryRemoving())

	dispatcher2After, exists := manager.dispatcherMap.Get(dispatcher2.GetId())
	require.True(t, exists)
	require.Equal(t, heartbeatpb.ComponentState_Working, dispatcher2After.GetComponentStatus())
}

func TestAbortMergeRestoresSourceDispatchersRegistration(t *testing.T) {
	manager := createTestManager(t)
	ec := appcontext.GetService[*eventcollector.EventCollector](appcontext.EventCollector)

	dispatcher1 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("m"),
	)
	dispatcher2 := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("m"),
		[]byte("z"),
	)

	manager.dispatcherMap.Set(dispatcher1.GetId(), dispatcher1)
	manager.dispatcherMap.Set(dispatcher2.GetId(), dispatcher2)

	ec.AddDispatcher(dispatcher1, manager.sinkQuota)
	ec.AddDispatcher(dispatcher2, manager.sinkQuota)
	require.True(t, ec.HasDispatcher(dispatcher1.GetId()))
	require.True(t, ec.HasDispatcher(dispatcher2.GetId()))

	dispatcher1.SetComponentStatus(heartbeatpb.ComponentState_WaitingMerge)
	dispatcher2.SetComponentStatus(heartbeatpb.ComponentState_WaitingMerge)
	ec.RemoveDispatcher(dispatcher1)
	ec.RemoveDispatcher(dispatcher2)
	require.False(t, ec.HasDispatcher(dispatcher1.GetId()))
	require.False(t, ec.HasDispatcher(dispatcher2.GetId()))

	mergedDispatcher := createTestDispatcher(t, manager,
		common.NewDispatcherID(),
		1,
		[]byte("a"),
		[]byte("z"),
	)
	manager.dispatcherMap.Set(mergedDispatcher.GetId(), mergedDispatcher)

	taskScheduler := threadpool.NewThreadPoolDefault()
	defer taskScheduler.Stop()
	taskHandle := taskScheduler.SubmitFunc(func() time.Time { return time.Time{} }, time.Now())

	task := &MergeCheckTask{
		taskHandle:       taskHandle,
		manager:          manager,
		mergedDispatcher: mergedDispatcher,
		dispatcherIDs: []common.DispatcherID{
			dispatcher1.GetId(),
			dispatcher2.GetId(),
		},
	}

	abortMerge(task, manager.dispatcherMap, manager.sink.SinkType(), "test_abort")

	require.Equal(t, heartbeatpb.ComponentState_Working, dispatcher1.GetComponentStatus())
	require.Equal(t, heartbeatpb.ComponentState_Working, dispatcher2.GetComponentStatus())
	require.True(t, ec.HasDispatcher(dispatcher1.GetId()))
	require.True(t, ec.HasDispatcher(dispatcher2.GetId()))
}
