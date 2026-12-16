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

package coordinator

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/coordinator/changefeed"
	mock_changefeed "github.com/pingcap/ticdc/coordinator/changefeed/mock"
	"github.com/pingcap/ticdc/coordinator/gccleaner"
	"github.com/pingcap/ticdc/coordinator/operator"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/eventservice"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	pkgscheduler "github.com/pingcap/ticdc/pkg/scheduler"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/pingcap/ticdc/utils/threadpool"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"go.uber.org/atomic"
)

func newTestCoordinatorWithGCManager(
	t *testing.T,
	backend *mock_changefeed.MockBackend,
	gcManager gc.Manager,
) (*coordinator, *changefeed.ChangefeedDB) {
	t.Helper()

	mc := messaging.NewMockMessageCenter()
	nodeManager := watcher.NewNodeManager(nil, nil)
	appcontext.SetService(appcontext.MessageCenter, mc)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)

	self := node.NewInfo("node1", "")
	nodeManager.GetAliveNodes()[self.ID] = self

	changefeedDB := changefeed.NewChangefeedDB(1)
	controller := &Controller{
		backend:      backend,
		changefeedDB: changefeedDB,
		operatorController: operator.NewOperatorController(
			self,
			changefeedDB,
			backend,
			nil,
			10,
		),
		initialized: atomic.NewBool(true),
		nodeManager: nodeManager,
	}

	co := &coordinator{
		controller: controller,
		backend:    backend,
		gcManager:  gcManager,
		pdClock:    pdutil.NewClock4Test(),

		gcCleaner:   gccleaner.New(nil),
		gcCleanupCh: make(chan gcCleanupRequest, 1),
	}
	return co, changefeedDB
}

func TestCreateChangefeedDoesNotUpdateGCSafepoint(t *testing.T) {
	for _, state := range []config.FeedState{config.StateNormal, config.StateStopped} {
		t.Run(string(state), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := mock_changefeed.NewMockBackend(ctrl)
			gcManager := gc.NewMockManager(ctrl)

			co, changefeedDB := newTestCoordinatorWithGCManager(t, backend, gcManager)

			cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
			info := &config.ChangeFeedInfo{
				ChangefeedID: cfID,
				StartTs:      100,
				State:        state,
				Config:       config.GetDefaultReplicaConfig(),
				SinkURI:      "kafka://127.0.0.1:9092",
				KeyspaceID:   1,
			}

			backend.EXPECT().CreateChangefeed(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, saved *config.ChangeFeedInfo) error {
					require.Equal(t, state, saved.State)
					require.Equal(t, uint64(100), saved.StartTs)
					return nil
				}).Times(1)

			if kerneltype.IsClassic() {
				gcManager.EXPECT().
					TryUpdateServiceGCSafepoint(gomock.Any(), gomock.Any()).
					Times(0)
			} else {
				gcManager.EXPECT().
					TryUpdateKeyspaceGCBarrier(gomock.Any(), gomock.Any(), gomock.Any()).
					Times(0)
			}

			require.NoError(t, co.CreateChangefeed(context.Background(), info, "test-create"))
			if state == config.StateStopped {
				require.Equal(t, 0, changefeedDB.GetAbsentSize())
				require.Equal(t, 1, changefeedDB.GetStoppedSize())
			} else {
				require.Equal(t, 1, changefeedDB.GetAbsentSize())
				require.Equal(t, 0, changefeedDB.GetStoppedSize())
			}
			require.Equal(t, state, changefeedDB.GetByID(cfID).GetInfo().State)
			require.Equal(t, info.StartTs, changefeedDB.GetByID(cfID).GetStatus().CheckpointTs)
			require.Equal(t, info.StartTs, changefeedDB.CalculateGlobalGCSafepoint())
			require.Equal(t, info.StartTs, changefeedDB.CalculateKeyspaceGCBarrier()[common.KeyspaceMeta{ID: 1, Name: cfID.Keyspace()}])
			require.Equal(t, 1, co.gcCleaner.PendingLen())
			if state == config.StateStopped {
				cf := changefeedDB.GetByID(cfID)
				expectResumeChangefeed(t, backend, cfID, cf, info.StartTs)
				require.NoError(t, co.ResumeChangefeed(context.Background(), cfID, info.StartTs, false, "test-resume"))
				require.Equal(t, config.StateNormal, cf.GetInfo().State)
				require.Equal(t, info.StartTs, cf.GetStatus().CheckpointTs)
				require.Equal(t, 0, changefeedDB.GetStoppedSize())
				require.Equal(t, 1, changefeedDB.GetAbsentSize())
			}
		})
	}
}

func TestResumeChangefeedQueuesGCCleanup(t *testing.T) {
	const checkpointTs uint64 = 100
	for _, test := range []struct {
		name                  string
		resumeCheckpointTs    uint64
		overwriteCheckpointTs bool
	}{
		{name: "ordinary resume", resumeCheckpointTs: checkpointTs},
		{name: "overwrite resume", resumeCheckpointTs: checkpointTs + 10, overwriteCheckpointTs: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := mock_changefeed.NewMockBackend(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
			id := common.NewChangeFeedIDWithName("resume", common.DefaultKeyspaceName)
			info := &config.ChangeFeedInfo{
				ChangefeedID: id,
				KeyspaceID:   1,
				State:        config.StateFailed,
				Error:        &config.RunningError{Code: string(errors.ErrTableRouteConflict.ID())},
				Config:       config.GetDefaultReplicaConfig(),
				SinkURI:      "mysql://127.0.0.1:3306",
			}
			cf := changefeed.NewChangefeed(id, info, checkpointTs, false)
			db.AddStoppedChangefeed(cf)
			expectResumeChangefeed(t, backend, id, cf, test.resumeCheckpointTs)
			require.NoError(t, co.ResumeChangefeed(context.Background(), id, test.resumeCheckpointTs, test.overwriteCheckpointTs, "test-resume"))
			require.Equal(t, 1, co.gcCleaner.PendingLen())
		})
	}
}

func TestUpdateGCSafepointCallsGCManagerUpdate(t *testing.T) {
	for _, state := range []config.FeedState{config.StateNormal, config.StateStopped} {
		t.Run(string(state), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := mock_changefeed.NewMockBackend(ctrl)
			gcManager := gc.NewMockManager(ctrl)

			co, changefeedDB := newTestCoordinatorWithGCManager(t, backend, gcManager)

			cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
			info := &config.ChangeFeedInfo{
				ChangefeedID: cfID,
				StartTs:      100,
				State:        state,
				Config:       config.GetDefaultReplicaConfig(),
				SinkURI:      "kafka://127.0.0.1:9092",
				KeyspaceID:   1,
			}

			if kerneltype.IsClassic() {
				gcManager.EXPECT().
					TryUpdateServiceGCSafepoint(gomock.Any(), info.StartTs-1).
					Return(true, nil).Times(1)
			} else {
				gcManager.EXPECT().
					TryUpdateKeyspaceGCBarrier(gomock.Any(), common.KeyspaceMeta{ID: info.KeyspaceID, Name: cfID.Keyspace()}, info.StartTs-1).
					Return(true, nil).Times(1)
			}
			gcManager.EXPECT().
				CheckStaleCheckpointTs(info.KeyspaceID, cfID, info.StartTs).
				Return(nil).Times(1)

			cf := changefeed.NewChangefeed(cfID, info, info.StartTs, true)
			if state == config.StateStopped {
				changefeedDB.AddStoppedChangefeed(cf)
			} else {
				changefeedDB.AddAbsentChangefeed(cf)
			}

			require.NoError(t, co.updateGCSafepoint(context.Background()))

			cf = changefeedDB.GetByID(cfID)
			require.NotNil(t, cf)
			require.Equal(t, state, cf.GetInfo().State)
			require.Nil(t, cf.GetInfo().Error)
		})
	}
}

func TestUpdateGCSafepointChecksFailedChangefeedGCTTL(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	gcManager := gc.NewMockManager(ctrl)

	co, changefeedDB := newTestCoordinatorWithGCManager(t, backend, gcManager)

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	checkpointTs := common.Ts(100)
	info := &config.ChangeFeedInfo{
		ChangefeedID: cfID,
		State:        config.StateFailed,
		Error: &config.RunningError{
			Code: string(errors.ErrTableRouteConflict.ID()),
		},
		Config:     config.GetDefaultReplicaConfig(),
		SinkURI:    "kafka://127.0.0.1:9092",
		KeyspaceID: 1,
	}
	changefeedDB.AddStoppedChangefeed(changefeed.NewChangefeed(cfID, info, checkpointTs, false))

	if kerneltype.IsClassic() {
		gcManager.EXPECT().
			TryUpdateServiceGCSafepoint(gomock.Any(), checkpointTs-1).
			Return(true, nil).Times(1)
	} else {
		gcManager.EXPECT().
			TryUpdateKeyspaceGCBarrier(gomock.Any(), common.KeyspaceMeta{ID: info.KeyspaceID, Name: cfID.Keyspace()}, checkpointTs-1).
			Return(true, nil).Times(1)
	}
	ttlErr := errors.ErrGCTTLExceeded.GenWithStackByArgs(checkpointTs, cfID)
	gcManager.EXPECT().
		CheckStaleCheckpointTs(info.KeyspaceID, cfID, checkpointTs).
		Return(ttlErr).Times(1)

	require.NoError(t, co.updateGCSafepoint(context.Background()))

	change := co.pendingGCFailures[cfID]
	require.NotNil(t, change)
	require.Equal(t, config.StateFailed, change.state)
	require.Equal(t, ChangeState, change.changeType)
	require.Equal(t, string(errors.ErrGCTTLExceeded.ID()), change.err.Code)
}

func TestGCFailuresWithFullChangefeedChannel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := mock_changefeed.NewMockBackend(ctrl)
		manager := gc.NewMockManager(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, backend, manager)
		co.gcTickInterval = time.Minute
		co.changefeedChangeCh = make(chan []*changefeedChange, 1)
		newFeed := func(name string, state config.FeedState) *changefeed.Changefeed {
			id := common.NewChangeFeedIDWithName(name, common.DefaultKeyspaceName)
			return changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: 1, State: state,
				Config: config.GetDefaultReplicaConfig(), SinkURI: "mysql://127.0.0.1:3306",
			}, 100, false)
		}
		healthy := newFeed("healthy", config.StateNormal)
		db.AddAbsentChangefeed(healthy)
		healthy.UpdateStatus(&heartbeatpb.MaintainerStatus{CheckpointTs: 200})
		co.changefeedChangeCh <- []*changefeedChange{newChangefeedChange(healthy, config.StateNormal, ChangeTs, nil)}
		backend.EXPECT().UpdateChangefeedCheckpointTs(gomock.Any(), map[common.ChangeFeedID]uint64{healthy.ID: 200}).Return(nil)
		manager.EXPECT().CheckStaleCheckpointTs(uint32(1), healthy.ID, uint64(100)).Return(nil).Times(2)
		manager.EXPECT().CheckStaleCheckpointTs(uint32(1), healthy.ID, uint64(200)).Return(nil)

		const count = 32
		expired := make([]*changefeed.Changefeed, count)
		for i := range expired {
			cf := newFeed(fmt.Sprintf("expired-%d", i), config.StateStopped)
			db.AddStoppedChangefeed(cf)
			expired[i] = cf
			manager.EXPECT().CheckStaleCheckpointTs(uint32(1), cf.ID, uint64(100)).
				Return(errors.ErrGCTTLExceeded.GenWithStackByArgs(100, cf.ID)).Times(2)
		}
		backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(100), config.ProgressStopping).Return(nil).Times(count)

		// A repeated refresh must neither wait for channel space nor duplicate failures.
		start := time.Now()
		for range 2 {
			co.checkStaleCheckpoints(map[uint32]keyspaceGCRefresh{1: {}})
		}
		require.Len(t, co.pendingGCFailures, count)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- co.run(ctx) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Zero(t, time.Since(start))
		require.EqualValues(t, 200, healthy.GetLastSavedCheckPointTs())
		for _, cf := range expired {
			require.Equal(t, config.StateFailed, cf.GetInfo().State)
		}
	})
}

func TestQueuedGCFailureRequiresCurrentCheckpointAndEpoch(t *testing.T) {
	for _, tc := range []struct {
		name     string
		resumeTs uint64
	}{
		{name: "overwrite resume", resumeTs: 300},
		{name: "ordinary resume", resumeTs: 100},
		{name: "checkpoint advanced"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := mock_changefeed.NewMockBackend(ctrl)
			manager := gc.NewMockManager(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, backend, manager)
			id := common.NewChangeFeedIDWithName("stale", common.DefaultKeyspaceName)
			info := &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: 1, Epoch: 1, State: config.StateStopped,
				Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://",
			}
			if tc.resumeTs == 0 {
				info.State = config.StateNormal
			}
			cf := changefeed.NewChangefeed(id, info, 100, false)
			if tc.resumeTs == 0 {
				db.AddAbsentChangefeed(cf)
			} else {
				db.AddStoppedChangefeed(cf)
			}
			manager.EXPECT().CheckStaleCheckpointTs(info.KeyspaceID, id, uint64(100)).
				Return(errors.ErrGCTTLExceeded.GenWithStackByArgs(100, id))
			co.checkStaleCheckpointTs(cf)
			require.NotNil(t, co.pendingGCFailures[id])
			if tc.resumeTs == 0 {
				cf.SetLastSavedCheckPointTs(200)
			} else {
				expectResumeChangefeed(t, backend, id, cf, tc.resumeTs)
				require.NoError(t, co.ResumeChangefeed(t.Context(), id, tc.resumeTs, tc.resumeTs != 100, "resume"))
			}
			// No backend state update or stop operator should follow the old failure.
			require.NoError(t, co.handleStateChange(t.Context(), co.pendingGCFailures[id]))
			require.Equal(t, config.StateNormal, cf.GetInfo().State)
			require.True(t, db.KeyspaceNeedsGCProtection(info.KeyspaceID))
			require.Nil(t, co.controller.operatorController.GetOperator(id))
		})
	}
}

func TestQueuedHeartbeatIgnoredAfterResume(t *testing.T) {
	for _, tc := range []struct {
		name          string
		reportedEpoch uint64
		resumeTs      uint64
	}{
		{name: "ordinary", reportedEpoch: 1, resumeTs: 200},
		{name: "overwrite with legacy heartbeat", resumeTs: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := mock_changefeed.NewMockBackend(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
			id := common.NewChangeFeedIDWithName("feed", "ks")
			info := &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: 1, Epoch: 1, State: config.StateNormal,
				TargetTs: 200, Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://",
			}
			cf := changefeed.NewChangefeed(id, info, 100, false)
			db.AddReplicatingMaintainer(cf, "node1")
			heartbeat := co.controller.handleSingleMaintainerStatus("node1", &heartbeatpb.MaintainerStatus{
				CheckpointTs: 200, MaintainerEpoch: tc.reportedEpoch,
			}, id)
			require.NotNil(t, heartbeat)
			require.Equal(t, ChangeStateAndTs, heartbeat.changeType)
			require.Equal(t, config.StateFinished, heartbeat.state)
			require.Equal(t, info.Epoch, heartbeat.heartbeatEpoch)

			// Pause and resume the same object before the queued heartbeat is consumed.
			paused, err := info.Clone()
			require.NoError(t, err)
			paused.State = config.StateStopped
			cf.SetInfo(paused)
			db.StopByChangefeedID(id, false)
			expectResumeChangefeed(t, backend, id, cf, tc.resumeTs)
			require.NoError(t, co.ResumeChangefeed(t.Context(), id, tc.resumeTs, tc.resumeTs != 200, "resume"))
			resumed := cf.GetInfo()
			require.NotEqual(t, info.Epoch, resumed.Epoch)
			require.NoError(t, co.saveCheckpointTs(t.Context(), []*changefeedChange{heartbeat}))
			require.NoError(t, co.handleStateChange(t.Context(), heartbeat))
			require.Same(t, resumed, cf.GetInfo())
			require.Equal(t, config.StateNormal, cf.GetInfo().State)
			require.Equal(t, tc.resumeTs, cf.GetLastSavedCheckPointTs())
			require.True(t, db.KeyspaceNeedsGCProtection(info.KeyspaceID))
			require.Nil(t, co.controller.operatorController.GetOperator(id))
		})
	}
}

func TestGCFailureWithRecoveryHeartbeat(t *testing.T) {
	for _, first := range []string{"failure", "heartbeat"} {
		t.Run(first, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := mock_changefeed.NewMockBackend(ctrl)
			manager := gc.NewMockManager(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, backend, manager)
			id := common.NewChangeFeedIDWithName("recover", "ks")
			cf := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: 1, State: config.StateWarning,
				Config: config.GetDefaultReplicaConfig(), SinkURI: "mysql://127.0.0.1:3306",
			}, 100, false)
			db.AddReplicatingMaintainer(cf, "node1")
			manager.EXPECT().CheckStaleCheckpointTs(uint32(1), id, uint64(100)).
				Return(errors.ErrGCTTLExceeded.GenWithStackByArgs(100, id))
			co.checkStaleCheckpointTs(cf)
			failure := co.pendingGCFailures[id]
			heartbeat := co.controller.updateChangefeedStatus(cf, id, &heartbeatpb.MaintainerStatus{CheckpointTs: 200})
			require.Equal(t, ChangeStateAndTs, heartbeat.changeType)
			require.Equal(t, config.StateNormal, heartbeat.state)
			backend.EXPECT().UpdateChangefeedCheckpointTs(gomock.Any(), map[common.ChangeFeedID]uint64{id: 200}).Return(nil)
			manager.EXPECT().CheckStaleCheckpointTs(uint32(1), id, uint64(200)).Return(nil)
			backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(200), config.ProgressNone).Return(nil)
			if first == "failure" {
				require.NoError(t, co.handleStateChange(t.Context(), failure))
			}
			require.NoError(t, co.saveCheckpointTs(t.Context(), []*changefeedChange{heartbeat}))
			require.NoError(t, co.handleStateChange(t.Context(), heartbeat))
			if first == "heartbeat" {
				require.NoError(t, co.handleStateChange(t.Context(), failure))
			}
			require.Equal(t, config.StateNormal, cf.GetInfo().State)
			require.EqualValues(t, 200, cf.GetLastSavedCheckPointTs())
			require.Equal(t, 1, db.GetReplicatingSize())
			require.Zero(t, db.GetStoppedSize())
			require.Nil(t, co.controller.operatorController.GetOperator(id))
		})
	}
}

func TestGCFailureFencesQueuedHeartbeat(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, backend, manager)
	id := common.NewChangeFeedIDWithName("lost", "ks")
	cf := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, KeyspaceID: 1, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
	}, 100, false)
	db.AddReplicatingMaintainer(cf, "node1")
	heartbeat := co.controller.updateChangefeedStatus(cf, id, &heartbeatpb.MaintainerStatus{CheckpointTs: 100, BootstrapDone: true})
	require.Equal(t, ChangeStateAndTs, heartbeat.changeType)
	manager.EXPECT().CheckStaleCheckpointTs(uint32(1), id, uint64(100)).
		Return(errors.ErrSnapshotLostByGC.GenWithStackByArgs(100, 200))
	co.checkStaleCheckpointTs(cf)
	backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(100), config.ProgressStopping).Return(nil)
	require.NoError(t, co.handleStateChange(t.Context(), co.pendingGCFailures[id]))
	require.NoError(t, co.handleStateChange(t.Context(), heartbeat))
	require.Equal(t, config.StateFailed, cf.GetInfo().State)
	require.Equal(t, 1, db.GetStoppedSize())
	require.Zero(t, db.GetReplicatingSize())
}

func TestGCDeletionDoesNotBlockCreateOrCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := mock_changefeed.NewMockBackend(ctrl)
		manager := gc.NewMockManager(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, backend, manager)
		co.gcTickInterval = time.Minute
		co.lastTickTime = time.Now()
		co.changefeedChangeCh = make(chan []*changefeedChange, 1)
		meta := common.KeyspaceMeta{ID: 1, Name: "ks"}
		started := make(chan struct{})
		block := func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		if kerneltype.IsClassic() {
			manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(block)
		} else {
			co.removedGCKeyspaces = map[common.KeyspaceMeta]struct{}{meta: {}}
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), meta).
				DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta) error { return block(ctx) })
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- co.run(ctx) }()
		defer func() {
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
		}()
		synctest.Wait()
		time.Sleep(co.gcTickInterval)
		synctest.Wait()
		select {
		case <-started:
		default:
			t.Fatal("deletion did not start")
		}
		require.True(t, co.controller.apiLock.TryLock(), "PD deletion held the global API lock")
		co.controller.apiLock.Unlock()
		start := time.Now()
		id := common.NewChangeFeedIDWithName("new", meta.Name)
		info := &config.ChangeFeedInfo{
			ChangefeedID: id, KeyspaceID: meta.ID, State: config.StateNormal, StartTs: 100,
			Config: config.GetDefaultReplicaConfig(), SinkURI: "mysql://127.0.0.1:3306",
		}
		backend.EXPECT().CreateChangefeed(gomock.Any(), info).Return(nil)
		require.NoError(t, co.CreateChangefeed(ctx, info, "new-protection"))
		cf := db.GetByID(id)
		backend.EXPECT().UpdateChangefeedCheckpointTs(gomock.Any(), map[common.ChangeFeedID]uint64{id: 200}).Return(nil)
		manager.EXPECT().CheckStaleCheckpointTs(meta.ID, id, uint64(200)).Return(nil)
		co.changefeedChangeCh <- []*changefeedChange{co.controller.updateChangefeedStatus(cf, id, &heartbeatpb.MaintainerStatus{CheckpointTs: 200})}
		synctest.Wait()
		require.EqualValues(t, 200, cf.GetLastSavedCheckPointTs())
		require.Zero(t, time.Since(start))
		require.Equal(t, 1, co.gcCleaner.PendingLen())
	})
}

func TestUpdateGCSafepointDeletesServiceSafepointWhenNoChangefeed(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}

	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	gcManager := gc.NewMockManager(ctrl)

	co, _ := newTestCoordinatorWithGCManager(t, backend, gcManager)

	gcManager.EXPECT().
		TryDeleteServiceGCSafepoint(gomock.Any()).
		Return(nil).
		Times(1)
	gcManager.EXPECT().
		TryUpdateServiceGCSafepoint(gomock.Any(), gomock.Any()).
		Times(0)

	require.NoError(t, co.updateGCSafepoint(context.Background()))
}

func TestGCUpdateWaitsForBootstrap(t *testing.T) {
	ctrl := gomock.NewController(t)
	co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), gc.NewMockManager(ctrl))
	co.controller.initialized.Store(false)
	ctx := context.Background()
	require.NoError(t, co.updateGCSafepoint(ctx))

	// Loading only one feed must also leave the previous owner's GC protection in place.
	id := common.NewChangeFeedIDWithName("partially-loaded", common.DefaultKeyspaceName)
	db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, KeyspaceID: 1, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
	}, 200, false))
	require.NoError(t, co.updateGCSafepoint(ctx))
}

func TestClassicGCRefreshWaitsForDeletion(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	ctrl := gomock.NewController(t)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	deleteStarted := make(chan struct{})
	releaseDelete := make(chan struct{})
	manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
		close(deleteStarted)
		select {
		case <-releaseDelete:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	refreshStarted := make(chan struct{})
	manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), uint64(199)).DoAndReturn(func(context.Context, uint64) (bool, error) {
		close(refreshStarted)
		return true, nil
	})
	deleted := make(chan error, 1)
	go func() { deleted <- co.deleteGlobalGCSafepointIfUnused(ctx) }()
	select {
	case <-deleteStarted:
	case <-ctx.Done():
		t.Fatal("deletion did not reach PD")
	}

	id := common.NewChangeFeedIDWithName("new", common.DefaultKeyspaceName)
	db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
	}, 200, false))
	refreshed := make(chan error, 1)
	go func() {
		_, err := co.updateGlobalGcSafepoint(ctx)
		refreshed <- err
	}()
	select {
	case <-refreshStarted:
		t.Fatal("refresh reached PD before the previous deletion completed")
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseDelete)
	require.NoError(t, <-deleted)
	require.NoError(t, <-refreshed)
}

func TestClassicRemoveNonLastChangefeedDoesNotWaitForGCRefresh(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := mock_changefeed.NewMockBackend(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
		id := common.NewChangeFeedIDWithName("remove", common.DefaultKeyspaceName)
		remaining := common.NewChangeFeedIDWithName("remaining", common.DefaultKeyspaceName)
		for _, cfID := range []common.ChangeFeedID{id, remaining} {
			db.AddReplicatingMaintainer(changefeed.NewChangefeed(cfID, &config.ChangeFeedInfo{
				ChangefeedID: cfID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
			}, 100, false), "node1")
		}
		backend.EXPECT().SetChangefeedProgress(gomock.Any(), id, config.ProgressRemoving).Return(nil)

		// Simulate a refresh blocked in PD for the entire removal.
		co.gcMu.Lock()
		defer co.gcMu.Unlock()
		removed := make(chan error, 1)
		go func() {
			_, err := co.RemoveChangefeed(t.Context(), id)
			removed <- err
		}()
		synctest.Wait()
		op := co.controller.operatorController.GetOperator(id)
		require.NotNil(t, op)
		op.OnTaskRemoved()
		time.Sleep(stopChangefeedWaitInterval)
		synctest.Wait()
		select {
		case err := <-removed:
			require.NoError(t, err)
		default:
			t.Fatal("removal waited for GC refresh while another changefeed still needs protection")
		}
	})
}

func TestClassicRemoveLastChangefeedDuringGCRefresh(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	for _, tc := range []struct {
		name     string
		timeout  bool
		recreate bool
	}{
		{name: "wait for cleanup"},
		{name: "cleanup after timeout", timeout: true},
		{name: "recheck after create", recreate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				backend := mock_changefeed.NewMockBackend(ctrl)
				manager := gc.NewMockManager(ctrl)
				co, db := newTestCoordinatorWithGCManager(t, backend, manager)
				add := func(name string) common.ChangeFeedID {
					id := common.NewChangeFeedIDWithName(name, common.DefaultKeyspaceName)
					db.AddReplicatingMaintainer(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
						ChangefeedID: id, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
					}, 100, false), "node1")
					return id
				}
				id := add("remove")
				backend.EXPECT().SetChangefeedProgress(gomock.Any(), id, config.ProgressRemoving).Return(nil)
				release := make(chan struct{})
				manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), uint64(99)).
					DoAndReturn(func(context.Context, uint64) (bool, error) {
						<-release
						return true, nil
					})
				deleted := false
				if !tc.recreate {
					manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
						deleted = true
						return ctx.Err()
					})
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				ticks := make(chan time.Time)
				go co.runGC(ctx, ticks, nil)
				ticks <- time.Now()
				synctest.Wait()
				removed := make(chan error, 1)
				go func() {
					_, err := co.RemoveChangefeed(ctx, id)
					removed <- err
				}()
				synctest.Wait()
				op := co.controller.operatorController.GetOperator(id)
				require.NotNil(t, op)
				op.OnTaskRemoved()
				time.Sleep(stopChangefeedWaitInterval)
				synctest.Wait()
				require.Empty(t, removed)
				if tc.timeout {
					time.Sleep(gcBarrierCleanupTimeout)
					synctest.Wait()
					require.Len(t, removed, 1)
				}
				if tc.recreate {
					add("replacement")
				}
				close(release)
				synctest.Wait()
				require.NoError(t, <-removed)
				require.Equal(t, !tc.recreate, deleted)
			})
		})
	}
}

func TestClassicPeriodicGCDeletionTimesOutAndRetries(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		manager := gc.NewMockManager(ctrl)
		co, _ := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
		gomock.InOrder(
			manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.Equal(t, gcBarrierCleanupTimeout, time.Until(deadline))
				<-ctx.Done()
				return ctx.Err()
			}),
			manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).Return(nil),
		)

		ctx := context.Background()
		require.ErrorIs(t, co.updateGCSafepoint(ctx), context.DeadlineExceeded)
		require.True(t, co.controller.apiLock.TryLock(), "timed out cleanup still holds the API lock")
		co.controller.apiLock.Unlock()
		require.NoError(t, co.updateGCSafepoint(ctx))
	})
}

func TestNextGenFailoverCleansRemovingKeyspaces(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, backend, manager)
	appcontext.SetService(appcontext.SchemaStore, eventservice.NewMockSchemaStore())
	c := co.controller
	c.initialized.Store(false)
	c.selfNode = node.NewInfo("node1", "")
	c.pdClock = co.pdClock
	c.messageCenter = appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	c.scheduler = pkgscheduler.NewController(map[string]pkgscheduler.Scheduler{pkgscheduler.BasicScheduler: noopScheduler{}})
	c.taskScheduler = threadpool.NewThreadPool(1)
	t.Cleanup(c.taskScheduler.Stop)
	t.Cleanup(changefeed.ResetOwnerChangefeedMetrics)

	empty := common.KeyspaceMeta{ID: 1, Name: "empty"}
	shared := common.KeyspaceMeta{ID: 2, Name: "shared"}
	feeds := make(map[common.ChangeFeedID]*changefeed.ChangefeedMetaWrapper)
	add := func(meta common.KeyspaceMeta, name string, progress config.Progress) common.ChangeFeedID {
		id := common.NewChangeFeedIDWithName(name, meta.Name)
		info := &config.ChangeFeedInfo{
			ChangefeedID: id, KeyspaceID: meta.ID, State: config.StateStopped,
			Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://", Epoch: 2,
		}
		feeds[id] = &changefeed.ChangefeedMetaWrapper{
			Info: info, Status: &config.ChangeFeedStatus{CheckpointTs: 100, Progress: progress},
		}
		return id
	}
	last := add(empty, "last", config.ProgressRemoving)
	removed := add(shared, "removed", config.ProgressRemoving)
	paused := add(shared, "paused", config.ProgressNone)
	backend.EXPECT().GetAllChangefeeds(gomock.Any()).Return(feeds, nil)
	c.finishBootstrap(t.Context(), nil)
	require.Nil(t, db.GetByID(last))
	require.Nil(t, db.GetByID(removed))
	require.NotNil(t, db.GetByID(paused))

	// No RemoveChangefeed call on the new coordinator can enqueue these keys.
	manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), empty).Return(nil)
	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), shared, uint64(99)).Return(true, nil)
	manager.EXPECT().CheckStaleCheckpointTs(shared.ID, paused, uint64(100)).Return(nil)
	require.NoError(t, co.updateGCSafepoint(t.Context()))
	require.NotContains(t, co.knownKeyspaceGCBarriers, empty)
	require.Contains(t, co.knownKeyspaceGCBarriers, shared)
}

func TestNextGenPartialGCFailureStillChecksPausedFeeds(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := mock_changefeed.NewMockBackend(ctrl)
		manager := gc.NewMockManager(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, backend, manager)
		co.gcTickInterval = time.Second
		co.lastTickTime = time.Now()
		// Both failures must be processed even though the heartbeat channel
		// cannot buffer either of them.
		co.changefeedChangeCh = make(chan []*changefeedChange)
		add := func(meta common.KeyspaceMeta) *changefeed.Changefeed {
			id := common.NewChangeFeedIDWithName("paused", meta.Name)
			cf := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: meta.ID, State: config.StateStopped,
				Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://",
			}, 100, false)
			db.AddStoppedChangefeed(cf)
			return cf
		}
		unavailable := common.KeyspaceMeta{ID: 1, Name: "unavailable"}
		expired := common.KeyspaceMeta{ID: 2, Name: "expired"}
		lost := common.KeyspaceMeta{ID: 3, Name: "lost"}
		unchecked, ttlFeed, lostFeed := add(unavailable), add(expired), add(lost)
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), unavailable, uint64(99)).Return(false, context.DeadlineExceeded).Times(2)
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), expired, uint64(99)).Return(true, nil)
		// PD rejected this barrier but returned fresh state for the stale check.
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), lost, uint64(99)).Return(false, nil)
		manager.EXPECT().CheckStaleCheckpointTs(expired.ID, ttlFeed.ID, uint64(100)).Return(errors.ErrGCTTLExceeded.GenWithStackByArgs(100, ttlFeed.ID))
		manager.EXPECT().CheckStaleCheckpointTs(lost.ID, lostFeed.ID, uint64(100)).Return(errors.ErrSnapshotLostByGC.GenWithStackByArgs(100, 200))
		backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(100), config.ProgressStopping).Return(nil).Times(2)
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), expired).Return(nil)
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), lost).Return(nil)

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- co.run(ctx) }()
		defer func() {
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
		}()
		synctest.Wait()
		time.Sleep(co.gcTickInterval)
		synctest.Wait()
		require.Equal(t, config.StateStopped, unchecked.GetInfo().State)
		require.Equal(t, config.StateFailed, ttlFeed.GetInfo().State)
		require.Equal(t, string(errors.ErrGCTTLExceeded.ID()), ttlFeed.GetInfo().Error.Code)
		require.Equal(t, config.StateFailed, lostFeed.GetInfo().State)
		require.Equal(t, string(errors.ErrSnapshotLostByGC.ID()), lostFeed.GetInfo().Error.Code)
		time.Sleep(co.gcTickInterval)
		synctest.Wait()
		require.Len(t, co.knownKeyspaceGCBarriers, 1)
		require.Contains(t, co.knownKeyspaceGCBarriers, unavailable)
	})
}

func TestNextGenGCRefreshUsesOldestCheckpointInKeyspace(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	ctrl := gomock.NewController(t)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
	keyspace := common.KeyspaceMeta{ID: 1, Name: "test-keyspace"}
	for _, checkpointTs := range []uint64{100, 200} {
		id := common.NewChangeFeedIDWithName(fmt.Sprintf("feed-%d", checkpointTs), keyspace.Name)
		db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
			ChangefeedID: id, KeyspaceID: keyspace.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
		}, checkpointTs, false))
	}

	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace, uint64(99)).Return(true, nil)
	written, err := co.updateAllKeyspaceGcBarriers(context.Background())
	require.NoError(t, err)
	require.Equal(t, map[uint32]keyspaceGCRefresh{keyspace.ID: {barrierTS: 99, protected: true}}, written)

	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace, uint64(99)).Return(false, context.DeadlineExceeded)
	written, err = co.updateAllKeyspaceGcBarriers(context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, written)
}

func TestNextGenGCRefreshDoesNotBlockCheckpointPersistence(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := mock_changefeed.NewMockBackend(ctrl)
		manager := gc.NewMockManager(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, backend, manager)
		co.gcTickInterval = time.Second
		co.lastTickTime = time.Now()
		co.changefeedChangeCh = make(chan []*changefeedChange, 1)

		slow := common.KeyspaceMeta{ID: 1, Name: "slow"}
		fast := common.KeyspaceMeta{ID: 2, Name: "fast"}
		addFeed := func(keyspace common.KeyspaceMeta, checkpointTs uint64) *changefeed.Changefeed {
			id := common.NewChangeFeedIDWithName("feed", keyspace.Name)
			feed := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: keyspace.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
				SinkURI: "mysql://127.0.0.1:3306",
			}, checkpointTs, false)
			db.AddAbsentChangefeed(feed)
			return feed
		}
		slowFeed, fastFeed := addFeed(slow, 100), addFeed(fast, 150)

		slowStarted, releaseSlow, fastRefreshed := make(chan struct{}), make(chan struct{}), make(chan struct{})
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), slow, uint64(99)).DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta, _ uint64) (bool, error) {
			close(slowStarted)
			select {
			case <-releaseSlow:
			case <-ctx.Done():
			}
			return true, nil
		})
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), fast, uint64(149)).DoAndReturn(func(_ context.Context, _ common.KeyspaceMeta, _ uint64) (bool, error) {
			close(fastRefreshed)
			return true, nil
		})

		backend.EXPECT().UpdateChangefeedCheckpointTs(gomock.Any(), map[common.ChangeFeedID]uint64{fastFeed.ID: 200}).Return(nil)
		manager.EXPECT().CheckStaleCheckpointTs(fast.ID, fastFeed.ID, gomock.Any()).Return(nil).Times(2)
		manager.EXPECT().CheckStaleCheckpointTs(slow.ID, slowFeed.ID, uint64(100)).Return(nil)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- co.run(ctx) }()
		defer func() {
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
		}()
		time.Sleep(co.gcTickInterval)
		synctest.Wait()
		select {
		case <-slowStarted:
		default:
			t.Fatal("slow barrier refresh did not start")
		}
		fastFeed.UpdateStatus(&heartbeatpb.MaintainerStatus{CheckpointTs: 200})
		co.changefeedChangeCh <- []*changefeedChange{newChangefeedChange(fastFeed, config.StateNormal, ChangeTs, nil)}
		synctest.Wait()
		require.EqualValues(t, 200, fastFeed.GetLastSavedCheckPointTs(), "slow refresh blocked checkpoint persistence")
		select {
		case <-fastRefreshed:
		default:
			t.Fatal("slow refresh blocked the other keyspace barrier")
		}

		close(releaseSlow)
		synctest.Wait()
	})
}

func TestNextGenKeyspaceGCCleanupWithAnotherActiveKeyspace(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	removed := common.KeyspaceMeta{ID: 1, Name: "removed"}
	active := common.KeyspaceMeta{ID: 2, Name: "active"}
	for _, name := range []string{"on removal", "periodic"} {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			manager := gc.NewMockManager(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
			co.removedGCKeyspaces = map[common.KeyspaceMeta]struct{}{removed: {}}
			id := common.NewChangeFeedIDWithName("feed", active.Name)
			db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: active.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
			}, 100, false))
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), removed).Return(nil)
			if name == "periodic" {
				manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), active, uint64(99)).Return(true, nil)
				written, err := co.updateAllKeyspaceGcBarriers(context.Background())
				require.NoError(t, err)
				require.Equal(t, map[uint32]keyspaceGCRefresh{active.ID: {barrierTS: 99, protected: true}}, written)
			} else {
				co.cleanupGCBarriers(context.Background())
			}
			require.NotContains(t, co.knownKeyspaceGCBarriers, removed)
			require.Contains(t, co.knownKeyspaceGCBarriers, active)
		})
	}
}

func TestNextGenGCCleanupRechecksChangefeedsBeforeDelete(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	ctrl := gomock.NewController(t)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
	keyspace := common.KeyspaceMeta{ID: 1, Name: "keyspace"}
	co.knownKeyspaceGCBarriers = map[common.KeyspaceMeta]struct{}{keyspace: {}}
	id := common.NewChangeFeedIDWithName("feed", keyspace.Name)
	db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, KeyspaceID: keyspace.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
	}, 100, false))
	deleted, err := co.deleteUnusedKeyspaceGCBarrier(context.Background(), keyspace)
	require.NoError(t, err)
	require.False(t, deleted)
}

func TestNextGenGCCleanupMakesProgressWhenDeletionTimesOut(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		manager := gc.NewMockManager(ctrl)
		co, _ := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
		first := common.KeyspaceMeta{ID: 1, Name: "first"}
		slow := common.KeyspaceMeta{ID: 2, Name: "slow"}
		last := common.KeyspaceMeta{ID: 3, Name: "last"}
		co.knownKeyspaceGCBarriers = map[common.KeyspaceMeta]struct{}{first: {}, slow: {}, last: {}}

		gomock.InOrder(
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), first).Return(nil),
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), slow).DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta) error {
				<-ctx.Done()
				return ctx.Err()
			}),
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), last).Return(nil),
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), slow).Return(nil),
		)
		_, err := co.updateAllKeyspaceGcBarriers(t.Context())
		require.NoError(t, err)
		require.Equal(t, map[common.KeyspaceMeta]struct{}{slow: {}, last: {}}, co.knownKeyspaceGCBarriers)
		_, err = co.updateAllKeyspaceGcBarriers(t.Context())
		require.NoError(t, err)
		require.Empty(t, co.knownKeyspaceGCBarriers)
	})
}

type resumeGCStatesClient struct {
	pdgc.GCStatesClient
	setBarrier func(string, uint64, time.Duration) (*pdgc.GCBarrierInfo, error)
}

func (c resumeGCStatesClient) SetGCBarrier(_ context.Context, id string, ts uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
	return c.setBarrier(id, ts, ttl)
}

func TestOrdinaryResumeRevalidatesChangedCheckpoint(t *testing.T) {
	original := config.GetGlobalServerConfig()
	cfg := original.Clone()
	cfg.GcTTL = 120
	config.StoreGlobalServerConfig(cfg)
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
	id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	feed := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, KeyspaceID: 1, State: config.StateStopped, Config: config.GetDefaultReplicaConfig(),
	}, 200, false)
	db.AddStoppedChangefeed(feed)
	const gcID = "resuming-attempt"
	protected := false
	co.controller.pdClient = &gc.MockPDClient{
		UpdateServiceGCSafePointFunc: func(_ context.Context, id string, ttl int64, ts uint64) (uint64, error) {
			require.True(t, co.controller.apiLock.TryLock())
			co.controller.apiLock.Unlock()
			require.Equal(t, gcID, id)
			require.EqualValues(t, 3600, ttl)
			require.EqualValues(t, 199, ts)
			protected = true
			return ts - 1, nil
		},
		GetGCStatesClientFunc: func(keyspaceID uint32) pdgc.GCStatesClient {
			require.EqualValues(t, 1, keyspaceID)
			return resumeGCStatesClient{setBarrier: func(id string, ts uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
				require.True(t, co.controller.apiLock.TryLock())
				co.controller.apiLock.Unlock()
				require.Equal(t, gcID, id)
				require.Equal(t, time.Hour, ttl)
				require.EqualValues(t, 199, ts)
				protected = true
				return pdgc.NewGCBarrierInfo(id, ts, ttl, time.Now()), nil
			}}
		},
	}
	backend.EXPECT().ResumeChangefeed(gomock.Any(), id, gomock.Any(), uint64(200)).
		DoAndReturn(func(_ context.Context, _ common.ChangeFeedID, epoch uint64, _ uint64) (*config.ChangeFeedInfo, error) {
			require.True(t, protected)
			info, err := feed.GetInfo().Clone()
			require.NoError(t, err)
			info.State = config.StateNormal
			info.Epoch = epoch
			return info, nil
		})
	// The API read 100 before another resume advanced the checkpoint and paused again.
	require.NoError(t, co.ResumeChangefeed(context.Background(), id, 100, false, gcID))
	require.EqualValues(t, 200, feed.GetStatus().CheckpointTs)
	require.EqualValues(t, 200, feed.GetLastSavedCheckPointTs())
	require.Equal(t, 1, co.gcCleaner.PendingLen())
}

func TestNextGenTerminalChangefeedReleasesKeyspaceGCBarrier(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	for _, state := range []config.FeedState{config.StateFinished, config.StateFailed} {
		t.Run(string(state), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			manager := gc.NewMockManager(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
			id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
			keyspace := common.KeyspaceMeta{ID: 1, Name: id.Keyspace()}
			info := &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: keyspace.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
			}
			cf := changefeed.NewChangefeed(id, info, 100, false)
			db.AddAbsentChangefeed(cf)
			ctx := context.Background()
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace, uint64(99)).Return(true, nil)
			_, err := co.updateAllKeyspaceGcBarriers(ctx)
			require.NoError(t, err)

			terminal, err := info.Clone()
			require.NoError(t, err)
			terminal.State = state
			if state == config.StateFailed {
				terminal.Error = &config.RunningError{Code: string(errors.ErrGCTTLExceeded.ID())}
			}
			cf.SetInfo(terminal)
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).Return(nil)
			_, err = co.updateAllKeyspaceGcBarriers(ctx)
			require.NoError(t, err)
			require.Empty(t, co.knownKeyspaceGCBarriers)

			// A new owner can retry cleanup using the restored terminal feed.
			co.knownKeyspaceGCBarriers = nil
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).Return(nil)
			_, err = co.updateAllKeyspaceGcBarriers(ctx)
			require.NoError(t, err)
		})
	}
}

func TestRemoveLastChangefeedDeletesSafepoint(t *testing.T) {
	// The operator finishes in milliseconds, do not wait a second for it.
	defer func(original time.Duration) {
		stopChangefeedWaitInterval = original
	}(stopChangefeedWaitInterval)
	stopChangefeedWaitInterval = 10 * time.Millisecond
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	gcManager := gc.NewMockManager(ctrl)

	co, changefeedDB := newTestCoordinatorWithGCManager(t, backend, gcManager)

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	cf := changefeed.NewChangefeed(cfID, &config.ChangeFeedInfo{
		ChangefeedID: cfID,
		KeyspaceID:   1,
		Config:       config.GetDefaultReplicaConfig(),
		State:        config.StateNormal,
		SinkURI:      "mysql://127.0.0.1:3306",
	}, 101, true)
	changefeedDB.AddReplicatingMaintainer(cf, "node1")

	backend.EXPECT().
		SetChangefeedProgress(gomock.Any(), cfID, config.ProgressRemoving).
		Return(nil).
		Times(1)
	var deleted atomic.Bool
	if kerneltype.IsClassic() {
		co.mc = messaging.NewMockMessageCenter()
		co.eventCh = chann.NewAutoDrainChann[*Event]()
		co.controller.taskScheduler = threadpool.NewThreadPool(1)
		_, co.cancel = context.WithCancel(context.Background())
		t.Cleanup(co.Stop)
		gcManager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(func(context.Context) error {
			deleted.Store(true)
			return nil
		})
	} else {
		keyspace := common.KeyspaceMeta{ID: 1, Name: cfID.Keyspace()}
		gomock.InOrder(
			gcManager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).Return(context.DeadlineExceeded),
			gcManager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).Return(nil),
		)
	}

	cpCh := make(chan uint64, 1)
	errCh := make(chan error, 1)
	go func() {
		cp, err := co.RemoveChangefeed(context.Background(), cfID)
		cpCh <- cp
		errCh <- err
	}()

	var op interface{ OnTaskRemoved() }
	require.Eventually(t, func() bool {
		op = co.controller.operatorController.GetOperator(cfID)
		return op != nil
	}, 5*time.Second, 10*time.Millisecond)
	op.OnTaskRemoved()

	require.NoError(t, <-errCh)
	require.Equal(t, uint64(101), <-cpCh)
	if kerneltype.IsClassic() {
		// Stop before the coordinator event loop can perform any cleanup.
		co.Stop()
		require.True(t, deleted.Load())
		return
	}
	select {
	case <-co.gcCleanupCh:
	default:
		t.Fatal("removal did not wake GC cleanup")
	}
	co.cleanupGCBarriers(context.Background())
	_, err := co.updateAllKeyspaceGcBarriers(context.Background())
	require.NoError(t, err)
	require.NotContains(t, co.knownKeyspaceGCBarriers, common.KeyspaceMeta{ID: 1, Name: cfID.Keyspace()})
}

func TestNextGenRemoveChangefeedReturnsWhileGCRefreshInFlight(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	original := stopChangefeedWaitInterval
	stopChangefeedWaitInterval = time.Millisecond
	t.Cleanup(func() { stopChangefeedWaitInterval = original })

	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, backend, manager)
	co.gcTickInterval = time.Hour
	id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	keyspace := common.KeyspaceMeta{ID: 1, Name: id.Keyspace()}
	feed := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, KeyspaceID: keyspace.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
	}, 100, false)
	db.AddReplicatingMaintainer(feed, "node1")
	backend.EXPECT().SetChangefeedProgress(gomock.Any(), id, config.ProgressRemoving).Return(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	apiCtx, cancelAPI := context.WithCancel(ctx)
	defer cancelAPI()
	started, release, deleted := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	blockRefresh := func(ctx context.Context) error {
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	gomock.InOrder(
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace, uint64(99)).
			DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta, _ uint64) (bool, error) {
				err := blockRefresh(ctx)
				return err == nil, err
			}),
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).
			DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta) error {
				deleted <- ctx.Err()
				return ctx.Err()
			}),
	)
	runDone, refreshDone := make(chan error, 1), make(chan error, 1)
	go func() { runDone <- co.run(ctx) }()
	go func() {
		_, err := co.updateAllKeyspaceGcBarriers(ctx)
		refreshDone <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("the refresh did not reach PD")
	}

	removed := make(chan error, 1)
	go func() {
		_, err := co.RemoveChangefeed(apiCtx, id)
		removed <- err
	}()
	require.Eventually(t, func() bool {
		return co.controller.operatorController.GetOperator(id) != nil
	}, time.Second, time.Millisecond)
	co.controller.operatorController.GetOperator(id).OnTaskRemoved()
	select {
	case err := <-removed:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("removal waited for the blocked GC refresh")
	}

	cancelAPI()
	close(release)
	select {
	case err := <-deleted:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("coordinator did not process the queued cleanup")
	}
	require.NoError(t, <-refreshDone)
	cancel()
	require.ErrorIs(t, <-runDone, context.Canceled)
}

func TestConcurrentChangefeedReplaceKeepsSafepoint(t *testing.T) {
	// The operator finishes in milliseconds, do not wait a second for it.
	defer func(original time.Duration) {
		stopChangefeedWaitInterval = original
	}(stopChangefeedWaitInterval)
	stopChangefeedWaitInterval = 10 * time.Millisecond
	for i := 0; i < 5; i++ {
		ctrl := gomock.NewController(t)
		backend := mock_changefeed.NewMockBackend(ctrl)
		gcManager := gc.NewMockManager(ctrl)

		co, changefeedDB := newTestCoordinatorWithGCManager(t, backend, gcManager)

		oldID := common.NewChangeFeedIDWithName("old", common.DefaultKeyspaceName)
		oldCF := changefeed.NewChangefeed(oldID, &config.ChangeFeedInfo{
			ChangefeedID: oldID,
			KeyspaceID:   1,
			Config:       config.GetDefaultReplicaConfig(),
			State:        config.StateNormal,
			SinkURI:      "mysql://127.0.0.1:3306",
		}, 101, true)
		changefeedDB.AddReplicatingMaintainer(oldCF, "node1")

		newID := common.NewChangeFeedIDWithName("new", common.DefaultKeyspaceName)
		newInfo := &config.ChangeFeedInfo{
			ChangefeedID: newID,
			StartTs:      205,
			State:        config.StateNormal,
			Config:       config.GetDefaultReplicaConfig(),
			SinkURI:      "kafka://127.0.0.1:9092",
			KeyspaceID:   1,
		}

		backend.EXPECT().
			SetChangefeedProgress(gomock.Any(), oldID, config.ProgressRemoving).
			Return(nil).
			Times(1)
		backend.EXPECT().
			CreateChangefeed(gomock.Any(), gomock.Any()).
			Return(nil).
			Times(1)
		if kerneltype.IsClassic() {
			gcManager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), newInfo.StartTs-1).Return(true, nil)
		} else {
			gcManager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), common.KeyspaceMeta{ID: newInfo.KeyspaceID, Name: newID.Keyspace()}, newInfo.StartTs-1).Return(true, nil)
		}
		gcManager.EXPECT().
			CheckStaleCheckpointTs(newInfo.KeyspaceID, newID, newInfo.StartTs).
			Return(nil).
			Times(1)

		cpCh := make(chan uint64, 1)
		errCh := make(chan error, 1)
		go func() {
			cp, err := co.RemoveChangefeed(context.Background(), oldID)
			cpCh <- cp
			errCh <- err
		}()

		var op interface{ OnTaskRemoved() }
		require.Eventually(t, func() bool {
			op = co.controller.operatorController.GetOperator(oldID)
			return op != nil
		}, 5*time.Second, 10*time.Millisecond)

		require.NoError(t, co.CreateChangefeed(context.Background(), newInfo, "test-create"))
		op.OnTaskRemoved()

		require.NoError(t, <-errCh)
		require.Equalf(t, uint64(101), <-cpCh, "iteration %d", i)

		require.NoError(t, co.updateGCSafepoint(context.Background()))
	}
}

// TestPausedCreationFirstBootstrap verifies that resume, persistence round trips,
// stale owners and failed acknowledgements cannot lose fresh-start semantics.
func TestPausedCreationFirstBootstrap(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := mock_changefeed.NewMockBackend(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
			id := common.NewChangeFeedIDWithName("paused", common.DefaultKeyspaceName)
			info := &config.ChangeFeedInfo{
				ChangefeedID: id, State: config.StateStopped,
				BootstrapPending: new(true), StartTs: 100, Epoch: 1,
				Config: config.GetDefaultReplicaConfig(), SinkURI: "mysql://127.0.0.1:3306",
			}
			cf := changefeed.NewChangefeed(id, info, 100, true)
			if restart {
				// Bootstrap loads persisted metadata and constructs with isNew=false.
				data, err := info.Marshal()
				require.NoError(t, err)
				info = &config.ChangeFeedInfo{}
				require.NoError(t, info.Unmarshal([]byte(data)))
				cf = changefeed.NewChangefeed(id, info, 100, false)
			}
			db.AddStoppedChangefeed(cf)
			expectResumeChangefeed(t, backend, id, cf, 100)
			require.NoError(t, co.ResumeChangefeed(context.Background(), id, 100, false, "test-resume"))
			request := func() *heartbeatpb.AddMaintainerRequest {
				return cf.NewAddMaintainerMessage("owner").Message[0].(*heartbeatpb.AddMaintainerRequest)
			}
			require.True(t, request().IsNewChangefeed)
			// Reconstruct after resume as well, covering a failover before scheduling.
			cf = changefeed.NewChangefeed(id, cf.GetInfo(), 100, false)
			db = changefeed.NewChangefeedDB(1)
			co.controller.changefeedDB = db
			db.AddReplicatingMaintainer(cf, "owner")
			require.True(t, request().IsNewChangefeed)
			epoch := cf.GetInfo().Epoch
			status := &heartbeatpb.MaintainerStatus{
				MaintainerEpoch: epoch,
				State:           heartbeatpb.ComponentState_Working, CheckpointTs: 100, FeedState: string(config.StateNormal),
			}
			require.NotNil(t, co.controller.handleSingleMaintainerStatus("owner", status, id))
			require.True(t, request().IsNewChangefeed)
			status.BootstrapDone = true
			require.Nil(t, co.controller.handleSingleMaintainerStatus("other", status, id))
			status.MaintainerEpoch = epoch - 1
			require.Nil(t, co.controller.handleSingleMaintainerStatus("owner", status, id))
			status.MaintainerEpoch = epoch
			backend.EXPECT().FinishInit(gomock.Any(), id, epoch).
				Return(nil, errors.ErrMetaOpFailed.GenWithStackByArgs("test failure"))
			require.Nil(t, co.controller.handleSingleMaintainerStatus("owner", status, id))
			require.True(t, request().IsNewChangefeed)
			updated, err := cf.GetInfo().Clone()
			require.NoError(t, err)
			updated.BootstrapPending = nil
			backend.EXPECT().FinishInit(gomock.Any(), id, epoch).Return(updated, nil)
			require.NotNil(t, co.controller.handleSingleMaintainerStatus("owner", status, id))
			require.False(t, request().IsNewChangefeed)
			// Later resumes/restarts retain normal DDL crash recovery semantics.
			cf = changefeed.NewChangefeed(id, updated, 100, false)
			require.False(t, request().IsNewChangefeed)
		})
	}
}
