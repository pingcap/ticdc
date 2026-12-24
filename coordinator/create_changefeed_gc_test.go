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
	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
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
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/pingcap/ticdc/utils/threadpool"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv"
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
		selfNode:    self,
		nodeManager: nodeManager,
	}

	co := &coordinator{
		controller: controller,
		backend:    backend,
		gcManager:  gcManager,
		pdClock:    pdutil.NewClock4Test(),

		gcCleaner:   gccleaner.New(nil),
		gcCleanupCh: make(chan struct{}, 1),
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
			require.Contains(t, db.CalculateKeyspaceGCBarrier(), common.KeyspaceMeta{ID: info.KeyspaceID, Name: id.Keyspace()})
			require.Nil(t, co.controller.operatorController.GetOperator(id))
		})
	}
}

func TestCreateWaitingForRemovalDoesNotBlockHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := mock_changefeed.NewMockBackend(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
		c := co.controller
		newInfo := func(name string) *config.ChangeFeedInfo {
			return &config.ChangeFeedInfo{
				ChangefeedID: common.NewChangeFeedIDWithName(name, "ks"), State: config.StateNormal,
				Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://", Epoch: 1, StartTs: 100,
			}
		}
		active, old, replacement := newInfo("active"), newInfo("old"), newInfo("old")
		nodeID := c.selfNode.ID
		cf := changefeed.NewChangefeed(active.ChangefeedID, active, 100, false)
		db.AddReplicatingMaintainer(cf, nodeID)
		db.AddReplicatingMaintainer(changefeed.NewChangefeed(old.ChangefeedID, old, 100, false), nodeID)
		op := c.operatorController.StopChangefeed(t.Context(), old.ChangefeedID, true)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		backend.EXPECT().CreateChangefeed(gomock.Any(), replacement).Return(nil)
		created := make(chan error, 1)
		go func() { created <- c.CreateChangefeed(ctx, replacement) }()
		synctest.Wait()
		require.True(t, c.apiLock.TryLock(), "create held apiLock while waiting for the old owner")
		// Ordinary heartbeats must also progress during unrelated API writes.
		done := make(chan struct{})
		go func() {
			c.handleMaintainerStatus(nodeID, []*heartbeatpb.MaintainerStatus{
				{ChangefeedID: active.ChangefeedID.ToPB(), CheckpointTs: 200, MaintainerEpoch: 1},
				{ChangefeedID: old.ChangefeedID.ToPB(), State: heartbeatpb.ComponentState_Stopped, MaintainerEpoch: 1},
			})
			close(done)
		}()
		synctest.Wait()
		c.apiLock.Unlock()
		select {
		case <-done:
		default:
			t.Fatal("API write blocked the maintainer heartbeat batch")
		}
		require.EqualValues(t, 200, cf.GetStatus().CheckpointTs)
		require.True(t, op.IsFinished())
		backend.EXPECT().DeleteChangefeed(gomock.Any(), old.ChangefeedID).Return(nil)
		c.operatorController.Execute()
		require.NoError(t, <-created)
	})
}

func TestQueuedRecoverySurvivesWarningEpochBump(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
	id := common.NewChangeFeedIDWithName("recover", "ks")
	info := &config.ChangeFeedInfo{
		ChangefeedID: id, Epoch: 1, State: config.StateNormal,
		Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://",
	}
	cf := changefeed.NewChangefeed(id, info, 100, false)
	db.AddReplicatingMaintainer(cf, "node1")
	// Both heartbeats are accepted before the warning bumps the owner epoch.
	warning := co.controller.handleSingleMaintainerStatus("node1", &heartbeatpb.MaintainerStatus{
		CheckpointTs: 100, MaintainerEpoch: 1, Err: []*heartbeatpb.RunningError{{Code: "CDC:ErrChangefeedRetryable"}},
	}, id)
	recovery := co.controller.handleSingleMaintainerStatus("node1", &heartbeatpb.MaintainerStatus{
		CheckpointTs: 200, MaintainerEpoch: 1,
	}, id)
	require.Equal(t, config.StateWarning, warning.state)
	require.Equal(t, ChangeStateAndTs, recovery.changeType)
	require.Equal(t, config.StateNormal, recovery.state)
	mockBumpChangefeedEpoch(backend, map[common.ChangeFeedID]*changefeed.ChangefeedMetaWrapper{id: {Info: info}})
	require.NoError(t, co.handleStateChange(t.Context(), warning))
	require.Greater(t, cf.GetInfo().Epoch, info.Epoch)
	require.Equal(t, config.StateWarning, cf.GetInfo().State)
	backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(200), config.ProgressNone).Return(nil)
	require.NoError(t, co.handleStateChange(t.Context(), recovery))
	require.Equal(t, config.StateNormal, cf.GetInfo().State)
	require.Nil(t, cf.GetInfo().Error)
}

func TestQueuedFailureSurvivesWarningEpochBump(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
	id := common.NewChangeFeedIDWithName("failed", "ks")
	info := &config.ChangeFeedInfo{
		ChangefeedID: id, Epoch: 1, State: config.StateNormal,
		Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://",
	}
	cf := changefeed.NewChangefeed(id, info, 100, false)
	db.AddReplicatingMaintainer(cf, "node1")
	heartbeat := func(code string) *changefeedChange {
		return co.controller.handleSingleMaintainerStatus("node1", &heartbeatpb.MaintainerStatus{
			CheckpointTs: 100, MaintainerEpoch: 1, Err: []*heartbeatpb.RunningError{{Code: code}},
		}, id)
	}
	warning := heartbeat("CDC:ErrChangefeedRetryable")
	failure := heartbeat(string(errors.ErrTableRouteConflict.RFCCode()))
	require.Equal(t, config.StateWarning, warning.state)
	require.Equal(t, config.StateFailed, failure.state)
	mockBumpChangefeedEpoch(backend, map[common.ChangeFeedID]*changefeed.ChangefeedMetaWrapper{id: {Info: info}})
	require.NoError(t, co.handleStateChange(t.Context(), warning))
	require.Greater(t, cf.GetInfo().Epoch, failure.heartbeatEpoch)
	backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(100), config.ProgressStopping).Return(nil)
	require.NoError(t, co.handleStateChange(t.Context(), failure))
	require.Equal(t, config.StateFailed, cf.GetInfo().State)
	require.Equal(t, failure.err, cf.GetInfo().Error)
	require.Equal(t, 1, db.GetStoppedSize())
	require.Zero(t, db.GetAbsentSize())

	expectResumeChangefeed(t, backend, id, cf, 100)
	require.NoError(t, co.ResumeChangefeed(t.Context(), id, 100, false, "resume"))
	require.NoError(t, co.handleStateChange(t.Context(), failure))
	// A legacy heartbeat validated just before resume cannot change the new owner.
	changed, _, _ := cf.UpdateStatusForEpoch(failure.heartbeatEpoch, &heartbeatpb.MaintainerStatus{
		CheckpointTs: 200, Err: []*heartbeatpb.RunningError{{Code: failure.err.Code}},
	})
	require.False(t, changed)
	require.EqualValues(t, 100, cf.GetStatus().CheckpointTs)
	require.True(t, cf.ShouldRun())
	require.Equal(t, config.StateNormal, cf.GetInfo().State)
}

func TestQueuedHeartbeatIgnoredAfterResume(t *testing.T) {
	for _, tc := range []struct {
		name          string
		queuedState   config.FeedState
		reportedEpoch uint64
		resumeTs      uint64
	}{
		{name: "ordinary", queuedState: config.StateFinished, reportedEpoch: 1, resumeTs: 200},
		{name: "overwrite with legacy heartbeat", queuedState: config.StateFinished, resumeTs: 100},
		{name: "warning before overwrite resume", queuedState: config.StateWarning, reportedEpoch: 1, resumeTs: 100},
		{name: "recovery before ordinary resume", queuedState: config.StateNormal, reportedEpoch: 1, resumeTs: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			backend := mock_changefeed.NewMockBackend(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
			id := common.NewChangeFeedIDWithName("feed", "ks")
			info := &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: 1, Epoch: 1, State: config.StateNormal,
				Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://",
			}
			checkpointTs := uint64(100)
			status := &heartbeatpb.MaintainerStatus{CheckpointTs: 200, MaintainerEpoch: tc.reportedEpoch}
			switch tc.queuedState {
			case config.StateFinished:
				info.TargetTs = 200
			case config.StateWarning:
				checkpointTs = status.CheckpointTs
				status.Err = []*heartbeatpb.RunningError{{Code: "CDC:ErrChangefeedRetryable"}}
			case config.StateNormal:
				info.State = config.StateWarning
			}
			cf := changefeed.NewChangefeed(id, info, checkpointTs, false)
			db.AddReplicatingMaintainer(cf, "node1")
			heartbeat := co.controller.handleSingleMaintainerStatus("node1", status, id)
			require.NotNil(t, heartbeat)
			require.Equal(t, ChangeStateAndTs, heartbeat.changeType)
			require.Equal(t, tc.queuedState, heartbeat.state)
			require.Equal(t, info.Epoch, heartbeat.heartbeatEpoch)

			// Pause and resume the same object before the queued heartbeat is consumed.
			paused, err := info.Clone()
			require.NoError(t, err)
			paused.State = config.StateStopped
			cf.SetInfo(paused)
			db.StopByChangefeedID(id, false)
			expectResumeChangefeed(t, backend, id, cf, tc.resumeTs)
			overwrite := tc.resumeTs != status.CheckpointTs
			require.NoError(t, co.ResumeChangefeed(t.Context(), id, tc.resumeTs, overwrite, "resume"))
			resumed := cf.GetInfo()
			require.Greater(t, resumed.Epoch, info.Epoch)
			require.Equal(t, config.StateNormal, resumed.State)
			if tc.queuedState == config.StateNormal {
				// An old recovery must not clear a warning from the resumed run.
				resumed, err = resumed.Clone()
				require.NoError(t, err)
				resumed.State = config.StateWarning
				resumed.Error = &config.RunningError{Message: "new warning"}
				cf.SetInfo(resumed)
			}
			require.NoError(t, co.saveCheckpointTs(t.Context(), []*changefeedChange{heartbeat}))
			require.NoError(t, co.handleStateChange(t.Context(), heartbeat))
			require.Same(t, resumed, cf.GetInfo())
			req := cf.NewAddMaintainerMessage("node1").Message[0].(*heartbeatpb.AddMaintainerRequest)
			require.Equal(t, overwrite, req.IsNewChangefeed)
			require.Equal(t, tc.resumeTs, req.CheckpointTs)
			require.Equal(t, tc.resumeTs, cf.GetLastSavedCheckPointTs())
			require.Contains(t, db.CalculateKeyspaceGCBarrier(), common.KeyspaceMeta{ID: info.KeyspaceID, Name: id.Keyspace()})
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
			heartbeat := co.controller.updateChangefeedStatus(cf, id, &heartbeatpb.MaintainerStatus{CheckpointTs: 200}, cf.GetInfo().Epoch)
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
	heartbeat := co.controller.updateChangefeedStatus(cf, id, &heartbeatpb.MaintainerStatus{CheckpointTs: 100, BootstrapDone: true}, cf.GetInfo().Epoch)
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
			id := common.NewChangeFeedIDWithName("finished", meta.Name)
			db.AddStoppedChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: meta.ID, State: config.StateFinished, Config: config.GetDefaultReplicaConfig(),
			}, 100, false))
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
		co.changefeedChangeCh <- []*changefeedChange{co.controller.updateChangefeedStatus(cf, id, &heartbeatpb.MaintainerStatus{CheckpointTs: 200}, cf.GetInfo().Epoch)}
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
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		manager := gc.NewMockManager(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
		deleteStarted := make(chan struct{})
		releaseDelete := make(chan struct{})
		deleteFinished := make(chan struct{})
		manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(func(context.Context) error {
			close(deleteStarted)
			<-releaseDelete
			close(deleteFinished)
			return nil
		})
		manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), uint64(199)).DoAndReturn(func(context.Context, uint64) (bool, error) {
			select {
			case <-deleteFinished:
			default:
				t.Error("refresh reached PD before the previous deletion completed")
			}
			return true, nil
		})
		go co.deleteGlobalGCSafepointIfUnused(t.Context())
		<-deleteStarted
		require.False(t, co.gcMu.TryLock(), "deletion must hold the refresh lock")
		id := common.NewChangeFeedIDWithName("new", common.DefaultKeyspaceName)
		db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
			ChangefeedID: id, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
		}, 200, false))
		refreshed := make(chan error, 1)
		go func() {
			_, err := co.updateGlobalGcSafepoint(t.Context())
			refreshed <- err
		}()
		close(releaseDelete)
		require.NoError(t, <-refreshed)
	})
}

func TestClassicLastRemovalWaitsForGCRefresh(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	for _, recreate := range []bool{false, true} {
		t.Run(fmt.Sprintf("recreate=%t", recreate), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			manager := gc.NewMockManager(ctrl)
			co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
			add := func(name string) common.ChangeFeedID {
				id := common.NewChangeFeedIDWithName(name, common.DefaultKeyspaceName)
				db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
					ChangefeedID: id, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
				}, 100, false))
				return id
			}
			id := add("old")
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			started, release := make(chan struct{}), make(chan struct{})
			manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), uint64(99)).
				DoAndReturn(func(context.Context, uint64) (bool, error) {
					close(started)
					select {
					case <-release:
						return true, nil
					case <-ctx.Done():
						return false, ctx.Err()
					}
				})
			if !recreate {
				manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).Return(nil)
			}
			const point = "github.com/pingcap/ticdc/coordinator/beforeWaitForGCRefresh"
			require.NoError(t, failpoint.EnableCall(point, func() {
				// The first check saw no protected feeds. Change that before
				// allowing the refresh to release the lock.
				if recreate {
					add("new")
				}
				close(release)
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
			refreshed := make(chan error, 1)
			go func() {
				_, err := co.updateGlobalGcSafepoint(ctx)
				refreshed <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("GC refresh did not reach PD")
			}
			db.StopByChangefeedID(id, true)
			co.deleteGlobalGCSafepointIfUnused(ctx)
			require.NoError(t, <-refreshed)
		})
	}
}

func TestClassicNonLastRemovalDoesNotWaitForGCRefresh(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := mock_changefeed.NewMockBackend(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
		id := common.NewChangeFeedIDWithName("remove", common.DefaultKeyspaceName)
		db.AddReplicatingMaintainer(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
			ChangefeedID: id, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
		}, 100, false), "node1")
		other := common.NewChangeFeedIDWithName("other", common.DefaultKeyspaceName)
		db.AddAbsentChangefeed(changefeed.NewChangefeed(other, &config.ChangeFeedInfo{
			ChangefeedID: other, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
		}, 200, false))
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
			t.Fatal("removal waited for an in-flight GC refresh")
		}
	})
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
		require.NoError(t, co.updateGCSafepoint(ctx))
		require.True(t, co.controller.apiLock.TryLock(), "timed out cleanup still holds the API lock")
		co.controller.apiLock.Unlock()
		require.NoError(t, co.updateGCSafepoint(ctx))
	})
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
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		manager := gc.NewMockManager(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
		add := func(meta common.KeyspaceMeta) common.ChangeFeedID {
			id := common.NewChangeFeedIDWithName("paused", meta.Name)
			db.AddStoppedChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: meta.ID, State: config.StateStopped, Config: config.GetDefaultReplicaConfig(),
			}, 100, false))
			return id
		}
		slow := common.KeyspaceMeta{ID: 1, Name: "timeout"}
		fast := common.KeyspaceMeta{ID: 2, Name: "fast"}
		recreated := common.KeyspaceMeta{ID: 3, Name: "recreated"}
		for _, meta := range []common.KeyspaceMeta{slow, fast, recreated} {
			db.StopByChangefeedID(add(meta), true)
		}
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), slow).
			DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta) error {
				<-ctx.Done()
				return ctx.Err()
			})
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), fast).
			DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta) error {
				return ctx.Err()
			})
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), recreated).Return(context.DeadlineExceeded)
		start := time.Now()
		require.NoError(t, co.updateGCSafepoint(t.Context()))
		require.Equal(t, keyspaceGCDeleteTimeout, time.Since(start))

		id := add(recreated)
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), slow).Return(nil)
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), recreated, uint64(99)).Return(true, nil).Times(2)
		manager.EXPECT().CheckStaleCheckpointTs(recreated.ID, id, uint64(100)).Return(nil).Times(2)
		for range 2 {
			require.NoError(t, co.updateGCSafepoint(t.Context()))
		}
	})
}

func TestNextGenGCCleanupRetainsUnprocessedKeyspaces(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		manager := gc.NewMockManager(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
		const count = 3 * gcBarrierRefreshConcurrency
		for i := range count {
			id := common.NewChangeFeedIDWithName("finished", fmt.Sprintf("ks%d", i))
			db.AddStoppedChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: uint32(i + 1), State: config.StateFinished, Config: config.GetDefaultReplicaConfig(),
			}, 100, false))
		}
		var attempts atomic.Int32
		unavailable := true
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta) error {
				attempts.Add(1)
				if !unavailable {
					return nil
				}
				<-ctx.Done()
				return ctx.Err()
			}).AnyTimes()
		require.NoError(t, co.updateGCSafepoint(t.Context()))
		require.Positive(t, attempts.Load())
		require.Less(t, attempts.Load(), int32(count))

		// Both failed and unprocessed keyspaces are retried once PD recovers.
		unavailable = false
		attempts.Store(0)
		require.NoError(t, co.updateGCSafepoint(t.Context()))
		require.EqualValues(t, count, attempts.Load())
		require.NoError(t, co.updateGCSafepoint(t.Context()))
		require.EqualValues(t, count, attempts.Load())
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

func TestResumeFallbackEpochFollowedByPDWarning(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewMockManager(ctrl))
	id := common.NewChangeFeedIDWithName("fallback", common.DefaultKeyspaceName)
	cf := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, State: config.StateStopped, Config: config.GetDefaultReplicaConfig(),
	}, 200, false)
	db.AddStoppedChangefeed(cf)

	// No temporary protection was installed. The current checkpoint differs
	// from the caller's zero value and the epoch request falls back to local time.
	pd := newDrainTestPDClient()
	pd.err = context.DeadlineExceeded
	co.controller.pdClient = pd
	expectResumeChangefeed(t, backend, id, cf, 200)
	require.NoError(t, co.ResumeChangefeed(t.Context(), id, 0, false, ""))
	require.Zero(t, co.gcCleaner.PendingLen())
	resumed := cf.GetInfo()
	require.Equal(t, resumed.Epoch, cf.LastResumeEpoch())
	db.BindChangefeedToNode("", "node1", cf)
	db.MarkMaintainerReplicating(cf)

	// The next PD timestamp is smaller than the persisted UnixNano epoch.
	// BumpChangefeedEpoch fences it at the persisted epoch plus one.
	pd.err = nil
	mockBumpChangefeedEpoch(backend, map[common.ChangeFeedID]*changefeed.ChangefeedMetaWrapper{id: {Info: resumed}})
	warning := co.controller.handleSingleMaintainerStatus("node1", &heartbeatpb.MaintainerStatus{
		CheckpointTs: 200, MaintainerEpoch: resumed.Epoch, Err: []*heartbeatpb.RunningError{{Code: "CDC:ErrChangefeedRetryable"}},
	}, id)
	require.NotNil(t, warning)
	require.NoError(t, co.handleStateChange(t.Context(), warning))
	require.Equal(t, resumed.Epoch+1, cf.GetInfo().Epoch)
	db.BindChangefeedToNode("", "node2", cf)
	db.MarkMaintainerReplicating(cf)
	recovery := co.controller.handleSingleMaintainerStatus("node2", &heartbeatpb.MaintainerStatus{
		CheckpointTs: 300, MaintainerEpoch: cf.GetInfo().Epoch, BootstrapDone: true,
	}, id)
	require.NotNil(t, recovery)
	require.Equal(t, ChangeStateAndTs, recovery.changeType)
	backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(300), config.ProgressNone).Return(nil)
	require.NoError(t, co.handleStateChange(t.Context(), recovery))
	require.Equal(t, config.StateNormal, cf.GetInfo().State)
}

func TestNextGenGCWorkerMergesUndrainedRefreshes(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		manager := gc.NewMockManager(ctrl)
		co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
		co.lastTickTime = time.Now()
		a := common.KeyspaceMeta{ID: 1, Name: "a"}
		b := common.KeyspaceMeta{ID: 2, Name: "b"}
		for _, meta := range []common.KeyspaceMeta{a, b} {
			id := common.NewChangeFeedIDWithName("feed", meta.Name)
			db.AddStoppedChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
				ChangefeedID: id, KeyspaceID: meta.ID, State: config.StateStopped, Config: config.GetDefaultReplicaConfig(),
			}, 100, false))
		}
		ticks := make(chan time.Time)
		refreshed := make(chan map[uint32]keyspaceGCRefresh, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go co.runGC(ctx, ticks, refreshed)
		for _, pair := range [][2]common.KeyspaceMeta{{a, b}, {b, a}} {
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), pair[0], uint64(99)).Return(true, nil)
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), pair[1], uint64(99)).Return(false, context.DeadlineExceeded)
			ticks <- time.Now()
			synctest.Wait()
		}
		want := keyspaceGCRefresh{barrierTS: 99, protected: true}
		require.Equal(t, map[uint32]keyspaceGCRefresh{a.ID: want, b.ID: want}, <-refreshed)
	})
}

func TestNextGenCoordinatorGCManagerHandoff(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	oldClock, _ := appcontext.TryGetService[pdutil.Clock](appcontext.DefaultPDClock)
	appcontext.SetService(appcontext.DefaultPDClock, pdutil.NewClock4Test())
	t.Cleanup(func() { appcontext.SetService(appcontext.DefaultPDClock, oldClock) })
	t.Run("deleted keyspace", func(t *testing.T) {
		lookups := 0
		pd := &gc.MockPDClient{
			GetAllKeyspacesFunc: func(context.Context, uint32, uint32) ([]*keyspacepb.KeyspaceMeta, error) {
				lookups++
				if lookups == 1 {
					return nil, context.DeadlineExceeded
				}
				return nil, nil
			},
		}
		backend := mock_changefeed.NewMockBackend(gomock.NewController(t))
		co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewManager("shared", pd))
		id := common.NewChangeFeedIDWithName("feed", "deleted")
		db.AddStoppedChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
			ChangefeedID: id, KeyspaceID: 42, State: config.StateStopped, Config: config.GetDefaultReplicaConfig(),
		}, 100, false))
		db.StopByChangefeedID(id, true)
		// Retry the timeout, then stop once PD confirms the keyspace is gone.
		for _, want := range []int{1, 2, 2} {
			require.NoError(t, co.updateGCSafepoint(t.Context()))
			require.Equal(t, want, lookups)
		}
	})
	for _, legacy := range []bool{false, true} {
		for _, scope := range []string{"keyspace_level", "unified"} {
			t.Run(fmt.Sprintf("%s/legacy=%t", scope, legacy), func(t *testing.T) {
				original := config.GetGlobalServerConfig()
				cfg := original.Clone()
				cfg.EnableLegacySafePoint = legacy
				config.StoreGlobalServerConfig(cfg)
				t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
				ctrl := gomock.NewController(t)
				pd := &gc.MockPDClient{}
				const ks = uint32(42)
				lookups := 0
				pd.GetAllKeyspacesFunc = func(context.Context, uint32, uint32) ([]*keyspacepb.KeyspaceMeta, error) {
					lookups++
					return []*keyspacepb.KeyspaceMeta{{
						Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ks}, Config: map[string]string{"gc_management_type": scope},
					}}, nil
				}
				native := tikv.NewMockPD(nil).GetGCStatesClient(ks)
				pd.GetGCStatesClientFunc = func(uint32) pdgc.GCStatesClient { return native }
				records := make(map[string]uint64)
				pd.SetServiceSafePointV2Func = func(_ context.Context, _ uint32, id string, _ int64, ts uint64) (uint64, error) {
					records[id] = ts
					return ts, nil
				}
				pd.GetMinServiceSafePointV2Func = func(context.Context, uint32) (uint64, error) { return 50, nil }
				pd.DeleteServiceSafePointV2Func = func(_ context.Context, _ uint32, id string) (uint64, error) {
					delete(records, id)
					return 0, nil
				}
				backend := mock_changefeed.NewMockBackend(ctrl)
				co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewManager("shared", pd))
				co.gcCleaner = gccleaner.New(pd)
				id := common.NewChangeFeedIDWithName("feed", "ks")
				info := &config.ChangeFeedInfo{
					ChangefeedID: id, KeyspaceID: ks, StartTs: 100,
					State: config.StateStopped, Config: config.GetDefaultReplicaConfig(), SinkURI: "blackhole://",
				}
				backend.EXPECT().CreateChangefeed(gomock.Any(), info).Return(nil)
				require.NoError(t, gc.EnsureChangefeedStartTsSafety(t.Context(), pd, "creating", ks, 3600, 100))
				require.NoError(t, co.CreateChangefeed(t.Context(), info, "creating"))
				require.NoError(t, co.updateGCSafepoint(t.Context()))
				// PendingLen excludes in-flight requests. Wait for the worker
				// to finish its PD call before canceling it.
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					go func() { _ = co.gcCleaner.Run(ctx) }()
					synctest.Wait()
					require.Zero(t, co.gcCleaner.PendingLen())
				})
				db.StopByChangefeedID(id, true)
				require.NoError(t, co.updateGCSafepoint(t.Context()))
				require.Equal(t, 1, lookups)
				if legacy {
					require.NotContains(t, records, "creating")
					_, retained := records["shared"]
					require.Equal(t, scope == "unified", retained)
				} else {
					tmp, err := native.DeleteGCBarrier(t.Context(), "creating")
					require.NoError(t, err)
					require.Nil(t, tmp)
					shared, err := native.DeleteGCBarrier(t.Context(), "shared")
					require.NoError(t, err)
					require.Equal(t, scope == "unified", shared != nil)
				}
			})
		}
	}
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
				ChangefeedID: id, KeyspaceID: keyspace.ID, State: state, Config: config.GetDefaultReplicaConfig(),
			}
			if state == config.StateFailed {
				info.Error = &config.RunningError{Code: string(errors.ErrGCTTLExceeded.ID())}
			}
			// The first tick sees a terminal feed loaded after a restart.
			// A second keyspace finishes after its first successful refresh.
			db.AddStoppedChangefeed(changefeed.NewChangefeed(id, info, 100, false))
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).Return(nil)
			activeID := common.NewChangeFeedIDWithName("active", "other")
			other := common.KeyspaceMeta{ID: 2, Name: activeID.Keyspace()}
			active := changefeed.NewChangefeed(activeID, &config.ChangeFeedInfo{
				ChangefeedID: activeID, KeyspaceID: other.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
			}, 100, false)
			db.AddAbsentChangefeed(active)
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), other, uint64(99)).Return(true, nil)
			manager.EXPECT().CheckStaleCheckpointTs(other.ID, activeID, uint64(100)).Return(nil)
			require.NoError(t, co.updateGCSafepoint(t.Context()))

			terminal, err := active.GetInfo().Clone()
			require.NoError(t, err)
			terminal.State, terminal.Error = state, info.Error
			active.SetInfo(terminal)
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), other).Return(nil)
			require.NoError(t, co.updateGCSafepoint(t.Context()))
			// Neither idle keyspace should be deleted twice.
			require.NoError(t, co.updateGCSafepoint(t.Context()))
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
		// A new coordinator can inherit the PD barrier and lose the last feed
		// before its first refresh. There is no previous tick to diff against.
		keyspace := common.KeyspaceMeta{ID: 1, Name: cfID.Keyspace()}
		gcManager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).DoAndReturn(func(context.Context, common.KeyspaceMeta) error {
			deleted.Store(true)
			return nil
		})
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
	// Removal must wake the worker without any periodic ticks.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		co.runGC(ctx, nil, make(chan map[uint32]keyspaceGCRefresh, 1))
	}()
	defer func() { cancel(); <-done }()
	require.Eventually(t, deleted.Load, time.Second, time.Millisecond)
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
	id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	keyspace := common.KeyspaceMeta{ID: 1, Name: id.Keyspace()}
	feed := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, KeyspaceID: keyspace.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
	}, 100, false)
	db.AddReplicatingMaintainer(feed, "node1")
	backend.EXPECT().SetChangefeedProgress(gomock.Any(), id, config.ProgressRemoving).Return(nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started, release := make(chan struct{}), make(chan struct{})
	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace, uint64(99)).
		DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta, _ uint64) (bool, error) {
			close(started)
			select {
			case <-release:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		})
	refreshDone := make(chan error, 1)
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
		_, err := co.RemoveChangefeed(ctx, id)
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

	manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).Return(nil)
	close(release)
	require.NoError(t, <-refreshDone)
	_, err := co.updateAllKeyspaceGcBarriers(ctx)
	require.NoError(t, err)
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
