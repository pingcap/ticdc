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
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/coordinator/changefeed"
<<<<<<< HEAD
	mock_changefeed "github.com/pingcap/ticdc/coordinator/changefeed/mock"
	"github.com/pingcap/ticdc/coordinator/gccleaner"
	"github.com/pingcap/ticdc/coordinator/operator"
=======
	"github.com/pingcap/ticdc/heartbeatpb"
>>>>>>> d5eca774c (coordinator: remove stale Next-Gen keyspace GC protection (#7101))
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
)

<<<<<<< HEAD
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

		gcCleaner: gccleaner.New(nil, "test-gc-service"),
	}
	return co, changefeedDB
}

func TestCreateChangefeedDoesNotUpdateGCSafepoint(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	gcManager := gc.NewMockManager(ctrl)

	co, changefeedDB := newTestCoordinatorWithGCManager(t, backend, gcManager)

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{
		ChangefeedID: cfID,
		StartTs:      100,
		State:        config.StateNormal,
		Config:       config.GetDefaultReplicaConfig(),
		SinkURI:      "kafka://127.0.0.1:9092",
		KeyspaceID:   1,
=======
func TestCreateChangefeedDoesNotUpdateGCSafepoint(t *testing.T) {
	for _, state := range []config.FeedState{config.StateNormal, config.StateStopped} {
		t.Run(string(state), func(t *testing.T) {
			// The strict GC mock has no expectations until the periodic tick.
			co, changefeedDB, backend, _ := newGCTestCoordinator(t)
			meta := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
			info := newGCFeedInfo(meta, "test", state, 100)
			cfID := info.ChangefeedID
			backend.EXPECT().CreateChangefeed(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, saved *config.ChangeFeedInfo) error {
					require.Equal(t, state, saved.State)
					require.Equal(t, uint64(100), saved.StartTs)
					return nil
				}).Times(1)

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
			require.Equal(t, info.StartTs, changefeedDB.CalculateKeyspaceGCBarrier()[meta])
			require.Equal(t, 1, co.gcCleaner.PendingLen())
			if state == config.StateStopped {
				cf := changefeedDB.GetByID(cfID)
				expectResumeChangefeed(t, backend, cfID, cf, info.StartTs)
				require.NoError(t, co.ResumeChangefeed(context.Background(), cfID, info.StartTs, false, "test-resume"))
				// Resume must preserve the still-pending create attempt as well.
				require.Equal(t, 2, co.gcCleaner.PendingLen())
				require.Equal(t, config.StateNormal, cf.GetInfo().State)
				require.Equal(t, info.StartTs, cf.GetStatus().CheckpointTs)
				require.Equal(t, 0, changefeedDB.GetStoppedSize())
				require.Equal(t, 1, changefeedDB.GetAbsentSize())
			}
		})
>>>>>>> d5eca774c (coordinator: remove stale Next-Gen keyspace GC protection (#7101))
	}

	backend.EXPECT().CreateChangefeed(gomock.Any(), gomock.Any()).Return(nil).Times(1)

	if kerneltype.IsClassic() {
		gcManager.EXPECT().
			TryUpdateServiceGCSafepoint(gomock.Any(), gomock.Any()).
			Times(0)
	} else {
		gcManager.EXPECT().
			TryUpdateKeyspaceGCBarrier(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Times(0)
	}

	require.NoError(t, co.CreateChangefeed(context.Background(), info))
	require.Equal(t, 1, changefeedDB.GetAbsentSize())
	require.Equal(t, 0, changefeedDB.GetStoppedSize())
	require.Equal(t, 1, co.gcCleaner.PendingLen())
}

<<<<<<< HEAD
func TestUpdateGCSafepointCallsGCManagerUpdate(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	gcManager := gc.NewMockManager(ctrl)

	co, changefeedDB := newTestCoordinatorWithGCManager(t, backend, gcManager)

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{
		ChangefeedID: cfID,
		StartTs:      100,
		State:        config.StateNormal,
		Config:       config.GetDefaultReplicaConfig(),
		SinkURI:      "kafka://127.0.0.1:9092",
		KeyspaceID:   1,
	}

	if kerneltype.IsClassic() {
		gcManager.EXPECT().
			TryUpdateServiceGCSafepoint(gomock.Any(), common.Ts(info.StartTs-1)).
			Return(nil).Times(1)
	} else {
		gcManager.EXPECT().
			TryUpdateKeyspaceGCBarrier(gomock.Any(), gomock.Any(), gomock.Any(), common.Ts(info.StartTs-1)).
			Return(nil).Times(1)
	}
	gcManager.EXPECT().
		CheckStaleCheckpointTs(info.KeyspaceID, cfID, info.StartTs).
		Return(nil).Times(1)

	changefeedDB.AddAbsentChangefeed(changefeed.NewChangefeed(cfID, info, info.StartTs, true))

	require.NoError(t, co.updateGCSafepoint(context.Background()))

	require.Equal(t, 1, changefeedDB.GetAbsentSize())
	require.Equal(t, 0, changefeedDB.GetStoppedSize())
	cf := changefeedDB.GetByID(cfID)
	require.NotNil(t, cf)
	require.Equal(t, config.StateNormal, cf.GetInfo().State)
	require.Nil(t, cf.GetInfo().Error)
}

func TestUpdateGCSafepointChecksFailedChangefeedGCTTL(t *testing.T) {
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	gcManager := gc.NewMockManager(ctrl)

	co, changefeedDB := newTestCoordinatorWithGCManager(t, backend, gcManager)
	co.changefeedChangeCh = make(chan []*changefeedChange, 1)

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	checkpointTs := common.Ts(100)
	info := &config.ChangeFeedInfo{
		ChangefeedID: cfID,
		State:        config.StateFailed,
		Error: &config.RunningError{
			Code: string(errors.ErrToTLSConfigFailed.ID()),
		},
		Config:     config.GetDefaultReplicaConfig(),
		SinkURI:    "kafka://127.0.0.1:9092",
		KeyspaceID: 1,
	}
	changefeedDB.AddStoppedChangefeed(changefeed.NewChangefeed(cfID, info, checkpointTs, false))

	if kerneltype.IsClassic() {
		gcManager.EXPECT().
			TryUpdateServiceGCSafepoint(gomock.Any(), checkpointTs-1).
			Return(nil).Times(1)
	} else {
		gcManager.EXPECT().
			TryUpdateKeyspaceGCBarrier(gomock.Any(), info.KeyspaceID, cfID.Keyspace(), checkpointTs-1).
			Return(nil).Times(1)
	}
	ttlErr := errors.ErrGCTTLExceeded.GenWithStackByArgs(checkpointTs, cfID)
	gcManager.EXPECT().
		CheckStaleCheckpointTs(info.KeyspaceID, cfID, checkpointTs).
		Return(ttlErr).Times(1)

	require.NoError(t, co.updateGCSafepoint(context.Background()))

	select {
	case changes := <-co.changefeedChangeCh:
		require.Len(t, changes, 1)
		require.Equal(t, config.StateFailed, changes[0].state)
		require.Equal(t, ChangeState, changes[0].changeType)
		require.Equal(t, string(errors.ErrGCTTLExceeded.ID()), changes[0].err.Code)
	default:
		require.FailNow(t, "expected gc ttl state change")
=======
// TestPausedCreationFirstBootstrap verifies that resume, persistence round trips,
// stale owners and failed acknowledgements cannot lose fresh-start semantics.
func TestPausedCreationFirstBootstrap(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			co, db, backend, _ := newGCTestCoordinator(t)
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
>>>>>>> d5eca774c (coordinator: remove stale Next-Gen keyspace GC protection (#7101))
	}
}
