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
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/stretchr/testify/require"
	"github.com/tikv/pd/client/constants"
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

		gcCleaner: gccleaner.New(nil),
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
					TryUpdateKeyspaceGCBarrier(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					Times(0)
			}

			require.NoError(t, co.CreateChangefeed(context.Background(), info))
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
				require.NoError(t, co.ResumeChangefeed(context.Background(), cfID, 0, false, ""))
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
		pendingCleanup        int
	}{
		{name: "ordinary resume", resumeCheckpointTs: checkpointTs, pendingCleanup: 1},
		{name: "overwrite resume", resumeCheckpointTs: checkpointTs + 10, overwriteCheckpointTs: true, pendingCleanup: 1},
		{name: "no temporary protection"},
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
			expectResumeChangefeed(t, backend, id, cf, max(checkpointTs, test.resumeCheckpointTs))

			var serviceID string
			if test.resumeCheckpointTs != 0 {
				serviceID = "test-gc-service-resuming-default_resume-attempt"
			}
			require.NoError(t, co.ResumeChangefeed(context.Background(), id, test.resumeCheckpointTs, test.overwriteCheckpointTs, serviceID))
			require.Equal(t, test.pendingCleanup, co.gcCleaner.PendingLen())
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
					Return(nil).Times(1)
			} else {
				gcManager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), info.KeyspaceID).Return(info.KeyspaceID, nil)
				gcManager.EXPECT().
					TryUpdateKeyspaceGCBarrier(gomock.Any(), info.KeyspaceID, []common.KeyspaceMeta{{ID: info.KeyspaceID, Name: cfID.Keyspace()}}, info.StartTs-1).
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
	co.changefeedChangeCh = make(chan []*changefeedChange, 1)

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
			Return(nil).Times(1)
	} else {
		gcManager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), info.KeyspaceID).Return(info.KeyspaceID, nil)
		gcManager.EXPECT().
			TryUpdateKeyspaceGCBarrier(gomock.Any(), info.KeyspaceID, []common.KeyspaceMeta{{ID: info.KeyspaceID, Name: cfID.Keyspace()}}, checkpointTs-1).
			Return(true, nil).Times(1)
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
	}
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
	manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), uint64(199)).DoAndReturn(func(context.Context, uint64) error {
		close(refreshStarted)
		return nil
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
	go func() { refreshed <- co.updateGlobalGcSafepoint(ctx) }()
	select {
	case <-refreshStarted:
		t.Fatal("refresh reached PD before the previous deletion completed")
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseDelete)
	require.NoError(t, <-deleted)
	require.NoError(t, <-refreshed)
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

	manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil)
	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}, uint64(99)).Return(true, nil)
	blocked, err := co.updateAllKeyspaceGcBarriers(context.Background())
	require.NoError(t, err)
	require.Empty(t, blocked)

	manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil)
	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}, uint64(99)).Return(false, context.DeadlineExceeded)
	blocked, err = co.updateAllKeyspaceGcBarriers(context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Contains(t, blocked, keyspace.ID)
}

func TestNextGenSharedGCScopeUsesMinimumCheckpoint(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	first := common.KeyspaceMeta{ID: 1, Name: "first"}
	second := common.KeyspaceMeta{ID: 2, Name: "second"}
	for _, order := range [][]common.KeyspaceMeta{{first, second}, {second, first}} {
		t.Run(order[0].Name+" first", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			manager := gc.NewMockManager(ctrl)
			co, _ := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
			for _, keyspace := range order {
				manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(constants.NullKeyspaceID, nil).Times(2)
			}
			checkpoints := func(yield func(common.KeyspaceMeta, uint64) bool) {
				for _, keyspace := range order {
					if !yield(keyspace, uint64(keyspace.ID)*100) {
						return
					}
				}
			}
			update := manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), constants.NullKeyspaceID, order, uint64(99))
			update.Return(true, nil)
			blocked, err := co.updateGCScopeBarriers(context.Background(), checkpoints)
			require.NoError(t, err)
			require.Empty(t, blocked)

			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), constants.NullKeyspaceID, order, uint64(99)).Return(false, context.DeadlineExceeded)
			blocked, err = co.updateGCScopeBarriers(context.Background(), checkpoints)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, map[uint32]struct{}{first.ID: {}, second.ID: {}}, blocked)

			manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), first.ID).Return(uint32(0), context.DeadlineExceeded)
			manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), second.ID).Return(constants.NullKeyspaceID, nil)
			blocked, err = co.updateGCScopeBarriers(context.Background(), checkpoints)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, map[uint32]struct{}{first.ID: {}, second.ID: {}}, blocked)
		})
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
				ChangefeedID: id, KeyspaceID: keyspace.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
			}
			cf := changefeed.NewChangefeed(id, info, 100, false)
			db.AddAbsentChangefeed(cf)
			ctx := context.Background()
			manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil)
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}, uint64(99)).Return(true, nil)
			_, err := co.updateAllKeyspaceGcBarriers(ctx)
			require.NoError(t, err)

			terminal, err := info.Clone()
			require.NoError(t, err)
			terminal.State = state
			if state == config.StateFailed {
				terminal.Error = &config.RunningError{Code: string(errors.ErrGCTTLExceeded.ID())}
			}
			cf.SetInfo(terminal)
			manager.EXPECT().TryDeleteKeyspaceGCBarrier(gomock.Any(), keyspace, gomock.Len(0)).Return(true, nil)
			_, err = co.updateAllKeyspaceGcBarriers(ctx)
			require.NoError(t, err)
			require.Empty(t, co.knownKeyspaceGCBarriers)

			// A new owner can retry cleanup using the restored terminal feed.
			co.knownKeyspaceGCBarriers = nil
			manager.EXPECT().TryDeleteKeyspaceGCBarrier(gomock.Any(), keyspace, gomock.Len(0)).Return(true, nil)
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
	if kerneltype.IsClassic() {
		gcManager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).Return(nil)
	} else {
		otherID := common.NewChangeFeedIDWithName("other-feed", "other-keyspace")
		other := changefeed.NewChangefeed(otherID, &config.ChangeFeedInfo{
			ChangefeedID: otherID,
			KeyspaceID:   2,
			Config:       config.GetDefaultReplicaConfig(),
			State:        config.StateNormal,
			SinkURI:      "mysql://127.0.0.1:3306",
		}, 201, true)
		changefeedDB.AddReplicatingMaintainer(other, "node1")
		keyspace := common.KeyspaceMeta{ID: 1, Name: cfID.Keyspace()}
		otherKeyspace := common.KeyspaceMeta{ID: 2, Name: otherID.Keyspace()}
		protected := map[uint32]struct{}{2: {}}
		gomock.InOrder(
			gcManager.EXPECT().TryDeleteKeyspaceGCBarrier(gomock.Any(), keyspace, protected).Return(false, context.DeadlineExceeded),
			gcManager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), otherKeyspace.ID).Return(otherKeyspace.ID, nil),
			gcManager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), otherKeyspace.ID, []common.KeyspaceMeta{otherKeyspace}, uint64(200)).Return(true, nil),
			gcManager.EXPECT().TryDeleteKeyspaceGCBarrier(gomock.Any(), keyspace, protected).Return(true, nil),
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
	if kerneltype.IsNextGen() {
		_, err := co.updateAllKeyspaceGcBarriers(context.Background())
		require.NoError(t, err)
		require.NotContains(t, co.knownKeyspaceGCBarriers, common.KeyspaceMeta{ID: 1, Name: cfID.Keyspace()})
	}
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
			gcManager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), newInfo.StartTs-1).Return(nil)
		} else {
			gcManager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), newInfo.KeyspaceID).Return(newInfo.KeyspaceID, nil)
			gcManager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), newInfo.KeyspaceID, []common.KeyspaceMeta{{ID: newInfo.KeyspaceID, Name: newID.Keyspace()}}, newInfo.StartTs-1).Return(true, nil)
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

		require.NoError(t, co.CreateChangefeed(context.Background(), newInfo))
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
			require.NoError(t, co.ResumeChangefeed(context.Background(), id, 0, false, ""))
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
