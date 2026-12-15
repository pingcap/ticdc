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
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/pingcap/ticdc/utils/threadpool"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/constants"
	"go.uber.org/atomic"
	"golang.org/x/sync/semaphore"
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

		gcCleaner:     gccleaner.New(nil),
		gcCleanupCh:   make(chan struct{}, 1),
		classicGCLock: semaphore.NewWeighted(1),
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
					Return(true, nil).Times(1)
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
			Return(true, nil).Times(1)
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

func TestClassicGCCleanupCanTimeOutWaitingForRefresh(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		co, _ := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), gc.NewMockManager(ctrl))
		require.NoError(t, co.classicGCLock.Acquire(context.Background(), 1))
		defer co.classicGCLock.Release(1)
		ctx, cancel := context.WithTimeout(context.Background(), gcBarrierCleanupTimeout)
		defer cancel()
		require.ErrorIs(t, co.deleteGlobalGCSafepointIfUnused(ctx), context.DeadlineExceeded)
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
		require.ErrorIs(t, co.updateGCSafepoint(ctx), context.DeadlineExceeded)
		require.True(t, co.controller.apiLock.TryLock(), "timed out cleanup still holds the API lock")
		co.controller.apiLock.Unlock()
		require.NoError(t, co.updateGCSafepoint(ctx))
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

	manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil)
	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}, uint64(99)).Return(true, nil)
	written, err := co.updateAllKeyspaceGcBarriers(context.Background())
	require.NoError(t, err)
	require.Equal(t, map[uint32]uint64{keyspace.ID: 99}, written)

	manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil)
	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}, uint64(99)).Return(false, context.DeadlineExceeded)
	written, err = co.updateAllKeyspaceGcBarriers(context.Background())
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, written)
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
			written, err := co.updateGCScopeBarriers(context.Background(), checkpoints, make(map[uint32]gcScopeResolution))
			require.NoError(t, err)
			require.Equal(t, map[uint32]uint64{first.ID: 99, second.ID: 99}, written)

			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), constants.NullKeyspaceID, order, uint64(99)).Return(false, context.DeadlineExceeded)
			written, err = co.updateGCScopeBarriers(context.Background(), checkpoints, make(map[uint32]gcScopeResolution))
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Empty(t, written)

			for _, secondScopeErr := range []error{nil, nil, context.DeadlineExceeded} {
				manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), first.ID).Return(uint32(0), context.DeadlineExceeded)
				manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), second.ID).Return(constants.NullKeyspaceID, secondScopeErr)
				manager.EXPECT().RenewSharedGCBarrier(gomock.Any()).Return(nil)
				written, err = co.updateGCScopeBarriers(context.Background(), checkpoints, make(map[uint32]gcScopeResolution))
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Empty(t, written)
			}
		})
	}
}

func TestNextGenGCScopeCleanupWithAnotherActiveKeyspace(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	removed := common.KeyspaceMeta{ID: 1, Name: "removed"}
	active := common.KeyspaceMeta{ID: 2, Name: "active"}
	for _, test := range []struct {
		name         string
		removedScope uint32
		activeScope  uint32
		shouldDelete bool
	}{
		{name: "independent", removedScope: removed.ID, activeScope: active.ID, shouldDelete: true},
		{name: "unified", removedScope: constants.NullKeyspaceID, activeScope: constants.NullKeyspaceID},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, periodic := range []bool{false, true} {
				name := "on removal"
				if periodic {
					name = "periodic"
				}
				t.Run(name, func(t *testing.T) {
					ctrl := gomock.NewController(t)
					manager := gc.NewMockManager(ctrl)
					co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
					co.removedGCKeyspaces = map[common.KeyspaceMeta]struct{}{removed: {}}
					id := common.NewChangeFeedIDWithName("feed", active.Name)
					db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
						ChangefeedID: id, KeyspaceID: active.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
					}, 100, false))
					manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), active.ID).Return(test.activeScope, nil)
					manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), removed.ID).Return(test.removedScope, nil)
					if test.shouldDelete {
						manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), test.removedScope, []common.KeyspaceMeta{removed}).Return(nil)
					}
					if periodic {
						manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), test.activeScope, []common.KeyspaceMeta{active}, uint64(99)).Return(true, nil)
						written, err := co.updateAllKeyspaceGcBarriers(context.Background())
						require.NoError(t, err)
						require.Equal(t, map[uint32]uint64{active.ID: 99}, written)
					} else {
						co.cleanupGCBarriers(context.Background())
					}
					_, pending := co.knownKeyspaceGCBarriers[removed]
					require.Equal(t, !test.shouldDelete, pending)
				})
			}
		})
	}
}

func TestNextGenSharedGCScopeCleanupWaitsForLastChangefeed(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	ctrl := gomock.NewController(t)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
	first := common.KeyspaceMeta{ID: 1, Name: "removed-first"}
	second := common.KeyspaceMeta{ID: 2, Name: "removed-second"}
	active := common.KeyspaceMeta{ID: 3, Name: "active"}
	co.knownKeyspaceGCBarriers = map[common.KeyspaceMeta]*uint32{first: nil, second: nil}
	id := common.NewChangeFeedIDWithName("feed", active.Name)
	info := &config.ChangeFeedInfo{
		ChangefeedID: id, KeyspaceID: active.ID, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
	}
	feed := changefeed.NewChangefeed(id, info, 100, false)
	db.AddAbsentChangefeed(feed)

	resolve := func(keyspace common.KeyspaceMeta) {
		manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).DoAndReturn(func(context.Context, uint32) (uint32, error) {
			require.True(t, co.controller.apiLock.TryLock(), "scope discovery holds the API lock")
			co.controller.apiLock.Unlock()
			return constants.NullKeyspaceID, nil
		})
	}
	for _, keyspace := range []common.KeyspaceMeta{first, second, active} {
		resolve(keyspace)
	}
	manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), constants.NullKeyspaceID, []common.KeyspaceMeta{active}, uint64(99)).Return(true, nil)
	_, err := co.updateAllKeyspaceGcBarriers(context.Background())
	require.NoError(t, err)
	require.Len(t, co.knownKeyspaceGCBarriers, 3)

	finished, err := info.Clone()
	require.NoError(t, err)
	finished.State = config.StateFinished
	feed.SetInfo(finished)
	for _, keyspace := range []common.KeyspaceMeta{first, second, active} {
		resolve(keyspace)
	}
	manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), constants.NullKeyspaceID, gomock.InAnyOrder([]common.KeyspaceMeta{first, second, active})).Return(nil)
	_, err = co.updateAllKeyspaceGcBarriers(context.Background())
	require.NoError(t, err)
	require.Empty(t, co.knownKeyspaceGCBarriers)
}

func TestNextGenGCCleanupRechecksScopeAfterFailedDelete(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	ctrl := gomock.NewController(t)
	manager := gc.NewMockManager(ctrl)
	co, _ := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
	removed := common.KeyspaceMeta{ID: 1, Name: "removed"}
	co.knownKeyspaceGCBarriers = map[common.KeyspaceMeta]*uint32{removed: nil}

	gomock.InOrder(
		manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), removed.ID).Return(removed.ID, nil),
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), removed.ID, []common.KeyspaceMeta{removed}).Return(context.DeadlineExceeded),
		manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), removed.ID).Return(constants.NullKeyspaceID, nil),
		manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), removed.ID).Return(constants.NullKeyspaceID, nil),
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), constants.NullKeyspaceID, []common.KeyspaceMeta{removed}).Return(nil),
	)
	ctx := context.Background()
	co.cleanupGCBarriers(ctx)
	require.Contains(t, co.knownKeyspaceGCBarriers, removed)
	co.cleanupGCBarriers(ctx)
	require.Contains(t, co.knownKeyspaceGCBarriers, removed)
	co.cleanupGCBarriers(ctx)
	require.Empty(t, co.knownKeyspaceGCBarriers)
}

func TestNextGenGCCleanupRechecksChangefeedsBeforeDelete(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	ctrl := gomock.NewController(t)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, mock_changefeed.NewMockBackend(ctrl), manager)
	removed := common.KeyspaceMeta{ID: 1, Name: "removed"}
	co.knownKeyspaceGCBarriers = map[common.KeyspaceMeta]*uint32{removed: nil}
	manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), removed.ID).DoAndReturn(func(context.Context, uint32) (uint32, error) {
		// A logical keyspace can be redirected to shared GC by PD after discovery.
		// A newly added changefeed in another keyspace must also guard the deletion.
		id := common.NewChangeFeedIDWithName("feed", "active")
		db.AddAbsentChangefeed(changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
			ChangefeedID: id, KeyspaceID: 2, State: config.StateNormal, Config: config.GetDefaultReplicaConfig(),
		}, 100, false))
		return removed.ID, nil
	})
	co.cleanupGCBarriers(context.Background())
	require.Contains(t, co.knownKeyspaceGCBarriers, removed)
}

func TestNextGenGCCleanupMakesProgressWhenScopeDiscoveryTimesOut(t *testing.T) {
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
		co.knownKeyspaceGCBarriers = map[common.KeyspaceMeta]*uint32{first: nil, slow: nil, last: nil}

		for _, ready := range []common.KeyspaceMeta{first, last} {
			gomock.InOrder(
				manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), ready.ID).Return(ready.ID, nil),
				manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), slow.ID).
					DoAndReturn(func(ctx context.Context, _ uint32) (uint32, error) {
						<-ctx.Done()
						return 0, ctx.Err()
					}),
				manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), ready.ID, []common.KeyspaceMeta{ready}).
					DoAndReturn(func(ctx context.Context, _ uint32, _ []common.KeyspaceMeta) error {
						return ctx.Err()
					}),
			)
			co.cleanupGCBarriers(context.Background())
			require.NotContains(t, co.knownKeyspaceGCBarriers, ready)
			require.Contains(t, co.knownKeyspaceGCBarriers, slow)
		}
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
			require.Equal(t, gcID, id)
			require.EqualValues(t, gc.ChangefeedResumeGCTTL, ttl)
			require.EqualValues(t, 200, ts)
			protected = true
			return ts - 1, nil
		},
		GetGCStatesClientFunc: func(keyspaceID uint32) pdgc.GCStatesClient {
			require.EqualValues(t, 1, keyspaceID)
			return resumeGCStatesClient{setBarrier: func(id string, ts uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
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
			manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil)
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}).Return(nil)
			_, err = co.updateAllKeyspaceGcBarriers(ctx)
			require.NoError(t, err)
			require.Empty(t, co.knownKeyspaceGCBarriers)

			// A new owner can retry cleanup using the restored terminal feed.
			co.knownKeyspaceGCBarriers = nil
			manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil)
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}).Return(nil)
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
			gcManager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil),
			gcManager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}).Return(context.DeadlineExceeded),
			gcManager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil),
			gcManager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}).Return(nil),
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
		manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).
			DoAndReturn(func(ctx context.Context, _ uint32) (uint32, error) { return keyspace.ID, blockRefresh(ctx) }),
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}, uint64(99)).Return(true, nil),
		manager.EXPECT().ResolveKeyspaceGCScope(gomock.Any(), keyspace.ID).Return(keyspace.ID, nil),
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace.ID, []common.KeyspaceMeta{keyspace}).
			DoAndReturn(func(ctx context.Context, _ uint32, _ []common.KeyspaceMeta) error {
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
