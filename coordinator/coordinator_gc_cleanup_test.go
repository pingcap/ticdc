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
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"go.uber.org/atomic"
)

func setTestService[T any](t *testing.T, name string, service T) {
	t.Helper()
	previous, exists := appcontext.TryGetService[any](name)
	if exists {
		_, ok := previous.(T)
		require.True(t, ok, "unexpected %s service type %T", name, previous)
	}
	appcontext.SetService(name, service)
	t.Cleanup(func() { appcontext.SetService(name, previous) })
}

func newTestCoordinatorWithGCManager(
	t *testing.T,
	backend *mock_changefeed.MockBackend,
	gcManager gc.Manager,
) (*coordinator, *changefeed.ChangefeedDB) {
	t.Helper()

	nodeManager := watcher.NewNodeManager(nil, nil)
	setTestService[messaging.MessageCenter](t, appcontext.MessageCenter, messaging.NewMockMessageCenter())
	setTestService(t, watcher.NodeManagerName, nodeManager)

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
		controller:     controller,
		backend:        backend,
		gcManager:      gcManager,
		gcLock:         make(chan struct{}, 1),
		gcTickInterval: time.Minute,
		lastTickTime:   time.Now(),
		pdClock:        pdutil.NewClock4Test(),

		gcCleaner:   gccleaner.New(nil),
		gcCleanupCh: make(chan struct{}, 1),
	}
	return co, changefeedDB
}

func newGCTestCoordinator(t *testing.T) (*coordinator, *changefeed.ChangefeedDB, *mock_changefeed.MockBackend, *gc.MockManager) {
	t.Helper()
	ctrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(ctrl)
	manager := gc.NewMockManager(ctrl)
	co, db := newTestCoordinatorWithGCManager(t, backend, manager)
	return co, db, backend, manager
}

func newGCFeedInfo(meta common.KeyspaceMeta, name string, state config.FeedState, startTs uint64) *config.ChangeFeedInfo {
	return &config.ChangeFeedInfo{
		ChangefeedID: common.NewChangeFeedIDWithName(name, meta.Name), KeyspaceID: meta.ID,
		Epoch: 1, State: state, StartTs: startTs, Config: config.GetDefaultReplicaConfig(), SinkURI: "mysql://127.0.0.1:3306",
	}
}

func newGCFeed(meta common.KeyspaceMeta, name string, state config.FeedState, checkpoint uint64) *changefeed.Changefeed {
	info := newGCFeedInfo(meta, name, state, 0)
	if state == config.StateFailed {
		info.Error = &config.RunningError{Code: string(errors.ErrTableRouteConflict.ID())}
	}
	return changefeed.NewChangefeed(info.ChangefeedID, info, checkpoint, false)
}

func addGCFeed(db *changefeed.ChangefeedDB, meta common.KeyspaceMeta, name string, state config.FeedState, checkpoint uint64) *changefeed.Changefeed {
	cf := newGCFeed(meta, name, state, checkpoint)
	if state == config.StateNormal {
		db.AddAbsentChangefeed(cf)
	} else {
		db.AddStoppedChangefeed(cf)
	}
	return cf
}

// Call inside synctest so the coordinator stops before the test leaves the bubble.
func runTestCoordinator(t *testing.T, co *coordinator) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- co.run(t.Context()) }()
	t.Cleanup(func() { require.ErrorIs(t, <-done, context.Canceled) })
	synctest.Wait()
}

func TestUpdateGCSafepointCallsGCManagerUpdate(t *testing.T) {
	for _, state := range []config.FeedState{config.StateNormal, config.StateStopped, config.StateFailed} {
		t.Run(string(state), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				co, db, backend, manager := newGCTestCoordinator(t)
				meta := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
				cf := addGCFeed(db, meta, "feed", state, 100)
				if kerneltype.IsClassic() {
					manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), uint64(99)).Return(true, nil)
				} else {
					manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), meta, uint64(99)).Return(true, nil)
				}
				var checkErr error
				if state == config.StateFailed {
					// A non-GC failure still needs protection until its GC TTL expires.
					checkErr = errors.ErrGCTTLExceeded.GenWithStackByArgs(100, cf.ID)
					backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(100), config.ProgressStopping).Return(nil)
				}
				manager.EXPECT().CheckStaleCheckpointTs(meta.ID, cf.ID, uint64(100)).Return(checkErr)
				runTestCoordinator(t, co)
				synctest.Sleep(co.gcTickInterval)
				require.Equal(t, state, cf.GetInfo().State)
				if state == config.StateFailed {
					require.NotNil(t, cf.GetInfo().Error)
					require.Equal(t, string(errors.ErrGCTTLExceeded.ID()), cf.GetInfo().Error.Code)
				} else {
					require.Nil(t, cf.GetInfo().Error)
				}
			})
		})
	}
}

func TestGCDeletionDoesNotBlockCreateOrCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co, db, backend, manager := newGCTestCoordinator(t)
		co.changefeedChangeCh = make(chan []*changefeedChange, 1)
		meta := common.KeyspaceMeta{ID: 1, Name: "ks"}
		var deleting atomic.Bool
		block := func(ctx context.Context) error {
			deleting.Store(true)
			defer deleting.Store(false)
			<-ctx.Done()
			return ctx.Err()
		}
		if kerneltype.IsClassic() {
			manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(block)
		} else {
			addGCFeed(db, meta, "finished", config.StateFinished, 100)
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), meta).
				DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta) error { return block(ctx) })
		}
		runTestCoordinator(t, co)
		synctest.Sleep(co.gcTickInterval)
		require.True(t, deleting.Load(), "deletion did not start")
		require.True(t, co.controller.apiLock.TryLock(), "PD deletion held the global API lock")
		co.controller.apiLock.Unlock()
		info := newGCFeedInfo(meta, "new", config.StateNormal, 100)
		id := info.ChangefeedID
		backend.EXPECT().CreateChangefeed(gomock.Any(), info).Return(nil)
		require.NoError(t, co.CreateChangefeed(t.Context(), info, "new-protection"))
		cf := db.GetByID(id)
		backend.EXPECT().UpdateChangefeedCheckpointTs(gomock.Any(), map[common.ChangeFeedID]uint64{id: 200}).Return(nil)
		manager.EXPECT().CheckStaleCheckpointTs(meta.ID, id, uint64(200)).Return(nil)
		co.changefeedChangeCh <- []*changefeedChange{co.controller.updateChangefeedStatus(cf, id, &heartbeatpb.MaintainerStatus{CheckpointTs: 200}, cf.GetInfo().Epoch)}
		synctest.Wait()
		require.EqualValues(t, 200, cf.GetLastSavedCheckPointTs())
		require.True(t, deleting.Load(), "checkpoint was not saved until PD deletion returned")
		require.Equal(t, 1, co.gcCleaner.PendingLen())
	})
}

func TestUpdateGCSafepointDeletesServiceSafepointWhenNoChangefeed(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}

	co, _, _, gcManager := newGCTestCoordinator(t)

	gcManager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).Return(nil)
	require.NoError(t, co.updateGCSafepoint(t.Context()))
}

func TestGCUpdateWaitsForBootstrap(t *testing.T) {
	co, db, _, _ := newGCTestCoordinator(t)
	co.controller.initialized.Store(false)
	ctx := context.Background()
	require.NoError(t, co.updateGCSafepoint(ctx))

	// Loading only one feed must also leave the previous owner's GC protection in place.
	addGCFeed(db, common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}, "partially-loaded", config.StateNormal, 200)
	require.NoError(t, co.updateGCSafepoint(ctx))
}

// Start removal and let the test control when the stop operator completes.
func startGCRemoval(t *testing.T, ctx context.Context, co *coordinator, backend *mock_changefeed.MockBackend, cf *changefeed.Changefeed) <-chan error {
	t.Helper()
	backend.EXPECT().SetChangefeedProgress(gomock.Any(), cf.ID, config.ProgressRemoving).Return(nil)
	removed := make(chan error, 1)
	go func() {
		cp, err := co.RemoveChangefeed(ctx, cf.ID)
		if err == nil && cp != cf.GetStatus().CheckpointTs {
			t.Errorf("removed at checkpoint %d, want %d", cp, cf.GetStatus().CheckpointTs)
		}
		removed <- err
	}()
	return removed
}

func TestClassicGCRefreshWaitsForDeletion(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		co, db, backend, manager := newGCTestCoordinator(t)
		meta := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
		old := newGCFeed(meta, "old", config.StateNormal, 100)
		db.AddReplicatingMaintainer(old, "node1")
		releaseDelete := make(chan struct{})
		var deleting atomic.Bool
		manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(func(context.Context) error {
			deleting.Store(true)
			<-releaseDelete
			return nil
		})
		removed := startGCRemoval(t, t.Context(), co, backend, old)
		finishStopOperator(t, co.controller, old.ID)
		require.True(t, deleting.Load())

		cf := addGCFeed(db, meta, "new", config.StateNormal, 200)
		var refreshed atomic.Bool
		manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), uint64(199)).DoAndReturn(func(context.Context, uint64) (bool, error) {
			refreshed.Store(true)
			return true, nil
		})
		manager.EXPECT().CheckStaleCheckpointTs(meta.ID, cf.ID, uint64(200)).Return(nil)
		done := make(chan error, 1)
		go func() { done <- co.updateGCSafepoint(t.Context()) }()
		synctest.Wait()
		if refreshed.Load() {
			t.Error("refresh reached PD before deletion completed")
		}
		close(releaseDelete)
		require.NoError(t, <-removed)
		require.NoError(t, <-done)
	})
}

func TestRemoveChangefeedDuringGCRefresh(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		other, recreate, cancel bool
	}{
		{name: "last"},
		{name: "other feed still active", other: true},
		{name: "created while waiting", recreate: true},
		{name: "canceled while waiting", cancel: true},
	} {
		if kerneltype.IsNextGen() && tc.cancel {
			continue // Next-Gen removal never waits for the refresh.
		}
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				co, db, backend, manager := newGCTestCoordinator(t)
				meta := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
				old := newGCFeed(meta, "old", config.StateNormal, 100)
				db.AddReplicatingMaintainer(old, "node1")
				var other *changefeed.Changefeed
				if tc.other {
					other = addGCFeed(db, meta, "other", config.StateNormal, 200)
				}

				started, release := make(chan struct{}), make(chan struct{})
				block := func() (bool, error) {
					close(started)
					<-release
					return true, nil
				}
				if kerneltype.IsClassic() {
					manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), uint64(99)).
						DoAndReturn(func(context.Context, uint64) (bool, error) { return block() })
				} else {
					manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), meta, uint64(99)).
						DoAndReturn(func(context.Context, common.KeyspaceMeta, uint64) (bool, error) { return block() })
				}
				refreshed := make(chan error, 1)
				go func() { refreshed <- co.updateGCSafepoint(t.Context()) }()
				<-started
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				removed := startGCRemoval(t, ctx, co, backend, old)
				finishStopOperator(t, co.controller, old.ID)
				if kerneltype.IsClassic() && !tc.other {
					require.Empty(t, removed, "last removal returned before the refresh finished")
				} else {
					require.Len(t, removed, 1, "removal waited for the refresh")
				}
				if tc.cancel {
					cancel()
					synctest.Wait()
					if len(removed) == 0 {
						t.Error("canceled removal still waited for the refresh")
					}
				}
				if tc.recreate {
					other = addGCFeed(db, meta, "other", config.StateNormal, 200)
				}
				if other != nil {
					manager.EXPECT().CheckStaleCheckpointTs(meta.ID, other.ID, uint64(200)).Return(nil)
				} else if kerneltype.IsNextGen() {
					manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), meta).Return(nil)
				} else if !tc.cancel {
					manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).Return(nil)
				}
				close(release)
				require.NoError(t, <-refreshed)
				require.NoError(t, <-removed)
				if kerneltype.IsNextGen() {
					// Once the oldest feed is gone, advance to the remaining checkpoint.
					// With no feeds left the previous deletion must not be repeated.
					if other != nil {
						manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), meta, uint64(199)).Return(true, nil)
						manager.EXPECT().CheckStaleCheckpointTs(meta.ID, other.ID, uint64(200)).Return(nil)
					}
					require.NoError(t, co.updateGCSafepoint(t.Context()))
				}
			})
		})
	}
}

func TestClassicPeriodicGCDeletionTimesOutAndRetries(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		co, _, _, manager := newGCTestCoordinator(t)
		gomock.InOrder(
			manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
				deadline, ok := ctx.Deadline()
				require.True(t, ok)
				require.LessOrEqual(t, time.Until(deadline), gcBarrierCleanupTimeout)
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
		co, db, backend, manager := newGCTestCoordinator(t)
		co.gcTickInterval = time.Second
		// Both failures must be processed even though the heartbeat channel
		// cannot buffer either of them.
		co.changefeedChangeCh = make(chan []*changefeedChange)
		add := func(meta common.KeyspaceMeta) *changefeed.Changefeed {
			return addGCFeed(db, meta, "paused", config.StateStopped, 100)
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

		runTestCoordinator(t, co)
		synctest.Sleep(co.gcTickInterval)
		require.Equal(t, config.StateStopped, unchecked.GetInfo().State)
		require.Equal(t, config.StateFailed, ttlFeed.GetInfo().State)
		require.Equal(t, string(errors.ErrGCTTLExceeded.ID()), ttlFeed.GetInfo().Error.Code)
		require.Equal(t, config.StateFailed, lostFeed.GetInfo().State)
		require.Equal(t, string(errors.ErrSnapshotLostByGC.ID()), lostFeed.GetInfo().Error.Code)
		synctest.Sleep(co.gcTickInterval)
	})
}

func TestNextGenGCRefreshDoesNotBlockCheckpointPersistence(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		co, db, backend, manager := newGCTestCoordinator(t)
		co.gcTickInterval = time.Second
		co.changefeedChangeCh = make(chan []*changefeedChange, 1)

		slow := common.KeyspaceMeta{ID: 1, Name: "slow"}
		fast := common.KeyspaceMeta{ID: 2, Name: "fast"}
		slowFeed := addGCFeed(db, slow, "feed", config.StateNormal, 100)
		fastFeed := addGCFeed(db, fast, "feed", config.StateNormal, 150)

		// Block both RPCs until both have started. A serialized refresh must fail
		// regardless of which keyspace the map iteration visits first.
		started := make(chan common.KeyspaceMeta, 2)
		release := make(chan struct{})
		block := func(ctx context.Context, meta common.KeyspaceMeta, _ uint64) (bool, error) {
			started <- meta
			select {
			case <-release:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), slow, uint64(99)).DoAndReturn(block)
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), fast, uint64(149)).DoAndReturn(block)

		backend.EXPECT().UpdateChangefeedCheckpointTs(gomock.Any(), map[common.ChangeFeedID]uint64{fastFeed.ID: 200}).Return(nil)
		manager.EXPECT().CheckStaleCheckpointTs(fast.ID, fastFeed.ID, gomock.Any()).Return(nil).Times(2)
		manager.EXPECT().CheckStaleCheckpointTs(slow.ID, slowFeed.ID, uint64(100)).Return(nil)

		runTestCoordinator(t, co)
		synctest.Sleep(co.gcTickInterval)
		require.Len(t, started, 2, "one stalled keyspace blocked the other refresh")
		fastFeed.UpdateStatus(&heartbeatpb.MaintainerStatus{CheckpointTs: 200})
		co.changefeedChangeCh <- []*changefeedChange{newChangefeedChange(fastFeed, config.StateNormal, ChangeTs, nil)}
		synctest.Wait()
		require.EqualValues(t, 200, fastFeed.GetLastSavedCheckPointTs(), "slow refresh blocked checkpoint persistence")
		close(release)
		synctest.Wait()
	})
}

func TestNextGenKeyspaceGCCleanupWithAnotherActiveKeyspace(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		co, db, _, manager := newGCTestCoordinator(t)
		add := func(meta common.KeyspaceMeta) common.ChangeFeedID {
			return addGCFeed(db, meta, "paused", config.StateStopped, 100).ID
		}
		slow := common.KeyspaceMeta{ID: 1, Name: "timeout"}
		fast := common.KeyspaceMeta{ID: 2, Name: "fast"}
		recreated := common.KeyspaceMeta{ID: 3, Name: "recreated"}
		for _, meta := range []common.KeyspaceMeta{slow, fast, recreated} {
			db.StopByChangefeedID(add(meta), true)
		}
		// Both slow requests must be in flight before either deadline expires.
		var inFlight atomic.Int32
		var overlapped atomic.Bool
		for _, meta := range []common.KeyspaceMeta{slow, recreated} {
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), meta).
				DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta) error {
					if inFlight.Inc() == 2 {
						overlapped.Store(true)
					}
					defer inFlight.Dec()
					<-ctx.Done()
					return ctx.Err()
				})
		}
		manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), fast).Return(nil)
		start := time.Now()
		require.NoError(t, co.updateGCSafepoint(t.Context()))
		require.True(t, overlapped.Load())
		require.LessOrEqual(t, time.Since(start), keyspaceGCDeleteTimeout)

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
		co, db, _, manager := newGCTestCoordinator(t)
		const count = 3 * gcBarrierRefreshConcurrency
		for i := range count {
			meta := common.KeyspaceMeta{ID: uint32(i + 1), Name: fmt.Sprintf("ks%d", i)}
			addGCFeed(db, meta, "finished", config.StateFinished, 100)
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

func TestNextGenGCWorkerMergesUndrainedRefreshes(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	synctest.Test(t, func(t *testing.T) {
		co, db, _, manager := newGCTestCoordinator(t)
		a := common.KeyspaceMeta{ID: 1, Name: "a"}
		b := common.KeyspaceMeta{ID: 2, Name: "b"}
		for _, meta := range []common.KeyspaceMeta{a, b} {
			addGCFeed(db, meta, "feed", config.StateStopped, 100)
		}
		ticks := make(chan time.Time)
		refreshed := make(chan map[uint32]keyspaceGCRefresh, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			co.runGC(ctx, ticks, refreshed)
		}()
		for _, pair := range [][2]common.KeyspaceMeta{{a, b}, {b, a}} {
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), pair[0], uint64(99)).Return(true, nil)
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), pair[1], uint64(99)).Return(false, context.DeadlineExceeded)
			ticks <- time.Now()
			synctest.Wait()
		}
		want := keyspaceGCRefresh{barrierTS: 99, protected: true}
		merged := <-refreshed
		require.Equal(t, map[uint32]keyspaceGCRefresh{a.ID: want, b.ID: want}, merged)

		// Shutdown must cancel the pending PD request even with a full result channel.
		refreshed <- merged
		var started atomic.Bool
		release := make(chan struct{})
		defer close(release)
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), a, uint64(99)).Return(true, nil)
		manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), b, uint64(99)).
			DoAndReturn(func(ctx context.Context, _ common.KeyspaceMeta, _ uint64) (bool, error) {
				started.Store(true)
				select {
				case <-ctx.Done():
				case <-release:
				}
				return false, ctx.Err()
			})
		ticks <- time.Now()
		synctest.Wait()
		require.True(t, started.Load())
		cancel()
		synctest.Wait()
		select {
		case <-done:
		default:
			select {
			case <-refreshed:
			default:
			}
			t.Fatal("GC worker did not exit after cancellation")
		}
	})
}

func newHandoffCoordinator(t *testing.T, pd *gc.MockPDClient, legacy bool) (*coordinator, *changefeed.ChangefeedDB, *mock_changefeed.MockBackend) {
	t.Helper()
	setTestService[pdutil.Clock](t, appcontext.DefaultPDClock, pdutil.NewClock4Test())
	original := config.GetGlobalServerConfig()
	cfg := original.Clone()
	cfg.EnableLegacySafePoint = legacy
	config.StoreGlobalServerConfig(cfg)
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	backend := mock_changefeed.NewMockBackend(gomock.NewController(t))
	co, db := newTestCoordinatorWithGCManager(t, backend, gc.NewManager("shared", pd))
	co.gcCleaner = gccleaner.New(pd)
	return co, db, backend
}

func gcBarriers(t *testing.T, client pdgc.GCStatesClient) map[string]uint64 {
	t.Helper()
	state, err := client.GetGCState(t.Context(), pdgc.ExcludeGCBarriers(false))
	require.NoError(t, err)
	active, err := state.GetGCBarriers()
	require.NoError(t, err)
	result := make(map[string]uint64)
	for _, barrier := range active {
		result[barrier.BarrierID] = barrier.BarrierTS
	}
	return result
}

func TestNextGenCoordinatorGCManagerHandoff(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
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
		co, db, _ := newHandoffCoordinator(t, pd, false)
		cf := addGCFeed(db, common.KeyspaceMeta{ID: 42, Name: "deleted"}, "feed", config.StateStopped, 100)
		db.StopByChangefeedID(cf.ID, true)
		// Retry the timeout, then stop once PD confirms the keyspace is gone.
		for _, want := range []int{1, 2, 2} {
			require.NoError(t, co.updateGCSafepoint(t.Context()))
			require.Equal(t, want, lookups)
		}
	})
	t.Run("partial refresh", func(t *testing.T) {
		synctest.Test(t, testPartialGCManagerHandoff)
	})
	for _, legacy := range []bool{false, true} {
		for _, scope := range []string{"keyspace_level", "unified"} {
			t.Run(fmt.Sprintf("%s/legacy=%t", scope, legacy), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					testGCManagerHandoff(t, legacy, scope)
				})
			})
		}
	}
}

func testPartialGCManagerHandoff(t *testing.T) {
	native := tikv.NewMockPD(nil)
	pd := &gc.MockPDClient{GetGCStatesClientFunc: native.GetGCStatesClient}
	co, _, backend := newHandoffCoordinator(t, pd, false)
	for _, ks := range []common.KeyspaceMeta{{ID: 1, Name: "healthy"}, {ID: 2, Name: "retry"}} {
		info := newGCFeedInfo(ks, "feed", config.StateStopped, 100)
		backend.EXPECT().CreateChangefeed(gomock.Any(), info).Return(nil)
		require.NoError(t, gc.EnsureChangefeedStartTsSafety(t.Context(), pd, "creating", ks.ID, gc.ChangefeedTemporaryGCTTL, 100))
		require.NoError(t, co.CreateChangefeed(t.Context(), info, "creating"))
	}
	pd.GetGCStatesClientFunc = func(id uint32) pdgc.GCStatesClient {
		if id == 2 {
			return resumeGCStatesClient{GCStatesClient: native.GetGCStatesClient(id), setBarrier: func(string, uint64, time.Duration) (*pdgc.GCBarrierInfo, error) {
				return nil, context.DeadlineExceeded
			}}
		}
		return native.GetGCStatesClient(id)
	}
	go func() { _ = co.gcCleaner.Run(t.Context()) }()
	require.ErrorIs(t, co.updateGCSafepoint(t.Context()), context.DeadlineExceeded)
	synctest.Wait()
	shared := map[string]uint64{"shared": 99}
	require.Equal(t, shared, gcBarriers(t, native.GetGCStatesClient(1)))
	require.Equal(t, map[string]uint64{"creating": 99}, gcBarriers(t, native.GetGCStatesClient(2)))

	pd.GetGCStatesClientFunc = native.GetGCStatesClient
	require.NoError(t, co.updateGCSafepoint(t.Context()))
	synctest.Sleep(time.Second)
	for _, id := range []uint32{1, 2} {
		require.Equal(t, shared, gcBarriers(t, native.GetGCStatesClient(id)))
	}
}

func testGCManagerHandoff(t *testing.T, legacy bool, scope string) {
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
	barriers := func() map[string]uint64 {
		if legacy {
			return records
		}
		return gcBarriers(t, native)
	}
	co, db, backend := newHandoffCoordinator(t, pd, legacy)
	info := newGCFeedInfo(common.KeyspaceMeta{ID: ks, Name: "ks"}, "feed", config.StateStopped, 100)
	backend.EXPECT().CreateChangefeed(gomock.Any(), info).Return(nil)
	require.NoError(t, gc.EnsureChangefeedStartTsSafety(t.Context(), pd, "creating", ks, gc.ChangefeedTemporaryGCTTL, 100))
	require.NoError(t, co.CreateChangefeed(t.Context(), info, "creating"))
	require.Equal(t, map[string]uint64{"creating": 99}, barriers())
	require.NoError(t, co.updateGCSafepoint(t.Context()))
	go func() { _ = co.gcCleaner.Run(t.Context()) }()
	synctest.Wait()
	// An empty final state alone could also mean the shared barrier was never installed.
	require.Equal(t, map[string]uint64{"shared": 99}, barriers())
	db.StopByChangefeedID(info.ChangefeedID, true)
	require.NoError(t, co.updateGCSafepoint(t.Context()))
	require.Equal(t, 1, lookups)
	if scope == "unified" {
		require.Equal(t, map[string]uint64{"shared": 99}, barriers())
	} else {
		require.Empty(t, barriers())
	}
}

func TestNextGenTerminalChangefeedReleasesKeyspaceGCBarrier(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen mode only")
	}
	for _, state := range []config.FeedState{config.StateFinished, config.StateFailed} {
		t.Run(string(state), func(t *testing.T) {
			co, db, _, manager := newGCTestCoordinator(t)
			keyspace := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
			info := newGCFeedInfo(keyspace, "feed", state, 0)
			if state == config.StateFailed {
				info.Error = &config.RunningError{Code: string(errors.ErrGCTTLExceeded.ID())}
			}
			// The first tick sees a terminal feed loaded after a restart.
			// A second keyspace finishes after its first successful refresh.
			db.AddStoppedChangefeed(changefeed.NewChangefeed(info.ChangefeedID, info, 100, false))
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), keyspace).Return(nil)
			other := common.KeyspaceMeta{ID: 2, Name: "other"}
			active := addGCFeed(db, other, "active", config.StateNormal, 100)
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), other, uint64(99)).Return(true, nil)
			manager.EXPECT().CheckStaleCheckpointTs(other.ID, active.ID, uint64(100)).Return(nil)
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
	synctest.Test(t, func(t *testing.T) {
		co, db, backend, manager := newGCTestCoordinator(t)
		meta := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
		cf := newGCFeed(meta, "test", config.StateNormal, 101)
		db.AddReplicatingMaintainer(cf, "node1")
		if kerneltype.IsClassic() {
			manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).Return(nil)
		} else {
			manager.EXPECT().DeleteKeyspaceGCBarrier(gomock.Any(), meta).Return(nil)
		}

		removed := startGCRemoval(t, t.Context(), co, backend, cf)
		finishStopOperator(t, co.controller, cf.ID)
		require.NoError(t, <-removed)
		if kerneltype.IsNextGen() {
			// A new worker must process the pending removal without a periodic tick.
			runTestCoordinator(t, co)
		}
	})
}

func TestConcurrentChangefeedReplaceKeepsSafepoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co, db, backend, manager := newGCTestCoordinator(t)
		meta := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
		old := newGCFeed(meta, "old", config.StateNormal, 101)
		db.AddReplicatingMaintainer(old, "node1")
		removed := startGCRemoval(t, t.Context(), co, backend, old)
		synctest.Wait()
		require.NotNil(t, co.controller.operatorController.GetOperator(old.ID))

		info := newGCFeedInfo(meta, "new", config.StateNormal, 205)
		backend.EXPECT().CreateChangefeed(gomock.Any(), info).Return(nil)
		require.NoError(t, co.CreateChangefeed(t.Context(), info, "test-create"))
		finishStopOperator(t, co.controller, old.ID)
		require.NoError(t, <-removed)

		if kerneltype.IsClassic() {
			manager.EXPECT().TryUpdateServiceGCSafepoint(gomock.Any(), info.StartTs-1).Return(true, nil)
		} else {
			manager.EXPECT().TryUpdateKeyspaceGCBarrier(gomock.Any(), meta, info.StartTs-1).Return(true, nil)
		}
		manager.EXPECT().CheckStaleCheckpointTs(meta.ID, info.ChangefeedID, info.StartTs).Return(nil)
		require.NoError(t, co.updateGCSafepoint(t.Context()))
	})
}
