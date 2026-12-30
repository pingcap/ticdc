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
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
)

func newHeartbeatCoordinator(t *testing.T, state config.FeedState) (*coordinator, *changefeed.Changefeed, *mock_changefeed.MockBackend, *gc.MockManager) {
	t.Helper()
	co, db, backend, manager := newGCTestCoordinator(t)
	cf := newGCFeed(common.KeyspaceMeta{ID: 1, Name: "ks"}, "feed", state, 100)
	db.AddReplicatingMaintainer(cf, co.controller.selfNode.ID)
	return co, cf, backend, manager
}

func TestGCFailuresWithFullChangefeedChannel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co, db, backend, manager := newGCTestCoordinator(t)
		co.changefeedChangeCh = make(chan []*changefeedChange, 1)
		meta := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
		healthy := addGCFeed(db, meta, "healthy", config.StateNormal, 100)
		healthy.UpdateStatus(&heartbeatpb.MaintainerStatus{CheckpointTs: 200})
		co.changefeedChangeCh <- []*changefeedChange{newChangefeedChange(healthy, config.StateNormal, ChangeTs, nil)}
		backend.EXPECT().UpdateChangefeedCheckpointTs(gomock.Any(), map[common.ChangeFeedID]uint64{healthy.ID: 200}).Return(nil)
		manager.EXPECT().CheckStaleCheckpointTs(uint32(1), healthy.ID, uint64(100)).Return(nil).Times(2)
		manager.EXPECT().CheckStaleCheckpointTs(uint32(1), healthy.ID, uint64(200)).Return(nil)

		const count = 32
		expired := make([]*changefeed.Changefeed, count)
		for i := range expired {
			cf := addGCFeed(db, meta, fmt.Sprintf("expired-%d", i), config.StateStopped, 100)
			expired[i] = cf
			manager.EXPECT().CheckStaleCheckpointTs(uint32(1), cf.ID, uint64(100)).
				Return(errors.ErrGCTTLExceeded.GenWithStackByArgs(100, cf.ID)).Times(2)
		}
		backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), uint64(100), config.ProgressStopping).Return(nil).Times(count)

		// A repeated refresh must neither wait for channel space nor duplicate failures.
		for range 2 {
			co.checkStaleCheckpoints(map[uint32]keyspaceGCRefresh{1: {}})
		}
		require.Len(t, co.pendingGCFailures, count)
		runTestCoordinator(t, co)
		require.EqualValues(t, 200, healthy.GetLastSavedCheckPointTs())
		for _, cf := range expired {
			require.Equal(t, config.StateFailed, cf.GetInfo().State)
		}
	})
}

func TestQueuedGCFailureIgnoredAfterSameCheckpointResume(t *testing.T) {
	co, db, backend, manager := newGCTestCoordinator(t)
	meta := common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}
	cf := addGCFeed(db, meta, "stale", config.StateStopped, 100)
	manager.EXPECT().CheckStaleCheckpointTs(meta.ID, cf.ID, uint64(100)).
		Return(errors.ErrGCTTLExceeded.GenWithStackByArgs(100, cf.ID))
	co.checkStaleCheckpointTs(cf)
	failure := co.pendingGCFailures[cf.ID]
	require.NotNil(t, failure)

	// The checkpoint is unchanged. Only the resume epoch invalidates this failure.
	expectResumeChangefeed(t, backend, cf.ID, cf, 100)
	require.NoError(t, co.ResumeChangefeed(t.Context(), cf.ID, 100, false, "resume"))
	require.NoError(t, co.handleStateChange(t.Context(), failure))
	require.Equal(t, config.StateNormal, cf.GetInfo().State)
	require.EqualValues(t, 100, db.CalculateKeyspaceGCBarrier()[meta])
	require.Nil(t, co.controller.operatorController.GetOperator(cf.ID))
}

func TestCreateWaitingForRemovalDoesNotBlockHeartbeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co, cf, backend, _ := newHeartbeatCoordinator(t, config.StateNormal)
		c := co.controller
		nodeID := c.selfNode.ID
		meta := common.KeyspaceMeta{ID: 1, Name: "ks"}
		old := newGCFeed(meta, "old", config.StateNormal, 100)
		c.changefeedDB.AddReplicatingMaintainer(old, nodeID)
		op := c.operatorController.StopChangefeed(t.Context(), old.ID, true)
		replacement := newGCFeedInfo(meta, "old", config.StateNormal, 100)
		backend.EXPECT().CreateChangefeed(gomock.Any(), replacement).Return(nil)
		created := make(chan error, 1)
		go func() { created <- c.CreateChangefeed(t.Context(), replacement) }()
		synctest.Wait()
		require.True(t, c.apiLock.TryLock(), "create held apiLock while waiting for the old owner")
		// Ordinary heartbeats must also progress during unrelated API writes.
		done := make(chan struct{})
		go func() {
			c.handleMaintainerStatus(nodeID, []*heartbeatpb.MaintainerStatus{
				{ChangefeedID: cf.ID.ToPB(), CheckpointTs: 200, MaintainerEpoch: 1},
				{ChangefeedID: old.ID.ToPB(), State: heartbeatpb.ComponentState_Stopped, MaintainerEpoch: 1},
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
		backend.EXPECT().DeleteChangefeed(gomock.Any(), old.ID).Return(nil)
		c.operatorController.Execute()
		require.NoError(t, <-created)
	})
}

func TestSnapshotWarningRetriesOncePerEpoch(t *testing.T) {
	co, cf, backend, _ := newHeartbeatCoordinator(t, config.StateWarning)
	info := cf.GetInfo()
	info.Config.Snapshot = &protocol.Config{}
	info.Error = &config.RunningError{Code: string(errors.ErrSnapshotBootstrap.RFCCode()), Message: "dumper stopped"}
	mockBumpChangefeedEpoch(backend, map[common.ChangeFeedID]*changefeed.ChangefeedMetaWrapper{cf.ID: {Info: info}})

	// A fresh maintainer may fail with the same error as its predecessor.
	warning := newChangefeedChange(cf, config.StateWarning, ChangeStateAndTs, info.Error)
	warning.heartbeatEpoch = info.Epoch
	require.NoError(t, co.handleStateChange(t.Context(), warning))
	next := cf.GetInfo().Epoch
	require.Greater(t, next, warning.heartbeatEpoch)
	// A second heartbeat already queued by the previous owner must not stop the new owner.
	require.NoError(t, co.handleStateChange(t.Context(), warning))
	require.Equal(t, next, cf.GetInfo().Epoch)
}

func TestQueuedHeartbeatSurvivesWarningEpochBump(t *testing.T) {
	for _, tc := range []struct {
		name       string
		checkpoint uint64
		state      config.FeedState
		progress   config.Progress
	}{
		{"recovery", 200, config.StateNormal, config.ProgressNone},
		{"failure", 100, config.StateFailed, config.ProgressStopping},
	} {
		t.Run(tc.name, func(t *testing.T) {
			co, cf, backend, _ := newHeartbeatCoordinator(t, config.StateNormal)
			id, info, owner := cf.ID, cf.GetInfo(), cf.GetNodeID()
			// Both heartbeats are accepted before the warning bumps the owner epoch.
			warning := co.controller.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
				CheckpointTs: 100, MaintainerEpoch: info.Epoch, Err: []*heartbeatpb.RunningError{{Code: "CDC:ErrChangefeedRetryable"}},
			}, id)
			status := &heartbeatpb.MaintainerStatus{CheckpointTs: tc.checkpoint, MaintainerEpoch: info.Epoch}
			if tc.state == config.StateFailed {
				status.Err = []*heartbeatpb.RunningError{{Code: string(errors.ErrTableRouteConflict.RFCCode())}}
			}
			queued := co.controller.handleSingleMaintainerStatus(owner, status, id)
			require.Equal(t, config.StateWarning, warning.state)
			require.Equal(t, ChangeStateAndTs, queued.changeType)
			require.Equal(t, tc.state, queued.state)
			mockBumpChangefeedEpoch(backend, map[common.ChangeFeedID]*changefeed.ChangefeedMetaWrapper{id: {Info: info}})
			require.NoError(t, co.handleStateChange(t.Context(), warning))
			require.Greater(t, cf.GetInfo().Epoch, queued.heartbeatEpoch)
			require.Equal(t, config.StateWarning, cf.GetInfo().State)

			backend.EXPECT().UpdateChangefeed(gomock.Any(), gomock.Any(), tc.checkpoint, tc.progress).Return(nil)
			require.NoError(t, co.handleStateChange(t.Context(), queued))
			require.Equal(t, tc.state, cf.GetInfo().State)
			if tc.state == config.StateNormal {
				require.Nil(t, cf.GetInfo().Error)
				return
			}
			require.Equal(t, queued.err, cf.GetInfo().Error)
			require.Equal(t, 1, co.controller.changefeedDB.GetStoppedSize())
			require.Zero(t, co.controller.changefeedDB.GetAbsentSize())
			expectResumeChangefeed(t, backend, id, cf, 100)
			require.NoError(t, co.ResumeChangefeed(t.Context(), id, 100, false, "resume"))
			require.NoError(t, co.handleStateChange(t.Context(), queued))
			// A legacy heartbeat validated just before resume cannot change the new owner.
			changed, _, _ := cf.UpdateStatusForEpoch(queued.heartbeatEpoch, &heartbeatpb.MaintainerStatus{
				CheckpointTs: 200, Err: []*heartbeatpb.RunningError{{Code: queued.err.Code}},
			})
			require.False(t, changed)
			require.EqualValues(t, 100, cf.GetStatus().CheckpointTs)
			require.True(t, cf.ShouldRun())
			require.Equal(t, config.StateNormal, cf.GetInfo().State)
		})
	}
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
			co, db, backend, _ := newGCTestCoordinator(t)
			info := newGCFeedInfo(common.KeyspaceMeta{ID: 1, Name: "ks"}, "feed", config.StateNormal, 0)
			id := info.ChangefeedID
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
			co, cf, backend, manager := newHeartbeatCoordinator(t, config.StateWarning)
			id, db := cf.ID, co.controller.changefeedDB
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
	co, cf, backend, manager := newHeartbeatCoordinator(t, config.StateNormal)
	id, db := cf.ID, co.controller.changefeedDB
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

	co, db, backend, _ := newGCTestCoordinator(t)
	feed := addGCFeed(db, common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}, "feed", config.StateStopped, 200)
	id := feed.ID
	const gcID = "resuming-attempt"
	checkProtection := func(service string, ts uint64, ttl time.Duration) {
		t.Helper()
		require.True(t, co.controller.apiLock.TryLock())
		co.controller.apiLock.Unlock()
		require.Equal(t, gcID, service)
		require.EqualValues(t, 199, ts)
		require.Equal(t, time.Hour, ttl)
		// Only allow the backend resume once PD has protected the new checkpoint.
		expectResumeChangefeed(t, backend, id, feed, 200)
	}
	co.controller.pdClient = &gc.MockPDClient{
		UpdateServiceGCSafePointFunc: func(_ context.Context, id string, ttl int64, ts uint64) (uint64, error) {
			checkProtection(id, ts, time.Duration(ttl)*time.Second)
			return ts - 1, nil
		},
		GetGCStatesClientFunc: func(keyspaceID uint32) pdgc.GCStatesClient {
			require.EqualValues(t, 1, keyspaceID)
			return resumeGCStatesClient{setBarrier: func(id string, ts uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
				checkProtection(id, ts, ttl)
				return pdgc.NewGCBarrierInfo(id, ts, ttl, time.Now()), nil
			}}
		},
	}
	// The API read 100 before another resume advanced the checkpoint and paused again.
	require.NoError(t, co.ResumeChangefeed(context.Background(), id, 100, false, gcID))
	require.EqualValues(t, 200, feed.GetStatus().CheckpointTs)
	require.EqualValues(t, 200, feed.GetLastSavedCheckPointTs())
	require.Equal(t, 1, co.gcCleaner.PendingLen())
}

func TestResumeFallbackEpochFollowedByPDWarning(t *testing.T) {
	co, db, backend, _ := newGCTestCoordinator(t)
	cf := addGCFeed(db, common.KeyspaceMeta{Name: common.DefaultKeyspaceName}, "fallback", config.StateStopped, 200)
	id := cf.ID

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
