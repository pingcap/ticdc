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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package coordinator

import (
	"compress/gzip"
	"context"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	meteringconfig "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/ticdc/coordinator/changefeed"
	mock_changefeed "github.com/pingcap/ticdc/coordinator/changefeed/mock"
	"github.com/pingcap/ticdc/coordinator/gccleaner"
	"github.com/pingcap/ticdc/coordinator/metering"
	"github.com/pingcap/ticdc/coordinator/operator"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/eventservice"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/scheduler"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/pingcap/ticdc/utils/threadpool"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

type decodedMeteringFile struct {
	Timestamp    int64  `json:"timestamp"`
	Category     string `json:"category"`
	SelfID       string `json:"self_id"`
	SharedPoolID string `json:"shared_pool_id"`
	Part         int    `json:"part"`
	Data         []struct {
		Version        string `json:"version"`
		ClusterID      string `json:"cluster_id"`
		Changefeed     string `json:"changefeed"`
		EffectiveBytes struct {
			Value uint64 `json:"value"`
			Unit  string `json:"unit"`
		} `json:"effective_bytes"`
	} `json:"data"`
}

func readMeteringFile(t *testing.T, path string) decodedMeteringFile {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	gz, err := gzip.NewReader(f)
	require.NoError(t, err)
	defer gz.Close()
	var payload decodedMeteringFile
	require.NoError(t, json.UnmarshalRead(gz, &payload, json.RejectUnknownMembers(true)))
	return payload
}

func TestMeteringInitializationFails(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	base := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(base, []byte("existing file"), 0o600))
	for _, tc := range []struct {
		name string
		cfg  *meteringconfig.MeteringConfig
	}{
		{"unsupported provider", &meteringconfig.MeteringConfig{Type: "unknown"}},
		{"provider initialization", meteringconfig.NewMeteringConfig().WithLocalFS(filepath.Join(base, "child"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := original.Clone()
			cfg.Metering = tc.cfg
			config.StoreGlobalServerConfig(cfg)
			c := &coordinator{
				controller:         &Controller{},
				gcCleaner:          gccleaner.New(nil, "test"),
				eventCh:            chann.NewAutoDrainChann[*Event](),
				changefeedChangeCh: make(chan []*changefeedChange),
			}
			defer c.eventCh.CloseAndDrain()
			err := c.Run(t.Context())
			require.Error(t, err)
			require.Nil(t, c.metering)
			require.Nil(t, c.controller.metering)
		})
	}
}

func TestMeteringCoordinatorTerm(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	dir := filepath.Join(t.TempDir(), "metering")
	for _, tc := range []struct {
		name string
		cfg  *meteringconfig.MeteringConfig
	}{
		{"absent", nil},
		{"empty type", &meteringconfig.MeteringConfig{Bucket: "unused"}},
		{"enabled", meteringconfig.NewMeteringConfig().WithLocalFS(dir)},
		{"next term", meteringconfig.NewMeteringConfig().WithLocalFS(dir)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := original.Clone()
			cfg.ClusterID = "prod-us-1"
			cfg.Metering = tc.cfg
			config.StoreGlobalServerConfig(cfg)
			c := &coordinator{
				gcTickInterval:     time.Hour,
				controller:         &Controller{},
				gcCleaner:          gccleaner.New(nil, "test"),
				eventCh:            chann.NewAutoDrainChann[*Event](),
				changefeedChangeCh: make(chan []*changefeedChange),
			}
			defer c.eventCh.CloseAndDrain()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- c.Run(ctx) }()
			// An unbuffered submission completes only after the coordinator has
			// initialized and entered its event loop. No polling or sleep is needed.
			select {
			case c.changefeedChangeCh <- nil:
			case err := <-done:
				t.Fatalf("coordinator exited before handling a submission: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("coordinator did not start")
			}
			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(10 * time.Second):
				t.Fatal("coordinator did not stop")
			}
			if tc.cfg == nil || tc.cfg.Type == "" {
				require.Nil(t, c.metering)
				require.Nil(t, c.controller.metering)
				require.NoDirExists(t, dir)
			} else {
				require.NotNil(t, c.metering)
				require.NotNil(t, c.controller.metering)
				_, err := os.Stat(dir)
				require.NoError(t, err)
			}
		})
	}
}

func newTestMeteringReporter(t *testing.T) (*metering.Reporter, string) {
	t.Helper()
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	dir := t.TempDir()
	cfg := original.Clone()
	cfg.ClusterID = "cluster-1"
	cfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(dir).WithSharedPoolID("pool1")
	config.StoreGlobalServerConfig(cfg)

	reporter, err := metering.New()
	require.NoError(t, err)
	t.Cleanup(reporter.Close)
	return reporter, dir
}

func flushMeteringByName(t *testing.T, reporter *metering.Reporter, dir string) map[string]uint64 {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, reporter.Run(ctx))

	paths, err := filepath.Glob(filepath.Join(dir, "metering/ru/*/ticdc/pool1/*.json.gz"))
	require.NoError(t, err)
	byName := make(map[string]uint64)
	for _, p := range paths {
		payload := readMeteringFile(t, p)
		for _, item := range payload.Data {
			byName[item.Changefeed] += item.EffectiveBytes.Value
		}
	}
	return byName
}

func TestCoordinatorMeteringReportingAndShutdownFlush(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	dir := t.TempDir()
	cfg := original.Clone()
	cfg.ClusterID = "cluster-1"
	cfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(dir).WithSharedPoolID("pool1")
	config.StoreGlobalServerConfig(cfg)

	synctest.Test(t, func(t *testing.T) {
		reporter, err := metering.New()
		require.NoError(t, err)
		ctrl := &Controller{
			changefeedDB:       changefeed.NewChangefeedDB(1),
			operatorController: &operator.Controller{},
		}

		c := &coordinator{
			gcTickInterval:     time.Hour,
			controller:         ctrl,
			metering:           reporter,
			gcCleaner:          gccleaner.New(nil, "test"),
			eventCh:            chann.NewAutoDrainChann[*Event](),
			changefeedChangeCh: make(chan []*changefeedChange),
		}
		defer c.eventCh.CloseAndDrain()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()

		select {
		case c.changefeedChangeCh <- nil:
		case err := <-done:
			t.Fatalf("coordinator exited early: %v", err)
		}

		// Tick 1 with zero delta must not create any object.
		time.Sleep(time.Minute)
		synctest.Wait()
		paths, err := filepath.Glob(filepath.Join(dir, "metering/ru/*/ticdc/pool1/*.json.gz"))
		require.NoError(t, err)
		require.Empty(t, paths)

		// Pre-create object for the upcoming minute to simulate ErrFileExists collision.
		nextMinute := time.Now().Truncate(time.Minute).Add(time.Minute).Unix()
		conflictPath := filepath.Join(dir, "metering/ru", strconv.FormatInt(nextMinute, 10), "ticdc/pool1/cluster_1-0.json.gz")
		require.NoError(t, os.MkdirAll(filepath.Dir(conflictPath), 0o755))
		require.NoError(t, os.WriteFile(conflictPath, []byte("existing"), 0o644))

		cf := common.NewChangeFeedIDWithName("cf-a", "ks-a")
		ctrl.metering.Observe(cf, 0, 0)
		ctrl.metering.Observe(cf, 1, 500)

		// Tick 2 hits ErrFileExists -> leaves conflict object untouched and retains 500 bytes.
		time.Sleep(time.Minute)
		synctest.Wait()
		rawConflict, err := os.ReadFile(conflictPath)
		require.NoError(t, err)
		require.Equal(t, []byte("existing"), rawConflict)

		// Add 250 more bytes -> next whole minute merges all 750 bytes.
		ctrl.metering.Observe(cf, 1, 750)
		time.Sleep(time.Minute)
		synctest.Wait()

		uploadedPath := filepath.Join(dir, "metering/ru", strconv.FormatInt(nextMinute+60, 10), "ticdc/pool1/cluster_1-0.json.gz")
		payload := readMeteringFile(t, uploadedPath)
		require.Len(t, payload.Data, 1)
		require.Equal(t, "ks-a", payload.Data[0].ClusterID)
		require.Equal(t, "cf-a", payload.Data[0].Changefeed)
		require.Equal(t, uint64(750), payload.Data[0].EffectiveBytes.Value)

		// Add final bytes and delete before shutdown; pre-create next unused minute so
		// shutdown flush retries and advances cleanly to nextMinute+180 within its budget.
		ctrl.metering.Observe(cf, 1, 870)
		ctrl.metering.Forget(cf)

		shutdownCollisionPath := filepath.Join(dir, "metering/ru", strconv.FormatInt(nextMinute+120, 10), "ticdc/pool1/cluster_1-0.json.gz")
		require.NoError(t, os.MkdirAll(filepath.Dir(shutdownCollisionPath), 0o755))
		require.NoError(t, os.WriteFile(shutdownCollisionPath, []byte("prior-term"), 0o644))

		cancel()
		err = <-done
		require.ErrorIs(t, err, context.Canceled)

		shutdownPath := filepath.Join(dir, "metering/ru", strconv.FormatInt(nextMinute+180, 10), "ticdc/pool1/cluster_1-0.json.gz")
		shutdownPayload := readMeteringFile(t, shutdownPath)
		require.Len(t, shutdownPayload.Data, 1)
		require.Equal(t, uint64(120), shutdownPayload.Data[0].EffectiveBytes.Value)
	})

	// Non-ErrFileExists upload failures after per-upload retries must return an error from coordinator.Run.
	failDir := t.TempDir()
	failCfg := original.Clone()
	failCfg.ClusterID = "cluster-1"
	failCfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(failDir).WithSharedPoolID("pool1")
	config.StoreGlobalServerConfig(failCfg)
	synctest.Test(t, func(t *testing.T) {
		reporter, err := metering.New()
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(failDir, "metering"), []byte("blocker"), 0o644))

		ctrl := &Controller{
			changefeedDB:       changefeed.NewChangefeedDB(1),
			operatorController: &operator.Controller{},
		}
		c := &coordinator{
			gcTickInterval:     time.Hour,
			controller:         ctrl,
			metering:           reporter,
			gcCleaner:          gccleaner.New(nil, "test"),
			eventCh:            chann.NewAutoDrainChann[*Event](),
			changefeedChangeCh: make(chan []*changefeedChange),
		}
		defer c.eventCh.CloseAndDrain()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()

		select {
		case c.changefeedChangeCh <- nil:
		case err := <-done:
			t.Fatalf("coordinator exited early: %v", err)
		}

		cf := common.NewChangeFeedIDWithName("cf-fail", "ks-fail")
		ctrl.metering.Observe(cf, 0, 0)
		ctrl.metering.Observe(cf, 1, 250)

		time.Sleep(time.Minute)
		synctest.Wait()

		err = <-done
		require.ErrorIs(t, err, errors.ErrExternalStorageAPI)
	})
}

func TestControllerMeteringBootstrapAnchorAndEpochBump(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(mockCtrl)
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)

	nodeManager := watcher.NewNodeManager(nil, nil)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)
	owner := node.ID("maintainer-node")
	peer := node.ID("maintainer-peer")
	nodeManager.GetAliveNodes()[owner] = &node.Info{ID: owner}
	nodeManager.GetAliveNodes()[peer] = &node.Info{ID: peer}

	db := changefeed.NewChangefeedDB(42)
	oc := operator.NewOperatorController(&node.Info{ID: node.ID("coordinator")}, db, backend, nil, 10)
	ctrl := &Controller{
		version:            42,
		changefeedDB:       db,
		backend:            backend,
		messageCenter:      mc,
		operatorController: oc,
	}
	reporter, meteringDir := newTestMeteringReporter(t)
	ctrl.setMetering(reporter)

	newCF := func(name, keyspace string, epoch uint64, ownerNode node.ID) (common.ChangeFeedID, *changefeed.Changefeed, *config.ChangeFeedInfo) {
		cfID := common.NewChangeFeedIDWithName(name, keyspace)
		info := &config.ChangeFeedInfo{
			ChangefeedID: cfID,
			Epoch:        epoch,
			SinkURI:      "blackhole://",
			Config:       config.GetDefaultReplicaConfig(),
			State:        config.StateNormal,
		}
		cf := changefeed.NewChangefeed(cfID, info, 100, false)
		db.AddReplicatingMaintainer(cf, ownerNode)
		return cfID, cf, info
	}

	cfID, cf, info := newCF("payments", "tenant-a", 7, owner)

	// Surviving maintainer anchored at historical total 1000 must only bill subsequent deltas.
	ctrl.metering.Observe(cfID, 7, 1000)
	_ = ctrl.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfID.ToPB(),
		MaintainerEpoch: 7,
		CheckpointTs:    110,
		State:           heartbeatpb.ComponentState_Working,
		MeteringBytes:   1640,
	}, cfID)

	// Stale maintainer epoch must be ignored without double-counting.
	_ = ctrl.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfID.ToPB(),
		MaintainerEpoch: 6,
		CheckpointTs:    115,
		State:           heartbeatpb.ComponentState_Working,
		MeteringBytes:   999,
	}, cfID)

	// Migrated/recreated maintainer with higher maintainer_epoch counts from 0.
	info.Epoch = 8
	_ = ctrl.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfID.ToPB(),
		MaintainerEpoch: 8,
		CheckpointTs:    120,
		State:           heartbeatpb.ComponentState_Working,
		MeteringBytes:   500,
	}, cfID)

	// No extra metering ACK CheckpointTsMessage may be emitted.
	select {
	case unexpected := <-mc.GetMessageChannel():
		t.Fatalf("unexpected control message emitted by metering status handling: %#v", unexpected)
	default:
	}

	// Move bumps cf epoch to 9 while old owner reports terminal status with epoch 8.
	moveOp := operator.NewMoveMaintainerOperator(db, cf, owner, peer)
	bumpedMoveInfo := *info
	bumpedMoveInfo.Epoch = 9
	cf.SetInfo(&bumpedMoveInfo)
	require.True(t, oc.AddOperator(moveOp))

	_ = ctrl.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfID.ToPB(),
		MaintainerEpoch: 8,
		CheckpointTs:    150,
		State:           heartbeatpb.ComponentState_Stopped,
		MeteringBytes:   950,
	}, cfID)
	// Duplicate terminal report from old owner must be ignored.
	_ = ctrl.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfID.ToPB(),
		MaintainerEpoch: 8,
		CheckpointTs:    150,
		State:           heartbeatpb.ComponentState_Stopped,
		MeteringBytes:   1200,
	}, cfID)

	// Pause clears cf.NodeID before StopChangefeedOperator finishes.
	cfPauseID, _, _ := newCF("cf-pause", common.DefaultKeyspaceName, 3, owner)
	ctrl.metering.Observe(cfPauseID, 3, 200)
	pauseOp := oc.StopChangefeed(t.Context(), cfPauseID, false)
	_ = ctrl.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfPauseID.ToPB(),
		MaintainerEpoch: 3,
		CheckpointTs:    160,
		State:           heartbeatpb.ComponentState_Stopped,
		MeteringBytes:   560,
	}, cfPauseID)
	require.True(t, pauseOp.IsFinished())
	_ = ctrl.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfPauseID.ToPB(),
		MaintainerEpoch: 3,
		CheckpointTs:    160,
		State:           heartbeatpb.ComponentState_Stopped,
		MeteringBytes:   999,
	}, cfPauseID)

	// Delete removes cf from ChangefeedDB immediately and calls Forget on PostFinish.
	cfDelID, _, _ := newCF("cf-del", common.DefaultKeyspaceName, 4, owner)
	ctrl.metering.Observe(cfDelID, 4, 300)
	delOp := oc.StopChangefeed(t.Context(), cfDelID, true)
	_ = ctrl.handleSingleMaintainerStatus(owner, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfDelID.ToPB(),
		MaintainerEpoch: 4,
		CheckpointTs:    170,
		State:           heartbeatpb.ComponentState_Stopped,
		MeteringBytes:   750,
	}, cfDelID)
	require.True(t, delOp.IsFinished())

	backend.EXPECT().DeleteChangefeed(gomock.Any(), cfDelID).Return(nil).Times(1)
	delOp.PostFinish()

	// Calling Observe again after PostFinish proves Forget cleared lastByChangefeed[cfDelID].
	ctrl.metering.Observe(cfDelID, 4, 999)

	// Stale-owner cleanup stop must not contribute metering deltas.
	cfStaleID, _, _ := newCF("cf-stale", common.DefaultKeyspaceName, 2, owner)
	ctrl.metering.Observe(cfStaleID, 2, 100)
	staleOp := oc.StopRemoteMaintainerWithMaintainerEpoch(cfStaleID, peer, false, 1)
	_ = ctrl.handleSingleMaintainerStatus(peer, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfStaleID.ToPB(),
		MaintainerEpoch: 1,
		CheckpointTs:    120,
		State:           heartbeatpb.ComponentState_Stopped,
		MeteringBytes:   500,
	}, cfStaleID)
	require.True(t, staleOp.IsFinished())

	byName := flushMeteringByName(t, reporter, meteringDir)
	require.Equal(t, map[string]uint64{
		"payments": 1590,
		"cf-pause": 360,
		"cf-del":   450,
	}, byName)
}

func TestControllerFinishBootstrapAnchorsRunningAndAbsentChangefeeds(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(mockCtrl)
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)
	appcontext.SetService(appcontext.SchemaStore, eventservice.NewMockSchemaStore())

	nodeManager := watcher.NewNodeManager(nil, nil)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)
	nodeA := node.ID("node-a")
	nodeManager.GetAliveNodes()[nodeA] = &node.Info{ID: nodeA}

	cfRunning := common.NewChangeFeedIDWithName("cf-running", common.DefaultKeyspaceName)
	infoRunning := &config.ChangeFeedInfo{
		ChangefeedID: cfRunning,
		Config:       config.GetDefaultReplicaConfig(),
		SinkURI:      "blackhole://",
		State:        config.StateNormal,
		Epoch:        7,
	}
	cfAbsent := common.NewChangeFeedIDWithName("cf-absent", common.DefaultKeyspaceName)
	infoAbsent := &config.ChangeFeedInfo{
		ChangefeedID: cfAbsent,
		Config:       config.GetDefaultReplicaConfig(),
		SinkURI:      "blackhole://",
		State:        config.StateNormal,
		Epoch:        1,
	}

	db := changefeed.NewChangefeedDB(1)
	backend.EXPECT().GetAllChangefeeds(gomock.Any()).Return(map[common.ChangeFeedID]*changefeed.ChangefeedMetaWrapper{
		cfRunning: {
			Info:   infoRunning,
			Status: &config.ChangeFeedStatus{CheckpointTs: 200},
		},
		cfAbsent: {
			Info:   infoAbsent,
			Status: &config.ChangeFeedStatus{CheckpointTs: 100},
		},
	}, nil).Times(1)

	self := &node.Info{ID: node.ID("coordinator")}
	reporter, meteringDir := newTestMeteringReporter(t)
	ctrl := &Controller{
		selfNode:     self,
		initialized:  atomic.NewBool(false),
		backend:      backend,
		changefeedDB: db,
		pdClock:      pdutil.NewClockWithValue4Test(time.UnixMilli(2000)),
		operatorController: operator.NewOperatorController(
			self,
			db,
			backend,
			nil,
			10,
		),
		nodeManager:   nodeManager,
		taskScheduler: threadpool.NewThreadPool(1),
		scheduler: scheduler.NewController(map[string]scheduler.Scheduler{
			scheduler.BasicScheduler: noopScheduler{},
		}),
		messageCenter: mc,
		metering:      reporter,
	}
	t.Cleanup(ctrl.taskScheduler.Stop)

	ctrl.finishBootstrap(t.Context(), map[common.ChangeFeedID][]remoteMaintainer{
		cfRunning: {{
			nodeID: nodeA,
			status: &heartbeatpb.MaintainerStatus{
				ChangefeedID:    cfRunning.ToPB(),
				State:           heartbeatpb.ComponentState_Working,
				CheckpointTs:    200,
				BootstrapDone:   true,
				MaintainerEpoch: 7,
				MeteringBytes:   1000,
			},
		}},
	})

	// Historical 1000 bytes from the surviving maintainer must be anchored, not billed.
	require.Empty(t, flushMeteringByName(t, reporter, meteringDir))

	// Subsequent status on the surviving maintainer adds only delta (640).
	_ = ctrl.handleSingleMaintainerStatus(nodeA, &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfRunning.ToPB(),
		MaintainerEpoch: 7,
		CheckpointTs:    210,
		State:           heartbeatpb.ComponentState_Working,
		MeteringBytes:   1640,
	}, cfRunning)

	// Absent changefeed was anchored at {0, 0} and counts its newly started maintainer from 0.
	ctrl.metering.Observe(cfAbsent, 1, 250)

	byName := flushMeteringByName(t, reporter, meteringDir)
	require.Equal(t, map[string]uint64{
		"cf-absent":  250,
		"cf-running": 640,
	}, byName)
}
