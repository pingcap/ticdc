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

func meteringFilePath(dir string, ts int64) string {
	return filepath.Join(dir, "metering/ru", strconv.FormatInt(ts, 10), "ticdc/pool1/cluster_1_1-0.json.gz")
}

func readMeteringTotals(t *testing.T, paths ...string) map[string]uint64 {
	t.Helper()
	byName := make(map[string]uint64)
	for _, p := range paths {
		f, err := os.Open(p)
		require.NoError(t, err)
		gz, err := gzip.NewReader(f)
		require.NoError(t, err)
		var payload struct {
			Data []struct {
				Changefeed     string `json:"changefeed"`
				EffectiveBytes struct {
					Value uint64 `json:"value"`
				} `json:"effective_bytes"`
			} `json:"data"`
		}
		err = json.UnmarshalRead(gz, &payload)
		_ = gz.Close()
		_ = f.Close()
		require.NoError(t, err)
		for _, item := range payload.Data {
			byName[item.Changefeed] += item.EffectiveBytes.Value
		}
	}
	return byName
}

func flushMeteringByName(t *testing.T, reporter *metering.Reporter, dir string) map[string]uint64 {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, reporter.Run(ctx))
	paths, err := filepath.Glob(filepath.Join(dir, "metering/ru/*/ticdc/pool1/*.json.gz"))
	require.NoError(t, err)
	return readMeteringTotals(t, paths...)
}

func newMinimalCoordinator(t *testing.T, ctrl *Controller) *coordinator {
	t.Helper()
	c := &coordinator{
		version:            1,
		gcTickInterval:     time.Hour,
		controller:         ctrl,
		gcCleaner:          gccleaner.New(nil, "test"),
		eventCh:            chann.NewAutoDrainChann[*Event](),
		changefeedChangeCh: make(chan []*changefeedChange),
	}
	t.Cleanup(c.eventCh.CloseAndDrain)
	return c
}

func makeMaintainerStatus(
	cfID common.ChangeFeedID,
	epoch, checkpointTs uint64,
	state heartbeatpb.ComponentState,
	bytes uint64,
) *heartbeatpb.MaintainerStatus {
	return &heartbeatpb.MaintainerStatus{
		ChangefeedID:    cfID.ToPB(),
		MaintainerEpoch: epoch,
		CheckpointTs:    checkpointTs,
		State:           state,
		MeteringBytes:   bytes,
	}
}

func newTestMeteringController(
	t *testing.T,
) (*Controller, *mock_changefeed.MockBackend, <-chan *messaging.TargetMessage, string) {
	t.Helper()
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	dir := t.TempDir()
	cfg := original.Clone()
	cfg.ClusterID = "cluster-1"
	cfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(dir).WithSharedPoolID("pool1")
	config.StoreGlobalServerConfig(cfg)

	reporter, err := metering.New(1)
	require.NoError(t, err)
	t.Cleanup(reporter.Close)

	mockCtrl := gomock.NewController(t)
	backend := mock_changefeed.NewMockBackend(mockCtrl)
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)
	appcontext.SetService(appcontext.SchemaStore, eventservice.NewMockSchemaStore())

	nodeManager := watcher.NewNodeManager(nil, nil)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)
	for _, id := range []node.ID{"node-a", "node-b"} {
		nodeManager.GetAliveNodes()[id] = &node.Info{ID: id}
	}

	self := &node.Info{ID: "coordinator"}
	db := changefeed.NewChangefeedDB(1)
	taskScheduler := threadpool.NewThreadPool(1)
	t.Cleanup(taskScheduler.Stop)

	ctrl := &Controller{
		version:            1,
		selfNode:           self,
		initialized:        atomic.NewBool(false),
		backend:            backend,
		changefeedDB:       db,
		pdClock:            pdutil.NewClockWithValue4Test(time.UnixMilli(2000)),
		operatorController: operator.NewOperatorController(self, db, backend, nil, 10),
		nodeManager:        nodeManager,
		taskScheduler:      taskScheduler,
		scheduler: scheduler.NewController(map[string]scheduler.Scheduler{
			scheduler.BasicScheduler: noopScheduler{},
		}),
		messageCenter: mc,
		metering:      reporter,
	}
	return ctrl, backend, mc.GetMessageChannel(), dir
}

func TestMeteringCoordinatorInit(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	base := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(base, []byte("existing file"), 0o600))
	disabledDir := filepath.Join(t.TempDir(), "metering")

	for _, tc := range []struct {
		name    string
		cfg     *meteringconfig.MeteringConfig
		wantErr bool
	}{
		{"unsupported provider", &meteringconfig.MeteringConfig{Type: "unknown"}, true},
		{"provider initialization", meteringconfig.NewMeteringConfig().WithLocalFS(filepath.Join(base, "child")), true},
		{"absent", nil, false},
		{"empty type", &meteringconfig.MeteringConfig{Bucket: "unused"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := original.Clone()
			cfg.ClusterID = "prod-us-1"
			cfg.Metering = tc.cfg
			config.StoreGlobalServerConfig(cfg)
			c := newMinimalCoordinator(t, &Controller{
				changefeedDB:       changefeed.NewChangefeedDB(1),
				operatorController: &operator.Controller{},
			})
			if tc.wantErr {
				require.Error(t, c.Run(t.Context()))
				require.Nil(t, c.controller.metering)
				return
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- c.Run(ctx) }()
			// An unbuffered submission completes only after Run initializes and enters its event loop.
			select {
			case c.changefeedChangeCh <- nil:
			case err := <-done:
				t.Fatalf("coordinator exited early: %v", err)
			case <-time.After(10 * time.Second):
				t.Fatal("coordinator did not start")
			}
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
			require.Nil(t, c.controller.metering)
			require.NoDirExists(t, disabledDir)
		})
	}
}

func TestCoordinatorMeteringReportingAndShutdownFlush(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	startCoord := func(t *testing.T, ctx context.Context) (*Controller, <-chan error) {
		t.Helper()
		ctrl := &Controller{
			changefeedDB:       changefeed.NewChangefeedDB(1),
			operatorController: &operator.Controller{},
		}
		c := newMinimalCoordinator(t, ctrl)
		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()
		select {
		case c.changefeedChangeCh <- nil:
		case err := <-done:
			t.Fatalf("coordinator exited early: %v", err)
		}
		return ctrl, done
	}

	setLocalFSCfg := func(dir string) {
		cfg := original.Clone()
		cfg.ClusterID = "cluster-1"
		cfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(dir).WithSharedPoolID("pool1")
		config.StoreGlobalServerConfig(cfg)
	}

	dir := t.TempDir()
	setLocalFSCfg(dir)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctrl, done := startCoord(t, ctx)

		// Empty tick skips storage write.
		time.Sleep(time.Minute)
		synctest.Wait()
		paths, err := filepath.Glob(filepath.Join(dir, "metering/ru/*/ticdc/pool1/*.json.gz"))
		require.NoError(t, err)
		require.Empty(t, paths)

		// Tick hitting ErrFileExists preserves existing object and merges delta into next minute.
		nextMinute := time.Now().Truncate(time.Minute).Add(time.Minute).Unix()
		conflictPath := meteringFilePath(dir, nextMinute)
		require.NoError(t, os.MkdirAll(filepath.Dir(conflictPath), 0o755))
		require.NoError(t, os.WriteFile(conflictPath, []byte("existing"), 0o644))

		cf := common.NewChangeFeedIDWithName("cf-a", "ks-a")
		ctrl.metering.Observe(cf, 0, 0)
		ctrl.metering.Observe(cf, 1, 500)
		time.Sleep(time.Minute)
		synctest.Wait()
		rawConflict, err := os.ReadFile(conflictPath)
		require.NoError(t, err)
		require.Equal(t, []byte("existing"), rawConflict)

		ctrl.metering.Observe(cf, 1, 750)
		time.Sleep(time.Minute)
		synctest.Wait()
		require.Equal(t, map[string]uint64{"cf-a": 750}, readMeteringTotals(t, meteringFilePath(dir, nextMinute+60)))

		// Shutdown flush skips occupied slot and flushes deleted changefeed balance to nextMinute+180.
		ctrl.metering.Observe(cf, 1, 870)
		ctrl.metering.Forget(cf)
		shutdownCollisionPath := meteringFilePath(dir, nextMinute+120)
		require.NoError(t, os.MkdirAll(filepath.Dir(shutdownCollisionPath), 0o755))
		require.NoError(t, os.WriteFile(shutdownCollisionPath, []byte("prior-term"), 0o644))

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Equal(t, map[string]uint64{"cf-a": 120}, readMeteringTotals(t, meteringFilePath(dir, nextMinute+180)))
	})

	failDir := t.TempDir()
	setLocalFSCfg(failDir)
	synctest.Test(t, func(t *testing.T) {
		require.NoError(t, os.WriteFile(filepath.Join(failDir, "metering"), []byte("blocker"), 0o644))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ctrl, done := startCoord(t, ctx)

		cf := common.NewChangeFeedIDWithName("cf-fail", "ks-fail")
		ctrl.metering.Observe(cf, 0, 0)
		ctrl.metering.Observe(cf, 1, 250)
		time.Sleep(time.Minute)
		synctest.Wait()
		require.ErrorIs(t, <-done, errors.ErrExternalStorageAPI)
	})
}

func TestControllerMeteringBootstrapAnchorAndEpochBump(t *testing.T) {
	ctrl, _, msgCh, dir := newTestMeteringController(t)
	nodeA, nodeB := node.ID("node-a"), node.ID("node-b")

	addCF := func(name, keyspace string, epoch uint64) (common.ChangeFeedID, *changefeed.Changefeed, *config.ChangeFeedInfo) {
		cfID := common.NewChangeFeedIDWithName(name, keyspace)
		info := &config.ChangeFeedInfo{
			ChangefeedID: cfID,
			Epoch:        epoch,
			SinkURI:      "blackhole://",
			Config:       config.GetDefaultReplicaConfig(),
			State:        config.StateNormal,
		}
		cf := changefeed.NewChangefeed(cfID, info, 100, false)
		ctrl.changefeedDB.AddReplicatingMaintainer(cf, nodeA)
		return cfID, cf, info
	}

	cfID, cf, info := addCF("payments", "tenant-a", 7)
	ctrl.metering.Observe(cfID, 7, 1000)
	_ = ctrl.handleSingleMaintainerStatus(nodeA, makeMaintainerStatus(cfID, 6, 115, heartbeatpb.ComponentState_Working, 999), cfID)

	info.Epoch = 8
	_ = ctrl.handleSingleMaintainerStatus(nodeA, makeMaintainerStatus(cfID, 8, 120, heartbeatpb.ComponentState_Working, 500), cfID)
	select {
	case unexpected := <-msgCh:
		t.Fatalf("unexpected control message emitted: %#v", unexpected)
	default:
	}

	moveOp := operator.NewMoveMaintainerOperator(ctrl.changefeedDB, cf, nodeA, nodeB)
	bumped := *info
	bumped.Epoch = 9
	cf.SetInfo(&bumped)
	require.True(t, ctrl.operatorController.AddOperator(moveOp))
	_ = ctrl.handleSingleMaintainerStatus(nodeA, makeMaintainerStatus(cfID, 8, 150, heartbeatpb.ComponentState_Stopped, 950), cfID)
	_ = ctrl.handleSingleMaintainerStatus(nodeA, makeMaintainerStatus(cfID, 8, 150, heartbeatpb.ComponentState_Stopped, 1200), cfID)

	cfPauseID, _, _ := addCF("cf-pause", common.DefaultKeyspaceName, 3)
	ctrl.metering.Observe(cfPauseID, 3, 200)
	pauseOp := ctrl.operatorController.StopChangefeed(t.Context(), cfPauseID, false)
	_ = ctrl.handleSingleMaintainerStatus(nodeA, makeMaintainerStatus(cfPauseID, 3, 160, heartbeatpb.ComponentState_Stopped, 560), cfPauseID)
	require.True(t, pauseOp.IsFinished())
	_ = ctrl.handleSingleMaintainerStatus(nodeA, makeMaintainerStatus(cfPauseID, 3, 160, heartbeatpb.ComponentState_Stopped, 999), cfPauseID)

	cfDelID, _, _ := addCF("cf-del", common.DefaultKeyspaceName, 4)
	ctrl.metering.Observe(cfDelID, 4, 300)
	delOp := ctrl.operatorController.StopChangefeed(t.Context(), cfDelID, true)
	_ = ctrl.handleSingleMaintainerStatus(nodeA, makeMaintainerStatus(cfDelID, 4, 170, heartbeatpb.ComponentState_Stopped, 750), cfDelID)
	require.True(t, delOp.IsFinished())

	cfStaleID, _, _ := addCF("cf-stale", common.DefaultKeyspaceName, 2)
	ctrl.metering.Observe(cfStaleID, 2, 100)
	staleOp := ctrl.operatorController.StopRemoteMaintainerWithMaintainerEpoch(cfStaleID, nodeB, false, 1)
	_ = ctrl.handleSingleMaintainerStatus(nodeB, makeMaintainerStatus(cfStaleID, 1, 120, heartbeatpb.ComponentState_Stopped, 500), cfStaleID)
	require.True(t, staleOp.IsFinished())

	require.Equal(t, map[string]uint64{
		"payments": 950,
		"cf-pause": 360,
		"cf-del":   450,
	}, flushMeteringByName(t, ctrl.metering, dir))
}

func TestControllerFinishBootstrapAnchorsRunningAndAbsentChangefeeds(t *testing.T) {
	ctrl, backend, _, dir := newTestMeteringController(t)
	nodeA := node.ID("node-a")

	cfRunning := common.NewChangeFeedIDWithName("cf-running", common.DefaultKeyspaceName)
	cfAbsent := common.NewChangeFeedIDWithName("cf-absent", common.DefaultKeyspaceName)
	newMeta := func(id common.ChangeFeedID, epoch, cp uint64) *changefeed.ChangefeedMetaWrapper {
		return &changefeed.ChangefeedMetaWrapper{
			Info: &config.ChangeFeedInfo{
				ChangefeedID: id,
				Config:       config.GetDefaultReplicaConfig(),
				SinkURI:      "blackhole://",
				State:        config.StateNormal,
				Epoch:        epoch,
			},
			Status: &config.ChangeFeedStatus{CheckpointTs: cp},
		}
	}
	backend.EXPECT().GetAllChangefeeds(gomock.Any()).Return(map[common.ChangeFeedID]*changefeed.ChangefeedMetaWrapper{
		cfRunning: newMeta(cfRunning, 7, 200),
		cfAbsent:  newMeta(cfAbsent, 1, 100),
	}, nil).Times(1)

	runStatus := makeMaintainerStatus(cfRunning, 7, 200, heartbeatpb.ComponentState_Working, 1000)
	runStatus.BootstrapDone = true
	ctrl.finishBootstrap(t.Context(), map[common.ChangeFeedID][]remoteMaintainer{
		cfRunning: {{nodeID: nodeA, status: runStatus}},
	})

	require.Empty(t, flushMeteringByName(t, ctrl.metering, dir))

	_ = ctrl.handleSingleMaintainerStatus(nodeA, makeMaintainerStatus(cfRunning, 7, 210, heartbeatpb.ComponentState_Working, 1640), cfRunning)
	ctrl.metering.Observe(cfAbsent, 1, 250)

	require.Equal(t, map[string]uint64{
		"cf-absent":  250,
		"cf-running": 640,
	}, flushMeteringByName(t, ctrl.metering, dir))
}
