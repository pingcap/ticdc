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

package scheduler

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/coordinator/changefeed"
	mock_changefeed "github.com/pingcap/ticdc/coordinator/changefeed/mock"
	"github.com/pingcap/ticdc/coordinator/drain"
	"github.com/pingcap/ticdc/coordinator/operator"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
)

func TestBalanceSchedulerStopsAfterEpochBumpFailure(t *testing.T) {
	setupCoordinatorSchedulerTestServices()
	nm := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)
	for _, id := range []node.ID{"source", "target1", "target2"} {
		nm.GetAliveNodes()[id] = &node.Info{ID: id}
	}
	db := changefeed.NewChangefeedDB(1)
	for i := range 6 {
		addReplicatingMaintainer(t, db, fmt.Sprintf("cf-%d", i), "source")
	}
	backend := mock_changefeed.NewMockBackend(gomock.NewController(t))
	calls := 0
	backend.EXPECT().BumpChangefeedEpoch(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, common.ChangeFeedID, uint64, changefeed.EpochBumpOptions) (*config.ChangeFeedInfo, error) {
			calls++
			return nil, context.DeadlineExceeded
		}).AnyTimes()
	oc := operator.NewOperatorController(&node.Info{ID: "coordinator"}, db, backend, &balanceEpochPDClient{}, 10)
	s := NewBalanceScheduler("test", 10, oc, db, 0, nil)
	s.Execute()
	require.Equal(t, 1, calls, "an epoch failure cannot be fixed by trying another task or destination")
	require.Zero(t, oc.OperatorSize())
}

type balanceEpochPDClient struct{ pd.Client }

func (*balanceEpochPDClient) GetTS(context.Context) (int64, int64, error) {
	return 100, 1, nil
}

func TestBalanceSchedulerCreatesMoveOperators(t *testing.T) {
	setupCoordinatorSchedulerTestServices()
	mc := appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)

	nodeA := node.ID("node-a")
	nodeB := node.ID("node-b")
	nodeManager.GetAliveNodes()[nodeA] = &node.Info{ID: nodeA}
	nodeManager.GetAliveNodes()[nodeB] = &node.Info{ID: nodeB}

	drainController := drain.NewController(mc)
	db := changefeed.NewChangefeedDB(1)
	addReplicatingMaintainer(t, db, "cf-a-1", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-2", nodeA)

	selfNode := &node.Info{ID: node.ID("coordinator")}
	oc := operator.NewOperatorController(selfNode, db, nil, nil, 10)
	s := NewBalanceScheduler("test", 10, oc, db, 0, drainController)
	_ = s.Execute()

	require.Equal(t, 1, oc.OperatorSize())
}

func TestBalanceSchedulerSkipsWhenDrainActive(t *testing.T) {
	setupCoordinatorSchedulerTestServices()
	mc := appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)

	drainingNode := node.ID("draining")
	nodeA := node.ID("node-a")
	nodeB := node.ID("node-b")
	nodeManager.GetAliveNodes()[drainingNode] = &node.Info{ID: drainingNode}
	nodeManager.GetAliveNodes()[nodeA] = &node.Info{ID: nodeA}
	nodeManager.GetAliveNodes()[nodeB] = &node.Info{ID: nodeB}

	drainController := drain.NewController(mc)
	drainController.ObserveHeartbeat(drainingNode, &heartbeatpb.NodeHeartbeat{
		Liveness:  heartbeatpb.NodeLiveness_DRAINING,
		NodeEpoch: 1,
	})

	db := changefeed.NewChangefeedDB(1)
	addReplicatingMaintainer(t, db, "cf-drain", drainingNode)
	addReplicatingMaintainer(t, db, "cf-a-1", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-2", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-3", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-4", nodeA)

	selfNode := &node.Info{ID: node.ID("coordinator")}
	oc := operator.NewOperatorController(selfNode, db, nil, nil, 10)
	s := NewBalanceScheduler("test", 10, oc, db, 0, drainController)
	_ = s.Execute()

	require.Equal(t, 0, oc.OperatorSize())
}

func TestBalanceSchedulerSkipsUntilObservedDrainBlockWindowExpires(t *testing.T) {
	setupCoordinatorSchedulerTestServices()
	mc := appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)

	drainingA := node.ID("draining-a")
	drainingB := node.ID("draining-b")
	nodeA := node.ID("node-a")
	nodeB := node.ID("node-b")
	nodeManager.GetAliveNodes()[drainingA] = &node.Info{ID: drainingA}
	nodeManager.GetAliveNodes()[drainingB] = &node.Info{ID: drainingB}
	nodeManager.GetAliveNodes()[nodeA] = &node.Info{ID: nodeA}
	nodeManager.GetAliveNodes()[nodeB] = &node.Info{ID: nodeB}

	drainController := drain.NewController(mc)
	drainController.ObserveHeartbeat(drainingA, &heartbeatpb.NodeHeartbeat{
		Liveness:  heartbeatpb.NodeLiveness_DRAINING,
		NodeEpoch: 1,
	})
	drainController.ObserveHeartbeat(drainingB, &heartbeatpb.NodeHeartbeat{
		Liveness:  heartbeatpb.NodeLiveness_DRAINING,
		NodeEpoch: 1,
	})

	db := changefeed.NewChangefeedDB(1)
	addReplicatingMaintainer(t, db, "cf-a-1", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-2", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-3", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-4", nodeA)

	selfNode := &node.Info{ID: node.ID("coordinator")}
	oc := operator.NewOperatorController(selfNode, db, nil, nil, 10)
	s := NewBalanceScheduler("test", 10, oc, db, 0, drainController)
	s.drainBalanceBlockedUntil = time.Time{}

	// Any observed draining node should block balance.
	_ = s.Execute()
	require.Equal(t, 0, oc.OperatorSize())

	// One node remains draining, so another observation keeps extending the block window.
	drainController.ObserveHeartbeat(drainingA, &heartbeatpb.NodeHeartbeat{
		Liveness:  heartbeatpb.NodeLiveness_ALIVE,
		NodeEpoch: 2,
	})
	_ = s.Execute()
	require.Equal(t, 0, oc.OperatorSize())

	// After drain disappears, the previously extended block window still blocks balance.
	drainController.ObserveHeartbeat(drainingB, &heartbeatpb.NodeHeartbeat{
		Liveness:  heartbeatpb.NodeLiveness_ALIVE,
		NodeEpoch: 2,
	})
	s.drainBalanceBlockedUntil = time.Now().Add(100 * time.Millisecond)
	_ = s.Execute()
	require.Equal(t, 0, oc.OperatorSize())

	s.drainBalanceBlockedUntil = time.Now().Add(-time.Millisecond)
	_ = s.Execute()
	require.Greater(t, oc.OperatorSize(), 0)
}

func TestBalanceSchedulerUsesBalanceIntervalAsDrainBlockWindow(t *testing.T) {
	setupCoordinatorSchedulerTestServices()
	mc := appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)

	drainingNode := node.ID("draining")
	nodeA := node.ID("node-a")
	nodeB := node.ID("node-b")
	nodeManager.GetAliveNodes()[drainingNode] = &node.Info{ID: drainingNode}
	nodeManager.GetAliveNodes()[nodeA] = &node.Info{ID: nodeA}
	nodeManager.GetAliveNodes()[nodeB] = &node.Info{ID: nodeB}

	drainController := drain.NewController(mc)
	drainController.ObserveHeartbeat(drainingNode, &heartbeatpb.NodeHeartbeat{
		Liveness:  heartbeatpb.NodeLiveness_DRAINING,
		NodeEpoch: 1,
	})

	db := changefeed.NewChangefeedDB(1)
	addReplicatingMaintainer(t, db, "cf-a-1", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-2", nodeA)

	selfNode := &node.Info{ID: node.ID("coordinator")}
	oc := operator.NewOperatorController(selfNode, db, nil, nil, 10)
	interval := 200 * time.Millisecond
	s := NewBalanceScheduler("test", 10, oc, db, interval, drainController)

	start := time.Now()
	_ = s.Execute()
	require.WithinDuration(t, start.Add(interval), s.drainBalanceBlockedUntil, 50*time.Millisecond)
}

func TestBalanceSchedulerSkipsWhenSchedulingFrozen(t *testing.T) {
	setupCoordinatorSchedulerTestServices()
	mc := appcontext.GetService[messaging.MessageCenter](appcontext.MessageCenter)
	nodeManager := appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName)

	nodeA := node.ID("node-a")
	nodeB := node.ID("node-b")
	nodeManager.GetAliveNodes()[nodeA] = &node.Info{ID: nodeA}
	nodeManager.GetAliveNodes()[nodeB] = &node.Info{ID: nodeB}

	drainController := drain.NewController(mc)
	drainController.SetSchedulingFrozen(true)

	db := changefeed.NewChangefeedDB(1)
	addReplicatingMaintainer(t, db, "cf-a-1", nodeA)
	addReplicatingMaintainer(t, db, "cf-a-2", nodeA)

	selfNode := &node.Info{ID: node.ID("coordinator")}
	oc := operator.NewOperatorController(selfNode, db, nil, nil, 10)
	s := NewBalanceScheduler("test", 10, oc, db, 0, drainController)
	_ = s.Execute()

	require.Equal(t, 0, oc.OperatorSize())
}

func setupCoordinatorSchedulerTestServices() {
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)
	nodeManager := watcher.NewNodeManager(nil, nil)
	appcontext.SetService(watcher.NodeManagerName, nodeManager)
}

func addReplicatingMaintainer(
	t *testing.T,
	db *changefeed.ChangefeedDB,
	name string,
	nodeID node.ID,
) common.ChangeFeedID {
	t.Helper()

	cfID := common.NewChangeFeedIDWithName(name, common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{
		ChangefeedID: cfID,
		SinkURI:      fmt.Sprintf("blackhole://%s", name),
		Config:       config.GetDefaultReplicaConfig(),
		State:        config.StateNormal,
	}
	cf := changefeed.NewChangefeed(cfID, info, 1, false)
	db.AddReplicatingMaintainer(cf, nodeID)
	return cfID
}
