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

package maintainer

import (
	"testing"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/bootstrap"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/stretchr/testify/require"
)

func TestMaintainerCloseResponseAbsorbsFinalMeteringBytes(t *testing.T) {
	t.Parallel()

	cfID := common.NewChangeFeedIDWithName("cf-close", "default")
	nodeA := node.ID("node-a")
	m := &Maintainer{
		changefeedID: cfID,
		info:         &config.ChangeFeedInfo{Epoch: 2},
		closedNodes:  make(map[node.ID]struct{}),
	}
	m.removing.Store(true)

	m.metering.Observe(nodeA, 3, 200)
	m.metering.Observe(nodeA, 3, 500)
	require.Equal(t, uint64(300), m.metering.TotalBytes())

	// Unsuccessful close responses do not absorb trailing metering bytes or close the node.
	m.onMaintainerCloseResponse(nodeA, &heartbeatpb.MaintainerCloseResponse{
		ChangefeedID:    cfID.ToPB(),
		Success:         false,
		MaintainerEpoch: 2,
		DmEpoch:         3,
		MeteringBytes:   999,
	})
	require.Equal(t, uint64(300), m.metering.TotalBytes())
	require.Empty(t, m.closedNodes)

	// Stale maintainer epochs are ignored by fence validation.
	m.onMaintainerCloseResponse(nodeA, &heartbeatpb.MaintainerCloseResponse{
		ChangefeedID:    cfID.ToPB(),
		Success:         true,
		MaintainerEpoch: 1,
		DmEpoch:         3,
		MeteringBytes:   999,
	})
	require.Equal(t, uint64(300), m.metering.TotalBytes())
	require.Empty(t, m.closedNodes)

	// Successful close absorbs the final delta cleanly.
	m.onMaintainerCloseResponse(nodeA, &heartbeatpb.MaintainerCloseResponse{
		ChangefeedID:    cfID.ToPB(),
		Success:         true,
		MaintainerEpoch: 2,
		DmEpoch:         3,
		MeteringBytes:   750,
	})
	require.Equal(t, uint64(550), m.metering.TotalBytes())
	require.Contains(t, m.closedNodes, nodeA)
}

func TestMaintainerBootstrapResponseAnchorsSurvivingDM(t *testing.T) {
	t.Parallel()

	cfID := common.NewChangeFeedIDWithName("cf-bootstrap", "default")
	nodeA := node.ID("node-a")
	nodeB := node.ID("node-b")
	bootstrapper := bootstrap.NewBootstrapper[heartbeatpb.MaintainerBootstrapResponse](
		"test",
		func(id node.ID, addr string) *messaging.TargetMessage { return nil },
	)
	_, _, _, _ = bootstrapper.HandleNodesChange(map[node.ID]*node.Info{
		nodeA: {ID: nodeA},
		nodeB: {ID: nodeB},
	})

	m := &Maintainer{
		changefeedID: cfID,
		selfNode:     &node.Info{ID: "self"},
		info:         &config.ChangeFeedInfo{Epoch: 2},
		controller:   &Controller{},
		bootstrapper: bootstrapper,
	}

	// Stale maintainer epoch bootstrap responses are fenced before anchoring metering baselines.
	m.onMaintainerBootstrapResponse(&messaging.TargetMessage{
		From: nodeA,
		Type: messaging.TypeMaintainerBootstrapResponse,
		Message: []messaging.IOTypeT{&heartbeatpb.MaintainerBootstrapResponse{
			ChangefeedID:    cfID.ToPB(),
			MaintainerEpoch: 1,
			DmEpoch:         2,
			MeteringBytes:   999,
		}},
	})
	require.Zero(t, m.metering.TotalBytes())

	// Current maintainer epoch response anchors surviving DM without double-counting history (500).
	// If the stale response (999) had anchored, Anchor(500) would not override it and Observe(720) would add 0.
	m.onMaintainerBootstrapResponse(&messaging.TargetMessage{
		From: nodeA,
		Type: messaging.TypeMaintainerBootstrapResponse,
		Message: []messaging.IOTypeT{&heartbeatpb.MaintainerBootstrapResponse{
			ChangefeedID:    cfID.ToPB(),
			MaintainerEpoch: 2,
			DmEpoch:         2,
			MeteringBytes:   500,
		}},
	})
	require.Zero(t, m.metering.TotalBytes())

	// Normal and removing-state heartbeats route through onHeartbeatRequest:
	// - anchored nodeA adds post-takeover increments (+220)
	// - unbootstrapped nodeB defensively anchors on its first heartbeat (0), then adds (+80)
	// - removing=true continues absorbing same/higher dmEpoch deltas (+90)
	m.initialized.Store(true)
	m.onHeartbeatRequest(&messaging.TargetMessage{
		From: nodeA,
		Message: []messaging.IOTypeT{&heartbeatpb.HeartBeatRequest{
			DmEpoch:       2,
			MeteringBytes: 720,
		}},
	})
	require.Equal(t, uint64(220), m.metering.TotalBytes())

	m.onHeartbeatRequest(&messaging.TargetMessage{
		From: nodeB,
		Message: []messaging.IOTypeT{&heartbeatpb.HeartBeatRequest{
			DmEpoch:       5,
			MeteringBytes: 400,
		}},
	})
	require.Equal(t, uint64(220), m.metering.TotalBytes())

	m.onHeartbeatRequest(&messaging.TargetMessage{
		From: nodeB,
		Message: []messaging.IOTypeT{&heartbeatpb.HeartBeatRequest{
			DmEpoch:       5,
			MeteringBytes: 480,
		}},
	})
	require.Equal(t, uint64(300), m.metering.TotalBytes())

	m.removing.Store(true)
	m.onHeartbeatRequest(&messaging.TargetMessage{
		From: nodeA,
		Message: []messaging.IOTypeT{&heartbeatpb.HeartBeatRequest{
			DmEpoch:       3,
			MeteringBytes: 90,
		}},
	})
	require.Equal(t, uint64(390), m.metering.TotalBytes())
}
