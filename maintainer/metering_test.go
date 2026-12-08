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

func TestMeteringCollectorAnchorObserveAndEpochBump(t *testing.T) {
	t.Parallel()

	var mc meteringCollector
	n1 := node.ID("node-1")
	n2 := node.ID("node-2")
	legacyNode := node.ID("legacy-node")

	// Surviving DM on n1 anchored at 500 must not count historical bytes.
	mc.Anchor(n1, 1, 500)
	// Newly created DM on n2 anchored at 0 counts subsequent bytes from 0.
	mc.Anchor(n2, 1, 0)
	require.Zero(t, mc.TotalBytes())

	// Legacy or non-metering nodes report zero metering bytes and contribute zero delta without blocking active DMs.
	mc.Observe(legacyNode, 0, 0)
	mc.Observe(n1, 1, 800) // +300
	mc.Observe(n2, 1, 250) // +250
	require.Equal(t, uint64(550), mc.TotalBytes())

	// Duplicate or regressed reports for the same dm_epoch are ignored.
	mc.Observe(n1, 1, 800)
	mc.Observe(n1, 1, 700)
	require.Equal(t, uint64(550), mc.TotalBytes())

	// Recreated DM on the same node ID with a strictly higher dm_epoch counts from 0.
	mc.Observe(n1, 2, 120) // +120
	require.Equal(t, uint64(670), mc.TotalBytes())

	// Stale dm_epoch packet arriving late is ignored.
	mc.Observe(n1, 1, 1000)
	require.Equal(t, uint64(670), mc.TotalBytes())

	// Unanchored early heartbeat is defensively anchored without adding unknown history.
	n3 := node.ID("node-3")
	mc.Observe(n3, 4, 900)
	require.Equal(t, uint64(670), mc.TotalBytes())
	mc.Observe(n3, 4, 950) // +50
	require.Equal(t, uint64(720), mc.TotalBytes())

	// A delayed MaintainerBootstrapResponse for the same dm_epoch must not regress
	// lastTotal or cause double-counting on subsequent heartbeats.
	mc.Anchor(n3, 4, 850)
	mc.Observe(n3, 4, 960) // +10
	require.Equal(t, uint64(730), mc.TotalBytes())

	// RemoveNode clears per-node baseline; re-appearing reports anchor safely.
	mc.RemoveNode(n3)
	mc.Observe(n3, 4, 1000)
	require.Equal(t, uint64(730), mc.TotalBytes())
}

func TestMeteringCollectorSteadyStatePacketLossDuplicateAndReorder(t *testing.T) {
	t.Parallel()

	var mc meteringCollector
	n1 := node.ID("node-1")
	n2 := node.ID("node-2")

	// n1 starts fresh at 0; n2 is a surviving DM anchored at 500.
	mc.Anchor(n1, 1, 0)
	mc.Anchor(n2, 3, 500)

	// n1 sequence 100 -> 250 -> 400 -> 600 with 250 dropped, 400 duplicated,
	// and 100 arriving out-of-order after 400. Expected delta: 600.
	// n2 sequence 500 -> 650 -> 900 -> 1200 with 650 dropped, 900 duplicated,
	// and 550 arriving late. Expected delta: 700.
	mc.Observe(n1, 1, 400)
	mc.Observe(n2, 3, 900)
	mc.Observe(n1, 1, 400) // duplicate
	mc.Observe(n1, 1, 100) // out-of-order older packet
	mc.Observe(n2, 3, 900) // duplicate
	mc.Observe(n2, 3, 550) // out-of-order older packet
	mc.Observe(n1, 1, 600)
	mc.Observe(n2, 3, 1200)

	require.Equal(t, uint64(1300), mc.TotalBytes())

	// Additional duplicates and stale packets after convergence must not change the total.
	mc.Observe(n1, 1, 600)
	mc.Observe(n1, 1, 250)
	mc.Observe(n2, 3, 1200)
	mc.Observe(n2, 2, 9999)
	require.Equal(t, uint64(1300), mc.TotalBytes())
}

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

	m.metering.Anchor(nodeA, 3, 200)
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
			MeteringBytes:   500,
		}},
	})
	require.Zero(t, m.metering.TotalBytes())
	require.Empty(t, m.metering.lastByNode)

	// Current maintainer epoch response anchors surviving DM without double-counting history (500).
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

	// Only post-takeover increments on dm_epoch 2 are accumulated.
	m.metering.Observe(nodeA, 2, 720)
	require.Equal(t, uint64(220), m.metering.TotalBytes())

	// Recreated DM on the same node with higher dm_epoch counts from 0.
	m.metering.Observe(nodeA, 3, 90)
	require.Equal(t, uint64(310), m.metering.TotalBytes())
}
