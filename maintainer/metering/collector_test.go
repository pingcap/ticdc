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

package metering

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/node"
	"github.com/stretchr/testify/require"
)

func TestMeteringCollectorAnchorObserveAndEpochBump(t *testing.T) {
	t.Parallel()

	var mc Collector
	n1 := node.ID("node-1")
	n2 := node.ID("node-2")
	legacyNode := node.ID("legacy-node")

	// Surviving DM on n1 anchored at 500 must not count historical bytes.
	mc.Observe(n1, 1, 500)
	// Newly created DM on n2 anchored at 0 counts subsequent bytes from 0.
	mc.Observe(n2, 1, 0)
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
	mc.Observe(n3, 4, 850)
	mc.Observe(n3, 4, 960) // +10
	require.Equal(t, uint64(730), mc.TotalBytes())

	// RemoveNode clears per-node baseline; re-appearing reports anchor safely.
	mc.RemoveNode(n3)
	mc.Observe(n3, 4, 1000)
	require.Equal(t, uint64(730), mc.TotalBytes())

	// Repeated bootstrap responses for the same dm_epoch must count increases
	// rather than silently advancing lastTotal.
	n4 := node.ID("node-4")
	mc.Observe(n4, 1, 500)
	mc.Observe(n4, 1, 800) // +300
	mc.Observe(n4, 1, 800) // duplicate
	mc.Observe(n4, 1, 700) // regression ignored
	mc.Observe(n4, 1, 900) // +100
	require.Equal(t, uint64(1130), mc.TotalBytes())
}

func TestMeteringCollectorSteadyStatePacketLossDuplicateAndReorder(t *testing.T) {
	t.Parallel()

	var mc Collector
	n1 := node.ID("node-1")
	n2 := node.ID("node-2")

	// n1 starts fresh at 0; n2 is a surviving DM anchored at 500.
	mc.Observe(n1, 1, 0)
	mc.Observe(n2, 3, 500)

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
