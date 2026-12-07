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

	// Legacy or disabled nodes (dm_epoch == 0) are ignored without blocking active DMs.
	mc.Observe(legacyNode, 0, 999)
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

	// RemoveNode clears per-node baseline; re-appearing reports anchor safely.
	mc.RemoveNode(n3)
	mc.Observe(n3, 4, 1000)
	require.Equal(t, uint64(720), mc.TotalBytes())
}
