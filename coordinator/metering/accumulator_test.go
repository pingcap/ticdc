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

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/stretchr/testify/require"
)

func TestAccumulatorConcurrencyAndDeletion(t *testing.T) {
	t.Parallel()

	acc := NewAccumulator()

	cf1 := common.NewChangeFeedIDWithName("cf-1", "ks-1")
	acc.Anchor(cf1, 0, 0)

	// Initial epoch 1 counts from 0.
	acc.Observe(cf1, 1, 100)

	// Duplicate or regressed totals in the same epoch are ignored without double-counting.
	acc.Observe(cf1, 1, 100)
	acc.Observe(cf1, 1, 80)

	// Snapshot pending state, then concurrently observe more bytes AND delete cf1 before Commit.
	snap, total := acc.Snapshot()
	require.Equal(t, uint64(100), total)
	require.Len(t, snap, 1)
	require.Equal(t, uint64(100), snap[0].EffectiveBytes)

	acc.Observe(cf1, 1, 125)
	acc.Forget(cf1)

	// Commit must deduct only the snapshotted 100 bytes, leaving 25.
	require.Equal(t, uint64(25), acc.Commit(snap))

	// Next upload commits the remaining 25 bytes and cleans up the pending entry.
	snap, total = acc.Snapshot()
	require.Equal(t, uint64(25), total)
	require.Len(t, snap, 1)
	require.Equal(t, uint64(25), snap[0].EffectiveBytes)
	require.Zero(t, acc.Commit(snap))
	snap, total = acc.Snapshot()
	require.Zero(t, total)
	require.Empty(t, snap)
}

func TestAccumulatorSteadyStatePacketLossDuplicateAndReorder(t *testing.T) {
	t.Parallel()

	acc := NewAccumulator()
	cf1 := common.NewChangeFeedIDWithName("cf-1", "ks-1")
	cf2 := common.NewChangeFeedIDWithName("cf-2", "ks-1")

	acc.Anchor(cf1, 0, 0)
	acc.Anchor(cf2, 5, 1000)

	committed := make(map[string]uint64)
	commitCycle := func(wantCycleTotal uint64) {
		snap, total := acc.Snapshot()
		require.Equal(t, wantCycleTotal, total)
		for _, rec := range snap {
			committed[rec.ChangefeedName] += rec.EffectiveBytes
		}
		require.Zero(t, acc.Commit(snap))
	}

	// Cycle 1:
	// - cf1 (epoch 1): 100 dropped, 300 arrives, 300 duplicated, 150 out-of-order => +300
	// - cf2 (epoch 5): 1100 dropped, 1400 arrives, 1200 out-of-order, 1400 duplicated => +400
	acc.Observe(cf1, 1, 300)
	acc.Observe(cf1, 1, 300)
	acc.Observe(cf1, 1, 150)
	acc.Observe(cf2, 5, 1400)
	acc.Observe(cf2, 5, 1200)
	acc.Observe(cf2, 5, 1400)
	commitCycle(700)
	require.Equal(t, uint64(300), committed["cf-1"])
	require.Equal(t, uint64(400), committed["cf-2"])

	// Cycle 2:
	// - cf1 (epoch 1): 450 dropped, 700 arrives, 500 out-of-order, 700 duplicated => +400 (total 700)
	// - cf2 (epoch 5): 1850 arrives, 1600 out-of-order => +450 (total 850)
	acc.Observe(cf1, 1, 700)
	acc.Observe(cf1, 1, 500)
	acc.Observe(cf1, 1, 700)
	acc.Observe(cf2, 5, 1850)
	acc.Observe(cf2, 5, 1600)
	commitCycle(850)

	require.Equal(t, uint64(700), committed["cf-1"])
	require.Equal(t, uint64(850), committed["cf-2"])
	require.Equal(t, uint64(1550), committed["cf-1"]+committed["cf-2"])
	require.False(t, acc.HasPending())
}

func TestAccumulatorLifecyclePauseResumeDelete(t *testing.T) {
	t.Parallel()

	acc := NewAccumulator()
	cf1 := common.NewChangeFeedIDWithName("cf-1", "ks-1")

	// Active epoch 1 accumulates traffic through Pause final close report (300).
	acc.Anchor(cf1, 0, 0)
	acc.Observe(cf1, 1, 100)
	acc.Observe(cf1, 1, 300)
	snap, total := acc.Snapshot()
	require.Equal(t, uint64(300), total)
	require.Zero(t, acc.Commit(snap))

	// Idle period while paused produces no pending delta.
	require.False(t, acc.HasPending())
	snap, total = acc.Snapshot()
	require.Empty(t, snap)
	require.Zero(t, total)

	// Resume allocates maintainer_epoch = 2 > 1; Coordinator counts from 0 without
	// dropping against pre-pause lastTotal (300) or double-counting pre-pause bytes.
	acc.Observe(cf1, 2, 120)
	require.True(t, acc.HasPending())

	// Delete calls Forget(cf1), clearing baseline while preserving unreported pending (120).
	acc.Forget(cf1)

	// Recreated changefeed with the same external DisplayName but new ChangeFeedID
	// starts at {0, 0} and merges cleanly alongside the unreleased pre-delete balance.
	cf2 := common.NewChangeFeedIDWithName("cf-1", "ks-1")
	acc.Anchor(cf2, 0, 0)
	acc.Observe(cf2, 1, 80)

	snap, total = acc.Snapshot()
	require.Equal(t, uint64(200), total)
	require.Len(t, snap, 1)
	require.Equal(t, "cf-1", snap[0].ChangefeedName)
	require.Equal(t, uint64(200), snap[0].EffectiveBytes)
	require.Zero(t, acc.Commit(snap))
	require.False(t, acc.HasPending())
}
