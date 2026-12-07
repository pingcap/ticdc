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
	"time"

	"github.com/pingcap/ticdc/pkg/node"
	"github.com/stretchr/testify/require"
)

func TestMeteringCollectorMultiDMAndAckGating(t *testing.T) {
	var mc meteringCollector
	mc.SetInitialState(10, 0)

	n1 := node.ID("node-1")
	n2 := node.ID("node-2")
	activeCalls := 0
	getActive := func() []node.ID {
		activeCalls++
		return []node.ID{n1, n2}
	}
	now := time.Now()

	// Both DMs have no sealed data for (10, 1) yet.
	res := mc.OnHeartbeat(n1, 0, 0, 0, getActive, now)
	require.Equal(t, int64(10), res.cmdCoordinatorVersion)
	require.Equal(t, uint64(1), res.cmdSeq)
	require.False(t, res.roundCompleted)
	require.Equal(t, 1, activeCalls)

	res = mc.OnHeartbeat(n2, 0, 0, 0, getActive, now)
	require.Equal(t, int64(10), res.cmdCoordinatorVersion)
	require.Equal(t, uint64(1), res.cmdSeq)
	require.False(t, res.roundCompleted)

	// n1 reports round 1; round is still incomplete until n2 reports.
	res = mc.OnHeartbeat(n1, 10, 1, 300, getActive, now)
	require.Zero(t, res.cmdCoordinatorVersion)
	require.False(t, res.roundCompleted)
	version, _, _ := mc.CompletedRound()
	require.Zero(t, version)

	// n2 reports round 1 -> round completes with sum 300 + 700 = 1000.
	res = mc.OnHeartbeat(n2, 10, 1, 700, getActive, now)
	require.Zero(t, res.cmdCoordinatorVersion)
	require.True(t, res.roundCompleted)
	version, seq, bytes := mc.CompletedRound()
	require.Equal(t, int64(10), version)
	require.Equal(t, uint64(1), seq)
	require.Equal(t, uint64(1000), bytes)

	// Before ACK arrives, collector must NOT advance targetSeq or recompute active nodes.
	callsBefore := activeCalls
	res = mc.OnHeartbeat(n1, 10, 1, 300, getActive, now)
	require.Zero(t, res.cmdCoordinatorVersion)
	require.False(t, res.roundCompleted)
	require.Equal(t, callsBefore, activeCalls)

	// Coordinator ACKs (10, 1) -> collector advances to targetSeq = 2 after 1s interval.
	mc.OnAck(10, 1, now)
	version, _, _ = mc.CompletedRound()
	require.Zero(t, version)

	// Before roundInterval elapses, OnHeartbeat is throttled and skips active node lookup.
	res = mc.OnHeartbeat(n1, 10, 1, 300, getActive, now)
	require.Zero(t, res.cmdCoordinatorVersion)
	require.False(t, res.roundCompleted)
	require.Equal(t, callsBefore, activeCalls)

	res = mc.OnHeartbeat(n1, 10, 1, 300, getActive, now.Add(defaultMeteringRoundInterval))
	require.Equal(t, int64(10), res.cmdCoordinatorVersion)
	require.Equal(t, uint64(2), res.cmdSeq)
	require.False(t, res.roundCompleted)
	require.Equal(t, callsBefore+1, activeCalls)
}

func TestMeteringCollectorRecoveryAndFailover(t *testing.T) {
	var mc meteringCollector
	// Maintainer restarts inheriting (coordinatorVersion=10, lastSeq=5) from Coordinator.
	mc.SetInitialState(10, 5)

	dm1 := node.ID("dm-1")
	dm2 := node.ID("dm-2")
	active := func() []node.ID { return []node.ID{dm1, dm2} }
	now := time.Now()

	res := mc.OnHeartbeat(dm1, 0, 0, 0, active, now)
	require.Equal(t, int64(10), res.cmdCoordinatorVersion)
	require.Equal(t, uint64(6), res.cmdSeq)
	require.False(t, res.roundCompleted)

	// dm1 reports round 6, then dm2 stalls past threshold -> reported with rate limit.
	res = mc.OnHeartbeat(dm1, 10, 6, 450, active, now)
	require.False(t, res.roundCompleted)
	require.Empty(t, res.missingNodes)

	res = mc.OnHeartbeat(dm1, 10, 6, 450, active, now.Add(meteringRoundStallThreshold))
	require.False(t, res.roundCompleted)
	require.Equal(t, uint64(6), res.targetSeq)
	require.Equal(t, []node.ID{dm2}, res.missingNodes)

	res = mc.OnHeartbeat(dm1, 10, 6, 450, active, now.Add(meteringRoundStallThreshold+10*time.Second))
	require.Empty(t, res.missingNodes)

	completed := mc.RemoveNode(dm2, []node.ID{dm1})
	require.True(t, completed)
	version, seq, bytes := mc.CompletedRound()
	require.Equal(t, int64(10), version)
	require.Equal(t, uint64(6), seq)
	require.Equal(t, uint64(450), bytes)

	// Coordinator failover bumps coordinator_version -> collector resets cleanly to seq=1.
	mc.SetCoordinatorVersion(11)
	version, _, _ = mc.CompletedRound()
	require.Zero(t, version)

	// Stale SetCoordinatorVersion(10) after SetCoordinatorVersion(11) must be ignored and keep version=11 intact.
	mc.OnHeartbeat(dm1, 10, 6, 450, func() []node.ID { return []node.ID{dm1} }, now)
	mc.SetCoordinatorVersion(10)
	res = mc.OnHeartbeat(dm1, 10, 6, 450, func() []node.ID { return []node.ID{dm1} }, now)
	require.Equal(t, int64(11), res.cmdCoordinatorVersion)
	require.Equal(t, uint64(1), res.cmdSeq)
	require.False(t, res.roundCompleted)

	// SetCoordinatorVersion(0) disables metering cleanly.
	mc.SetCoordinatorVersion(0)
	calls := 0
	res = mc.OnHeartbeat(dm1, 11, 1, 100, func() []node.ID {
		calls++
		return []node.ID{dm1}
	}, now)
	require.Zero(t, res.cmdCoordinatorVersion)
	require.Zero(t, calls)
}

func TestMeteringCollectorOnAckClearsPartialRound(t *testing.T) {
	var mc meteringCollector
	mc.SetInitialState(10, 5)

	n1 := node.ID("node-1")
	n2 := node.ID("node-2")
	active := func() []node.ID { return []node.ID{n1, n2} }
	now := time.Now()

	// node-1 reports partial round 6, then a catch-up ACK advances targetSeq to 7.
	res := mc.OnHeartbeat(n1, 10, 6, 450, active, now)
	require.False(t, res.roundCompleted)

	mc.OnAck(10, 6, now)

	// node-2 reporting round 7 must NOT complete round 7 using node-1's stale seq=6 bytes.
	next := now.Add(defaultMeteringRoundInterval)
	res = mc.OnHeartbeat(n2, 10, 7, 200, active, next)
	require.False(t, res.roundCompleted)
	version, _, _ := mc.CompletedRound()
	require.Zero(t, version)

	// node-1 receives seal command for (10, 7) and completes round 7 cleanly.
	res = mc.OnHeartbeat(n1, 10, 6, 450, active, next)
	require.Equal(t, int64(10), res.cmdCoordinatorVersion)
	require.Equal(t, uint64(7), res.cmdSeq)
	require.False(t, res.roundCompleted)

	res = mc.OnHeartbeat(n1, 10, 7, 100, active, next)
	require.True(t, res.roundCompleted)
	version, seq, bytes := mc.CompletedRound()
	require.Equal(t, int64(10), version)
	require.Equal(t, uint64(7), seq)
	require.Equal(t, uint64(300), bytes)
}

func TestMeteringCollectorConcurrentSetCoordinatorVersionDuringHeartbeat(t *testing.T) {
	var mc meteringCollector
	mc.SetInitialState(10, 0)

	n1 := node.ID("node-1")
	n2 := node.ID("node-2")

	now := time.Now()
	switched := false
	res := mc.OnHeartbeat(n1, 10, 1, 100, func() []node.ID {
		if !switched {
			switched = true
			mc.SetCoordinatorVersion(11)
		}
		return []node.ID{n1, n2}
	}, now)
	require.False(t, res.roundCompleted)
	require.Zero(t, res.stalledFor)
	require.Empty(t, res.missingNodes)
	require.Equal(t, int64(11), res.cmdCoordinatorVersion)
	require.Equal(t, uint64(1), res.cmdSeq)
}
