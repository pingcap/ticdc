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
	"math/rand"
	"testing"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"github.com/stretchr/testify/require"
)

func steadyNodeLoad(id string, rates resource.Load) *heartbeatpb.NodeLoad {
	return rates.ToNodeLoad(id, rates)
}

func sinkNodeLoad(id string, rate float64) *heartbeatpb.NodeLoad {
	return steadyNodeLoad(id, resource.Load{resource.Sink: rate})
}

func TestTrafficBalanceRequiresLatestNodeWindow(t *testing.T) {
	for _, tc := range []struct {
		name           string
		smoothedSource float64
		currentSource  float64
		target         float64
		dispatcherRate float32
		moves          int
	}{
		{"endedBurst", 49.4, 20, 25, 20, 0},
		{"currentHotspot", 49.4, 100, 25, 20, 1},
		{"steadyDispatcherAfterBurst", 42.04, 10, 20, 5, 0},
	} {
		cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
		nm.GetAliveNodes()[self] = &node.Info{ID: self}
		nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
		for i, id := range []node.ID{self, "target"} {
			r := addReplicatingSpan(t, cfID, sc, int64(i+1), id)
			rate := tc.dispatcherRate * (1 << 20)
			if id == "target" {
				rate = float32(tc.target) * (1 << 20)
			}
			r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: rate})
		}
		source := resource.Load{resource.Sink: tc.smoothedSource * (1 << 20)}.ToNodeLoad(
			self.String(), resource.Load{resource.Sink: tc.currentSource * (1 << 20)})
		target := sinkNodeLoad("target", tc.target*(1<<20))
		tracker := replica.NewNodeLoadTracker()
		tracker.Replace([]*heartbeatpb.NodeLoad{source, target})
		sc.SetNodeLoadTracker(tracker)
		s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
		qualifyTrafficSources(s)
		s.Execute()
		require.Equal(t, tc.moves, oc.OperatorSize(), tc.name)
	}
}

const testDefaultBalanceMoveBatchSize = 1024

func TestBalanceSchedulerUsesCheckBalanceInterval(t *testing.T) {
	cfID, _, oc, sc, drainState, _ := newDrainSchedulerTestHarness(t)
	checkBalanceInterval := time.Minute
	testCases := []struct {
		name string
		mode int64
	}{
		{name: "default", mode: common.DefaultMode},
		{name: "redo", mode: common.RedoMode},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			s := NewBalanceScheduler(
				cfID,
				nil,
				oc,
				sc,
				checkBalanceInterval,
				tc.mode,
				drainState,
				testDefaultBalanceMoveBatchSize,
				nil,
			)

			beforeExecute := time.Now()
			nextCheckTime := s.Execute()
			afterExecute := time.Now()

			require.False(t, nextCheckTime.Before(beforeExecute.Add(checkBalanceInterval)))
			require.False(t, nextCheckTime.After(afterExecute.Add(checkBalanceInterval)))
		})
	}
}

func TestBalanceSchedulerSkipsWhenDrainActive(t *testing.T) {
	cfID, nodeManager, oc, sc, drainState, self := newDrainSchedulerTestHarness(t)
	target := node.ID("target")
	dest := node.ID("dest")

	nodeManager.GetAliveNodes()[self] = &node.Info{ID: self}
	nodeManager.GetAliveNodes()[target] = &node.Info{ID: target}
	nodeManager.GetAliveNodes()[dest] = &node.Info{ID: dest}

	for i := 1; i <= 20; i++ {
		addReplicatingSpan(t, cfID, sc, int64(i), target)
	}
	drainState.SetSelfNodeID(self)
	drainState.SetDispatcherDrainTarget(target, 1)

	s := NewBalanceScheduler(
		cfID,
		nil,
		oc,
		sc,
		0,
		common.DefaultMode,
		drainState,
		testDefaultBalanceMoveBatchSize,
		nil,
	)
	_ = s.Execute()

	require.Equal(t, 0, oc.OperatorSize())
}

func TestBalanceSchedulerUsesConfiguredMoveBatchSize(t *testing.T) {
	cfID, nodeManager, oc, sc, drainState, self := newDrainSchedulerTestHarness(t)
	target := node.ID("target")
	dest := node.ID("dest")

	nodeManager.GetAliveNodes()[self] = &node.Info{ID: self}
	nodeManager.GetAliveNodes()[target] = &node.Info{ID: target}
	nodeManager.GetAliveNodes()[dest] = &node.Info{ID: dest}

	for i := 1; i <= 20; i++ {
		addReplicatingSpan(t, cfID, sc, int64(i), target)
	}
	drainState.SetSelfNodeID(self)

	s := NewBalanceScheduler(
		cfID,
		nil,
		oc,
		sc,
		0,
		common.DefaultMode,
		drainState,
		5,
		nil,
	)
	_ = s.Execute()

	require.Equal(t, 5, oc.OperatorSize())
}

func TestBalanceSchedulerSkipsDuringDrainCooldown(t *testing.T) {
	cfID, nodeManager, oc, sc, drainState, self := newDrainSchedulerTestHarness(t)
	target := node.ID("target")
	dest := node.ID("dest")

	nodeManager.GetAliveNodes()[self] = &node.Info{ID: self}
	nodeManager.GetAliveNodes()[target] = &node.Info{ID: target}
	nodeManager.GetAliveNodes()[dest] = &node.Info{ID: dest}

	for i := 1; i <= 20; i++ {
		addReplicatingSpan(t, cfID, sc, int64(i), target)
	}
	drainState.SetSelfNodeID(self)
	drainState.SetDispatcherDrainTarget(target, 1)

	s := NewBalanceScheduler(
		cfID,
		nil,
		oc,
		sc,
		0,
		common.DefaultMode,
		drainState,
		testDefaultBalanceMoveBatchSize,
		nil,
	)
	s.drainBalanceBlockedUntil = time.Time{}

	// First run sees an active drain and starts cooldown.
	_ = s.Execute()
	require.Equal(t, 0, oc.OperatorSize())

	// Drain is cleared but scheduler should still be blocked by cooldown.
	drainState.SetDispatcherDrainTarget("", 1)
	_ = s.Execute()
	require.Equal(t, 0, oc.OperatorSize())

	// Expire cooldown in test and verify scheduling resumes.
	s.drainBalanceBlockedUntil = time.Now().Add(-time.Millisecond)
	_ = s.Execute()
	require.Greater(t, oc.OperatorSize(), 0)
}

// Reproduce #6251: nine indivisible tables, equal counts, and three hot
// dispatchers initially on one node. Execute real move operators to completion
// and feed their placement back through subsequent node samples.
func TestBalanceSchedulerBalancesWholeTableTraffic(t *testing.T) {
	cfID, nm, oc, sc, drainState, self := newDrainSchedulerTestHarness(t)
	nodes := []node.ID{self, "a", "b"}
	tracker := replica.NewNodeLoadTracker()
	sc.SetNodeLoadTracker(tracker)
	replicas := make([]*replica.SpanReplication, 0, 9)
	traffic := make(map[common.DispatcherID]float32)
	for n, id := range nodes {
		nm.GetAliveNodes()[id] = &node.Info{ID: id}
		for i := range 3 {
			r := addReplicatingSpan(t, cfID, sc, int64(n*3+i+1), id)
			replicas = append(replicas, r)
			traffic[r.ID] = 1
			if n == 0 {
				traffic[r.ID] = 1000
			}
		}
	}
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, drainState, 5, nil)
	s.random = rand.New(rand.NewSource(1))
	hotMoves := 0
	for round := range 40 {
		loads := map[node.ID]float64{}
		for _, r := range replicas {
			r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: traffic[r.ID]})
			if traffic[r.ID] > 1 {
				loads[r.GetNodeID()] += float64(traffic[r.ID])
			}
		}
		reports := make([]*heartbeatpb.NodeLoad, 0, 3)
		for _, id := range nodes {
			reports = append(reports, sinkNodeLoad(id.String(), loads[id]))
		}
		tracker.Replace(reports)
		// Advance the observation window without sleeping in the unit test.
		s.trafficBalance.pending = nil
		s.trafficBalance.notBefore = time.Time{}
		s.nextBalanceCheck = time.Time{}
		qualifyTrafficSources(s)
		s.Execute()
		if round == 0 {
			require.Equal(t, 1, oc.OperatorSize(), "traffic balance is locally limited to one move")
			qualifyTrafficSources(s)
			s.Execute()
			require.Equal(t, 1, oc.OperatorSize(), "an unfinished move blocks another round")
			require.Same(t, oc.GetAllOperators()[0], s.trafficBalance.pending[0])
		}
		for _, op := range oc.GetAllOperators() {
			if traffic[op.ID()] > 1 {
				hotMoves++
			}
			origin := op.Schedule().To
			op.Check(origin, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Stopped})
			target := op.Schedule().To
			op.Check(target, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working})
			require.True(t, op.IsFinished())
			op.PostFinish()
			oc.RemoveOp(op.ID())
		}
		if round == 0 {
			// Even after the first move finishes, give node sampling time to
			// observe it before generating another traffic or count move.
			before := time.Now()
			s.nextBalanceCheck = time.Time{}
			qualifyTrafficSources(s)
			s.Execute()
			require.Zero(t, oc.OperatorSize())
			require.False(t, s.trafficBalance.notBefore.Before(before.Add(3*heartbeatpb.DispatcherTrafficSampleInterval)))
		}
	}
	counts, hotCounts := map[node.ID]int{}, map[node.ID]int{}
	for _, r := range replicas {
		counts[r.GetNodeID()]++
		if traffic[r.ID] > 1 {
			hotCounts[r.GetNodeID()]++
		}
		require.False(t, r.IsSplitEnabled())
	}
	require.Equal(t, 2, hotMoves, "hot tables must not be moved back by count balancing")
	for _, id := range nodes {
		require.Equal(t, 1, hotCounts[id])
		require.Equal(t, 3, counts[id])
	}
}

func TestBalanceSchedulerRequiresReliableNodeLoad(t *testing.T) {
	// Tracker expiry is covered at the exact time boundary by TestNodeLoadTracker.
	for _, tc := range []struct {
		name      string
		moves     bool
		noTracker bool
		confirmed bool
	}{
		{name: "waiting for capability", moves: true},
		{name: "incomplete", confirmed: true},
		{name: "traffic scheduling disabled", moves: true, noTracker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
			nm.GetAliveNodes()[self] = &node.Info{ID: self}
			nm.GetAliveNodes()["dest"] = &node.Info{ID: "dest"}
			for i := 1; i <= 6; i++ {
				addReplicatingSpan(t, cfID, sc, int64(i), self)
			}
			if !tc.noTracker {
				tracker := replica.NewNodeLoadTracker()
				if tc.confirmed {
					tracker.ApplyGrant(&heartbeatpb.NodeHeartbeatResponse{NodeLoadProtocolVersion: heartbeatpb.CurrentNodeLoadProtocolVersion})
				}
				sc.SetNodeLoadTracker(tracker)
			}
			s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 2, nil)
			s.Execute()
			require.Equal(t, tc.moves, oc.OperatorSize() > 0)
		})
	}
}

func TestBalanceSchedulerCountOnlyDuringRollingUpgrade(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["legacy"] = &node.Info{ID: "legacy"}
	for i := range 6 {
		addReplicatingSpan(t, cfID, sc, int64(i+1), self)
	}
	tracker := replica.NewNodeLoadTracker()
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 2, nil)
	current := &heartbeatpb.NodeHeartbeatResponse{
		NodeLoadProtocolVersion: heartbeatpb.CurrentNodeLoadProtocolVersion,
		NodeLoads:               []*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 100), sinkNodeLoad("legacy", 0)},
	}
	tracker.ApplyGrant(current)
	s.Execute()
	require.Zero(t, oc.OperatorSize(), "resource-aware moves require dispatcher samples")

	// The legacy peer has no dispatcher samples or resource reports. Neither
	// the randomized deadline nor an old traffic cooldown should block counts.
	s.trafficBalance.notBefore = time.Now().Add(time.Minute)
	tracker.ApplyGrant(&heartbeatpb.NodeHeartbeatResponse{})
	s.Execute()
	require.Equal(t, 2, oc.OperatorSize())
	require.Empty(t, s.trafficSources)
	require.Empty(t, s.trafficBalance.pending)
	for _, op := range oc.GetAllOperators() {
		require.Equal(t, self, op.Schedule().To)
		op.Check(self, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Stopped})
		require.Equal(t, node.ID("legacy"), op.Schedule().To)
		op.Check("legacy", &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working})
		op.PostFinish()
		oc.RemoveOp(op.ID())
	}

	s.trafficBalance.notBefore = time.Time{}
	tracker.ApplyGrant(&heartbeatpb.NodeHeartbeatResponse{NodeLoadProtocolVersion: heartbeatpb.CurrentNodeLoadProtocolVersion})
	require.False(t, tracker.CountOnly())
	_, ok := tracker.Snapshot(nm.GetAliveNodes(), time.Now())
	require.False(t, ok, "a legacy transition discards the previous snapshot")
	require.Zero(t, s.schedulerDefaultGroup(2, ds.snapshot(), time.Now()), "wait for the upgraded cluster's first snapshot")
	tracker.ApplyGrant(current)
	require.Zero(t, s.schedulerDefaultGroup(2, ds.snapshot(), time.Now()), "missing dispatcher samples must block moves again")
}

func TestBalanceSchedulerUsesNodeTotalsAcrossChangefeeds(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	for _, id := range []node.ID{self, "busy", "idle"} {
		nm.GetAliveNodes()[id] = &node.Info{ID: id}
	}
	for i, id := range []node.ID{self, "busy", "idle"} {
		r := addReplicatingSpan(t, cfID, sc, int64(i+1), id)
		// This changefeed has equal traffic per node. Other changefeeds make
		// self and busy overloaded; only idle is a valid destination.
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 100})
	}
	tracker := replica.NewNodeLoadTracker()
	tracker.Replace([]*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 1500), sinkNodeLoad("busy", 2000), sinkNodeLoad("idle", 100)})
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
	qualifyTrafficSources(s)
	s.Execute()
	require.Equal(t, 1, oc.OperatorSize())
	op := oc.GetAllOperators()[0]
	origin := op.Schedule().To
	require.NotEqual(t, node.ID("idle"), origin)
	op.Check(origin, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Stopped})
	require.Equal(t, node.ID("idle"), op.Schedule().To)
}

func TestBalanceSchedulerDoesNotMoveAnIndivisibleHotTable(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["dest"] = &node.Info{ID: "dest"}
	r := addReplicatingSpan(t, cfID, sc, 1, self)
	r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 100})
	r = addReplicatingSpan(t, cfID, sc, 2, "dest")
	r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 1})
	tracker := replica.NewNodeLoadTracker()
	tracker.Replace([]*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 100), sinkNodeLoad("dest", 0)})
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
	s.Execute()
	require.Zero(t, oc.OperatorSize())
}

func TestBalanceSchedulerAvoidsBusyEventStoreTargets(t *testing.T) {
	for _, kind := range []resource.Type{resource.EventStoreWrite, resource.EventStoreRead, resource.Type(100)} {
		t.Run(kind.String(), func(t *testing.T) {
			cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
			for i, id := range []node.ID{self, "busy-store", "idle"} {
				nm.GetAliveNodes()[id] = &node.Info{ID: id}
				r := addReplicatingSpan(t, cfID, sc, int64(i+1), id)
				rate := float32(1)
				if id == self {
					rate = 100
				}
				r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: rate})
			}
			tracker := replica.NewNodeLoadTracker()
			tracker.Replace([]*heartbeatpb.NodeLoad{
				steadyNodeLoad(self.String(), resource.Load{resource.Sink: 1000, kind: 100}),
				steadyNodeLoad("busy-store", resource.Load{resource.Sink: 0, kind: 2000}),
				steadyNodeLoad("idle", resource.Load{resource.Sink: 0, kind: 0}),
			})
			sc.SetNodeLoadTracker(tracker)
			s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
			qualifyTrafficSources(s)
			s.Execute()
			require.Equal(t, 1, oc.OperatorSize())
			op := oc.GetAllOperators()[0]
			require.Equal(t, self, op.Schedule().To)
			op.Check(self, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Stopped})
			require.Equal(t, node.ID("idle"), op.Schedule().To)
		})
	}
}

func TestCountBalanceSkipsRejectedEmptyNode(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	for _, id := range []node.ID{self, "busy", "eligible"} {
		nm.GetAliveNodes()[id] = &node.Info{ID: id}
	}
	for i, id := range []node.ID{self, self, self, self, self, "eligible"} {
		r := addReplicatingSpan(t, cfID, sc, int64(i+1), id)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 1})
	}
	tracker := replica.NewNodeLoadTracker()
	tracker.Replace([]*heartbeatpb.NodeLoad{
		steadyNodeLoad(self.String(), resource.Load{resource.Sink: 0, resource.EventStoreWrite: 0}),
		steadyNodeLoad("busy", resource.Load{resource.Sink: 0, resource.EventStoreWrite: 2000}),
		steadyNodeLoad("eligible", resource.Load{resource.Sink: 0, resource.EventStoreWrite: 0}),
	})
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
	s.Execute()
	require.Equal(t, 1, oc.OperatorSize())
	op := oc.GetAllOperators()[0]
	op.Check(self, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Stopped})
	require.Equal(t, node.ID("eligible"), op.Schedule().To)
}

func TestCountBalanceRejectsDepartedSource(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	// Membership has removed "departed", but its replicas have not been cleaned up.
	for i := range 9 {
		source := self
		if i < 5 {
			source = "departed"
		}
		r := addReplicatingSpan(t, cfID, sc, int64(i+1), source)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 1})
	}
	tracker := replica.NewNodeLoadTracker()
	tracker.Replace([]*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 0), sinkNodeLoad("target", 0)})
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
	require.NotPanics(t, func() { s.Execute() })
	require.Positive(t, oc.OperatorSize(), "live sources must still be considered")
	for _, op := range oc.GetAllOperators() {
		require.Equal(t, self, op.Schedule().To, "a departed source must be rejected before operator admission")
	}
}

func TestCountBalanceIgnoresEventStoreNoise(t *testing.T) {
	for _, kind := range []resource.Type{resource.EventStoreRead, resource.EventStoreWrite} {
		t.Run(kind.String(), func(t *testing.T) {
			cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
			nm.GetAliveNodes()[self] = &node.Info{ID: self}
			nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
			for i := range 2 {
				r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
				r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 1})
			}
			tracker := replica.NewNodeLoadTracker()
			tracker.Replace([]*heartbeatpb.NodeLoad{
				steadyNodeLoad(self.String(), resource.Load{resource.Sink: 0, kind: 0}),
				steadyNodeLoad("target", resource.Load{resource.Sink: 0, kind: 1e-7}),
			})
			sc.SetNodeLoadTracker(tracker)
			s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
			s.Execute()
			require.Equal(t, 1, oc.OperatorSize(), "a decayed burst must not indefinitely block idle count moves")
			require.Zero(t, s.trafficBalance.countMoveGeneration, "idle count moves leave the snapshot available")
		})
	}
}

func TestTrafficBalanceSkipsTinyMoves(t *testing.T) {
	for _, withHot := range []bool{true, false} {
		name := "tinyOnly"
		if withHot {
			name = "hotAmongTiny"
		}
		t.Run(name, func(t *testing.T) {
			cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
			nm.GetAliveNodes()[self] = &node.Info{ID: self}
			nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
			var replicas []*replica.SpanReplication
			for i := range 128 {
				r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
				r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 2})
				replicas = append(replicas, r)
			}
			var hot *replica.SpanReplication
			if withHot {
				hot = addReplicatingSpan(t, cfID, sc, 129, self)
				hot.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 40_000_000})
				replicas = append(replicas, hot)
			}
			rates := map[node.ID]resource.Load{
				self: {resource.Sink: 100_000_000}, "target": {resource.Sink: 0},
			}
			loads := newResourceLoadView(rates, rates, nm.GetAliveNodes())
			s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
			s.random = rand.New(rand.NewSource(1))
			require.Equal(t, withHot, (s.balanceTraffic(1, nm.GetAliveNodes(), replicas, loads, time.Now()) > 0))
			if withHot {
				require.Len(t, oc.GetAllOperators(), 1)
				require.Equal(t, hot.ID, oc.GetAllOperators()[0].ID())
			} else {
				require.Zero(t, oc.OperatorSize())
			}
		})
	}
}

func TestTrafficBalanceSelectsStrictestNonemptyTier(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rates      []float32
		selected   int
		targetRead float64
	}{
		{"prefer20Percent", []float32{6_000_000, 40_000_000, 2_000_000}, 1, 0},
		{"exact20Percent", []float32{6_000_000, 10_000_000}, 1, 0},
		{"fallback10Percent", []float32{2_000_000, 6_000_000}, 1, 0},
		{"exact10Percent", []float32{2_000_000, 5_000_000}, 1, 0},
		{"fallback1Percent", []float32{2_000_000}, 0, 0},
		{"exact1Percent", []float32{500_000}, 0, 0},
		{"below1Percent", []float32{499_999}, -1, 0},
		{"busyEventStoreAtLowestTier", []float32{2_000_000}, -1, 1_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for seed := int64(1); seed <= 4; seed++ {
				cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
				nm.GetAliveNodes()[self] = &node.Info{ID: self}
				nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
				var replicas []*replica.SpanReplication
				for i, rate := range tc.rates {
					r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
					r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: rate})
					replicas = append(replicas, r)
				}
				rates := map[node.ID]resource.Load{
					self:     {resource.Sink: 100_000_000, resource.EventStoreRead: 0},
					"target": {resource.Sink: 0, resource.EventStoreRead: tc.targetRead},
				}
				loads := newResourceLoadView(rates, rates, nm.GetAliveNodes())
				var expected common.DispatcherID
				if tc.selected >= 0 {
					expected = replicas[tc.selected].ID
				}
				s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
				s.random = rand.New(rand.NewSource(seed))
				require.Equal(t, tc.selected >= 0, (s.balanceTraffic(1, nm.GetAliveNodes(), replicas, loads, time.Now()) > 0), "seed: %d", seed)
				if tc.selected >= 0 {
					require.Len(t, oc.GetAllOperators(), 1)
					require.Equal(t, expected, oc.GetAllOperators()[0].ID(), "seed: %d", seed)
				} else {
					require.Zero(t, oc.OperatorSize())
				}
			}
		})
	}
}

func TestTrafficBalanceRandomizesWithinTier(t *testing.T) {
	for _, rate := range []float32{40_000_000, 6_000_000, 2_000_000} {
		var selected [2]bool
		for seed := int64(1); seed <= 16; seed++ {
			cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
			nm.GetAliveNodes()[self] = &node.Info{ID: self}
			nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
			var replicas []*replica.SpanReplication
			for i := range 2 {
				r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
				r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: rate})
				replicas = append(replicas, r)
			}
			rates := map[node.ID]resource.Load{
				self: {resource.Sink: 100_000_000}, "target": {resource.Sink: 0},
			}
			loads := newResourceLoadView(rates, rates, nm.GetAliveNodes())
			s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
			s.random = rand.New(rand.NewSource(seed))
			require.True(t, (s.balanceTraffic(1, nm.GetAliveNodes(), replicas, loads, time.Now()) > 0))
			require.Len(t, oc.GetAllOperators(), 1)
			for i, r := range replicas {
				if r.ID == oc.GetAllOperators()[0].ID() {
					selected[i] = true
				}
			}
		}
		require.Equal(t, [2]bool{true, true}, selected, "same-tier dispatchers must remain randomized; rate: %g", rate)
	}
}

func TestTrafficBalanceMovesBelowOnePercent(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	for i := range 512 {
		source, rate := self, float32(1<<20)
		if i >= 256 {
			source, rate = "target", 1
		}
		r := addReplicatingSpan(t, cfID, sc, int64(i+1), source)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: rate})
	}
	tracker := replica.NewNodeLoadTracker()
	tracker.Replace([]*heartbeatpb.NodeLoad{
		sinkNodeLoad(self.String(), 256*(1<<20)), sinkNodeLoad("target", 0),
	})
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
	qualifyTrafficSources(s)
	s.Execute()
	require.Equal(t, 5, oc.OperatorSize(), "a 2 MiB/s gap reduction must remain eligible despite balanced counts")
}

func TestCountBalanceUsesResourceCheckedBatchBeforeTraffic(t *testing.T) {
	for _, tc := range []struct {
		name       string
		budget     int
		targetRate float64
		moves      int
	}{
		{"batchBudget", 16, 0, 16},
		{"countDeficit", 1024, 0, 512},
		{"resourceLimit", 1024, 512 * (1 << 20), 256},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
			nm.GetAliveNodes()[self] = &node.Info{ID: self}
			nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
			for i := range 1024 {
				r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
				r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 1 << 20})
			}
			tracker := replica.NewNodeLoadTracker()
			tracker.Replace([]*heartbeatpb.NodeLoad{
				sinkNodeLoad(self.String(), 1024*(1<<20)), sinkNodeLoad("target", tc.targetRate),
			})
			sc.SetNodeLoadTracker(tracker)
			s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, tc.budget, nil)
			s.Execute()
			require.Equal(t, tc.moves, oc.OperatorSize(), "count moves must respect both the batch budget and projected resource load")
			require.NotZero(t, s.trafficBalance.countMoveGeneration)
			require.Nil(t, s.trafficBalance.pending, "count moves must not start traffic pacing")
			require.True(t, s.trafficBalance.notBefore.IsZero())
		})
	}
}

func TestTrafficBalanceRunsWhenCountMovesCannotProgress(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	for _, id := range []node.ID{self, "count-source", "target"} {
		nm.GetAliveNodes()[id] = &node.Info{ID: id}
	}
	hot := addReplicatingSpan(t, cfID, sc, 1, self)
	hot.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 100})
	// The only count-surplus source has unknown traffic, so its moves are rejected.
	for i := range 5 {
		addReplicatingSpan(t, cfID, sc, int64(i+2), "count-source")
	}
	tracker := replica.NewNodeLoadTracker()
	tracker.Replace([]*heartbeatpb.NodeLoad{
		sinkNodeLoad(self.String(), 300), sinkNodeLoad("count-source", 0), sinkNodeLoad("target", 0),
	})
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
	qualifyTrafficSources(s)
	s.Execute()
	require.Equal(t, 1, oc.OperatorSize())
	require.Equal(t, hot.ID, oc.GetAllOperators()[0].ID())
	require.Same(t, oc.GetAllOperators()[0], s.trafficBalance.pending[0])
	require.Zero(t, s.trafficBalance.countMoveGeneration, "rejected count candidates cannot consume the snapshot")
}

func TestTrafficBalanceAbsoluteFallback(t *testing.T) {
	for _, tc := range []struct {
		name       string
		rates      []float32
		selected   int
		targetRead float64
	}{
		{"belowAbsoluteFloor", []float32{(1 << 19) - 1}, -1, 0},
		{"atAbsoluteFloor", []float32{1 << 19}, 0, 0},
		{"preferPercentageTier", []float32{1 << 20, 2 << 20}, 1, 0},
		{"busyEventStore", []float32{1 << 20}, -1, 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
			nm.GetAliveNodes()[self] = &node.Info{ID: self}
			nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
			var replicas []*replica.SpanReplication
			for i, rate := range tc.rates {
				r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
				r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: rate})
				replicas = append(replicas, r)
			}
			rates := map[node.ID]resource.Load{
				self:     {resource.Sink: 256 * (1 << 20), resource.EventStoreRead: 0},
				"target": {resource.Sink: 0, resource.EventStoreRead: tc.targetRead},
			}
			loads := newResourceLoadView(rates, rates, nm.GetAliveNodes())
			s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
			require.Equal(t, tc.selected >= 0, (s.balanceTraffic(1, nm.GetAliveNodes(), replicas, loads, time.Now()) > 0))
			if tc.selected >= 0 {
				require.Len(t, oc.GetAllOperators(), 1)
				require.Equal(t, replicas[tc.selected].ID, oc.GetAllOperators()[0].ID())
				require.Same(t, oc.GetAllOperators()[0], s.trafficBalance.pending[0])
			} else {
				require.Zero(t, oc.OperatorSize())
			}
		})
	}
}

func TestTrafficBalanceIgnoresUnrelatedOperators(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	var replicas []*replica.SpanReplication
	for i := range 2 {
		r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 100})
		replicas = append(replicas, r)
	}
	// Balanced counts keep this scenario on the traffic-initiated move path.
	for i := range 2 {
		r := addReplicatingSpan(t, cfID, sc, int64(i+3), "target")
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 1})
	}
	tracker := replica.NewNodeLoadTracker()
	tracker.Replace([]*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 400), sinkNodeLoad("target", 0)})
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 5, nil)
	qualifyTrafficSources(s)
	now := time.Now()
	require.Equal(t, 1, s.schedulerDefaultGroup(5, ds.snapshot(), now))
	move := oc.GetAllOperators()[0]
	for _, r := range replicas {
		if r.ID != move.ID() {
			require.True(t, oc.AddOperator(oc.NewMoveOperator(r, self, "target")))
		}
	}
	require.False(t, s.trafficBalance.ready(now))
	move.Check(move.Schedule().To, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Stopped})
	move.Check(move.Schedule().To, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working})
	require.True(t, move.IsFinished())
	now = now.Add(time.Hour)
	require.False(t, s.trafficBalance.ready(now))
	require.Equal(t, now.Add(s.trafficBalance.observationInterval), s.trafficBalance.notBefore)
	move.PostFinish()
	oc.RemoveOp(move.ID())
	require.Equal(t, 1, oc.OperatorSize(), "an unrelated operation remains stuck")
	require.True(t, s.trafficBalance.ready(s.trafficBalance.notBefore))
	require.False(t, oc.GetAllOperators()[0].IsFinished())
}

func TestBalanceSchedulerHonorsRandomizedDeadline(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	for i, source := range []node.ID{self, "target"} {
		r := addReplicatingSpan(t, cfID, sc, int64(i+1), source)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 1})
	}
	tracker := replica.NewNodeLoadTracker()
	tracker.Replace([]*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 0), sinkNodeLoad("target", 0)})
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, 15*time.Second, common.DefaultMode, ds, 5, nil)
	s.random = rand.New(rand.NewSource(1))
	deadline := s.Execute()
	splitCheck := NewBalanceSplitsScheduler(cfID, 5, nil, oc, sc, common.DefaultMode, ds)
	require.True(t, splitCheck.Execute().Before(deadline))
	for i := range 2 {
		r := addReplicatingSpan(t, cfID, sc, int64(i+3), self)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 1})
	}
	next := s.Execute()
	require.Zero(t, oc.OperatorSize(), "an early shared-checker wakeup must not run balancing")
	require.Equal(t, deadline, next, "an early wakeup must preserve, rather than redraw, the deadline")
	s.nextBalanceCheck = time.Now().Add(-time.Nanosecond)
	s.Execute()
	require.Equal(t, 1, oc.OperatorSize(), "balancing resumes once its own deadline is due")
}

func TestTrafficBalanceObservationStartsAfterCompletion(t *testing.T) {
	for _, interval := range []time.Duration{time.Second, time.Minute} {
		t.Run(interval.String(), func(t *testing.T) {
			cfID, nm, oc, sc, _, self := newDrainSchedulerTestHarness(t)
			nm.GetAliveNodes()[self] = &node.Info{ID: self}
			nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
			r := addReplicatingSpan(t, cfID, sc, 1, self)
			op := oc.NewMoveOperator(r, self, "target")
			require.True(t, oc.AddOperator(op))
			state := NewTrafficBalanceState(interval)
			state.pending = append(state.pending, op)
			now := time.Unix(100, 0)
			require.False(t, state.ready(now))
			// Even a long move must keep both modes blocked until completion.
			now = now.Add(time.Hour)
			require.False(t, state.ready(now))
			require.True(t, state.notBefore.IsZero())
			op.OnTaskRemoved()
			oc.RemoveOp(op.ID())
			require.False(t, state.ready(now))
			expected := now.Add(max(interval, 3*heartbeatpb.DispatcherTrafficSampleInterval))
			require.Equal(t, expected, state.notBefore)
			require.False(t, state.ready(expected.Add(-time.Nanosecond)))
			require.True(t, state.ready(expected))
		})
	}
}
