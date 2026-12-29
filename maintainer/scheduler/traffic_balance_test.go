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

package scheduler

import (
	"fmt"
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

// Selection tests start after the qualification period. Timing transitions are
// tested separately with explicit timestamps, without sleeping.
func qualifyTrafficSources(s *balanceScheduler) {
	for id := range s.nodeManager.GetAliveNodes() {
		state := s.trafficSources[id]
		state.since, state.active = time.Now().Add(-2*heartbeatpb.DispatcherTrafficSampleInterval), true
		s.trafficSources[id] = state
	}
}

func TestTrafficBalanceEvacuatesSmallTables(t *testing.T) {
	// At 512 tables, even a full batch falls below both individual benefit thresholds.
	for _, perNode := range []int{50, 512} {
		t.Run(fmt.Sprint(3*perNode), func(t *testing.T) {
			cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
			ids := []node.ID{self, "a", "b"}
			small := float64(8<<20) / float64(perNode)
			actualHot := float64(80<<20) - float64(perNode-1)*small
			var replicas []*replica.SpanReplication
			var hot *replica.SpanReplication
			for n, id := range ids {
				nm.GetAliveNodes()[id] = &node.Info{ID: id}
				for i := range perNode {
					r := addReplicatingSpan(t, cfID, sc, int64(n*perNode+i+1), id)
					if n == 0 && i == 0 {
						hot = r
					}
					replicas = append(replicas, r)
				}
			}
			s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 1024, nil)
			tracker := replica.NewNodeLoadTracker()
			sc.SetNodeLoadTracker(tracker)
			totalMoves, rounds := 0, 0
			for ; rounds < perNode; rounds++ {
				loads := map[node.ID]resource.Load{}
				for _, id := range ids {
					loads[id] = resource.Load{resource.Sink: 0}
				}
				for _, r := range replicas {
					rate := small
					reportedRate := small
					if r == hot {
						rate = actualHot
						reportedRate = 64 << 20
					}
					r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: float32(reportedRate)})
					loads[r.GetNodeID()][resource.Sink] += rate
				}
				var reports []*heartbeatpb.NodeLoad
				for id, load := range loads {
					reports = append(reports, steadyNodeLoad(id.String(), load))
				}
				tracker.Replace(reports)
				s.trafficBalance.pending = nil
				s.trafficBalance.notBefore = time.Time{}
				s.nextBalanceCheck = time.Time{}
				qualifyTrafficSources(s)
				s.Execute()
				if oc.OperatorSize() == 0 {
					break
				}
				require.LessOrEqual(t, oc.OperatorSize(), 16)
				for _, op := range oc.GetAllOperators() {
					require.NotEqual(t, hot.ID, op.ID(), "keep the indivisible hot table stable")
					op.Check(op.Schedule().To, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Stopped})
					op.Check(op.Schedule().To, &heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working})
					require.True(t, op.IsFinished())
					op.PostFinish()
					oc.RemoveOp(op.ID())
					totalMoves++
				}
			}
			require.Equal(t, perNode-1, totalMoves)
			require.LessOrEqual(t, rounds, (perNode-1+15)/16+1, "evacuation must use bounded batches rather than one observation per table")
			require.Equal(t, self, hot.GetNodeID())
		})
	}
}

func TestTrafficSourceQualificationAndHysteresis(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	s := NewBalanceScheduler(cfID, nil, oc, sc, 15*time.Second, common.DefaultMode, ds, 1024, nil)
	view := func(source, target float64) *resourceLoadView {
		loads := map[node.ID]resource.Load{self: {resource.Sink: source}, "target": {resource.Sink: target}}
		return newResourceLoadView(loads, loads, nm.GetAliveNodes())
	}
	now := time.Unix(100, 0)
	require.False(t, s.updateTrafficSources(view(80, 20), now))
	require.False(t, s.updateTrafficSources(view(80, 20), now.Add(10*time.Second-time.Nanosecond)))
	require.True(t, s.updateTrafficSources(view(80, 20), now.Add(10*time.Second)))
	require.True(t, s.updateTrafficSources(view(58, 42), now.Add(11*time.Second)), "an established hotspot continues below the entry threshold")
	require.False(t, s.updateTrafficSources(view(52, 48), now.Add(12*time.Second)), "exit once the source is within 5% of the mean")
	require.Empty(t, s.trafficSources)

	require.False(t, s.updateTrafficSources(view(58, 42), now.Add(20*time.Second)))
	require.False(t, s.updateTrafficSources(view(58, 42), now.Add(80*time.Second-time.Nanosecond)))
	require.True(t, s.updateTrafficSources(view(58, 42), now.Add(80*time.Second)), "persistent mild imbalance gets a refinement round")
	state := s.trafficSources[self]
	state.lastAttempt = now.Add(80 * time.Second)
	s.trafficSources[self] = state
	require.False(t, s.updateTrafficSources(view(58, 42), now.Add(139*time.Second)))
	require.True(t, s.updateTrafficSources(view(58, 42), now.Add(140*time.Second)))
	delete(nm.GetAliveNodes(), self)
	loads := map[node.ID]resource.Load{"target": {resource.Sink: 42}}
	s.updateTrafficSources(newResourceLoadView(loads, loads, nm.GetAliveNodes()), now.Add(141*time.Second))
	require.Empty(t, s.trafficSources, "departed captures leave no retained source state")
}

func TestTrafficBalanceWaitsForPostOverloadSample(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	r := addReplicatingSpan(t, cfID, sc, 1, self)
	r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 10})
	_, sampledAt := r.TrafficSample(time.Now())
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 1024, nil)
	s.trafficSources[self] = trafficSourceState{since: sampledAt.Add(-heartbeatpb.DispatcherTrafficSampleInterval + time.Nanosecond), active: true}
	loads := map[node.ID]resource.Load{self: {resource.Sink: 100}, "target": {resource.Sink: 0}}
	now := sampledAt.Add(time.Second)
	require.Zero(t, s.balanceTraffic(16, nm.GetAliveNodes(), []*replica.SpanReplication{r}, newResourceLoadView(loads, loads, nm.GetAliveNodes()), now), "a pre-burst window cannot enter a small-table batch")
	state := s.trafficSources[self]
	state.since = sampledAt.Add(-heartbeatpb.DispatcherTrafficSampleInterval)
	s.trafficSources[self] = state
	require.Equal(t, 1, s.balanceTraffic(16, nm.GetAliveNodes(), []*replica.SpanReplication{r}, newResourceLoadView(loads, loads, nm.GetAliveNodes()), now))
}

func TestTrafficBalanceRefinesResidualImbalance(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	for i, id := range []node.ID{self, "a", "b"} {
		nm.GetAliveNodes()[id] = &node.Info{ID: id}
		r := addReplicatingSpan(t, cfID, sc, int64(i+1), id)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 5.3 * (1 << 20)})
	}
	loads := map[node.ID]resource.Load{self: {resource.Sink: 37.1 * (1 << 20)}, "a": {resource.Sink: 32.1 * (1 << 20)}, "b": {resource.Sink: 26.5 * (1 << 20)}}
	tracker := replica.NewNodeLoadTracker()
	var reports []*heartbeatpb.NodeLoad
	for id, load := range loads {
		reports = append(reports, steadyNodeLoad(id.String(), load))
	}
	tracker.Replace(reports)
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, 15*time.Second, common.DefaultMode, ds, 1024, nil)
	s.trafficSources[self] = trafficSourceState{since: time.Now().Add(-time.Minute)}
	s.Execute()
	require.Equal(t, 1, oc.OperatorSize(), "a stable 16% imbalance must not remain below the optimization trigger forever")
}

func TestTrafficBalancePacesFailedRefinement(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	s := NewBalanceScheduler(cfID, nil, oc, sc, 15*time.Second, common.DefaultMode, ds, 1024, nil)
	now := time.Unix(100, 0)
	s.trafficSources[self] = trafficSourceState{since: now.Add(-time.Minute)}
	loads := map[node.ID]resource.Load{self: {resource.Sink: 58}, "target": {resource.Sink: 42}}
	require.Zero(t, s.balanceTraffic(16, nm.GetAliveNodes(), nil, newResourceLoadView(loads, loads, nm.GetAliveNodes()), now))
	require.False(t, s.trafficSourceReady(s.trafficSources[self], now.Add(time.Minute-time.Nanosecond)))
	require.True(t, s.trafficSourceReady(s.trafficSources[self], now.Add(time.Minute)))
}

func TestTrafficBalanceBatchWaitsForAllOperators(t *testing.T) {
	for _, interval := range []time.Duration{time.Second, time.Minute} {
		t.Run(interval.String(), func(t *testing.T) {
			cfID, nm, oc, sc, _, self := newDrainSchedulerTestHarness(t)
			nm.GetAliveNodes()[self] = &node.Info{ID: self}
			nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
			state := NewTrafficBalanceState(interval)
			for i := range 3 {
				r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
				op := oc.NewMoveOperator(r, self, "target")
				require.True(t, oc.AddOperator(op))
				if i < 2 {
					state.pending = append(state.pending, op)
				}
			}
			now := time.Unix(100, 0)
			require.False(t, state.ready(now))
			state.pending[0].OnTaskRemoved()
			now = now.Add(time.Hour)
			require.False(t, state.ready(now), "one member of the batch is still running")
			require.True(t, state.notBefore.IsZero())
			state.pending[1].OnTaskRemoved()
			require.False(t, state.ready(now))
			expected := now.Add(max(interval, 3*heartbeatpb.DispatcherTrafficSampleInterval))
			require.Equal(t, expected, state.notBefore)
			require.False(t, state.ready(expected.Add(-time.Nanosecond)))
			require.True(t, state.ready(expected), "the unrelated third operator must not extend the observation window")
		})
	}
}

func TestTrafficBalanceBatchRespectsTrafficBudget(t *testing.T) {
	for _, maxSize := range []int{3, 1024} {
		cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
		nm.GetAliveNodes()[self] = &node.Info{ID: self}
		nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
		var replicas []*replica.SpanReplication
		for i := range 100 {
			r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
			r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: .7 * (1 << 20)})
			replicas = append(replicas, r)
		}
		loads := map[node.ID]resource.Load{self: {resource.Sink: 100 << 20}, "target": {resource.Sink: 0}}
		latest := map[node.ID]resource.Load{self: {resource.Sink: 80 << 20}, "target": {resource.Sink: 0}}
		view := newResourceLoadView(loads, latest, nm.GetAliveNodes())
		s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 1024, nil)
		moves := s.balanceTraffic(maxSize, nm.GetAliveNodes(), replicas, view, time.Now())
		require.Greater(t, moves, 1)
		require.LessOrEqual(t, moves, min(maxSize, maxTrafficMovesPerBatch))
		require.LessOrEqual(t, view.latest["target"][resource.Sink], float64(8<<20), "use the smaller gap's byte budget")
		require.Equal(t, view.latest["target"][resource.Sink], view.loads["target"][resource.Sink])
	}
}

func TestCountBalanceKeepsDominantDispatcher(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
		nm.GetAliveNodes()[self] = &node.Info{ID: self}
		nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
		hot := addReplicatingSpan(t, cfID, sc, 1, self)
		cold := addReplicatingSpan(t, cfID, sc, 2, self)
		hot.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 64 << 20})
		cold.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: .16 * (1 << 20)})
		tracker := replica.NewNodeLoadTracker()
		tracker.Replace([]*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 80<<20), sinkNodeLoad("target", 8<<20)})
		sc.SetNodeLoadTracker(tracker)
		s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 1024, nil)
		s.random = rand.New(rand.NewSource(seed))
		s.Execute()
		require.Equal(t, 1, oc.OperatorSize())
		require.Equal(t, cold.ID, oc.GetAllOperators()[0].ID(), "the count path must not move the dominant dispatcher either")
		require.Nil(t, s.trafficBalance.pending)
	}
}

func TestTrafficBalanceSharesRefinementInterval(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	r := addReplicatingSpan(t, cfID, sc, 1, self)
	r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 10})
	state := NewTrafficBalanceState(time.Second)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 1024, state)
	other := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.RedoMode, ds, 1024, state)
	now := time.Now()
	s.trafficSources[self] = trafficSourceState{since: now.Add(-time.Minute)}
	other.trafficSources[self] = s.trafficSources[self]
	loads := map[node.ID]resource.Load{self: {resource.Sink: 58}, "target": {resource.Sink: 42}}
	require.Equal(t, 1, s.balanceTraffic(16, nm.GetAliveNodes(), []*replica.SpanReplication{r}, newResourceLoadView(loads, loads, nm.GetAliveNodes()), now))
	require.False(t, other.trafficBalance.ready(now), "redo must wait for the normal move")
	oc.GetAllOperators()[0].OnTaskRemoved()
	require.False(t, other.trafficBalance.ready(now), "redo can observe completion first")
	require.False(t, s.trafficBalance.ready(now.Add(29*time.Second)))
	require.True(t, s.trafficBalance.ready(now.Add(30*time.Second)))
	require.False(t, other.trafficSourceReady(other.trafficSources[self], now.Add(59*time.Second)))
	require.True(t, other.trafficSourceReady(other.trafficSources[self], now.Add(time.Minute)))
}

func TestTrafficBalanceDoesNotPadAUsefulMoveWithTinyTasks(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
		nm.GetAliveNodes()[self] = &node.Info{ID: self}
		nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
		var replicas []*replica.SpanReplication
		var useful *replica.SpanReplication
		for i := range 129 {
			r := addReplicatingSpan(t, cfID, sc, int64(i+1), self)
			rate := float32(2)
			if i == 128 {
				useful, rate = r, 2<<20
			}
			r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: rate})
			replicas = append(replicas, r)
		}
		loads := map[node.ID]resource.Load{self: {resource.Sink: 256 << 20}, "target": {resource.Sink: 0}}
		s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 1024, nil)
		s.random = rand.New(rand.NewSource(seed))
		require.Zero(t, s.balanceTraffic(16, nm.GetAliveNodes(), replicas[:128], newResourceLoadView(loads, loads, nm.GetAliveNodes()), time.Now()), "tiny tasks alone do not justify a move")
		require.Equal(t, 1, s.balanceTraffic(16, nm.GetAliveNodes(), replicas, newResourceLoadView(loads, loads, nm.GetAliveNodes()), time.Now()))
		require.Equal(t, useful.ID, oc.GetAllOperators()[0].ID(), "negligible extra relief must not justify fifteen extra operations")
	}
}

func TestTrafficBalanceClearsCompletedEvacuation(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	nm.GetAliveNodes()[self] = &node.Info{ID: self}
	nm.GetAliveNodes()["target"] = &node.Info{ID: "target"}
	hot := addReplicatingSpan(t, cfID, sc, 1, self)
	hot.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 80 << 20})
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 1024, nil)
	qualifyTrafficSources(s)
	state := s.trafficSources[self]
	state.evacuating = true
	s.trafficSources[self] = state
	loads := map[node.ID]resource.Load{self: {resource.Sink: 100 << 20}, "target": {resource.Sink: 0}}
	replicas := []*replica.SpanReplication{hot}
	require.Zero(t, s.balanceTraffic(16, nm.GetAliveNodes(), replicas, newResourceLoadView(loads, loads, nm.GetAliveNodes()), time.Now()))
	require.False(t, s.trafficSources[self].evacuating)
	for i := range 128 {
		r := addReplicatingSpan(t, cfID, sc, int64(i+2), self)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 2})
		replicas = append(replicas, r)
	}
	require.Zero(t, s.balanceTraffic(16, nm.GetAliveNodes(), replicas, newResourceLoadView(loads, loads, nm.GetAliveNodes()), time.Now()), "an old useful collection cannot approve unrelated future negligible work")
}

func TestTrafficBalanceRequalifiesAfterIncompleteView(t *testing.T) {
	cfID, nm, oc, sc, ds, self := newDrainSchedulerTestHarness(t)
	for i, id := range []node.ID{self, "target"} {
		nm.GetAliveNodes()[id] = &node.Info{ID: id}
		r := addReplicatingSpan(t, cfID, sc, int64(i+1), id)
		r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 1, ComponentStatus: heartbeatpb.ComponentState_Working, EventSizePerSecond: 10})
	}
	tracker := replica.NewNodeLoadTracker()
	sc.SetNodeLoadTracker(tracker)
	s := NewBalanceScheduler(cfID, nil, oc, sc, time.Second, common.DefaultMode, ds, 1024, nil)
	qualifyTrafficSources(s)
	tracker.Replace([]*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 100)})
	require.Zero(t, s.schedulerDefaultGroup(16, ds.snapshot(), time.Now()))
	require.Empty(t, s.trafficSources)
	tracker.Replace([]*heartbeatpb.NodeLoad{sinkNodeLoad(self.String(), 100), sinkNodeLoad("target", 0)})
	require.Zero(t, s.schedulerDefaultGroup(16, ds.snapshot(), time.Now()), "a recovered view must not inherit an old qualification period")
	require.Zero(t, oc.OperatorSize())
}
