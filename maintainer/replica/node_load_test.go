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

package replica

import (
	"math"
	"testing"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"github.com/stretchr/testify/require"
)

func TestNodeLoadTracker(t *testing.T) {
	now := time.Now()
	nodes := map[node.ID]*node.Info{"a": {ID: "a"}, "b": {ID: "b"}}
	tracker := NewNodeLoadTracker()
	_, ok := tracker.Snapshot(nodes, now)
	require.False(t, ok)
	report := func(id string, rates resource.Load) *heartbeatpb.NodeLoad {
		return rates.ToNodeLoad(id, rates)
	}
	loads := []*heartbeatpb.NodeLoad{report("a", resource.Load{resource.Sink: 100}), report("b", resource.Load{resource.Sink: 0})}
	tracker.Replace(loads)
	snapshot, ok := tracker.Snapshot(nodes, now)
	require.True(t, ok)
	require.Equal(t, float64(100), snapshot.Rates["a"][resource.Sink])
	// Mutating a protobuf or replacing the tracker never mutates old snapshots.
	loads[0].Resources[0].BytesPerSecond = 200
	tracker.Replace(loads)
	require.Equal(t, float64(100), snapshot.Rates["a"][resource.Sink])
	sampledAt := tracker.updatedAt
	tracker.Replace(nil)
	require.Equal(t, sampledAt, tracker.updatedAt, "lease-only grants must not extend snapshot freshness")
	_, ok = tracker.Snapshot(nodes, sampledAt.Add(NodeLoadStaleThreshold))
	require.True(t, ok)
	_, ok = tracker.Snapshot(nodes, sampledAt.Add(NodeLoadStaleThreshold+time.Nanosecond))
	require.False(t, ok)
	nodes["new"] = &node.Info{ID: "new"}
	_, ok = tracker.Snapshot(nodes, now)
	require.False(t, ok)
	delete(nodes, "new")
	// Resource vectors must be complete and must not alias incoming protobufs.
	loads = []*heartbeatpb.NodeLoad{
		report("a", resource.Load{resource.Sink: 100, resource.EventStoreRead: 200}),
		report("b", resource.Load{resource.Sink: 0, resource.EventStoreRead: 300}),
	}
	tracker.Replace(loads)
	snapshot, ok = tracker.Snapshot(nodes, now)
	require.True(t, ok)
	loads[0].Resources[1].BytesPerSecond = 999
	require.Equal(t, float64(200), snapshot.Rates["a"][resource.EventStoreRead])
	loads[1] = report("b", resource.Load{resource.Sink: 0})
	tracker.Replace(loads)
	_, ok = tracker.Snapshot(nodes, now)
	require.False(t, ok)
	for _, invalid := range [][]*heartbeatpb.NodeLoad{
		{nil},
		{{NodeId: ""}},
		{report("a", resource.Load{resource.Sink: -1})},
		{report("a", resource.Load{resource.Sink: math.NaN()})},
		{report("a", resource.Load{resource.Sink: math.Inf(1)})},
		{loads[0], loads[0]},
	} {
		tracker.Replace(invalid)
		require.False(t, tracker.CountOnly(), "malformed samples cannot disable resource checks")
		_, ok = tracker.Snapshot(nodes, now)
		require.False(t, ok)
	}
}

func TestNodeLoadGenerationSurvivesCoordinatorChange(t *testing.T) {
	nodes := map[node.ID]*node.Info{"a": {ID: "a"}}
	tracker := NewNodeLoadTracker()
	load := resource.Load{resource.Sink: 100}
	grant := &heartbeatpb.NodeHeartbeatResponse{
		NodeLoadProtocolVersion: heartbeatpb.CurrentNodeLoadProtocolVersion,
		NodeLoadGeneration:      1,
		NodeLoads:               []*heartbeatpb.NodeLoad{load.ToNodeLoad("a", load)},
	}
	tracker.ApplyGrant(grant)
	first, ok := tracker.Snapshot(nodes, time.Now())
	require.True(t, ok)
	tracker.Reset()
	tracker.ApplyGrant(grant)
	next, ok := tracker.Snapshot(nodes, time.Now())
	require.True(t, ok)
	require.Greater(t, next.Generation, first.Generation, "the next coordinator can restart at generation one")
}

func TestNodeLoadTrackerLatestWindow(t *testing.T) {
	nodes := map[node.ID]*node.Info{"a": {ID: "a"}}
	tracker := NewNodeLoadTracker()
	load := resource.Load{resource.Sink: 100}.ToNodeLoad("a", resource.Load{resource.Sink: 20})
	tracker.Replace([]*heartbeatpb.NodeLoad{load})
	snapshot, ok := tracker.Snapshot(nodes, time.Now())
	require.True(t, ok)
	require.Equal(t, float64(100), snapshot.Rates["a"][resource.Sink])
	require.Equal(t, float64(20), snapshot.Latest["a"][resource.Sink])
	load.LatestResources[0].BytesPerSecond = 999
	require.Equal(t, float64(20), snapshot.Latest["a"][resource.Sink], "incoming messages cannot mutate snapshots")
	for _, current := range [][]*heartbeatpb.ResourceUsage{
		nil,
		{{Resource: resource.EventStoreRead}},
		{{Resource: resource.Sink}, {Resource: resource.Sink}},
		{{Resource: resource.Sink}, {Resource: resource.EventStoreRead}},
		{{Resource: resource.Sink, BytesPerSecond: math.NaN()}},
		{nil},
	} {
		load.LatestResources = current
		tracker.Replace([]*heartbeatpb.NodeLoad{load})
		_, ok = tracker.Snapshot(nodes, time.Now())
		require.False(t, ok)
	}
}

func TestNodeLoadTrackerPublishesBothViewsAtomically(t *testing.T) {
	nodes := map[node.ID]*node.Info{"a": {ID: "a"}}
	tracker := NewNodeLoadTracker()
	replace := func(rate float64) {
		load := resource.Load{resource.Sink: 2 * rate}.ToNodeLoad("a", resource.Load{resource.Sink: rate})
		tracker.Replace([]*heartbeatpb.NodeLoad{load})
	}
	replace(1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 100 {
			replace(float64(i + 2))
		}
	}()
	for range 100 {
		snapshot, ok := tracker.Snapshot(nodes, time.Now())
		require.True(t, ok)
		require.Equal(t, snapshot.Rates["a"][resource.Sink], 2*snapshot.Latest["a"][resource.Sink])
		require.Equal(t, float64(snapshot.Generation), snapshot.Latest["a"][resource.Sink])
	}
	<-done
}

func TestSpanTrafficSamples(t *testing.T) {
	r := NewSpanReplication(common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName), common.NewDispatcherID(), 1, getTableSpanByID(4), 10, 0, false)
	now := time.Now()
	require.Zero(t, r.TrafficRate(now))
	r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 11, EventSizePerSecond: 100})
	require.Equal(t, float64(100), r.TrafficRate(time.Now()))
	// Status-only heartbeats and rejected old checkpoints retain the sample.
	r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 12})
	r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 9, EventSizePerSecond: 200})
	require.Equal(t, float64(100), r.TrafficRate(time.Now()))
	// Complete dispatcher samples arrive every ten seconds, independently of
	// the more frequent node heartbeat carrying the shared resource view.
	require.Equal(t, float64(100), r.TrafficRate(time.Now().Add(heartbeatpb.DispatcherTrafficSampleInterval)))
	require.Zero(t, r.TrafficRate(time.Now().Add(DispatcherTrafficStaleThreshold+time.Second)))
	r.UpdateStatus(&heartbeatpb.TableSpanStatus{CheckpointTs: 12, EventSizePerSecond: 1})
	require.Equal(t, float64(1), r.TrafficRate(time.Now()))
	r.SetNodeID("another")
	require.Zero(t, r.TrafficRate(time.Now()))
}
