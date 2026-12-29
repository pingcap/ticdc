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

package coordinator

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"github.com/stretchr/testify/require"
)

func requireNodeLoad(t *testing.T, loads []*heartbeatpb.NodeLoad, id string) *heartbeatpb.NodeLoad {
	t.Helper()
	for _, load := range loads {
		if load.NodeId == id {
			return load
		}
	}
	t.Fatalf("missing load for node %s", id)
	return nil
}

func TestNodeLoadGrantReusesSnapshot(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "a", "b")
	hb := newWriteLeaseHeartbeat(1, 1)
	hb.NodeLoad = rateNodeLoad(1, 100, 200, 300)
	c.handleHeartbeat("a", hb, nil)
	first := requireWriteLeaseResponse(t, c.handleHeartbeat("b", hb, nil)[0])
	require.NotZero(t, first.NodeLoadGeneration)
	firstLoad := requireNodeLoad(t, first.NodeLoads, "a")
	c.updateClusterMode([]node.ID{"b", "a"})
	second := requireWriteLeaseResponse(t, c.handleHeartbeat("a", newWriteLeaseHeartbeat(1, 2), nil)[0])
	require.Same(t, firstLoad, requireNodeLoad(t, second.NodeLoads, "a"), "each recipient can receive the same immutable vector")
	require.Equal(t, first.NodeLoadGeneration, second.NodeLoadGeneration)

	now = now.Add(500 * time.Millisecond)
	hb = newWriteLeaseHeartbeat(1, 2)
	hb.NodeLoad = rateNodeLoad(1, 999, 999, 999) // Same cached sample.
	second = requireWriteLeaseResponse(t, c.handleHeartbeat("b", hb, nil)[0])
	require.Empty(t, second.NodeLoads)
	require.Zero(t, second.NodeLoadGeneration)
	require.Same(t, firstLoad, requireNodeLoad(t, c.cachedNodeLoads, "a"))
	now = now.Add(500 * time.Millisecond)
	hb = newWriteLeaseHeartbeat(1, 3)
	hb.NodeLoad = rateNodeLoad(2, 300, 200, 300)
	second = requireWriteLeaseResponse(t, c.handleHeartbeat("a", hb, nil)[0])
	require.Empty(t, second.NodeLoads, "a new sample must not bypass the recipient's two-second interval")
	now = now.Add(time.Second - time.Nanosecond)
	second = requireWriteLeaseResponse(t, c.handleHeartbeat("b", newWriteLeaseHeartbeat(1, 3), nil)[0])
	require.Empty(t, second.NodeLoads)
	now = now.Add(time.Nanosecond)
	second = requireWriteLeaseResponse(t, c.handleHeartbeat("b", newWriteLeaseHeartbeat(1, 4), nil)[0])
	require.NotEmpty(t, second.NodeLoads)
	updated := requireNodeLoad(t, second.NodeLoads, "a")
	require.Greater(t, second.NodeLoadGeneration, first.NodeLoadGeneration)
	updatedGeneration := second.NodeLoadGeneration
	require.NotSame(t, firstLoad, updated)
	require.Equal(t, float64(300), updated.LatestResources[0].BytesPerSecond)
	require.Equal(t, float64(100), firstLoad.Resources[0].BytesPerSecond, "old responses stay immutable")
	// The heartbeat arrives exactly at b's expiry boundary. Processing it
	// takes time, but its grant must use the same timestamp as the sample.
	now = time.Unix(100, 0).Add(nodeLoadStaleThreshold)
	c.now = func() time.Time {
		at := now
		now = now.Add(time.Nanosecond)
		return at
	}
	hb.WriteLeaseRequestSeq = 4
	messages := c.handleHeartbeat("a", hb, nil)
	require.Len(t, messages, 1)
	second = requireWriteLeaseResponse(t, messages[0])
	require.NotEmpty(t, second.NodeLoads)
	require.Equal(t, updatedGeneration, second.NodeLoadGeneration, "resending a cached view preserves its generation")
	// b is already due for a snapshot, so only expiry can suppress it.
	messages = c.handleHeartbeat("b", newWriteLeaseHeartbeat(1, 5), nil)
	require.Len(t, messages, 1)
	second = requireWriteLeaseResponse(t, messages[0])
	require.Empty(t, second.NodeLoads, "cached vectors must expire at their oldest sample")
}

func TestNodeLoadGrantInvalidatesMembershipAndMissingSamples(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "a")
	hb := newWriteLeaseHeartbeat(1, 1)
	hb.NodeLoad = rateNodeLoad(1, 100, 200, 300)
	first := requireWriteLeaseResponse(t, c.handleHeartbeat("a", hb, nil)[0])
	now = now.Add(nodeLoadSnapshotInterval)
	c.updateClusterMode([]node.ID{"a", "b"})
	response := requireWriteLeaseResponse(t, c.newGrant("a", 1, 2, now))
	require.Empty(t, response.NodeLoads)
	require.Zero(t, response.NodeLoadProtocolVersion)
	c.removeNode("b")
	c.updateClusterMode([]node.ID{"a"})
	response = requireWriteLeaseResponse(t, c.newGrant("a", 1, 3, now))
	require.Equal(t, heartbeatpb.CurrentNodeLoadProtocolVersion, response.NodeLoadProtocolVersion)
	require.NotEmpty(t, response.NodeLoads)
	require.Len(t, first.NodeLoads, 1)
	response = requireWriteLeaseResponse(t, c.handleHeartbeat("a", newWriteLeaseHeartbeat(1, 4), nil)[0])
	require.Empty(t, response.NodeLoads)
	now = now.Add(nodeLoadSnapshotInterval)
	hb = newWriteLeaseHeartbeat(1, 5)
	hb.NodeLoad = &heartbeatpb.NodeLoad{}
	response = requireWriteLeaseResponse(t, c.handleHeartbeat("a", hb, nil)[0])
	require.Empty(t, response.NodeLoads, "a new baseline must invalidate the view immediately")
}

func BenchmarkNodeLoadGrant(b *testing.B) {
	for _, count := range []int{100, 500} {
		b.Run(fmt.Sprintf("captures=%d", count), func(b *testing.B) {
			now := time.Unix(100, 0)
			c := newCaptureWriteLeaseController(10, "coordinator")
			ids := make([]node.ID, count)
			for i := range count {
				ids[i] = node.ID(fmt.Sprint(i))
				state := &captureLeaseNodeState{}
				state.load.observe(rateNodeLoad(1, 100, 200, 300), now)
				c.nodes[ids[i]] = state
			}
			enableP2PForNodes(c, ids...)
			c.newGrant(ids[0], 1, 1, now)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				c.newGrant(ids[0], 1, 1, now)
			}
		})
	}
}

func TestNodeLoadBaselineInvalidatesFreshGrantAfterDelayedHeartbeat(t *testing.T) {
	now := time.Unix(100, 0)
	stats := resource.NewNodeStats()
	sink := stats.NewCounter(resource.Sink).Recorder()
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "a")
	report := func(seq uint64, sample *heartbeatpb.NodeLoad) *heartbeatpb.NodeHeartbeatResponse {
		hb := newWriteLeaseHeartbeat(1, seq)
		hb.NodeLoad = sample
		messages := c.handleHeartbeat("a", hb, nil)
		require.Len(t, messages, 1)
		return requireWriteLeaseResponse(t, messages[0])
	}
	stats.Snapshot(now)
	sink.Add(100)
	sampledAt := now.Add(time.Second)
	first := stats.Snapshot(sampledAt)
	// Delivery took two seconds. A six-second gap at the capture is only
	// four seconds at the coordinator, so the cached grant has not expired.
	now = sampledAt.Add(2 * time.Second)
	response := report(1, first)
	require.NotEmpty(t, response.NodeLoads)
	now = sampledAt.Add(resource.SampleStaleThreshold + time.Second)
	response = report(2, stats.Snapshot(now))
	require.Empty(t, response.NodeLoads)
	sink.Add(400)
	now = now.Add(time.Second)
	response = report(3, stats.Snapshot(now))
	require.NotEmpty(t, response.NodeLoads)
	require.Equal(t, float64(400), response.NodeLoads[0].Resources[0].BytesPerSecond)
}

func TestNodeLoadCapabilityDuringRollingUpgrade(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "a")
	hb := newWriteLeaseHeartbeat(1, 1)
	hb.NodeLoad = rateNodeLoad(1, 100, 200, 300)
	first := requireWriteLeaseResponse(t, c.handleHeartbeat("a", hb, nil)[0])
	require.Equal(t, heartbeatpb.CurrentNodeLoadProtocolVersion, first.NodeLoadProtocolVersion)
	require.NotEmpty(t, first.NodeLoads)

	nodes := []node.ID{"a", "b"}
	c.updateClusterMode(nodes)
	grant := func(seq uint64) *heartbeatpb.NodeHeartbeatResponse {
		return requireWriteLeaseResponse(t, c.handleHeartbeat("a", newWriteLeaseHeartbeat(1, seq), nil)[0])
	}
	waiting := grant(2)
	require.Empty(t, waiting.NodeLoads)
	require.Zero(t, waiting.NodeLoadProtocolVersion)
	require.Zero(t, waiting.LeaseDurationMs)

	// A peer can understand P2P leases and still predate load reporting.
	c.observeNodeCapability("b", heartbeatpb.CurrentWriteLeaseProtocolVersion, 0)
	c.updateClusterMode(nodes)
	mixed := grant(3)
	require.Positive(t, mixed.LeaseDurationMs)
	require.Zero(t, mixed.NodeLoadProtocolVersion)
	require.Empty(t, mixed.NodeLoads)

	// Removal must discard the old capability, even if the ID rejoins.
	c.removeNode("b")
	c.updateClusterMode(nodes)
	now = now.Add(nodeLoadSnapshotInterval)
	joining := grant(4)
	require.Zero(t, joining.NodeLoadProtocolVersion)
	require.Empty(t, joining.NodeLoads)
	c.observeNodeCapability("b", heartbeatpb.CurrentWriteLeaseProtocolVersion, heartbeatpb.CurrentNodeLoadProtocolVersion)
	c.updateClusterMode(nodes)
	ready := grant(5)
	require.Equal(t, heartbeatpb.CurrentNodeLoadProtocolVersion, ready.NodeLoadProtocolVersion)
	require.Empty(t, ready.NodeLoads, "all peers support reporting but the first sample is still pending")
	c.handleHeartbeat("b", hb, nil)
	recovered := grant(6)
	require.Equal(t, heartbeatpb.CurrentNodeLoadProtocolVersion, recovered.NodeLoadProtocolVersion)
	require.Len(t, recovered.NodeLoads, 2)
}

func TestNodeLoadJoiningNodeWaitsForFirstReport(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "existing")
	hb := newWriteLeaseHeartbeat(1, 1)
	hb.NodeLoad = rateNodeLoad(1, 100, 200, 300)
	c.handleHeartbeat("existing", hb, nil)
	now = now.Add(nodeLoadSnapshotInterval)
	nodes := []node.ID{"existing", "joining"}
	c.updateClusterMode(nodes)
	require.Zero(t, c.nodeLoadProtocolVersion, "keep count balancing until the joining node reports its capability")
	require.Empty(t, c.nodeLoadSnapshot("existing", now))

	c.observeNodeCapability("joining", heartbeatpb.CurrentWriteLeaseProtocolVersion, heartbeatpb.CurrentNodeLoadProtocolVersion)
	c.updateClusterMode(nodes)
	require.Equal(t, heartbeatpb.CurrentNodeLoadProtocolVersion, c.nodeLoadProtocolVersion)
	require.Empty(t, c.nodeLoadSnapshot("existing", now), "bootstrap capability does not provide a load sample")
	hb = newWriteLeaseHeartbeat(1, 1)
	hb.NodeLoad = &heartbeatpb.NodeLoad{}
	c.handleHeartbeat("joining", hb, nil)
	require.Empty(t, c.nodeLoadSnapshot("existing", now))
	now = now.Add(time.Second)
	hb = newWriteLeaseHeartbeat(1, 2)
	hb.NodeLoad = rateNodeLoad(1, 0, 0, 0)
	c.handleHeartbeat("joining", hb, nil)
	require.NotEmpty(t, c.nodeLoadSnapshot("existing", now))
}

func TestNodeLoadSnapshotRequiresMatchingResources(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "a", "b")
	for _, id := range []node.ID{"a", "b"} {
		hb := newWriteLeaseHeartbeat(1, 1)
		hb.NodeLoad = rateNodeLoad(1, 100, 200, 300)
		if id == "b" {
			hb.NodeLoad.Resources = hb.NodeLoad.Resources[:2]
		}
		c.handleHeartbeat(id, hb, nil)
	}
	response := requireWriteLeaseResponse(t, c.newGrant("a", 1, 2, now))
	require.Empty(t, response.NodeLoads,
		"publishing only the common dimensions would hide EventStore read load from scheduling")
	now = now.Add(time.Second)
	hb := newWriteLeaseHeartbeat(1, 2)
	hb.NodeLoad = rateNodeLoad(2, 400, 500, 600)
	c.handleHeartbeat("b", hb, nil)
	loads := c.nodeLoadSnapshot("a", now)
	a := resource.Load{resource.Sink: 100, resource.EventStoreWrite: 200, resource.EventStoreRead: 300}
	b := resource.Load{resource.Sink: 400, resource.EventStoreWrite: 500, resource.EventStoreRead: 600}
	require.ElementsMatch(t, []*heartbeatpb.NodeLoad{a.ToNodeLoad("a", a), b.ToNodeLoad("b", b)}, loads)
}

func TestNodeLoadSmoothsFlushBurstsAndLoadSteps(t *testing.T) {
	now := time.Unix(100, 0)
	states := [3]nodeLoadState{}
	for i := range states {
		states[i].observe(rateNodeLoad(1, 1000, 0, 0), now.Add(time.Second))
	}
	// A resolved-ts flush can deliver several seconds of work in one node's
	// sample before the other nodes flush. Keep its rate comparable to the
	// ten-second dispatcher sample instead of interpreting this as 3x load.
	states[0].observe(rateNodeLoad(2, 3000, 0, 0), now.Add(2*time.Second))
	require.Greater(t, states[0].rates[resource.Sink], float64(1000))
	require.Less(t, states[0].rates[resource.Sink]-states[1].rates[resource.Sink], float64(1000))

	// Increase all three equally loaded nodes to 3x traffic. Even while one
	// node's heartbeat arrives first, its temporary lead cannot justify moving
	// a whole hot dispatcher based on the previous 1000-byte/s detail sample.
	for second := 3; second < 25; second++ {
		for i := range states {
			states[i].observe(rateNodeLoad(uint64(second), 3000, 0, 0), now.Add(time.Duration(second)*time.Second))
			for j := range states {
				require.Less(t, states[i].rates[resource.Sink]-states[j].rates[resource.Sink], float64(1000))
			}
		}
	}
	for i := range states {
		require.Greater(t, states[i].rates[resource.Sink], float64(2700))
	}
}

func rateNodeLoad(seq uint64, sink, write, read float64) *heartbeatpb.NodeLoad {
	return &heartbeatpb.NodeLoad{
		SampleSeq: seq,
		Resources: []*heartbeatpb.ResourceUsage{
			{Resource: resource.Sink, BytesPerSecond: sink},
			{Resource: resource.EventStoreWrite, BytesPerSecond: write},
			{Resource: resource.EventStoreRead, BytesPerSecond: read},
		},
	}
}

func TestNodeLoadReportedRates(t *testing.T) {
	now := time.Unix(100, 0)
	state := nodeLoadState{}
	state.observe(rateNodeLoad(1, 100, 200, 300), now)
	require.Equal(t, resource.Load{resource.Sink: 100, resource.EventStoreWrite: 200, resource.EventStoreRead: 300}, state.rates)

	state.observe(rateNodeLoad(1, 9999, 9999, 9999), now.Add(500*time.Millisecond))
	require.Equal(t, now, state.updatedAt, "cached samples must not refresh freshness")
	require.Equal(t, float64(100), state.rates[resource.Sink])

	// The node has already divided by its local window. Only smoothing uses
	// the one-second receipt interval, regardless of the node's window length.
	state.observe(rateNodeLoad(2, 300, 200, 100), now.Add(time.Second))
	require.InDelta(t, 119.0325163928081, state.rates[resource.Sink], 1e-9)
	require.Equal(t, float64(200), state.rates[resource.EventStoreWrite])
	require.InDelta(t, 280.9674836071919, state.rates[resource.EventStoreRead], 1e-9)
	state.observe(rateNodeLoad(1, 9999, 9999, 9999), now.Add(1500*time.Millisecond))
	require.Equal(t, now.Add(time.Second), state.updatedAt, "reordered samples must not refresh freshness")

	// Sequence numbers identify samples; a skipped number does not reset EWMA.
	previous := state.rates[resource.Sink]
	state.observe(rateNodeLoad(4, 700, 10, 20), now.Add(3*time.Second))
	require.InDelta(t, previous+(1-math.Exp(-0.2))*(700-previous), state.rates[resource.Sink], 1e-9)

	changed := rateNodeLoad(5, 42, 84, 0)
	changed.Resources = changed.Resources[:2]
	state.observe(changed, now.Add(4*time.Second))
	require.Equal(t, resource.Load{resource.Sink: 42, resource.EventStoreWrite: 84}, state.rates)
	state.observe(changed, now.Add(10*time.Second))
	require.Equal(t, now.Add(4*time.Second), state.updatedAt)

	c := newCaptureWriteLeaseController(10, "coordinator")
	enableP2PForNodes(c, "node")
	c.nodes["node"] = &captureLeaseNodeState{load: state}
	require.Empty(t, c.nodeLoadSnapshot("node", now.Add(10*time.Second)))

	recovered := rateNodeLoad(6, 100, 200, 0)
	recovered.Resources = recovered.Resources[:2]
	state.observe(recovered, now.Add(11*time.Second))
	require.Equal(t, resource.Load{resource.Sink: 100, resource.EventStoreWrite: 200}, state.rates,
		"a fresh window after an observation gap must replace stale smoothing")
	idle := rateNodeLoad(7, 0, 0, 0)
	idle.Resources = idle.Resources[:2]
	state.observe(idle, now.Add(12*time.Second))
	require.NotEmpty(t, state.rates)
	require.InDelta(t, 90.48374180359595, state.rates[resource.Sink], 1e-9,
		"a zero-rate window decays the smoother instead of replaying old traffic")
}

func TestNodeLoadReportedRateValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*heartbeatpb.NodeLoad)
	}{
		{"nilResource", func(load *heartbeatpb.NodeLoad) { load.Resources[0] = nil }},
		{"unknownResource", func(load *heartbeatpb.NodeLoad) {
			load.Resources[0].Resource = heartbeatpb.ResourceType_RESOURCE_UNKNOWN
		}},
		{"noSink", func(load *heartbeatpb.NodeLoad) { load.Resources = load.Resources[1:] }},
		{"duplicateResource", func(load *heartbeatpb.NodeLoad) { load.Resources = append(load.Resources, load.Resources[0]) }},
		{"negativeRate", func(load *heartbeatpb.NodeLoad) { load.Resources[0].BytesPerSecond = -1 }},
		{"nanRate", func(load *heartbeatpb.NodeLoad) { load.Resources[0].BytesPerSecond = math.NaN() }},
		{"infiniteRate", func(load *heartbeatpb.NodeLoad) { load.Resources[0].BytesPerSecond = math.Inf(1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(100, 0)
			state := nodeLoadState{}
			state.observe(rateNodeLoad(1, 100, 200, 300), now)
			require.NotEmpty(t, state.rates)
			invalid := rateNodeLoad(2, 9999, 9999, 9999)
			tc.mutate(invalid)
			state.observe(invalid, now.Add(time.Second))
			require.Empty(t, state.rates)
			state.observe(rateNodeLoad(3, 300, 400, 500), now.Add(2*time.Second))
			require.Equal(t, resource.Load{resource.Sink: 300, resource.EventStoreWrite: 400, resource.EventStoreRead: 500}, state.rates)
		})
	}
}

func TestNodeLoadPublishesLatestWindowAfterBurst(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "a", "b")
	var response *heartbeatpb.NodeHeartbeatResponse
	for second := range 12 {
		for _, id := range []node.ID{"a", "b"} {
			rate := float64(25 << 20)
			if id == "a" {
				rate = 20 << 20
				if second < 2 {
					rate = 100 << 20
				}
			}
			hb := newWriteLeaseHeartbeat(1, uint64(second+1))
			hb.NodeLoad = rateNodeLoad(uint64(second+1), rate, 0, 0)
			messages := c.handleHeartbeat(id, hb, nil)
			if id == "a" {
				response = requireWriteLeaseResponse(t, messages[0])
			}
		}
		if second < 11 {
			now = now.Add(time.Second)
		}
	}
	require.NotEmpty(t, response.NodeLoads)
	load := requireNodeLoad(t, response.NodeLoads, "a")
	require.InDelta(t, (20+80/math.E)*(1<<20), load.Resources[0].BytesPerSecond, 1e-6)
	latest, valid := resource.Rates(load.LatestResources)
	require.True(t, valid)
	require.Equal(t, float64(20<<20), latest[resource.Sink])
}
