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
	for _, id := range []node.ID{"a", "b"} {
		hb := newWriteLeaseHeartbeat(1, 1)
		hb.NodeLoad = rateNodeLoad(1, 100, 200, 300)
		c.handleHeartbeat(id, hb, nil)
	}
	first := requireWriteLeaseResponse(t, c.newGrant("a", 1, 1))
	firstLoad := requireNodeLoad(t, first.NodeLoads, "a")
	c.updateClusterMode([]node.ID{"b", "a"})
	second := requireWriteLeaseResponse(t, c.newGrant("b", 1, 1))
	require.Same(t, firstLoad, requireNodeLoad(t, second.NodeLoads, "a"), "unchanged observations must reuse the immutable vector")
	now = now.Add(500 * time.Millisecond)
	hb := newWriteLeaseHeartbeat(1, 2)
	hb.NodeLoad = rateNodeLoad(1, 999, 999, 999) // Same cached sample.
	c.handleHeartbeat("a", hb, nil)
	second = requireWriteLeaseResponse(t, c.newGrant("b", 1, 2))
	require.Same(t, firstLoad, requireNodeLoad(t, second.NodeLoads, "a"))
	now = now.Add(500 * time.Millisecond)
	hb = newWriteLeaseHeartbeat(1, 3)
	hb.NodeLoad = rateNodeLoad(2, 300, 200, 300)
	c.handleHeartbeat("a", hb, nil)
	second = requireWriteLeaseResponse(t, c.newGrant("b", 1, 3))
	require.NotSame(t, firstLoad, requireNodeLoad(t, second.NodeLoads, "a"))
	require.Equal(t, float64(100), firstLoad.BytesPerSecond, "old responses stay immutable")
	now = time.Unix(100, 0).Add(nodeLoadStaleThreshold)
	second = requireWriteLeaseResponse(t, c.newGrant("a", 1, 4))
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, second.NodeLoadStatus)
	now = now.Add(time.Nanosecond)
	second = requireWriteLeaseResponse(t, c.newGrant("a", 1, 4))
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, second.NodeLoadStatus, "cached vectors must expire at their oldest sample")
}

func TestNodeLoadGrantInvalidatesMembershipAndSupport(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "a")
	hb := newWriteLeaseHeartbeat(1, 1)
	hb.NodeLoad = rateNodeLoad(1, 100, 200, 300)
	c.handleHeartbeat("a", hb, nil)
	first := requireWriteLeaseResponse(t, c.newGrant("a", 1, 1))
	c.updateClusterMode([]node.ID{"a", "b"})
	response := requireWriteLeaseResponse(t, c.newGrant("a", 1, 2))
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, response.NodeLoadStatus)
	c.removeNode("b")
	response = requireWriteLeaseResponse(t, c.newGrant("a", 1, 3))
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, response.NodeLoadStatus)
	require.Len(t, first.NodeLoads, 1)
	c.observeNodeCapability("a", heartbeatpb.LegacyWriteLeaseProtocolVersion)
	response = requireWriteLeaseResponse(t, c.newGrant("a", 1, 4))
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_UNSUPPORTED, response.NodeLoadStatus)
	c.observeNodeCapability("a", heartbeatpb.CurrentWriteLeaseProtocolVersion)
	response = requireWriteLeaseResponse(t, c.newGrant("a", 1, 5))
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, response.NodeLoadStatus)
	c.handleHeartbeat("a", newWriteLeaseHeartbeat(1, 2), nil)
	response = requireWriteLeaseResponse(t, c.newGrant("a", 1, 6))
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_UNSUPPORTED, response.NodeLoadStatus)
}

func BenchmarkNodeLoadGrant(b *testing.B) {
	for _, count := range []int{100, 500} {
		b.Run(fmt.Sprintf("captures=%d", count), func(b *testing.B) {
			now := time.Unix(100, 0)
			c := newCaptureWriteLeaseController(10, "coordinator")
			c.now = func() time.Time { return now }
			ids := make([]node.ID, count)
			for i := range count {
				ids[i] = node.ID(fmt.Sprint(i))
				state := &captureLeaseNodeState{}
				state.load.observe(rateNodeLoad(1, 100, 200, 300), now)
				c.nodes[ids[i]] = state
			}
			c.updateClusterMode(ids)
			c.newGrant(ids[0], 1, 1)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				c.newGrant(ids[0], 1, 1)
			}
		})
	}
}

func TestNodeLoadHeartbeatSnapshot(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "a", "b")
	report := func(id node.ID, seq, bytes uint64) *heartbeatpb.NodeHeartbeatResponse {
		hb := newWriteLeaseHeartbeat(1, seq)
		hb.NodeLoad = &heartbeatpb.NodeLoad{FlushedEventBytes: bytes}
		messages := c.handleHeartbeat(id, hb, nil)
		require.Len(t, messages, 1)
		return requireWriteLeaseResponse(t, messages[0])
	}
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, report("a", 1, 100).NodeLoadStatus)
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, report("b", 1, 1000).NodeLoadStatus)
	now = now.Add(time.Second)
	earlierResponse := report("a", 2, 200)
	response := report("b", 2, 1200)
	// Responses reflect observations when they are built, not one broadcast
	// version: b had no valid rate when a received its earlier response.
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, earlierResponse.NodeLoadStatus)
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, response.NodeLoadStatus)
	require.ElementsMatch(t, []*heartbeatpb.NodeLoad{
		withLatest(resource.Load{resource.Sink: 100}.ToNodeLoad("a")), withLatest(resource.Load{resource.Sink: 200}.ToNodeLoad("b")),
	}, response.NodeLoads)
	// The destination does not affect the load view if observations are unchanged.
	sameSnapshot := requireWriteLeaseResponse(t, c.newGrant("a", 1, 2))
	require.Equal(t, response.NodeLoadStatus, sameSnapshot.NodeLoadStatus)
	require.Equal(t, response.NodeLoads, sameSnapshot.NodeLoads)

	// A new a sample does not turn b's unchanged cumulative counter into zero.
	now = now.Add(2 * time.Second)
	response = report("a", 3, 400)
	require.Equal(t, float64(100), requireNodeLoad(t, response.NodeLoads, "a").BytesPerSecond)
	require.Equal(t, float64(200), requireNodeLoad(t, response.NodeLoads, "b").BytesPerSecond)
	// Replayed reports cannot replace the sample, even with another counter.
	hb := newWriteLeaseHeartbeat(1, 3)
	hb.NodeLoad = &heartbeatpb.NodeLoad{FlushedEventBytes: 9999}
	require.Empty(t, c.handleHeartbeat("a", hb, nil))
	require.Equal(t, uint64(400), c.nodes["a"].load.bytes[resource.Sink])

	now = now.Add(nodeLoadStaleThreshold)
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, report("a", 4, 900).NodeLoadStatus)
	// A stale sample needs a new baseline before its rate becomes available.
	report("b", 3, 2000)
	now = now.Add(time.Second)
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, report("b", 4, 2200).NodeLoadStatus)
	// Counter reset also requires a new baseline.
	now = now.Add(time.Second)
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, report("b", 5, 10).NodeLoadStatus)
	now = now.Add(time.Second)
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, report("b", 6, 110).NodeLoadStatus)

	c.updateClusterMode([]node.ID{"a", "b", "new"})
	_, status := c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status)
	c.removeNode("new")
	_, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, status)
	// A new process with the same ID must not inherit the previous baseline.
	c.removeNode("b")
	c.updateClusterMode([]node.ID{"a", "b"})
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, report("b", 1, 5).NodeLoadStatus)
}

func TestNodeLoadJoiningNodeWaitsForFirstReport(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	enableP2PForNodes(c, "existing")
	hb := newWriteLeaseHeartbeat(1, 1)
	hb.NodeLoad = rateNodeLoad(1, 100, 200, 300)
	c.handleHeartbeat("existing", hb, nil)
	c.updateClusterMode([]node.ID{"existing", "joining"})
	_, status := c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status, "an unknown node must not enable unguarded count balancing")

	c.observeNodeCapability("joining", heartbeatpb.CurrentWriteLeaseProtocolVersion)
	_, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status, "bootstrap capability does not provide a load sample")
	hb = newWriteLeaseHeartbeat(1, 1)
	hb.NodeLoad = &heartbeatpb.NodeLoad{}
	c.handleHeartbeat("joining", hb, nil)
	_, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status)
	now = now.Add(time.Second)
	hb = newWriteLeaseHeartbeat(1, 2)
	hb.NodeLoad = rateNodeLoad(1, 0, 0, 0)
	c.handleHeartbeat("joining", hb, nil)
	_, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, status)
}

func TestNodeLoadConfirmedLegacyStillAllowsCountFallback(t *testing.T) {
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.observeNodeCapability("legacy", heartbeatpb.LegacyWriteLeaseProtocolVersion)
	for _, ids := range [][]node.ID{{"unknown", "legacy"}, {"legacy", "unknown"}} {
		c.updateClusterMode(ids)
		_, status := c.nodeLoadSnapshot()
		require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_UNSUPPORTED, status, "a confirmed legacy peer keeps compatibility fallback")
	}
	c.removeNode("legacy")
	c.updateClusterMode([]node.ID{"legacy"})
	_, status := c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status, "rejoining IDs must not inherit legacy capability")
	c.handleHeartbeat("legacy", newWriteLeaseHeartbeat(1, 1), nil)
	_, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_UNSUPPORTED, status, "an explicit heartbeat without node load confirms lack of support")
}

func TestNodeLoadKeepsSamplingWindowAcrossForcedHeartbeats(t *testing.T) {
	now := time.Unix(100, 0)
	state := nodeLoadState{}
	state.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 0}, now)
	state.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 100}, now.Add(time.Second))
	require.Equal(t, float64(100), state.rates[resource.Sink])
	state.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 100}, now.Add(time.Second+time.Millisecond))
	state.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 150}, now.Add(1500*time.Millisecond))
	require.Equal(t, float64(100), state.rates[resource.Sink])
	require.Equal(t, uint64(100), state.bytes[resource.Sink])
	state.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 300}, now.Add(3*time.Second))
	require.Equal(t, float64(100), state.rates[resource.Sink])
	require.Equal(t, uint64(300), state.bytes[resource.Sink])
}

func TestNodeLoadResourceSamplingAndMixedVersions(t *testing.T) {
	now := time.Unix(100, 0)
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	c.updateClusterMode([]node.ID{"a", "b"})
	c.nodes["a"] = &captureLeaseNodeState{}
	c.nodes["b"] = &captureLeaseNodeState{}
	vector := func(sink, write, read uint64) *heartbeatpb.NodeLoad {
		return &heartbeatpb.NodeLoad{Resources: []*heartbeatpb.ResourceUsage{
			{Resource: resource.Sink, TotalBytes: sink},
			{Resource: resource.EventStoreWrite, TotalBytes: write},
			{Resource: resource.EventStoreRead, TotalBytes: read},
		}}
	}
	c.nodes["a"].load.observe(vector(0, 0, 0), now)
	c.nodes["b"].load.observe(&heartbeatpb.NodeLoad{}, now) // Old capture reports sink only.
	now = now.Add(time.Second)
	c.nodes["a"].load.observe(vector(100, 200, 300), now)
	c.nodes["b"].load.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 400}, now)
	loads, status := c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, status)
	require.ElementsMatch(t, []*heartbeatpb.NodeLoad{
		withLatest(resource.Load{resource.Sink: 100}.ToNodeLoad("a")),
		withLatest(resource.Load{resource.Sink: 400}.ToNodeLoad("b")),
	}, loads, "missing EventStore metrics must not be interpreted as idle")

	// A capability change needs a fresh baseline, just like a process restart.
	c.nodes["b"].load.observe(vector(400, 1000, 2000), now.Add(time.Millisecond))
	_, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status)
	now = now.Add(2 * time.Second)
	c.nodes["a"].load.observe(vector(300, 600, 900), now)
	c.nodes["b"].load.observe(vector(1200, 1020, 2040), now)
	loads, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, status)
	require.Equal(t, withLatest(resource.Load{resource.Sink: 100, resource.EventStoreWrite: 200, resource.EventStoreRead: 300}.ToNodeLoad("a")), requireNodeLoad(t, loads, "a"))
	rates, valid := resource.Rates(requireNodeLoad(t, loads, "b"))
	require.True(t, valid)
	require.InDelta(t, 10, rates[resource.EventStoreWrite], .01)
	require.InDelta(t, 20, rates[resource.EventStoreRead], .02)

	// Resetting only one counter invalidates the whole sample; no negative
	// rate or stale pre-reset rate can escape through another resource.
	now = now.Add(time.Second)
	c.nodes["a"].load.observe(vector(400, 1, 1200), now)
	_, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status)
	now = now.Add(time.Second)
	c.nodes["a"].load.observe(vector(500, 51, 1500), now)
	loads, status = c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, status)
	rates, valid = resource.Rates(requireNodeLoad(t, loads, "a"))
	require.True(t, valid)
	require.Equal(t, resource.Load{resource.Sink: 100, resource.EventStoreWrite: 50, resource.EventStoreRead: 300}, rates)
}

func TestNodeLoadSmoothsFlushBurstsAndLoadSteps(t *testing.T) {
	now := time.Unix(100, 0)
	states := [3]nodeLoadState{}
	for i := range states {
		states[i].observe(&heartbeatpb.NodeLoad{}, now)
		states[i].observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 1000}, now.Add(time.Second))
	}
	// A resolved-ts flush can deliver several seconds of work in one node's
	// sample before the other nodes flush. Keep its rate comparable to the
	// ten-second dispatcher sample instead of interpreting this as 3x load.
	states[0].observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 4000}, now.Add(2*time.Second))
	require.Greater(t, states[0].rates[resource.Sink], float64(1000))
	require.Less(t, states[0].rates[resource.Sink]-states[1].rates[resource.Sink], float64(1000))

	// Increase all three equally loaded nodes to 3x traffic. Even while one
	// node's heartbeat arrives first, its temporary lead cannot justify moving
	// a whole hot dispatcher based on the previous 1000-byte/s detail sample.
	counters := [3]uint64{4000, 1000, 1000}
	for second := 3; second < 25; second++ {
		for i := range states {
			counters[i] += 3000
			states[i].observe(&heartbeatpb.NodeLoad{FlushedEventBytes: counters[i]}, now.Add(time.Duration(second)*time.Second))
			for j := range states {
				require.Less(t, states[i].rates[resource.Sink]-states[j].rates[resource.Sink], float64(1000))
			}
		}
	}
	for i := range states {
		require.Greater(t, states[i].rates[resource.Sink], float64(2700))
	}
	// A counter reset invalidates the old smoother and starts a fresh baseline.
	states[0].observe(&heartbeatpb.NodeLoad{}, now.Add(25*time.Second))
	require.False(t, states[0].available)
	states[0].observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 500}, now.Add(26*time.Second))
	require.Equal(t, float64(500), states[0].rates[resource.Sink])
}

func rateNodeLoad(seq uint64, sink, write, read float64) *heartbeatpb.NodeLoad {
	// Unchanged legacy totals prove that reported rates do not depend on them.
	return &heartbeatpb.NodeLoad{
		SampleSeq:         seq,
		FlushedEventBytes: 1_000_000,
		BytesPerSecond:    sink,
		Resources: []*heartbeatpb.ResourceUsage{
			{Resource: resource.Sink, TotalBytes: 1_000_000, BytesPerSecond: sink},
			{Resource: resource.EventStoreWrite, TotalBytes: 1_000_000, BytesPerSecond: write},
			{Resource: resource.EventStoreRead, TotalBytes: 1_000_000, BytesPerSecond: read},
		},
	}
}

func TestNodeLoadReportedRates(t *testing.T) {
	now := time.Unix(100, 0)
	state := nodeLoadState{}
	state.observe(rateNodeLoad(1, 100, 200, 300), now)
	require.True(t, state.available)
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
	c.updateClusterMode([]node.ID{"node"})
	c.nodes["node"] = &captureLeaseNodeState{load: state}
	c.now = func() time.Time { return now.Add(10 * time.Second) }
	_, status := c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status)

	recovered := rateNodeLoad(6, 100, 200, 0)
	recovered.Resources = recovered.Resources[:2]
	state.observe(recovered, now.Add(11*time.Second))
	require.Equal(t, resource.Load{resource.Sink: 100, resource.EventStoreWrite: 200}, state.rates,
		"a fresh window after an observation gap must replace stale smoothing")
	idle := rateNodeLoad(7, 0, 0, 0)
	idle.Resources = idle.Resources[:2]
	state.observe(idle, now.Add(12*time.Second))
	require.True(t, state.available)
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
			require.True(t, state.available)
			invalid := rateNodeLoad(2, 9999, 9999, 9999)
			tc.mutate(invalid)
			state.observe(invalid, now.Add(time.Second))
			require.False(t, state.available)
			require.Empty(t, state.rates)
			state.observe(rateNodeLoad(3, 300, 400, 500), now.Add(2*time.Second))
			require.True(t, state.available)
			require.Equal(t, resource.Load{resource.Sink: 300, resource.EventStoreWrite: 400, resource.EventStoreRead: 500}, state.rates)
		})
	}
}

func TestNodeLoadReportedRatesMixedVersions(t *testing.T) {
	now := time.Unix(100, 0)
	stats := resource.NewNodeStats()
	sink := stats.NewCounter(resource.Sink).Recorder()
	write := stats.NewCounter(resource.EventStoreWrite).Recorder()
	read := stats.NewCounter(resource.EventStoreRead).Recorder()
	c := newCaptureWriteLeaseController(10, "coordinator")
	c.now = func() time.Time { return now }
	c.updateClusterMode([]node.ID{"modern", "legacy"})
	c.nodes["modern"], c.nodes["legacy"] = &captureLeaseNodeState{}, &captureLeaseNodeState{}

	// An old coordinator sees only the original fields of a modern report.
	legacyFields := func(report *heartbeatpb.NodeLoad) *heartbeatpb.NodeLoad {
		load := &heartbeatpb.NodeLoad{FlushedEventBytes: report.FlushedEventBytes}
		for _, usage := range report.Resources {
			load.Resources = append(load.Resources, &heartbeatpb.ResourceUsage{Resource: usage.Resource, TotalBytes: usage.TotalBytes})
		}
		return load
	}
	oldCoordinator := nodeLoadState{}
	baseline := stats.Snapshot(now)
	c.nodes["modern"].load.observe(baseline, now)
	c.nodes["legacy"].load.observe(&heartbeatpb.NodeLoad{}, now)
	oldCoordinator.observe(legacyFields(baseline), now)
	_, status := c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE, status)

	now = now.Add(time.Second)
	sink.Add(100)
	write.Add(200)
	read.Add(300)
	report := stats.Snapshot(now)
	c.nodes["modern"].load.observe(report, now)
	c.nodes["legacy"].load.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 400}, now)
	oldCoordinator.observe(legacyFields(report), now)
	require.Equal(t, resource.Load{resource.Sink: 100, resource.EventStoreWrite: 200, resource.EventStoreRead: 300}, c.nodes["modern"].load.rates)
	require.Equal(t, c.nodes["modern"].load.rates, oldCoordinator.rates)
	loads, status := c.nodeLoadSnapshot()
	require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, status)
	require.ElementsMatch(t, []*heartbeatpb.NodeLoad{
		withLatest(resource.Load{resource.Sink: 400}.ToNodeLoad("legacy")),
		withLatest(resource.Load{resource.Sink: 100}.ToNodeLoad("modern")),
	}, loads, "mixed-version publication still uses only common resource dimensions")

	// Falling back to cumulative reporting needs a new counter baseline.
	now = now.Add(time.Second)
	c.nodes["modern"].load.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 500}, now)
	require.False(t, c.nodes["modern"].load.available)
	now = now.Add(time.Second)
	c.nodes["modern"].load.observe(&heartbeatpb.NodeLoad{FlushedEventBytes: 600}, now)
	require.True(t, c.nodes["modern"].load.available)
	require.Equal(t, resource.Load{resource.Sink: 100}, c.nodes["modern"].load.rates)
}

func withLatest(load *heartbeatpb.NodeLoad) *heartbeatpb.NodeLoad {
	load.LatestResources = load.Resources
	return load
}

func TestNodeLoadPublishesLatestWindowAfterBurst(t *testing.T) {
	for _, cumulative := range []bool{false, true} {
		now := time.Unix(100, 0)
		c := newCaptureWriteLeaseController(10, "coordinator")
		c.now = func() time.Time { return now }
		enableP2PForNodes(c, "a", "b")
		counters := map[node.ID]uint64{}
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
				if cumulative {
					counters[id] += uint64(rate)
					hb.NodeLoad = &heartbeatpb.NodeLoad{FlushedEventBytes: counters[id]}
				} else {
					hb.NodeLoad = rateNodeLoad(uint64(second+1), rate, 0, 0)
				}
				c.handleHeartbeat(id, hb, nil)
			}
			if second < 11 {
				now = now.Add(time.Second)
			}
		}
		response := requireWriteLeaseResponse(t, c.newGrant("a", 1, 12))
		require.Equal(t, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE, response.NodeLoadStatus)
		load := requireNodeLoad(t, response.NodeLoads, "a")
		require.InDelta(t, (20+80/math.E)*(1<<20), load.BytesPerSecond, 1e-6)
		latest, valid := resource.LatestRates(load)
		require.True(t, valid)
		require.Equal(t, float64(20<<20), latest[resource.Sink])
	}
}
