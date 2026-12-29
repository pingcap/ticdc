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
	"sync"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
)

const (
	NodeLoadStaleThreshold = 5 * time.Second
	// Allow the next complete heartbeat to refresh an otherwise live dispatcher.
	DispatcherTrafficStaleThreshold = 2 * heartbeatpb.DispatcherTrafficSampleInterval
)

// NodeLoadSnapshot ties the immutable rate maps to one local publication.
type NodeLoadSnapshot struct {
	Rates      map[node.ID]resource.Load
	Latest     map[node.ID]resource.Load
	Generation uint64
}

// NodeLoadTracker shares an immutable coordinator snapshot among all maintainers
// on a capture. It contains node totals only, never dispatcher placement.
type NodeLoadTracker struct {
	mu                    sync.RWMutex
	snapshot              NodeLoadSnapshot
	coordinatorGeneration uint64
	updatedAt             time.Time
	enabled               bool
}

func NewNodeLoadTracker() *NodeLoadTracker {
	return &NodeLoadTracker{}
}

// CountOnly keeps the original balancing policy until the coordinator confirms
// cluster-wide support. A nil tracker means traffic scheduling is disabled locally.
func (t *NodeLoadTracker) CountOnly() bool {
	if t == nil {
		return true
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	return !t.enabled
}

// Reset returns to count balancing when the coordinator changes.
func (t *NodeLoadTracker) Reset() {
	t.reset(false)
}

func (t *NodeLoadTracker) reset(enabled bool) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	// A new coordinator can reuse wire generations. Keep the local counter
	// monotonic so its first snapshot cannot collide with a consumed one.
	t.snapshot.Rates, t.snapshot.Latest = nil, nil
	t.updatedAt, t.coordinatorGeneration = time.Time{}, 0
	t.enabled = enabled
}

// ApplyGrant is called only after sender, epoch and sequence validation.
func (t *NodeLoadTracker) ApplyGrant(grant *heartbeatpb.NodeHeartbeatResponse) {
	if t == nil {
		return
	}
	if grant.GetNodeLoadProtocolVersion() != heartbeatpb.CurrentNodeLoadProtocolVersion {
		t.Reset()
		return
	}
	if len(grant.NodeLoads) == 0 {
		// The cluster can confirm support before the first complete sample.
		// An empty grant must not extend the previous snapshot's lifetime.
		t.mu.Lock()
		t.enabled = true
		t.mu.Unlock()
		return
	}
	t.replace(grant.NodeLoads, grant.NodeLoadGeneration)
}

// Replace publishes a standalone snapshot for a cluster with reporting enabled.
func (t *NodeLoadTracker) Replace(loads []*heartbeatpb.NodeLoad) {
	if t != nil && len(loads) != 0 {
		t.replace(loads, 0)
	}
}

func (t *NodeLoadTracker) replace(loads []*heartbeatpb.NodeLoad, generation uint64) {
	rates := make(map[node.ID]resource.Load, len(loads))
	latest := make(map[node.ID]resource.Load, len(loads))
	for _, load := range loads {
		if load == nil || load.NodeId == "" {
			t.reset(true)
			return
		}
		id := node.ID(load.NodeId)
		if _, exists := rates[id]; exists {
			t.reset(true)
			return
		}
		values, valid := resource.Rates(load.Resources)
		if !valid {
			t.reset(true)
			return
		}
		current, valid := resource.Rates(load.LatestResources)
		if !valid || !current.SameResources(values) {
			t.reset(true)
			return
		}
		rates[id] = values
		latest[id] = current
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.enabled = true
	// Repeated delivery of the cached view refreshes its receipt time only.
	// A snapshot without a wire generation is a standalone publication.
	if generation == 0 || generation != t.coordinatorGeneration {
		t.snapshot.Generation++
		t.coordinatorGeneration = generation
	}
	t.snapshot.Rates, t.snapshot.Latest, t.updatedAt = rates, latest, time.Now()
}

// Snapshot returns immutable rates. Callers must copy them before projecting
// local moves; those projections must not influence other maintainers.
func (t *NodeLoadTracker) Snapshot(nodes map[node.ID]*node.Info, now time.Time) (NodeLoadSnapshot, bool) {
	if t == nil {
		return NodeLoadSnapshot{}, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.snapshot.Rates == nil || now.Sub(t.updatedAt) > NodeLoadStaleThreshold {
		return NodeLoadSnapshot{}, false
	}
	var expected resource.Load
	for id := range nodes {
		rates := t.snapshot.Rates[id]
		if rates == nil || (expected != nil && !expected.SameResources(rates)) {
			return NodeLoadSnapshot{}, false
		}
		expected = rates
	}
	return t.snapshot, true
}
