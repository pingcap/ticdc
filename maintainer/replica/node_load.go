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

// NodeLoadTracker shares an immutable coordinator snapshot among all maintainers
// on a capture. It contains node totals only, never dispatcher placement.
type NodeLoadTracker struct {
	mu        sync.RWMutex
	rates     map[node.ID]resource.Load
	latest    map[node.ID]resource.Load
	updatedAt time.Time
}

func NewNodeLoadTracker() *NodeLoadTracker {
	return &NodeLoadTracker{}
}

// Reset discards the current view on coordinator change or malformed input.
func (t *NodeLoadTracker) Reset() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rates, t.latest, t.updatedAt = nil, nil, time.Time{}
}

// Replace ignores empty grants without refreshing the last complete snapshot.
func (t *NodeLoadTracker) Replace(loads []*heartbeatpb.NodeLoad) {
	if t == nil || len(loads) == 0 {
		return
	}
	rates := make(map[node.ID]resource.Load, len(loads))
	latest := make(map[node.ID]resource.Load, len(loads))
	for _, load := range loads {
		if load == nil || load.NodeId == "" {
			t.Reset()
			return
		}
		id := node.ID(load.NodeId)
		if _, exists := rates[id]; exists {
			t.Reset()
			return
		}
		values, valid := resource.Rates(load.Resources)
		if !valid {
			t.Reset()
			return
		}
		current, valid := resource.Rates(load.LatestResources)
		if !valid || !current.SameResources(values) {
			t.Reset()
			return
		}
		rates[id] = values
		latest[id] = current
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rates, t.latest, t.updatedAt = rates, latest, time.Now()
}

// Snapshot returns immutable rates. Callers must copy them before projecting
// local moves; those projections must not influence other maintainers.
func (t *NodeLoadTracker) Snapshot(nodes map[node.ID]*node.Info, now time.Time) (map[node.ID]resource.Load, map[node.ID]resource.Load, bool) {
	if t == nil {
		return nil, nil, false
	}
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.rates == nil || now.Sub(t.updatedAt) > NodeLoadStaleThreshold {
		return nil, nil, false
	}
	var expected resource.Load
	for id := range nodes {
		rates := t.rates[id]
		if rates == nil || (expected != nil && !expected.SameResources(rates)) {
			return nil, nil, false
		}
		expected = rates
	}
	return t.rates, t.latest, true
}
