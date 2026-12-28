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
	"maps"
	"math"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
)

const nodeLoadStaleThreshold = resource.SampleStaleThreshold

type nodeLoadState struct {
	rates     resource.Load
	latest    resource.Load
	updatedAt time.Time
	sampleSeq uint64
}

// observe reports whether the cached cluster snapshot must be invalidated.
func (s *nodeLoadState) observe(load *heartbeatpb.NodeLoad, now time.Time) bool {
	if load == nil || load.SampleSeq == 0 {
		// A new baseline invalidates the last window. Keep the sequence so
		// a replay cannot restore it before the next sample arrives.
		changed := s.rates != nil
		s.rates, s.latest = nil, nil
		return changed
	}
	if load.SampleSeq <= s.sampleSeq || (!s.updatedAt.IsZero() && !now.After(s.updatedAt)) {
		return false
	}
	elapsed := now.Sub(s.updatedAt)
	s.sampleSeq = load.SampleSeq
	s.updatedAt = now
	rates, valid := resource.Rates(load.Resources)
	if !valid {
		s.rates, s.latest = nil, nil
		return true
	}
	s.latest = rates
	if elapsed > nodeLoadStaleThreshold || !s.rates.SameResources(rates) {
		s.rates = maps.Clone(rates)
		return true
	}
	// Nodes calculate raw rates from local sampling windows. Smooth new samples
	// using their receipt interval; sequence gaps do not change the rate's unit.
	weight := -math.Expm1(-elapsed.Seconds() / heartbeatpb.DispatcherTrafficSampleInterval.Seconds())
	for kind, rate := range rates {
		s.rates[kind] += weight * (rate - s.rates[kind])
	}
	return true
}

// nodeLoadSnapshot rebuilds the immutable view reused by write-lease grants.
// It only distributes observations. Maintainers independently
// decide which of their dispatchers to move, without coordinator approval.
func (c *captureWriteLeaseController) nodeLoadSnapshot() ([]*heartbeatpb.NodeLoad, heartbeatpb.NodeLoadStatus) {
	c.cachedNodeLoads = nil
	if len(c.activeNodes) == 0 {
		return nil, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE
	}
	now := c.now()
	var resources resource.Load
	var expiresAt time.Time
	for id := range c.activeNodes {
		state := c.nodes[id]
		if state == nil || state.load.rates == nil || now.Sub(state.load.updatedAt) > nodeLoadStaleThreshold {
			return nil, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE
		}
		if resources == nil {
			resources = state.load.rates
		} else if !resources.SameResources(state.load.rates) {
			return nil, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE
		}
		deadline := state.load.updatedAt.Add(nodeLoadStaleThreshold)
		if expiresAt.IsZero() || deadline.Before(expiresAt) {
			expiresAt = deadline
		}
	}
	loads := make([]*heartbeatpb.NodeLoad, 0, len(c.activeNodes))
	for id := range c.activeNodes {
		load := &c.nodes[id].load
		loads = append(loads, load.rates.ToNodeLoad(id.String(), load.latest))
	}
	c.cachedNodeLoads, c.nodeLoadsExpireAt = loads, expiresAt
	return loads, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE
}
