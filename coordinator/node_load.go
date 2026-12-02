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
	"math"
	"slices"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
)

const nodeLoadStaleThreshold = resource.SampleStaleThreshold

type nodeLoadState struct {
	supported bool
	bytes     map[resource.Type]uint64
	rates     resource.Load
	latest    resource.Load
	available bool
	updatedAt time.Time
	sampleSeq uint64
}

func (s *nodeLoadState) observe(load *heartbeatpb.NodeLoad, now time.Time) (changed bool) {
	updatedAt, supported := s.updatedAt, s.supported
	defer func() { changed = s.updatedAt != updatedAt || s.supported != supported }()
	if load == nil {
		*s = nodeLoadState{}
		return
	}
	s.supported = true
	if !s.updatedAt.IsZero() && !now.After(s.updatedAt) {
		return
	}
	if load.SampleSeq != 0 {
		s.observeRates(load, now)
		return
	}
	if s.sampleSeq != 0 {
		// Switching back to legacy reporting needs a cumulative baseline.
		s.sampleSeq = 0
		s.bytes = nil
	}
	counters, valid := resource.Counters(load)
	continuous := valid && len(counters) == len(s.bytes)
	for kind, value := range counters {
		previous, exists := s.bytes[kind]
		if !exists || value < previous {
			continuous = false
		}
	}
	elapsed := now.Sub(s.updatedAt)
	if !s.updatedAt.IsZero() && elapsed < time.Second && continuous {
		// Witness acknowledgements and drain updates force extra heartbeats.
		// Keep one sampling window instead of replacing rates with tiny deltas.
		return
	}
	available := !s.updatedAt.IsZero() && elapsed <= nodeLoadStaleThreshold && continuous
	if available {
		// Match the dispatcher reporting timescale independently for each
		// resource; asynchronous flushes must not look like a new hotspot.
		weight := -math.Expm1(-elapsed.Seconds() / heartbeatpb.DispatcherTrafficSampleInterval.Seconds())
		s.latest = make(resource.Load, len(counters))
		for kind, value := range counters {
			rate := float64(value-s.bytes[kind]) / elapsed.Seconds()
			s.latest[kind] = rate
			if s.available {
				s.rates[kind] += weight * (rate - s.rates[kind])
			} else {
				s.rates[kind] = rate
			}
		}
	} else {
		s.rates = make(resource.Load, len(counters))
		s.latest = nil
	}
	s.available = available
	s.bytes = counters
	s.updatedAt = now
	return
}

func (s *nodeLoadState) observeRates(load *heartbeatpb.NodeLoad, now time.Time) {
	if load.SampleSeq <= s.sampleSeq {
		// Forced heartbeats reuse the same cached sample. Replays must neither
		// smooth it again nor keep an old sample fresh.
		return
	}
	rates, valid := resource.Rates(load)
	s.latest = rates
	elapsed := now.Sub(s.updatedAt)
	continuous := s.available && s.sampleSeq != 0 &&
		elapsed <= nodeLoadStaleThreshold && len(rates) == len(s.rates)
	for kind := range rates {
		if _, exists := s.rates[kind]; !exists {
			continuous = false
		}
	}
	s.sampleSeq = load.SampleSeq
	s.bytes = nil
	s.updatedAt = now
	s.available = valid
	if !valid {
		s.rates = nil
		return
	}
	if !continuous {
		s.rates = make(resource.Load, len(rates))
		for kind, rate := range rates {
			s.rates[kind] = rate
		}
		return
	}
	// Nodes calculate raw rates from local sampling windows. Smooth new samples
	// using their receipt interval; sequence gaps do not change the rate's unit.
	weight := -math.Expm1(-elapsed.Seconds() / heartbeatpb.DispatcherTrafficSampleInterval.Seconds())
	for kind, rate := range rates {
		s.rates[kind] += weight * (rate - s.rates[kind])
	}
}

// nodeLoadSnapshot rebuilds the immutable view reused by write-lease grants.
// It only distributes observations. Maintainers independently
// decide which of their dispatchers to move, without coordinator approval.
func (c *captureWriteLeaseController) nodeLoadSnapshot() ([]*heartbeatpb.NodeLoad, heartbeatpb.NodeLoadStatus) {
	c.cachedNodeLoads = nil
	if len(c.activeNodes) == 0 {
		return nil, heartbeatpb.NodeLoadStatus_LOAD_UNSUPPORTED
	}
	incomplete := false
	for _, id := range c.activeNodes {
		if capable, known := c.p2pCapableNodes[id]; known && !capable {
			return nil, heartbeatpb.NodeLoadStatus_LOAD_UNSUPPORTED
		}
		if state := c.nodes[id]; state == nil {
			incomplete = true
		} else if !state.load.supported {
			return nil, heartbeatpb.NodeLoadStatus_LOAD_UNSUPPORTED
		}
	}
	// A first report may still be in flight. Only confirmed unsupported peers
	// select the compatibility path without resource guards.
	if incomplete {
		return nil, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE
	}
	now := c.now()
	ids := slices.Clone(c.activeNodes)
	slices.Sort(ids)
	loads := make([]*heartbeatpb.NodeLoad, 0, len(ids))
	var commonResources resource.Load
	var expiresAt time.Time
	for _, id := range ids {
		load := &c.nodes[id].load
		if !load.available || now.Sub(load.updatedAt) > nodeLoadStaleThreshold {
			return nil, heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE
		}
		deadline := load.updatedAt.Add(nodeLoadStaleThreshold)
		if expiresAt.IsZero() || deadline.Before(expiresAt) {
			expiresAt = deadline
		}
		if commonResources == nil {
			commonResources = make(resource.Load, len(load.rates))
			for kind := range load.rates {
				commonResources[kind] = 0
			}
		}
		for kind := range commonResources {
			if _, supported := load.rates[kind]; !supported {
				delete(commonResources, kind)
			}
		}
	}
	// Only compare a resource when every active node reports it. Missing
	// metrics during an upgrade must not make old captures appear idle.
	for _, id := range ids {
		rates := make(resource.Load, len(commonResources))
		latest := make(resource.Load, len(commonResources))
		for kind := range commonResources {
			rates[kind] = c.nodes[id].load.rates[kind]
			latest[kind] = c.nodes[id].load.latest[kind]
		}
		load := rates.ToNodeLoad(id.String())
		load.LatestResources = latest.ToNodeLoad("").Resources
		loads = append(loads, load)
	}
	c.cachedNodeLoads, c.nodeLoadsExpireAt = loads, expiresAt
	return loads, heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE
}
