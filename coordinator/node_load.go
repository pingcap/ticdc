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

const (
	nodeLoadStaleThreshold   = resource.SampleStaleThreshold
	nodeLoadSnapshotInterval = 2 * time.Second
)

type nodeLoadState struct {
	rates     resource.Load
	latest    resource.Load
	updatedAt time.Time
	sampleSeq uint64
}

// observe reports whether the cached cluster snapshot must be invalidated.
func (s *nodeLoadState) observe(load *heartbeatpb.NodeLoad, now time.Time) bool {
	if load == nil {
		return false
	}
	if load.SampleSeq == 0 {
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
