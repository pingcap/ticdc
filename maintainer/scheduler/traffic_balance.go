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
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/operator"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"go.uber.org/zap"
)

// TrafficBalanceState limits traffic migrations across one maintainer's normal
// and redo schedulers. Both run in the schedule controller's checker goroutine.
type TrafficBalanceState struct {
	// A positive-cost count batch consumes one snapshot across both modes.
	countMoveGeneration uint64
	pending             []operator.Operator[common.DispatcherID, *heartbeatpb.TableSpanStatus]
	notBefore           time.Time
	observationInterval time.Duration
	observation         *trafficBalanceObservation
	refineNotBefore     time.Time
}

type trafficBalanceObservation struct {
	changefeedID       common.ChangeFeedID
	mode               int64
	source, target     node.ID
	sourceBefore       float64
	targetBefore       float64
	sourceLatestBefore float64
	targetLatestBefore float64
	totalBefore        float64
	expectedPeakRelief float64
	moves              int
}

func (s *TrafficBalanceState) observe(loads *resourceLoadView) {
	o := s.observation
	if o == nil || s.pending != nil {
		return
	}
	s.observation = nil
	if loads.loads[o.source] == nil || loads.loads[o.target] == nil {
		log.Info("traffic balance observation lost an endpoint", zap.Stringer("changefeedID", o.changefeedID),
			zap.Stringer("source", o.source), zap.Stringer("target", o.target))
		return
	}
	log.Info("traffic balance plan observed", zap.Stringer("changefeedID", o.changefeedID), zap.Int64("mode", o.mode),
		zap.Stringer("source", o.source), zap.Stringer("target", o.target), zap.Int("moveCount", o.moves),
		zap.Float64("expectedPeakRelief", o.expectedPeakRelief),
		zap.Float64("observedSmoothedPeakRelief", max(o.sourceBefore, o.targetBefore)-max(loads.loads[o.source][resource.Sink], loads.loads[o.target][resource.Sink])),
		zap.Float64("observedLatestPeakRelief", max(o.sourceLatestBefore, o.targetLatestBefore)-max(loads.latest[o.source][resource.Sink], loads.latest[o.target][resource.Sink])),
		zap.Float64("totalSmoothedBefore", o.totalBefore), zap.Float64("totalSmoothedAfter", loads.average[resource.Sink]*float64(len(loads.loads))))
}

type trafficSourceState struct {
	since       time.Time
	active      bool
	lastAttempt time.Time
	evacuating  bool
}

// updateTrafficSources uses hysteresis for an established hotspot and a longer
// qualification/spacing interval for smaller, persistent imbalances.
func (s *balanceScheduler) updateTrafficSources(loads *resourceLoadView, now time.Time) bool {
	for id := range s.trafficSources {
		if _, exists := loads.loads[id]; !exists {
			delete(s.trafficSources, id)
		}
	}
	ready := false
	for id, load := range loads.loads {
		rate := load[resource.Sink]
		if rate <= resourceRateNoiseFloor || rate <= loads.average[resource.Sink]*resourceBalanceExitRatio {
			delete(s.trafficSources, id)
			continue
		}
		state, exists := s.trafficSources[id]
		if !exists {
			state.since = now
		}
		if !state.active && loads.sinkOverloaded(id) {
			state.active = true
			state.since = now
			state.evacuating = false
		}
		s.trafficSources[id] = state
		ready = ready || s.trafficSourceReady(state, now)
	}
	if len(s.trafficSources) == 0 {
		s.noProgressReasons = 0
	}
	return ready
}

func (s *balanceScheduler) trafficSourceReady(state trafficSourceState, now time.Time) bool {
	if state.active {
		return now.Sub(state.since) >= heartbeatpb.DispatcherTrafficSampleInterval
	}
	if now.Before(s.trafficBalance.refineNotBefore) {
		return false
	}
	return now.Sub(maxTime(state.since, state.lastAttempt)) >= max(time.Minute, 4*s.checkBalanceInterval)
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func NewTrafficBalanceState(checkInterval time.Duration) *TrafficBalanceState {
	return &TrafficBalanceState{
		observationInterval: max(checkInterval, 3*heartbeatpb.DispatcherTrafficSampleInterval),
	}
}

func (s *TrafficBalanceState) ready(now time.Time) bool {
	if s.pending != nil {
		for _, op := range s.pending {
			if !op.IsFinished() {
				return false
			}
		}
		// Either mode may observe completion. Start the shared window only
		// after this move finishes, independently of unrelated operators.
		// Three report windows also let node smoothing reflect the new placement.
		s.pending = nil
		s.notBefore = now.Add(s.observationInterval)
	}
	return !now.Before(s.notBefore)
}
