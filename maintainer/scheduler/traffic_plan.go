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
	"maps"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"go.uber.org/zap"
)

const maxTrafficMovesPerBatch = 16

type trafficTask struct {
	replica   *replica.SpanReplication
	rate      float64
	sampledAt time.Time
}

type trafficPlan struct {
	source, target node.ID
	tasks          [maxTrafficMovesPerBatch]trafficTask
	size           int
	reduction      float64
	tier           int
	collectionRate float64
}

func trafficBenefitTier(fraction, reduction float64) int {
	for i, minimum := range [...]float64{.2, .1, .01, 0} {
		if fraction >= minimum && (minimum != 0 || reduction >= 1<<20) {
			return i
		}
	}
	return 4
}

// balanceTraffic compares single moves and bounded collections of small tasks.
// Only the selected plan creates operators; all projections are local.
func (s *balanceScheduler) balanceTraffic(
	maxSize int, nodes map[node.ID]*node.Info, replicas []*replica.SpanReplication,
	loads *resourceLoadView, now time.Time,
) int {
	limit := min(maxSize, maxTrafficMovesPerBatch)
	if limit <= 0 {
		return 0
	}
	groups := make(map[node.ID][]trafficTask)
	unknown, idle, dominant := 0, 0, 0
	for _, r := range replicas {
		source := r.GetNodeID()
		if _, alive := nodes[source]; !alive || !r.IsWorking() {
			continue
		}
		state, tracked := s.trafficSources[source]
		if tracked {
			if !s.trafficSourceReady(state, now) {
				continue
			}
		} else if !loads.sinkOverloaded(source) {
			continue
		}
		rate, sampledAt := r.TrafficSample(now)
		if rate == 0 || (tracked && sampledAt.Before(state.since.Add(heartbeatpb.DispatcherTrafficSampleInterval))) {
			unknown++
			continue
		}
		if rate <= 1 {
			idle++
			continue
		}
		if rate > min(loads.loads[source][resource.Sink], loads.latest[source][resource.Sink])/2 {
			dominant++
			continue
		}
		groups[source] = append(groups[source], trafficTask{r, rate, sampledAt})
	}
	// A failed refinement attempt is paced too; unavailable resource targets
	// must not cause a full dispatcher scan on every early checker wakeup.
	for id, state := range s.trafficSources {
		if len(groups[id]) == 0 {
			state.evacuating = false
		}
		if !state.active && s.trafficSourceReady(state, now) {
			state.lastAttempt = now
		}
		s.trafficSources[id] = state
	}
	best, ties, resourceRejected, benefitRejected := trafficPlan{tier: 5}, 0, 0, 0
	consider := func(source, target node.ID, tasks []trafficTask, rate, collectionRate float64) {
		fraction, reduction := loads.trafficMoveImprovement(source, target, rate)
		tier := trafficBenefitTier(fraction, reduction)
		if tier >= 4 && collectionRate == 0 {
			benefitRejected++
			return
		}
		if tier > best.tier {
			return
		}
		efficiency, previousEfficiency := reduction/float64(len(tasks)), 0.0
		if best.size > 0 {
			previousEfficiency = best.reduction / float64(best.size)
		}
		better := tier < best.tier || efficiency > previousEfficiency || (efficiency == previousEfficiency && reduction > best.reduction)
		if !better && (efficiency != previousEfficiency || reduction != best.reduction || len(tasks) != best.size) {
			return
		}
		if better {
			ties = 0
		}
		ties++
		if s.random.Intn(ties) == 0 {
			best = trafficPlan{source: source, target: target, size: len(tasks), reduction: reduction, tier: tier, collectionRate: collectionRate}
			copy(best.tasks[:], tasks)
		}
	}
	for source, tasks := range groups {
		hasSmall := false
		for target := range nodes {
			if target == source || !loads.sinkUnderloaded(target) {
				continue
			}
			gap := min(loads.loads[source][resource.Sink]-loads.loads[target][resource.Sink], loads.latest[source][resource.Sink]-loads.latest[target][resource.Sink])
			// A small-task batch shifts at most 10% of either observed gap.
			budget := gap * .1
			var pool [maxTrafficMovesPerBatch]trafficTask
			count, totalSmall := 0, 0.0
			for _, task := range tasks {
				if !loads.canMove(source, target, task.rate) {
					resourceRejected++
					continue
				}
				consider(source, target, []trafficTask{task}, task.rate, 0)
				if task.rate > budget {
					continue
				}
				totalSmall += task.rate
				count++
				hasSmall = true
				if count <= limit {
					pool[count-1] = task
				} else if pick := s.random.Intn(count); pick < limit {
					pool[pick] = task
				}
			}
			size := min(count, limit)
			s.random.Shuffle(size, func(i, j int) { pool[i], pool[j] = pool[j], pool[i] })
			used, rate := 0, 0.0
			for _, task := range pool[:size] {
				if rate+task.rate <= budget && loads.canMove(source, target, rate+task.rate) {
					pool[used] = task
					used++
					rate += task.rate
				}
			}
			// Evaluate the available collection, then execute only a bounded
			// part of it. Otherwise a fixed operation cap merely moves the old
			// per-table cutoff to another permanent table-count threshold.
			f, r := loads.trafficMoveImprovement(source, target, min(totalSmall, budget))
			collection := trafficBenefitTier(f, r) < 4 || s.trafficSources[source].evacuating
			if used > 0 {
				collectionRate := 0.0
				if collection {
					collectionRate = totalSmall
				}
				consider(source, target, pool[:used], rate, collectionRate)
			}
		}
		if !hasSmall {
			if state, exists := s.trafficSources[source]; exists {
				state.evacuating = false
				s.trafficSources[source] = state
			}
		}
	}
	if best.size == 0 {
		var reasons uint8
		for i, count := range []int{unknown, dominant, resourceRejected, benefitRejected, idle} {
			if count > 0 {
				reasons |= 1 << i
			}
		}
		// Report a new rejection class once per stalled episode, rather than
		// logging every dispatcher or repeating the same steady-state result.
		if reasons & ^s.noProgressReasons != 0 {
			log.Info("traffic balance has no useful candidate", zap.Stringer("changefeedID", s.changefeedID), zap.Int64("mode", s.mode),
				zap.Int("skippedUnqualifiedSamples", unknown), zap.Int("skippedIdle", idle), zap.Int("skippedDominant", dominant),
				zap.Int("rejectedResourcePairs", resourceRejected), zap.Int("rejectedBenefitPairs", benefitRejected))
			s.noProgressReasons |= reasons
		}
		return 0
	}
	beforeSource, beforeTarget := loads.loads[best.source][resource.Sink], loads.loads[best.target][resource.Sink]
	latestSource, latestTarget := loads.latest[best.source][resource.Sink], loads.latest[best.target][resource.Sink]
	sourceResources, targetResources := maps.Clone(loads.loads[best.source]), maps.Clone(loads.loads[best.target])
	sourceLatestResources, targetLatestResources := maps.Clone(loads.latest[best.source]), maps.Clone(loads.latest[best.target])
	oldest, admittedRate := now, 0.0
	for _, task := range best.tasks[:best.size] {
		currentRate, _ := task.replica.TrafficSample(now)
		if task.replica.GetNodeID() != best.source || !task.replica.IsWorking() || currentRate != task.rate {
			continue
		}
		if !loads.canMove(best.source, best.target, task.rate) {
			continue
		}
		op := s.operatorController.NewMoveOperator(task.replica, best.source, best.target)
		if !s.operatorController.AddOperator(op) {
			continue
		}
		s.trafficBalance.pending = append(s.trafficBalance.pending, op)
		loads.project(best.source, best.target, task.rate)
		admittedRate += task.rate
		if task.sampledAt.Before(oldest) {
			oldest = task.sampledAt
		}
	}
	count := len(s.trafficBalance.pending)
	if count > 0 {
		s.noProgressReasons = 0
		if state, exists := s.trafficSources[best.source]; exists {
			state.evacuating = best.collectionRate-admittedRate > resourceRateNoiseFloor
			s.trafficSources[best.source] = state
			if !state.active {
				s.trafficBalance.refineNotBefore = now.Add(max(time.Minute, 4*s.checkBalanceInterval))
			}
		}
		s.trafficBalance.observation = &trafficBalanceObservation{
			changefeedID: s.changefeedID, mode: s.mode, source: best.source, target: best.target,
			sourceBefore: beforeSource, targetBefore: beforeTarget,
			sourceLatestBefore: latestSource, targetLatestBefore: latestTarget,
			totalBefore:        loads.average[resource.Sink] * float64(len(loads.loads)),
			expectedPeakRelief: max(beforeSource, beforeTarget) - max(loads.loads[best.source][resource.Sink], loads.loads[best.target][resource.Sink]),
			moves:              count,
		}
		log.Info("traffic balance plan admitted", zap.Stringer("changefeedID", s.changefeedID), zap.Int64("mode", s.mode),
			zap.Stringer("source", best.source), zap.Stringer("target", best.target), zap.Int("moveCount", count),
			zap.Float64("sinkBytesPerSecond", admittedRate), zap.Float64("sourceSmoothed", beforeSource), zap.Float64("targetSmoothed", beforeTarget),
			zap.Float64("sourceLatest", latestSource), zap.Float64("targetLatest", latestTarget), zap.Int("benefitTier", best.tier),
			zap.Any("sourceResources", sourceResources), zap.Any("targetResources", targetResources),
			zap.Any("sourceLatestResources", sourceLatestResources), zap.Any("targetLatestResources", targetLatestResources),
			zap.Time("dispatcherSampleReceivedAt", oldest), zap.Float64("dispatcherSampleMaxAgeSeconds", now.Sub(oldest).Seconds()),
			zap.Int("skippedUnqualifiedSamples", unknown), zap.Int("skippedDominant", dominant), zap.Int("rejectedResourcePairs", resourceRejected), zap.Int("rejectedBenefitPairs", benefitRejected))
	}
	return count
}
