// Copyright 2024 PingCAP, Inc.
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
	"context"
	"math/rand"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/maintainer/operator"
	"github.com/pingcap/ticdc/maintainer/replica"
	"github.com/pingcap/ticdc/maintainer/span"
	"github.com/pingcap/ticdc/maintainer/split"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/node"
	pkgScheduler "github.com/pingcap/ticdc/pkg/scheduler"
	pkgReplica "github.com/pingcap/ticdc/pkg/scheduler/replica"
	pkgreplica "github.com/pingcap/ticdc/pkg/scheduler/replica"
	"github.com/pingcap/ticdc/server/watcher"
)

// balanceScheduler mainly focus on two types of operations:
// 1. Split operations: splits the one large span for the whole table into smaller ones.
// 2. Move operations: balances node traffic and span counts without splitting tables.
type balanceScheduler struct {
	changefeedID common.ChangeFeedID
	batchSize    int

	operatorController *operator.Controller
	spanController     *span.Controller
	nodeManager        *watcher.NodeManager

	splitter             *split.Splitter
	checkBalanceInterval time.Duration

	random *rand.Rand
	mode   int64

	drainState *DrainState

	drainBalanceBlockedUntil time.Time
	nextBalanceCheck         time.Time
	trafficBalance           *TrafficBalanceState
}

func NewBalanceScheduler(
	changefeedID common.ChangeFeedID,
	splitter *split.Splitter,
	oc *operator.Controller,
	sc *span.Controller,
	checkBalanceInterval time.Duration,
	mode int64,
	drainState *DrainState,
	moveBatchSize int,
	trafficBalance *TrafficBalanceState,
) *balanceScheduler {
	if trafficBalance == nil {
		trafficBalance = NewTrafficBalanceState(checkBalanceInterval)
	}
	return &balanceScheduler{
		changefeedID:         changefeedID,
		batchSize:            moveBatchSize,
		random:               rand.New(rand.NewSource(time.Now().UnixNano())), // #nosec G404
		operatorController:   oc,
		spanController:       sc,
		nodeManager:          appcontext.GetService[*watcher.NodeManager](watcher.NodeManagerName),
		splitter:             splitter,
		checkBalanceInterval: checkBalanceInterval,
		mode:                 mode,
		drainState:           drainState,
		trafficBalance:       trafficBalance,
	}
}

func (s *balanceScheduler) Execute() time.Time {
	now := time.Now()
	nextCheckTime := now.Add(s.checkBalanceInterval)
	if s.spanController.NodeLoadTracker() != nil && s.checkBalanceInterval > 0 {
		if now.Before(s.nextBalanceCheck) {
			return s.nextBalanceCheck
		}
		// Independent maintainers should not repeatedly act on the same sample
		// at the same time after bootstrap or a cluster-wide workload change.
		nextCheckTime = nextCheckTime.Add(time.Duration(s.random.Int63n(int64(s.checkBalanceInterval/2) + 1)))
		s.nextBalanceCheck = nextCheckTime
	}
	failpoint.Inject("StopBalanceScheduler", func() {
		failpoint.Return(nextCheckTime)
	})
	state := s.drainState.snapshot()
	if shouldPauseBalanceForDrain(state, now, &s.drainBalanceBlockedUntil) {
		// Pause regular balance scheduling while dispatcher drain is active
		// and keep a cooldown window after drain completion to avoid churn.
		return nextCheckTime
	}
	// TODO: consider to ignore split tables' dispatcher basic schedule operator to decide whether we can make balance schedule
	if s.operatorController.OperatorSize() > 0 || s.spanController.GetAbsentSize() > 0 {
		// not in stable schedule state, skip balance
		return nextCheckTime
	}
	// 1. check whether we have spans in defaultGroupID need to be splitted.
	//    we only consider the not splitted span here.
	checkResults := s.spanController.CheckByGroup(pkgReplica.DefaultGroupID, s.batchSize)
	count := s.doSplit(checkResults)

	// to many split operators, do move operator later
	if count >= s.batchSize {
		return nextCheckTime
	}

	moveBudget := s.batchSize - count

	// 2. do balance for the spans in defaultGroupID
	s.schedulerDefaultGroup(moveBudget, state)

	return nextCheckTime
}

func (s *balanceScheduler) Name() string {
	if common.IsRedoMode(s.mode) {
		return pkgScheduler.RedoBalanceScheduler
	}
	return pkgScheduler.BalanceScheduler
}

func (s *balanceScheduler) schedulerDefaultGroup(
	maxSize int,
	state drainStateSnapshot,
) int {
	now := time.Now()
	if maxSize <= 0 || !s.trafficBalance.ready(now) {
		return 0
	}
	nodes := s.nodeManager.GetAliveNodes()
	nodes = filterAliveNodesByDrainTarget(nodes, state)
	if len(nodes) < 2 {
		return 0
	}
	group := pkgreplica.DefaultGroupID
	loads, latest, status := s.spanController.NodeLoadTracker().Snapshot(nodes, now)
	if status == heartbeatpb.NodeLoadStatus_LOAD_INCOMPLETE {
		return 0
	}
	moveSize := pkgScheduler.CheckBalanceStatus(s.spanController.GetTaskSizePerNodeByGroup(group), nodes)
	var loadView *resourceLoadView
	overloaded := false
	if status == heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE {
		loadView = newResourceLoadView(loads, latest, nodes)
		for id := range nodes {
			if loadView.sinkOverloaded(id) {
				overloaded = true
				break
			}
		}
	}
	if moveSize <= 0 && !overloaded {
		// The common balanced or idle case must not scan every dispatcher.
		return 0
	}
	replicas := s.spanController.GetReplicatingByGroup(group)
	if moveSize > 0 {
		// Fill count deficits in batches before applying single-move traffic pacing.
		moved := pkgScheduler.Balance(maxSize, s.random, nodes, replicas, true, func(r *replica.SpanReplication, target node.ID) bool {
			if status == heartbeatpb.NodeLoadStatus_LOAD_AVAILABLE {
				source := r.GetNodeID()
				rate := r.TrafficRate(now)
				if rate == 0 {
					return false
				}
				if rate == 1 {
					rate = 0 // The idle sentinel contributes no actual traffic.
				}
				if !loadView.canMove(source, target, rate) {
					return false
				}
				if !s.doMove(r, target) {
					return false
				}
				// Project only this maintainer's accepted moves. Other maintainers
				// keep using the snapshot until the next node sample arrives.
				loadView.project(source, target, rate)
				return true
			}
			return s.doMove(r, target)
		})
		if moved > 0 {
			return moved
		}
	}
	if overloaded && s.balanceTraffic(nodes, replicas, loadView, now) {
		return 1
	}
	return 0
}

func (s *balanceScheduler) balanceTraffic(
	nodes map[node.ID]*node.Info,
	replicas []*replica.SpanReplication,
	loads *resourceLoadView,
	now time.Time,
) bool {
	const minAbsoluteReduction = 1 << 20 // 1 MiB/s of projected gap reduction.
	minGapReductions := [...]float64{0.2, 0.1, 0.01, 0}
	var candidates [len(minGapReductions)]struct {
		replica *replica.SpanReplication
		target  node.ID
		count   int
	}
	// Keep one random pair per tier in a single scan, so relaxing the benefit
	// threshold does not rescan dispatchers or bypass resource constraints.
	for _, r := range replicas {
		source := r.GetNodeID()
		if _, alive := nodes[source]; !alive || !r.IsWorking() || !loads.sinkOverloaded(source) {
			continue
		}
		rate := r.TrafficRate(now)
		if rate <= 1 {
			continue
		}
		for id := range nodes {
			if id == source || !loads.sinkUnderloaded(id) {
				continue
			}
			improvement, reduction := loads.trafficMoveImprovement(source, id, rate)
			for i, minimum := range minGapReductions {
				if improvement < minimum {
					continue
				}
				if minimum == 0 && reduction < minAbsoluteReduction {
					continue
				}
				candidate := &candidates[i]
				candidate.count++
				if s.random.Intn(candidate.count) == 0 {
					candidate.replica, candidate.target = r, id
				}
				break // Assign each pair to its strictest matching tier.
			}
		}
	}
	for _, candidate := range candidates {
		if candidate.count > 0 {
			op := s.operatorController.NewMoveOperator(candidate.replica, candidate.replica.GetNodeID(), candidate.target)
			if !s.operatorController.AddOperator(op) {
				return false
			}
			s.trafficBalance.pending = op
			return true
		}
	}
	return false
}

func (s *balanceScheduler) doSplit(results pkgReplica.GroupCheckResult) int {
	if results == nil {
		return 0
	}
	checkResults := results.([]replica.DefaultSpanSplitCheckResult)
	splitCount := 0
	for _, result := range checkResults {
		spansNum := max(result.SpanNum, len(s.nodeManager.GetAliveNodes())*2)
		splitSpans := s.splitter.Split(context.Background(), result.Span.Span, spansNum, result.SpanType)
		if len(splitSpans) > 1 {
			op := operator.NewSplitDispatcherOperator(
				s.spanController,
				result.Span,
				splitSpans,
				[]node.ID{},
				s.operatorController.MaintainerEpoch(),
				nil,
			)
			ret := s.operatorController.AddOperator(op)
			if ret {
				splitCount++
			}
		}
	}

	return splitCount
}

func (s *balanceScheduler) doMove(replication *replica.SpanReplication, id node.ID) bool {
	op := s.operatorController.NewMoveOperator(replication, replication.GetNodeID(), id)
	return s.operatorController.AddOperator(op)
}
