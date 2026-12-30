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
	trafficSources           map[node.ID]trafficSourceState
	noProgressReasons        uint8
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
		trafficSources:       make(map[node.ID]trafficSourceState),
	}
}

func (s *balanceScheduler) Execute() time.Time {
	now := time.Now()
	nextCheckTime := now.Add(s.checkBalanceInterval)
	if !s.spanController.NodeLoadTracker().CountOnly() && s.checkBalanceInterval > 0 {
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
	var checkResults []replica.DefaultSpanSplitCheckResult
	if results := s.spanController.CheckByGroup(pkgReplica.DefaultGroupID, s.batchSize); results != nil {
		checkResults = results.([]replica.DefaultSpanSplitCheckResult)
	}
	count := s.doSplit(checkResults)

	// to many split operators, do move operator later
	if count >= s.batchSize {
		return nextCheckTime
	}

	moveBudget := s.batchSize - count

	// 2. do balance for the spans in defaultGroupID
	if len(checkResults) > 0 {
		// Splitting can block on region lookups. Check sample freshness after that work.
		now = time.Now()
	}
	s.schedulerDefaultGroup(moveBudget, state, now)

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
	now time.Time,
) int {
	tracker := s.spanController.NodeLoadTracker()
	countOnly := tracker.CountOnly()
	if maxSize <= 0 || (!countOnly && !s.trafficBalance.ready(now)) {
		return 0
	}
	nodes := s.nodeManager.GetAliveNodes()
	nodes = filterAliveNodesByDrainTarget(nodes, state)
	if len(nodes) < 2 {
		clear(s.trafficSources)
		s.noProgressReasons = 0
		return 0
	}
	group := pkgreplica.DefaultGroupID
	var loadView *resourceLoadView
	var generation uint64
	if !countOnly {
		snapshot, ok := tracker.Snapshot(nodes, now)
		if !ok {
			clear(s.trafficSources)
			s.noProgressReasons = 0
			return 0
		}
		generation = snapshot.Generation
		// Each mode projects its own batch. A later round must not start
		// again from the unprojected rates after either mode moved traffic.
		if generation == s.trafficBalance.countMoveGeneration {
			return 0
		}
		loadView = newResourceLoadView(snapshot.Rates, snapshot.Latest, nodes)
	}
	nodeTaskSizes := s.spanController.GetTaskSizePerNodeByGroup(group)
	moveSize := pkgScheduler.CheckBalanceStatus(nodeTaskSizes, nodes)
	trafficReady := false
	if loadView != nil {
		s.trafficBalance.observe(loadView)
		trafficReady = s.updateTrafficSources(loadView, now)
		if trafficReady {
			trafficReady = false
			for id, source := range s.trafficSources {
				if nodeTaskSizes[id] > 0 && s.trafficSourceReady(source, now) {
					trafficReady = true
					break
				}
			}
		}
	} else {
		clear(s.trafficSources)
		s.noProgressReasons = 0
	}
	if moveSize <= 0 && !trafficReady {
		// The common balanced or idle case must not scan every dispatcher.
		return 0
	}
	replicas := s.spanController.GetReplicatingByGroup(group)
	if moveSize > 0 {
		// Fill count deficits in batches before applying single-move traffic pacing.
		moved := pkgScheduler.Balance(maxSize, s.random, nodes, replicas, !countOnly, func(r *replica.SpanReplication, target node.ID) bool {
			if loadView != nil {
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
				if rate > 0 {
					s.trafficBalance.countMoveGeneration = generation
				}
				loadView.project(source, target, rate)
				return true
			}
			return s.doMove(r, target)
		})
		if moved > 0 {
			return moved
		}
	}
	if trafficReady {
		return s.balanceTraffic(maxSize, nodes, replicas, loadView, now)
	}
	return 0
}

func (s *balanceScheduler) doSplit(checkResults []replica.DefaultSpanSplitCheckResult) int {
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
