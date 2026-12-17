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
	"math"
	"math/rand"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/replica"
	"github.com/pingcap/ticdc/utils/heap"
	"go.uber.org/zap"
)

// CheckBalanceStatus checks the dispatcher scheduling balance status
// returns the table size need to be moved
func CheckBalanceStatus(nodeTaskSize map[node.ID]int, allNodes map[node.ID]*node.Info) int {
	if len(allNodes) == 0 {
		// No schedulable node means no rebalance target.
		return 0
	}

	nodeSize := make(map[node.ID]int)
	// add the absent node to the node size map
	for nodeID := range allNodes {
		nodeSize[nodeID] = nodeTaskSize[nodeID]
	}

	totalSize := 0
	for _, ts := range nodeSize {
		totalSize += ts
	}
	lowerLimitPerCapture := int(math.Floor(float64(totalSize) / float64(len(nodeSize))))
	// tables need to be moved
	moveSize := 0
	for _, ts := range nodeSize {
		tableNum2Add := lowerLimitPerCapture - ts
		if tableNum2Add > 0 {
			moveSize += tableNum2Add
		}
	}
	return moveSize
}

// Balance balances the running task by task size per node
// retryRejected is for destination-specific admission checks. Callers whose
// failures may involve a backend must stop rather than retry other pairs.
func Balance[T replica.ReplicationID, R replica.Replication[T]](
	// id string,
	batchSize int, random *rand.Rand,
	activeNodes map[node.ID]*node.Info,
	replicating []R, retryRejected bool, move func(R, node.ID) bool,
) (movedSize int) {
	nodeTasks := make(map[node.ID][]R)
	for _, task := range replicating {
		nodeID := task.GetNodeID()
		if _, ok := nodeTasks[nodeID]; !ok {
			nodeTasks[nodeID] = make([]R, 0)
		}
		nodeTasks[nodeID] = append(nodeTasks[nodeID], task)
	}

	absentNodeCnt := 0
	// add the absent node to the node size map
	for nodeID := range activeNodes {
		if _, ok := nodeTasks[nodeID]; !ok {
			nodeTasks[nodeID] = make([]R, 0)
			absentNodeCnt++
		}
	}

	totalSize := len(replicating)
	lowerLimitPerCapture := int(math.Floor(float64(totalSize) / float64(len(nodeTasks))))
	minPriorityQueue := priorityQueue[T, R]{
		h:    heap.NewHeap[*item[T, R]](),
		less: func(a, b int) bool { return a < b },
		rand: random,
	}
	maxPriorityQueue := priorityQueue[T, R]{
		h:    heap.NewHeap[*item[T, R]](),
		less: func(a, b int) bool { return a > b },
		rand: random,
	}
	totalMoveSize := 0
	for nodeID, tasks := range nodeTasks {
		tableNum2Add := lowerLimitPerCapture - len(tasks)
		if tableNum2Add <= 0 {
			// Complexity note: Shuffle has O(n), where `n` is the number of tables.
			// Also, during a single call of `Schedule`, Shuffle can be called at most
			// `c` times, where `c` is the number of captures (RiCDC nodes).
			// Only called when a rebalance is triggered, which happens rarely,
			// we do not expect a performance degradation as a result of adding
			// the randomness.
			random.Shuffle(len(tasks), func(i, j int) {
				tasks[i], tasks[j] = tasks[j], tasks[i]
			})
			maxPriorityQueue.InitItem(nodeID, len(tasks), tasks)
			continue
		} else {
			minPriorityQueue.InitItem(nodeID, len(tasks), nil)
			totalMoveSize += tableNum2Add
		}
	}
	if totalMoveSize == 0 {
		return 0
	}

	// Keep per-source progress across heap updates. A task rejected by every
	// destination is deferred until the next Balance call, not each next move.
	nextTask := make(map[node.ID]int, maxPriorityQueue.h.Len())
	tryMove := func() (victim, target *item[T, R], taskIndex int) {
		// The first entries retain the usual most/least loaded fast path.
		// Rejections can be specific to a task, source, or destination, so try
		// the other pairs before declaring this round unable to make progress.
		for _, source := range maxPriorityQueue.h.All() {
			if source.Load <= lowerLimitPerCapture {
				continue
			}
			for i := nextTask[source.Node]; i < len(source.Tasks); i++ {
				task := source.Tasks[i]
				for _, dest := range minPriorityQueue.h.All() {
					if dest.Load < lowerLimitPerCapture {
						if move(task, dest.Node) {
							return source, dest, i
						}
						if !retryRejected {
							return nil, nil, -1
						}
					}
				}
				nextTask[source.Node] = i + 1
			}
		}
		return nil, nil, -1
	}

	movedSize = 0
	for {
		victim, target, taskIndex := tryMove()
		if taskIndex < 0 {
			break
		}
		// update the task size priority queue
		target.Load++
		victim.Load--
		// Removing slot zero leaves the next unexamined task at taskIndex,
		// while all previously rejected tasks remain before the cursor.
		victim.Tasks[taskIndex] = victim.Tasks[0]
		clear(victim.Tasks[:1])
		victim.Tasks = victim.Tasks[1:]
		movedSize++
		if movedSize >= batchSize || movedSize >= totalMoveSize {
			break
		}

		minPriorityQueue.AddOrUpdate(target)
		maxPriorityQueue.AddOrUpdate(victim)
	}

	log.Info("scheduler: balance done",
		// zap.String("id", id),
		zap.Int("movedSize", movedSize),
		zap.Int("victims", totalMoveSize))
	return movedSize
}
