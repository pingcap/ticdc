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
	"math"

	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
)

const (
	resourceOverloadRatio    = 1.2
	resourceBalanceExitRatio = 1.05
	resourceRateNoiseFloor   = 1 // bytes/s
)

// resourceLoadView owns this round's projections. Moving a dispatcher relocates
// its sink work. EventStore subscriptions can be shared or remote, so their
// traffic screens destinations without assuming any immediate relief.
type resourceLoadView struct {
	loads   map[node.ID]resource.Load
	latest  map[node.ID]resource.Load
	average resource.Load
}

func newResourceLoadView(loads, latest map[node.ID]resource.Load, nodes map[node.ID]*node.Info) *resourceLoadView {
	if latest == nil {
		latest = loads
	}
	v := &resourceLoadView{loads: make(map[node.ID]resource.Load, len(nodes)), latest: make(map[node.ID]resource.Load, len(nodes)), average: make(resource.Load)}
	for id := range nodes {
		v.loads[id] = maps.Clone(loads[id])
		v.latest[id] = maps.Clone(latest[id])
		for kind, rate := range loads[id] {
			v.average[kind] += rate / float64(len(nodes))
		}
	}
	return v
}

func (v *resourceLoadView) sinkOverloaded(id node.ID) bool {
	rate := v.loads[id][resource.Sink]
	return rate > resourceRateNoiseFloor && rate > v.average[resource.Sink]*resourceOverloadRatio
}

func (v *resourceLoadView) sinkUnderloaded(id node.ID) bool {
	return v.loads[id][resource.Sink] < v.average[resource.Sink]
}

func (v *resourceLoadView) canMove(source, target node.ID, sinkRate float64) bool {
	sourceLoad, targetLoad := v.loads[source], v.loads[target]
	sourceLatest, targetLatest := v.latest[source], v.latest[target]
	// Membership can change before replicas on a departed source are removed.
	// Reject missing endpoints before operator admission and projection.
	if sourceLoad == nil || targetLoad == nil || sourceLatest == nil || targetLatest == nil {
		return false
	}
	// Keep an indivisible dominant dispatcher stable. Moving the remaining work
	// can relieve this node without transferring its main bottleneck. Use both
	// views so a short flush spike cannot make a dominant table look small.
	if sinkRate > min(sourceLoad[resource.Sink], sourceLatest[resource.Sink])/2 {
		return false
	}
	if sinkRate > 0 && !improvesNodeLoad(sourceLoad[resource.Sink], targetLoad[resource.Sink], sinkRate) {
		return false
	}
	// An old hotspot can outlive the burst in EWMA. The latest node window
	// must also improve, rather than moving today's work toward a busier node.
	if sinkRate > 0 && !improvesNodeLoad(sourceLatest[resource.Sink], targetLatest[resource.Sink], sinkRate) {
		return false
	}
	for kind, average := range v.average {
		if kind == resource.Sink {
			continue
		}
		// A sink-idle node can still be busy serving EventStore reads/writes
		// for other captures. Do not choose it when this would move work toward
		// a node with greater, already overloaded pressure on another resource.
		// EWMA decay can retain a positive fraction of a byte indefinitely.
		if targetLoad[kind] > resourceRateNoiseFloor &&
			targetLoad[kind] > average*resourceOverloadRatio && targetLoad[kind] > sourceLoad[kind] {
			return false
		}
	}
	return true
}

func (v *resourceLoadView) trafficMoveImprovement(source, target node.ID, sinkRate float64) (float64, float64) {
	if !v.canMove(source, target, sinkRate) {
		return 0, 0
	}
	gap := v.loads[source][resource.Sink] - v.loads[target][resource.Sink]
	if gap <= 0 {
		return 0, 0
	}
	reduction := gap - math.Abs(gap-2*sinkRate)
	return reduction / gap, reduction
}

func (v *resourceLoadView) project(source, target node.ID, sinkRate float64) {
	v.loads[source][resource.Sink] = max(0, v.loads[source][resource.Sink]-sinkRate)
	v.loads[target][resource.Sink] += sinkRate
	v.latest[source][resource.Sink] = max(0, v.latest[source][resource.Sink]-sinkRate)
	v.latest[target][resource.Sink] += sinkRate
}

// improvesNodeLoad requires a meaningful reduction in the pair's imbalance.
// A single indivisible hot table must not bounce between otherwise idle nodes.
func improvesNodeLoad(source, target, rate float64) bool {
	return rate > 0 && rate < (source-target)*0.9
}
