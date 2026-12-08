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
	"testing"

	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/scheduler/resource"
	"github.com/stretchr/testify/require"
)

func TestResourceLoadMoveProjection(t *testing.T) {
	loads := map[node.ID]resource.Load{
		"source": {resource.Sink: 300, resource.EventStoreWrite: 100, resource.EventStoreRead: 200},
		"target": {resource.Sink: 0, resource.EventStoreWrite: 100, resource.EventStoreRead: 200},
	}
	nodes := map[node.ID]*node.Info{"source": {ID: "source"}, "target": {ID: "target"}}
	v := newResourceLoadView(loads, loads, nodes)
	require.True(t, v.sinkOverloaded("source"))
	require.True(t, v.canMove("source", "target", 100))
	v.project("source", "target", 100)
	require.Equal(t, resource.Load{resource.Sink: 300, resource.EventStoreWrite: 100, resource.EventStoreRead: 200}, loads["source"], "projection is private to this maintainer")
	require.Equal(t, resource.Load{resource.Sink: 200, resource.EventStoreWrite: 100, resource.EventStoreRead: 200}, v.loads["source"], "shared or remote EventStore work must not be subtracted")
	require.False(t, v.canMove("source", "target", 100), "another hot move would not improve balance")

	// Count balancing must apply the same target guards even to idle tables.
	v.loads["target"][resource.EventStoreRead] = 1000
	require.False(t, v.canMove("source", "target", 0))
}

func TestResourceLoadProjectsLatestWindow(t *testing.T) {
	nodes := map[node.ID]*node.Info{"source": {ID: "source"}, "target": {ID: "target"}}
	smoothed := map[node.ID]resource.Load{"source": {resource.Sink: 100}, "target": {resource.Sink: 0}}
	latest := map[node.ID]resource.Load{"source": {resource.Sink: 40}, "target": {resource.Sink: 0}}
	v := newResourceLoadView(smoothed, latest, nodes)
	require.True(t, v.canMove("source", "target", 20))
	v.project("source", "target", 20)
	require.Equal(t, float64(20), v.latest["source"][resource.Sink])
	require.Equal(t, float64(20), v.latest["target"][resource.Sink])
	require.Equal(t, float64(40), latest["source"][resource.Sink], "latest observations are immutable too")
	require.False(t, v.canMove("source", "target", 20), "a second count move would worsen the latest window")
}

func TestResourceLoadRejectsMissingEndpoints(t *testing.T) {
	loads := map[node.ID]resource.Load{"source": {resource.Sink: 300}, "target": {resource.Sink: 0}}
	nodes := map[node.ID]*node.Info{"source": {ID: "source"}, "target": {ID: "target"}}
	v := newResourceLoadView(loads, loads, nodes)
	v.loads["nil"] = nil
	for _, missing := range []node.ID{"missing", "nil"} {
		for _, rate := range []float64{0, 100} {
			require.False(t, v.canMove(missing, "target", rate))
			require.False(t, v.canMove("source", missing, rate))
		}
	}
}

func TestResourceLoadIgnoresEventStoreNoise(t *testing.T) {
	for _, kind := range []resource.Type{resource.EventStoreWrite, resource.EventStoreRead, resource.Type(100)} {
		t.Run(kind.String(), func(t *testing.T) {
			for _, rate := range []float64{1e-7, 0.5, 1, 2} {
				loads := map[node.ID]resource.Load{
					"source": {resource.Sink: 0, kind: 0}, "target": {resource.Sink: 0, kind: rate},
				}
				nodes := map[node.ID]*node.Info{"source": {ID: "source"}, "target": {ID: "target"}}
				v := newResourceLoadView(loads, loads, nodes)
				require.Equal(t, rate <= 1, v.canMove("source", "target", 0), "target rate: %g bytes/s", rate)
			}
		})
	}
}

func TestResourceLoadTrafficMoveImprovement(t *testing.T) {
	loads := map[node.ID]resource.Load{"source": {resource.Sink: 100}, "target": {resource.Sink: 0}}
	nodes := map[node.ID]*node.Info{"source": {ID: "source"}, "target": {ID: "target"}}
	v := newResourceLoadView(loads, loads, nodes)
	for _, tc := range []struct {
		rate        float64
		improvement float64
	}{
		{0, 0}, {0.5, 0.01}, {2, 0.04}, {5, 0.1}, {10, 0.2}, {40, 0.8}, {50, 1}, {51, 0}, {89, 0}, {90, 0},
	} {
		improvement, reduction := v.trafficMoveImprovement("source", "target", tc.rate)
		require.InDelta(t, tc.improvement, improvement, 1e-12, "dispatcher rate: %g", tc.rate)
		require.InDelta(t, tc.improvement*100, reduction, 1e-12)
	}
	require.True(t, v.canMove("source", "target", 2), "count moves retain the original pairwise guard")
	require.True(t, v.canMove("source", "target", 0), "idle count moves have zero sink cost")
}

func TestSinkOverloadIgnoresNoise(t *testing.T) {
	nodes := map[node.ID]*node.Info{"source": {ID: "source"}, "target": {ID: "target"}}
	for _, rate := range []float64{0, 1e-7, 0.5, 1, 2} {
		loads := map[node.ID]resource.Load{"source": {resource.Sink: rate}, "target": {resource.Sink: 0}}
		v := newResourceLoadView(loads, loads, nodes)
		require.Equal(t, rate > 1, v.sinkOverloaded("source"), "sink rate: %g bytes/s", rate)
	}
}
