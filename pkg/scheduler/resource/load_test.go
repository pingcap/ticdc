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

package resource

import (
	"math"
	"testing"
	"time"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/stretchr/testify/require"
)

func TestResourceLoadProtocol(t *testing.T) {
	// Unknown positive resource types remain separate and round-trip so that
	// the view and screening policy do not need a new branch for each metric.
	expected := Load{Sink: 100, EventStoreWrite: 300, EventStoreRead: 500, Type(100): 700}
	latest := Load{Sink: 20, EventStoreWrite: 30, EventStoreRead: 50, Type(100): 70}
	load := expected.ToNodeLoad("node", latest)
	encoded, err := load.Marshal()
	require.NoError(t, err)
	decoded := &heartbeatpb.NodeLoad{}
	require.NoError(t, decoded.Unmarshal(encoded))
	rates, valid := Rates(decoded.Resources)
	require.True(t, valid)
	require.Equal(t, expected, rates)
	current, valid := Rates(decoded.LatestResources)
	require.True(t, valid)
	require.Equal(t, latest, current)

	stats := NewNodeStats()
	now := time.Now()
	stats.Snapshot(now)
	stats.NewCounter(Sink).Recorder().Add(10)
	stats.NewCounter(EventStoreWrite).Recorder().Add(20)
	stats.NewCounter(EventStoreRead).Recorder().Add(30)
	snapshot := stats.Snapshot(now.Add(SampleInterval))
	rates, valid = Rates(snapshot.Resources)
	require.True(t, valid)
	require.Equal(t, Load{Sink: 10, EventStoreWrite: 20, EventStoreRead: 30}, rates)
	idle := stats.Snapshot(now.Add(2 * SampleInterval))
	rates, valid = Rates(idle.Resources)
	require.True(t, valid)
	require.Equal(t, Load{Sink: 0, EventStoreWrite: 0, EventStoreRead: 0}, rates)
}

func TestResourceLoadRejectsInvalidVectors(t *testing.T) {
	for _, resources := range [][]*heartbeatpb.ResourceUsage{
		nil,
		{nil},
		{{Resource: heartbeatpb.ResourceType_RESOURCE_UNKNOWN}},
		{{Resource: Sink}, {Resource: Sink}},
		{{Resource: EventStoreRead}},
	} {
		_, valid := Rates(resources)
		require.False(t, valid)
	}
	for _, rate := range []float64{-1, math.NaN(), math.Inf(1)} {
		_, valid := Rates([]*heartbeatpb.ResourceUsage{{Resource: Sink}, {Resource: EventStoreRead, BytesPerSecond: rate}})
		require.False(t, valid)
	}
}
