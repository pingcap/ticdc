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

package logpuller

import (
	"context"
	"testing"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/stretchr/testify/require"
)

func TestRegionDiscovery(t *testing.T) {
	cache := newThreeRegionCache(t)

	for _, test := range []struct {
		name           string
		start, end     string
		stopAfterFirst bool
		expected       []uint64
	}{
		{name: "fullRange", start: "a", end: "z", expected: []uint64{11, 12, 13}},
		// The requested range lies within Region 12. Discovery must not visit
		// Regions 11 and 13 just because they also belong to the subscription.
		{name: "retrySubrange", start: "n", end: "s", expected: []uint64{12}},
		{name: "stoppedDuringVisit", start: "a", end: "z", stopAfterFirst: true, expected: []uint64{11}},
	} {
		t.Run(test.name, func(t *testing.T) {
			sub := &subscribedSpan{
				subID: 1,
				span:  heartbeatpb.TableSpan{TableID: 1, StartKey: []byte("a"), EndKey: []byte("z")},
			}
			span := heartbeatpb.TableSpan{TableID: 1, StartKey: []byte(test.start), EndKey: []byte(test.end)}
			var visited []uint64
			err := forEachRegionInRange(context.Background(), cache, span, sub, func(region *metapb.Region) {
				visited = append(visited, region.Id)
				if test.stopAfterFirst {
					sub.stopped.Store(true)
				}
			})
			require.NoError(t, err)
			require.Equal(t, test.expected, visited)
		})
	}
}
