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
	"sync"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/tikv/client-go/v2/tikv"
)

// logicalSubscription represents one Subscribe call: a table key range, its
// caller-assigned subscription ID, and the callbacks that receive its events
// and resolved timestamps. Unsubscribe uses this ID throughout the subscription.
//
// When span splitting is enabled, the initial Region count determines whether
// the range is pulled as one subscribedSpan or as several internal child spans.
// This decision and the child boundaries stay fixed for this subscription.
// A splitSubscription forwards child events to the original callbacks and
// combines their resolved timestamps into progress for the full range.
type logicalSubscription struct {
	// mu protects active and split, and serializes activation with cancellation
	// so a canceled subscription cannot register new spans or event paths.
	mu sync.Mutex
	// span holds the original range, ID, callbacks, and cancellation flag. It
	// handles Region events directly only when the subscription is not split.
	span *subscribedSpan
	// active is true once the original span or all child spans are registered
	// with spanRegistry and the event sink, ready to receive Region events.
	active bool
	// split is set during activation if the original range is divided into children.
	split *splitSubscription
}

// planSpans selects the key ranges to pull and returns the observed Region count.
// It only reads Region metadata; the client registers and schedules the selected
// ranges separately. Disabled splitting returns the original range and a zero
// count without loading metadata. Cancellation returns no ranges.
func (s *logicalSubscription) planSpans(
	ctx context.Context,
	regionCache *tikv.RegionCache,
	splitConfig config.PullerSplitConfig,
) ([]heartbeatpb.TableSpan, int, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if s.span.stopped.Load() {
		return nil, 0, nil
	}
	if !splitConfig.EnableSpanSplit {
		return []heartbeatpb.TableSpan{s.span.span}, 0, nil
	}
	plan := spanSplitPlan{
		originalSpan: s.span.span,
		config:       splitConfig,
		startKey:     s.span.span.StartKey,
	}
	if err := forEachRegion(ctx, regionCache, s.span, plan.addRegion); err != nil {
		return nil, 0, err
	}
	if s.span.stopped.Load() {
		return nil, 0, nil
	}
	return plan.finish(), plan.regionCount, nil
}
