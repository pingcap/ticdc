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

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"go.uber.org/zap"
)

// logicalSubscription owns one public ID throughout planning, activation and drain.
// Planning selects either the original span or a fixed set of internal spans;
// cancellation always uses this same owner.
type logicalSubscription struct {
	mu     sync.Mutex
	span   *subscribedSpan
	active bool
	split  *splitSubscription
}

func (s *logicalSubscription) run(ctx context.Context, client *subscriptionClient) error {
	plan := spanSplitPlan{
		span:     s.span.span,
		config:   client.splitConfig,
		startKey: s.span.span.StartKey,
	}
	if err := client.forEachRegion(ctx, s.span.span, s.span, plan.addRegion); err != nil {
		return err
	}
	spans := s.activate(client, plan.finish())
	if len(spans) > 1 {
		log.Info("split upstream subscription into internal spans",
			zap.Uint64("subscriptionID", uint64(s.span.subID)),
			zap.Int64("tableID", s.span.span.TableID),
			zap.Int("regionCount", plan.regionCount),
			zap.Int("spanCount", len(spans)))
	}
	for _, span := range spans {
		if err := client.divideSpanAndScheduleRegionRequests(ctx, rangeTask{
			span:           span.span,
			subscribedSpan: span,
			filterLoop:     span.filterLoop,
			priority:       span.baseScanPriority,
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *logicalSubscription) activate(client *subscriptionClient, spans []heartbeatpb.TableSpan) []*subscribedSpan {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.span.stopped.Load() {
		return nil
	}
	var subscriptions []*subscribedSpan
	if len(spans) == 1 {
		client.spanRegistry.Add(s.span)
		client.eventSink.AddPath(s.span)
		subscriptions = []*subscribedSpan{s.span}
	} else {
		s.split = newSplitSubscription(client, s.span)
		subscriptions = s.split.prepare(spans)
	}
	s.active = true
	return subscriptions
}

func (s *logicalSubscription) stop(client *subscriptionClient) {
	s.mu.Lock()
	if !s.active {
		s.span.stopped.Store(true)
		client.logicalSubscriptions.CompareAndDelete(s.span.subID, s)
		s.mu.Unlock()
		return
	}
	split := s.split
	s.mu.Unlock()
	if split != nil {
		split.stop()
	} else {
		client.setTableStopped(s.span)
	}
}
