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
	"golang.org/x/sync/errgroup"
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

// handleSubscriptions initializes new subscriptions with bounded concurrency.
// Initialization selects and registers their spans before submitting range tasks,
// so the Region scheduling pipeline only receives spans ready to pull events.
func (s *subscriptionClient) handleSubscriptions(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(1024)
	for {
		select {
		case <-ctx.Done():
			if err := g.Wait(); err != nil {
				return err
			}
			return ctx.Err()
		case sub := <-s.subscriptionCh:
			g.Go(func() error { return sub.initialize(ctx, s) })
		}
	}
}

// initialize selects the spans for one Subscribe call and registers their event
// paths. Splitting is decided once from the initial Region count when enabled;
// otherwise the original span is used without a planning pass. It then queues
// ordinary range tasks for Region scheduling, including for internal child spans.
func (s *logicalSubscription) initialize(ctx context.Context, client *subscriptionClient) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	plan := spanSplitPlan{
		originalSpan: s.span.span,
		config:       client.splitConfig,
		startKey:     s.span.span.StartKey,
	}
	spans := []heartbeatpb.TableSpan{s.span.span}
	if client.splitConfig.EnableSpanSplit {
		if err := client.forEachRegion(ctx, s.span.span, s.span, plan.addRegion); err != nil {
			return err
		}
		spans = plan.finish()
	}
	subscriptions := s.activate(client, spans)
	if len(subscriptions) > 1 {
		log.Info("split upstream subscription into internal spans",
			zap.Uint64("subscriptionID", uint64(s.span.subID)),
			zap.Int64("tableID", s.span.span.TableID),
			zap.Int("regionCount", plan.regionCount),
			zap.Int("spanCount", len(subscriptions)))
	}
	for _, span := range subscriptions {
		if err := ctx.Err(); err != nil {
			return err
		}
		client.scheduleRangeRequest(ctx, rangeTask{
			span:           span.span,
			subscribedSpan: span,
			filterLoop:     span.filterLoop,
			priority:       span.baseScanPriority,
		})
	}
	return ctx.Err()
}

// activate registers the spans that will pull Region events. A single span
// keeps the caller's ID; multiple spans each receive a new internal ID while
// the caller's ID continues to identify this logicalSubscription.
// It returns no spans if Unsubscribe has already canceled the subscription.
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

// stop cancels planning or stops every registered span. Before activation there
// are no Region requests to release, so the subscription can be removed at once.
// After activation, cleanup finishes when all registered Region ranges have
// been released (onTableDrained), including those of any internal child spans.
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
