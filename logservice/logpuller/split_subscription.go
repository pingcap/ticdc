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
	"bytes"
	"sync"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
)

// spanSplitPlan divides one subscription's table key range at Region boundaries.
// It counts Regions in key order and records a boundary after each configured
// RegionCountPerSpan. finish uses these boundaries only if the total Region
// count exceeds RegionThreshold; otherwise it returns the original range.
// The plan retains key boundaries so its memory use grows with the number of
// candidate spans, without retaining metadata for every Region.
type spanSplitPlan struct {
	originalSpan heartbeatpb.TableSpan
	config       config.PullerSplitConfig
	regionCount  int
	startKey     []byte
	spans        []heartbeatpb.TableSpan
}

// addRegion visits the next Region in key order. The last Region may extend
// past the subscription's range, so its boundary is clipped to the range end.
func (p *spanSplitPlan) addRegion(region *metapb.Region) {
	p.regionCount++
	if p.regionCount%p.config.RegionCountPerSpan != 0 {
		return
	}
	endKey := region.EndKey
	if common.EndCompare(endKey, p.originalSpan.EndKey) > 0 {
		endKey = p.originalSpan.EndKey
	}
	p.appendSpan(endKey)
}

func (p *spanSplitPlan) appendSpan(endKey []byte) {
	// Copy keys so the completed plan owns its boundaries independently of the
	// Region metadata returned by the cache.
	span := heartbeatpb.TableSpan{
		TableID:    p.originalSpan.TableID,
		KeyspaceID: p.originalSpan.KeyspaceID,
		StartKey:   bytes.Clone(p.startKey),
		EndKey:     bytes.Clone(endKey),
	}
	p.spans = append(p.spans, span)
	p.startKey = span.EndKey
}

// finish is called after the entire original range has been visited. It makes
// the split decision and includes any trailing group smaller than the target.
func (p *spanSplitPlan) finish() []heartbeatpb.TableSpan {
	if p.regionCount <= p.config.RegionThreshold {
		return []heartbeatpb.TableSpan{p.originalSpan}
	}
	if !bytes.Equal(p.startKey, p.originalSpan.EndKey) {
		p.appendSpan(p.originalSpan.EndKey)
	}
	return p.spans
}

// splitSubscriptionProgress tracks one child span's progress reported by the
// Region event handler. If the consumer processes a batch asynchronously, that
// handler reports its resolved timestamp only after the completion callback.
type splitSubscriptionProgress struct {
	span       *subscribedSpan
	resolvedTs uint64
	// ready records the first progress report, so the parent waits for every
	// child to report before publishing any resolved timestamp to the caller.
	ready bool
}

// splitSubscription combines the internal child spans of one Subscribe call.
// Each child has its own Region range lock, event buffer, and dynstream path
// (the event-processing queue for that span). A child waiting for the consumer's
// completion callback therefore does not block event processing in other children.
//
// All children send events to the original subscription's consumer. The resolved
// timestamp reported to the caller is the minimum of the children's progress,
// so it advances only after every child has consumed all events up to that time.
type splitSubscription struct {
	client *subscriptionClient
	// parent holds the caller's original range, ID, and callbacks. Only the
	// children are registered to receive Region events in the event sink.
	parent *subscribedSpan

	// mu protects children, resolvedTs, and notified. All children are added
	// before any Region request is scheduled and removed as their ranges drain.
	mu       sync.Mutex
	children map[SubscriptionID]*splitSubscriptionProgress
	// resolvedTs is the last minimum reported to the caller. notified records
	// whether the first report has been sent, even if it equals parent.startTs.
	resolvedTs uint64
	notified   bool

	// consumeMu serializes calls to the shared consumer; it is released when
	// the consumer returns, allowing several children to await completion.
	consumeMu sync.Mutex
	// advanceMu serializes progress reports to the caller. It is separate from
	// consumeMu because a consumer may report completion before returning.
	advanceMu sync.Mutex
}

func newSplitSubscription(client *subscriptionClient, parent *subscribedSpan) *splitSubscription {
	return &splitSubscription{
		client:     client,
		parent:     parent,
		children:   make(map[SubscriptionID]*splitSubscriptionProgress),
		resolvedTs: parent.startTs,
	}
}

// prepare creates every child span with a new subscription ID and the parent's
// startTs. Each child gets its own event path and a progress entry. The caller
// schedules Region requests only after all children are registered, ensuring
// that progress for the full range always accounts for every child.
func (g *splitSubscription) prepare(spans []heartbeatpb.TableSpan) []*subscribedSpan {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.parent.stopped.Load() {
		return nil
	}
	children := make([]*subscribedSpan, 0, len(spans))
	for _, span := range spans {
		id := g.client.AllocSubscriptionID()
		child := newSubscribedSpan(
			g.client.ctx, g.client.resolveLockRateLimiter, g.client.resolveLockTaskCh,
			id, span, g.parent.startTs, g.consume,
			func(ts uint64) { g.advance(id, ts) },
			g.parent.advanceInterval, g.parent.filterLoop,
			g.client.upstream.pdClock, g.parent.priorityPolicy.lagThreshold,
		)
		child.baseScanPriority = g.parent.baseScanPriority
		child.splitSubscription = g
		g.children[id] = &splitSubscriptionProgress{span: child, resolvedTs: child.startTs}
		g.client.spanRegistry.Add(child)
		g.client.eventSink.AddPath(child)
		children = append(children, child)
	}
	return children
}

// consume forwards a child's batch to the original consumer. If the consumer
// returns true, that child's event handler waits for wakeCallback before
// reporting progress and resuming its event path. Returning false lets it
// continue immediately. Other children can process events while a callback
// is outstanding.
func (g *splitSubscription) consume(events []common.RawKVEntry, wakeCallback func()) bool {
	g.consumeMu.Lock()
	defer g.consumeMu.Unlock()
	if g.parent.stopped.Load() {
		return false
	}
	return g.parent.consumeKVEvents(events, wakeCallback)
}

// advance records a child's consumed progress and reports the minimum to the
// original subscription's callback once all children have reported at least once.
func (g *splitSubscription) advance(id SubscriptionID, ts uint64) {
	// Hold advanceMu through the callback so concurrent child completions cannot
	// report timestamps out of order. Release mu before calling external code,
	// which may call Unsubscribe and need mu to stop the children.
	g.advanceMu.Lock()
	defer g.advanceMu.Unlock()
	g.mu.Lock()
	child, ok := g.children[id]
	if !ok || g.parent.stopped.Load() {
		g.mu.Unlock()
		return
	}
	child.resolvedTs = max(child.resolvedTs, ts)
	child.ready = true
	minimum := child.resolvedTs
	for _, progress := range g.children {
		if !progress.ready {
			g.mu.Unlock()
			return
		}
		minimum = min(minimum, progress.resolvedTs)
	}
	if g.notified && minimum <= g.resolvedTs {
		g.mu.Unlock()
		return
	}
	g.resolvedTs = minimum
	g.notified = true
	g.mu.Unlock()
	g.parent.recordResolvedTs(minimum)
	g.parent.advanceResolvedTs(minimum)
}

// stop marks the original subscription as canceled before stopping its children,
// so advance ignores subsequent progress reports from consumer completions.
func (g *splitSubscription) stop() {
	g.mu.Lock()
	if !g.parent.stopped.CompareAndSwap(false, true) {
		g.mu.Unlock()
		return
	}
	children := make([]*subscribedSpan, 0, len(g.children))
	for _, child := range g.children {
		children = append(children, child.span)
	}
	g.removeIfDrained()
	g.mu.Unlock()
	// Stopping a child with no locked ranges can call drained immediately.
	// Release mu first because drained takes the same lock.
	for _, child := range children {
		g.client.setTableStopped(child)
	}
}

// drained is called after a stopped child has released all Region ranges and
// its event path has been removed. The original subscription remains registered
// for Unsubscribe until every child reaches this state.
func (g *splitSubscription) drained(id SubscriptionID) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.children, id)
	g.removeIfDrained()
}

// removeIfDrained removes the caller's subscription ID after cancellation and
// the last child's cleanup. The caller must hold mu.
func (g *splitSubscription) removeIfDrained() {
	if g.parent.stopped.Load() && len(g.children) == 0 {
		g.client.removeLogicalSubscription(g.parent)
	}
}
