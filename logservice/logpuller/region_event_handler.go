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

package logpuller

import (
	"time"
	"unsafe"

	"github.com/pingcap/kvproto/pkg/cdcpb"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/utils/dynstream"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
)

var (
	metricsEventCount = metrics.PullerEventCounter.WithLabelValues("event")

	metricRegionEventHandleDurationEntries  = metrics.SubscriptionClientRegionEventHandleDuration.WithLabelValues("entries")
	metricRegionEventHandleDurationResolved = metrics.SubscriptionClientRegionEventHandleDuration.WithLabelValues("resolved")
	metricRegionEventHandleDurationMixed    = metrics.SubscriptionClientRegionEventHandleDuration.WithLabelValues("mixed")
	metricRegionEventHandleDurationError    = metrics.SubscriptionClientRegionEventHandleDuration.WithLabelValues("error")

	metricConsumeKVEventsCallbackDurationClearCache        = metrics.SubscriptionClientConsumeKVEventsCallbackDuration.WithLabelValues("clearCache")
	metricConsumeKVEventsCallbackDurationAdvanceResolvedTs = metrics.SubscriptionClientConsumeKVEventsCallbackDuration.WithLabelValues("advanceResolvedTs")
	metricConsumeKVEventsCallbackDurationWakeSubscription  = metrics.SubscriptionClientConsumeKVEventsCallbackDuration.WithLabelValues("wakeSubscription")
)

const (
	DataGroupEntriesOrResolvedTs = 1
	DataGroupError               = 2
)

type regionEvent struct {
	// `states` is always non-empty.
	// Entry events: `states` has exactly one element and `entries` is set.
	// Region-error/stale notifications: `states` has exactly one element.
	// Resolved-ts events: `resolvedTs` is set and `states` contains all related regions.
	states []*regionFeedState

	entries    *cdcpb.Event_Entries_
	resolvedTs uint64
	// memoryBytes is released when this event is dropped or when the derived KV
	// events no longer need to be retained by the log puller.
	memoryBytes uint64
}

func (event *regionEvent) needsMemoryAccounting() bool {
	return event.entries != nil
}

func (event *regionEvent) getSize() int {
	if event == nil {
		return 0
	}
	size := int(unsafe.Sizeof(*event))
	if event.entries != nil {
		size += int(unsafe.Sizeof(*event.entries))
		size += int(unsafe.Sizeof(*event.entries.Entries))
		for _, row := range event.entries.Entries.GetEntries() {
			size += int(unsafe.Sizeof(*row))
			size += len(row.Key)
			size += len(row.Value)
			size += len(row.OldValue)
		}
	}
	if len(event.states) > 0 {
		size += len(event.states) * int(unsafe.Sizeof((*regionFeedState)(nil)))
	}
	return size
}

func (event regionEvent) mustFirstState() *regionFeedState {
	if len(event.states) == 0 || event.states[0] == nil {
		log.Panic("region event has empty states", zap.Int("stateCount", len(event.states)))
	}
	return event.states[0]
}

type regionEventHandler struct {
	eventSink      *regionEventSink
	failureHandler *regionFailureHandler
}

func (h *regionEventHandler) Path(event regionEvent) SubscriptionID {
	return SubscriptionID(event.mustFirstState().requestID)
}

func (h *regionEventHandler) Handle(span *subscribedSpan, events ...regionEvent) bool {
	startTime := time.Now()
	hasEntries := false
	hasResolved := false
	hasError := false
	defer func() {
		observer := metricRegionEventHandleDurationError
		switch {
		case hasEntries && hasResolved:
			observer = metricRegionEventHandleDurationMixed
		case hasEntries:
			observer = metricRegionEventHandleDurationEntries
		case hasResolved:
			observer = metricRegionEventHandleDurationResolved
		case hasError:
			observer = metricRegionEventHandleDurationError
		}
		observer.Observe(time.Since(startTime).Seconds())
	}()

	if len(span.kvEventsCache) != 0 {
		log.Panic("kvEventsCache is not empty",
			zap.Int("kvEventsCacheLen", len(span.kvEventsCache)),
			zap.Uint64("subscriptionID", uint64(span.subID)))
	}

	newResolvedTs := uint64(0)
	memoryBytes := uint64(0)
	for _, event := range events {
		memoryBytes += event.memoryBytes
		if len(event.states) == 1 && event.states[0].isStale() {
			hasError = true
			h.handleRegionError(event.states[0])
			continue
		}
		if event.entries != nil {
			hasEntries = true
			handleEventEntries(span, event.mustFirstState(), event.entries)
		} else if event.resolvedTs != 0 {
			hasResolved = true
			for _, state := range event.states {
				resolvedTs := handleResolvedTs(span, state, event.resolvedTs)
				if resolvedTs > newResolvedTs {
					newResolvedTs = resolvedTs
				}
			}
		} else {
			log.Panic("should not reach", zap.Uint64("subscriptionID", uint64(span.subID)))
		}
	}
	tryAdvanceResolvedTs := func() {
		if newResolvedTs != 0 {
			span.advanceResolvedTs(newResolvedTs)
		}
	}
	releaseMemoryQuota := func() {
		h.eventSink.memoryQuota.ReleaseEvent(memoryBytes)
	}
	if len(span.kvEventsCache) > 0 {
		metricsEventCount.Add(float64(len(span.kvEventsCache)))
		await := span.consumeKVEvents(span.kvEventsCache, func() {
			defer releaseMemoryQuota()
			start := time.Now()
			span.clearKVEventsCache()
			metricConsumeKVEventsCallbackDurationClearCache.Observe(time.Since(start).Seconds())

			start = time.Now()
			tryAdvanceResolvedTs()
			metricConsumeKVEventsCallbackDurationAdvanceResolvedTs.Observe(time.Since(start).Seconds())

			start = time.Now()
			h.eventSink.Wake(span.subID)
			metricConsumeKVEventsCallbackDurationWakeSubscription.Observe(time.Since(start).Seconds())
		})
		// if not await, the wake callback will not be called, we need clear the cache manually.
		if !await {
			span.clearKVEventsCache()
			tryAdvanceResolvedTs()
			releaseMemoryQuota()
		}
		return await
	} else {
		tryAdvanceResolvedTs()
		releaseMemoryQuota()
	}
	return false
}

func (h *regionEventHandler) GetSize(event regionEvent) int {
	return event.getSize()
}

func (h *regionEventHandler) GetArea(_ SubscriptionID, _ *subscribedSpan) int {
	return 0
}

func (h *regionEventHandler) GetMetricLabel(_ *subscribedSpan) string {
	return "log-puller"
}

func (h *regionEventHandler) GetTimestamp(event regionEvent) dynstream.Timestamp {
	if event.entries != nil && event.entries.Entries != nil {
		state := event.mustFirstState()
		for _, entry := range event.entries.Entries.GetEntries() {
			switch entry.Type {
			case cdcpb.Event_INITIALIZED:
				return dynstream.Timestamp(state.region.resolvedTs())
			case cdcpb.Event_COMMITTED,
				cdcpb.Event_PREWRITE,
				cdcpb.Event_COMMIT,
				cdcpb.Event_ROLLBACK:
				return dynstream.Timestamp(entry.CommitTs)
			default:
				// ignore other event types
			}
		}
		return 0
	} else {
		return dynstream.Timestamp(event.resolvedTs)
	}
}
func (h *regionEventHandler) IsPaused(_ regionEvent) bool { return false }

func (h *regionEventHandler) GetType(event regionEvent) dynstream.EventType {
	if event.entries != nil || event.resolvedTs != 0 {
		// Note: resolved ts may be from different regions, so they are not periodic signal
		return dynstream.EventType{DataGroup: DataGroupEntriesOrResolvedTs, Property: dynstream.BatchableData}
	}
	if len(event.states) == 1 && event.mustFirstState().isStale() {
		return dynstream.EventType{DataGroup: DataGroupError, Property: dynstream.BatchableData}
	}
	state := event.mustFirstState()
	log.Panic("unknown event type",
		zap.Uint64("regionID", state.getRegionID()),
		zap.Uint64("requestID", state.requestID),
		zap.Uint64("workerID", state.worker.workerID))
	return dynstream.DefaultEventType
}

func (h *regionEventHandler) OnDrop(event regionEvent) interface{} {
	h.eventSink.memoryQuota.ReleaseEvent(event.memoryBytes)
	// TODO: Distinguish between drop events caused by "path not found" errors and memory control.
	if len(event.states) == 0 || event.states[0] == nil {
		log.Error("drop invalid region event",
			zap.Bool("hasEntries", event.entries != nil),
			zap.Uint64("resolvedTs", event.resolvedTs),
			zap.Int("states", len(event.states)),
			zap.Uint64("memoryBytes", event.memoryBytes))
		return nil
	}

	state := event.states[0]
	span := state.region.subscribedSpan
	// Removing a subscription drops any events that are still queued in
	// dynstream. These drops are expected and can be numerous for a busy span.
	if span != nil && span.stopped.Load() {
		return nil
	}
	fields := []zap.Field{
		zap.Bool("hasEntries", event.entries != nil),
		zap.Uint64("resolvedTs", event.resolvedTs),
		zap.Int("states", len(event.states)),
		zap.Uint64("regionID", state.getRegionID()),
		zap.Uint64("subscriptionID", state.requestID),
		zap.Bool("stateIsStale", state.isStale()),
		zap.Uint64("workerID", state.worker.workerID),
	}
	log.Warn("drop region event", fields...)
	return nil
}

func (h *regionEventHandler) handleRegionError(state *regionFeedState) {
	stepsToRemoved := state.markRemoved()
	err := state.takeError()
	worker := state.worker
	if err != nil {
		log.Debug("region event handler get a region error",
			zap.Uint64("workerID", worker.workerID),
			zap.Uint64("subscriptionID", uint64(state.region.subscribedSpan.subID)),
			zap.Uint64("regionID", state.region.verID.GetID()),
			zap.Bool("reschedule", stepsToRemoved),
			zap.Error(err))
	}
	if stepsToRemoved {
		worker.tracker.RemoveIf(SubscriptionID(state.requestID), state.getRegionID(), state)
		h.failureHandler.Report(newRegionErrorInfo(state.getRegionInfo(), err))
	}
}

func handleEventEntries(span *subscribedSpan, state *regionFeedState, entries *cdcpb.Event_Entries_) {
	regionID, _, _ := state.getRegionMeta()
	assembleRowEvent := func(regionID uint64, entry *cdcpb.Event_Row) common.RawKVEntry {
		var opType common.OpType
		switch entry.GetOpType() {
		case cdcpb.Event_Row_DELETE:
			opType = common.OpTypeDelete
		case cdcpb.Event_Row_PUT:
			opType = common.OpTypePut
		default:
			log.Panic("meet unknown op type",
				zap.Uint64("regionID", regionID), zap.String("opType", entry.GetOpType().String()))
		}
		return common.RawKVEntry{
			OpType:   opType,
			Key:      entry.Key,
			Value:    entry.GetValue(),
			StartTs:  entry.StartTs,
			CRTs:     entry.CommitTs,
			RegionID: regionID,
			OldValue: entry.GetOldValue(),
		}
	}

	for _, entry := range entries.Entries.GetEntries() {
		switch entry.Type {
		case cdcpb.Event_INITIALIZED:
			span.markRegionInitialized(state)
			log.Debug("region is initialized",
				zap.Int64("tableID", span.span.TableID),
				zap.Uint64("regionID", regionID),
				zap.Uint64("requestID", state.requestID))
			for _, cachedEvent := range state.matcher.matchCachedRow(true) {
				if cachedEvent.CommitTs <= span.startTs {
					continue
				}
				span.kvEventsCache = append(span.kvEventsCache, assembleRowEvent(regionID, cachedEvent))
			}
			state.matcher.matchCachedRollbackRow(true)
		case cdcpb.Event_COMMITTED:
			if entry.CommitTs <= span.startTs {
				continue
			}
			resolvedTs := state.getLastResolvedTs()
			if entry.CommitTs <= resolvedTs {
				log.Panic("commit ts must be greater than resolved ts",
					zap.Int64("tableID", span.span.TableID),
					zap.Uint64("regionID", regionID),
					zap.Uint64("requestID", state.requestID),
					zap.String("eventType", "COMMITTED"),
					zap.Uint64("commitTs", entry.CommitTs),
					zap.Uint64("resolvedTs", resolvedTs),
					zap.String("key", util.RedactKey(entry.GetKey())))
			}
			span.kvEventsCache = append(span.kvEventsCache, assembleRowEvent(regionID, entry))
		case cdcpb.Event_PREWRITE:
			state.matcher.putPrewriteRow(entry)
		case cdcpb.Event_COMMIT:
			// Match even historical commits to release prewrites. During the
			// initial scan a prewrite may arrive after its commit.
			initialized := state.isInitialized()
			matched := state.matcher.matchRow(entry, initialized)
			if !matched && !initialized {
				state.matcher.cacheCommitRow(entry)
				continue
			}
			if entry.CommitTs <= span.startTs {
				continue
			}
			resolvedTs := state.getLastResolvedTs()
			if !matched {
				// BR can import historical writes without a prewrite even
				// after subscription. They cannot be new transactions in
				// a range TiKV has already resolved for this region.
				if entry.CommitTs <= resolvedTs {
					continue
				}
				log.Fatal("prewrite not match",
					zap.Int64("tableID", span.span.TableID),
					zap.Uint64("regionID", state.getRegionID()),
					zap.Uint64("requestID", state.requestID),
					zap.Uint64("startTs", entry.GetStartTs()),
					zap.Uint64("commitTs", entry.GetCommitTs()),
					zap.String("key", util.RedactKey(entry.GetKey())))
			}

			if entry.CommitTs <= resolvedTs {
				log.Panic("commit ts must be greater than resolved ts",
					zap.Int64("tableID", span.span.TableID),
					zap.Uint64("regionID", regionID),
					zap.Uint64("requestID", state.requestID),
					zap.String("eventType", "COMMIT"),
					zap.Uint64("commitTs", entry.CommitTs),
					zap.Uint64("resolvedTs", resolvedTs),
					zap.String("key", util.RedactKey(entry.GetKey())))
			}
			span.kvEventsCache = append(span.kvEventsCache, assembleRowEvent(regionID, entry))
		case cdcpb.Event_ROLLBACK:
			if !state.isInitialized() {
				state.matcher.cacheRollbackRow(entry)
				continue
			}
			state.matcher.rollbackRow(entry)
		}
	}
}

func handleResolvedTs(span *subscribedSpan, state *regionFeedState, resolvedTs uint64) uint64 {
	if state.isStale() || !state.isInitialized() {
		return 0
	}
	state.matcher.tryCleanUnmatchedValue()
	regionID := state.getRegionID()
	lastResolvedTs := state.getLastResolvedTs()
	if resolvedTs < lastResolvedTs {
		log.Debug("resolved ts falls back in subscription client",
			zap.Uint64("subscriptionID", uint64(state.region.subscribedSpan.subID)),
			zap.Uint64("regionID", regionID),
			zap.Uint64("resolvedTs", resolvedTs),
			zap.Uint64("lastResolvedTs", lastResolvedTs))
		return 0
	}

	state.updateResolvedTs(resolvedTs)

	ts := uint64(0)
	shouldAdvance := false
	// advanceInterval defaults to 100ms; setting it to 0 means resolving the timestamp as soon as possible.
	// Note: If a single span contains an extremely large number of regions (e.g., 500k), advanceInterval = 0 may cause performance issues.
	if span.advanceInterval == 0 {
		span.rangeLock.UpdateLockedRangeStateHeap(state.region.lockedRangeState)
		ts = span.rangeLock.GetHeapMinTs()
		shouldAdvance = true
	} else {
		now := time.Now().UnixMilli()
		lastAdvance := span.lastAdvanceTime.Load()
		if now-lastAdvance >= span.advanceInterval && span.lastAdvanceTime.CompareAndSwap(lastAdvance, now) {
			ts = span.rangeLock.ResolvedTs()
			shouldAdvance = true
		}
	}

	if shouldAdvance {
		lastResolvedTs := span.resolvedTs.Load()
		nextResolvedPhyTs := oracle.ExtractPhysical(ts)
		// Generally, we don't want to send duplicate resolved ts,
		// so we check whether `ts` is larger than `lastResolvedTs` before send it.
		// but when `ts` == `lastResolvedTs` == `span.startTs`,
		// the span may just be initialized and have not receive any resolved ts before,
		// so we also send ts in this case for quick notification to downstream.
		if ts > lastResolvedTs ||
			(span.initialized.Load() && ts == lastResolvedTs && lastResolvedTs == span.startTs) {
			if lastResolvedTs == span.startTs && ts > span.startTs && !span.initialized.Load() {
				log.Warn("should not happen: resolved ts advances before span is initialized",
					zap.Uint64("subscriptionID", uint64(span.subID)),
					zap.Int64("tableID", span.span.TableID),
					zap.Uint64("regionID", regionID),
					zap.Uint64("startTs", span.startTs),
					zap.Uint64("resolvedTs", ts))
			}
			resolvedPhyTs := oracle.ExtractPhysical(lastResolvedTs)
			decreaseLag := float64(nextResolvedPhyTs-resolvedPhyTs) / 1e3
			const largeResolvedTsAdvanceStepInSecs = 30
			if decreaseLag > largeResolvedTsAdvanceStepInSecs {
				log.Warn("resolved ts advance step is too large",
					zap.Uint64("subscriptionID", uint64(span.subID)),
					zap.Int64("tableID", span.span.TableID),
					zap.Uint64("regionID", regionID),
					zap.Uint64("resolvedTs", ts),
					zap.Uint64("lastResolvedTs", lastResolvedTs),
					zap.Float64("resolvedTsAdvanceSeconds", decreaseLag))
			}
			span.recordResolvedTs(ts)
			return ts
		}
	}

	return 0
}
