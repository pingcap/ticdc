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
// See the License for the specific language governing permissions and
// limitations under the License.

package progress

import (
	"fmt"
	"sync"
	"time"

	"github.com/pingcap/log"
	"go.uber.org/zap"
)

const (
	defaultThreshold    = 30 * time.Second
	defaultWarnInterval = 30 * time.Second
)

// Config describes one progress chain.
type Config struct {
	// Chain identifies the chain in logs and metrics, e.g. dispatcher_register.
	Chain string
	// Threshold is how long an item may stay unfinished before it becomes overdue.
	Threshold time.Duration
	// WarnInterval limits repeated WARN logs for an unchanged overdue state.
	WarnInterval time.Duration
}

type changefeedKey struct {
	keyspace   string
	changefeed string
}

type item struct {
	id         string
	keyspace   string
	changefeed string
	stage      string
	stageStart time.Time
	start      time.Time
	updated    time.Time
	fields     []zap.Field
	timedOut   bool
}

type warnState struct {
	signature string
	lastWarn  time.Time
}

// Tracker tracks unfinished items in one chain and emits aggregated, rate-limited
// warnings plus Prometheus metrics.
type Tracker struct {
	mu           sync.Mutex
	chain        string
	threshold    time.Duration
	warnInterval time.Duration
	items        map[string]*item
	warns        map[changefeedKey]warnState
	known        map[changefeedKey]struct{}
}

// NewTracker creates a progress tracker. Non-positive thresholds and intervals
// use the defaults (30s).
func NewTracker(cfg Config) *Tracker {
	threshold := cfg.Threshold
	if threshold <= 0 {
		threshold = defaultThreshold
	}
	warnInterval := cfg.WarnInterval
	if warnInterval <= 0 {
		warnInterval = defaultWarnInterval
	}
	return &Tracker{
		chain:        cfg.Chain,
		threshold:    threshold,
		warnInterval: warnInterval,
		items:        make(map[string]*item),
		warns:        make(map[changefeedKey]warnState),
		known:        make(map[changefeedKey]struct{}),
	}
}

// Start records a new unfinished item in its initial stage.
func (t *Tracker) Start(id, keyspace, changefeed, stage string, fields ...zap.Field) {
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.known[changefeedKey{keyspace, changefeed}] = struct{}{}
	t.items[id] = &item{
		id:         id,
		keyspace:   keyspace,
		changefeed: changefeed,
		stage:      stage,
		stageStart: now,
		start:      now,
		updated:    now,
		fields:     cloneFields(fields),
	}
}

// Stage advances an existing item to a new stage and merges its diagnostic fields.
func (t *Tracker) Stage(id, stage string, fields ...zap.Field) {
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	it, ok := t.items[id]
	if !ok {
		return
	}
	if it.stage != stage {
		observeStage(it, t.chain, now)
		it.stage = stage
		it.stageStart = now
	}
	it.updated = now
	it.fields = mergeFields(it.fields, fields)
}

// Finish removes a finished item. If the item had exceeded its threshold, one
// completion summary is logged.
func (t *Tracker) Finish(id, result string, fields ...zap.Field) {
	t.finish(id, result, fields...)
}

// Fail records a failure reason for an item and removes it.
func (t *Tracker) Fail(id, reason string, fields ...zap.Field) {
	if t.finish(id, "failed: "+reason, fields...) {
		failedCount.WithLabelValues(t.chain, reason).Inc()
	}
}

// Skip records a skip reason for an item and removes it.
func (t *Tracker) Skip(id, reason string, fields ...zap.Field) {
	if t.finish(id, "skipped: "+reason, fields...) {
		skippedCount.WithLabelValues(t.chain, reason).Inc()
	}
}

// RecordFailure records a failure that has no active item.
func (t *Tracker) RecordFailure(reason string) {
	failedCount.WithLabelValues(t.chain, reason).Inc()
}

// RecordSkip records a skip that has no active item.
func (t *Tracker) RecordSkip(reason string) {
	skippedCount.WithLabelValues(t.chain, reason).Inc()
}

// Clear removes all active items, e.g. when their owning component closes.
func (t *Tracker) Clear(reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.items) == 0 {
		return
	}
	affected := make(map[changefeedKey]struct{})
	for id, it := range t.items {
		affected[changefeedKey{it.keyspace, it.changefeed}] = struct{}{}
		delete(t.items, id)
	}
	for key := range affected {
		updateGauges(key.keyspace, key.changefeed, t.chain, 0, 0)
	}
	for key := range t.warns {
		if _, ok := affected[key]; ok {
			delete(t.warns, key)
		}
	}
}

func (t *Tracker) finish(id, result string, fields ...zap.Field) bool {
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	it, ok := t.items[id]
	if !ok {
		return false
	}
	delete(t.items, id)
	observeStage(it, t.chain, now)
	elapsed := now.Sub(it.start)
	if it.timedOut || elapsed >= t.threshold {
		logFields := []zap.Field{
			zap.String("chain", t.chain),
			zap.String("keyspace", it.keyspace),
			zap.String("changefeed", it.changefeed),
			zap.String("itemID", it.id),
			zap.String("stage", it.stage),
			zap.Duration("elapsed", elapsed),
			zap.String("result", result),
		}
		logFields = appendUniqueFields(logFields, it.fields)
		logFields = appendUniqueFields(logFields, fields)
		log.Info("unfinished progress item completed", logFields...)
	}
	return true
}

// Check scans unfinished items, updates gauges, and emits rate-limited WARN logs
// for overdue items grouped by changefeed.
func (t *Tracker) Check(now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()

	type group struct {
		items   []*item
		overdue []*item
	}
	groups := make(map[changefeedKey]*group)
	for _, it := range t.items {
		key := changefeedKey{it.keyspace, it.changefeed}
		g := groups[key]
		if g == nil {
			g = &group{}
			groups[key] = g
		}
		g.items = append(g.items, it)
		if now.Sub(it.start) >= t.threshold {
			it.timedOut = true
			g.overdue = append(g.overdue, it)
		}
	}

	for key := range t.known {
		if _, ok := groups[key]; !ok {
			updateGauges(key.keyspace, key.changefeed, t.chain, 0, 0)
		}
	}
	for key, g := range groups {
		var oldest *item
		for _, it := range g.items {
			if oldest == nil || it.start.Before(oldest.start) {
				oldest = it
			}
		}
		if oldest != nil {
			updateGauges(key.keyspace, key.changefeed, t.chain, len(g.items), now.Sub(oldest.start).Seconds())
		}
		if len(g.overdue) == 0 {
			delete(t.warns, key)
			continue
		}
		warnOldest := g.overdue[0]
		for _, it := range g.overdue[1:] {
			if it.start.Before(warnOldest.start) {
				warnOldest = it
			}
		}
		signature := fmt.Sprintf("%d|%s|%s", len(g.overdue), warnOldest.id, warnOldest.stage)
		state, exists := t.warns[key]
		if exists && state.signature == signature && now.Sub(state.lastWarn) < t.warnInterval {
			continue
		}
		fields := []zap.Field{
			zap.String("chain", t.chain),
			zap.String("keyspace", key.keyspace),
			zap.String("changefeed", key.changefeed),
			zap.Int("count", len(g.overdue)),
			zap.String("oldestItemID", warnOldest.id),
			zap.String("stage", warnOldest.stage),
			zap.Duration("elapsed", now.Sub(warnOldest.start)),
			zap.Duration("stageElapsed", now.Sub(warnOldest.stageStart)),
			zap.Time("lastUpdated", warnOldest.updated),
		}
		fields = appendUniqueFields(fields, warnOldest.fields)
		log.Warn("unfinished progress items detected", fields...)
		t.warns[key] = warnState{signature: signature, lastWarn: now}
	}

	for key := range t.warns {
		if _, ok := groups[key]; !ok {
			delete(t.warns, key)
		}
	}
}

func observeStage(it *item, chain string, now time.Time) {
	if it.stage == "" {
		return
	}
	stageDuration.WithLabelValues(it.keyspace, it.changefeed, chain, it.stage).
		Observe(now.Sub(it.stageStart).Seconds())
}

func updateGauges(keyspace, changefeed, chain string, count int, oldestSeconds float64) {
	unfinishedCount.WithLabelValues(keyspace, changefeed, chain).Set(float64(count))
	unfinishedOldest.WithLabelValues(keyspace, changefeed, chain).Set(oldestSeconds)
}

func cloneFields(fields []zap.Field) []zap.Field {
	if len(fields) == 0 {
		return nil
	}
	out := make([]zap.Field, len(fields))
	copy(out, fields)
	return out
}

func mergeFields(dst []zap.Field, extra []zap.Field) []zap.Field {
	for _, f := range extra {
		replaced := false
		for i := range dst {
			if dst[i].Key == f.Key {
				dst[i] = f
				replaced = true
				break
			}
		}
		if !replaced {
			dst = append(dst, f)
		}
	}
	return dst
}

func appendUniqueFields(dst []zap.Field, extra []zap.Field) []zap.Field {
	for _, f := range extra {
		exists := false
		for i := range dst {
			if dst[i].Key == f.Key {
				exists = true
				break
			}
		}
		if !exists {
			dst = append(dst, f)
		}
	}
	return dst
}
