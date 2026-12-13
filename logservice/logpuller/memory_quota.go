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
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tikv/client-go/v2/oracle"
)

const (
	// defaultPauseLowPriorityRatio pauses new low-priority scans when memory
	// pressure reaches 15% of the soft capacity.
	defaultPauseLowPriorityRatio = 0.15

	// defaultResumeLowPriorityRatio resumes low-priority scans after memory
	// pressure falls to 5% of the soft capacity.
	defaultResumeLowPriorityRatio = 0.05

	// defaultPauseAllScansRatio pauses all new scans when memory pressure
	// reaches 300% of the soft capacity.
	defaultPauseAllScansRatio uint64 = 3

	// defaultResumeAllScansRatio resumes high-priority scans after memory
	// pressure falls to 200% of the soft capacity.
	defaultResumeAllScansRatio uint64 = 2

	// defaultHardLimitRatio blocks receiving more events when accounted event
	// memory reaches twice the soft capacity.
	defaultHardLimitRatio = 2.0

	// defaultScanLagUnit is the lag unit used by the logarithmic scan estimate.
	defaultScanLagUnit = 10 * time.Minute

	// defaultScanLagWeight controls how quickly the scan estimate grows with lag.
	defaultScanLagWeight = 0.22

	// defaultMaxScanLagFactor caps one scan estimate at this multiple of the base.
	defaultMaxScanLagFactor = 16
)

type admissionLevel uint8

const (
	admissionNormal admissionLevel = iota
	admissionPauseLowPriority
	admissionPauseAll
)

// eventMemoryNotifier wakes event receivers that are waiting for memory. Each
// notification closes the current ready channel to wake all current waiters,
// then creates a new channel for future waiters.
//
// To avoid missing a notification, a receiver waits in this order:
//
//  1. Register the waiter.
//  2. Read the current ready channel under mu.
//  3. Recheck memory and the span state before blocking on that channel.
//
// If a notification happens just before registration, the final recheck sees
// the released memory or stopped span, so the receiver does not block.
type eventMemoryNotifier struct {
	mu      sync.Mutex
	ready   chan struct{}
	waiters atomic.Int64
}

func newEventMemoryNotifier() *eventMemoryNotifier {
	return &eventMemoryNotifier{ready: make(chan struct{})}
}

func (n *eventMemoryNotifier) wait(
	ctx context.Context,
	span *subscribedSpan,
	tryAcquire func() bool,
) bool {
	n.waiters.Add(1)
	defer n.waiters.Add(-1)
	for {
		n.mu.Lock()
		ready := n.ready
		n.mu.Unlock()

		// This check must stay after waiter registration and loading ready. It
		// closes both windows in which notify could otherwise be lost.
		if tryAcquire() {
			return true
		}
		if span.stopped.Load() {
			return false
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return false
		}
	}
}

func (n *eventMemoryNotifier) notify() {
	// waiters is only a fast-path hint. A waiter that registers after this load
	// rechecks memory and the span state before blocking, so observing a stale
	// zero cannot lose a wakeup. Observing a stale nonzero only causes a harmless
	// extra broadcast.
	if n.waiters.Load() == 0 {
		return
	}
	n.mu.Lock()
	close(n.ready)
	n.ready = make(chan struct{})
	n.mu.Unlock()
}

// memoryQuotaController coordinates memory pressure from two sources:
// retained event memory and admitted initial scans.
//
// Event memory tracks bytes kept alive until downstream finishes consuming
// them. It may exceed the soft capacity temporarily, but the receive path
// blocks once it reaches the hard limit.
//
// Initial scans are charged by estimate instead of measured bytes. Each
// admitted scan uses observed write density when available, with a floor of
// half scanBaseSize. The lag-based estimate caps the prediction and provides
// the initial estimate until scans have completed. Scan admission
// compares max(event used, scan used) with the soft capacity: low-priority
// scans pause at pauseLowPriorityLimit and resume at
// resumeLowPriorityLimit, while high-priority scans continue to make progress
// until pressure reaches pauseAllScansLimit.
type memoryQuotaController struct {
	capacity uint64
	// used tracks event bytes retained until downstream finishes consuming them.
	// Event accounting is on the receive hot path, so acquiring and releasing
	// memory only use atomic operations while usage is below the hard limit.
	used atomic.Uint64

	// eventNotifier owns the wait protocol used after the hard limit is reached.
	eventNotifier *eventMemoryNotifier
	scanWaiters   atomic.Int64

	// scanMu guards scan admission state, table subscription counts and scanReady.
	// Density observations use atomics and do not acquire this lock.
	scanMu sync.Mutex
	// scanUsed tracks the estimated memory of all admitted initial scans.
	scanUsed uint64
	level    admissionLevel
	// scanReady is replaced and closed when a memory transition can make a
	// rejected scan eligible. Workers wait on this channel directly, avoiding a
	// synchronous broadcast to every store and request worker.
	scanReady chan struct{}

	pauseLowPriorityLimit  uint64
	resumeLowPriorityLimit uint64
	pauseAllScansLimit     uint64
	resumeAllScansLimit    uint64
	hardLimit              uint64

	scanEstimate uint64
	// Density values use atomics. scanMu guards tableDensity membership and
	// subscription counts; entries live until the last subscribed span drains.
	scanDensity  scanWriteDensity
	tableDensity map[scanTableKey]*tableScanDensity
}

func newMemoryQuotaController(capacity, scanBaseSize uint64) *memoryQuotaController {
	hardLimit := uint64(math.MaxUint64)
	if capacity <= math.MaxUint64/uint64(defaultHardLimitRatio) {
		hardLimit = capacity * uint64(defaultHardLimitRatio)
	}
	pauseAllScansLimit := uint64(math.MaxUint64)
	if capacity <= math.MaxUint64/defaultPauseAllScansRatio {
		pauseAllScansLimit = capacity * defaultPauseAllScansRatio
	}
	resumeAllScansLimit := uint64(math.MaxUint64)
	if capacity <= math.MaxUint64/defaultResumeAllScansRatio {
		resumeAllScansLimit = capacity * defaultResumeAllScansRatio
	}
	c := &memoryQuotaController{
		capacity:               capacity,
		level:                  admissionNormal,
		pauseLowPriorityLimit:  uint64(math.Ceil(float64(capacity) * defaultPauseLowPriorityRatio)),
		resumeLowPriorityLimit: uint64(float64(capacity) * defaultResumeLowPriorityRatio),
		pauseAllScansLimit:     pauseAllScansLimit,
		resumeAllScansLimit:    resumeAllScansLimit,
		hardLimit:              hardLimit,
		scanEstimate:           scanBaseSize,
		eventNotifier:          newEventMemoryNotifier(),
		scanReady:              make(chan struct{}),
		tableDensity:           make(map[scanTableKey]*tableScanDensity),
	}
	return c
}

// WakeAll wakes quota waiters so they can observe cancellation or a stopped span.
func (c *memoryQuotaController) WakeAll() {
	c.eventNotifier.notify()
	c.NotifyScanAdmission()
}

// AcquireScan admits one region scan and returns its memory estimate.
func (c *memoryQuotaController) AcquireScan(
	region regionInfo,
	currentTs uint64,
) (bytes uint64, retry <-chan struct{}, admitted bool) {
	span := region.subscribedSpan
	if span.stopped.Load() {
		// Let stale tasks reach the worker's stopped-subscription cleanup path
		// without consuming scan quota.
		return 0, nil, true
	}

	c.scanMu.Lock()
	defer c.scanMu.Unlock()
	c.refreshLevelLocked()
	lowPriority := isLowPriorityScan(region, currentTs)
	// Admission is based on the pressure before accounting this scan. This lets
	// one scan make progress even when its estimate alone exceeds the threshold.
	if c.level == admissionPauseAll ||
		(lowPriority && c.level == admissionPauseLowPriority) {
		return 0, c.scanReady, false
	}
	bytes = c.estimateScanSizeLocked(region, currentTs)
	c.scanUsed += bytes
	c.refreshLevelLocked()
	return bytes, nil, true
}

// ReleaseScan releases the estimate owned by an admitted region scan.
func (c *memoryQuotaController) ReleaseScan(bytes uint64) {
	if bytes == 0 {
		return
	}
	c.scanMu.Lock()
	previousLevel := c.level
	c.scanUsed = subtractFloor(c.scanUsed, bytes)
	c.refreshLevelLocked()
	if c.level < previousLevel {
		c.notifyScanAdmissionLocked()
	}
	c.scanMu.Unlock()
}

// AcquireEvent accounts one event batch. Below the hard limit its hot path is
// a context check and an atomic compare-and-swap; it does not allocate or take
// a mutex.
func (c *memoryQuotaController) AcquireEvent(
	ctx context.Context,
	span *subscribedSpan,
	bytes uint64,
) bool {
	if ctx.Err() != nil {
		return false
	}
	if c.tryAcquireEvent(bytes) {
		return true
	}

	start := time.Now()
	acquired := c.eventNotifier.wait(ctx, span, func() bool {
		return c.tryAcquireEvent(bytes)
	})
	logPullerMemoryQuotaEventWaitDuration.Observe(time.Since(start).Seconds())
	return acquired
}

func (c *memoryQuotaController) tryAcquireEvent(bytes uint64) bool {
	for {
		used := c.used.Load()
		if used > 0 && wouldExceed(used, bytes, c.hardLimit) {
			return false
		}
		if bytes > math.MaxUint64-used {
			return false
		}
		if c.used.CompareAndSwap(used, used+bytes) {
			return true
		}
	}
}

// ReleaseEvent releases event memory after downstream has consumed the event.
func (c *memoryQuotaController) ReleaseEvent(bytes uint64) {
	if bytes == 0 {
		return
	}
	var previousUsed, used uint64
	for {
		previousUsed = c.used.Load()
		used = subtractFloor(previousUsed, bytes)
		if c.used.CompareAndSwap(previousUsed, used) {
			break
		}
	}
	if crossesDown(previousUsed, used, c.resumeLowPriorityLimit) ||
		crossesDown(previousUsed, used, c.resumeAllScansLimit) {
		c.refreshAdmissionAndNotify()
	}
	c.eventNotifier.notify()
}

// NotifyScanAdmission wakes workers so they can recheck span state and admission.
func (c *memoryQuotaController) NotifyScanAdmission() {
	c.scanMu.Lock()
	c.notifyScanAdmissionLocked()
	c.scanMu.Unlock()
}

// UpdateMetrics reports the current event-memory and scan-admission state.
func (c *memoryQuotaController) UpdateMetrics() {
	c.scanMu.Lock()
	used := c.used.Load()
	scanUsed := c.scanUsed
	c.scanMu.Unlock()

	logPullerMemoryQuota.WithLabelValues("max").Set(float64(c.capacity))
	logPullerMemoryQuota.WithLabelValues("used").Set(float64(used))
	logPullerMemoryQuota.WithLabelValues("scan_estimated").Set(float64(scanUsed))
	logPullerMemoryQuotaEventWaiterCount.Set(
		float64(c.eventNotifier.waiters.Load()))
	logPullerMemoryQuotaScanWaiterCount.Set(
		float64(c.scanWaiters.Load()))
}

func (c *memoryQuotaController) notifyScanAdmissionLocked() {
	close(c.scanReady)
	c.scanReady = make(chan struct{})
}

func (c *memoryQuotaController) refreshAdmissionAndNotify() {
	c.scanMu.Lock()
	previousLevel := c.level
	c.refreshLevelLocked()
	if c.level < previousLevel {
		c.notifyScanAdmissionLocked()
	}
	c.scanMu.Unlock()
}

// registerSpan attaches a subscription to its table's shared density statistics.
func (c *memoryQuotaController) registerSpan(span *subscribedSpan) {
	c.scanMu.Lock()
	defer c.scanMu.Unlock()
	key := scanTableKey{keyspaceID: span.span.KeyspaceID, tableID: span.span.TableID}
	table := c.tableDensity[key]
	if table == nil {
		table = &tableScanDensity{}
		c.tableDensity[key] = table
	}
	table.subscriptions++
	span.scanDensity.Store(table)
}

// unregisterSpan drops table statistics after the last subscribed span drains.
func (c *memoryQuotaController) unregisterSpan(span *subscribedSpan) {
	c.scanMu.Lock()
	defer c.scanMu.Unlock()
	table := span.scanDensity.Swap(nil)
	if table == nil {
		return
	}
	table.subscriptions--
	if table.subscriptions == 0 {
		delete(c.tableDensity, scanTableKey{keyspaceID: span.span.KeyspaceID, tableID: span.span.TableID})
	}
}

// observeScan updates table and global density without waiting for admission
// or other receivers. Contended density updates may be dropped.
func (c *memoryQuotaController) observeScan(span *subscribedSpan, rate float64, complete bool) {
	if table := span.scanDensity.Load(); table != nil {
		// Seed a new table from the same global prior used for its first scans.
		// A single cold completion then lowers that prior gradually.
		if !table.density.observed.Load() {
			observed := c.scanDensity.observed.Load()
			table.density.observe(c.scanDensity.bytesPerSecond(), false)
			if observed {
				table.density.observed.Store(true)
			}
		}
		table.density.observe(rate, complete)
	}
	c.scanDensity.observe(rate, complete)
}

func (c *memoryQuotaController) estimateScanSizeLocked(region regionInfo, currentTs uint64) uint64 {
	raw := float64(c.scanEstimate) * scanLagFactor(region.resolvedTs(), currentTs)
	estimate := uint64(math.MaxUint64)
	if raw < float64(math.MaxUint64) {
		estimate = max(uint64(raw), c.scanEstimate)
	}
	maxEstimate := uint64(math.MaxUint64)
	if c.scanEstimate <= math.MaxUint64/defaultMaxScanLagFactor {
		maxEstimate = c.scanEstimate * defaultMaxScanLagFactor
	}
	if estimate > maxEstimate {
		estimate = maxEstimate
	}
	if estimate == 0 {
		estimate = c.scanEstimate
	}
	density := &c.scanDensity
	if table := region.subscribedSpan.scanDensity.Load(); table != nil && table.density.observed.Load() {
		density = &table.density
	}
	if !density.observed.Load() {
		return estimate
	}
	lag := regionScanLag(currentTs, region.resolvedTs()).Seconds()
	predicted := math.Max(float64(max(c.scanEstimate/scanEstimateFloorDivisor, 1)),
		scanPredictionSafetyFactor*density.bytesPerSecond()*lag)
	if predicted >= float64(estimate) {
		return estimate
	}
	return uint64(math.Ceil(predicted))
}

func scanLagFactor(startTs, currentTs uint64) float64 {
	lag := regionScanLag(currentTs, startTs)
	if lag <= 0 {
		return 1
	}
	return min(defaultMaxScanLagFactor,
		1+defaultScanLagWeight*math.Log2(1+float64(lag)/float64(defaultScanLagUnit)))
}

func regionScanLag(currentTs, checkpointTs uint64) time.Duration {
	currentTime := oracle.GetTimeFromTS(currentTs)
	checkpointTime := oracle.GetTimeFromTS(checkpointTs)
	if !currentTime.After(checkpointTime) {
		return 0
	}
	return currentTime.Sub(checkpointTime)
}

func isLowPriorityScan(region regionInfo, _ uint64) bool {
	return !isHighScanPriority(region.scanPriority)
}

func (c *memoryQuotaController) refreshLevelLocked() {
	// scanUsed predicts the event memory an initial scan may produce, so adding
	// it to actual event bytes would count the same pressure twice.
	pressure := max(c.used.Load(), c.scanUsed)
	switch c.level {
	case admissionPauseAll:
		if pressure <= c.resumeAllScansLimit {
			if pressure <= c.resumeLowPriorityLimit {
				c.level = admissionNormal
			} else {
				c.level = admissionPauseLowPriority
			}
		}
	case admissionPauseLowPriority:
		if pressure >= c.pauseAllScansLimit {
			c.level = admissionPauseAll
		} else if pressure <= c.resumeLowPriorityLimit {
			c.level = admissionNormal
		}
	default:
		if pressure >= c.pauseAllScansLimit {
			c.level = admissionPauseAll
		} else if pressure >= c.pauseLowPriorityLimit {
			c.level = admissionPauseLowPriority
		}
	}
}

func wouldExceed(used, bytes, limit uint64) bool {
	return bytes > limit || used > limit-bytes
}

func crossesDown(previous, current, threshold uint64) bool {
	return previous > threshold && current <= threshold
}

func subtractFloor(value, delta uint64) uint64 {
	if value < delta {
		return 0
	}
	return value - delta
}
