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

package logpuller

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/kvproto/pkg/cdcpb"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/utils/heap"
	"go.uber.org/zap"
)

const (
	abnormalRequestDurationInSec = 60 * 60 * 2 // 2 hours
)

// regionReq is an admission lease for one sent-but-not-initialized region.
// finish and abort are idempotent and return the lease to its worker controller.
type regionReq struct {
	regionInfo regionInfo
	createTime time.Time
	controller *regionAdmissionController
	scanBytes  uint64
	released   atomic.Bool
	scanObservation
}

func (r *regionReq) finish() bool {
	if !r.release(true) {
		return false
	}

	cost := time.Since(r.createTime).Seconds()
	if cost > 0 && cost < abnormalRequestDurationInSec {
		log.Debug("cdc resolve region request",
			zap.Uint64("subscriptionID", uint64(r.regionInfo.subscribedSpan.subID)),
			zap.Uint64("regionID", r.regionInfo.verID.GetID()),
			zap.Float64("cost", cost),
			zap.Int("inflightCount", r.controller.stats().inflight))
		regionRequestFinishScanDuration.Observe(cost)
		return true
	}
	log.Info("region request duration abnormal, skip metric",
		zap.Float64("cost", cost),
		zap.Uint64("regionID", r.regionInfo.verID.GetID()))
	return true
}

func (r *regionReq) abort() bool {
	return r.release(false)
}

func (r *regionReq) isActive() bool {
	return !r.released.Load()
}

func (r *regionReq) release(successful bool) bool {
	if !r.released.CompareAndSwap(false, true) {
		return false
	}
	r.completeObservation(successful)
	r.controller.release(r.scanBytes)
	return true
}

// startObservation fixes the historical lag before publishing this request.
func (r *regionReq) startObservation(currentTs uint64) {
	r.lag = regionScanLag(currentTs, r.regionInfo.resolvedTs())
}

// observeEntries runs only on the worker's receiver, before event-memory admission.
// The final count is published atomically for successful completion to consume.
func (r *regionReq) observeEntries(entries *cdcpb.Event_Entries_) {
	if r.released.Load() || r.initialized.Load() || r.lag <= 0 {
		return
	}
	initialized := false
	for _, row := range entries.Entries.GetEntries() {
		if row.Type == cdcpb.Event_INITIALIZED {
			initialized = true
			break
		}
		size := uint64(regionRowSize(row))
		r.bytes += min(size, math.MaxUint64-r.bytes)
	}
	// Partial scans provide a lower bound. They may only raise density.
	r.controller.memoryQuota.observeScan(r.regionInfo.subscribedSpan,
		float64(r.bytes)/r.lag.Seconds(), false)
	if initialized {
		// No later receive may change bytes after publishing this marker.
		r.initialized.Store(true)
	}
}

// completeObservation allows density to decrease only after successful initialization.
func (r *regionReq) completeObservation(successful bool) {
	if !successful || !r.initialized.Load() {
		return
	}
	// Loading initialized above acquires the receiver's final bytes and lag.
	r.controller.memoryQuota.observeScan(r.regionInfo.subscribedSpan,
		float64(r.bytes)/r.lag.Seconds(), true)
}

// regionAdmissionController owns one request worker's pending queue and
// initial-scan window.
type regionAdmissionController struct {
	// currentWindow limits ordinary region scans.
	currentWindow int
	// maxWindow is the hard limit for high-priority region scans.
	maxWindow int
	// state guards the window state, inflight count, pending queue and closed flag.
	state struct {
		sync.Mutex

		// inflight is the number of admitted regions that have not finished their
		// initial scan. It is guarded by state.
		inflight int
		// pending keeps requests that have not entered the initial-scan window.
		// It is guarded by state.
		pending *heap.Heap[*regionPriorityTask]
		// closed prevents new submissions and makes waiting workers exit.
		closed bool
	}

	// memoryQuota gates initial scans using the log puller's global memory
	// pressure. pdClock provides the current TS used for scan estimation.
	memoryQuota *memoryQuotaController
	pdClock     pdutil.Clock
	// notify wakes workers when a request is submitted or an admission slot is
	// released. The one-element buffer prevents a wakeup from being lost between
	// checking the admission condition and waiting on this channel. Notifications
	// are only signals to recheck state; they do not correspond one-to-one with
	// pending requests or available slots.
	notify chan struct{}
}

type regionAdmissionStats struct {
	pending  int
	inflight int
}

func newRegionAdmissionController(
	currentWindow int,
	maxWindowMultiplier int,
	memoryQuota *memoryQuotaController,
	pdClock pdutil.Clock,
) *regionAdmissionController {
	if currentWindow <= 0 {
		currentWindow = 1
	}
	if maxWindowMultiplier <= 0 {
		maxWindowMultiplier = 1
	}
	maxWindow := math.MaxInt
	if currentWindow <= math.MaxInt/maxWindowMultiplier {
		maxWindow = currentWindow * maxWindowMultiplier
	}
	controller := &regionAdmissionController{
		currentWindow: currentWindow,
		maxWindow:     maxWindow,
		memoryQuota:   memoryQuota,
		pdClock:       pdClock,
		notify:        make(chan struct{}, 1),
	}
	controller.state.pending = heap.NewHeap[*regionPriorityTask]()
	return controller
}

func (c *regionAdmissionController) submit(task *regionPriorityTask) bool {
	c.state.Lock()
	if c.state.closed {
		c.state.Unlock()
		return false
	}
	c.state.pending.AddOrUpdate(task)
	c.notifyOneLocked()
	c.state.Unlock()
	return true
}

// pop waits for an eligible request. If interrupt is signaled first, it
// returns nil without an error so the worker can handle the interrupt source.
func (c *regionAdmissionController) pop(
	ctx context.Context,
	interrupt <-chan struct{},
) (*regionReq, error) {
	var memoryWaitStart time.Time
	defer func() {
		if !memoryWaitStart.IsZero() {
			logPullerMemoryQuotaScanWaitDuration.Observe(time.Since(memoryWaitStart).Seconds())
		}
	}()
	for {
		c.state.Lock()
		if c.state.closed {
			c.state.Unlock()
			return nil, context.Canceled
		}
		request, scanBytes, memoryReady := c.popEligibleLocked()
		if request != nil {
			c.state.inflight++
			c.state.Unlock()
			return &regionReq{
				regionInfo: request.regionInfo,
				createTime: time.Now(),
				controller: c,
				scanBytes:  scanBytes,
			}, nil
		}
		c.state.Unlock()

		waitingForMemory := memoryReady != nil
		if waitingForMemory {
			c.memoryQuota.scanWaiters.Add(1)
			if memoryWaitStart.IsZero() {
				memoryWaitStart = time.Now()
			}
		}
		select {
		case <-c.notify:
		case <-memoryReady:
		case <-interrupt:
			if waitingForMemory {
				c.memoryQuota.scanWaiters.Add(-1)
			}
			return nil, nil
		case <-ctx.Done():
			if waitingForMemory {
				c.memoryQuota.scanWaiters.Add(-1)
			}
			return nil, ctx.Err()
		}
		if waitingForMemory {
			c.memoryQuota.scanWaiters.Add(-1)
		}
	}
}

func (c *regionAdmissionController) popEligibleLocked() (
	*regionPriorityTask,
	uint64,
	<-chan struct{},
) {
	request, ok := c.state.pending.PeekTop()
	if !ok {
		return nil, 0, nil
	}
	if c.state.inflight >= c.windowFor(request) {
		return nil, 0, nil
	}

	scanBytes, memoryReady, admitted := c.memoryQuota.AcquireScan(
		request.regionInfo, c.pdClock.CurrentTS())
	if !admitted {
		return nil, 0, memoryReady
	}
	request, _ = c.state.pending.PopTop()
	return request, scanBytes, nil
}

func (c *regionAdmissionController) windowFor(request *regionPriorityTask) int {
	if request.canUseMaxWindow() {
		return c.maxWindow
	}
	return c.currentWindow
}

func (c *regionAdmissionController) release(scanBytes uint64) {
	c.memoryQuota.ReleaseScan(scanBytes)
	c.state.Lock()
	if c.state.inflight > 0 {
		c.state.inflight--
		c.notifyOneLocked()
	}
	c.state.Unlock()
}

func (c *regionAdmissionController) close() {
	c.state.Lock()
	if !c.state.closed {
		c.state.closed = true
		close(c.notify)
	}
	c.state.Unlock()
}

func (c *regionAdmissionController) stats() regionAdmissionStats {
	c.state.Lock()
	defer c.state.Unlock()
	return regionAdmissionStats{
		pending:  c.state.pending.Len(),
		inflight: c.state.inflight,
	}
}

func (c *regionAdmissionController) drain() []*regionPriorityTask {
	c.state.Lock()
	defer c.state.Unlock()

	requests := make([]*regionPriorityTask, 0, c.state.pending.Len())
	for {
		request, ok := c.state.pending.PopTop()
		if !ok {
			return requests
		}
		requests = append(requests, request)
	}
}

func (c *regionAdmissionController) notifyOneLocked() {
	if c.state.closed {
		return
	}
	select {
	case c.notify <- struct{}{}:
	default:
	}
}
