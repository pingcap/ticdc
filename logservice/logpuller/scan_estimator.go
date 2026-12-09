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
	"math"
	"sync"
	"time"

	"github.com/pingcap/kvproto/pkg/cdcpb"
)

const (
	scanDensityDecreaseWeight  = 0.1
	scanPredictionSafetyFactor = 2
	scanEstimateFloorDivisor   = 2
)

type scanTableKey struct {
	keyspaceID uint32
	tableID    int64
}

type tableScanDensity struct {
	density       scanWriteDensity
	subscriptions int
}

// scanWriteDensity stores bytes per second of historical time, including row
// structures, keys, values and old values. Hot observations take effect
// immediately. Only a complete scan can lower the estimate.
type scanWriteDensity struct {
	bytesPerSecond float64
	observed       bool
}

func (d *scanWriteDensity) observe(rate float64, complete bool) {
	if rate > d.bytesPerSecond {
		d.bytesPerSecond = rate
	} else if complete {
		d.bytesPerSecond += scanDensityDecreaseWeight * (rate - d.bytesPerSecond)
	}
	if complete {
		d.observed = true
	}
}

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
	span.scanDensity = table
}

func (c *memoryQuotaController) unregisterSpan(span *subscribedSpan) {
	c.scanMu.Lock()
	defer c.scanMu.Unlock()
	table := span.scanDensity
	if table == nil {
		return
	}
	table.subscriptions--
	if table.subscriptions == 0 {
		delete(c.tableDensity, scanTableKey{keyspaceID: span.span.KeyspaceID, tableID: span.span.TableID})
	}
	span.scanDensity = nil
}

func (c *memoryQuotaController) observeScan(span *subscribedSpan, rate float64, complete bool) {
	c.scanMu.Lock()
	defer c.scanMu.Unlock()
	if table := span.scanDensity; table != nil {
		// Seed a new table from the same global prior used for its first scans.
		// A single cold completion then lowers that prior gradually.
		if !table.density.observed {
			table.density.bytesPerSecond = max(table.density.bytesPerSecond, c.scanDensity.bytesPerSecond)
			table.density.observed = c.scanDensity.observed
		}
		table.density.observe(rate, complete)
	}
	c.scanDensity.observe(rate, complete)
}

// scanObservation is owned by one admission lease. The receiver counts rows
// before event-memory admission, so a hot scan can raise future reservations
// even while event reception is blocked. mu serializes reception with cleanup.
type scanObservation struct {
	mu          sync.Mutex
	lag         time.Duration
	bytes       uint64
	initialized bool
}

func (r *regionReq) startObservation(currentTs uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lag = regionScanLag(currentTs, r.regionInfo.resolvedTs())
}

func (r *regionReq) observeEntries(entries *cdcpb.Event_Entries_) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.released.Load() || r.initialized || r.lag <= 0 {
		return
	}
	for _, row := range entries.Entries.GetEntries() {
		if row.Type == cdcpb.Event_INITIALIZED {
			r.initialized = true
			break
		}
		size := uint64(regionRowSize(row))
		r.bytes += min(size, math.MaxUint64-r.bytes)
	}
	// Partial scans provide a lower bound. They may only raise density.
	r.controller.memoryQuota.observeScan(r.regionInfo.subscribedSpan,
		float64(r.bytes)/r.lag.Seconds(), false)
}

func (r *regionReq) completeObservation(successful bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !successful || !r.initialized || r.lag <= 0 {
		return
	}
	r.controller.memoryQuota.observeScan(r.regionInfo.subscribedSpan,
		float64(r.bytes)/r.lag.Seconds(), true)
}
