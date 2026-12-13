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
	"sync/atomic"
	"time"
)

const (
	// scanDensityDecreaseWeight controls how fast density falls. If the estimate
	// is 6 MiB/hour, a successful empty scan lowers it to 0.9*6 + 0.1*0 = 5.4
	// MiB/hour. An unfinished scan with no rows leaves it at 6 MiB/hour.
	scanDensityDecreaseWeight = 0.1

	// scanPredictionSafetyFactor accounts for uneven writes across Regions.
	// Suppose Regions A and B of the same table are both one hour behind.
	// A returns 6 MiB, so we predict 6 MiB for B. With the default settings,
	// we count 2 * 6 = 12 MiB against the scan quota before starting B.
	// If B returns 9 MiB, the extra 3 MiB is already in the budget.
	// The lag-based estimate caps how much quota we reserve.
	scanPredictionSafetyFactor = 2

	// scanEstimateFloorDivisor sets the reservation floor to scanBaseSize
	// divided by this value (at least one byte). At the same 6 MiB/hour,
	// ten minutes of lag predicts 1 MiB. Doubling gives 2 MiB, so the default
	// floor of 8/2 = 4 MiB applies.
	scanEstimateFloorDivisor = 2
)

// scanTableKey identifies the table whose subscribed spans share one density
// estimate. Including the keyspace keeps equal table IDs in different keyspaces
// independent.
type scanTableKey struct {
	keyspaceID uint32
	tableID    int64
}

// tableScanDensity holds the shared estimate for one table. Density observations
// use atomics; scanMu protects the subscription count and map membership.
type tableScanDensity struct {
	density scanWriteDensity
	// subscriptions counts subscribed spans, not in-flight Region scans.
	subscriptions int
}

// scanWriteDensity estimates how many bytes one Region returns per second of
// historical lag. A scan that covers one hour and returns 6 MiB contributes
// a sample of 6 MiB/hour, even if receiving those rows takes only two seconds.
// The table and controller each use these samples to predict future scans.
// Updates are approximate: a contended sample is dropped without retrying.
// Partial scans may only raise density; successful scans may lower it gradually.
type scanWriteDensity struct {
	// rateBits holds the float64 bits of the estimated bytes per second.
	rateBits atomic.Uint64
	// observed distinguishes an unknown rate from a measured zero. Before the
	// first successful scan, zero means we still use the lag-based estimate.
	// After a successful empty scan, zero can justify the reservation floor.
	// A new table can also inherit a completed global observation.
	observed atomic.Bool
}

func (d *scanWriteDensity) bytesPerSecond() float64 {
	return math.Float64frombits(d.rateBits.Load())
}

func (d *scanWriteDensity) observe(rate float64, complete bool) {
	previous := d.rateBits.Load()
	current := math.Float64frombits(previous)
	if rate <= current {
		if !complete {
			return
		}
		rate = current + scanDensityDecreaseWeight*(rate-current)
	}
	// A competing update is good enough for prediction. Do not wait or spin;
	// CAS also prevents a stale cold sample from overwriting a newer hot one.
	d.rateBits.CompareAndSwap(previous, math.Float64bits(rate))
	if complete {
		d.observed.Store(true)
	}
}

// scanObservation tracks one admission lease's initial scan. Lag is fixed before
// publication; only the receiver writes bytes. Completion reads the final count
// after the atomic INITIALIZED marker publishes it. Abort does not read it.
// No mutex is needed, and hot observations precede event-memory admission.
type scanObservation struct {
	// lag is fixed before publishing the request, not the scan duration.
	lag time.Duration
	// bytes counts row structures, keys, values and old values up to the first
	// INITIALIZED marker. In [A, B, INITIALIZED, C], only A and B count.
	bytes uint64
	// initialized publishes the final byte count to successful completion.
	// It records receipt of the marker, not successful processing.
	initialized atomic.Bool
}
