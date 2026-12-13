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
	"sync"
	"time"
)

const (
	// scanDensityDecreaseWeight is the weight of a successful scan's lower
	// density observation. Partial scans may only raise the estimate.
	scanDensityDecreaseWeight = 0.1

	// scanPredictionSafetyFactor adds headroom to density-based memory predictions.
	scanPredictionSafetyFactor = 2

	// scanEstimateFloorDivisor sets the minimum density-based reservation to
	// scanBaseSize divided by this value, with a minimum of one byte.
	scanEstimateFloorDivisor = 2
)

// scanTableKey identifies the table whose subscribed spans share one density
// estimate. Including the keyspace keeps equal table IDs in different keyspaces
// independent.
type scanTableKey struct {
	keyspaceID uint32
	tableID    int64
}

// tableScanDensity holds the shared estimate for one table. The quota controller
// guards it with scanMu and removes it after the last subscribed span drains.
type tableScanDensity struct {
	density scanWriteDensity
	// subscriptions counts subscribed spans, not in-flight Region scans.
	subscriptions int
}

// scanWriteDensity estimates per-Region initial-scan bytes per second of
// historical lag, including row structures, keys, values and old values. It is
// shared at table or controller scope, rather than summed across Regions.
// Hot observations take effect immediately; only successful scans can lower it.
// The owning quota controller guards access with scanMu.
type scanWriteDensity struct {
	bytesPerSecond float64
	// observed enables density-based reservations once a successful scan has
	// supplied a complete observation, or a table inherits that global prior.
	observed bool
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

// scanObservation tracks one admission lease's initial scan. The receiver counts
// rows before event-memory admission, so hot scans can raise future reservations
// even while reception is blocked. Observations stop at the first INITIALIZED
// marker; only successful initialization permits a complete density update.
type scanObservation struct {
	// mu serializes event reception with request completion and abort.
	mu sync.Mutex
	// lag is fixed immediately before sending the request, not scan duration.
	lag time.Duration
	// bytes counts row memory before the first INITIALIZED marker.
	bytes uint64
	// initialized records receipt of the marker, not successful processing.
	initialized bool
}
