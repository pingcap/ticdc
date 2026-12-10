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

package metering

import (
	"cmp"
	"slices"
	"sync"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/metering"
	"github.com/prometheus/client_golang/prometheus"
)

type maintainerState struct {
	maintainerEpoch uint64
	lastTotal       uint64
}

// accumulator buffers unreported per-changefeed traffic deltas in memory.
// All per-changefeed tracking state is keyed by common.ChangeFeedID.
type accumulator struct {
	mu               sync.Mutex
	lastByChangefeed map[common.ChangeFeedID]maintainerState
	pending          map[common.ChangeFeedID]uint64
	pendingGauges    map[common.ChangeFeedID]prometheus.Gauge
}

// newAccumulator creates an empty in-memory metering accumulator.
func newAccumulator() *accumulator {
	return &accumulator{
		lastByChangefeed: make(map[common.ChangeFeedID]maintainerState),
		pending:          make(map[common.ChangeFeedID]uint64),
		pendingGauges:    make(map[common.ChangeFeedID]prometheus.Gauge),
	}
}

// anchor records the initial (maintainer_epoch, metering_bytes) baseline for cfID
// without adding historical totals to pending bytes.
func (m *accumulator) anchor(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if prev, ok := m.lastByChangefeed[cfID]; ok &&
		(prev.maintainerEpoch > maintainerEpoch || (prev.maintainerEpoch == maintainerEpoch && prev.lastTotal >= totalBytes)) {
		return
	}
	m.lastByChangefeed[cfID] = maintainerState{
		maintainerEpoch: maintainerEpoch,
		lastTotal:       totalBytes,
	}
}

// observe records a cumulative metering report from a maintainer, adding deltas
// within the same maintainer_epoch or counting from 0 on a higher maintainer_epoch.
func (m *accumulator) observe(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	state, ok := m.lastByChangefeed[cfID]
	if !ok {
		// Defensively anchor unbootstrapped statuses to avoid double-counting history.
		m.lastByChangefeed[cfID] = maintainerState{
			maintainerEpoch: maintainerEpoch,
			lastTotal:       totalBytes,
		}
		return
	}
	switch {
	case maintainerEpoch > state.maintainerEpoch:
		if totalBytes > 0 {
			m.pending[cfID] += totalBytes
			m.pendingGaugeFor(cfID).Set(float64(m.pending[cfID]))
		}
		m.lastByChangefeed[cfID] = maintainerState{
			maintainerEpoch: maintainerEpoch,
			lastTotal:       totalBytes,
		}
	case maintainerEpoch == state.maintainerEpoch && totalBytes > state.lastTotal:
		m.pending[cfID] += totalBytes - state.lastTotal
		state.lastTotal = totalBytes
		m.lastByChangefeed[cfID] = state
		m.pendingGaugeFor(cfID).Set(float64(m.pending[cfID]))
	}
}

// forget releases baseline tracking for cfID while preserving any
// unreported pending bytes in memory until uploaded.
func (m *accumulator) forget(cfID common.ChangeFeedID) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.lastByChangefeed, cfID)
	if m.pending[cfID] == 0 {
		m.deletePendingGauge(cfID)
	}
}

func (m *accumulator) pendingGaugeFor(cfID common.ChangeFeedID) prometheus.Gauge {
	if g, ok := m.pendingGauges[cfID]; ok {
		return g
	}
	g := pendingBytesGauge.WithLabelValues(cfID.Keyspace(), cfID.Name())
	m.pendingGauges[cfID] = g
	return g
}

func (m *accumulator) deletePendingGauge(cfID common.ChangeFeedID) {
	if _, ok := m.pendingGauges[cfID]; !ok {
		return
	}
	delete(m.pendingGauges, cfID)
	pendingBytesGauge.DeleteLabelValues(cfID.Keyspace(), cfID.Name())
}

func (m *accumulator) deleteAllMetrics() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for cfID := range m.pendingGauges {
		pendingBytesGauge.DeleteLabelValues(cfID.Keyspace(), cfID.Name())
	}
	clear(m.pendingGauges)
}

// snapshot returns a deterministic batch of all positive pending balances
// and the total buffered bytes without holding the mutex across network I/O.
func (m *accumulator) snapshot() ([]metering.Record, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.pending) == 0 {
		return nil, 0
	}
	records := make([]metering.Record, 0, len(m.pending))
	var total uint64
	for cfID, bytes := range m.pending {
		if bytes == 0 {
			continue
		}
		total += bytes
		records = append(records, metering.Record{
			ChangefeedID:   cfID,
			EffectiveBytes: bytes,
		})
	}
	slices.SortFunc(records, func(a, b metering.Record) int {
		if c := cmp.Compare(a.ChangefeedID.Keyspace(), b.ChangefeedID.Keyspace()); c != 0 {
			return c
		}
		return cmp.Compare(a.ChangefeedID.Name(), b.ChangefeedID.Name())
	})
	return records, total
}

// commit deducts only the snapshotted amounts after a successful upload,
// preserving increments received concurrently during the upload, and returns
// the remaining buffered bytes.
func (m *accumulator) commit(records []metering.Record) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, r := range records {
		cur := m.pending[r.ChangefeedID]
		if cur <= r.EffectiveBytes {
			delete(m.pending, r.ChangefeedID)
			if _, tracked := m.lastByChangefeed[r.ChangefeedID]; tracked {
				m.pendingGaugeFor(r.ChangefeedID).Set(0)
			} else {
				m.deletePendingGauge(r.ChangefeedID)
			}
			continue
		}
		remainingForKey := cur - r.EffectiveBytes
		m.pending[r.ChangefeedID] = remainingForKey
		m.pendingGaugeFor(r.ChangefeedID).Set(float64(remainingForKey))
	}
	var remaining uint64
	for _, bytes := range m.pending {
		remaining += bytes
	}
	return remaining
}

// hasPending reports whether any unreported traffic delta remains buffered in memory.
func (m *accumulator) hasPending() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.pending) > 0
}
