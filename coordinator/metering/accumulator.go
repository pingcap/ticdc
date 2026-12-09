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

type pendingDelta struct {
	cfID  common.ChangeFeedID
	bytes uint64
}

// Snapshot holds a deterministic batch of unreported records and the
// per-changefeed amounts to deduct upon Commit.
type Snapshot struct {
	Records []metering.Record
	Total   uint64
	deltas  []pendingDelta
}

// Accumulator buffers unreported per-changefeed traffic deltas in memory.
// All per-changefeed tracking state is keyed by common.ChangeFeedID.
type Accumulator struct {
	mu               sync.Mutex
	lastByChangefeed map[common.ChangeFeedID]maintainerState
	pending          map[common.ChangeFeedID]uint64
	pendingGauges    map[common.ChangeFeedID]prometheus.Gauge
}

// NewAccumulator creates an empty in-memory metering accumulator.
func NewAccumulator() *Accumulator {
	return &Accumulator{
		lastByChangefeed: make(map[common.ChangeFeedID]maintainerState),
		pending:          make(map[common.ChangeFeedID]uint64),
		pendingGauges:    make(map[common.ChangeFeedID]prometheus.Gauge),
	}
}

// Anchor records the initial (maintainer_epoch, metering_bytes) baseline for cfID
// without adding historical totals to pending bytes.
func (m *Accumulator) Anchor(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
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

// Observe records a cumulative metering report from a maintainer, adding deltas
// within the same maintainer_epoch or counting from 0 on a higher maintainer_epoch.
func (m *Accumulator) Observe(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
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

// Forget releases baseline tracking for cfID while preserving any
// unreported pending bytes in memory until uploaded.
func (m *Accumulator) Forget(cfID common.ChangeFeedID) {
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

func (m *Accumulator) pendingGaugeFor(cfID common.ChangeFeedID) prometheus.Gauge {
	if g, ok := m.pendingGauges[cfID]; ok {
		return g
	}
	g := pendingBytesGauge.WithLabelValues(cfID.Keyspace(), cfID.Name())
	m.pendingGauges[cfID] = g
	return g
}

func (m *Accumulator) deletePendingGauge(cfID common.ChangeFeedID) {
	if _, ok := m.pendingGauges[cfID]; !ok {
		return
	}
	delete(m.pendingGauges, cfID)
	pendingBytesGauge.DeleteLabelValues(cfID.Keyspace(), cfID.Name())
}

func (m *Accumulator) deleteAllMetrics() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for cfID := range m.pendingGauges {
		pendingBytesGauge.DeleteLabelValues(cfID.Keyspace(), cfID.Name())
	}
	clear(m.pendingGauges)
}

// Snapshot returns a deterministic batch of all positive pending balances
// and the total buffered bytes without holding the mutex across network I/O.
func (m *Accumulator) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.pending) == 0 {
		return Snapshot{}
	}
	records := make([]metering.Record, 0, len(m.pending))
	deltas := make([]pendingDelta, 0, len(m.pending))
	var total uint64
	for cfID, bytes := range m.pending {
		if bytes == 0 {
			continue
		}
		total += bytes
		deltas = append(deltas, pendingDelta{
			cfID:  cfID,
			bytes: bytes,
		})
		records = append(records, metering.Record{
			KeyspaceName:   cfID.Keyspace(),
			ChangefeedName: cfID.Name(),
			EffectiveBytes: bytes,
		})
	}
	slices.SortFunc(records, func(a, b metering.Record) int {
		if c := cmp.Compare(a.KeyspaceName, b.KeyspaceName); c != 0 {
			return c
		}
		return cmp.Compare(a.ChangefeedName, b.ChangefeedName)
	})
	return Snapshot{
		Records: records,
		Total:   total,
		deltas:  deltas,
	}
}

// Commit deducts only the snapshotted amounts after a successful upload,
// preserving increments received concurrently during the upload, and returns
// the remaining buffered bytes.
func (m *Accumulator) Commit(snap Snapshot) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, d := range snap.deltas {
		cur := m.pending[d.cfID]
		if cur <= d.bytes {
			delete(m.pending, d.cfID)
			if _, tracked := m.lastByChangefeed[d.cfID]; tracked {
				m.pendingGaugeFor(d.cfID).Set(0)
			} else {
				m.deletePendingGauge(d.cfID)
			}
			continue
		}
		remainingForKey := cur - d.bytes
		m.pending[d.cfID] = remainingForKey
		m.pendingGaugeFor(d.cfID).Set(float64(remainingForKey))
	}
	var remaining uint64
	for _, bytes := range m.pending {
		remaining += bytes
	}
	return remaining
}

// HasPending reports whether any unreported traffic delta remains buffered in memory.
func (m *Accumulator) HasPending() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.pending) > 0
}
