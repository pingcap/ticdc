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
	pkgmetering "github.com/pingcap/ticdc/pkg/metering"
)

type maintainerState struct {
	maintainerEpoch uint64
	lastTotal       uint64
}

// Accumulator buffers unreported per-changefeed traffic deltas in memory.
// Monotonic maintainer baselines are tracked per ChangeFeedID, while unreported byte
// balances are keyed by DisplayName so concurrent deletions and uploads stay decoupled.
type Accumulator struct {
	mu               sync.Mutex
	lastByChangefeed map[common.ChangeFeedID]maintainerState
	pending          map[common.ChangeFeedDisplayName]uint64
}

// NewAccumulator creates an empty in-memory metering accumulator.
func NewAccumulator() *Accumulator {
	return &Accumulator{
		lastByChangefeed: make(map[common.ChangeFeedID]maintainerState),
		pending:          make(map[common.ChangeFeedDisplayName]uint64),
	}
}

// Anchor records the initial (maintainer_epoch, metering_bytes) baseline for cfID
// without adding historical totals to pending bytes.
func (m *Accumulator) Anchor(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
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
			m.pending[cfID.DisplayName] += totalBytes
		}
		m.lastByChangefeed[cfID] = maintainerState{
			maintainerEpoch: maintainerEpoch,
			lastTotal:       totalBytes,
		}
	case maintainerEpoch == state.maintainerEpoch && totalBytes > state.lastTotal:
		m.pending[cfID.DisplayName] += totalBytes - state.lastTotal
		state.lastTotal = totalBytes
		m.lastByChangefeed[cfID] = state
	}
}

// Forget releases baseline tracking for cfID while preserving any
// unreported pending bytes in memory until uploaded.
func (m *Accumulator) Forget(cfID common.ChangeFeedID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.lastByChangefeed, cfID)
}

// Snapshot returns a deterministic batch of all positive pending balances
// and the total buffered bytes without holding the mutex across network I/O.
func (m *Accumulator) Snapshot() ([]pkgmetering.Record, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(m.pending) == 0 {
		return nil, 0
	}
	records := make([]pkgmetering.Record, 0, len(m.pending))
	var total uint64
	for name, bytes := range m.pending {
		if bytes == 0 {
			continue
		}
		total += bytes
		records = append(records, pkgmetering.Record{
			KeyspaceName:   name.Keyspace,
			ChangefeedName: name.Name,
			EffectiveBytes: bytes,
		})
	}
	slices.SortFunc(records, func(a, b pkgmetering.Record) int {
		if c := cmp.Compare(a.KeyspaceName, b.KeyspaceName); c != 0 {
			return c
		}
		return cmp.Compare(a.ChangefeedName, b.ChangefeedName)
	})
	return records, total
}

// Commit deducts only the snapshotted amounts after a successful upload,
// preserving increments received concurrently during the upload, and returns
// the remaining buffered bytes.
func (m *Accumulator) Commit(records []pkgmetering.Record) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, r := range records {
		key := common.ChangeFeedDisplayName{Keyspace: r.KeyspaceName, Name: r.ChangefeedName}
		cur := m.pending[key]
		if cur <= r.EffectiveBytes {
			delete(m.pending, key)
			continue
		}
		m.pending[key] = cur - r.EffectiveBytes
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
