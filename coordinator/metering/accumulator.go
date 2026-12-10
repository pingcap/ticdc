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

type changefeedTraffic struct {
	maintainerEpoch uint64
	lastTotal       uint64
	pendingBytes    uint64
	pendingGauge    prometheus.Gauge
	removed         bool
}

func (item *changefeedTraffic) addPending(cfID common.ChangeFeedID, delta uint64) {
	item.pendingBytes += delta
	if item.pendingGauge == nil {
		item.pendingGauge = pendingBytesGauge.WithLabelValues(cfID.Keyspace(), cfID.Name())
	}
	item.pendingGauge.Set(float64(item.pendingBytes))
}

type accumulator struct {
	mu   sync.Mutex
	memo map[common.ChangeFeedID]*changefeedTraffic
}

func newAccumulator() *accumulator {
	return &accumulator{
		memo: make(map[common.ChangeFeedID]*changefeedTraffic),
	}
}

func (m *accumulator) observe(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	item, ok := m.memo[cfID]
	if !ok {
		// Defensively anchor unbootstrapped statuses to avoid double-counting history.
		m.memo[cfID] = &changefeedTraffic{
			maintainerEpoch: maintainerEpoch,
			lastTotal:       totalBytes,
		}
		return
	}
	if item.removed {
		item.maintainerEpoch = maintainerEpoch
		item.lastTotal = totalBytes
		item.removed = false
		return
	}
	switch {
	case maintainerEpoch > item.maintainerEpoch:
		if totalBytes > 0 {
			item.addPending(cfID, totalBytes)
		}
		item.maintainerEpoch = maintainerEpoch
		item.lastTotal = totalBytes
	case maintainerEpoch == item.maintainerEpoch && totalBytes > item.lastTotal:
		item.addPending(cfID, totalBytes-item.lastTotal)
		item.lastTotal = totalBytes
	}
}

func (m *accumulator) forget(cfID common.ChangeFeedID) {
	m.mu.Lock()
	defer m.mu.Unlock()

	item, ok := m.memo[cfID]
	if !ok {
		return
	}
	if item.pendingBytes == 0 {
		m.deleteEntry(cfID, item)
		return
	}
	item.removed = true
}

func (m *accumulator) deleteEntry(cfID common.ChangeFeedID, item *changefeedTraffic) {
	if item.pendingGauge != nil {
		pendingBytesGauge.DeleteLabelValues(cfID.Keyspace(), cfID.Name())
	}
	delete(m.memo, cfID)
}

func (m *accumulator) deleteAllMetrics() {
	m.mu.Lock()
	defer m.mu.Unlock()

	for changefeed, item := range m.memo {
		if item.pendingGauge != nil {
			pendingBytesGauge.DeleteLabelValues(changefeed.Keyspace(), changefeed.Name())
			item.pendingGauge = nil
		}
	}
}

func (m *accumulator) snapshot() ([]metering.Record, uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var (
		records []metering.Record
		total   uint64
	)
	for changefeed, item := range m.memo {
		if item.pendingBytes == 0 {
			continue
		}
		total += item.pendingBytes
		records = append(records, metering.Record{
			ChangefeedID:   changefeed,
			EffectiveBytes: item.pendingBytes,
		})
	}
	if len(records) == 0 {
		return nil, 0
	}
	slices.SortFunc(records, func(a, b metering.Record) int {
		if c := cmp.Compare(a.ChangefeedID.Keyspace(), b.ChangefeedID.Keyspace()); c != 0 {
			return c
		}
		return cmp.Compare(a.ChangefeedID.Name(), b.ChangefeedID.Name())
	})
	return records, total
}

func (m *accumulator) commit(records []metering.Record) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, r := range records {
		item, ok := m.memo[r.ChangefeedID]
		if !ok {
			continue
		}
		if item.pendingBytes <= r.EffectiveBytes {
			item.pendingBytes = 0
			if item.removed {
				m.deleteEntry(r.ChangefeedID, item)
			} else if item.pendingGauge != nil {
				item.pendingGauge.Set(0)
			}
			continue
		}
		item.pendingBytes -= r.EffectiveBytes
		if item.pendingGauge != nil {
			item.pendingGauge.Set(float64(item.pendingBytes))
		}
	}
}
