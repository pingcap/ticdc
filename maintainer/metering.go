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

package maintainer

import (
	"sync"

	"github.com/pingcap/ticdc/pkg/node"
)

type dmMeteringState struct {
	dmEpoch   uint64
	lastTotal uint64
}

// meteringCollector aggregates monotonically increasing traffic byte totals
// from DispatcherManagers by anchoring on bootstrap and diffing subsequent totals.
type meteringCollector struct {
	mu         sync.Mutex
	totalBytes uint64
	lastByNode map[node.ID]dmMeteringState
}

// Anchor records the initial (dm_epoch, metering_bytes) baseline for a DM on
// bootstrap without counting historical totals already accumulated before takeover.
func (m *meteringCollector) Anchor(from node.ID, dmEpoch, totalBytes uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastByNode == nil {
		m.lastByNode = make(map[node.ID]dmMeteringState)
	}
	if prev, ok := m.lastByNode[from]; ok && (prev.dmEpoch > dmEpoch || (prev.dmEpoch == dmEpoch && prev.lastTotal >= totalBytes)) {
		return
	}
	m.lastByNode[from] = dmMeteringState{
		dmEpoch:   dmEpoch,
		lastTotal: totalBytes,
	}
}

// Observe processes a cumulative metering report from a DM, adding deltas for the
// same dm_epoch or counting from 0 when a higher dm_epoch replaces an anchored DM.
func (m *meteringCollector) Observe(from node.ID, dmEpoch, totalBytes uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastByNode == nil {
		m.lastByNode = make(map[node.ID]dmMeteringState)
	}
	state, ok := m.lastByNode[from]
	if !ok {
		// Defensively anchor unbootstrapped reports to avoid double-counting history.
		m.lastByNode[from] = dmMeteringState{
			dmEpoch:   dmEpoch,
			lastTotal: totalBytes,
		}
		return
	}
	switch {
	case dmEpoch > state.dmEpoch:
		m.totalBytes += totalBytes
		m.lastByNode[from] = dmMeteringState{
			dmEpoch:   dmEpoch,
			lastTotal: totalBytes,
		}
	case dmEpoch == state.dmEpoch && totalBytes > state.lastTotal:
		m.totalBytes += totalBytes - state.lastTotal
		state.lastTotal = totalBytes
		m.lastByNode[from] = state
	}
}

func (m *meteringCollector) TotalBytes() uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.totalBytes
}

func (m *meteringCollector) RemoveNode(id node.ID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.lastByNode, id)
}
