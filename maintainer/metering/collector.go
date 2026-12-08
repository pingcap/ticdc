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
	"sync"

	"github.com/pingcap/ticdc/pkg/node"
)

type dmState struct {
	dmEpoch   uint64
	lastTotal uint64
}

// Collector aggregates monotonically increasing traffic byte totals from
// DispatcherManagers by anchoring on bootstrap and diffing subsequent totals.
type Collector struct {
	mu         sync.Mutex
	totalBytes uint64
	lastByNode map[node.ID]dmState
}

// Anchor records the initial (dm_epoch, metering_bytes) baseline for a DM on
// bootstrap without counting historical totals already accumulated before takeover.
func (c *Collector) Anchor(from node.ID, dmEpoch, totalBytes uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lastByNode == nil {
		c.lastByNode = make(map[node.ID]dmState)
	}
	if prev, ok := c.lastByNode[from]; ok &&
		(prev.dmEpoch > dmEpoch || (prev.dmEpoch == dmEpoch && prev.lastTotal >= totalBytes)) {
		return
	}
	c.lastByNode[from] = dmState{
		dmEpoch:   dmEpoch,
		lastTotal: totalBytes,
	}
}

// Observe processes a cumulative metering report from a DM, adding deltas for the
// same dm_epoch or counting from 0 when a higher dm_epoch replaces an anchored DM.
func (c *Collector) Observe(from node.ID, dmEpoch, totalBytes uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lastByNode == nil {
		c.lastByNode = make(map[node.ID]dmState)
	}
	state, ok := c.lastByNode[from]
	if !ok {
		// Defensively anchor unbootstrapped reports to avoid double-counting history.
		c.lastByNode[from] = dmState{
			dmEpoch:   dmEpoch,
			lastTotal: totalBytes,
		}
		return
	}
	switch {
	case dmEpoch > state.dmEpoch:
		c.totalBytes += totalBytes
		c.lastByNode[from] = dmState{
			dmEpoch:   dmEpoch,
			lastTotal: totalBytes,
		}
	case dmEpoch == state.dmEpoch && totalBytes > state.lastTotal:
		c.totalBytes += totalBytes - state.lastTotal
		state.lastTotal = totalBytes
		c.lastByNode[from] = state
	}
}

// TotalBytes returns the accumulated traffic delta observed by this maintainer term.
func (c *Collector) TotalBytes() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.totalBytes
}

// RemoveNode clears the per-node metering baseline while retaining observed totals.
func (c *Collector) RemoveNode(id node.ID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.lastByNode, id)
}
