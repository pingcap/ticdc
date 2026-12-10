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

type Collector struct {
	mu         sync.Mutex
	totalBytes uint64
	lastByNode map[node.ID]dmState
}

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

func (c *Collector) TotalBytes() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.totalBytes
}

func (c *Collector) RemoveNode(id node.ID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.lastByNode, id)
}
