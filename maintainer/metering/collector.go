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

type dmTraffic struct {
	dmEpoch   uint64
	lastTotal uint64
}

type Collector struct {
	mu         sync.Mutex
	totalBytes uint64
	memo       map[node.ID]dmTraffic
}

func (c *Collector) Observe(from node.ID, dmEpoch, totalBytes uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.memo == nil {
		c.memo = make(map[node.ID]dmTraffic)
	}
	item, ok := c.memo[from]
	if !ok {
		// Defensively anchor unbootstrapped reports to avoid double-counting history.
		c.memo[from] = dmTraffic{
			dmEpoch:   dmEpoch,
			lastTotal: totalBytes,
		}
		return
	}
	switch {
	case dmEpoch > item.dmEpoch:
		c.totalBytes += totalBytes
		c.memo[from] = dmTraffic{
			dmEpoch:   dmEpoch,
			lastTotal: totalBytes,
		}
	case dmEpoch == item.dmEpoch && totalBytes > item.lastTotal:
		c.totalBytes += totalBytes - item.lastTotal
		item.lastTotal = totalBytes
		c.memo[from] = item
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
	delete(c.memo, id)
}
