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
	"sync/atomic"

	"github.com/pingcap/ticdc/heartbeatpb"
)

type Counter struct {
	totalBytes    atomic.Uint64
	lastSentBytes atomic.Uint64
}

func (c *Counter) Add(bytes uint64) {
	c.totalBytes.Add(bytes)
}

func (c *Counter) TotalBytes() uint64 {
	return c.totalBytes.Load()
}

func (c *Counter) markSent(totalBytes uint64) {
	for {
		prev := c.lastSentBytes.Load()
		if totalBytes <= prev {
			return
		}
		if c.lastSentBytes.CompareAndSwap(prev, totalBytes) {
			return
		}
	}
}

func (c *Counter) HasUnsent() bool {
	return c.totalBytes.Load() > c.lastSentBytes.Load()
}

func (c *Counter) AttachToHeartbeat(dmEpoch uint64, message *heartbeatpb.HeartBeatRequest) {
	if message == nil {
		return
	}
	message.DmEpoch = dmEpoch
	bytes := c.TotalBytes()
	message.MeteringBytes = bytes
	c.markSent(bytes)
}
