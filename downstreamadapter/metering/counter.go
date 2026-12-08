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

// Counter tracks monotonically increasing flushed traffic bytes for one
// changefeed DispatcherManager instance.
type Counter struct {
	totalBytes    atomic.Uint64
	lastSentBytes atomic.Uint64
}

// Add adds flushed effective bytes to the cumulative counter.
func (c *Counter) Add(bytes uint64) {
	c.totalBytes.Add(bytes)
}

// TotalBytes returns the cumulative metered bytes flushed so far.
func (c *Counter) TotalBytes() uint64 {
	return c.totalBytes.Load()
}

// MarkSent records that cumulative bytes up to totalBytes have been placed on a
// heartbeat toward the maintainer.
func (c *Counter) MarkSent(totalBytes uint64) {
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

// HasUnsent reports whether new metered bytes were flushed since the last heartbeat.
func (c *Counter) HasUnsent() bool {
	return c.totalBytes.Load() > c.lastSentBytes.Load()
}

// AttachToHeartbeat populates (dm_epoch, metering_bytes) on an outgoing
// HeartBeatRequest and advances the high-water mark of sent bytes.
func (c *Counter) AttachToHeartbeat(dmEpoch uint64, message *heartbeatpb.HeartBeatRequest) {
	if message == nil {
		return
	}
	message.DmEpoch = dmEpoch
	bytes := c.TotalBytes()
	message.MeteringBytes = bytes
	c.MarkSent(bytes)
}
