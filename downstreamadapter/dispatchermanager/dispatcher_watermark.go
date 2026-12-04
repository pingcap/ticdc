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

package dispatchermanager

import (
	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/heartbeatpb"
)

// getStatusWatermark combines the periodic aggregate with progress bounds for
// newly added/activated dispatchers. Both the generation and its bounds must be
// read together before Working statuses can release scheduling constraints.
// A nil result rejects a status whose generation was not allocated by this map.
func getStatusWatermark[T dispatcher.Dispatcher](
	cached *Watermark, dispatchers *DispatcherMap[T], requiredSeq uint64,
) *heartbeatpb.Watermark {
	if dispatchers == nil {
		watermark := cached.Get()
		if requiredSeq > watermark.Seq {
			return nil
		}
		return watermark
	}
	dispatchers.watermarkMu.Lock()
	defer dispatchers.watermarkMu.Unlock()
	if requiredSeq > dispatchers.seq.Load() {
		return nil
	}
	return dispatchers.mergePendingWatermark(cached.Get())
}

// mergePendingWatermark returns an immutable snapshot and requires watermarkMu.
func (d *DispatcherMap[T]) mergePendingWatermark(base *heartbeatpb.Watermark) *heartbeatpb.Watermark {
	watermark := *base
	watermark.UpdateMin(d.pendingWatermark)
	watermark.Seq = d.seq.Load()
	return &watermark
}

// beginWatermarkScan preserves pre-scan bounds in the cache before resetting
// pendingWatermark. Status heartbeats can keep using that cache during the scan;
// additions/activations during the scan accumulate separately in pendingWatermark.
// Like lifecycle cleanup, periodic watermark scans are serialized by the caller.
func (d *DispatcherMap[T]) beginWatermarkScan(cached *Watermark) {
	d.watermarkMu.Lock()
	defer d.watermarkMu.Unlock()
	cached.Set(d.mergePendingWatermark(cached.Get()))
	d.pendingWatermark = *heartbeatpb.NewMaxWatermark()
}

// finishWatermarkScan covers dispatchers missed by the unlocked scan without
// retrying it. Their bounds can be retired by the next periodic scan, allowing
// progress to advance even when there are no further status changes.
func (d *DispatcherMap[T]) finishWatermarkScan(cached *Watermark, scanned *heartbeatpb.Watermark) *heartbeatpb.Watermark {
	d.watermarkMu.Lock()
	defer d.watermarkMu.Unlock()
	watermark := d.mergePendingWatermark(scanned)
	cached.Set(watermark)
	d.pendingWatermark = *heartbeatpb.NewMaxWatermark()
	return watermark
}
