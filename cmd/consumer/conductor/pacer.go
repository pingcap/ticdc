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

package conductor

import (
	"slices"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"go.uber.org/zap"
)

const (
	// pausePendingBytes forms the default high-water mark for buffered memory before
	// pausing faster partitions; resume occurs at pausePendingBytes / 2.
	pausePendingBytes int64 = 1 << 30
)

// pacer tracks per-stream resolved watermarks and pauses streams that cannot
// currently advance delivery when buffered memory exceeds high-water marks.
type pacer struct {
	// pauser controls partition Pause/Resume on MQ readers (nil for Storage/tests).
	pauser source.Pauser
	// watermarks tracks the latest ResolvedTs per partition (empty when unpartitioned).
	watermarks []uint64
	// wmGen increments each time the corresponding partition watermark advances.
	wmGen []uint64
	// anyWMGen increments whenever any partition watermark advances.
	anyWMGen uint64
	// paused records current partition pause state to avoid redundant Pause/Resume calls.
	paused []bool
	// global holds the minimum resolved watermark across all partitions.
	global uint64
	// minIdx caches the lowest index holding the minimum watermark across streams.
	minIdx int
	// pauseBytes is the memory high-water mark that enables throttling.
	pauseBytes int64
	// resumeBytes is the memory low-water mark (pauseBytes / 2) that disables throttling.
	resumeBytes int64
	// throttling tracks active hysteresis state between pauseBytes and resumeBytes.
	throttling bool
}

func newPacer(reader source.Reader, pauseBytes int64) *pacer {
	if pauseBytes <= 0 {
		pauseBytes = pausePendingBytes
	}
	count := reader.Partitions()
	p := &pacer{
		watermarks:  make([]uint64, count),
		wmGen:       make([]uint64, count),
		paused:      make([]bool, count),
		pauseBytes:  pauseBytes,
		resumeBytes: pauseBytes / 2,
	}
	if pauser, ok := reader.(source.Pauser); ok {
		p.pauser = pauser
	}
	return p
}

// advance records resolved progress for one stream and updates the global watermark.
func (p *pacer) advance(id int32, ts uint64) {
	if len(p.watermarks) == 0 {
		if ts > p.global {
			p.global = ts
		}
		return
	}

	if ts <= p.watermarks[id] {
		return
	}
	p.watermarks[id] = ts
	p.wmGen[id]++
	p.anyWMGen++
	if int(id) != p.minIdx {
		return
	}
	minTs := slices.Min(p.watermarks)
	p.minIdx = slices.Index(p.watermarks, minTs)
	if minTs != 0 {
		p.global = max(p.global, minTs)
	}
}

func (p *pacer) min() (int, uint64, bool) {
	if len(p.watermarks) == 0 {
		return 0, 0, false
	}
	return p.minIdx, p.watermarks[p.minIdx], true
}

func (p *pacer) pausedCount() int {
	count := 0
	for _, paused := range p.paused {
		if paused {
			count++
		}
	}
	return count
}

func (p *pacer) partitionWatermark(id int32) uint64 {
	if len(p.watermarks) == 0 {
		return p.global
	}
	return p.watermarks[id]
}

func (p *pacer) updateThrottling(pendingBytes int64) bool {
	if !p.throttling {
		if pendingBytes < p.pauseBytes {
			return false
		}
		p.throttling = true
		log.Info("consumer pacer throttling enabled",
			zap.Int64("pendingBytes", pendingBytes),
			zap.Int64("pausePendingBytes", p.pauseBytes),
			zap.Int64("resumePendingBytes", p.resumeBytes))
		return true
	}

	if pendingBytes <= p.resumeBytes {
		p.throttling = false
		log.Info("consumer pacer throttling disabled",
			zap.Int64("pendingBytes", pendingBytes),
			zap.Int64("resumePendingBytes", p.resumeBytes))
	}
	return true
}

// sync pauses streams that cannot currently advance watermark or schema wakeup
// (using maxWaitingTs so streams with resolved <= maxWaitingTs stay active to
// deliver its DDL) while throttling is active, and resumes streams needed to
// advance progress or when buffered memory drains below resumePendingBytes.
// Under throttling, tied minimum-watermark streams advance one at a time
// (lowest ID first) unless needed for schema wakeup.
func (p *pacer) sync(pendingBytes int64, maxWaitingTs uint64) {
	if p.pauser == nil {
		return
	}
	if !p.updateThrottling(pendingBytes) {
		return
	}

	minIdx, minWatermark, _ := p.min()
	var toPause, toResume []int32
	for id, resolved := range p.watermarks {
		behindWaiting := maxWaitingTs != 0 && resolved <= maxWaitingTs
		wantPause := p.throttling && !behindWaiting && (resolved > minWatermark || id != minIdx)
		if p.paused[id] == wantPause {
			continue
		}
		p.paused[id] = wantPause
		if wantPause {
			toPause = append(toPause, int32(id))
			continue
		}
		toResume = append(toResume, int32(id))
	}

	if len(toResume) > 0 {
		p.pauser.Resume(toResume)
	}
	if len(toPause) > 0 {
		p.pauser.Pause(toPause)
	}
}
