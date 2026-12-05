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
	// paused records current partition pause state to avoid redundant Pause/Resume calls.
	paused []bool
	// global holds the minimum resolved watermark across all partitions.
	global uint64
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

	if id < 0 || int(id) >= len(p.watermarks) {
		return
	}

	if ts <= p.watermarks[id] {
		return
	}
	p.watermarks[id] = ts
	if minTs := slices.Min(p.watermarks); minTs != 0 {
		p.global = max(p.global, minTs)
	}
}

func (p *pacer) watermark() uint64 {
	return p.global
}

func (p *pacer) min() (int, uint64, bool) {
	if len(p.watermarks) == 0 {
		return 0, 0, false
	}
	minIdx := 0
	minTs := p.watermarks[0]
	for i, resolved := range p.watermarks[1:] {
		if resolved < minTs {
			minIdx = i + 1
			minTs = resolved
		}
	}
	return minIdx, minTs, true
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

func (p *pacer) partitionCount() int {
	return len(p.watermarks)
}

func (p *pacer) partitionWatermark(id int32) uint64 {
	if len(p.watermarks) == 0 {
		return p.global
	}
	if id < 0 || int(id) >= len(p.watermarks) {
		return 0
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
// (lowest ID first) unless needed for schema wakeup or partition-0 DDL progress.
func (p *pacer) sync(pendingBytes int64, maxWaitingTs, ddlGateTargetTs uint64) {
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
		needDDLSource := ddlGateTargetTs != 0 && id == 0 && resolved < ddlGateTargetTs
		wantPause := p.throttling && !behindWaiting && !needDDLSource && (resolved > minWatermark || id != minIdx)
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
