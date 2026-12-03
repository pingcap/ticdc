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
	"math"
	"slices"
	"time"

	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/tikv/client-go/v2/oracle"
)

const (
	// pauseWatermarkLead pauses streams that run this far ahead of the slowest stream.
	pauseWatermarkLead = 5 * time.Second
	// resumeWatermarkLead resumes paused streams once the slowest stream catches up within this margin.
	resumeWatermarkLead = 2 * time.Second
)

// pacer tracks per-stream resolved watermarks and pauses ahead streams
// when they run far past the slowest stream or a pending DDL barrier.
type pacer struct {
	pauser       source.Pauser
	watermarks   []uint64
	paused       []bool
	pausedCount  int
	global       uint64
	pauseLeadMs  int64
	resumeLeadMs int64
}

func newPacer(reader source.Reader) *pacer {
	count := reader.Partitions()
	p := &pacer{
		watermarks:   make([]uint64, count),
		paused:       make([]bool, count),
		pauseLeadMs:  pauseWatermarkLead.Milliseconds(),
		resumeLeadMs: resumeWatermarkLead.Milliseconds(),
	}
	if pauser, ok := reader.(source.Pauser); ok {
		p.pauser = pauser
	}
	return p
}

// advance records resolved progress for one stream and returns the global watermark.
func (p *pacer) advance(id int32, ts uint64) uint64 {
	if len(p.watermarks) == 0 {
		p.global = max(p.global, ts)
		return p.global
	}

	if int(id) >= len(p.watermarks) {
		return p.global
	}

	p.watermarks[id] = max(p.watermarks[id], ts)

	minTs := uint64(math.MaxUint64)
	for _, resolved := range p.watermarks {
		if resolved == 0 {
			return p.global
		}
		minTs = min(minTs, resolved)
	}

	p.global = max(p.global, minTs)
	return p.global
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

// sync pauses ahead streams that lead the slowest stream or have crossed headDDLTs,
// while never pausing the slowest stream(s) or streams needed to deliver pending schemas.
func (p *pacer) sync(headDDLTs, minWaitingTs uint64) {
	if p.pauser == nil || len(p.watermarks) <= 1 {
		return
	}

	minWatermark := slices.Min(p.watermarks)
	minPhysical := oracle.ExtractPhysical(minWatermark)
	var toPause, toResume []int32
	for id, resolved := range p.watermarks {
		ahead := resolved > minWatermark && (minWaitingTs == 0 || resolved >= minWaitingTs)
		behindDDL := headDDLTs != 0 && resolved > headDDLTs
		leadMs := oracle.ExtractPhysical(resolved) - minPhysical
		if p.paused[id] {
			if !ahead || (minWatermark != 0 && !behindDDL && leadMs <= p.resumeLeadMs) {
				p.paused[id] = false
				p.pausedCount--
				toResume = append(toResume, int32(id))
			}
			continue
		}
		if ahead && (minWatermark == 0 || behindDDL || leadMs >= p.pauseLeadMs) {
			p.paused[id] = true
			p.pausedCount++
			toPause = append(toPause, int32(id))
		}
	}

	if len(toResume) > 0 {
		p.pauser.Resume(toResume)
	}
	if len(toPause) > 0 {
		p.pauser.Pause(toPause)
	}
}
