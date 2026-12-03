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

	"github.com/pingcap/ticdc/cmd/consumer/source"
)

const (
	// pausePendingBytes enables stream pacing once buffered memory in conductor
	// reaches this threshold, avoiding pause/resume churn during steady-state traffic.
	pausePendingBytes int64 = 1 << 30
	// resumePendingBytes disables stream pacing once buffered memory drains to
	// this threshold (hysteresis to avoid oscillation).
	resumePendingBytes int64 = 512 << 20
)

// pacer tracks per-stream resolved watermarks and pauses streams that cannot
// currently advance delivery when buffered memory exceeds high-water marks.
type pacer struct {
	pauser     source.Pauser
	watermarks []uint64
	paused     []bool
	global     uint64
	throttling bool
}

func newPacer(reader source.Reader) *pacer {
	count := reader.Partitions()
	p := &pacer{
		watermarks: make([]uint64, count),
		paused:     make([]bool, count),
	}
	if pauser, ok := reader.(source.Pauser); ok {
		p.pauser = pauser
	}
	return p
}

// advance records resolved progress for one stream and updates the global watermark.
func (p *pacer) advance(id int32, ts uint64) {
	if len(p.watermarks) == 0 {
		p.global = max(p.global, ts)
		return
	}

	if int(id) >= len(p.watermarks) {
		return
	}

	p.watermarks[id] = max(p.watermarks[id], ts)

	minTs := uint64(math.MaxUint64)
	for _, resolved := range p.watermarks {
		if resolved == 0 {
			return
		}
		minTs = min(minTs, resolved)
	}

	p.global = max(p.global, minTs)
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

// sync pauses streams that cannot currently advance watermark or schema wakeup
// while throttling is active, and resumes streams needed to advance progress or
// when buffered memory drains below the low-water mark.
func (p *pacer) sync(pendingBytes int64, minWaitingTs uint64) {
	if p.pauser == nil || len(p.watermarks) <= 1 {
		return
	}

	if !p.throttling {
		if pendingBytes < pausePendingBytes {
			return
		}
		p.throttling = true
	} else if pendingBytes <= resumePendingBytes {
		p.throttling = false
	}

	_, minWatermark, _ := p.min()
	var toPause, toResume []int32
	for id, resolved := range p.watermarks {
		canAdvance := !p.throttling || resolved == minWatermark || (minWaitingTs != 0 && resolved < minWaitingTs)
		if p.paused[id] {
			if canAdvance {
				p.paused[id] = false
				toResume = append(toResume, int32(id))
			}
			continue
		}
		if !canAdvance {
			p.paused[id] = true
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
