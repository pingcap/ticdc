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

	"github.com/pingcap/ticdc/cmd/consumer/source"
)

const (
	// pausePendingBytes and resumePendingBytes form a soft hysteresis band tuned
	// for multi-GiB consumer pods: Pause stops new broker fetches while already-fetched
	// batches in franz-go and decode queues finish draining.
	pausePendingBytes  int64 = 1 << 30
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

	if !p.throttling {
		if pendingBytes < pausePendingBytes {
			return
		}
		p.throttling = true
	} else if pendingBytes <= resumePendingBytes {
		p.throttling = false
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
		} else {
			toResume = append(toResume, int32(id))
		}
	}

	if len(toResume) > 0 {
		p.pauser.Resume(toResume)
	}
	if len(toPause) > 0 {
		p.pauser.Pause(toPause)
	}
}
