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
	"context"
	"slices"
	"sort"
	"sync"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"go.uber.org/zap"
)

// sourcePosition is one confirmable input position on a source partition.
type sourcePosition struct {
	// through is the highest CommitTs covered up to this position.
	through uint64
	// pos holds the transport-specific confirmation coordinates (Kafka offset, Pulsar ID).
	pos source.AckPosition
}

type readyAck struct {
	partition int32
	count     int
	pos       source.AckPosition
}

// confirmTracker coordinates confirmable per-partition input positions across
// Conductor's run goroutine and the background acknowledgement goroutine.
type confirmTracker struct {
	// acker commits transport offsets/messages when checkpoints advance.
	acker source.Acker
	// mu guards positions and checkpoint shared with the confirm goroutine.
	mu sync.Mutex
	// positions queues confirmable source positions per partition in commit order.
	positions map[int32][]sourcePosition
	// checkpoint holds the latest durable checkpoint eligible for external ack.
	checkpoint uint64
	// confirmable wakes the confirm goroutine when positions or checkpoint advance.
	confirmable chan struct{}
}

func newConfirmTracker(acker source.Acker) confirmTracker {
	return confirmTracker{
		acker:       acker,
		positions:   make(map[int32][]sourcePosition),
		confirmable: make(chan struct{}, 1),
	}
}

// record registers a confirmable source position once its decoded events have
// been accepted and flushed.
func (t *confirmTracker) record(marker uint64, partition int32, confirmable bool, pos source.AckPosition) {
	if t.acker == nil || !confirmable {
		return
	}

	t.mu.Lock()
	pending := t.positions[partition]
	through := marker
	if n := len(pending); n != 0 {
		if through <= pending[n-1].through && (t.checkpoint == 0 || pending[n-1].through > t.checkpoint) {
			pending[n-1].pos = pos
			t.mu.Unlock()
			notifyConfirmation(t.confirmable)
			return
		}
		through = max(through, pending[n-1].through)
	}
	t.positions[partition] = append(pending, sourcePosition{through: through, pos: pos})
	t.mu.Unlock()

	notifyConfirmation(t.confirmable)
}

// observeCheckpoint publishes a durable checkpoint and wakes the confirm loop.
func (t *confirmTracker) observeCheckpoint(checkpoint uint64) {
	t.mu.Lock()
	if t.checkpoint == checkpoint {
		t.mu.Unlock()
		return
	}
	t.checkpoint = checkpoint
	t.mu.Unlock()

	notifyConfirmation(t.confirmable)
}

func (t *confirmTracker) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-t.confirmable:
			t.mu.Lock()
			checkpoint := t.checkpoint
			t.mu.Unlock()
			if checkpoint == 0 {
				continue
			}

			t.ackPositions(ctx, checkpoint)
		}
	}
}

// ackPositions acknowledges the checkpoint-covered prefix of every partition.
// Superseded prefix entries are dropped immediately, while the final covered
// position remains queued until subsequent watermark progress or incoming
// positions re-trigger confirmation if acknowledgement fails before shutdown.
func (t *confirmTracker) ackPositions(ctx context.Context, checkpoint uint64) {
	if t.acker == nil {
		return
	}

	t.mu.Lock()
	var ready []readyAck
	for partition, pending := range t.positions {
		count := sort.Search(len(pending), func(i int) bool {
			return pending[i].through > checkpoint
		})
		if count > 0 {
			ready = append(ready, readyAck{
				partition: partition,
				count:     count,
				pos:       pending[count-1].pos,
			})
		}
	}
	t.mu.Unlock()

	for _, item := range ready {
		if err := t.acker.Ack(ctx, item.pos); err != nil {
			if ctx.Err() == nil {
				log.Warn("consumer input confirmation failed", zap.Error(err))
				t.dropPositions(item.partition, item.count-1)
			}
			continue
		}

		t.dropPositions(item.partition, item.count)
	}
}

func (t *confirmTracker) dropPositions(partition int32, count int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	pending := t.positions[partition]
	if count <= 0 {
		return
	}

	pending = slices.Delete(pending, 0, count)
	if cap(pending) > 1024 && len(pending)*4 < cap(pending) {
		if len(pending) == 0 {
			pending = nil
		} else {
			pending = slices.Clone(pending)
		}
	}
	t.positions[partition] = pending
}

func notifyConfirmation(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
