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

package writer

import (
	"context"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"go.uber.org/zap"
)

type inFlightDML struct {
	tableID  int64
	commitTs uint64
	bytes    int64
}

type inFlightTable struct {
	schema *common.TableInfo
	count  int
	minTs  tsMinTracker
}

// tsMinTracker caches the minimum non-zero CommitTs and zero-CommitTs count
// across active in-flight writes under Writer.mu.
type tsMinTracker struct {
	zeroCount int
	minTs     uint64
	minValid  bool
}

func (t *tsMinTracker) add(ts uint64, prevCount int) {
	if ts == 0 {
		t.zeroCount++
		return
	}
	if prevCount == 0 {
		t.minTs = ts
		t.minValid = true
		return
	}
	if t.minValid && ts < t.minTs {
		t.minTs = ts
	}
}

func (t *tsMinTracker) remove(ts uint64, remainingCount int) {
	if remainingCount == 0 {
		t.zeroCount = 0
		t.minTs = 0
		t.minValid = false
		return
	}
	if ts == 0 {
		t.zeroCount--
		if t.zeroCount == 0 {
			t.minValid = false
		}
		return
	}
	if t.minValid && ts == t.minTs {
		t.minValid = false
	}
}

func (w *Writer) registerInFlight(dml *event.DMLEvent, bytes int64) {
	item := inFlightDML{
		tableID:  dml.PhysicalTableID,
		commitTs: dml.CommitTs,
		bytes:    bytes,
	}
	rows := int64(dml.Len())

	w.mu.Lock()
	w.nextInFlightID++
	id := w.nextInFlightID
	prevInFlight := len(w.inFlight)
	w.inFlight[id] = item
	w.inFlightBytes += item.bytes
	w.inFlightMin.add(item.commitTs, prevInFlight)

	table := w.inFlightTables[item.tableID]
	if table == nil {
		table = &inFlightTable{schema: dml.TableInfo}
		w.inFlightTables[item.tableID] = table
	}
	table.minTs.add(item.commitTs, table.count)
	table.count++
	w.mu.Unlock()

	dml.AddPostFlushFunc(func() {
		w.completeInFlight(id, rows)
	})
}

func (w *Writer) completeInFlight(id uint64, rows int64) {
	w.writtenRows.Add(rows)

	w.mu.Lock()
	if item, ok := w.inFlight[id]; ok {
		delete(w.inFlight, id)
		w.inFlightBytes -= item.bytes
		w.inFlightMin.remove(item.commitTs, len(w.inFlight))

		table := w.inFlightTables[item.tableID]
		table.count--
		if table.count <= 0 {
			delete(w.inFlightTables, item.tableID)
		}
		if table.count > 0 {
			table.minTs.remove(item.commitTs, table.count)
		}
	}
	waitCh := w.waitCh
	doneCh := w.doneCh
	w.mu.Unlock()

	notifyChannel(waitCh)
	notifyChannel(doneCh)
}

func notifyChannel(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (w *Writer) waitUntil(ctx context.Context, ready func() bool) error {
	w.mu.Lock()
	if ready() {
		w.mu.Unlock()
		return nil
	}
	waitCh := w.waitCh
	w.mu.Unlock()
	if w.onWait != nil {
		w.onWait()
	}

	waitStart := time.Now()
	ticker := time.NewTicker(slowFlushLogInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-waitCh:
			w.mu.Lock()
			done := ready()
			w.mu.Unlock()
			if done {
				return nil
			}
		case <-ticker.C:
			inFlightEvents, inFlightBytes := w.InFlight()
			log.Warn("consumer waiting for downstream sink flush",
				zap.Int("inFlightEvents", inFlightEvents),
				zap.Int64("inFlightBytes", inFlightBytes),
				zap.Duration("elapsed", time.Since(waitStart)))
		}
	}
}

func (w *Writer) drainInFlight(ctx context.Context) error {
	return w.waitUntil(ctx, func() bool {
		return len(w.inFlight) == 0
	})
}

func (w *Writer) minInFlightCommitTs() (minTs uint64, hasZero, ok bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.inFlight) == 0 {
		return 0, false, false
	}
	if w.inFlightMin.zeroCount > 0 {
		return 0, true, true
	}
	if w.inFlightMin.minValid {
		return w.inFlightMin.minTs, false, true
	}
	for _, item := range w.inFlight {
		if minTs == 0 || item.commitTs < minTs {
			minTs = item.commitTs
		}
	}
	w.inFlightMin.minTs = minTs
	w.inFlightMin.minValid = true
	return minTs, false, true
}

func recordTableBound(bounds map[int64]tableTsBound, tableID int64, commitTs uint64) {
	bound := bounds[tableID]
	if commitTs == 0 {
		bound.hasZero = true
		bound.minTs = 0
		bounds[tableID] = bound
		return
	}
	if !bound.hasZero && (bound.minTs == 0 || commitTs < bound.minTs) {
		bound.minTs = commitTs
		bounds[tableID] = bound
	}
}

func (w *Writer) minInFlightCommitTsByTable(dst map[int64]tableTsBound) {
	clear(dst)

	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.inFlightTables) == 0 {
		return
	}
	needRecompute := false
	for _, table := range w.inFlightTables {
		if table.minTs.zeroCount == 0 && !table.minTs.minValid {
			needRecompute = true
			table.minTs.minTs = 0
		}
	}
	if needRecompute {
		for _, item := range w.inFlight {
			if item.commitTs == 0 {
				continue
			}
			table := w.inFlightTables[item.tableID]
			if table.minTs.zeroCount == 0 && !table.minTs.minValid &&
				(table.minTs.minTs == 0 || item.commitTs < table.minTs.minTs) {
				table.minTs.minTs = item.commitTs
			}
		}
		for _, table := range w.inFlightTables {
			if table.minTs.zeroCount == 0 && !table.minTs.minValid {
				table.minTs.minValid = true
			}
		}
	}
	for tableID, table := range w.inFlightTables {
		bound := tableTsBound{minTs: table.minTs.minTs}
		if table.minTs.zeroCount > 0 {
			bound = tableTsBound{hasZero: true}
		}
		dst[tableID] = bound
	}
}
