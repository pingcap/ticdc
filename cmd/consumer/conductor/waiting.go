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
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/sink/codec/simple"
)

// waitingSchemaKey identifies the schema version a parked Simple DML needs.
type waitingSchemaKey struct {
	schema  string
	table   string
	version uint64
}

// waitingDML retains a parked Simple DML with its source position for
// post-decode partition validation and panic diagnostics once woken.
type waitingDML struct {
	pending   *simple.PendingMessage
	partition int32
	offset    int64
	bytes     int64
}

// waitingBuffer parks Simple DMLs whose schema version has not arrived yet.
// Owned exclusively by Conductor's run goroutine.
type waitingBuffer struct {
	// items parks raw Simple DMLs keyed by (schema, table, TableVersion).
	items map[waitingSchemaKey][]waitingDML
	// tables maintains reference counts of parked rows per logical table.
	tables map[event.SchemaTableName]int
	// count totals all parked Simple row messages across all schemas.
	count int
	// minTs stores the earliest CommitTs across parked items to cap effectiveWatermark.
	minTs uint64
	// maxTs stores the latest CommitTs across parked items to exempt stalled partitions in pacer.
	maxTs uint64
}

func newWaitingBuffer() waitingBuffer {
	return waitingBuffer{
		items:  make(map[waitingSchemaKey][]waitingDML),
		tables: make(map[event.SchemaTableName]int),
	}
}

func (w *waitingBuffer) park(pending *simple.PendingMessage, partition int32, offset int64) (itemBytes int64, prevTableWaiting int) {
	itemBytes = max(pending.Bytes*waitingDMLHeapFactor, waitingDMLMinBytes)
	key := waitingSchemaKey{
		schema:  pending.Schema,
		table:   pending.Table,
		version: pending.SchemaVersion,
	}
	w.items[key] = append(w.items[key], waitingDML{
		pending:   pending,
		partition: partition,
		offset:    offset,
		bytes:     itemBytes,
	})
	tk := event.SchemaTableName{SchemaName: pending.Schema, TableName: pending.Table}
	prevTableWaiting = w.tables[tk]
	w.tables[tk] = prevTableWaiting + 1
	w.count++
	if w.minTs == 0 || pending.CommitTs < w.minTs {
		w.minTs = pending.CommitTs
	}
	if pending.CommitTs > w.maxTs {
		w.maxTs = pending.CommitTs
	}
	return itemBytes, prevTableWaiting
}

func (w *waitingBuffer) wake(info *common.TableInfo) ([]waitingDML, int64) {
	if w.count == 0 || info == nil {
		return nil, 0
	}

	key := waitingSchemaKey{
		schema:  info.TableName.Schema,
		table:   info.TableName.Table,
		version: info.GetUpdateTS(),
	}
	items := w.items[key]
	if len(items) == 0 {
		return nil, 0
	}

	delete(w.items, key)
	tk := event.SchemaTableName{SchemaName: info.TableName.Schema, TableName: info.TableName.Table}
	remaining := w.tables[tk] - len(items)
	w.tables[tk] = remaining
	if remaining == 0 {
		delete(w.tables, tk)
	}
	w.count -= len(items)

	var freedBytes int64
	hitBound := false
	for _, item := range items {
		freedBytes += item.bytes
		ts := item.pending.CommitTs
		if ts == w.minTs || ts == w.maxTs {
			hitBound = true
		}
	}
	if w.count == 0 {
		w.minTs = 0
		w.maxTs = 0
	} else if hitBound {
		w.recomputeBounds()
	}
	return items, freedBytes
}

func (w *waitingBuffer) hasTable(info *common.TableInfo) bool {
	if w.count == 0 {
		return false
	}
	return w.tables[event.SchemaTableName{SchemaName: info.GetSchemaName(), TableName: info.GetTableName()}] > 0
}

func (w *waitingBuffer) recomputeBounds() {
	var minTs, maxTs uint64
	for _, items := range w.items {
		for _, item := range items {
			ts := item.pending.CommitTs
			if minTs == 0 || ts < minTs {
				minTs = ts
			}
			if ts > maxTs {
				maxTs = ts
			}
		}
	}
	w.minTs = minTs
	w.maxTs = maxTs
}
