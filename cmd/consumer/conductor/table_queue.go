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
	"sort"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
)

// queuedDML holds a buffered DMLEvent with its ordering keys.
type queuedDML struct {
	commitTs  uint64
	event     *event.DMLEvent
	partition int32
	rowOrder  uint8
}

// tableQueue holds one table's pending DMLs ordered by (CommitTs, rowOrder).
type tableQueue struct {
	// tableID is the physical table ID owning this queue.
	tableID int64
	// entries holds buffered DMLs sorted monotonically by (commitTs, rowOrder).
	entries []queuedDML
	// dropped counts consumed prefix slots to trigger periodic slice compaction.
	dropped int
	// heapIndex records the index in readyHeap or gatedHeap, or -1 when parked.
	heapIndex int
	// gated is true when this table can split across streams and must wait for effectiveWatermark.
	gated bool
}

type tableHeap []*tableQueue

func (h tableHeap) Len() int { return len(h) }

func queueBefore(a, b *tableQueue) bool {
	if a.entries[0].commitTs != b.entries[0].commitTs {
		return a.entries[0].commitTs < b.entries[0].commitTs
	}

	if a.entries[0].rowOrder != b.entries[0].rowOrder {
		return a.entries[0].rowOrder < b.entries[0].rowOrder
	}

	return a.tableID < b.tableID
}

func (h tableHeap) Less(i, j int) bool {
	return queueBefore(h[i], h[j])
}

func (h tableHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}

func (h *tableHeap) Push(x any) {
	q := x.(*tableQueue)
	q.heapIndex = len(*h)
	*h = append(*h, q)
}

func (h *tableHeap) Pop() any {
	old := *h
	n := len(old)
	q := old[n-1]
	old[n-1] = nil
	q.heapIndex = -1
	*h = old[:n-1]
	return q
}

func rowTypeOrder(rt common.RowType) uint8 {
	switch rt {
	case common.RowTypeDelete:
		return 0
	case common.RowTypeInsert:
		return 2
	default:
		return 1
	}
}

// dmlRowOrder orders same-table, same-CommitTs events when a split UPDATE
// (emitted as separate DELETE and INSERT events) or same-transaction
// DELETE/UPDATE/INSERT pair arrives out of order across partitions or storage
// files. Mixed-row events or standalone UPDATE halves share order 1 and preserve
// arrival order.
func dmlRowOrder(dml *event.DMLEvent) uint8 {
	first := dml.RowTypes[0]
	for _, rt := range dml.RowTypes[1:] {
		if rt != first {
			return 1
		}
	}

	return rowTypeOrder(first)
}

func entryBefore(a, b queuedDML) bool {
	if a.commitTs != b.commitTs {
		return a.commitTs < b.commitTs
	}

	return a.rowOrder < b.rowOrder
}

func insertDMLEntry(entries []queuedDML, item queuedDML) ([]queuedDML, bool) {
	if len(entries) == 0 || !entryBefore(item, entries[len(entries)-1]) {
		return append(entries, item), len(entries) == 0
	}

	index := sort.Search(len(entries), func(i int) bool {
		return entryBefore(item, entries[i])
	})

	return slices.Insert(entries, index, item), index == 0
}

func dmlMemoryBytes(item *event.DMLEvent) int64 {
	return dmlEventOverheadBytes + item.Rows.MemoryUsage()
}
