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
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	tiTypes "github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

type inFlightDML struct {
	tableID   int64
	partition int32
	commitTs  uint64
	bytes     int64
}

type inFlightTable struct {
	schema *common.TableInfo
	count  int
}

type inFlightPartition struct {
	count int
	minTs tsMinTracker
}

// tsMinTracker caches the minimum CommitTs across active in-flight writes under Writer.mu.
type tsMinTracker struct {
	minTs    uint64
	minValid bool
}

func (t *tsMinTracker) add(ts uint64, prevCount int) {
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
		t.minTs = 0
		t.minValid = false
		return
	}
	if t.minValid && ts == t.minTs {
		t.minValid = false
	}
}

func (w *Writer) registerInFlight(dml *event.DMLEvent, partition int32, bytes int64, pooledCap int) {
	item := inFlightDML{
		tableID:   dml.PhysicalTableID,
		partition: partition,
		commitTs:  dml.CommitTs,
		bytes:     bytes,
	}
	partKey := tablePartition{tableID: item.tableID, partition: partition}
	rows := int64(dml.Len())
	var (
		pooledChk    *chunk.Chunk
		pooledFields []*tiTypes.FieldType
	)
	if pooledCap > 0 && dml.Rows != nil && dml.TableInfo != nil {
		pooledChk = dml.Rows
		pooledFields = dml.TableInfo.GetFieldSlice()
	}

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
	table.count++

	part := w.inFlightPartitions[partKey]
	if part == nil {
		part = &inFlightPartition{}
		w.inFlightPartitions[partKey] = part
	}
	part.minTs.add(item.commitTs, part.count)
	part.count++
	w.mu.Unlock()

	dml.AddPostFlushFunc(func() {
		w.completeInFlight(id, rows)
		if pooledChk != nil {
			codecCommon.ReleasePooledRowsChunk(pooledChk, pooledFields, pooledCap)
		}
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
		if table.count == 0 {
			delete(w.inFlightTables, item.tableID)
		}

		partKey := tablePartition{tableID: item.tableID, partition: item.partition}
		part := w.inFlightPartitions[partKey]
		part.count--
		if part.count == 0 {
			delete(w.inFlightPartitions, partKey)
		} else {
			part.minTs.remove(item.commitTs, part.count)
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

func recordPartitionMinTs(bounds map[tablePartition]uint64, key tablePartition, commitTs uint64) {
	if prev := bounds[key]; prev == 0 || commitTs < prev {
		bounds[key] = commitTs
	}
}

func (w *Writer) snapshotInFlightBounds(needPartitionBounds bool, dst map[tablePartition]uint64) (globalMin uint64, hasInFlight bool) {
	if dst != nil {
		clear(dst)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.inFlight) == 0 {
		return 0, false
	}

	needGlobalScan := !w.inFlightMin.minValid
	needPartScan := false
	if needPartitionBounds {
		for _, part := range w.inFlightPartitions {
			if !part.minTs.minValid {
				needPartScan = true
				part.minTs.minTs = 0
			}
		}
	}

	if needGlobalScan || needPartScan {
		for _, item := range w.inFlight {
			if needGlobalScan && (globalMin == 0 || item.commitTs < globalMin) {
				globalMin = item.commitTs
			}
			if needPartScan {
				part := w.inFlightPartitions[tablePartition{tableID: item.tableID, partition: item.partition}]
				if !part.minTs.minValid && (part.minTs.minTs == 0 || item.commitTs < part.minTs.minTs) {
					part.minTs.minTs = item.commitTs
				}
			}
		}
		if needGlobalScan {
			w.inFlightMin.minTs = globalMin
			w.inFlightMin.minValid = true
		}
		if needPartScan {
			for _, part := range w.inFlightPartitions {
				if !part.minTs.minValid {
					part.minTs.minValid = true
				}
			}
		}
	}

	if needPartitionBounds {
		for key, part := range w.inFlightPartitions {
			dst[key] = part.minTs.minTs
		}
	}
	return w.inFlightMin.minTs, true
}
