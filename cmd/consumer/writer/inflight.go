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

type inFlightPhysicalTable struct {
	table *inFlightTable
	count int
}

func logicalTableName(info *common.TableInfo) event.SchemaTableName {
	return event.SchemaTableName{SchemaName: info.GetSchemaName(), TableName: info.GetTableName()}
}

func (w *Writer) registerInFlight(dml *event.DMLEvent, partition int32, bytes int64) {
	item := inFlightDML{
		tableID:   dml.PhysicalTableID,
		partition: partition,
		commitTs:  dml.CommitTs,
		bytes:     bytes,
	}
	rows := int64(dml.Len())

	w.mu.Lock()
	w.nextInFlightID++
	id := w.nextInFlightID
	w.inFlight[id] = item
	w.inFlightBytes += item.bytes

	physical := w.inFlightPhysicalTables[item.tableID]
	if physical.table == nil {
		name := logicalTableName(dml.TableInfo)
		physical.table = w.inFlightTables[name]
		if physical.table == nil {
			physical.table = &inFlightTable{schema: dml.TableInfo}
			w.inFlightTables[name] = physical.table
		}
	}
	physical.table.count++
	physical.count++
	w.inFlightPhysicalTables[item.tableID] = physical
	w.mu.Unlock()

	dml.AddPostFlushFunc(func() {
		w.completeInFlight(id, rows)
		codecCommon.ReleaseDMLEventRows(dml)
	})
}

func (w *Writer) completeInFlight(id uint64, rows int64) {
	w.writtenRows.Add(rows)

	w.mu.Lock()
	if item, ok := w.inFlight[id]; ok {
		delete(w.inFlight, id)
		w.inFlightBytes -= item.bytes

		physical := w.inFlightPhysicalTables[item.tableID]
		physical.count--
		if physical.count == 0 {
			delete(w.inFlightPhysicalTables, item.tableID)
		} else {
			w.inFlightPhysicalTables[item.tableID] = physical
		}

		table := physical.table
		table.count--
		if table.count == 0 {
			delete(w.inFlightTables, logicalTableName(table.schema))
		}
	}
	w.mu.Unlock()

	notifyChannel(w.waitCh)
	notifyChannel(w.doneCh)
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
	w.mu.Unlock()

	waitStart := time.Now()
	ticker := time.NewTicker(slowFlushLogInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-w.waitCh:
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

func (w *Writer) snapshotInFlightBounds(needPartitionBounds bool, dst map[tablePartition]uint64) (globalMin uint64, hasInFlight bool) {
	if dst != nil {
		clear(dst)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if len(w.inFlight) == 0 {
		return 0, false
	}

	for _, item := range w.inFlight {
		if globalMin == 0 || item.commitTs < globalMin {
			globalMin = item.commitTs
		}
		if needPartitionBounds {
			key := tablePartition{tableID: item.tableID, partition: item.partition}
			if cur := dst[key]; cur == 0 || item.commitTs < cur {
				dst[key] = item.commitTs
			}
		}
	}
	return globalMin, true
}
