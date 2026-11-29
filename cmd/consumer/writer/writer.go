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

// Package writer owns sink delivery: batching, de-duplication and
// checkpoints.
package writer

import (
	"context"
	"encoding/binary"
	"reflect"
	"slices"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/ddl"
	"github.com/pingcap/ticdc/downstreamadapter/sink"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

const slowFlushLogInterval = 30 * time.Second

// Writer owns the downstream sink, batching and checkpoint bookkeeping.
//
// AddDML, WriteDDL, Advance, and Flush are single-goroutine owned by conductor
// (Start only runs the sink loop), so pendingDML entries mutated in AddDML have
// not entered selectBatch/writeBatch yet.
type Writer struct {
	target     sink.Sink
	pendingDML []*event.DMLEvent
	// mutations deduplicates row replays within the active checkpoint window.
	mutations      map[mutationKey]bool
	mutationsLarge bool
	// ddlWrites records DDLs already applied in-process to drop cross-partition replays.
	ddlWrites map[ddl.Key]bool

	watermark   uint64
	pending     uint64
	checkpoint  uint64
	writtenRows int64
	droppedRows int64
}

// mutationKey identifies one logical row mutation in the active dedup window.
type mutationKey struct {
	tableID  int64
	commitTs uint64
	rowType  common.RowType
	handle   string
}

// New creates a writer targeting the configured downstream sink.
func New(ctx context.Context, downstreamURI string, replicaConfig *config.ReplicaConfig) *Writer {
	changefeedID := common.NewChangeFeedIDWithName("consumer", common.DefaultKeyspaceName)
	target, err := sink.New(ctx, &config.ChangefeedConfig{
		ChangefeedID:           changefeedID,
		SinkURI:                downstreamURI,
		SinkConfig:             replicaConfig.Sink,
		CaseSensitive:          util.GetOrZero(replicaConfig.CaseSensitive),
		EnableTableAcrossNodes: util.GetOrZero(replicaConfig.Scheduler.EnableTableAcrossNodes),
	}, changefeedID, common.DefaultKeyspaceID)
	if err != nil {
		log.Panic("consumer downstream sink initialization failed", zap.Error(err))
	}

	return &Writer{
		target:    target,
		mutations: make(map[mutationKey]bool),
		ddlWrites: make(map[ddl.Key]bool),
	}
}

// Start runs the downstream sink until ctx is cancelled.
func (w *Writer) Start(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.target.Run(ctx)
	}()

	var err error
	select {
	case <-ctx.Done():
		// Close also wakes sinks whose input channel is blocked while idle.
		w.target.Close()
		err = <-errCh
	case err = <-errCh:
		w.target.Close()
	}

	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if err != nil {
		log.Error("consumer downstream sink failed", zap.Error(err))
		return err
	}

	log.Panic("consumer downstream sink stopped unexpectedly")
	return nil
}

// Advance records conductor progress used to compute safe checkpoints.
// A zero pending means the conductor has nothing left.
func (w *Writer) Advance(watermark, pending uint64) {
	w.watermark = max(w.watermark, watermark)
	w.pending = pending
}

// Checkpoint returns the last durable checkpoint.
func (w *Writer) Checkpoint() uint64 {
	return w.checkpoint
}

// Stats returns cumulative rows written to the sink and rows dropped as replays.
func (w *Writer) Stats() (writtenRows, droppedRows int64) {
	return w.writtenRows, w.droppedRows
}

// AddDML queues one decoded row, merging it into the table's latest pending
// DMLEvent when CommitTs is non-zero and canMergeDML holds.
func (w *Writer) AddDML(dml *event.DMLEvent) {
	if dml == nil {
		return
	}
	// The MySQL sink routes events through downstreamadapter/sink/mysql/causality,
	// which hashes DispatcherID.GetLow() into conflict keys and uses it as the only
	// key for tables without a primary or unique key. Codecs do not carry the field,
	// so derive a table-scoped value; otherwise same-value rows of different tables
	// collide onto one worker.
	if dml.DispatcherID.IsZero() && dml.PhysicalTableID != 0 {
		dml.DispatcherID = common.DispatcherID{Low: uint64(dml.PhysicalTableID)}
	}
	if dml.CommitTs != 0 {
		// Scan backwards for this table's latest pending event and stop at the
		// first match so an older CommitTs/schema never merges past a newer one.
		for _, prev := range slices.Backward(w.pendingDML) {
			if prev.PhysicalTableID != dml.PhysicalTableID {
				continue
			}
			if canMergeDML(prev, dml) {
				mergeDMLEvent(prev, dml)
				return
			}
			break
		}
	}

	w.pendingDML = append(w.pendingDML, dml)
}

func canMergeDML(prev, dml *event.DMLEvent) bool {
	return prev != nil && dml != nil &&
		prev.CommitTs == dml.CommitTs &&
		prev.DispatcherID == dml.DispatcherID &&
		// mergeDMLEvent appends src.Rows from index 0 and filterRows indexes Rows
		// via PreviousTotalOffset + physicalOffset, which requires standalone chunks.
		prev.PreviousTotalOffset == 0 &&
		dml.PreviousTotalOffset == 0 &&
		sameTableSchema(prev.TableInfo, dml.TableInfo)
}

func mergeDMLEvent(dst, src *event.DMLEvent) {
	dstRowTypeCount := len(dst.RowTypes)
	srcRowTypeCount := len(src.RowTypes)
	if src.Rows != nil && src.Rows.NumRows() > 0 {
		switch dst.Rows {
		case nil:
			dst.Rows = src.Rows
		default:
			dst.Rows.Append(src.Rows, 0, src.Rows.NumRows())
		}
	}
	dst.RowTypes = append(dst.RowTypes, src.RowTypes...)
	dst.RowKeys = appendOptionalDMLValues(dst.RowKeys, src.RowKeys, dstRowTypeCount, srcRowTypeCount)
	// Checksums track logical rows (Length), whereas updates occupy two physical rows.
	dst.Checksum = appendOptionalDMLValues(dst.Checksum, src.Checksum, int(dst.Length), int(src.Length))
	dst.Length += src.Length
	dst.ApproximateSize += src.ApproximateSize
	dst.PostTxnEnqueued = append(dst.PostTxnEnqueued, src.PostTxnEnqueued...)
	dst.PostTxnFlushed = append(dst.PostTxnFlushed, src.PostTxnFlushed...)
}

func appendOptionalDMLValues[T any](dst, src []T, dstCount, srcCount int) []T {
	if len(dst) == 0 && len(src) == 0 {
		return nil
	}
	if len(dst) == 0 {
		dst = make([]T, dstCount)
	}
	if len(src) == 0 {
		src = make([]T, srcCount)
	}
	return append(dst, src...)
}

// WriteDDL drains all pending DML batches before writing block and advances the
// checkpoint. Replays of an already written DDL are skipped.
func (w *Writer) WriteDDL(ctx context.Context, block *event.DDLEvent) error {
	if err := w.flushDML(ctx); err != nil {
		return err
	}

	// Failover can resend an old DDL after a newer one. Query is part of
	// its identity because split DDLs can share the timestamp and table.
	// The global checkpoint covers rows, not DDL visibility: a schema file
	// or Kafka DDL can become visible after progress has passed it, so only
	// the in-process write record can prove it was applied.
	key := ddl.KeyOf(block)
	if w.ddlWrites[key] {
		log.Info("consumer duplicate DDL skipped",
			zap.String("schema", block.SchemaName),
			zap.String("table", block.TableName),
			zap.Uint64("commitTs", block.GetCommitTs()),
			zap.String("query", block.Query))
		w.advanceCheckpoint()
		return nil
	}

	err := context.Cause(ctx)
	if err == nil {
		err = w.target.FlushDMLBeforeBlock(block)
	}
	if err == nil {
		err = w.target.WriteBlockEvent(block)
	}
	if err != nil {
		if ctx.Err() == nil {
			log.Error("consumer DDL write failed",
				zap.String("schema", block.SchemaName),
				zap.String("table", block.TableName),
				zap.Uint64("commitTs", block.GetCommitTs()),
				zap.Error(err))
		}
		return err
	}

	w.ddlWrites[key] = true
	w.advanceCheckpoint()
	return nil
}

func (w *Writer) flushDML(ctx context.Context) error {
	for len(w.pendingDML) != 0 {
		if err := context.Cause(ctx); err != nil {
			return err
		}

		items := w.selectBatch()
		if err := w.writeBatch(ctx, items); err != nil {
			return err
		}

		w.removeDML(items)
	}

	return nil
}

// Flush drains all pending DML batches, waits for sink acceptance, and advances
// the checkpoint.
func (w *Writer) Flush(ctx context.Context) error {
	if err := w.flushDML(ctx); err != nil {
		return err
	}

	w.advanceCheckpoint()
	return nil
}

// selectBatch takes pending events whose table schema consistency allows batching.
func (w *Writer) selectBatch() []*event.DMLEvent {
	blocked := make(map[int64]bool)
	tables := make(map[int64]*event.DMLEvent)
	items := make([]*event.DMLEvent, 0, len(w.pendingDML))

	for _, dml := range w.pendingDML {
		id := dml.PhysicalTableID
		if blocked[id] {
			continue
		}

		if previous := tables[id]; previous != nil && !sameTableSchema(previous.TableInfo, dml.TableInfo) {
			blocked[id] = true
			continue
		}

		tables[id] = dml
		items = append(items, dml)
	}

	return items
}

func (w *Writer) removeDML(items []*event.DMLEvent) {
	remaining := w.pendingDML[:0]

	dropped := 0
	for _, dml := range w.pendingDML {
		if dropped < len(items) && dml == items[dropped] {
			dropped++
			continue
		}

		remaining = append(remaining, dml)
	}

	clear(w.pendingDML[len(remaining):])
	w.pendingDML = remaining
	if len(w.pendingDML) == 0 && cap(w.pendingDML) > 4096 {
		w.pendingDML = nil
	}
}

func sameTableSchema(a, b *common.TableInfo) bool {
	return a == b || (a != nil && b != nil &&
		a.GetUpdateTS() == b.GetUpdateTS() &&
		a.GetSchemaName() == b.GetSchemaName() &&
		a.GetTableName() == b.GetTableName() &&
		reflect.DeepEqual(a.GetColumns(), b.GetColumns()) &&
		reflect.DeepEqual(a.GetIndices(), b.GetIndices()))
}

// writeBatch submits the batch and waits until the sink has flushed every event.
func (w *Writer) writeBatch(ctx context.Context, items []*event.DMLEvent) error {
	var events []*event.DMLEvent
	var dropped []*event.DMLEvent
	for _, dml := range items {
		filtered := w.filterRows(dml)
		if filtered == nil {
			dropped = append(dropped, dml)
			continue
		}

		events = append(events, filtered)
	}

	defer func() {
		for _, dml := range dropped {
			dml.PostFlush()
		}
	}()

	if len(events) == 0 {
		return nil
	}

	flushed := make(chan struct{})
	var remaining atomic.Int64
	remaining.Store(int64(len(events)))

	for _, dml := range events {
		if err := context.Cause(ctx); err != nil {
			return err
		}

		dml.AddPostFlushFunc(func() {
			if remaining.Add(-1) == 0 {
				close(flushed)
			}
		})
		w.target.AddDMLEvent(dml)
	}

	waitStart := time.Now()
	ticker := time.NewTicker(slowFlushLogInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-flushed:
			for _, dml := range events {
				w.writtenRows += int64(dml.Len())
			}
			return nil
		case <-ticker.C:
			log.Warn("consumer waiting for downstream sink flush",
				zap.Int("events", len(events)),
				zap.Int64("remaining", remaining.Load()),
				zap.Duration("elapsed", time.Since(waitStart)))
		}
	}
}

// advanceCheckpoint publishes progress only through events the sink has written.
func (w *Writer) advanceCheckpoint() {
	through := w.watermark
	if w.pending != 0 {
		through = min(w.watermark, w.pending-1)
	}

	previous := w.checkpoint
	w.checkpoint = max(w.checkpoint, through)
	if w.checkpoint > previous && w.target != nil {
		w.target.AddCheckpointTs(w.checkpoint)
	}

	for key := range w.mutations {
		if key.commitTs > 0 && key.commitTs <= w.checkpoint {
			delete(w.mutations, key)
		}
	}
	if len(w.mutations) == 0 && w.mutationsLarge {
		w.mutations = make(map[mutationKey]bool)
		w.mutationsLarge = false
	}
}

// filterRows drops replays covered by durable checkpoints or already written in
// the active window. Rows of a table without a handle cannot be matched by key
// once past checkpoint and pass through.
func (w *Writer) filterRows(dml *event.DMLEvent) *event.DMLEvent {
	if dml.CommitTs == 0 {
		return dml
	}
	if dml.CommitTs <= w.checkpoint {
		w.droppedRows += int64(dml.Len())
		return nil
	}

	if len(dml.TableInfo.GetOrderedHandleKeyColumnIDs()) == 0 {
		return dml
	}

	keep := make([]bool, 0, dml.Len())
	var (
		kept         int
		physicalRows int
	)

	dml.Rewind()
	defer dml.Rewind()

	for row, ok := dml.GetNextRow(); ok; row, ok = dml.GetNextRow() {
		handleRow := row.Row
		if row.RowType != common.RowTypeInsert {
			handleRow = row.PreRow
		}

		var handle []byte
		for _, id := range dml.TableInfo.GetOrderedHandleKeyColumnIDs() {
			offset := dml.TableInfo.MustGetColumnOffsetByID(id)
			value := common.ExtractColVal(&handleRow, dml.TableInfo.GetColumns()[offset], offset)
			if value == nil {
				handle = nil
				break
			}

			valueString := common.ColumnValueString(value)
			handle = binary.AppendUvarint(handle, uint64(len(valueString)))
			handle = append(handle, valueString...)
		}

		retain := true
		if len(handle) != 0 {
			key := mutationKey{
				tableID:  dml.PhysicalTableID,
				commitTs: dml.CommitTs,
				rowType:  row.RowType,
				handle:   string(handle),
			}
			_, exists := w.mutations[key]
			retain = !exists
			if retain {
				w.mutations[key] = true
				if len(w.mutations) > 4096 {
					w.mutationsLarge = true
				}
			}
		}

		keep = append(keep, retain)
		if retain {
			kept++
			physicalRows++
			if row.RowType == common.RowTypeUpdate {
				physicalRows++
			}
		}
	}

	if kept < len(keep) {
		w.droppedRows += int64(len(keep) - kept)
	}
	if kept == len(keep) {
		return dml
	}
	if kept == 0 {
		return nil
	}

	return rebuildDML(dml, keep, physicalRows)
}

func rebuildDML(dml *event.DMLEvent, keep []bool, physicalRows int) *event.DMLEvent {
	filtered := event.NewDMLEvent(dml.DispatcherID, dml.PhysicalTableID, dml.StartTs, dml.CommitTs, dml.TableInfo)
	filtered.Version, filtered.Seq, filtered.Epoch = dml.Version, dml.Seq, dml.Epoch
	filtered.ReplicatingTs, filtered.TableInfoVersion, filtered.ApproximateSize = dml.ReplicatingTs, dml.TableInfoVersion, dml.ApproximateSize
	filtered.Rows = chunk.NewChunkWithCapacity(dml.TableInfo.GetFieldSlice(), physicalRows)
	filtered.AddPostFlushFunc(dml.PostFlush)
	filtered.AddPostEnqueueFunc(dml.PostEnqueue)

	var physicalOffset int
	for index, retain := range keep {
		width := 1
		if dml.RowTypes[physicalOffset] == common.RowTypeUpdate {
			width = 2
		}

		if retain {
			filtered.Rows.Append(dml.Rows, dml.PreviousTotalOffset+physicalOffset, dml.PreviousTotalOffset+physicalOffset+width)
			filtered.RowTypes = append(filtered.RowTypes, dml.RowTypes[physicalOffset:physicalOffset+width]...)
			if len(dml.RowKeys) != 0 {
				filtered.RowKeys = append(filtered.RowKeys, dml.RowKeys[physicalOffset:physicalOffset+width]...)
			}
			if len(dml.Checksum) != 0 {
				filtered.Checksum = append(filtered.Checksum, dml.Checksum[index])
			}
			filtered.Length++
		}

		physicalOffset += width
	}

	return filtered
}
