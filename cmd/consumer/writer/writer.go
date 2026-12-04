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
	"net/url"
	"reflect"
	"slices"
	"sync"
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

const (
	slowFlushLogInterval    = 30 * time.Second
	defaultMaxInFlightBytes = 32 << 20
	// mutationEntryOverheadBytes approximates per-entry heap cost in Writer.mutations
	// (mutationKey struct + Go map bucket slot and handle string header).
	mutationEntryOverheadBytes int64 = 96
)

// Writer owns the downstream sink, async submission, de-duplication, and checkpoints.
//
// AddDML, WriteDDL, Advance, Flush, Drain, SyncCheckpoint, and pendingDML are
// single-goroutine owned by conductor (Start runs only the sink loop), while
// PostFlush callbacks complete asynchronously on sink goroutines and synchronize
// in-flight state via mu and writtenRows.
type Writer struct {
	target     sink.Sink
	pendingDML []*event.DMLEvent
	// mutations deduplicates row replays within the active checkpoint window.
	mutations map[mutationKey]struct{}
	// ddlWrites records DDLs already applied in-process to drop cross-partition replays.
	ddlWrites map[ddl.Key]struct{}

	watermark        uint64
	pending          uint64
	checkpoint       uint64
	writtenRows      atomic.Int64
	droppedRows      int64
	maxInFlightBytes int64
	onWait           func()
	minMutationTs    uint64
	mutationBytes    int64

	mu             sync.Mutex
	nextInFlightID uint64
	inFlight       map[uint64]inFlightDML
	inFlightTables map[int64]*inFlightTable
	inFlightBytes  int64
	waitCh         chan struct{}
	doneCh         chan struct{}
}

type inFlightDML struct {
	tableID  int64
	commitTs uint64
	bytes    int64
}

type inFlightTable struct {
	schema *common.TableInfo
	count  int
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
	uri, err := url.Parse(downstreamURI)
	if err != nil {
		log.Panic("consumer downstream URI parsing failed", zap.Error(util.MaskSensitiveDataInURLError(err)))
	}
	scheme := config.GetScheme(uri)
	switch scheme {
	case config.MySQLScheme, config.MySQLSSLScheme, config.TiDBScheme, config.TiDBSSLScheme, config.BlackHoleScheme:
	default:
		log.Panic("consumer downstream scheme is unsupported", zap.String("scheme", scheme))
	}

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

	return newWithSink(target)
}

// NewWithSink creates a writer backed by target, intended for tests.
func NewWithSink(target sink.Sink) *Writer {
	return newWithSink(target)
}

func newWithSink(target sink.Sink) *Writer {
	return &Writer{
		target:         target,
		mutations:      make(map[mutationKey]struct{}),
		ddlWrites:      make(map[ddl.Key]struct{}),
		inFlight:       make(map[uint64]inFlightDML),
		inFlightTables: make(map[int64]*inFlightTable),
		waitCh:         make(chan struct{}, 1),
		doneCh:         make(chan struct{}, 1),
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

// Done returns a signal channel triggered when in-flight DMLs finish flushing.
func (w *Writer) Done() <-chan struct{} {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.initInFlightLocked()
	return w.doneCh
}

// SyncCheckpoint recomputes the durable checkpoint after async completions.
func (w *Writer) SyncCheckpoint() {
	w.advanceCheckpoint()
}

// Drain submits pending DMLs, waits for all in-flight DMLs to finish flushing,
// and advances the checkpoint.
func (w *Writer) Drain(ctx context.Context) error {
	if err := w.submitPendingDML(ctx); err != nil {
		return err
	}
	if err := w.drainInFlight(ctx); err != nil {
		return err
	}
	w.advanceCheckpoint()
	return nil
}

// InFlight returns the current number of in-flight DML events and bytes.
func (w *Writer) InFlight() (events int, bytes int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.inFlight), w.inFlightBytes
}

// Stats returns cumulative rows written to the sink and rows dropped as replays.
// Callers must invoke Stats from the single goroutine owning Writer because
// droppedRows is not synchronized.
func (w *Writer) Stats() (writtenRows, droppedRows int64) {
	return w.writtenRows.Load(), w.droppedRows
}

// MutationStats returns the active dedup key count and its estimated heap bytes.
// Callers must invoke MutationStats from the single goroutine owning Writer.
func (w *Writer) MutationStats() (count int, bytes int64) {
	return len(w.mutations), w.mutationBytes
}

func mutationEntryBytes(key mutationKey) int64 {
	return mutationEntryOverheadBytes + int64(len(key.handle))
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

// WriteDDL drains all pending and in-flight DML events before writing block and
// advances the checkpoint. Replays of an already written DDL are skipped.
func (w *Writer) WriteDDL(ctx context.Context, block *event.DDLEvent) error {
	if err := w.submitPendingDML(ctx); err != nil {
		return err
	}
	if err := w.drainInFlight(ctx); err != nil {
		return err
	}

	// Failover can resend an old DDL after a newer one. Query is part of
	// its identity because split DDLs can share the timestamp and table.
	// The global checkpoint covers rows, not DDL visibility: a schema file
	// or Kafka DDL can become visible after progress has passed it, so only
	// the in-process write record can prove it was applied.
	key := ddl.KeyOf(block)
	if _, ok := w.ddlWrites[key]; ok {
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

	w.ddlWrites[key] = struct{}{}
	w.advanceCheckpoint()
	return nil
}

// Flush submits all pending DMLs asynchronously within in-flight limits and
// advances the checkpoint through finished writes.
func (w *Writer) Flush(ctx context.Context) error {
	if err := w.submitPendingDML(ctx); err != nil {
		return err
	}

	w.advanceCheckpoint()
	return nil
}

func (w *Writer) initInFlightLocked() {
	if w.inFlight == nil {
		w.inFlight = make(map[uint64]inFlightDML)
	}
	if w.inFlightTables == nil {
		w.inFlightTables = make(map[int64]*inFlightTable)
	}
	if w.waitCh == nil {
		w.waitCh = make(chan struct{}, 1)
	}
	if w.doneCh == nil {
		w.doneCh = make(chan struct{}, 1)
	}
}

func (w *Writer) inFlightLimit() int64 {
	if w.maxInFlightBytes > 0 {
		return w.maxInFlightBytes
	}
	return defaultMaxInFlightBytes
}

func dmlBytes(dml *event.DMLEvent) int64 {
	var size int64
	if dml.Rows != nil {
		size = dml.Rows.MemoryUsage()
	}
	return max(size, dml.ApproximateSize, 1)
}

func (w *Writer) submitPendingDML(ctx context.Context) error {
	if len(w.pendingDML) == 0 {
		return nil
	}

	submitted := 0
	defer func() {
		if submitted == 0 {
			return
		}
		if submitted == len(w.pendingDML) {
			clear(w.pendingDML)
			w.pendingDML = nil
			return
		}
		remaining := copy(w.pendingDML, w.pendingDML[submitted:])
		clear(w.pendingDML[remaining:])
		w.pendingDML = w.pendingDML[:remaining]
	}()

	for _, dml := range w.pendingDML {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if err := w.submitDML(ctx, dml); err != nil {
			return err
		}
		submitted++
	}

	return nil
}

func (w *Writer) submitDML(ctx context.Context, dml *event.DMLEvent) error {
	limit := w.inFlightLimit()
	incomingBytes := dmlBytes(dml)
	if err := w.waitUntil(ctx, func() bool {
		table := w.inFlightTables[dml.PhysicalTableID]
		schemaReady := table == nil || sameTableSchema(table.schema, dml.TableInfo)
		// Allow one event when empty so a large transaction never deadlocks.
		capacityReady := len(w.inFlight) == 0 || w.inFlightBytes+incomingBytes <= limit
		return schemaReady && capacityReady
	}); err != nil {
		return err
	}

	filtered := w.filterRows(dml)
	if filtered == nil {
		dml.PostFlush()
		return nil
	}

	w.registerInFlight(filtered)
	w.target.AddDMLEvent(filtered)
	return nil
}

func (w *Writer) registerInFlight(dml *event.DMLEvent) {
	item := inFlightDML{
		tableID:  dml.PhysicalTableID,
		commitTs: dml.CommitTs,
		bytes:    dmlBytes(dml),
	}
	rows := int64(dml.Len())

	w.mu.Lock()
	w.initInFlightLocked()
	w.nextInFlightID++
	id := w.nextInFlightID
	w.inFlight[id] = item
	w.inFlightBytes += item.bytes
	table := w.inFlightTables[item.tableID]
	if table == nil {
		table = &inFlightTable{schema: dml.TableInfo}
		w.inFlightTables[item.tableID] = table
	}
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
		if table := w.inFlightTables[item.tableID]; table != nil {
			table.count--
			if table.count <= 0 {
				delete(w.inFlightTables, item.tableID)
			}
		}
	}
	waitCh := w.waitCh
	doneCh := w.doneCh
	w.mu.Unlock()

	notifyChannel(waitCh)
	notifyChannel(doneCh)
}

func notifyChannel(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (w *Writer) waitUntil(ctx context.Context, ready func() bool) error {
	w.mu.Lock()
	w.initInFlightLocked()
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
	for _, item := range w.inFlight {
		if item.commitTs == 0 {
			return 0, true, true
		}
		if minTs == 0 || item.commitTs < minTs {
			minTs = item.commitTs
		}
	}
	return minTs, false, true
}

func sameTableSchema(a, b *common.TableInfo) bool {
	return a == b || (a != nil && b != nil &&
		a.GetUpdateTS() == b.GetUpdateTS() &&
		a.GetSchemaName() == b.GetSchemaName() &&
		a.GetTableName() == b.GetTableName() &&
		reflect.DeepEqual(a.GetColumns(), b.GetColumns()) &&
		reflect.DeepEqual(a.GetIndices(), b.GetIndices()))
}

// advanceCheckpoint publishes progress only through events the sink has written.
func (w *Writer) advanceCheckpoint() {
	through := w.watermark
	if w.pending != 0 {
		through = min(through, w.pending-1)
	}
	for _, dml := range w.pendingDML {
		if dml.CommitTs == 0 {
			return
		}
		through = min(through, dml.CommitTs-1)
	}
	if minTs, hasZero, ok := w.minInFlightCommitTs(); ok {
		if hasZero {
			return
		}
		through = min(through, minTs-1)
	}

	previous := w.checkpoint
	w.checkpoint = max(w.checkpoint, through)
	if w.checkpoint <= previous {
		return
	}
	if w.target != nil {
		w.target.AddCheckpointTs(w.checkpoint)
	}

	if len(w.mutations) == 0 || w.checkpoint < w.minMutationTs {
		return
	}
	var nextMin uint64
	for key := range w.mutations {
		if key.commitTs <= w.checkpoint {
			delete(w.mutations, key)
			w.mutationBytes -= mutationEntryBytes(key)
			continue
		}
		if nextMin == 0 || key.commitTs < nextMin {
			nextMin = key.commitTs
		}
	}
	w.minMutationTs = nextMin
	if len(w.mutations) == 0 {
		w.mutations = make(map[mutationKey]struct{})
		w.mutationBytes = 0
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
				w.mutations[key] = struct{}{}
				w.mutationBytes += mutationEntryBytes(key)
				if w.minMutationTs == 0 || key.commitTs < w.minMutationTs {
					w.minMutationTs = key.commitTs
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
