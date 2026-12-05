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
	"hash/maphash"
	"maps"
	"net/url"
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
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

const (
	slowFlushLogInterval    = 30 * time.Second
	defaultMaxInFlightBytes = 32 << 20
	// mutationEntryOverheadBytes approximates per-entry heap cost in Writer.tableMutations
	// (pointer-free 24B mutationKey struct + Swiss-table load factor and bucket overhead).
	mutationEntryOverheadBytes int64 = 64
	// mutationBucketOverheadBytes approximates per-bucket map header + struct overhead.
	mutationBucketOverheadBytes int64 = 256
	mutationBucketShift               = 29 // ~2.048s per bucket in TiDB TSO (1<<18 == 1ms)
	mutationBucketShrinkMinPeak       = 1024
	maxMergedDMLRows                  = 4096
	maxMergedDMLBytes                 = 4 << 20 // 4 MiB
)

var (
	handleHashSeedLo = maphash.MakeSeed()
	handleHashSeedHi = maphash.MakeSeed()
)

// Writer owns the downstream sink, async submission, de-duplication, and checkpoints.
//
// AddDML, WriteDDL, Advance, AdvanceTable, ClearTableWatermarks, Flush, Drain,
// SyncCheckpoint, and pendingDML are single-goroutine owned by conductor
// (Start runs only the sink loop), while PostFlush callbacks complete
// asynchronously on sink goroutines and synchronize in-flight state via mu and writtenRows.
type Writer struct {
	target     sink.Sink
	pendingDML []*event.DMLEvent
	// tableMutations shards active-window dedup keys by tableID so single-partition
	// tables can reclaim keys ahead of a lagging global checkpoint.
	tableMutations map[int64]*tableMutations
	// ddlWrites records DDLs already applied in-process to drop cross-partition replays.
	ddlWrites map[ddl.Key]struct{}

	watermark         uint64
	pending           uint64
	checkpoint        uint64
	durableCheckpoint atomic.Uint64
	writtenRows       atomic.Int64
	droppedRows       int64
	maxInFlightBytes  int64
	onWait            func()
	mutationCount     int
	mutationBytes     int64
	handleHashLo      maphash.Hash
	handleHashHi      maphash.Hash
	handleHashReady   bool
	pendingBounds     map[int64]tableTsBound
	inFlightBounds    map[int64]tableTsBound

	mu                sync.Mutex
	nextInFlightID    uint64
	inFlight          map[uint64]inFlightDML
	inFlightTables    map[int64]*inFlightTable
	inFlightBytes     int64
	inFlightZeroCount int
	inFlightMinTs     uint64
	inFlightMinValid  bool
	waitCh            chan struct{}
	doneCh            chan struct{}
}

type inFlightDML struct {
	tableID  int64
	commitTs uint64
	bytes    int64
}

type inFlightTable struct {
	schema    *common.TableInfo
	count     int
	zeroCount int
	minTs     uint64
	minValid  bool
}

type mutationBucket struct {
	keys        map[mutationKey]struct{}
	minCommitTs uint64
	maxCommitTs uint64
	peakLen     int
}

type tableMutations struct {
	buckets     map[uint64]*mutationBucket
	count       int
	minCommitTs uint64
	bytes       int64
	watermark   uint64
	pending     uint64
	checkpoint  uint64
}

type tableTsBound struct {
	minTs   uint64
	hasZero bool
}

// mutationKey identifies one logical row mutation in the active dedup window
// for a single table using a pointer-free 128-bit digest (with rowType folded
// into the digest).
type mutationKey struct {
	commitTs uint64
	handleLo uint64
	handleHi uint64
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
		tableMutations: make(map[int64]*tableMutations),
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

func (w *Writer) ensureTableMutations(tableID int64) *tableMutations {
	if w.tableMutations == nil {
		w.tableMutations = make(map[int64]*tableMutations)
	}
	tm := w.tableMutations[tableID]
	if tm == nil {
		tm = &tableMutations{}
		w.tableMutations[tableID] = tm
	}
	return tm
}

// AdvanceTable records single-partition progress for tableID so its dedup keys
// can be reclaimed ahead of a slower global checkpoint.
func (w *Writer) AdvanceTable(tableID int64, watermark, pending uint64) {
	tm := w.tableMutations[tableID]
	if tm == nil {
		if watermark <= w.checkpoint {
			return
		}
		tm = w.ensureTableMutations(tableID)
	}
	tm.watermark = max(tm.watermark, watermark)
	tm.pending = pending
}

// ClearTableWatermarks resets per-table watermarks after cross-partition DDL
// boundaries while retaining monotonic per-table checkpoints for active keys.
func (w *Writer) ClearTableWatermarks() {
	for tableID, tm := range w.tableMutations {
		tm.watermark = 0
		tm.pending = 0
		if tm.count == 0 && tm.checkpoint <= w.checkpoint {
			delete(w.tableMutations, tableID)
		}
	}
}

// Checkpoint returns the last durable checkpoint.
func (w *Writer) Checkpoint() uint64 {
	return w.checkpoint
}

// DurableCheckpoint returns the last durable checkpoint safely from concurrent goroutines.
func (w *Writer) DurableCheckpoint() uint64 {
	return w.durableCheckpoint.Load()
}

// AddDroppedRows adds skipped-at-decode replay row counts to the writer stats.
// Callers must invoke AddDroppedRows from the single goroutine owning Writer.
func (w *Writer) AddDroppedRows(n int64) {
	w.droppedRows += n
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
	return w.mutationCount, w.mutationBytes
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
		int(prev.Length)+int(dml.Length) <= maxMergedDMLRows &&
		dmlBytes(prev)+dmlBytes(dml) <= maxMergedDMLBytes &&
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

	inFlightBytes := incomingBytes
	if filtered != dml {
		inFlightBytes = dmlBytes(filtered)
	}
	w.registerInFlight(filtered, inFlightBytes)
	w.target.AddDMLEvent(filtered)
	return nil
}

func (w *Writer) registerInFlight(dml *event.DMLEvent, bytes int64) {
	item := inFlightDML{
		tableID:  dml.PhysicalTableID,
		commitTs: dml.CommitTs,
		bytes:    bytes,
	}
	rows := int64(dml.Len())

	w.mu.Lock()
	w.initInFlightLocked()
	w.nextInFlightID++
	id := w.nextInFlightID
	w.inFlight[id] = item
	w.inFlightBytes += item.bytes
	if item.commitTs == 0 {
		w.inFlightZeroCount++
	} else if len(w.inFlight) == 1 {
		w.inFlightMinTs = item.commitTs
		w.inFlightMinValid = true
	} else if w.inFlightMinValid && item.commitTs < w.inFlightMinTs {
		w.inFlightMinTs = item.commitTs
	}
	table := w.inFlightTables[item.tableID]
	if table == nil {
		table = &inFlightTable{schema: dml.TableInfo}
		w.inFlightTables[item.tableID] = table
	}
	if item.commitTs == 0 {
		table.zeroCount++
	} else if table.count == 0 {
		table.minTs = item.commitTs
		table.minValid = true
	} else if table.minValid && item.commitTs < table.minTs {
		table.minTs = item.commitTs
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
		if len(w.inFlight) == 0 {
			w.inFlightZeroCount = 0
			w.inFlightMinTs = 0
			w.inFlightMinValid = false
		} else if item.commitTs == 0 {
			w.inFlightZeroCount--
		} else if w.inFlightMinValid && item.commitTs == w.inFlightMinTs {
			w.inFlightMinValid = false
		}
		if table := w.inFlightTables[item.tableID]; table != nil {
			table.count--
			if table.count <= 0 {
				delete(w.inFlightTables, item.tableID)
			} else if item.commitTs == 0 {
				table.zeroCount--
				if table.zeroCount == 0 {
					table.minValid = false
				}
			} else if table.minValid && item.commitTs == table.minTs {
				table.minValid = false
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
	if w.inFlightZeroCount > 0 {
		return 0, true, true
	}
	if w.inFlightMinValid {
		return w.inFlightMinTs, false, true
	}
	for _, item := range w.inFlight {
		if minTs == 0 || item.commitTs < minTs {
			minTs = item.commitTs
		}
	}
	w.inFlightMinTs = minTs
	w.inFlightMinValid = true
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
		if table.zeroCount == 0 && !table.minValid {
			needRecompute = true
			table.minTs = 0
		}
	}
	if needRecompute {
		for _, item := range w.inFlight {
			if item.commitTs == 0 {
				continue
			}
			table := w.inFlightTables[item.tableID]
			if table != nil && table.zeroCount == 0 && !table.minValid &&
				(table.minTs == 0 || item.commitTs < table.minTs) {
				table.minTs = item.commitTs
			}
		}
		for _, table := range w.inFlightTables {
			if table.zeroCount == 0 && !table.minValid {
				table.minValid = true
			}
		}
	}
	for tableID, table := range w.inFlightTables {
		if table.zeroCount > 0 {
			dst[tableID] = tableTsBound{hasZero: true}
		} else {
			dst[tableID] = tableTsBound{minTs: table.minTs}
		}
	}
}

func tableThroughWatermark(tm *tableMutations, pendingBound, inFlightBound tableTsBound) (uint64, bool) {
	if pendingBound.hasZero || inFlightBound.hasZero {
		return 0, false
	}
	through := tm.watermark
	if tm.pending != 0 {
		through = min(through, tm.pending-1)
	}
	if pendingBound.minTs != 0 {
		through = min(through, pendingBound.minTs-1)
	}
	if inFlightBound.minTs != 0 {
		through = min(through, inFlightBound.minTs-1)
	}
	return through, true
}

func sameColumnInfo(a, b *timodel.ColumnInfo) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.ID == b.ID &&
		a.Offset == b.Offset &&
		a.State == b.State &&
		a.Hidden == b.Hidden &&
		a.Version == b.Version &&
		a.Name.O == b.Name.O &&
		a.GetType() == b.GetType() &&
		a.GetFlag() == b.GetFlag() &&
		a.GetFlen() == b.GetFlen() &&
		a.GetDecimal() == b.GetDecimal() &&
		a.GetCharset() == b.GetCharset() &&
		a.GetCollate() == b.GetCollate() &&
		slices.Equal(a.GetElems(), b.GetElems())
}

func sameIndexInfo(a, b *timodel.IndexInfo) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.ID == b.ID &&
		a.Name.O == b.Name.O &&
		a.Primary == b.Primary &&
		a.Unique == b.Unique &&
		a.State == b.State &&
		slices.EqualFunc(a.Columns, b.Columns, func(ca, cb *timodel.IndexColumn) bool {
			if ca == cb {
				return true
			}
			if ca == nil || cb == nil {
				return false
			}
			return ca.Offset == cb.Offset && ca.Length == cb.Length && ca.Name.O == cb.Name.O
		})
}

func sameTableSchema(a, b *common.TableInfo) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.GetUpdateTS() == b.GetUpdateTS() &&
		a.GetSchemaName() == b.GetSchemaName() &&
		a.GetTableName() == b.GetTableName() &&
		slices.EqualFunc(a.GetColumns(), b.GetColumns(), sameColumnInfo) &&
		slices.EqualFunc(a.GetIndices(), b.GetIndices(), sameIndexInfo)
}

// advanceCheckpoint publishes progress only through events the sink has written.
func (w *Writer) advanceCheckpoint() {
	through := w.watermark
	if w.pending != 0 {
		through = min(through, w.pending-1)
	}
	if through <= w.checkpoint {
		w.advanceTableCheckpoints()
		return
	}
	for _, dml := range w.pendingDML {
		if dml.CommitTs == 0 {
			w.advanceTableCheckpoints()
			return
		}
		through = min(through, dml.CommitTs-1)
	}
	if minTs, hasZero, ok := w.minInFlightCommitTs(); ok {
		if hasZero {
			w.advanceTableCheckpoints()
			return
		}
		through = min(through, minTs-1)
	}

	previous := w.checkpoint
	w.checkpoint = max(w.checkpoint, through)
	if w.checkpoint > previous {
		w.durableCheckpoint.Store(w.checkpoint)
		if w.target != nil {
			w.target.AddCheckpointTs(w.checkpoint)
		}
	}
	w.advanceTableCheckpoints()
}

func (w *Writer) advanceTableCheckpoints() {
	if len(w.tableMutations) == 0 {
		return
	}

	needTableBounds := false
	for _, tm := range w.tableMutations {
		if tm.watermark > max(w.checkpoint, tm.checkpoint) {
			needTableBounds = true
			break
		}
	}

	var (
		hasPendingBounds  bool
		hasInFlightBounds bool
	)
	if needTableBounds {
		if len(w.pendingDML) > 0 {
			if w.pendingBounds == nil {
				w.pendingBounds = make(map[int64]tableTsBound)
			} else {
				clear(w.pendingBounds)
			}
			for _, dml := range w.pendingDML {
				recordTableBound(w.pendingBounds, dml.PhysicalTableID, dml.CommitTs)
			}
			hasPendingBounds = true
		}
		if w.inFlightBounds == nil {
			w.inFlightBounds = make(map[int64]tableTsBound)
		}
		w.minInFlightCommitTsByTable(w.inFlightBounds)
		hasInFlightBounds = len(w.inFlightBounds) > 0
	}

	for tableID, tm := range w.tableMutations {
		through := w.checkpoint
		if needTableBounds && tm.watermark > max(w.checkpoint, tm.checkpoint) {
			var pb, ib tableTsBound
			if hasPendingBounds {
				pb = w.pendingBounds[tableID]
			}
			if hasInFlightBounds {
				ib = w.inFlightBounds[tableID]
			}
			if cand, ok := tableThroughWatermark(tm, pb, ib); ok {
				through = max(through, cand)
			}
		}
		tm.checkpoint = max(tm.checkpoint, through)

		if tm.count > 0 && tm.checkpoint >= tm.minCommitTs {
			var nextMin uint64
			for bid, b := range tm.buckets {
				if b.maxCommitTs <= tm.checkpoint {
					dropped := len(b.keys)
					delete(tm.buckets, bid)
					tm.count -= dropped
					w.mutationCount -= dropped
					delta := int64(dropped)*mutationEntryOverheadBytes + mutationBucketOverheadBytes
					tm.bytes -= delta
					w.mutationBytes -= delta
					continue
				}
				if b.minCommitTs > tm.checkpoint {
					if nextMin == 0 || b.minCommitTs < nextMin {
						nextMin = b.minCommitTs
					}
					continue
				}
				var bMin, bMax uint64
				for key := range b.keys {
					if key.commitTs <= tm.checkpoint {
						delete(b.keys, key)
						tm.count--
						w.mutationCount--
						tm.bytes -= mutationEntryOverheadBytes
						w.mutationBytes -= mutationEntryOverheadBytes
						continue
					}
					if bMin == 0 || key.commitTs < bMin {
						bMin = key.commitTs
					}
					if key.commitTs > bMax {
						bMax = key.commitTs
					}
				}
				if len(b.keys) == 0 {
					delete(tm.buckets, bid)
					tm.bytes -= mutationBucketOverheadBytes
					w.mutationBytes -= mutationBucketOverheadBytes
					continue
				}
				b.minCommitTs = bMin
				b.maxCommitTs = bMax
				if nextMin == 0 || bMin < nextMin {
					nextMin = bMin
				}
				if b.peakLen >= mutationBucketShrinkMinPeak && len(b.keys) <= b.peakLen/4 {
					shrunk := make(map[mutationKey]struct{}, len(b.keys))
					maps.Copy(shrunk, b.keys)
					b.keys = shrunk
					b.peakLen = len(shrunk)
				}
			}
			tm.minCommitTs = nextMin
			if tm.count == 0 {
				tm.buckets = nil
				tm.bytes = 0
			}
		}

		if tm.count == 0 && tm.checkpoint <= w.checkpoint && tm.watermark <= w.checkpoint {
			delete(w.tableMutations, tableID)
		}
	}
}

func (w *Writer) hashRowHandle(
	info *common.TableInfo,
	cols []*timodel.ColumnInfo,
	handleIDs []int64,
	rowType common.RowType,
	handleRow *chunk.Row,
) (uint64, uint64, bool) {
	if !w.handleHashReady {
		w.handleHashLo.SetSeed(handleHashSeedLo)
		w.handleHashHi.SetSeed(handleHashSeedHi)
		w.handleHashReady = true
	}
	w.handleHashLo.Reset()
	w.handleHashHi.Reset()

	var rowTypeTag [1]byte
	rowTypeTag[0] = byte(rowType)
	_, _ = w.handleHashLo.Write(rowTypeTag[:])
	_, _ = w.handleHashHi.Write(rowTypeTag[:])

	var buf [9]byte
	writeTaggedBytes := func(tag byte, p []byte) {
		buf[0] = tag
		binary.LittleEndian.PutUint64(buf[1:9], uint64(len(p)))
		_, _ = w.handleHashLo.Write(buf[:9])
		_, _ = w.handleHashHi.Write(buf[:9])
		_, _ = w.handleHashLo.Write(p)
		_, _ = w.handleHashHi.Write(p)
	}
	writeTaggedString := func(tag byte, s string) {
		buf[0] = tag
		binary.LittleEndian.PutUint64(buf[1:9], uint64(len(s)))
		_, _ = w.handleHashLo.Write(buf[:9])
		_, _ = w.handleHashHi.Write(buf[:9])
		_, _ = w.handleHashLo.WriteString(s)
		_, _ = w.handleHashHi.WriteString(s)
	}
	writeTaggedUint64 := func(tag byte, u uint64) {
		buf[0] = tag
		binary.LittleEndian.PutUint64(buf[1:9], u)
		_, _ = w.handleHashLo.Write(buf[:9])
		_, _ = w.handleHashHi.Write(buf[:9])
	}

	for _, id := range handleIDs {
		offset := info.MustGetColumnOffsetByID(id)
		if handleRow.IsNull(offset) {
			return 0, 0, false
		}
		col := cols[offset]
		switch col.GetType() {
		case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
			if mysql.HasUnsignedFlag(col.GetFlag()) {
				writeTaggedUint64(2, handleRow.GetUint64(offset))
			} else {
				writeTaggedUint64(1, uint64(handleRow.GetInt64(offset)))
			}
		case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
			mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
			writeTaggedBytes(3, handleRow.GetBytes(offset))
		default:
			value := common.ExtractColVal(handleRow, col, offset)
			if value == nil {
				return 0, 0, false
			}
			switch v := value.(type) {
			case int64:
				writeTaggedUint64(1, uint64(v))
			case uint64:
				writeTaggedUint64(2, v)
			case int:
				writeTaggedUint64(1, uint64(v))
			case int32:
				writeTaggedUint64(1, uint64(int64(v)))
			case uint32:
				writeTaggedUint64(2, uint64(v))
			case string:
				writeTaggedString(3, v)
			case []byte:
				writeTaggedBytes(3, v)
			default:
				writeTaggedString(0, common.ColumnValueString(value))
			}
		}
	}
	return w.handleHashLo.Sum64(), w.handleHashHi.Sum64(), true
}

// filterRows drops replays covered by durable checkpoints or already written in
// the active window. Rows of a table without a handle cannot be matched by key
// once past checkpoint and pass through.
func (w *Writer) filterRows(dml *event.DMLEvent) *event.DMLEvent {
	if dml.CommitTs == 0 {
		return dml
	}
	tm := w.tableMutations[dml.PhysicalTableID]
	if dml.CommitTs <= w.checkpoint || (tm != nil && dml.CommitTs <= tm.checkpoint) {
		w.droppedRows += int64(dml.Len())
		return nil
	}

	handleIDs := dml.TableInfo.GetOrderedHandleKeyColumnIDs()
	if len(handleIDs) == 0 {
		return dml
	}
	cols := dml.TableInfo.GetColumns()
	bid := dml.CommitTs >> mutationBucketShift
	var bucket *mutationBucket
	if tm != nil {
		bucket = tm.buckets[bid]
	}

	var (
		keep         []bool
		seen         int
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

		handleLo, handleHi, hasHandle := w.hashRowHandle(dml.TableInfo, cols, handleIDs, row.RowType, &handleRow)

		retain := true
		if hasHandle {
			key := mutationKey{
				commitTs: dml.CommitTs,
				handleLo: handleLo,
				handleHi: handleHi,
			}
			var exists bool
			if bucket != nil {
				_, exists = bucket.keys[key]
			}
			retain = !exists
			if retain {
				if bucket == nil {
					if tm == nil {
						tm = w.ensureTableMutations(dml.PhysicalTableID)
					}
					if tm.buckets == nil {
						tm.buckets = make(map[uint64]*mutationBucket)
					}
					bucket = &mutationBucket{
						keys:        make(map[mutationKey]struct{}),
						minCommitTs: key.commitTs,
						maxCommitTs: key.commitTs,
					}
					tm.buckets[bid] = bucket
					tm.bytes += mutationBucketOverheadBytes
					w.mutationBytes += mutationBucketOverheadBytes
				}
				bucket.keys[key] = struct{}{}
				bucket.minCommitTs = min(bucket.minCommitTs, key.commitTs)
				bucket.maxCommitTs = max(bucket.maxCommitTs, key.commitTs)
				bucket.peakLen = max(bucket.peakLen, len(bucket.keys))
				tm.count++
				tm.bytes += mutationEntryOverheadBytes
				w.mutationBytes += mutationEntryOverheadBytes
				w.mutationCount++
				if tm.minCommitTs == 0 || key.commitTs < tm.minCommitTs {
					tm.minCommitTs = key.commitTs
				}
			}
		}

		if keep == nil && !retain {
			keep = make([]bool, seen, dml.Len())
			for i := range seen {
				keep[i] = true
			}
		}
		if keep != nil {
			keep = append(keep, retain)
		}
		seen++
		if retain {
			kept++
			physicalRows++
			if row.RowType == common.RowTypeUpdate {
				physicalRows++
			}
		}
	}

	if kept < seen {
		w.droppedRows += int64(seen - kept)
	}
	if keep == nil {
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
