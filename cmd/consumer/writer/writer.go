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
	"hash/maphash"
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
	"go.uber.org/zap"
)

const (
	slowFlushLogInterval    = 30 * time.Second
	defaultMaxInFlightBytes = 32 << 20
	// mutationEntryOverheadBytes approximates per-entry heap cost in Writer.mutations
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
// asynchronously on sink goroutines and synchronize in-flight state via mu,
// checkpoint, and writtenRows.
type Writer struct {
	// target is the downstream sink receiving DMLs, DDLs, and checkpoints.
	target sink.Sink
	// pendingDML buffers queued DML events awaiting the next Flush, Drain, or WriteDDL.
	pendingDML []*event.DMLEvent
	// mutations holds active per-table handle dedup state for replay filtering.
	mutations mutationStore
	// ddlWrites records DDLs already applied in-process to drop cross-partition replays.
	ddlWrites map[ddl.Key]struct{}

	// watermark tracks the latest global resolved watermark reported by Conductor.
	watermark uint64
	// pending stores the earliest pending CommitTs still held in Conductor (0 if none).
	pending uint64
	// checkpoint stores the durable CommitTs persisted downstream (read lock-free by decoders).
	checkpoint atomic.Uint64
	// writtenRows counts cumulative rows written to the downstream sink.
	writtenRows atomic.Int64
	// droppedRows counts cumulative rows dropped as durable or active replays.
	droppedRows int64
	// maxInFlightBytes overrides defaultMaxInFlightBytes in tests (0 uses the default).
	maxInFlightBytes int64
	// onWait is a test hook invoked right before waitUntil blocks on in-flight work.
	onWait func()

	// mu guards all in-flight maps, counters, min-CommitTs tracker, and notification channels.
	mu sync.Mutex
	// nextInFlightID assigns monotonic IDs to submitted in-flight DML batches.
	nextInFlightID uint64
	// inFlight tracks active DML submissions awaiting sink PostFlush completion.
	inFlight map[uint64]inFlightDML
	// inFlightTables tracks per-table active submission count, schema, and min CommitTs.
	inFlightTables map[int64]*inFlightTable
	// inFlightBytes sums encoded bytes across active in-flight DML submissions.
	inFlightBytes int64
	// inFlightMin caches the minimum CommitTs across all active inFlight items.
	inFlightMin tsMinTracker
	// waitCh wakes waitUntil when an in-flight batch completes.
	waitCh chan struct{}
	// doneCh wakes Conductor's event loop on any in-flight completion.
	doneCh chan struct{}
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

	return NewWithSink(target)
}

// NewWithSink creates a writer backed by target.
func NewWithSink(target sink.Sink) *Writer {
	return &Writer{
		target:         target,
		mutations:      newMutationStore(),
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

// AdvanceTable records single-partition progress for tableID so its dedup keys
// can be reclaimed ahead of a slower global checkpoint.
func (w *Writer) AdvanceTable(tableID int64, watermark, pending uint64) {
	w.mutations.advanceTable(tableID, watermark, pending, w.checkpoint.Load())
}

// ClearTableWatermarks resets per-table watermarks after cross-partition DDL
// boundaries while retaining monotonic per-table checkpoints for active keys.
func (w *Writer) ClearTableWatermarks() {
	w.mutations.clearTableWatermarks(w.checkpoint.Load())
}

// Checkpoint returns the last durable checkpoint safely from concurrent goroutines.
func (w *Writer) Checkpoint() uint64 {
	return w.checkpoint.Load()
}

// AddDroppedRows adds skipped-at-decode replay row counts to the writer stats.
// Callers must invoke AddDroppedRows from the single goroutine owning Writer.
func (w *Writer) AddDroppedRows(n int64) {
	w.droppedRows += n
}

// Done returns a signal channel triggered when in-flight DMLs finish flushing.
func (w *Writer) Done() <-chan struct{} {
	return w.doneCh
}

// SyncCheckpoint publishes progress only through events the sink has written and
// reclaims covered dedup keys.
func (w *Writer) SyncCheckpoint() {
	globalCheckpoint := w.checkpoint.Load()
	through := w.watermark
	if w.pending != 0 {
		through = min(through, w.pending-1)
	}
	if through <= globalCheckpoint {
		w.mutations.advanceTableCheckpoints(globalCheckpoint, w.pendingDML, w.minInFlightCommitTsByTable)
		return
	}
	for _, dml := range w.pendingDML {
		if dml.CommitTs == 0 {
			w.mutations.advanceTableCheckpoints(globalCheckpoint, w.pendingDML, w.minInFlightCommitTsByTable)
			return
		}
		through = min(through, dml.CommitTs-1)
	}
	if minTs, hasZero, ok := w.minInFlightCommitTs(); ok {
		if hasZero {
			w.mutations.advanceTableCheckpoints(globalCheckpoint, w.pendingDML, w.minInFlightCommitTsByTable)
			return
		}
		through = min(through, minTs-1)
	}

	if through > globalCheckpoint {
		w.checkpoint.Store(through)
		w.target.AddCheckpointTs(through)
		globalCheckpoint = through
	}
	w.mutations.advanceTableCheckpoints(globalCheckpoint, w.pendingDML, w.minInFlightCommitTsByTable)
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
	w.SyncCheckpoint()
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
	return w.mutations.count, w.mutations.bytes
}

// AddDML queues one decoded row, merging it into the table's latest pending
// DMLEvent when CommitTs is non-zero and canMergeDML holds.
func (w *Writer) AddDML(dml *event.DMLEvent) {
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
		w.SyncCheckpoint()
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
	w.SyncCheckpoint()
	return nil
}

// Flush submits all pending DMLs asynchronously within in-flight limits and
// advances the checkpoint through finished writes.
func (w *Writer) Flush(ctx context.Context) error {
	if err := w.submitPendingDML(ctx); err != nil {
		return err
	}

	w.SyncCheckpoint()
	return nil
}

func (w *Writer) inFlightLimit() int64 {
	if w.maxInFlightBytes > 0 {
		return w.maxInFlightBytes
	}
	return defaultMaxInFlightBytes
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

	filtered, dropped := w.mutations.filterRows(dml, w.checkpoint.Load())
	w.droppedRows += dropped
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
