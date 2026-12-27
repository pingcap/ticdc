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
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/meta/model"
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
	maxMergedDMLRows                  = 4096
	maxMergedDMLBytes                 = 4 << 20 // 4 MiB
)

var rowHashSeeds = [2]maphash.Seed{
	maphash.MakeSeed(),
	maphash.MakeSeed(),
}

type pendingDML struct {
	dml       *event.DMLEvent
	partition int32
}

// Writer owns the downstream sink, async submission, de-duplication, and checkpoints.
//
// AddDML, WriteDDL, Advance, AdvanceTable, Flush, Drain, SyncCheckpoint, and
// pendingDML are single-goroutine owned by conductor (Start runs only the sink
// loop), while PostFlush callbacks complete asynchronously on sink goroutines
// and synchronize in-flight state via mu, checkpoint, and writtenRows.
type Writer struct {
	// target is the downstream sink receiving DMLs, DDLs, and checkpoints.
	target sink.Sink
	// protocol identifies Simple rows whose cached schema may belong to another table ID.
	protocol config.Protocol
	// pendingDML buffers queued DML events awaiting the next Flush or WriteDDL.
	pendingDML []pendingDML
	// mutations holds active per-table row dedup state for replay filtering.
	mutations mutationStore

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

	// mu guards all in-flight maps, counters, and notification channels.
	mu sync.Mutex
	// nextInFlightID assigns monotonic IDs to submitted in-flight DML batches.
	nextInFlightID uint64
	// inFlight tracks active DML submissions awaiting sink PostFlush completion.
	inFlight map[uint64]inFlightDML
	// inFlightTables groups all partitions by name so a table ID or schema
	// change waits for earlier writes even when the DDL was filtered out.
	inFlightTables map[event.SchemaTableName]*inFlightTable
	// inFlightPhysicalTables keeps each physical ID bound to its current
	// table name until all writes for that ID have finished.
	inFlightPhysicalTables map[int64]inFlightPhysicalTable
	// inFlightBytes sums encoded bytes across active in-flight DML submissions.
	inFlightBytes int64
	// waitCh wakes waitUntil when an in-flight batch completes.
	waitCh chan struct{}
	// doneCh wakes Conductor's event loop on any in-flight completion.
	doneCh chan struct{}
}

// New creates a writer targeting the configured downstream sink.
func New(ctx context.Context, downstreamURI string, replicaConfig *config.ReplicaConfig, protocol config.Protocol) *Writer {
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

	return NewWithSink(target, protocol)
}

// NewWithSink creates a writer backed by target.
func NewWithSink(target sink.Sink, protocol config.Protocol) *Writer {
	return &Writer{
		target:                 target,
		protocol:               protocol,
		mutations:              newMutationStore(),
		inFlight:               make(map[uint64]inFlightDML),
		inFlightTables:         make(map[event.SchemaTableName]*inFlightTable),
		inFlightPhysicalTables: make(map[int64]inFlightPhysicalTable),
		waitCh:                 make(chan struct{}, 1),
		doneCh:                 make(chan struct{}, 1),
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

// AdvanceTable records single-partition progress for (tableID, partition) so its
// dedup keys can be reclaimed ahead of a slower global checkpoint.
func (w *Writer) AdvanceTable(tableID int64, partition int32, watermark, pending uint64) {
	w.mutations.advanceTable(tablePartition{tableID: tableID, partition: partition}, watermark, pending, w.checkpoint.Load())
}

// Checkpoint returns the last durable checkpoint safely from concurrent goroutines.
func (w *Writer) Checkpoint() uint64 {
	return w.checkpoint.Load()
}

// Done returns a signal channel triggered when in-flight DMLs finish flushing.
func (w *Writer) Done() <-chan struct{} {
	return w.doneCh
}

// SyncCheckpoint computes the monotonic durable checkpoint from Conductor's
// scheduling bound (watermark and pending) clamped by Writer's buffered/in-flight
// state (pendingDML, in-flight DMLs, and per-table/partition dedup bounds), then
// publishes it downstream and reclaims covered dedup keys. Note that Conductor
// additionally clamps any CommitTs confirmed upstream to pendingDDL[0]-1 so
// source acks stay behind unapplied DDL barriers.
func (w *Writer) SyncCheckpoint() {
	globalCheckpoint := w.checkpoint.Load()
	through := w.watermark
	if w.pending != 0 {
		through = min(through, w.pending-1)
	}
	checkGlobal := through > globalCheckpoint
	needPartBounds := w.mutations.needsPartitionBounds(globalCheckpoint)
	var inFlightBounds map[tablePartition]uint64
	if checkGlobal || needPartBounds {
		if needPartBounds {
			if w.mutations.inFlightBounds == nil {
				w.mutations.inFlightBounds = make(map[tablePartition]uint64)
			}
			inFlightBounds = w.mutations.inFlightBounds
		}
		minTs, hasInFlight := w.snapshotInFlightBounds(needPartBounds, inFlightBounds)
		if checkGlobal {
			for _, item := range w.pendingDML {
				through = min(through, item.dml.CommitTs-1)
			}
			if hasInFlight {
				through = min(through, minTs-1)
			}
			if through > globalCheckpoint {
				w.checkpoint.Store(through)
				w.target.AddCheckpointTs(through)
				globalCheckpoint = through
			}
		}
	}
	w.mutations.advanceTableCheckpoints(globalCheckpoint, w.pendingDML, inFlightBounds)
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

// AddDML queues one decoded row from partition, merging it into the tail pending
// DMLEvent when it belongs to the same table, same partition, and canMergeDML holds.
// Writer takes ownership of dml.Rows and returns decoder-sized pooled chunks via
// codecCommon.ReleaseDMLEventRows once merged, filtered out, or flushed.
func (w *Writer) AddDML(dml *event.DMLEvent, partition int32) {
	// The MySQL sink routes events through downstreamadapter/sink/mysql/causality,
	// which hashes DispatcherID.GetLow() into conflict keys and uses it as the only
	// key for tables without a primary or unique key. Codecs do not carry the field,
	// so derive a table-scoped value; otherwise same-value rows of different tables
	// collide onto one worker.
	if dml.DispatcherID.IsZero() {
		dml.DispatcherID = common.DispatcherID{Low: uint64(dml.PhysicalTableID)}
	}
	if n := len(w.pendingDML); n != 0 {
		if prev := &w.pendingDML[n-1]; prev.partition == partition && prev.dml.PhysicalTableID == dml.PhysicalTableID && canMergeDML(prev.dml, dml) {
			mergeDMLEvent(prev.dml, dml)
			return
		}
	}

	w.pendingDML = append(w.pendingDML, pendingDML{dml: dml, partition: partition})
}

// WriteDDL drains all pending and in-flight DML events before writing block and
// advances the checkpoint. Broadcast/replay DDLs are deduplicated upstream by Conductor.
func (w *Writer) WriteDDL(ctx context.Context, block *event.DDLEvent) error {
	if err := w.submitPendingDML(ctx); err != nil {
		return err
	}
	if err := w.waitUntil(ctx, func() bool { return len(w.inFlight) == 0 }); err != nil {
		return err
	}
	// Reset per-table watermarks for DDLs that rename or swap table identities across
	// partitions so stale partition watermarks do not drop post-DDL rows.
	switch model.ActionType(block.Type) {
	case model.ActionRenameTable, model.ActionRenameTables, model.ActionExchangeTablePartition:
		w.mutations.clearTableWatermarks(w.checkpoint.Load())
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

func (w *Writer) submitPendingDML(ctx context.Context) error {
	if len(w.pendingDML) == 0 {
		return nil
	}

	submitted := 0
	defer func() {
		if submitted == 0 {
			return
		}
		w.pendingDML = slices.Delete(w.pendingDML, 0, submitted)
		if len(w.pendingDML) == 0 {
			w.pendingDML = nil
		}
	}()

	for _, item := range w.pendingDML {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if err := w.submitDML(ctx, item); err != nil {
			return err
		}
		submitted++
	}

	return nil
}

func (w *Writer) submitDML(ctx context.Context, item pendingDML) error {
	dml := item.dml
	partition := item.partition
	incomingBytes := dmlBytes(dml)
	var keys map[uint64]struct{}
	if w.protocol == config.ProtocolSimple && dml.PhysicalTableID != dml.TableInfo.TableName.TableID {
		keys = partitionConflictKeys(dml)
	}
	if err := w.waitUntil(ctx, func() bool {
		// A filtered rename can preserve both physical ID and UpdateTS.
		// MySQL batches by those fields and uses the first event's table name.
		// An active ID points to its entry in inFlightTables and sameTableSchema
		// checks the name, so only a new ID needs a separate lookup by name.
		table := w.inFlightPhysicalTables[dml.PhysicalTableID].table
		if table == nil {
			table = w.inFlightTables[TableOrderKey(dml.TableInfo.TableName)]
		}
		// Allow one event when empty so a large transaction never deadlocks.
		capacityReady := len(w.inFlight) == 0 || w.inFlightBytes+incomingBytes <= defaultMaxInFlightBytes
		return capacityReady && table.canSubmit(dml, keys)
	}); err != nil {
		return err
	}

	filtered, dropped := w.mutations.filterRows(dml, partition, w.checkpoint.Load())
	w.droppedRows += dropped
	if filtered == nil {
		dml.PostFlush()
		codecCommon.ReleaseDMLEventRows(dml)
		return nil
	}

	inFlightBytes := incomingBytes
	if filtered != dml {
		inFlightBytes = dmlBytes(filtered)
		if keys != nil {
			// Dropped replays must not hold keys for the lifetime of this batch.
			keys = partitionConflictKeys(filtered)
		}
	}
	w.registerInFlight(filtered, partition, inFlightBytes, keys)
	w.target.AddDMLEvent(filtered)
	return nil
}
