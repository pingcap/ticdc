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

// Package conductor orders decoded events, resolves DDL dependencies, and
// turns both into sink writes.
package conductor

import (
	"container/heap"
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/ddl"
	"github.com/pingcap/ticdc/cmd/consumer/decode"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/cmd/consumer/writer"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/simple"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	// roundRows bounds the rows handed to the writer in one round.
	roundRows = 1024
	// roundBytes bounds the encoded bytes handed to the writer in one round.
	roundBytes = 2 << 20
	// dmlEventOverheadBytes approximates per-DMLEvent heap metadata beyond
	// Chunk column buffers on 64-bit (~272B DMLEvent + ~80B Chunk + 8B*cols +
	// ~56B RowTypes/postFlush closure ≈ 500B at 10 columns).
	dmlEventOverheadBytes int64 = 512
	// waitingDMLHeapFactor scales decompressed Simple payload bytes (PendingMessage.Bytes)
	// to approximate the Go heap footprint of parked PendingMessage maps (map[string]any).
	waitingDMLHeapFactor int64 = 4
	// waitingDMLMinBytes is the lower-bound floor for one parked Simple DML.
	waitingDMLMinBytes int64 = 1024
	// progressLogInterval controls how often consumer progress and throughput are logged.
	progressLogInterval = 10 * time.Second
	// runBatchMaxFutures caps how many queued decode futures run() drains per flush round.
	runBatchMaxFutures = 64
)

type tableNameKey struct {
	schema string
	table  string
}

// tableSource tracks which single source partition a table's DMLs arrive from.
type tableSource struct {
	// partition holds the single-partition source index, or -1 if rows arrived from multiple partitions.
	partition int32
	// name stores the latest observed schema.table name for matching name-only DDLs.
	name tableNameKey
}

// WatermarkGate controls which watermark boundary gates DMLs and independent
// CREATE DDLs before downstream execution.
type WatermarkGate uint8

const (
	// WatermarkGateNone lets unblocked DMLs and independent CREATE DDLs flush
	// ahead of the global watermark.
	WatermarkGateNone WatermarkGate = iota
	// WatermarkGatePartitionZero gates DMLs and independent CREATE DDLs on
	// partition 0's watermark for PartitionZero MQ protocols with single-table routing.
	WatermarkGatePartitionZero
	// WatermarkGateGlobal gates DMLs and independent CREATE DDLs on global effectiveWatermark.
	WatermarkGateGlobal
)

// String returns the canonical log name for the watermark gating mode.
func (g WatermarkGate) String() string {
	names := [...]string{"none", "partition-zero", "global"}
	if int(g) < len(names) {
		return names[g]
	}
	return fmt.Sprintf("unknown(%d)", g)
}

// Conductor coordinates write ordering, DDL barriers, memory pacing, and
// checkpoint confirmation.
//
// All fields except confirm are owned exclusively by the single run goroutine.
type Conductor struct {
	// confirm tracks thread-safe per-partition ack state shared with the confirm loop.
	confirm confirmTracker
	// waiting parks Simple-protocol DMLs waiting for missing schema versions.
	waiting waitingBuffer
	// schemas is the shared multi-version schema cache reclaimed via effectiveWatermark.
	schemas *codecCommon.TableInfoProvider
	// notifier wakes Cloud Storage scans during DDL barrier waits when non-nil.
	notifier source.SchemaNotifier
	// pacer tracks per-partition watermarks and pauses ahead partitions under memory pressure.
	pacer *pacer
	// decoder assembles woken Simple DMLs serially.
	decoder *decode.Group
	// seenDDLs deduplicates broadcast PartitionAll DDLs in submission order.
	seenDDLs map[ddl.Key]struct{}

	// pendingDML indexes all per-table DML queues currently buffered in Conductor.
	pendingDML map[int64]*tableQueue
	// parkedDML holds the off-heap subset of pendingDML blocked behind DDL or waiting schema.
	parkedDML map[int64]*tableQueue
	// bufferedBytes approximates total heap bytes retained across pendingDML and waiting.
	bufferedBytes int64
	// readyHeap orders unblocked table queues by head (CommitTs, rowOrder, tableID).
	readyHeap tableHeap
	// pendingDDL holds unresolved DDL barriers sorted monotonically by CommitTs.
	pendingDDL []ddlBarrier
	// watermarkGate selects how DMLs and independent CREATE DDLs are gated on watermarks.
	watermarkGate WatermarkGate
	// tableSources maps physical table IDs to their single-partition route for per-table dedup pruning.
	tableSources map[int64]tableSource
}

// New creates a conductor driven by reader metadata, decoder schema state, and
// pending-DML assembly. A non-positive pauseBytes uses the default pacer threshold.
func New(reader source.Reader, schemas *codecCommon.TableInfoProvider, decoder *decode.Group, pauseBytes int64) *Conductor {
	c := &Conductor{
		confirm:      newConfirmTracker(),
		waiting:      newWaitingBuffer(),
		schemas:      schemas,
		pacer:        newPacer(reader, pauseBytes),
		decoder:      decoder,
		seenDDLs:     make(map[ddl.Key]struct{}),
		pendingDML:   make(map[int64]*tableQueue),
		parkedDML:    make(map[int64]*tableQueue),
		tableSources: make(map[int64]tableSource),
	}

	if notifier, ok := reader.(source.SchemaNotifier); ok {
		c.notifier = notifier
	}

	return c
}

// SetWatermarkGate monotonically upgrades the conductor's watermark gating mode.
func (c *Conductor) SetWatermarkGate(mode WatermarkGate) {
	if mode <= c.watermarkGate {
		return
	}
	c.watermarkGate = mode
}

// RequireWatermarkGate requires DMLs and CREATE DDLs to wait for global
// effectiveWatermark before flushing.
func (c *Conductor) RequireWatermarkGate() {
	prev := c.watermarkGate
	if prev == WatermarkGateGlobal {
		return
	}
	c.SetWatermarkGate(WatermarkGateGlobal)
	log.Warn("consumer watermark gate upgraded at runtime",
		zap.String("from", prev.String()),
		zap.String("to", WatermarkGateGlobal.String()))
}

// Start runs the ordering loop and the confirmation loop.
func (c *Conductor) Start(ctx context.Context, tasks <-chan *decode.Future, w *writer.Writer) error {
	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return c.run(ctx, tasks, w)
	})
	g.Go(func() error {
		return c.confirm.run(ctx)
	})

	return g.Wait()
}

type acceptedPosition struct {
	marker  uint64
	payload *source.Payload
}

func (c *Conductor) run(ctx context.Context, tasks <-chan *decode.Future, w *writer.Writer) error {
	var (
		inBytes     int64
		lastInBytes int64
		lastOutRows int64
	)
	accepted := make([]acceptedPosition, 0, runBatchMaxFutures)
	lastLogTime := time.Now()
	ticker := time.NewTicker(progressLogInterval)
	defer ticker.Stop()
	writerDone := w.Done()

	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-ticker.C:
			c.logProgress(w, inBytes, &lastLogTime, &lastInBytes, &lastOutRows)
		case <-writerDone:
			w.SyncCheckpoint()
			c.syncPacer(w)
			c.confirm.observeCheckpoint(c.confirmCheckpoint(w.Checkpoint()))
		case future := <-tasks:
			acceptFuture := func(f *decode.Future) error {
				if err := f.Ready(ctx); err != nil {
					return err
				}
				inBytes += f.Bytes
				if f.SkippedRows > 0 {
					w.AddDroppedRows(f.SkippedRows)
				}
				accepted = append(accepted, acceptedPosition{
					marker:  c.accept(f),
					payload: f.Payload,
				})
				return nil
			}
			if err := acceptFuture(future); err != nil {
				return err
			}

			for drain := true; drain && len(accepted) < runBatchMaxFutures && len(c.pendingDDL) == 0 && c.bufferedBytes < roundBytes; {
				select {
				case next := <-tasks:
					if err := acceptFuture(next); err != nil {
						return err
					}
				default:
					drain = false
				}
			}

			if err := c.flush(ctx, w); err != nil {
				if ctx.Err() == nil {
					log.Error("consumer DML submission failed", zap.Error(err))
				}
				return err
			}
			c.syncPacer(w)

			c.confirm.observeCheckpoint(c.confirmCheckpoint(w.Checkpoint()))
			for _, pos := range accepted {
				c.confirm.record(pos.marker, pos.payload)
			}
			clear(accepted)
			accepted = accepted[:0]
		}
	}
}

func (c *Conductor) syncPacer(w *writer.Writer) {
	_, mutationBytes := w.MutationStats()
	c.pacer.sync(c.bufferedBytes+mutationBytes, c.waiting.maxTs, c.ddlGateTargetTs())
}

func (c *Conductor) ddlSourceWatermark() uint64 {
	var wm uint64
	switch c.watermarkGate {
	case WatermarkGatePartitionZero:
		wm = c.pacer.partitionWatermark(0)
	case WatermarkGateGlobal:
		wm = c.pacer.watermark()
	default:
		return 0
	}
	if c.waiting.minTs != 0 {
		return min(wm, c.waiting.minTs-1)
	}
	return wm
}

func (c *Conductor) dmlFlushAllowed(commitTs uint64) bool {
	if c.watermarkGate == WatermarkGateNone {
		return true
	}
	return commitTs <= c.ddlSourceWatermark()
}

func (c *Conductor) createDDLBypassAllowed(commitTs uint64) bool {
	switch c.watermarkGate {
	case WatermarkGateNone:
		return true
	case WatermarkGatePartitionZero:
		return commitTs <= c.ddlSourceWatermark()
	default:
		return false
	}
}

func (c *Conductor) ddlGateTargetTs() uint64 {
	if c.watermarkGate != WatermarkGatePartitionZero {
		return 0
	}
	w0 := c.ddlSourceWatermark()
	var target uint64
	if len(c.readyHeap) != 0 {
		if ts := c.readyHeap[0].entries[0].commitTs; ts > w0 {
			target = ts
		}
	}
	if len(c.pendingDDL) != 0 {
		if head := c.pendingDDL[0]; isIndependentCreateDDL(head.event) && head.commitTs > w0 {
			target = earliest(target, head.commitTs)
		}
		for i := 1; i < len(c.pendingDDL); i++ {
			if ts := c.pendingDDL[i].commitTs; ts > w0 && c.canBypassDDL(i) {
				target = earliest(target, ts)
				break
			}
		}
	}
	return target
}

func (c *Conductor) logProgress(w *writer.Writer, inBytes int64, lastLogTime *time.Time, lastInBytes, lastOutRows *int64) {
	elapsed := time.Since(*lastLogTime).Seconds()
	if elapsed <= 0 {
		return
	}

	outRows, droppedRows := w.Stats()
	inFlightEvents, inFlightBytes := w.InFlight()
	mutationCount, mutationBytes := w.MutationStats()
	checkpoint := w.Checkpoint()
	rowsPerSec := float64(outRows-*lastOutRows) / elapsed
	bytesPerSec := float64(inBytes-*lastInBytes) / elapsed

	*lastLogTime = time.Now()
	*lastInBytes = inBytes
	*lastOutRows = outRows

	fields := []zap.Field{
		zap.Float64("rowsPerSec", rowsPerSec),
		zap.Float64("bytesPerSec", bytesPerSec),
		zap.Int64("totalRows", outRows),
		zap.Int64("totalBytes", inBytes),
		zap.Uint64("watermark", c.pacer.watermark()),
		zap.Uint64("effectiveWatermark", c.effectiveWatermark()),
		zap.Uint64("checkpoint", checkpoint),
		zap.String("watermarkGate", c.watermarkGate.String()),
		zap.Int("pendingDMLTables", len(c.pendingDML)),
		zap.Int("pendingDDL", len(c.pendingDDL)),
		zap.Int("pendingDecode", c.waiting.count),
		zap.Int64("bufferedBytes", c.bufferedBytes),
		zap.Int("pausedPartitions", c.pacer.pausedCount()),
	}
	if c.pacer.throttling {
		fields = append(fields, zap.Bool("throttling", true))
	}
	if inFlightEvents != 0 {
		fields = append(fields,
			zap.Int("inFlightEvents", inFlightEvents),
			zap.Int64("inFlightBytes", inFlightBytes))
	}
	if mutationCount != 0 {
		fields = append(fields,
			zap.Int("dedupMutations", mutationCount),
			zap.Int64("dedupMutationBytes", mutationBytes))
	}
	if droppedRows != 0 {
		fields = append(fields, zap.Int64("droppedRows", droppedRows))
	}
	if checkpoint != 0 {
		fields = append(fields, zap.Duration("checkpointLag", time.Since(oracle.GetTimeFromTS(checkpoint))))
	}
	if c.waiting.minTs != 0 {
		fields = append(fields, zap.Uint64("minPendingDecode", c.waiting.minTs))
	}
	if minPartition, minWatermark, ok := c.pacer.min(); ok {
		fields = append(fields,
			zap.Int("minWatermarkPartition", minPartition),
			zap.Uint64("minPartitionWatermark", minWatermark))
	}
	if len(c.pendingDDL) > 0 {
		head := c.pendingDDL[0].event
		fields = append(fields,
			zap.Uint64("headDDLCommitTs", head.GetCommitTs()),
			zap.String("headDDLSchema", head.SchemaName),
			zap.String("headDDLTable", head.TableName))
	}

	log.Info("consumer progress", fields...)
}

func (c *Conductor) accept(future *decode.Future) uint64 {
	if future.RequireWatermarkGate {
		c.RequireWatermarkGate()
	}
	var marker uint64
	for _, e := range future.Events {
		marker = max(marker, c.acceptEvent(e, future.Payload))
	}
	marker = max(marker, c.acceptPending(future.Pending, future.Payload))
	c.releaseSchemas()
	return marker
}

func (c *Conductor) acceptPending(items []*simple.PendingMessage, payload *source.Payload) uint64 {
	var marker uint64
	for _, pending := range items {
		if released := c.schemas.ReleasedWatermark(); released != 0 && pending.CommitTs <= released {
			continue
		}
		marker = max(marker, pending.CommitTs)

		if tableInfo := c.schemas.Read(pending.Schema, pending.Table, pending.SchemaVersion); tableInfo != nil {
			dml := c.decoder.DecodePending(pending, tableInfo, payload.Partition, payload.Offset)
			c.recordTableSource(dml, payload.Partition)
			c.queueDML(dml)
			continue
		}

		itemBytes, prevWaiting := c.waiting.park(pending, payload.Partition, payload.Offset)
		c.bufferedBytes += itemBytes
		if c.watermarkGate == WatermarkGateNone && prevWaiting == 0 {
			var parked []*tableQueue
			for _, q := range c.readyHeap {
				if info := q.entries[0].event.TableInfo; info != nil &&
					info.GetSchemaName() == pending.Schema &&
					info.GetTableName() == pending.Table {
					parked = append(parked, q)
				}
			}
			for _, q := range parked {
				c.parkQueue(q)
			}
		}
	}

	return marker
}

func (c *Conductor) wakeWaiting(info *common.TableInfo) {
	items, freedBytes := c.waiting.wake(info)
	if len(items) == 0 {
		return
	}

	c.bufferedBytes -= freedBytes
	for _, item := range items {
		dml := c.decoder.DecodePending(item.pending, info, item.partition, item.offset)
		c.recordTableSource(dml, item.partition)
		c.queueDML(dml)
	}
	if c.watermarkGate == WatermarkGateNone {
		for _, q := range c.parkedDML {
			if headInfo := q.entries[0].event.TableInfo; headInfo != nil &&
				headInfo.GetSchemaName() == info.GetSchemaName() &&
				headInfo.GetTableName() == info.GetTableName() {
				c.syncTable(q)
			}
		}
	}
}

func (c *Conductor) acceptEvent(e event.Event, payload *source.Payload) uint64 {
	switch e := e.(type) {
	case *event.DMLEvent:
		c.recordTableSource(e, payload.Partition)
		c.queueDML(e)
		return e.CommitTs
	case *event.ResolvedEvent:
		c.advanceWatermark(e.ResolvedTs, payload.Partition)
	case *event.DDLEvent:
		c.wakeWaiting(e.TableInfo)
		for _, info := range e.MultipleTableInfos {
			c.wakeWaiting(info)
		}
		if e.IsBootstrap || e.Query == "" {
			return 0
		}

		key := ddl.KeyOf(e)
		if _, seen := c.seenDDLs[key]; seen {
			return e.GetCommitTs()
		}
		c.seenDDLs[key] = struct{}{}

		setDDLTableNames(e)

		if c.notifier != nil {
			if tables := ddlProcessedTables(e); len(tables) != 0 {
				c.notifier.MarkProcessed(tables, e.GetCommitTs())
			}
		}

		c.queueDDL(e)
		return e.GetCommitTs()
	}

	return 0
}

func (c *Conductor) rowBlockedByDDL(tableID int64, entry queuedDML) bool {
	if len(c.pendingDDL) == 0 || c.pendingDDL[0].commitTs >= entry.commitTs {
		return false
	}
	info := entry.event.TableInfo
	for _, ddl := range c.pendingDDL {
		if ddl.commitTs >= entry.commitTs {
			break
		}
		if ddl.blocks(tableID, info) {
			return true
		}
	}
	return false
}

func (c *Conductor) recordTableSource(dml *event.DMLEvent, partition int32) {
	if c.watermarkGate == WatermarkGateGlobal || c.pacer.partitionCount() == 0 || dml.PhysicalTableID == 0 {
		return
	}
	var name tableNameKey
	if dml.TableInfo != nil {
		name = tableNameKey{
			schema: dml.TableInfo.GetSchemaName(),
			table:  dml.TableInfo.GetTableName(),
		}
	}
	existing, ok := c.tableSources[dml.PhysicalTableID]
	if !ok {
		c.tableSources[dml.PhysicalTableID] = tableSource{
			partition: partition,
			name:      name,
		}
		return
	}
	changed := false
	if existing.partition != partition && existing.partition != -1 {
		existing.partition = -1
		changed = true
	}
	if name.table != "" && existing.name != name {
		existing.name = name
		changed = true
	}
	if changed {
		c.tableSources[dml.PhysicalTableID] = existing
	}
}

func (c *Conductor) deleteTableSources(barrier ddlBarrier) {
	for _, id := range barrier.tableIDs {
		delete(c.tableSources, id)
	}
	if len(barrier.tables) == 0 {
		return
	}
	maps.DeleteFunc(c.tableSources, func(_ int64, src tableSource) bool {
		return src.name.table != "" && slices.ContainsFunc(barrier.tables, func(target event.SchemaTableName) bool {
			return (target.SchemaName == "" || src.name.schema == "" || src.name.schema == target.SchemaName) &&
				src.name.table == target.TableName
		})
	})
}

func (c *Conductor) deleteSchemaTableSources(schema string) {
	if schema == "" {
		clear(c.tableSources)
		return
	}
	maps.DeleteFunc(c.tableSources, func(_ int64, src tableSource) bool {
		return src.name.schema == schema
	})
}

func (c *Conductor) tableHasWaiting(info *common.TableInfo) bool {
	if c.watermarkGate != WatermarkGateNone {
		return false
	}
	return c.waiting.hasTable(info)
}

func (c *Conductor) rowBlocked(tableID int64, entry queuedDML) bool {
	return c.rowBlockedByDDL(tableID, entry) || c.tableHasWaiting(entry.event.TableInfo)
}

func (c *Conductor) parkQueue(q *tableQueue) {
	if q.heapIndex >= 0 {
		heap.Remove(&c.readyHeap, q.heapIndex)
	}
	c.parkedDML[q.tableID] = q
}

func (c *Conductor) syncTable(q *tableQueue) {
	if c.rowBlocked(q.tableID, q.entries[0]) {
		c.parkQueue(q)
		return
	}
	if q.heapIndex >= 0 {
		heap.Fix(&c.readyHeap, q.heapIndex)
		return
	}
	if len(c.parkedDML) != 0 {
		delete(c.parkedDML, q.tableID)
	}
	heap.Push(&c.readyHeap, q)
}

// queueDML records a decoded row until the writer can accept it.
func (c *Conductor) queueDML(item *event.DMLEvent) {
	tableID := item.PhysicalTableID
	q := c.pendingDML[tableID]
	if q == nil {
		q = &tableQueue{
			tableID:   tableID,
			heapIndex: -1,
		}
		c.pendingDML[tableID] = q
	}

	entry := queuedDML{
		commitTs: item.CommitTs,
		event:    item,
		rowOrder: dmlRowOrder(item),
	}
	c.bufferedBytes += dmlMemoryBytes(item)

	var headChanged bool
	q.entries, headChanged = insertDMLEntry(q.entries, entry)
	if headChanged {
		c.syncTable(q)
	}
}

func (c *Conductor) canBypassDDL(index int) bool {
	if c.watermarkGate == WatermarkGateGlobal || index <= 0 || !isIndependentCreateDDL(c.pendingDDL[index].event) {
		return false
	}
	ddl := c.pendingDDL[index]
	for j := range index {
		if ddlBarriersConflict(c.pendingDDL[j], ddl) {
			return false
		}
	}
	return true
}

// queueDDL inserts a DDL event into the pending slice in CommitTs order.
func (c *Conductor) queueDDL(ddlEvent *event.DDLEvent) {
	barrier := newDDLBarrier(ddlEvent)
	index := len(c.pendingDDL)
	if index != 0 && barrier.commitTs < c.pendingDDL[index-1].commitTs {
		index = sort.Search(index, func(i int) bool {
			return c.pendingDDL[i].commitTs > barrier.commitTs
		})
	}
	c.pendingDDL = slices.Insert(c.pendingDDL, index, barrier)

	// Rows of affected tables already buffered above the DDL commit timestamp wait for it.
	var blocked []*tableQueue
	for _, q := range c.readyHeap {
		if q.entries[0].commitTs > barrier.commitTs && barrier.blocks(q.tableID, q.entries[0].event.TableInfo) {
			blocked = append(blocked, q)
		}
	}

	for _, q := range blocked {
		c.parkQueue(q)
	}
}

func (c *Conductor) hasBlockedDMLThrough(ddl ddlBarrier) bool {
	readyCandidate := len(c.readyHeap) != 0 && c.readyHeap[0].entries[0].commitTs <= ddl.commitTs
	if !readyCandidate && len(c.parkedDML) == 0 {
		return false
	}
	if ddl.scope == ddlScopeAll {
		if readyCandidate {
			return true
		}
		for _, q := range c.parkedDML {
			if q.entries[0].commitTs <= ddl.commitTs {
				return true
			}
		}
		return false
	}
	if readyCandidate {
		for _, q := range c.readyHeap {
			if q.entries[0].commitTs <= ddl.commitTs && ddl.blocks(q.tableID, q.entries[0].event.TableInfo) {
				return true
			}
		}
	}
	for _, q := range c.parkedDML {
		if q.entries[0].commitTs <= ddl.commitTs && ddl.blocks(q.tableID, q.entries[0].event.TableInfo) {
			return true
		}
	}
	return false
}

// nextReady returns the index in pendingDDL of a ready DDL (or -1) and the next
// table queue that can be written.
func (c *Conductor) nextReady() (int, *tableQueue) {
	if len(c.pendingDDL) != 0 {
		head := c.pendingDDL[0]
		if (head.commitTs <= c.effectiveWatermark() ||
			(isIndependentCreateDDL(head.event) && c.createDDLBypassAllowed(head.commitTs))) &&
			!c.hasBlockedDMLThrough(head) {
			return 0, nil
		}
		if c.watermarkGate != WatermarkGateGlobal {
			for i := 1; i < len(c.pendingDDL); i++ {
				barrier := c.pendingDDL[i]
				if c.canBypassDDL(i) && c.createDDLBypassAllowed(barrier.commitTs) && !c.hasBlockedDMLThrough(barrier) {
					return i, nil
				}
			}
		}
	}

	return -1, c.nextDML()
}

// nextDML returns the table queue holding the earliest row that can be written.
func (c *Conductor) nextDML() *tableQueue {
	if len(c.readyHeap) == 0 {
		return nil
	}

	q := c.readyHeap[0]
	if !c.dmlFlushAllowed(q.entries[0].commitTs) {
		return nil
	}

	return q
}

func (c *Conductor) popDMLEntry(q *tableQueue) queuedDML {
	entry := q.entries[0]
	c.bufferedBytes -= dmlMemoryBytes(entry.event)
	q.entries[0] = queuedDML{}
	q.entries = q.entries[1:]
	q.dropped++

	if len(q.entries) == 0 {
		heap.Remove(&c.readyHeap, q.heapIndex)
		delete(c.pendingDML, q.tableID)
		return entry
	}
	if q.dropped >= 1024 && q.dropped >= len(q.entries) {
		q.entries = slices.Clone(q.entries)
		q.dropped = 0
	}

	c.syncTable(q)
	return entry
}

func (c *Conductor) popDDLAt(index int) ddlBarrier {
	head := c.pendingDDL[index]
	c.pendingDDL = slices.Delete(c.pendingDDL, index, index+1)
	if len(c.pendingDDL) == 0 {
		c.pendingDDL = nil
	}

	for _, q := range c.parkedDML {
		if !c.rowBlocked(q.tableID, q.entries[0]) {
			delete(c.parkedDML, q.tableID)
			heap.Push(&c.readyHeap, q)
		}
	}

	return head
}

func (c *Conductor) drainTransaction(q *tableQueue, w *writer.Writer) (int, int64) {
	commitTs := q.entries[0].commitTs
	var (
		rows  int
		bytes int64
	)

	for {
		entry := c.popDMLEntry(q)
		w.AddDML(entry.event)
		rows += int(entry.event.Len())
		if entry.event.Rows != nil {
			bytes += entry.event.Rows.MemoryUsage()
		}

		// Keep every row of a non-zero CommitTs transaction together so a
		// large transaction can exceed roundRows/roundBytes instead of being
		// split across flush rounds or interleaved across tables. Zero CommitTs
		// rows (e.g. CSV without include-commit-ts) drain singly within bounds.
		if commitTs == 0 || len(q.entries) == 0 || q.entries[0].commitTs != commitTs {
			return rows, bytes
		}
	}
}

// flush hands every ready task to the writer and lets it write.
func (c *Conductor) flush(ctx context.Context, w *writer.Writer) error {
	for {
		var (
			rows         int
			bytes        int64
			readyBarrier ddlBarrier
			readyDDL     *event.DDLEvent
		)
		for rows < roundRows && bytes < roundBytes {
			ddlIdx, q := c.nextReady()
			if ddlIdx >= 0 {
				readyBarrier = c.popDDLAt(ddlIdx)
				readyDDL = readyBarrier.event
				break
			}

			if q == nil {
				break
			}

			r, b := c.drainTransaction(q, w)
			rows += r
			bytes += b
		}

		if readyDDL != nil {
			switch model.ActionType(readyDDL.Type) {
			case model.ActionRenameTable, model.ActionRenameTables, model.ActionExchangeTablePartition:
				clear(c.tableSources)
				w.ClearTableWatermarks()
			}
			c.advanceWriter(w)
			if err := w.WriteDDL(ctx, readyDDL); err != nil {
				return err
			}
			switch model.ActionType(readyDDL.Type) {
			case model.ActionDropTable, model.ActionTruncateTable:
				c.deleteTableSources(readyBarrier)
			case model.ActionDropSchema:
				c.deleteSchemaTableSources(readyDDL.SchemaName)
			}
			continue
		}

		c.advanceWriter(w)
		if err := w.Flush(ctx); err != nil {
			return err
		}
		if rows == 0 {
			return nil
		}
	}
}

func (c *Conductor) effectiveWatermark() uint64 {
	watermark := c.pacer.watermark()
	if c.waiting.minTs != 0 {
		return min(watermark, c.waiting.minTs-1)
	}

	return watermark
}

func (c *Conductor) releaseSchemas() {
	if effective := c.effectiveWatermark(); effective > c.schemas.ReleasedWatermark() {
		c.schemas.ReleaseBefore(effective)
	}
}

// advanceWatermark records resolved progress.
func (c *Conductor) advanceWatermark(ts uint64, partition int32) {
	c.pacer.advance(partition, ts)
	c.releaseSchemas()
}

func (c *Conductor) minBlockingDDLTs(tableID int64, name tableNameKey) uint64 {
	for _, ddl := range c.pendingDDL {
		if ddl.blocksTable(tableID, name.schema, name.table) {
			return ddl.commitTs
		}
	}
	return 0
}

// source.Payload progress can pass decoded events still awaiting delivery. Publish
// the earliest pending timestamp so the writer never checkpoints past it.
func (c *Conductor) advanceWriter(w *writer.Writer) {
	var pending uint64
	if len(c.readyHeap) != 0 {
		pending = earliest(pending, c.readyHeap[0].entries[0].commitTs)
	}
	if len(c.pendingDDL) != 0 {
		pending = earliest(pending, c.pendingDDL[0].commitTs)
	}
	for _, q := range c.parkedDML {
		pending = earliest(pending, q.entries[0].commitTs)
	}

	w.Advance(c.effectiveWatermark(), pending)

	if c.watermarkGate == WatermarkGateGlobal || c.pacer.partitionCount() == 0 {
		return
	}
	for tableID, src := range c.tableSources {
		c.advanceTableWriter(w, tableID, src)
	}
}

func (c *Conductor) advanceTableWriter(w *writer.Writer, tableID int64, src tableSource) {
	if src.partition < 0 {
		return
	}
	tableWM := c.pacer.partitionWatermark(src.partition)
	if c.waiting.minTs != 0 {
		tableWM = min(tableWM, c.waiting.minTs-1)
	}
	if c.watermarkGate == WatermarkGatePartitionZero {
		tableWM = min(tableWM, c.ddlSourceWatermark())
	}
	var tablePending uint64
	if q := c.pendingDML[tableID]; q != nil && len(q.entries) > 0 {
		tablePending = q.entries[0].commitTs
	}
	if ddlTs := c.minBlockingDDLTs(tableID, src.name); ddlTs != 0 {
		tablePending = earliest(tablePending, ddlTs)
	}
	w.AdvanceTable(tableID, tableWM, tablePending)
}

func (c *Conductor) confirmCheckpoint(checkpoint uint64) uint64 {
	if len(c.pendingDDL) == 0 {
		return checkpoint
	}
	ts := c.pendingDDL[0].commitTs
	if ts == 0 {
		return 0
	}
	return min(checkpoint, ts-1)
}

func earliest(current, ts uint64) uint64 {
	if current == 0 || ts < current {
		return ts
	}

	return current
}
