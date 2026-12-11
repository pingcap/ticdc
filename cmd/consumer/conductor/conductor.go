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
	"maps"
	"slices"
	"sort"
	"strings"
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

// tableSourceKey identifies one fast-flushable (physical table, partition) stream.
type tableSourceKey struct {
	tableID   int64
	partition int32
}

type tableSourceEntry struct {
	name             event.SchemaTableName
	lastWMGen        uint64
	lastWaitingMinTs uint64
	lastDDLGen       uint64
	lastPending      uint64
	published        bool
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
	// readyHeap orders unblocked fast-flush table queues by head (CommitTs, rowOrder, tableID).
	readyHeap tableHeap
	// gatedHeap orders unblocked watermark-gated table queues by head (CommitTs, rowOrder, tableID).
	gatedHeap tableHeap
	// pendingDDL holds unresolved DDL barriers sorted monotonically by CommitTs.
	pendingDDL []ddlBarrier
	// canFastFlush reports whether an independent DDL (info == nil) or a table stream
	// may flush ahead of effectiveWatermark. A nil function allows fast flush everywhere
	// unless the table appears in gatedTables.
	canFastFlush func(info *common.TableInfo, partition int32) bool
	// gatedTables records physical table IDs dynamically detected as multi-dispatcher at runtime.
	gatedTables map[int64]struct{}
	// tableSources maps active fast-flush (tableID, partition) streams to schema/table names and last published state.
	tableSources            map[tableSourceKey]*tableSourceEntry
	ddlGen                  uint64
	lastAdvanceWMGen        uint64
	lastAdvanceWaitingMinTs uint64
	lastAdvanceDDLGen       uint64
	sourcesDirty            bool
}

// New creates a conductor driven by reader metadata, decoder schema state, and
// pending-DML assembly. A non-positive pauseBytes uses the default pacer threshold.
func New(
	reader source.Reader,
	schemas *codecCommon.TableInfoProvider,
	decoder *decode.Group,
	pauseBytes int64,
	canFastFlush func(info *common.TableInfo, partition int32) bool,
) *Conductor {
	acker, _ := reader.(source.Acker)
	c := &Conductor{
		confirm:      newConfirmTracker(acker),
		waiting:      newWaitingBuffer(),
		schemas:      schemas,
		pacer:        newPacer(reader, pauseBytes),
		decoder:      decoder,
		seenDDLs:     make(map[ddl.Key]struct{}),
		pendingDML:   make(map[int64]*tableQueue),
		parkedDML:    make(map[int64]*tableQueue),
		canFastFlush: canFastFlush,
		tableSources: make(map[tableSourceKey]*tableSourceEntry),
	}

	if notifier, ok := reader.(source.SchemaNotifier); ok {
		c.notifier = notifier
	}

	return c
}

// gateTable marks tableID as multi-stream and moves its queued DMLs onto gatedHeap
// so it waits for effectiveWatermark without blocking other tables.
func (c *Conductor) gateTable(tableID int64) {
	if _, ok := c.gatedTables[tableID]; ok {
		return
	}
	if c.gatedTables == nil {
		c.gatedTables = make(map[int64]struct{})
	}
	c.gatedTables[tableID] = struct{}{}
	maps.DeleteFunc(c.tableSources, func(key tableSourceKey, _ *tableSourceEntry) bool {
		return key.tableID == tableID
	})
	if q := c.pendingDML[tableID]; q != nil && !q.gated {
		q.gated = true
		if q.heapIndex >= 0 {
			heap.Remove(&c.readyHeap, q.heapIndex)
			heap.Push(&c.gatedHeap, q)
		}
	}
	log.Warn("consumer table fast flush disabled at runtime", zap.Int64("tableID", tableID))
}

func (c *Conductor) canFastFlushDDL() bool {
	return c.canFastFlush == nil || c.canFastFlush(nil, 0)
}

func (c *Conductor) canFastFlushTable(tableID int64, info *common.TableInfo, partition int32) bool {
	if _, gated := c.gatedTables[tableID]; gated {
		return false
	}
	return c.canFastFlush == nil || c.canFastFlush(info, partition)
}

func (c *Conductor) queueHeap(q *tableQueue) *tableHeap {
	if !q.gated {
		return &c.readyHeap
	}
	return &c.gatedHeap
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
	marker      uint64
	partition   int32
	confirmable bool
	ackPos      source.AckPosition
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

	acceptFuture := func(f *decode.Future) error {
		if err := f.Ready(ctx); err != nil {
			return err
		}
		inBytes += f.Bytes
		if f.SkippedRows > 0 {
			w.AddDroppedRows(f.SkippedRows)
		}
		pos := acceptedPosition{marker: c.accept(f)}
		if f.Payload != nil {
			pos.partition = f.Payload.Partition
			pos.confirmable = f.Payload.Confirmable
			pos.ackPos = f.Payload.AckPos
		}
		accepted = append(accepted, pos)
		return nil
	}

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
				c.confirm.record(pos.marker, pos.partition, pos.confirmable, pos.ackPos)
			}
			clear(accepted)
			accepted = accepted[:0]
		}
	}
}

func (c *Conductor) syncPacer(w *writer.Writer) {
	_, mutationBytes := w.MutationStats()
	c.pacer.sync(c.bufferedBytes+mutationBytes, c.waiting.maxTs)
}

func (c *Conductor) logProgress(w *writer.Writer, inBytes int64, lastLogTime *time.Time, lastInBytes, lastOutRows *int64) {
	elapsed := time.Since(*lastLogTime).Seconds()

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
		zap.Uint64("watermark", c.pacer.global),
		zap.Uint64("effectiveWatermark", c.effectiveWatermark()),
		zap.Uint64("checkpoint", checkpoint),
		zap.Bool("fastFlush", c.canFastFlushDDL()),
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
	if future.MultiDispatcherTableID != 0 {
		c.gateTable(future.MultiDispatcherTableID)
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
			c.queueDML(dml, payload.Partition)
			continue
		}

		itemBytes, prevWaiting := c.waiting.park(pending, payload.Partition, payload.Offset)
		c.bufferedBytes += itemBytes
		if len(c.readyHeap) != 0 && prevWaiting == 0 {
			var parked []*tableQueue
			for _, q := range c.readyHeap {
				if info := q.entries[0].event.TableInfo; info.GetSchemaName() == pending.Schema &&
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
		c.queueDML(dml, item.partition)
	}
	for _, q := range c.parkedDML {
		if headInfo := q.entries[0].event.TableInfo; headInfo.GetSchemaName() == info.GetSchemaName() &&
			headInfo.GetTableName() == info.GetTableName() {
			c.syncTable(q)
		}
	}
}

func (c *Conductor) acceptEvent(e event.Event, payload *source.Payload) uint64 {
	switch e := e.(type) {
	case *event.DMLEvent:
		c.recordTableSource(e, payload.Partition)
		c.queueDML(e, payload.Partition)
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
	if len(c.pacer.watermarks) == 0 || !c.canFastFlushTable(dml.PhysicalTableID, dml.TableInfo, partition) {
		return
	}
	name := event.SchemaTableName{
		SchemaName: dml.TableInfo.GetSchemaName(),
		TableName:  dml.TableInfo.GetTableName(),
	}
	key := tableSourceKey{tableID: dml.PhysicalTableID, partition: partition}
	if entry, ok := c.tableSources[key]; ok {
		entry.name = name
		return
	}
	c.tableSources[key] = &tableSourceEntry{name: name}
	c.sourcesDirty = true
}

func (c *Conductor) deleteTableSources(barrier ddlBarrier) {
	maps.DeleteFunc(c.tableSources, func(key tableSourceKey, entry *tableSourceEntry) bool {
		if slices.Contains(barrier.tableIDs, key.tableID) {
			return true
		}
		return slices.ContainsFunc(barrier.tables, func(target event.SchemaTableName) bool {
			return (target.SchemaName == "" || strings.EqualFold(entry.name.SchemaName, target.SchemaName)) &&
				strings.EqualFold(entry.name.TableName, target.TableName)
		})
	})
}

func (c *Conductor) deleteSchemaTableSources(schema string) {
	maps.DeleteFunc(c.tableSources, func(_ tableSourceKey, entry *tableSourceEntry) bool {
		return strings.EqualFold(entry.name.SchemaName, schema)
	})
}

func (c *Conductor) rowBlocked(tableID int64, entry queuedDML) bool {
	if c.rowBlockedByDDL(tableID, entry) {
		return true
	}
	info := entry.event.TableInfo
	return c.canFastFlushTable(tableID, info, entry.partition) && c.waiting.hasTable(info)
}

func (c *Conductor) parkQueue(q *tableQueue) {
	if q.heapIndex >= 0 {
		heap.Remove(c.queueHeap(q), q.heapIndex)
	}
	c.parkedDML[q.tableID] = q
}

func (c *Conductor) syncTable(q *tableQueue) {
	if c.rowBlocked(q.tableID, q.entries[0]) {
		c.parkQueue(q)
		return
	}
	if q.heapIndex >= 0 {
		heap.Fix(c.queueHeap(q), q.heapIndex)
		return
	}
	delete(c.parkedDML, q.tableID)
	q.gated = !c.canFastFlushTable(q.tableID, q.entries[0].event.TableInfo, q.entries[0].partition)
	heap.Push(c.queueHeap(q), q)
}

// queueDML records a decoded row until the writer can accept it.
func (c *Conductor) queueDML(item *event.DMLEvent, partition int32) {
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
		commitTs:  item.CommitTs,
		event:     item,
		partition: partition,
		rowOrder:  dmlRowOrder(item),
	}
	c.bufferedBytes += dmlMemoryBytes(item)

	var headChanged bool
	q.entries, headChanged = insertDMLEntry(q.entries, entry)
	if headChanged {
		c.syncTable(q)
	}
}

func (c *Conductor) canBypassDDL(index int) bool {
	if !c.canFastFlushDDL() || index <= 0 || !isIndependentCreateDDL(c.pendingDDL[index].event) {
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
	c.ddlGen++

	// Rows of affected tables already buffered above the DDL commit timestamp wait for it.
	var blocked []*tableQueue
	for _, h := range []tableHeap{c.readyHeap, c.gatedHeap} {
		for _, q := range h {
			if q.entries[0].commitTs > barrier.commitTs && barrier.blocks(q.tableID, q.entries[0].event.TableInfo) {
				blocked = append(blocked, q)
			}
		}
	}

	for _, q := range blocked {
		c.parkQueue(q)
	}
}

func (c *Conductor) hasBlockedDMLThrough(ddl ddlBarrier) bool {
	readyCandidate := len(c.readyHeap) != 0 && c.readyHeap[0].entries[0].commitTs <= ddl.commitTs
	gatedCandidate := len(c.gatedHeap) != 0 && c.gatedHeap[0].entries[0].commitTs <= ddl.commitTs
	if !readyCandidate && !gatedCandidate && len(c.parkedDML) == 0 {
		return false
	}
	if ddl.scope == ddlScopeAll && (readyCandidate || gatedCandidate) {
		return true
	}
	hasMatch := func(queues tableHeap) bool {
		for _, q := range queues {
			if q.entries[0].commitTs <= ddl.commitTs && ddl.blocks(q.tableID, q.entries[0].event.TableInfo) {
				return true
			}
		}
		return false
	}
	if readyCandidate && hasMatch(c.readyHeap) {
		return true
	}
	if gatedCandidate && hasMatch(c.gatedHeap) {
		return true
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
	wm := c.effectiveWatermark()
	if len(c.pendingDDL) != 0 {
		fastDDL := c.canFastFlushDDL()
		head := c.pendingDDL[0]
		if (head.commitTs <= wm || (fastDDL && isIndependentCreateDDL(head.event))) &&
			!c.hasBlockedDMLThrough(head) {
			return 0, nil
		}
		if fastDDL {
			for i := 1; i < len(c.pendingDDL); i++ {
				barrier := c.pendingDDL[i]
				if c.canBypassDDL(i) && !c.hasBlockedDMLThrough(barrier) {
					return i, nil
				}
			}
		}
	}

	var best *tableQueue
	if len(c.readyHeap) != 0 {
		best = c.readyHeap[0]
	}
	if len(c.gatedHeap) != 0 && c.gatedHeap[0].entries[0].commitTs <= wm {
		if best == nil || queueBefore(c.gatedHeap[0], best) {
			best = c.gatedHeap[0]
		}
	}
	return -1, best
}

func (c *Conductor) popDMLEntry(q *tableQueue) queuedDML {
	entry := q.entries[0]
	c.bufferedBytes -= dmlMemoryBytes(entry.event)
	q.entries[0] = queuedDML{}
	q.entries = q.entries[1:]
	q.dropped++

	if len(q.entries) == 0 {
		heap.Remove(c.queueHeap(q), q.heapIndex)
		delete(c.pendingDML, q.tableID)
		c.sourcesDirty = true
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
	c.ddlGen++

	if len(c.parkedDML) == 0 {
		return head
	}

	unblock := func(q *tableQueue) {
		if q != nil && !c.rowBlocked(q.tableID, q.entries[0]) {
			delete(c.parkedDML, q.tableID)
			q.gated = !c.canFastFlushTable(q.tableID, q.entries[0].event.TableInfo, q.entries[0].partition)
			heap.Push(c.queueHeap(q), q)
		}
	}

	if head.scope == ddlScopeTables && len(head.tables) == 0 {
		for _, id := range head.tableIDs {
			unblock(c.parkedDML[id])
		}
		return head
	}

	for _, q := range c.parkedDML {
		if head.blocks(q.tableID, q.entries[0].event.TableInfo) {
			unblock(q)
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
		w.AddDML(entry.event, entry.partition)
		rows += int(entry.event.Len())
		bytes += entry.event.Rows.MemoryUsage()

		// Keep every row of a transaction together so a large transaction can
		// exceed roundRows/roundBytes instead of being split across flush
		// rounds or interleaved across tables.
		if len(q.entries) == 0 || q.entries[0].commitTs != commitTs {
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
	watermark := c.pacer.global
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

func (c *Conductor) minBlockingDDLTs(tableID int64, name event.SchemaTableName) uint64 {
	for _, ddl := range c.pendingDDL {
		if ddl.blocksTable(tableID, name.SchemaName, name.TableName) {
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
	if len(c.gatedHeap) != 0 {
		pending = earliest(pending, c.gatedHeap[0].entries[0].commitTs)
	}
	if len(c.pendingDDL) != 0 {
		pending = earliest(pending, c.pendingDDL[0].commitTs)
	}
	for _, q := range c.parkedDML {
		pending = earliest(pending, q.entries[0].commitTs)
	}

	w.Advance(c.effectiveWatermark(), pending)

	if len(c.pacer.watermarks) == 0 || len(c.tableSources) == 0 {
		c.sourcesDirty = false
		return
	}
	anyWMGen := c.pacer.anyWMGen
	waitingMinTs := c.waiting.minTs
	if !c.sourcesDirty &&
		len(c.pendingDML) == 0 &&
		anyWMGen == c.lastAdvanceWMGen &&
		waitingMinTs == c.lastAdvanceWaitingMinTs &&
		c.ddlGen == c.lastAdvanceDDLGen {
		return
	}

	var globalDDLTs uint64
	if len(c.pendingDDL) > 0 && c.pendingDDL[0].scope == ddlScopeAll {
		globalDDLTs = c.pendingDDL[0].commitTs
	}
	for key, entry := range c.tableSources {
		c.advanceTableWriter(w, key, entry, waitingMinTs, globalDDLTs)
	}
	c.lastAdvanceWMGen = anyWMGen
	c.lastAdvanceWaitingMinTs = waitingMinTs
	c.lastAdvanceDDLGen = c.ddlGen
	c.sourcesDirty = false
}

func (c *Conductor) advanceTableWriter(w *writer.Writer, key tableSourceKey, entry *tableSourceEntry, waitingMinTs, globalDDLTs uint64) {
	wmGen := c.pacer.wmGen[key.partition]
	var dmlPending uint64
	if q := c.pendingDML[key.tableID]; q != nil {
		dmlPending = q.entries[0].commitTs
	}
	if entry.published &&
		wmGen == entry.lastWMGen &&
		waitingMinTs == entry.lastWaitingMinTs &&
		c.ddlGen == entry.lastDDLGen &&
		dmlPending == entry.lastPending {
		return
	}

	tableWM := c.pacer.partitionWatermark(key.partition)
	if waitingMinTs != 0 {
		tableWM = min(tableWM, waitingMinTs-1)
	}
	tablePending := dmlPending
	if globalDDLTs != 0 {
		tablePending = earliest(tablePending, globalDDLTs)
	} else if len(c.pendingDDL) != 0 {
		if ddlTs := c.minBlockingDDLTs(key.tableID, entry.name); ddlTs != 0 {
			tablePending = earliest(tablePending, ddlTs)
		}
	}
	w.AdvanceTable(key.tableID, key.partition, tableWM, tablePending)
	entry.lastWMGen = wmGen
	entry.lastWaitingMinTs = waitingMinTs
	entry.lastDDLGen = c.ddlGen
	entry.lastPending = dmlPending
	entry.published = true
}

func (c *Conductor) confirmCheckpoint(checkpoint uint64) uint64 {
	if len(c.pendingDDL) == 0 {
		return checkpoint
	}
	return min(checkpoint, c.pendingDDL[0].commitTs-1)
}

func earliest(current, ts uint64) uint64 {
	if current == 0 || ts < current {
		return ts
	}

	return current
}
