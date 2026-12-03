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
	"cmp"
	"container/heap"
	"context"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/decode"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/cmd/consumer/writer"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/simple"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// sourcePosition is one confirmable input position on a source partition.
type sourcePosition struct {
	// through is the highest CommitTs covered up to this position.
	through uint64
	// ack hides transport-specific handles (Kafka offsets, Pulsar IDs) from Conductor.
	ack func(context.Context) error
}

// waitingSchemaKey identifies the schema version a parked Simple DML needs.
type waitingSchemaKey struct {
	schema  string
	table   string
	version uint64
}

// waitingDML retains a parked Simple DML with its source position for
// post-decode partition validation and panic diagnostics once woken.
type waitingDML struct {
	pending   *simple.PendingMessage
	partition int32
	offset    int64
	bytes     int64
}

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
)

// Conductor coordinates write ordering and completion progress.
type Conductor struct {
	// positionsMu guards positions and checkpoint shared with the confirm loop.
	positions   map[int32][]sourcePosition
	checkpoint  uint64
	positionsMu sync.Mutex

	schemas  *codecCommon.TableInfoProvider
	notifier source.SchemaNotifier
	pacer    *pacer
	// decoder assembles woken Simple DMLs serially via DecodePending.
	decoder *decode.Group

	// confirmable wakes the confirm goroutine when positions or checkpoint advance.
	confirmable chan struct{}

	// pendingDML indexes all buffered per-table queues; readyHeap holds only
	// queues whose head row is not blocked behind pendingDDL (ordered by CommitTs).
	pendingDML    map[int64]*tableQueue
	bufferedBytes int64
	readyHeap     tableHeap
	pendingDDL    []*event.DDLEvent

	// waiting parks Simple DMLs whose schema version has not arrived yet,
	// single-goroutine owned by run.
	waiting      map[waitingSchemaKey][]waitingDML
	waitingCount int
	minWaitingTs uint64
	maxWaitingTs uint64
}

// New creates a conductor driven by reader metadata, decoder schema state, and
// pending-DML assembly.
func New(reader source.Reader, schemas *codecCommon.TableInfoProvider, decoder *decode.Group) *Conductor {
	c := &Conductor{
		schemas:     schemas,
		pacer:       newPacer(reader),
		decoder:     decoder,
		confirmable: make(chan struct{}, 1),
		positions:   make(map[int32][]sourcePosition),
		pendingDML:  make(map[int64]*tableQueue),
		waiting:     make(map[waitingSchemaKey][]waitingDML),
	}

	if notifier, ok := reader.(source.SchemaNotifier); ok {
		c.notifier = notifier
	}

	return c
}

// Start runs the ordering loop and the confirmation loop.
func (c *Conductor) Start(ctx context.Context, tasks <-chan *decode.Future, w *writer.Writer) error {
	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return c.run(ctx, tasks, w)
	})
	g.Go(func() error {
		return c.confirm(ctx)
	})

	return g.Wait()
}

func (c *Conductor) run(ctx context.Context, tasks <-chan *decode.Future, w *writer.Writer) error {
	var (
		inBytes     int64
		lastInBytes int64
		lastOutRows int64
	)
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
			c.observeCheckpoint(c.confirmCheckpoint(w.Checkpoint()))
		case future := <-tasks:
			if err := future.Ready(ctx); err != nil {
				return err
			}
			inBytes += future.Bytes

			marker := c.accept(future)

			if err := c.flush(ctx, w); err != nil {
				if ctx.Err() == nil {
					log.Error("consumer DML submission failed", zap.Error(err))
				}
				return err
			}
			c.pacer.sync(c.bufferedBytes, c.maxWaitingTs)

			c.observeCheckpoint(c.confirmCheckpoint(w.Checkpoint()))
			c.recordPosition(marker, future.Payload)
		}
	}
}

func (c *Conductor) logProgress(w *writer.Writer, inBytes int64, lastLogTime *time.Time, lastInBytes, lastOutRows *int64) {
	elapsed := time.Since(*lastLogTime).Seconds()
	if elapsed <= 0 {
		return
	}

	outRows, droppedRows := w.Stats()
	inFlightEvents, inFlightBytes := w.InFlight()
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
		zap.Int("pendingDMLTables", len(c.pendingDML)),
		zap.Int("pendingDDL", len(c.pendingDDL)),
		zap.Int("pendingDecode", c.waitingCount),
		zap.Int64("bufferedBytes", c.bufferedBytes),
		zap.Int("pausedPartitions", c.pacer.pausedCount()),
	}
	if inFlightEvents != 0 {
		fields = append(fields,
			zap.Int("inFlightEvents", inFlightEvents),
			zap.Int64("inFlightBytes", inFlightBytes))
	}
	if droppedRows != 0 {
		fields = append(fields, zap.Int64("droppedRows", droppedRows))
	}
	if checkpoint != 0 {
		fields = append(fields, zap.Duration("checkpointLag", time.Since(oracle.GetTimeFromTS(checkpoint))))
	}
	if c.minWaitingTs != 0 {
		fields = append(fields, zap.Uint64("minPendingDecode", c.minWaitingTs))
	}
	if minPartition, minWatermark, ok := c.pacer.min(); ok {
		fields = append(fields,
			zap.Int("minWatermarkPartition", minPartition),
			zap.Uint64("minPartitionWatermark", minWatermark))
	}
	if len(c.pendingDDL) > 0 {
		head := c.pendingDDL[0]
		fields = append(fields,
			zap.Uint64("headDDLCommitTs", head.GetCommitTs()),
			zap.String("headDDLSchema", head.SchemaName),
			zap.String("headDDLTable", head.TableName))
	}

	log.Info("consumer progress", fields...)
}

func (c *Conductor) accept(future *decode.Future) uint64 {
	marker := future.Marker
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
			c.queueDML(c.decoder.DecodePending(pending, tableInfo, payload.Partition, payload.Offset))
			continue
		}

		itemBytes := max(pending.Bytes*waitingDMLHeapFactor, waitingDMLMinBytes)
		key := waitingSchemaKey{
			schema:  pending.Schema,
			table:   pending.Table,
			version: pending.SchemaVersion,
		}
		c.waiting[key] = append(c.waiting[key], waitingDML{
			pending:   pending,
			partition: payload.Partition,
			offset:    payload.Offset,
			bytes:     itemBytes,
		})
		c.waitingCount++
		c.bufferedBytes += itemBytes
		if pending.CommitTs != 0 {
			if c.minWaitingTs == 0 || pending.CommitTs < c.minWaitingTs {
				c.minWaitingTs = pending.CommitTs
			}
			if pending.CommitTs > c.maxWaitingTs {
				c.maxWaitingTs = pending.CommitTs
			}
		}
	}

	return marker
}

func (c *Conductor) wakeWaiting(info *common.TableInfo) {
	if info == nil || info.TableName.Schema == "" || info.TableName.Table == "" {
		return
	}

	key := waitingSchemaKey{
		schema:  info.TableName.Schema,
		table:   info.TableName.Table,
		version: info.GetUpdateTS(),
	}
	items := c.waiting[key]
	if len(items) == 0 {
		return
	}

	delete(c.waiting, key)
	c.waitingCount -= len(items)
	for _, item := range items {
		c.bufferedBytes -= item.bytes
		c.queueDML(c.decoder.DecodePending(item.pending, info, item.partition, item.offset))
	}
	c.recomputeWaitingBounds()
}

func (c *Conductor) recomputeWaitingBounds() {
	var minTs, maxTs uint64
	for _, items := range c.waiting {
		for _, item := range items {
			ts := item.pending.CommitTs
			if ts == 0 {
				continue
			}
			if minTs == 0 || ts < minTs {
				minTs = ts
			}
			if ts > maxTs {
				maxTs = ts
			}
		}
	}
	c.minWaitingTs = minTs
	c.maxWaitingTs = maxTs
}

func (c *Conductor) acceptEvent(e event.Event, payload *source.Payload) uint64 {
	switch e := e.(type) {
	case *event.DMLEvent:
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

// recordPosition registers a confirmable source position once its decoded events
// have been accepted and flushed.
func (c *Conductor) recordPosition(marker uint64, payload *source.Payload) {
	if payload == nil || payload.Ack == nil {
		return
	}

	c.positionsMu.Lock()
	pending := c.positions[payload.Partition]
	through := marker
	if n := len(pending); n != 0 {
		if through <= pending[n-1].through && (c.checkpoint == 0 || pending[n-1].through > c.checkpoint) {
			pending[n-1].ack = payload.Ack
			c.positionsMu.Unlock()
			notifyConfirmation(c.confirmable)
			return
		}
		through = max(through, pending[n-1].through)
	}
	c.positions[payload.Partition] = append(pending, sourcePosition{through: through, ack: payload.Ack})
	c.positionsMu.Unlock()

	notifyConfirmation(c.confirmable)
}

// tableQueue holds one table's pending DMLs ordered by (CommitTs, dmlRowOrder).
type tableQueue struct {
	tableID int64
	rows    []*event.DMLEvent
	dropped int
	// heapIndex records the index in readyHeap, or -1 when blocked behind pendingDDL.
	heapIndex int
}

type tableHeap []*tableQueue

func (h tableHeap) Len() int { return len(h) }

func (h tableHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	if a.rows[0].CommitTs != b.rows[0].CommitTs {
		return a.rows[0].CommitTs < b.rows[0].CommitTs
	}

	if oa, ob := dmlRowOrder(a.rows[0]), dmlRowOrder(b.rows[0]); oa != ob {
		return oa < ob
	}

	return a.tableID < b.tableID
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

// dmlRowOrder orders same-table, same-CommitTs events when a split UPDATE
// (DELETE + INSERT) or same-transaction DELETE/UPDATE/INSERT pair arrives out of
// order across partitions or storage files.
func dmlRowOrder(dml *event.DMLEvent) int {
	if len(dml.RowTypes) == 0 {
		return 1
	}

	first := dml.RowTypes[0]
	for _, rt := range dml.RowTypes[1:] {
		if rt != first {
			return 1
		}
	}

	switch first {
	case common.RowTypeDelete:
		return 0
	case common.RowTypeInsert:
		return 2
	default:
		return 1
	}
}

func dmlBefore(a, b *event.DMLEvent) bool {
	if a.CommitTs != b.CommitTs {
		return a.CommitTs < b.CommitTs
	}

	return dmlRowOrder(a) < dmlRowOrder(b)
}

func insertDML(rows []*event.DMLEvent, item *event.DMLEvent) ([]*event.DMLEvent, bool) {
	if len(rows) == 0 || !dmlBefore(item, rows[len(rows)-1]) {
		return append(rows, item), len(rows) == 0
	}

	index := sort.Search(len(rows), func(i int) bool {
		return dmlBefore(item, rows[i])
	})

	return slices.Insert(rows, index, item), index == 0
}

func (c *Conductor) rowBlockedByDDL(item *event.DMLEvent) bool {
	return len(c.pendingDDL) != 0 && item.CommitTs > c.pendingDDL[0].GetCommitTs()
}

func (c *Conductor) syncTable(q *tableQueue) {
	blocked := c.rowBlockedByDDL(q.rows[0])
	inHeap := q.heapIndex >= 0
	if blocked == !inHeap {
		if !blocked {
			heap.Fix(&c.readyHeap, q.heapIndex)
		}
		return
	}

	if !inHeap {
		heap.Push(&c.readyHeap, q)
		return
	}

	heap.Remove(&c.readyHeap, q.heapIndex)
}

// queueDML records a decoded row until the writer can accept it.
func (c *Conductor) queueDML(item *event.DMLEvent) {
	c.bufferedBytes += dmlMemoryBytes(item)
	tableID := item.PhysicalTableID

	q := c.pendingDML[tableID]
	if q == nil {
		q = &tableQueue{
			tableID:   tableID,
			rows:      []*event.DMLEvent{item},
			heapIndex: -1,
		}
		c.pendingDML[tableID] = q

		if !c.rowBlockedByDDL(item) {
			heap.Push(&c.readyHeap, q)
		}
		return
	}

	// A source may deliver an earlier timestamp or split DELETE before resolution.
	var headChanged bool
	q.rows, headChanged = insertDML(q.rows, item)
	if headChanged {
		c.syncTable(q)
	}
}

// queueDDL inserts a DDL event into the pending slice in CommitTs order.
func (c *Conductor) queueDDL(ddlEvent *event.DDLEvent) {
	ts := ddlEvent.GetCommitTs()
	index := len(c.pendingDDL)
	if index != 0 && ts < c.pendingDDL[index-1].GetCommitTs() {
		index = sort.Search(index, func(i int) bool {
			return c.pendingDDL[i].GetCommitTs() > ts
		})
	}
	c.pendingDDL = slices.Insert(c.pendingDDL, index, ddlEvent)

	// Rows already buffered above the DDL commit timestamp wait for it.
	var blocked []*tableQueue
	for _, q := range c.readyHeap {
		if q.rows[0].CommitTs > ts {
			blocked = append(blocked, q)
		}
	}

	for _, q := range blocked {
		heap.Remove(&c.readyHeap, q.heapIndex)
	}
}

// nextReady returns the DDL at the head of the pending order and the next row
// that can be written. The DDL wins whenever it is not blocked by rows.
func (c *Conductor) nextReady() (*event.DDLEvent, *event.DMLEvent) {
	if len(c.pendingDDL) != 0 {
		head := c.pendingDDL[0]
		if head.GetCommitTs() <= c.effectiveWatermark() &&
			(len(c.readyHeap) == 0 || c.readyHeap[0].rows[0].CommitTs > head.GetCommitTs()) {
			return head, nil
		}
	}

	return nil, c.nextDML()
}

// nextDML returns the earliest row that can be written.
func (c *Conductor) nextDML() *event.DMLEvent {
	if len(c.readyHeap) == 0 {
		return nil
	}

	head := c.readyHeap[0].rows[0]
	if head.CommitTs > c.effectiveWatermark() {
		return nil
	}

	return head
}

func (c *Conductor) popDML(row *event.DMLEvent) {
	c.bufferedBytes -= dmlMemoryBytes(row)
	q := c.pendingDML[row.PhysicalTableID]
	q.rows[0] = nil
	q.rows = q.rows[1:]
	q.dropped++

	if len(q.rows) == 0 {
		if q.heapIndex >= 0 {
			heap.Remove(&c.readyHeap, q.heapIndex)
		}
		delete(c.pendingDML, q.tableID)
		return
	}
	if q.dropped >= 1024 && q.dropped >= len(q.rows) {
		q.rows = slices.Clone(q.rows)
		q.dropped = 0
	}

	c.syncTable(q)
}

func (c *Conductor) popDDL() *event.DDLEvent {
	head := c.pendingDDL[0]
	c.pendingDDL[0] = nil
	c.pendingDDL = c.pendingDDL[1:]
	if len(c.pendingDDL) == 0 {
		c.pendingDDL = nil
	}

	for _, q := range c.pendingDML {
		if q.heapIndex < 0 && !c.rowBlockedByDDL(q.rows[0]) {
			heap.Push(&c.readyHeap, q)
		}
	}

	return head
}

func (c *Conductor) drainTransaction(row *event.DMLEvent, w *writer.Writer) (int, int64) {
	tableID := row.PhysicalTableID
	commitTs := row.CommitTs
	var (
		rows  int
		bytes int64
	)
	for {
		c.popDML(row)
		w.AddDML(row)
		rows += int(row.Len())
		bytes += row.Rows.MemoryUsage()

		// Keep every row of a non-zero CommitTs transaction together so a
		// large transaction can exceed roundRows/roundBytes instead of being
		// split across flush rounds or interleaved across tables. Zero CommitTs
		// rows (e.g. CSV without include-commit-ts) drain singly within bounds.
		if commitTs == 0 {
			return rows, bytes
		}
		q := c.pendingDML[tableID]
		if q == nil || q.heapIndex < 0 || q.rows[0].CommitTs != commitTs {
			return rows, bytes
		}
		row = q.rows[0]
	}
}

// flush hands every ready task to the writer and lets it write.
func (c *Conductor) flush(ctx context.Context, w *writer.Writer) error {
	for {
		var (
			rows     int
			bytes    int64
			readyDDL *event.DDLEvent
		)
		for rows < roundRows && bytes < roundBytes {
			ddlEvent, row := c.nextReady()
			if ddlEvent != nil {
				readyDDL = c.popDDL()
				break
			}

			if row == nil {
				break
			}

			r, b := c.drainTransaction(row, w)
			rows += r
			bytes += b
		}

		c.advanceWriter(w)
		if readyDDL != nil {
			if err := w.WriteDDL(ctx, readyDDL); err != nil {
				return err
			}
			continue
		}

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
	if c.minWaitingTs != 0 {
		return min(watermark, c.minWaitingTs-1)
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

func dmlMemoryBytes(item *event.DMLEvent) int64 {
	return dmlEventOverheadBytes + item.Rows.MemoryUsage()
}

// source.Payload progress can pass decoded events still awaiting delivery. Publish
// the earliest pending timestamp so the writer never checkpoints past it.
func (c *Conductor) advanceWriter(w *writer.Writer) {
	var pending uint64
	if len(c.readyHeap) != 0 {
		pending = earliest(pending, c.readyHeap[0].rows[0].CommitTs)
	}
	if len(c.pendingDDL) != 0 {
		pending = earliest(pending, c.pendingDDL[0].GetCommitTs())
	}

	w.Advance(c.effectiveWatermark(), pending)
}

func (c *Conductor) confirmCheckpoint(checkpoint uint64) uint64 {
	if len(c.pendingDDL) == 0 {
		return checkpoint
	}
	ts := c.pendingDDL[0].GetCommitTs()
	if ts == 0 {
		return 0
	}
	return min(checkpoint, ts-1)
}

// observeCheckpoint publishes a durable checkpoint and wakes the confirm loop.
func (c *Conductor) observeCheckpoint(checkpoint uint64) {
	c.positionsMu.Lock()
	if c.checkpoint == checkpoint {
		c.positionsMu.Unlock()
		return
	}
	c.checkpoint = checkpoint
	c.positionsMu.Unlock()

	notifyConfirmation(c.confirmable)
}

type readyAck struct {
	partition int32
	count     int
	ack       func(context.Context) error
}

func (c *Conductor) confirm(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-c.confirmable:
			c.positionsMu.Lock()
			checkpoint := c.checkpoint
			c.positionsMu.Unlock()
			if checkpoint == 0 {
				continue
			}

			c.ackPositions(ctx, checkpoint)
		}
	}
}

// ackPositions acknowledges the checkpoint-covered prefix of every partition.
// Superseded prefix entries are dropped immediately, while the final covered
// position remains queued until subsequent watermark progress or incoming
// positions re-trigger confirmation if acknowledgement fails before shutdown.
func (c *Conductor) ackPositions(ctx context.Context, checkpoint uint64) {
	c.positionsMu.Lock()
	var ready []readyAck
	for partition, pending := range c.positions {
		count := sort.Search(len(pending), func(i int) bool {
			return pending[i].through > checkpoint
		})
		if count > 0 {
			ready = append(ready, readyAck{
				partition: partition,
				count:     count,
				ack:       pending[count-1].ack,
			})
		}
	}
	c.positionsMu.Unlock()

	for _, item := range ready {
		if err := item.ack(ctx); err != nil {
			if ctx.Err() == nil {
				log.Warn("consumer input confirmation failed", zap.Error(err))
				c.dropPositions(item.partition, item.count-1)
			}
			continue
		}

		c.dropPositions(item.partition, item.count)
	}
}

func (c *Conductor) dropPositions(partition int32, count int) {
	c.positionsMu.Lock()
	defer c.positionsMu.Unlock()

	pending := c.positions[partition]
	if count <= 0 || len(pending) == 0 {
		return
	}

	pending = slices.Delete(pending, 0, min(count, len(pending)))
	if len(pending) == 0 && cap(pending) > 1024 {
		c.positions[partition] = nil
		return
	}
	if cap(pending) > 1024 && len(pending)*4 < cap(pending) {
		pending = slices.Clone(pending)
	}
	c.positions[partition] = pending
}

func earliest(current, ts uint64) uint64 {
	if current == 0 || ts < current {
		return ts
	}

	return current
}

func setDDLTableNames(ddl *event.DDLEvent) {
	// Decoder table IDs describe metadata already observed, not the complete
	// scope of rename, exchange, or CREATE TABLE LIKE. Extract their logical names.
	switch model.ActionType(ddl.Type) {
	case model.ActionRenameTable, model.ActionRenameTables, model.ActionExchangeTablePartition, model.ActionCreateTable:
		stmt, err := parser.New().ParseOneStmt(ddl.Query, "", "")
		if err != nil {
			log.Panic("consumer DDL query parsing failed", zap.String("query", ddl.Query), zap.Error(err))
		}

		switch stmt := stmt.(type) {
		case *ast.CreateTableStmt:
			// CREATE fences its new table and, for LIKE, the source table.
			ddl.BlockedTables = &event.InfluencedTables{InfluenceType: event.InfluenceTypeNormal}
			if stmt.ReferTable != nil {
				ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, stmt.Table, stmt.ReferTable)
			}
		case *ast.RenameTableStmt:
			for _, pair := range stmt.TableToTables {
				ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, pair.OldTable, pair.NewTable)
			}
		case *ast.AlterTableStmt:
			ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, stmt.Table)
			for _, spec := range stmt.Specs {
				if spec.Tp == ast.AlterTableExchangePartition || spec.Tp == ast.AlterTableRenameTable {
					ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, spec.NewTable)
				}
			}
		}
	}
}

func ddlProcessedTables(ddlEvent *event.DDLEvent) []event.SchemaTableName {
	var tables []event.SchemaTableName
	add := func(schema, table string) {
		if schema == "" && table == "" {
			return
		}

		entry := event.SchemaTableName{SchemaName: schema, TableName: table}
		if !slices.Contains(tables, entry) {
			tables = append(tables, entry)
		}
	}
	add(ddlEvent.SchemaName, ddlEvent.TableName)
	add(ddlEvent.ExtraSchemaName, ddlEvent.ExtraTableName)

	// CREATE TABLE ... LIKE ... only fences the referenced table at the DDL
	// barrier; it does not bump the source table's Storage TableVersion.
	if model.ActionType(ddlEvent.Type) != model.ActionCreateTable {
		for _, name := range ddlEvent.BlockedTableNames {
			add(name.SchemaName, name.TableName)
		}
	}

	for _, info := range ddlEvent.MultipleTableInfos {
		if info != nil {
			add(info.GetSchemaName(), info.GetTableName())
		}
	}

	return tables
}

func appendDDLTableNames(names []event.SchemaTableName, defaultSchema string, tables ...*ast.TableName) []event.SchemaTableName {
	for _, table := range tables {
		if table == nil {
			continue
		}

		names = append(names, event.SchemaTableName{
			SchemaName: cmp.Or(table.Schema.O, defaultSchema),
			TableName:  table.Name.O,
		})
	}

	return names
}

func notifyConfirmation(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
