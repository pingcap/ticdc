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
	"math"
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

type queuedDML struct {
	row       *event.DMLEvent
	partition int32
	bytes     int64
}

const (
	// roundRows bounds the rows handed to the writer in one round.
	roundRows = 1024
	// roundBytes bounds the encoded bytes handed to the writer in one round.
	roundBytes = 2 << 20
	// maxTotalPendingBytes targets the aggregate per-partition pause threshold
	// across all partitions of a partitioned source.
	maxTotalPendingBytes int64 = 128 << 20
	// maxPartitionPauseBytes caps any single partition's buffer before pausing.
	maxPartitionPauseBytes int64 = 8 << 20
	// minPartitionPauseBytes sets the floor for each partition's pause threshold.
	minPartitionPauseBytes int64 = 1 << 20
	// dmlEventOverheadBytes approximates per-event metadata beyond row chunk bytes.
	dmlEventOverheadBytes int64 = 512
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
	pauser   source.Pauser
	// decoder assembles woken Simple DMLs serially via DecodePending.
	decoder *decode.Group

	// confirmable wakes the confirm goroutine when positions or checkpoint advance.
	confirmable chan struct{}

	// partitionWatermarks holds each partition's resolved timestamp; watermark is
	// their global minimum once every partition has reported.
	partitionWatermarks   []uint64
	partitionPendingBytes []int64
	pausedPartitions      []bool
	pausedCount           int
	pendingDMLBytes       int64
	partitionPauseBytes   int64
	partitionResumeBytes  int64
	watermark             uint64

	// pendingDML indexes all buffered per-table queues; readyHeap holds only
	// queues whose head row is not blocked behind pendingDDL (ordered by CommitTs).
	pendingDML map[int64]*tableQueue
	readyHeap  tableHeap
	pendingDDL []*event.DDLEvent

	// waiting parks Simple DMLs whose schema version has not arrived yet,
	// single-goroutine owned by run.
	waiting      map[waitingSchemaKey][]waitingDML
	waitingCount int
	minWaitingTs uint64
}

// New creates a conductor driven by reader metadata, decoder schema state, and
// pending-DML assembly.
func New(reader source.Reader, schemas *codecCommon.TableInfoProvider, decoder *decode.Group) *Conductor {
	partitions := reader.Partitions()
	pauseBytes, resumeBytes := partitionBufferLimits(partitions)
	c := &Conductor{
		schemas:               schemas,
		decoder:               decoder,
		confirmable:           make(chan struct{}, 1),
		positions:             make(map[int32][]sourcePosition),
		partitionWatermarks:   make([]uint64, partitions),
		partitionPendingBytes: make([]int64, partitions),
		pausedPartitions:      make([]bool, partitions),
		partitionPauseBytes:   pauseBytes,
		partitionResumeBytes:  resumeBytes,
		pendingDML:            make(map[int64]*tableQueue),
		waiting:               make(map[waitingSchemaKey][]waitingDML),
	}

	if notifier, ok := reader.(source.SchemaNotifier); ok {
		c.notifier = notifier
	}
	if pauser, ok := reader.(source.Pauser); ok {
		c.pauser = pauser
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
			c.syncPartitionPacing()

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
		zap.Uint64("watermark", c.watermark),
		zap.Uint64("effectiveWatermark", c.effectiveWatermark()),
		zap.Uint64("checkpoint", checkpoint),
		zap.Int("pendingDMLTables", len(c.pendingDML)),
		zap.Int64("pendingDMLBytes", c.pendingDMLBytes),
		zap.Int("pendingDDL", len(c.pendingDDL)),
		zap.Int("pendingDecode", c.waitingCount),
	}
	if c.pausedCount > 0 {
		fields = append(fields, zap.Int("pausedPartitions", c.pausedCount))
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
	if len(c.partitionWatermarks) > 0 {
		minPartition := 0
		minWatermark := c.partitionWatermarks[0]
		for i, resolved := range c.partitionWatermarks[1:] {
			if resolved < minWatermark {
				minPartition = i + 1
				minWatermark = resolved
			}
		}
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
	marker = max(marker, c.acceptPending(future.Pending, future.Payload, future.Bytes))
	c.releaseSchemas()
	return marker
}

func (c *Conductor) acceptPending(items []*simple.PendingMessage, payload *source.Payload, payloadBytes int64) uint64 {
	var (
		marker       uint64
		perItemBytes int64
		offset       int64
	)
	partition := payloadPartition(payload)
	if payload != nil {
		offset = payload.Offset
	}
	if len(items) > 0 {
		perItemBytes = max(payloadBytes/int64(len(items)), dmlEventOverheadBytes)
	}
	for _, pending := range items {
		if released := c.schemas.ReleasedWatermark(); released != 0 && pending.CommitTs <= released {
			continue
		}
		marker = max(marker, pending.CommitTs)

		if tableInfo := c.schemas.Read(pending.Schema, pending.Table, pending.SchemaVersion); tableInfo != nil {
			c.queueDML(c.decoder.DecodePending(pending, tableInfo, partition, offset), partition)
			continue
		}

		key := waitingSchemaKey{
			schema:  pending.Schema,
			table:   pending.Table,
			version: pending.SchemaVersion,
		}
		c.waiting[key] = append(c.waiting[key], waitingDML{
			pending:   pending,
			partition: partition,
			offset:    offset,
			bytes:     perItemBytes,
		})
		c.addPartitionBytes(partition, perItemBytes)
		c.waitingCount++
		if pending.CommitTs != 0 && (c.minWaitingTs == 0 || pending.CommitTs < c.minWaitingTs) {
			c.minWaitingTs = pending.CommitTs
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
		c.subPartitionBytes(item.partition, item.bytes)
		c.queueDML(c.decoder.DecodePending(item.pending, info, item.partition, item.offset), item.partition)
	}
	c.recomputeMinWaiting()
}

func (c *Conductor) recomputeMinWaiting() {
	var minTs uint64
	for _, items := range c.waiting {
		for _, item := range items {
			if ts := item.pending.CommitTs; ts != 0 && (minTs == 0 || ts < minTs) {
				minTs = ts
			}
		}
	}
	c.minWaitingTs = minTs
}

func (c *Conductor) acceptEvent(e event.Event, payload *source.Payload) uint64 {
	switch e := e.(type) {
	case *event.DMLEvent:
		c.queueDML(e, payloadPartition(payload))
		return e.CommitTs
	case *event.ResolvedEvent:
		c.advanceWatermark(e.ResolvedTs, payloadPartition(payload))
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
	rows    []queuedDML
	dropped int
	// heapIndex records the index in readyHeap, or -1 when blocked behind pendingDDL.
	heapIndex int
}

type tableHeap []*tableQueue

func (h tableHeap) Len() int { return len(h) }

func (h tableHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	if a.rows[0].row.CommitTs != b.rows[0].row.CommitTs {
		return a.rows[0].row.CommitTs < b.rows[0].row.CommitTs
	}

	if oa, ob := dmlRowOrder(a.rows[0].row), dmlRowOrder(b.rows[0].row); oa != ob {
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

func insertDML(rows []queuedDML, item queuedDML) ([]queuedDML, bool) {
	if len(rows) == 0 || !dmlBefore(item.row, rows[len(rows)-1].row) {
		return append(rows, item), len(rows) == 0
	}

	index := sort.Search(len(rows), func(i int) bool {
		return dmlBefore(item.row, rows[i].row)
	})

	return slices.Insert(rows, index, item), index == 0
}

func (c *Conductor) rowBlockedByDDL(item *event.DMLEvent) bool {
	return len(c.pendingDDL) != 0 && item.CommitTs > c.pendingDDL[0].GetCommitTs()
}

func (c *Conductor) syncTable(q *tableQueue) {
	blocked := c.rowBlockedByDDL(q.rows[0].row)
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
func (c *Conductor) queueDML(item *event.DMLEvent, partition int32) {
	bytes := dmlMemoryBytes(item)
	c.pendingDMLBytes += bytes
	c.addPartitionBytes(partition, bytes)

	entry := queuedDML{
		row:       item,
		partition: partition,
		bytes:     bytes,
	}

	tableID := item.PhysicalTableID

	q := c.pendingDML[tableID]
	if q == nil {
		q = &tableQueue{
			tableID:   tableID,
			rows:      []queuedDML{entry},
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
	q.rows, headChanged = insertDML(q.rows, entry)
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
		if q.rows[0].row.CommitTs > ts {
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
			(len(c.readyHeap) == 0 || c.readyHeap[0].rows[0].row.CommitTs > head.GetCommitTs()) {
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

	head := c.readyHeap[0].rows[0].row
	if head.CommitTs > c.effectiveWatermark() {
		return nil
	}

	return head
}

func (c *Conductor) popDML(row *event.DMLEvent) {
	q := c.pendingDML[row.PhysicalTableID]
	entry := q.rows[0]
	q.rows[0] = queuedDML{}
	q.rows = q.rows[1:]
	q.dropped++
	c.pendingDMLBytes -= entry.bytes
	c.subPartitionBytes(entry.partition, entry.bytes)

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
		if q.heapIndex < 0 && !c.rowBlockedByDDL(q.rows[0].row) {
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
		if q == nil || q.heapIndex < 0 || q.rows[0].row.CommitTs != commitTs {
			return rows, bytes
		}
		row = q.rows[0].row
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
	if c.minWaitingTs != 0 {
		return min(c.watermark, c.minWaitingTs-1)
	}

	return c.watermark
}

func (c *Conductor) releaseSchemas() {
	if effective := c.effectiveWatermark(); effective > c.schemas.ReleasedWatermark() {
		c.schemas.ReleaseBefore(effective)
	}
}

// advanceWatermark records resolved progress. Sources without partitions
// publish a global watermark; partitioned sources advance only when every
// partition has been resolved.
func (c *Conductor) advanceWatermark(ts uint64, partition int32) {
	if len(c.partitionWatermarks) == 0 {
		c.watermark = max(c.watermark, ts)
		c.releaseSchemas()
		return
	}

	if partition < 0 || int(partition) >= len(c.partitionWatermarks) {
		return
	}

	c.partitionWatermarks[partition] = max(c.partitionWatermarks[partition], ts)

	watermark := uint64(math.MaxUint64)
	for _, resolved := range c.partitionWatermarks {
		if resolved == 0 {
			return
		}
		watermark = min(watermark, resolved)
	}

	c.watermark = max(c.watermark, watermark)
	c.releaseSchemas()
}

// source.Payload progress can pass decoded events still awaiting delivery. Publish
// the earliest pending timestamp so the writer never checkpoints past it.
func (c *Conductor) advanceWriter(w *writer.Writer) {
	var pending uint64
	if len(c.readyHeap) != 0 {
		pending = earliest(pending, c.readyHeap[0].rows[0].row.CommitTs)
	}
	if len(c.pendingDDL) != 0 {
		pending = earliest(pending, c.pendingDDL[0].GetCommitTs())
	}

	w.Advance(c.effectiveWatermark(), pending)
}

func partitionBufferLimits(partitions int32) (pauseBytes, resumeBytes int64) {
	if partitions <= 1 {
		return maxPartitionPauseBytes, maxPartitionPauseBytes / 2
	}
	pauseBytes = min(maxPartitionPauseBytes, max(minPartitionPauseBytes, maxTotalPendingBytes/int64(partitions)))
	return pauseBytes, pauseBytes / 2
}

func payloadPartition(payload *source.Payload) int32 {
	if payload == nil {
		return -1
	}
	return payload.Partition
}

func dmlMemoryBytes(item *event.DMLEvent) int64 {
	if item == nil || item.Rows == nil {
		return dmlEventOverheadBytes
	}
	return dmlEventOverheadBytes + item.Rows.MemoryUsage()
}

func (c *Conductor) addPartitionBytes(partition int32, bytes int64) {
	if partition >= 0 && int(partition) < len(c.partitionPendingBytes) {
		c.partitionPendingBytes[partition] += bytes
	}
}

func (c *Conductor) subPartitionBytes(partition int32, bytes int64) {
	if partition < 0 || int(partition) >= len(c.partitionPendingBytes) {
		return
	}
	c.partitionPendingBytes[partition] = max(0, c.partitionPendingBytes[partition]-bytes)
}

// syncPartitionPacing pauses partitions whose resolved progress leads the slowest
// partition and whose buffered bytes exceed the per-partition threshold, and
// resumes partitions when they drain or are needed to advance progress.
func (c *Conductor) syncPartitionPacing() {
	if c.pauser == nil || len(c.partitionWatermarks) <= 1 {
		return
	}

	minWatermark := slices.Min(c.partitionWatermarks)
	var toPause, toResume []int32
	for p, resolved := range c.partitionWatermarks {
		ahead := resolved > minWatermark && (c.minWaitingTs == 0 || resolved >= c.minWaitingTs)
		if c.pausedPartitions[p] {
			if !ahead || c.partitionPendingBytes[p] <= c.partitionResumeBytes {
				c.pausedPartitions[p] = false
				c.pausedCount--
				toResume = append(toResume, int32(p))
			}
			continue
		}
		if ahead && c.partitionPendingBytes[p] >= c.partitionPauseBytes {
			c.pausedPartitions[p] = true
			c.pausedCount++
			toPause = append(toPause, int32(p))
		}
	}

	if len(toResume) > 0 {
		c.pauser.Resume(toResume)
	}
	if len(toPause) > 0 {
		c.pauser.Pause(toPause)
	}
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
