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
	"fmt"
	"slices"
	"sort"
	"sync"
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
	// runBatchMaxFutures caps how many queued decode futures run() drains per flush round.
	runBatchMaxFutures = 64
)

type ddlScope uint8

const (
	ddlScopeTables ddlScope = iota
	ddlScopeDB
	ddlScopeAll
)

type ddlBarrier struct {
	event    *event.DDLEvent
	commitTs uint64
	scope    ddlScope
	schema   string
	tableIDs []int64
	tables   []event.SchemaTableName
}

type tableNameKey struct {
	schema string
	table  string
}

// tableSource tracks which single source partition a table's DMLs arrive from.
type tableSource struct {
	partition int32
	name      tableNameKey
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
	decoder  *decode.Group
	seenDDLs map[ddl.Key]struct{}

	// confirmable wakes the confirm goroutine when positions or checkpoint advance.
	confirmable chan struct{}

	// pendingDML indexes all buffered per-table queues; readyHeap holds only
	// queues whose head row is not blocked behind pendingDDL or waiting schemas,
	// while parkedDML holds the off-heap complement (heapIndex < 0).
	pendingDML    map[int64]*tableQueue
	parkedDML     map[int64]*tableQueue
	bufferedBytes int64
	readyHeap     tableHeap
	pendingDDL    []ddlBarrier
	watermarkGate WatermarkGate
	tableSources  map[int64]tableSource

	// waiting parks Simple DMLs whose schema version has not arrived yet,
	// single-goroutine owned by run.
	waiting       map[waitingSchemaKey][]waitingDML
	waitingTables map[tableNameKey]int
	waitingCount  int
	minWaitingTs  uint64
	maxWaitingTs  uint64
}

// New creates a conductor driven by reader metadata, decoder schema state, and
// pending-DML assembly. A non-positive pauseBytes uses the default pacer threshold.
func New(reader source.Reader, schemas *codecCommon.TableInfoProvider, decoder *decode.Group, pauseBytes int64) *Conductor {
	c := &Conductor{
		schemas:       schemas,
		pacer:         newPacer(reader, pauseBytes),
		decoder:       decoder,
		seenDDLs:      make(map[ddl.Key]struct{}),
		confirmable:   make(chan struct{}, 1),
		positions:     make(map[int32][]sourcePosition),
		pendingDML:    make(map[int64]*tableQueue),
		parkedDML:     make(map[int64]*tableQueue),
		tableSources:  make(map[int64]tableSource),
		waiting:       make(map[waitingSchemaKey][]waitingDML),
		waitingTables: make(map[tableNameKey]int),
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
		return c.confirm(ctx)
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
			c.observeCheckpoint(c.confirmCheckpoint(w.Checkpoint()))
		case future := <-tasks:
			if err := future.Ready(ctx); err != nil {
				return err
			}
			inBytes += future.Bytes
			if future.SkippedRows > 0 {
				w.AddDroppedRows(future.SkippedRows)
			}
			accepted = append(accepted, acceptedPosition{
				marker:  c.accept(future),
				payload: future.Payload,
			})

			for drain := true; drain && len(accepted) < runBatchMaxFutures && len(c.pendingDDL) == 0 && c.bufferedBytes < roundBytes; {
				select {
				case next := <-tasks:
					if err := next.Ready(ctx); err != nil {
						return err
					}
					inBytes += next.Bytes
					if next.SkippedRows > 0 {
						w.AddDroppedRows(next.SkippedRows)
					}
					accepted = append(accepted, acceptedPosition{
						marker:  c.accept(next),
						payload: next.Payload,
					})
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

			c.observeCheckpoint(c.confirmCheckpoint(w.Checkpoint()))
			for _, pos := range accepted {
				c.recordPosition(pos.marker, pos.payload)
			}
			clear(accepted)
			accepted = accepted[:0]
		}
	}
}

func (c *Conductor) syncPacer(w *writer.Writer) {
	_, mutationBytes := w.MutationStats()
	c.pacer.sync(c.bufferedBytes+mutationBytes, c.maxWaitingTs, c.ddlGateTargetTs())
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
	if c.minWaitingTs != 0 {
		return min(wm, c.minWaitingTs-1)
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
		zap.Int("pendingDecode", c.waitingCount),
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
	if c.minWaitingTs != 0 {
		fields = append(fields, zap.Uint64("minPendingDecode", c.minWaitingTs))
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
		tk := tableNameKey{schema: pending.Schema, table: pending.Table}
		prevWaiting := c.waitingTables[tk]
		c.waitingTables[tk] = prevWaiting + 1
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
				heap.Remove(&c.readyHeap, q.heapIndex)
				c.parkedDML[q.tableID] = q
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
	tk := tableNameKey{schema: info.TableName.Schema, table: info.TableName.Table}
	if remaining := c.waitingTables[tk] - len(items); remaining > 0 {
		c.waitingTables[tk] = remaining
	} else {
		delete(c.waitingTables, tk)
	}
	c.waitingCount -= len(items)
	for _, item := range items {
		c.bufferedBytes -= item.bytes
		dml := c.decoder.DecodePending(item.pending, info, item.partition, item.offset)
		c.recordTableSource(dml, item.partition)
		c.queueDML(dml)
	}
	c.recomputeWaitingBounds()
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
		if payload != nil {
			c.recordTableSource(e, payload.Partition)
		}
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

// queuedDML holds a buffered DMLEvent with its ordering keys.
type queuedDML struct {
	commitTs uint64
	event    *event.DMLEvent
	rowOrder uint8
}

// tableQueue holds one table's pending DMLs ordered by (CommitTs, rowOrder).
type tableQueue struct {
	tableID int64
	entries []queuedDML
	dropped int
	// heapIndex records the index in readyHeap, or -1 when blocked behind pendingDDL.
	heapIndex int
}

type tableHeap []*tableQueue

func (h tableHeap) Len() int { return len(h) }

func (h tableHeap) Less(i, j int) bool {
	a, b := h[i], h[j]
	if a.entries[0].commitTs != b.entries[0].commitTs {
		return a.entries[0].commitTs < b.entries[0].commitTs
	}

	if a.entries[0].rowOrder != b.entries[0].rowOrder {
		return a.entries[0].rowOrder < b.entries[0].rowOrder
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

func rowTypeOrder(rt common.RowType) uint8 {
	switch rt {
	case common.RowTypeDelete:
		return 0
	case common.RowTypeInsert:
		return 2
	default:
		return 1
	}
}

// dmlRowOrder orders same-table, same-CommitTs events when a split UPDATE
// (emitted as separate DELETE and INSERT events) or same-transaction
// DELETE/UPDATE/INSERT pair arrives out of order across partitions or storage
// files. Mixed-row events or standalone UPDATE halves share order 1 and preserve
// arrival order.
func dmlRowOrder(dml *event.DMLEvent) uint8 {
	if len(dml.RowTypes) == 0 {
		return 1
	}

	first := dml.RowTypes[0]
	for _, rt := range dml.RowTypes[1:] {
		if rt != first {
			return 1
		}
	}

	return rowTypeOrder(first)
}

func entryBefore(a, b queuedDML) bool {
	if a.commitTs != b.commitTs {
		return a.commitTs < b.commitTs
	}

	return a.rowOrder < b.rowOrder
}

func insertDMLEntry(entries []queuedDML, item queuedDML) ([]queuedDML, bool) {
	if len(entries) == 0 || !entryBefore(item, entries[len(entries)-1]) {
		return append(entries, item), len(entries) == 0
	}

	index := sort.Search(len(entries), func(i int) bool {
		return entryBefore(item, entries[i])
	})

	return slices.Insert(entries, index, item), index == 0
}

func newDDLBarrier(ddl *event.DDLEvent) ddlBarrier {
	barrier := ddlBarrier{
		event:    ddl,
		commitTs: ddl.GetCommitTs(),
	}
	action := model.ActionType(ddl.Type)
	if (ddl.BlockedTables != nil && ddl.BlockedTables.InfluenceType == event.InfluenceTypeAll) ||
		action == model.ActionCreateView {
		barrier.scope = ddlScopeAll
		return barrier
	}

	if (ddl.BlockedTables != nil && ddl.BlockedTables.InfluenceType == event.InfluenceTypeDB) ||
		action == model.ActionCreateSchema ||
		action == model.ActionDropSchema ||
		action == model.ActionModifySchemaCharsetAndCollate ||
		action == model.ActionRecoverSchema {
		if ddl.SchemaName != "" {
			barrier.scope = ddlScopeDB
			barrier.schema = ddl.SchemaName
		} else {
			barrier.scope = ddlScopeAll
		}
		return barrier
	}

	var tableIDs []int64
	addID := func(id int64) {
		if id != 0 && !slices.Contains(tableIDs, id) {
			tableIDs = append(tableIDs, id)
		}
	}
	if ddl.BlockedTables != nil {
		for _, id := range ddl.BlockedTables.TableIDs {
			addID(id)
		}
	}
	if ddl.TableInfo != nil {
		addID(ddl.TableInfo.TableName.TableID)
	}
	for _, info := range ddl.MultipleTableInfos {
		if info != nil {
			addID(info.TableName.TableID)
		}
	}

	var tables []event.SchemaTableName
	addTable := func(schema, table string) {
		if table == "" {
			return
		}
		target := event.SchemaTableName{SchemaName: schema, TableName: table}
		if !slices.Contains(tables, target) {
			tables = append(tables, target)
		}
	}
	addTable(ddl.SchemaName, ddl.TableName)
	addTable(ddl.ExtraSchemaName, ddl.ExtraTableName)
	for _, name := range ddl.BlockedTableNames {
		addTable(name.SchemaName, name.TableName)
	}
	if ddl.TableInfo != nil {
		addTable(ddl.TableInfo.GetSchemaName(), ddl.TableInfo.GetTableName())
	}
	for _, info := range ddl.MultipleTableInfos {
		if info != nil {
			addTable(info.GetSchemaName(), info.GetTableName())
		}
	}

	if len(tableIDs) == 0 && len(tables) == 0 {
		if ddl.SchemaName != "" {
			barrier.scope = ddlScopeDB
			barrier.schema = ddl.SchemaName
		} else {
			barrier.scope = ddlScopeAll
		}
		return barrier
	}

	barrier.scope = ddlScopeTables
	barrier.tableIDs = tableIDs
	barrier.tables = tables
	return barrier
}

func (b ddlBarrier) blocks(tableID int64, info *common.TableInfo) bool {
	switch b.scope {
	case ddlScopeAll:
		return true
	case ddlScopeDB:
		if info == nil || info.GetSchemaName() == "" {
			return true
		}
		return info.GetSchemaName() == b.schema
	case ddlScopeTables:
		if tableID != 0 && slices.Contains(b.tableIDs, tableID) {
			return true
		}
		if info == nil || info.GetTableName() == "" {
			return len(b.tableIDs) == 0
		}
		schemaName := info.GetSchemaName()
		tableName := info.GetTableName()
		for _, target := range b.tables {
			if (target.SchemaName == "" || schemaName == "" || schemaName == target.SchemaName) &&
				tableName == target.TableName {
				return true
			}
		}
		return false
	default:
		return true
	}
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
	if c.watermarkGate == WatermarkGateGlobal || c.pacer.partitionCount() == 0 || dml == nil || dml.PhysicalTableID == 0 {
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
	for id, src := range c.tableSources {
		if src.name.table == "" {
			continue
		}
		for _, target := range barrier.tables {
			if (target.SchemaName == "" || src.name.schema == "" || src.name.schema == target.SchemaName) &&
				src.name.table == target.TableName {
				delete(c.tableSources, id)
				break
			}
		}
	}
}

func (c *Conductor) deleteSchemaTableSources(schema string) {
	if schema == "" {
		clear(c.tableSources)
		return
	}
	for id, src := range c.tableSources {
		if src.name.schema == schema {
			delete(c.tableSources, id)
		}
	}
}

func (c *Conductor) tableHasWaiting(info *common.TableInfo) bool {
	if c.watermarkGate != WatermarkGateNone || c.waitingCount == 0 || info == nil {
		return false
	}
	return c.waitingTables[tableNameKey{schema: info.GetSchemaName(), table: info.GetTableName()}] > 0
}

func (c *Conductor) rowBlocked(tableID int64, entry queuedDML) bool {
	return c.rowBlockedByDDL(tableID, entry) || c.tableHasWaiting(entry.event.TableInfo)
}

func (c *Conductor) syncTable(q *tableQueue) {
	if !c.rowBlocked(q.tableID, q.entries[0]) {
		if q.heapIndex >= 0 {
			heap.Fix(&c.readyHeap, q.heapIndex)
			return
		}
		if len(c.parkedDML) != 0 {
			delete(c.parkedDML, q.tableID)
		}
		heap.Push(&c.readyHeap, q)
		return
	}

	if q.heapIndex >= 0 {
		heap.Remove(&c.readyHeap, q.heapIndex)
	}
	c.parkedDML[q.tableID] = q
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
		heap.Remove(&c.readyHeap, q.heapIndex)
		c.parkedDML[q.tableID] = q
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
	if ddl.scope == ddlScopeTables {
		for _, id := range ddl.tableIDs {
			if q := c.pendingDML[id]; q != nil && q.entries[0].commitTs <= ddl.commitTs {
				return true
			}
		}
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

func isIndependentCreateDDL(ddl *event.DDLEvent) bool {
	switch model.ActionType(ddl.Type) {
	case model.ActionCreateSchema:
		return true
	case model.ActionCreateTable:
		return len(ddl.BlockedTableNames) == 0
	default:
		return false
	}
}

func ddlMatchesSchema(b ddlBarrier, schema string) bool {
	if b.event != nil && b.event.SchemaName != "" && b.event.SchemaName == schema {
		return true
	}
	for _, t := range b.tables {
		if t.SchemaName == "" || t.SchemaName == schema {
			return true
		}
	}
	return false
}

func ddlBarriersConflict(earlier, later ddlBarrier) bool {
	if earlier.scope == ddlScopeAll || later.scope == ddlScopeAll {
		return true
	}
	if later.scope == ddlScopeDB {
		if earlier.scope == ddlScopeDB {
			return earlier.schema == later.schema
		}
		return ddlMatchesSchema(earlier, later.schema)
	}
	if earlier.scope == ddlScopeDB {
		return ddlMatchesSchema(later, earlier.schema)
	}
	for _, id := range later.tableIDs {
		if slices.Contains(earlier.tableIDs, id) {
			return true
		}
	}
	for _, ta := range earlier.tables {
		for _, tb := range later.tables {
			if (ta.SchemaName == "" || tb.SchemaName == "" || ta.SchemaName == tb.SchemaName) &&
				ta.TableName == tb.TableName {
				return true
			}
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
		if q.heapIndex >= 0 {
			heap.Remove(&c.readyHeap, q.heapIndex)
		} else {
			delete(c.parkedDML, q.tableID)
		}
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
		if commitTs == 0 || len(q.entries) == 0 || q.heapIndex < 0 || q.entries[0].commitTs != commitTs {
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

		c.advanceWriter(w)
		if readyDDL != nil {
			if err := w.WriteDDL(ctx, readyDDL); err != nil {
				return err
			}
			switch model.ActionType(readyDDL.Type) {
			case model.ActionRenameTable, model.ActionRenameTables, model.ActionExchangeTablePartition:
				clear(c.tableSources)
				w.ClearTableWatermarks()
			case model.ActionDropTable, model.ActionTruncateTable:
				c.deleteTableSources(readyBarrier)
			case model.ActionDropSchema:
				c.deleteSchemaTableSources(readyDDL.SchemaName)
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
	if item.Rows == nil {
		return dmlEventOverheadBytes
	}
	return dmlEventOverheadBytes + item.Rows.MemoryUsage()
}

func (c *Conductor) minBlockingDDLTs(tableID int64, name tableNameKey) uint64 {
	for _, ddl := range c.pendingDDL {
		switch ddl.scope {
		case ddlScopeAll:
			return ddl.commitTs
		case ddlScopeDB:
			if name.schema != "" && ddl.schema == name.schema {
				return ddl.commitTs
			}
		case ddlScopeTables:
			if tableID != 0 && slices.Contains(ddl.tableIDs, tableID) {
				return ddl.commitTs
			}
			if name.table != "" {
				for _, t := range ddl.tables {
					if t.TableName == name.table && (t.SchemaName == "" || t.SchemaName == name.schema) {
						return ddl.commitTs
					}
				}
			}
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
	if c.watermarkGate == WatermarkGatePartitionZero {
		tableWM = min(tableWM, c.ddlSourceWatermark())
	} else if c.minWaitingTs != 0 {
		tableWM = min(tableWM, c.minWaitingTs-1)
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
	case model.ActionRenameTable, model.ActionRenameTables, model.ActionExchangeTablePartition, model.ActionCreateTable, model.ActionDropTable:
		stmt, err := parser.New().ParseOneStmt(ddl.Query, "", "")
		if err != nil {
			log.Panic("consumer DDL query parsing failed", zap.String("query", ddl.Query), zap.Error(err))
		}

		switch stmt := stmt.(type) {
		case *ast.CreateTableStmt:
			// CREATE fences its new table and, for LIKE or FOREIGN KEY, the referenced tables.
			ddl.BlockedTables = &event.InfluencedTables{InfluenceType: event.InfluenceTypeNormal}
			var refs []*ast.TableName
			if stmt.ReferTable != nil {
				refs = append(refs, stmt.ReferTable)
			}
			for _, constraint := range stmt.Constraints {
				if constraint.Tp == ast.ConstraintForeignKey && constraint.Refer != nil && constraint.Refer.Table != nil {
					refs = append(refs, constraint.Refer.Table)
				}
			}
			for _, col := range stmt.Cols {
				for _, opt := range col.Options {
					if opt.Tp == ast.ColumnOptionReference && opt.Refer != nil && opt.Refer.Table != nil {
						refs = append(refs, opt.Refer.Table)
					}
				}
			}
			if len(refs) != 0 {
				ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, stmt.Table)
				ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, refs...)
			}
		case *ast.DropTableStmt:
			ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, stmt.Tables...)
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
