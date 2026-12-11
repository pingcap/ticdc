// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package event

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/integrity"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/atomic"
	"go.uber.org/zap"
)

const (
	// defaultRowCount is the start row count of a transaction.
	defaultRowCount = 1
	// DMLEventVersion1 is the version of the DMLEvent struct.
	DMLEventVersion1 = 1
	// BatchDMLEventVersion1 is the version of the BatchDMLEvent struct.
	BatchDMLEventVersion1 = 1
	// dmlChecksumSize includes current(4), previous(4), version(8), and flags(1).
	dmlChecksumSize    = 4 + 4 + 8 + 1
	dmlChecksumPresent = 1 << 0
	// dmlChecksumCorrupted is set when row checksum verification fails.
	dmlChecksumCorrupted = 1 << 1
	// maxPooledRowsChunkBytes caps pooled DMLEvent row chunk size so burst merges do not inflate pooled slices.
	maxPooledRowsChunkBytes int64 = 64 << 10
)

var _ Event = &BatchDMLEvent{}

// BatchDMLEvent holds multiple DMLEvent if they have the same table info,
// the Rows is shared by the BatchDMLEvent and DMLEvents.
type BatchDMLEvent struct {
	// Version is the version of the BatchDMLEvent struct.
	Version       int         `json:"version"`
	DMLEventCount int32       `json:"dml_event_count"`
	DMLEvents     []*DMLEvent `json:"dml_events"`
	// Rows is the rows of the transactions.
	Rows *chunk.Chunk `json:"rows"`
	// RawRows is the raw bytes of the rows.
	// When the DMLEvent is received from a remote eventService, the Rows is nil.
	// All the data is stored in RawRows.
	// The receiver needs to call DecodeRawRows function to decode the RawRows into Rows.
	RawRows   []byte            `json:"raw_rows"`
	TableInfo *common.TableInfo `json:"table_info"`
}

// NewBatchDMLEvent creates a new BatchDMLEvent with proper initialization
func NewBatchDMLEvent() *BatchDMLEvent {
	res := &BatchDMLEvent{
		Version:   BatchDMLEventVersion1,
		DMLEvents: make([]*DMLEvent, 0),
	}

	failpoint.Inject("InjectBatchDMLEventVersion", func() {
		res.Version = 127
	})

	return res
}

func (b *BatchDMLEvent) String() string {
	var rowsStr string
	if b.Rows != nil && b.TableInfo != nil {
		defer func() {
			if r := recover(); r != nil {
				rowsStr = "<error>"
			}
		}()

		var sb strings.Builder
		sb.WriteString("[")
		numRows := b.Rows.NumRows()
		fields := b.TableInfo.GetFieldSlice()
		for i := 0; i < numRows; i++ {
			if i > 0 {
				sb.WriteString(", ")
			}
			row := b.Rows.GetRow(i)
			if str := safeRowToString(row, fields); str != "" {
				sb.WriteString(str)
			} else {
				sb.WriteString("<error>")
			}
		}
		sb.WriteString("]")
		rowsStr = sb.String()
	} else {
		rowsStr = "<nil>"
	}

	var rawRowsStr string
	if b.RawRows != nil {
		rawRowsStr = util.RedactBytes(b.RawRows)
	} else {
		rawRowsStr = "<nil>"
	}

	return fmt.Sprintf("BatchDMLEvent{Version: %d, DMLEvents: %v, Rows: %s, RawRows: %s, Table: %v, Len: %d}",
		b.Version, b.DMLEvents, rowsStr, rawRowsStr, b.TableInfo.TableName.String(), b.Len())
}

// PopHeadDMLEvents pops the first `count` DMLEvents from the BatchDMLEvent and returns a new BatchDMLEvent.
func (b *BatchDMLEvent) PopHeadDMLEvents(count int) *BatchDMLEvent {
	if count <= 0 || len(b.DMLEvents) == 0 {
		return nil
	}
	if count > len(b.DMLEvents) {
		count = len(b.DMLEvents)
	}
	newBatch := &BatchDMLEvent{
		Version:   b.Version,
		DMLEvents: make([]*DMLEvent, 0, count),
		Rows:      b.Rows,
		TableInfo: b.TableInfo,
	}
	for i := 0; i < count; i++ {
		newBatch.DMLEvents = append(newBatch.DMLEvents, b.DMLEvents[i])
	}
	clear(b.DMLEvents[:count])
	b.DMLEvents = b.DMLEvents[count:]
	return newBatch
}

// AddDMLEvent adds a completed DMLEvent to the BatchDMLEvent
// The DMLEvent should already have all its rows populated
func (b *BatchDMLEvent) AppendDMLEvent(dmlEvent *DMLEvent) error {
	if dmlEvent == nil {
		return nil
	}

	if b.TableInfo == nil {
		b.TableInfo = dmlEvent.TableInfo
		b.Rows = chunk.NewChunkWithCapacity(dmlEvent.TableInfo.GetFieldSlice(), defaultRowCount)
	} else {
		if b.TableInfo.GetUpdateTS() != dmlEvent.TableInfo.GetUpdateTS() {
			return errors.New(fmt.Sprintf("table info version mismatch, currentDMLEventTableInfoVersion: %d, batchDMLTableInfoVersion: %d", dmlEvent.TableInfo.GetUpdateTS(), b.TableInfo.GetUpdateTS()))
		}
	}

	dmlEvent.SetRows(b.Rows)

	if len(b.DMLEvents) > 0 {
		pre := b.DMLEvents[len(b.DMLEvents)-1]
		dmlEvent.PreviousTotalOffset = pre.PreviousTotalOffset + len(pre.RowTypes)
	}
	b.DMLEvents = append(b.DMLEvents, dmlEvent)
	b.DMLEventCount = int32(len(b.DMLEvents))

	return nil
}

func (b *BatchDMLEvent) Unmarshal(data []byte) error {
	// 1. Validate header and extract payload
	payload, version, err := ValidateAndExtractPayload(data, TypeBatchDMLEvent)
	if err != nil {
		return err
	}

	// 2. Store version
	b.Version = version

	// 3. Decode based on version
	switch version {
	case BatchDMLEventVersion1:
		return b.decodeV1(payload)
	default:
		return fmt.Errorf("unsupported BatchDMLEvent version: %d", version)
	}
}

func (b *BatchDMLEvent) decodeV1(data []byte) error {
	// Minimum payload: DMLEventCount(8B).
	if len(data) < 8 {
		return errors.ErrDecodeFailed.FastGenByArgs("data length is less than the minimum value")
	}
	if b.Version != BatchDMLEventVersion1 {
		log.Panic("BatchDMLEvent: Only version 0 is supported right now", zap.Int("version", b.Version))
		return nil
	}
	offset := 8
	dmlEventCount := binary.BigEndian.Uint64(data[:offset])
	if dmlEventCount == 0 {
		return errors.ErrDecodeFailed.FastGenByArgs("batch DML event must contain at least one DML event")
	}
	if dmlEventCount > math.MaxInt32 {
		return errors.ErrDecodeFailed.FastGenByArgs("batch DML event count exceeds the supported limit")
	}
	// Every entry needs an 8-byte size prefix and at least one event header.
	minEventSize := 8 + GetEventHeaderSize()
	if dmlEventCount > uint64((len(data)-offset)/minEventSize) {
		return errors.ErrDecodeFailed.FastGenByArgs("batch DML event count exceeds the payload size")
	}
	b.DMLEventCount = int32(dmlEventCount)

	// Read each DML event
	b.DMLEvents = make([]*DMLEvent, 0, int(dmlEventCount))
	for range dmlEventCount {
		if len(data)-offset < 8 {
			return errors.ErrDecodeFailed.FastGenByArgs("incomplete batch DML event size")
		}
		eventDataSize := binary.BigEndian.Uint64(data[offset : offset+8])
		offset += 8
		if eventDataSize < uint64(GetEventHeaderSize()) || eventDataSize > uint64(len(data)-offset) {
			return errors.ErrDecodeFailed.FastGenByArgs("invalid batch DML event size")
		}
		eventEnd := offset + int(eventDataSize)
		event := &DMLEvent{}
		if err := event.Unmarshal(data[offset:eventEnd]); err != nil {
			return err
		}
		b.DMLEvents = append(b.DMLEvents, event)
		offset = eventEnd
	}

	// Remaining data is RawRows
	b.RawRows = data[offset:]
	return nil
}

func (b *BatchDMLEvent) Marshal() ([]byte, error) {
	// 1. Encode payload based on version
	var payload []byte
	var err error
	switch b.Version {
	case BatchDMLEventVersion1:
		payload, err = b.encodeV1()
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported BatchDMLEvent version: %d", b.Version)
	}

	// 2. Use unified header format
	return MarshalEventWithHeader(TypeBatchDMLEvent, b.Version, payload)
}

func (b *BatchDMLEvent) encodeV1() ([]byte, error) {
	if b.Version != BatchDMLEventVersion1 {
		log.Panic("BatchDMLEvent: Only version 0 is supported right now", zap.Int("version", b.Version))
		return nil, nil
	}

	// Update DMLEventCount to match actual count
	b.DMLEventCount = int32(len(b.DMLEvents))

	size := 8 + (1+16+6*8+4*2+1)*len(b.DMLEvents) + int(b.Len())
	data := make([]byte, 0, size)

	// Encode all fields (note: version is now in header, not here)
	// 1. Write DMLEventCount
	dmlEventCountBytes := make([]byte, 8)
	binary.BigEndian.PutUint64(dmlEventCountBytes, uint64(b.DMLEventCount))
	data = append(data, dmlEventCountBytes...)

	// 2. Write each DML event with its size
	for _, event := range b.DMLEvents {
		buff, err := event.Marshal()
		if err != nil {
			return nil, err
		}
		eventDataSize := make([]byte, 8)
		binary.BigEndian.PutUint64(eventDataSize, uint64(len(buff)))
		data = append(data, eventDataSize...)
		data = append(data, buff...)
	}

	// 3. Write RawRows
	encoder := chunk.NewCodec(b.TableInfo.GetFieldSlice())
	value := encoder.Encode(b.Rows)
	data = append(data, value...)

	return data, nil
}

// AssembleRows assembles the Rows from the RawRows.
// It also sets the TableInfo and clears the RawRows.
func (b *BatchDMLEvent) AssembleRows(tableInfo *common.TableInfo) {
	if tableInfo == nil {
		log.Panic("DMLEvent: TableInfo is nil")
	}

	// For local events (same node), rows are already set.
	if b.Rows != nil {
		if !tableInfo.TableName.IsRouted() {
			return
		}
		b.TableInfo = tableInfo
		for _, dml := range b.DMLEvents {
			dml.TableInfo = tableInfo
		}
		return
	}

	if len(b.RawRows) == 0 {
		log.Panic("DMLEvent: RawRows is empty")
		return
	}

	if b.TableInfo != nil {
		originVersion := b.TableInfo.GetUpdateTS()
		version := tableInfo.GetUpdateTS()
		if originVersion != version {
			log.Panic("table version mismatch when decode remote raw rows",
				zap.Uint64("originTableVersion", originVersion),
				zap.Uint64("tableVersion", version))
		}
	}

	decoder := chunk.NewCodec(tableInfo.GetFieldSlice())
	b.Rows, _ = decoder.Decode(b.RawRows)
	b.TableInfo = tableInfo
	b.RawRows = nil
	for _, dml := range b.DMLEvents {
		dml.Rows = b.Rows
		dml.TableInfo = b.TableInfo
	}
}

func (b *BatchDMLEvent) GetType() int {
	return TypeBatchDMLEvent
}

func (b *BatchDMLEvent) GetSeq() uint64 {
	return b.DMLEvents[len(b.DMLEvents)-1].Seq
}

func (b *BatchDMLEvent) GetEpoch() uint64 {
	return b.DMLEvents[len(b.DMLEvents)-1].Epoch
}

func (b *BatchDMLEvent) GetDispatcherID() common.DispatcherID {
	return b.DMLEvents[len(b.DMLEvents)-1].DispatcherID
}

func (b *BatchDMLEvent) GetCommitTs() common.Ts {
	return b.DMLEvents[len(b.DMLEvents)-1].GetCommitTs()
}

func (b *BatchDMLEvent) GetStartTs() common.Ts {
	return b.DMLEvents[0].GetStartTs()
}

// GetSize returns the in-memory size of the row payload.
// Remote events keep their encoded rows in RawRows until AssembleRows decodes them.
func (b *BatchDMLEvent) GetSize() int64 {
	if b.Rows == nil {
		return int64(len(b.RawRows))
	}
	return b.Rows.MemoryUsage()
}

func (b *BatchDMLEvent) IsPaused() bool {
	return b.DMLEvents[len(b.DMLEvents)-1].IsPaused()
}

// Len returns the number of DML events in the batch.
func (b *BatchDMLEvent) Len() int32 {
	var length int32
	for _, item := range b.DMLEvents {
		length += item.Len()
	}
	return length
}

// DMLCount returns the number of DML events in the batch.
func (b *BatchDMLEvent) DMLCount() int {
	return int(b.DMLEventCount)
}

// DMLEvent represent a batch of DMLs of a whole or partial of a transaction.
type DMLEvent struct {
	// Version is the version of the DMLEvent struct.
	Version         int                 `json:"version"`
	DispatcherID    common.DispatcherID `json:"dispatcher_id"`
	PhysicalTableID int64               `json:"physical_table_id"`
	StartTs         uint64              `json:"start_ts"`
	CommitTs        uint64              `json:"commit_ts"`
	// The seq of the event. It is set by event service.
	Seq uint64 `json:"seq"`
	// Epoch is the epoch of the event. It is set by event service.
	Epoch uint64 `json:"epoch"`
	// Length is the number of rows in the transaction.
	// Note: it is the logic length of the transaction, not the number of physical rows in the Rows chunk.
	// For an update event, it has two physical rows in the Rows chunk.
	Length      int32 `json:"length"`
	rowsPoolCap int32 `json:"-"`
	// ApproximateSize is the approximate size of all rows in the transaction.
	// it's based on the raw entry size, use for the sink throughput calculation.
	ApproximateSize int64 `json:"approximate_size"`
	// RowTypes is the types of every row in the transaction.

	RowTypes []common.RowType `json:"row_types"`
	// RowKeys is the keys of every row in the transaction.
	RowKeys [][]byte `json:"row_keys"`
	// Rows shares BatchDMLEvent rows
	Rows        *chunk.Chunk `json:"-"`
	releaseRows func()       `json:"-"`

	// TableInfo is the table info of the transaction.
	// If the DMLEvent is send from a remote eventService, the TableInfo is nil.
	TableInfo *common.TableInfo `json:"table_info"`
	// TableInfoVersion tracks the schema version associated with this DML.
	// It is advanced by schema-changing DDLs (for example truncate/rename/
	// exchange partition) and is consumed by storage sink to route DML files
	// into <schema>/<table>/<tableVersion>/... directories.
	TableInfoVersion uint64 `json:"-"`

	// The following fields are set and used by dispatcher.
	ReplicatingTs uint64 `json:"replicating_ts"`
	// PostTxnEnqueued contains callbacks executed when the txn is accepted by
	// sink's internal pipeline (enqueue stage).
	//
	// Note: enqueue means "handed over to sink workers", not "durably written
	// to downstream".
	PostTxnEnqueued []func() `json:"-"`
	// PostTxnFlushed contains callbacks executed when the txn is fully flushed to
	// downstream (flush stage), which is stronger than enqueue and is used by
	// checkpoint related logic.
	PostTxnFlushed []func() `json:"-"`
	// postEnqueueCalled ensures PostTxnEnqueued callbacks are triggered at most once.
	postEnqueueCalled atomic.Bool `json:"-"`

	// eventSize is the size of the event in bytes. It is set when it's unmarshaled.
	eventSize int64 `json:"-"`
	// offset is the offset of the current row in the transaction.
	// It is internal field, not exported. So it doesn't need to be marshalled.
	offset int `json:"-"`
	// PreviousTotalOffset accumulates the offsets of all previous DML events to facilitate sharing the same chunk when using batch DML events.
	// It is used to determine the correct offset for the chunk in batch DML operations.
	PreviousTotalOffset int `json:"previous_total_offset"`

	// Checksum for the event, only not nil if the upstream TiDB enable the row level checksum
	// and TiCDC set the integrity check level to the correctness.
	// The slice is empty or has one entry per logical DML row (Length).
	// Nil entries represent rows without a checksum, including historical rows.
	Checksum       []*integrity.Checksum `json:"-"`
	checksumOffset int                   `json:"-"`
}

// NewDMLEvent creates a new DMLEvent with the given parameters
func NewDMLEvent(
	dispatcherID common.DispatcherID,
	tableID int64,
	startTs,
	commitTs uint64,
	tableInfo *common.TableInfo,
) *DMLEvent {
	return &DMLEvent{
		Version:         DMLEventVersion1,
		DispatcherID:    dispatcherID,
		PhysicalTableID: tableID,
		StartTs:         startTs,
		CommitTs:        commitTs,
		TableInfo:       tableInfo,
		RowTypes:        make([]common.RowType, 0),
	}
}

// Notes: This function has a performance issue, because it will decode the rows one by one.
// Please only use it for debugging purposes.
func (t *DMLEvent) String() string {
	rowsStringBuilder := strings.Builder{}
	if t.Rows == nil || t.TableInfo == nil {
		return ""
	}

	defer func() {
		if r := recover(); r != nil {
			// Log the panic for debugging purposes if needed
			// You can add logging here if required
		}
	}()

	rows := make([]RowChange, 0)
	for {
		row, ok := t.GetNextRow()
		if !ok {
			t.Rewind()
			break
		}
		rows = append(rows, row)
	}

	if len(rows) == 0 {
		return ""
	}

	for _, row := range rows {
		switch row.RowType {
		case common.RowTypeUpdate:
			rowsStringBuilder.WriteString("Update: ")
			if preRowStr := safeRowToString(row.PreRow, t.TableInfo.GetFieldSlice()); preRowStr != "" {
				rowsStringBuilder.WriteString("PreRow: " + preRowStr + ",")
			} else {
				rowsStringBuilder.WriteString("PreRow: <error>,")
			}
			if rowStr := safeRowToString(row.Row, t.TableInfo.GetFieldSlice()); rowStr != "" {
				rowsStringBuilder.WriteString("Row: " + rowStr + ";")
			} else {
				rowsStringBuilder.WriteString("Row: <error>;")
			}
		case common.RowTypeDelete:
			rowsStringBuilder.WriteString("Delete: ")
			if preRowStr := safeRowToString(row.PreRow, t.TableInfo.GetFieldSlice()); preRowStr != "" {
				rowsStringBuilder.WriteString("PreRow: " + preRowStr + ";")
			} else {
				rowsStringBuilder.WriteString("PreRow: <error>;")
			}
		case common.RowTypeInsert:
			rowsStringBuilder.WriteString("Insert: ")
			if rowStr := safeRowToString(row.Row, t.TableInfo.GetFieldSlice()); rowStr != "" {
				rowsStringBuilder.WriteString("Row: " + rowStr + ";")
			} else {
				rowsStringBuilder.WriteString("Row: <error>;")
			}
		default:
		}
	}

	return fmt.Sprintf("DMLEvent{Version: %d, DispatcherID: %s, Seq: %d, PhysicalTableID: %d, StartTs: %d, CommitTs: %d, Table: %v, Checksum: %v, Length: %d, Size: %d, Rows: %s}",
		t.Version, t.DispatcherID.String(), t.Seq, t.PhysicalTableID, t.StartTs, t.CommitTs, t.TableInfo.TableName.String(), t.Checksum, t.Length, t.GetSize(), rowsStringBuilder.String())
}

// safeRowToString safely converts a row to string, recovering from any panics.
// The row values are redacted according to the current log redaction mode.
func safeRowToString(row chunk.Row, fields []*types.FieldType) string {
	defer func() {
		if r := recover(); r != nil {
			// Log the panic for debugging purposes if needed
			// You can add logging here if required
		}
	}()

	if row.IsEmpty() {
		return ""
	}

	// Apply log redaction to the row string representation
	return util.RedactValue(row.ToString(fields))
}

// SetRows sets the Rows chunk for this DMLEvent
func (t *DMLEvent) SetRows(rows *chunk.Chunk) {
	t.Rows = rows
}

func (t *DMLEvent) AppendRow(raw *common.RawKVEntry,
	decode func(
		rawKv *common.RawKVEntry,
		tableInfo *common.TableInfo,
		chk *chunk.Chunk,
	) (int, *integrity.Checksum, error),
	filter filter.Filter,
	filterContext filter.DMLFilterContext,
) error {
	// Some transactions could generate empty row change event, such as
	// begin; insert into t (id) values (1); delete from t where id=1; commit;
	// Just ignore these row changed events
	// See https://github.com/pingcap/tiflow/issues/2612 for more details.
	if len(raw.Value) == 0 && len(raw.OldValue) == 0 {
		return nil
	}

	rowType := common.RowTypeInsert
	if raw.IsDelete() {
		rowType = common.RowTypeDelete
	}
	if raw.IsUpdate() {
		rowType = common.RowTypeUpdate
	}
	start := time.Now()
	count, checksum, err := decode(raw, t.TableInfo, t.Rows)
	dmlDecodeDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		return err
	}
	if count <= 0 {
		log.Panic("DMLEvent.AppendRow: no rows decoded from the raw KV entry", zap.String("raw", raw.String()))
	}

	var preRow, row chunk.Row
	switch rowType {
	case common.RowTypeInsert:
		if count != 1 {
			log.Panic("DMLEvent.AppendRow: insert row count should be 1",
				zap.Int("count", count), zap.Any("raw", raw), zap.Any("tableInfo", t.TableInfo))
		}
		row = t.Rows.GetRow(t.Rows.NumRows() - 1)
	case common.RowTypeDelete:
		if count != 1 {
			log.Panic("DMLEvent.AppendRow: delete row count should be 1",
				zap.Int("count", count), zap.Any("raw", raw), zap.Any("tableInfo", t.TableInfo))
		}
		preRow = t.Rows.GetRow(t.Rows.NumRows() - 1)
	case common.RowTypeUpdate:
		if count != 2 {
			log.Panic("DMLEvent.AppendRow: update row count should be 2",
				zap.Int("count", count), zap.Any("raw", raw), zap.Any("tableInfo", t.TableInfo))
		}
		preRow = t.Rows.GetRow(t.Rows.NumRows() - 2)
		row = t.Rows.GetRow(t.Rows.NumRows() - 1)
	default:
		log.Panic("DMLEvent.AppendRow: invalid row type", zap.Uint8("rowType", uint8(rowType)),
			zap.Any("raw", raw), zap.Any("tableInfo", t.TableInfo))
	}

	if filter != nil {
		start := time.Now()
		skip, err := filter.ShouldIgnoreDML(rowType, preRow, row, t.TableInfo, raw.StartTs, filterContext)
		dmlIgnoreComputeDuration.Observe(time.Since(start).Seconds())
		if err != nil {
			return errors.Trace(err)
		}
		if skip {
			t.Rows.TruncateTo(t.Rows.NumRows() - count) // Remove the rows that were added
			return nil
		}
	}

	if count != 0 {
		for range count {
			t.RowTypes = append(t.RowTypes, rowType)
			keyCopy := make([]byte, len(raw.Key))
			copy(keyCopy, raw.Key)
			t.RowKeys = append(t.RowKeys, keyCopy)
		}
		t.Length++
		t.ApproximateSize += raw.GetSize()
		if checksum != nil || len(t.Checksum) != 0 {
			if len(t.Checksum) == 0 {
				// Earlier rows may have been written before checksums were enabled.
				t.Checksum = make([]*integrity.Checksum, t.Length-1)
			}
			t.Checksum = append(t.Checksum, checksum)
		}
	}
	return nil
}

// GetTableID returns the physical table ID of the event.
func (t *DMLEvent) GetTableID() int64 {
	return t.PhysicalTableID
}

func (t *DMLEvent) GetType() int {
	return TypeDMLEvent
}

func (t *DMLEvent) GetDispatcherID() common.DispatcherID {
	return t.DispatcherID
}

// GetCommitTs returns current transaction commitTs
func (t *DMLEvent) GetCommitTs() common.Ts {
	return t.CommitTs
}

// GetStartTs returns the first transaction startTs
func (t *DMLEvent) GetStartTs() common.Ts {
	return t.StartTs
}

// PostFlush marks the transaction as flushed to downstream.
//
// It runs flush callbacks first, releases decoder-allocated rows, then triggers
// PostEnqueue. For sinks with an explicit enqueue hook, PostEnqueue may already
// have been called before flush.
func (t *DMLEvent) PostFlush() {
	for _, f := range t.PostTxnFlushed {
		f()
	}
	t.ReleaseRows()
	// Keep this fallback to preserve flush-then-wake semantics for sinks without
	// an explicit enqueue stage; CAS in PostEnqueue guarantees double-calls are no-op.
	t.PostEnqueue()
}

// PostEnqueue marks the transaction as enqueued into sink internal pipeline.
//
// This stage does not mean data is already written to downstream. The method is
// idempotent and guarantees enqueue callbacks run at most once.
func (t *DMLEvent) PostEnqueue() {
	if !t.postEnqueueCalled.CompareAndSwap(false, true) {
		return
	}
	for _, f := range t.PostTxnEnqueued {
		f()
	}
}

// DetachPostCallbacks returns callbacks with the same PostFlush/PostEnqueue
// semantics as this event, then removes the callback slices from the event.
// The returned closures intentionally do not capture the DMLEvent, so sinks can
// keep callbacks after encoding without retaining the event rows.
func (t *DMLEvent) DetachPostCallbacks() (postEnqueue func(), postFlush func()) {
	postTxnEnqueued := append([]func(){}, t.PostTxnEnqueued...)
	postTxnFlushed := append([]func(){}, t.PostTxnFlushed...)
	t.PostTxnEnqueued = nil
	t.PostTxnFlushed = nil

	var postEnqueueCalled atomic.Bool
	postEnqueueCalled.Store(t.postEnqueueCalled.Load())
	postEnqueue = func() {
		if !postEnqueueCalled.CompareAndSwap(false, true) {
			return
		}
		for _, f := range postTxnEnqueued {
			f()
		}
	}
	postFlush = func() {
		for _, f := range postTxnFlushed {
			f()
		}
		postEnqueue()
	}
	return postEnqueue, postFlush
}

func (t *DMLEvent) GetSeq() uint64 {
	return t.Seq
}

func (t *DMLEvent) GetEpoch() uint64 {
	return t.Epoch
}

// PushFrontFlushFunc prepends a flush callback so it runs before existing ones.
func (t *DMLEvent) PushFrontFlushFunc(f func()) {
	t.PostTxnFlushed = append([]func(){f}, t.PostTxnFlushed...)
}

// ClearPostFlushFunc removes all registered flush callbacks.
func (t *DMLEvent) ClearPostFlushFunc() {
	t.PostTxnFlushed = t.PostTxnFlushed[:0]
}

// AddPostFlushFunc registers a callback that runs at flush stage.
//
// Use this when the callback depends on downstream persistence semantics.
func (t *DMLEvent) AddPostFlushFunc(f func()) {
	t.PostTxnFlushed = append(t.PostTxnFlushed, f)
}

// NewPooledRowsChunk allocates a pooled chunk sized to capacity rows for DMLEvent.
func NewPooledRowsChunk(fields []*types.FieldType, capacity int) *chunk.Chunk {
	return chunk.NewChunkFromPoolWithCapacity(fields, capacity)
}

// ReleasePooledRowsChunk returns chk to the chunk pool when it has not grown beyond
// capacity rows or maxPooledRowsChunkBytes.
func ReleasePooledRowsChunk(chk *chunk.Chunk, fields []*types.FieldType, capacity int) {
	if chk != nil && chk.NumRows() <= capacity && chk.MemoryUsage() <= maxPooledRowsChunkBytes {
		chk.Destroy(capacity, fields)
	}
}

// SetPooledRowsCap records the pooled capacity used by ReleaseRows without allocating a closure.
func (t *DMLEvent) SetPooledRowsCap(capacity int) {
	t.rowsPoolCap = int32(capacity)
}

// SetRowsReleaseFunc registers a one-shot cleanup callback for decoder-allocated Rows chunks.
func (t *DMLEvent) SetRowsReleaseFunc(f func()) {
	t.releaseRows = f
}

// ReleaseRows returns pooled Rows chunks and runs any registered cleanup callback at most once.
func (t *DMLEvent) ReleaseRows() {
	if t.rowsPoolCap > 0 {
		capRows := int(t.rowsPoolCap)
		t.rowsPoolCap = 0
		if t.Rows != nil && t.TableInfo != nil {
			ReleasePooledRowsChunk(t.Rows, t.TableInfo.GetFieldSlice(), capRows)
		}
	}
	if t.releaseRows == nil {
		return
	}
	release := t.releaseRows
	t.releaseRows = nil
	release()
}

// ClearPostEnqueueFunc removes all registered enqueue callbacks.
func (t *DMLEvent) ClearPostEnqueueFunc() {
	t.PostTxnEnqueued = t.PostTxnEnqueued[:0]
}

// AddPostEnqueueFunc registers a callback that runs at enqueue stage.
//
// Use this when only sink acceptance is required. For sinks with no explicit
// enqueue signal, this callback is triggered after flush callbacks in PostFlush.
func (t *DMLEvent) AddPostEnqueueFunc(f func()) {
	t.PostTxnEnqueued = append(t.PostTxnEnqueued, f)
}

// Rewind reset the offset to 0, So that the next GetNextRow will return the first row
func (t *DMLEvent) Rewind() {
	t.offset = 0
	t.checksumOffset = 0
}

func (t *DMLEvent) GetNextRow() (RowChange, bool) {
	if t.offset >= len(t.RowTypes) {
		return RowChange{}, false
	}
	var checksum *integrity.Checksum
	if len(t.Checksum) != 0 {
		if t.checksumOffset >= len(t.Checksum) {
			return RowChange{}, false
		}
		checksum = t.Checksum[t.checksumOffset]
		t.checksumOffset++
	}
	rowType := t.RowTypes[t.offset]
	// RowKeys is available only when the event is created from RawKVEntry.
	var rowKey []byte
	if len(t.RowKeys) > t.offset {
		rowKey = t.RowKeys[t.offset]
	}
	switch rowType {
	case common.RowTypeInsert:
		row := RowChange{
			Row:      t.Rows.GetRow(t.PreviousTotalOffset + t.offset),
			RowType:  rowType,
			Checksum: checksum,
			RowKey:   rowKey,
		}
		t.offset++
		return row, true
	case common.RowTypeDelete:
		row := RowChange{
			PreRow:   t.Rows.GetRow(t.PreviousTotalOffset + t.offset),
			RowType:  rowType,
			Checksum: checksum,
			RowKey:   rowKey,
		}
		t.offset++
		return row, true
	case common.RowTypeUpdate:
		row := RowChange{
			PreRow:   t.Rows.GetRow(t.PreviousTotalOffset + t.offset),
			Row:      t.Rows.GetRow(t.PreviousTotalOffset + t.offset + 1),
			RowType:  rowType,
			Checksum: checksum,
			RowKey:   rowKey,
		}
		t.offset += 2
		return row, true
	default:
		log.Panic("DMLEvent.GetNextRow: invalid row type")
	}
	return RowChange{}, false
}

// Len returns the number of row change events in the transaction.
// Note: An update event is counted as 1 row.
func (t *DMLEvent) Len() int32 {
	return t.Length
}

func (t *DMLEvent) Marshal() ([]byte, error) {
	// 1. Encode payload based on version
	var payload []byte
	var err error
	switch t.Version {
	case DMLEventVersion1:
		payload, err = t.encodeV1()
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported DMLEvent version: %d", t.Version)
	}

	// 2. Use unified header format
	return MarshalEventWithHeader(TypeDMLEvent, t.Version, payload)
}

// Unmarshal the DMLEvent from the given data.
// Please make sure the TableInfo of the DMLEvent is set before unmarshal.
func (t *DMLEvent) Unmarshal(data []byte) error {
	// Store the total event size including header
	t.eventSize = int64(len(data))

	// 1. Validate header and extract payload
	payload, version, err := ValidateAndExtractPayload(data, TypeDMLEvent)
	if err != nil {
		return err
	}

	// 2. Store version
	t.Version = version

	// 3. Decode based on version
	switch version {
	case DMLEventVersion1:
		return t.decodeV1(payload)
	default:
		return fmt.Errorf("unsupported DMLEvent version: %d", version)
	}
}

// GetSize returns the approximate size of the rows in the transaction.
func (t *DMLEvent) GetSize() int64 {
	// Notice: events send from local channel will not have the size field.
	// return t.eventSize
	return t.ApproximateSize
}

func (t *DMLEvent) IsPaused() bool {
	return false
}

func (t *DMLEvent) encodeV1() ([]byte, error) {
	if t.Version != DMLEventVersion1 {
		log.Panic("DMLEvent: unexpected version", zap.Uint8("expected", DMLEventVersion1), zap.Int("version", t.Version))
		return nil, nil
	}
	if len(t.Checksum) != 0 && len(t.Checksum) != int(t.Length) {
		return nil, errors.ErrEncodeFailed.FastGen("DML checksum count %d does not match row count %d", len(t.Checksum), t.Length)
	}
	// DispatcherID(16) + PhysicalTableID(8) + StartTs(8) + CommitTs(8) +
	// Seq(8) + Epoch(8) + Length(4) + ApproximateSize(8) + PreviousTotalOffset(4)
	// + size of len(t.RowTypes)(4) + len(t.RowTypes)
	size := t.DispatcherID.GetSize() + 5*8 + 4 + 8 + 4*2 + len(t.RowTypes)
	size += 4 // len(t.RowKeys)
	for i := 0; i < len(t.RowKeys); i++ {
		size += 4 + len(t.RowKeys[i]) // size + contents of t.RowKeys[i]
	}
	if t.Checksum != nil {
		size += 4 + len(t.Checksum)*dmlChecksumSize
	}

	// Allocate a buffer with the calculated size
	buf := make([]byte, size)
	offset := 0

	// Encode all fields (note: version is now in header, not here)
	// DispatcherID
	dispatcherIDBytes := t.DispatcherID.Marshal()
	copy(buf[offset:], dispatcherIDBytes)
	offset += len(dispatcherIDBytes)

	// PhysicalTableID
	binary.BigEndian.PutUint64(buf[offset:], uint64(t.PhysicalTableID))
	offset += 8
	// StartTs
	binary.BigEndian.PutUint64(buf[offset:], t.StartTs)
	offset += 8
	// CommitTs
	binary.BigEndian.PutUint64(buf[offset:], t.CommitTs)
	offset += 8
	// Seq
	binary.BigEndian.PutUint64(buf[offset:], t.Seq)
	offset += 8
	// Epoch
	binary.BigEndian.PutUint64(buf[offset:], t.Epoch)
	offset += 8
	// Length
	binary.BigEndian.PutUint32(buf[offset:], uint32(t.Length))
	offset += 4
	// ApproximateSize
	binary.BigEndian.PutUint64(buf[offset:], uint64(t.ApproximateSize))
	offset += 8
	// PreviousTotalOffset
	binary.BigEndian.PutUint32(buf[offset:], uint32(t.PreviousTotalOffset))
	offset += 4
	// RowTypes
	binary.BigEndian.PutUint32(buf[offset:], uint32(len(t.RowTypes)))
	offset += 4
	for _, rowType := range t.RowTypes {
		buf[offset] = byte(rowType)
		offset++
	}
	// RowKeys
	binary.BigEndian.PutUint32(buf[offset:], uint32(len(t.RowKeys)))
	offset += 4
	for _, rowKey := range t.RowKeys {
		binary.BigEndian.PutUint32(buf[offset:], uint32(len(rowKey)))
		offset += 4
		copy(buf[offset:], rowKey)
		offset += len(rowKey)
	}
	// Append optional checksum metadata. Older V1 readers ignore trailing fields.
	if t.Checksum != nil {
		binary.BigEndian.PutUint32(buf[offset:], uint32(len(t.Checksum)))
		offset += 4
		for _, checksum := range t.Checksum {
			entry := buf[offset : offset+dmlChecksumSize]
			offset += dmlChecksumSize
			if checksum == nil {
				continue
			}
			binary.BigEndian.PutUint32(entry[0:4], checksum.Current)
			binary.BigEndian.PutUint32(entry[4:8], checksum.Previous)
			binary.BigEndian.PutUint64(entry[8:16], uint64(checksum.Version))
			entry[16] = dmlChecksumPresent
			if checksum.Corrupted {
				entry[16] |= dmlChecksumCorrupted
			}
		}
	}
	return buf, nil
}

func (t *DMLEvent) decodeV1(data []byte) error {
	// Minimum payload size calculation:
	// DispatcherID(16) + PhysicalTableID(8) + StartTs(8) + CommitTs(8) +
	// Seq(8) + Epoch(8) + Length(4) + ApproximateSize(8) + PreviousTotalOffset(4)
	// + len(RowTypes)(4) + len(RowKeys)(4)
	// = 16 + 8*5 + 4 + 8 + 4*3 = 16 + 40 + 4 + 8 + 12 = 80 bytes
	const minPayloadSize = 16 + 8*5 + 4 + 8 + 4*3
	if len(data) < minPayloadSize {
		return errors.ErrDecodeFailed.FastGenByArgs("data length is less than the minimum value")
	}
	if t.Version != DMLEventVersion1 {
		log.Panic("DMLEvent: unexpected version", zap.Uint8("expected", DMLEventVersion1), zap.Int("version", t.Version))
		return nil
	}
	offset := 0
	err := t.DispatcherID.Unmarshal(data[offset:])
	if err != nil {
		return errors.Trace(err)
	}
	offset += t.DispatcherID.GetSize()
	t.PhysicalTableID = int64(binary.BigEndian.Uint64(data[offset:]))
	offset += 8
	t.StartTs = binary.BigEndian.Uint64(data[offset:])
	offset += 8
	t.CommitTs = binary.BigEndian.Uint64(data[offset:])
	offset += 8
	t.Seq = binary.BigEndian.Uint64(data[offset:])
	offset += 8
	t.Epoch = binary.BigEndian.Uint64(data[offset:])
	offset += 8
	length := binary.BigEndian.Uint32(data[offset:])
	if length > math.MaxInt32 {
		return errors.ErrDecodeFailed.FastGenByArgs("DML row count exceeds the supported limit")
	}
	t.Length = int32(length)
	offset += 4
	approximateSize := binary.BigEndian.Uint64(data[offset:])
	if approximateSize > math.MaxInt64 {
		return errors.ErrDecodeFailed.FastGenByArgs("DML approximate size exceeds the supported limit")
	}
	t.ApproximateSize = int64(approximateSize)
	offset += 8
	t.PreviousTotalOffset = int(binary.BigEndian.Uint32(data[offset:]))
	offset += 4
	rowTypeCount := binary.BigEndian.Uint32(data[offset:])
	offset += 4
	if uint64(rowTypeCount) > uint64(len(data)-offset) {
		return errors.ErrDecodeFailed.FastGenByArgs("DML row type count exceeds the payload size")
	}
	t.RowTypes = make([]common.RowType, int(rowTypeCount))
	for i := range t.RowTypes {
		t.RowTypes[i] = common.RowType(data[offset])
		offset++
	}
	if len(data)-offset < 4 {
		return errors.ErrDecodeFailed.FastGenByArgs("incomplete DML row key count")
	}
	rowKeysLen := binary.BigEndian.Uint32(data[offset:])
	offset += 4
	if uint64(rowKeysLen) > uint64((len(data)-offset)/4) {
		return errors.ErrDecodeFailed.FastGenByArgs("DML row key count exceeds the payload size")
	}
	t.RowKeys = make([][]byte, int(rowKeysLen))
	for i := range t.RowKeys {
		if len(data)-offset < 4 {
			return errors.ErrDecodeFailed.FastGenByArgs("incomplete DML row key length")
		}
		rowKeyLen := binary.BigEndian.Uint32(data[offset:])
		offset += 4
		if uint64(rowKeyLen) > uint64(len(data)-offset) {
			return errors.ErrDecodeFailed.FastGenByArgs("DML row key length exceeds the payload size")
		}
		rowKeyEnd := offset + int(rowKeyLen)
		t.RowKeys[i] = make([]byte, int(rowKeyLen))
		copy(t.RowKeys[i], data[offset:rowKeyEnd])
		offset = rowKeyEnd
	}
	// Older V1 payloads end after RowKeys and have no checksum metadata.
	t.Checksum = nil
	t.checksumOffset = 0
	if offset == len(data) {
		return nil
	}
	if len(data)-offset < 4 {
		return errors.ErrDecodeFailed.FastGenByArgs("incomplete DML checksum count")
	}
	checksumCount := binary.BigEndian.Uint32(data[offset:])
	offset += 4
	checksumData := data[offset:]
	if uint64(len(checksumData)) != uint64(checksumCount)*dmlChecksumSize {
		return errors.ErrDecodeFailed.FastGenByArgs("DML checksum suffix length does not match checksum count")
	}
	if checksumCount != 0 && uint64(checksumCount) != uint64(t.Length) {
		return errors.ErrDecodeFailed.FastGenByArgs("DML checksum count does not match row count")
	}
	t.Checksum = make([]*integrity.Checksum, int(checksumCount))
	for i := range t.Checksum {
		entry := checksumData[:dmlChecksumSize]
		checksumData = checksumData[dmlChecksumSize:]
		if entry[16] == 0 {
			continue
		}
		if entry[16] != dmlChecksumPresent && entry[16] != dmlChecksumPresent|dmlChecksumCorrupted {
			return errors.ErrDecodeFailed.FastGenByArgs("invalid DML checksum flags")
		}
		t.Checksum[i] = &integrity.Checksum{
			Current:   binary.BigEndian.Uint32(entry[0:4]),
			Previous:  binary.BigEndian.Uint32(entry[4:8]),
			Version:   int(binary.BigEndian.Uint64(entry[8:16])),
			Corrupted: entry[16]&dmlChecksumCorrupted != 0,
		}
	}
	return nil
}

type RowChange struct {
	PreRow   chunk.Row
	Row      chunk.Row
	RowType  common.RowType
	Checksum *integrity.Checksum
	RowKey   []byte
}
