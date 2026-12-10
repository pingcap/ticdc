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
	"sync"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/integrity"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func TestDMLEventBasicEncodeAndDecode(t *testing.T) {
	mockDecodeRawKVToChunk := func(
		rawKV *common.RawKVEntry,
		tableInfo *common.TableInfo,
		chk *chunk.Chunk,
	) (int, *integrity.Checksum, error) {
		if rawKV.OpType == common.OpTypeDelete {
			return 1, nil, nil
		}
		if rawKV.IsUpdate() {
			return 2, nil, nil
		} else {
			return 1, nil, nil
		}
	}

	e := NewDMLEvent(common.NewDispatcherID(), 1, 100, 200, &common.TableInfo{})
	// append some rows to the event
	{
		// mock a chunk to pass e.Rows.GetRow(), otherwise it will panic
		e.Rows = chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLong)}, 1)

		// insert
		err := e.AppendRow(&common.RawKVEntry{
			OpType: common.OpTypePut,
			Value:  []byte("value1"),
		}, mockDecodeRawKVToChunk, nil, filter.DMLFilterContext{})
		require.Nil(t, err)
		// update
		err = e.AppendRow(&common.RawKVEntry{
			OpType:   common.OpTypePut,
			Value:    []byte("value1"),
			OldValue: []byte("old_value1"),
		}, mockDecodeRawKVToChunk, nil, filter.DMLFilterContext{})
		require.Nil(t, err)
		// delete
		err = e.AppendRow(&common.RawKVEntry{
			OpType: common.OpTypeDelete,
		}, mockDecodeRawKVToChunk, nil, filter.DMLFilterContext{})
		require.Nil(t, err)
	}
	// TableInfo is not encoded, for test comparison purpose, set it to nil.
	e.TableInfo = nil
	e.Rows = nil

	value, err := e.Marshal()
	require.Nil(t, err)

	// Verify header format: [MAGIC(4B)][EVENT_TYPE(2B)][VERSION(2B)][PAYLOAD_LENGTH(8B)]
	require.Greater(t, len(value), 16, "data should include header")
	require.Equal(t, uint32(0xDA7A6A6A), binary.BigEndian.Uint32(value[0:4]), "magic bytes")
	require.Equal(t, uint16(TypeDMLEvent), binary.BigEndian.Uint16(value[4:6]), "event type")
	require.Equal(t, uint16(DMLEventVersion1), binary.BigEndian.Uint16(value[6:8]), "version")

	reverseEvent := &DMLEvent{}
	err = reverseEvent.Unmarshal(value)
	require.Nil(t, err)
	reverseEvent.eventSize = 0
	require.Equal(t, e, reverseEvent)
}

func TestDMLEventChecksumEncodeAndDecode(t *testing.T) {
	for _, tc := range []struct {
		name      string
		checksums []*integrity.Checksum
	}{
		{name: "nil"},
		{name: "empty", checksums: []*integrity.Checksum{}},
		{name: "sparse", checksums: []*integrity.Checksum{nil, {Current: 123, Version: 1}, {}, nil}},
		{name: "all missing", checksums: []*integrity.Checksum{nil, nil, nil, nil}},
		{
			name: "mixed",
			checksums: []*integrity.Checksum{
				{Current: 123, Version: 1},
				{Current: 456, Previous: 123, Version: 2, Corrupted: true},
				{Previous: 456, Version: 1},
				{},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := NewDMLEvent(common.NewDispatcherID(), 1, 100, 200, nil)
			input.RowTypes = []common.RowType{
				common.RowTypeInsert, common.RowTypeUpdate, common.RowTypeUpdate,
				common.RowTypeDelete, common.RowTypeInsert,
			}
			input.RowKeys = [][]byte{
				[]byte("insert"), []byte("update"), []byte("update"),
				[]byte("delete"), []byte("zero-checksum"),
			}
			input.Length = 4
			input.Checksum = tc.checksums
			data, err := input.Marshal()
			require.NoError(t, err)

			output := &DMLEvent{
				Checksum:       []*integrity.Checksum{{Current: 789}},
				checksumOffset: 1,
			}
			require.NoError(t, output.Unmarshal(data))
			require.Equal(t, input.Checksum, output.Checksum)
			output.eventSize = 0
			require.Equal(t, input, output)
		})
	}
}

func TestDMLEventChecksumCompatibility(t *testing.T) {
	// A legacy V1 event with zero-valued metadata, no row types, and no row keys.
	legacyPayload := make([]byte, 80)
	data, err := MarshalEventWithHeader(TypeDMLEvent, DMLEventVersion1, legacyPayload)
	require.NoError(t, err)
	output := &DMLEvent{
		Checksum:       []*integrity.Checksum{{Current: 123}},
		checksumOffset: 1,
	}
	require.NoError(t, output.Unmarshal(data))
	require.Nil(t, output.Checksum)
	require.Zero(t, output.checksumOffset)
	roundTrip, err := output.Marshal()
	require.NoError(t, err)
	require.Equal(t, data, roundTrip, "events without checksums must retain the legacy encoding")
}

func TestDMLEventChecksumDecodeInvalidData(t *testing.T) {
	input := NewDMLEvent(common.NewDispatcherID(), 1, 100, 200, nil)
	input.Length = 1
	input.RowTypes = []common.RowType{common.RowTypeInsert}
	legacyPayload, err := input.encodeV1()
	require.NoError(t, err)
	suffixOffset := len(legacyPayload)
	input.Checksum = []*integrity.Checksum{{Current: 123, Previous: 456, Version: 2, Corrupted: true}}
	payload, err := input.encodeV1()
	require.NoError(t, err)
	// Every nonempty, incomplete checksum suffix should return a decode error.
	for end := suffixOffset + 1; end < len(payload); end++ {
		data, err := MarshalEventWithHeader(TypeDMLEvent, DMLEventVersion1, payload[:end])
		require.NoError(t, err)
		output := &DMLEvent{}
		require.ErrorContains(t, output.Unmarshal(data), "DML checksum", "payload length: %d", end)
	}
	for _, tc := range []struct {
		name    string
		count   uint32
		entries int
		rows    uint32
		extra   int
	}{
		{name: "oversized count", count: ^uint32(0), entries: 1, rows: 1},
		{name: "extra byte", count: 1, entries: 1, rows: 1, extra: 1},
		{name: "extra entry", count: 1, entries: 2, rows: 1},
		{name: "empty count with entry", count: 0, entries: 1, rows: 1},
		{name: "too few checksums", count: 1, entries: 1, rows: 2},
		{name: "too many checksums", count: 2, entries: 2, rows: 1},
		{name: "no rows", count: 1, entries: 1, rows: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := make([]byte, suffixOffset+4+tc.entries*dmlChecksumSize+tc.extra)
			copy(invalid, payload)
			binary.BigEndian.PutUint32(invalid[56:60], tc.rows)
			binary.BigEndian.PutUint32(invalid[suffixOffset:suffixOffset+4], tc.count)
			data, err := MarshalEventWithHeader(TypeDMLEvent, DMLEventVersion1, invalid)
			require.NoError(t, err)
			require.ErrorContains(t, (&DMLEvent{}).Unmarshal(data), "DML checksum")
		})
	}
	payload[len(payload)-1] = dmlChecksumCorrupted // Corrupted requires a present checksum.
	data, err := MarshalEventWithHeader(TypeDMLEvent, DMLEventVersion1, payload)
	require.NoError(t, err)
	require.ErrorContains(t, (&DMLEvent{}).Unmarshal(data), "invalid DML checksum flags")
}

func TestDMLEventChecksumEncodeInvalidData(t *testing.T) {
	input := NewDMLEvent(common.NewDispatcherID(), 1, 100, 200, nil)
	input.Length = 2
	input.RowTypes = []common.RowType{common.RowTypeInsert, common.RowTypeDelete}
	for _, checksums := range [][]*integrity.Checksum{
		{{Current: 123}},
		{nil, {Current: 123}, nil},
	} {
		input.Checksum = checksums
		_, err := input.Marshal()
		require.ErrorContains(t, err, "DML checksum count")
	}
}

func TestDMLEventAppendSparseChecksums(t *testing.T) {
	for _, tc := range []struct {
		name      string
		checksums []*integrity.Checksum
	}{
		{name: "all missing", checksums: []*integrity.Checksum{nil, nil, nil, nil, nil}},
		{name: "missing first middle last", checksums: []*integrity.Checksum{nil, {Current: 123}, nil, {Previous: 456}, nil}},
		{name: "update checksum", checksums: []*integrity.Checksum{nil, nil, {Current: 456}, nil, nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tableInfo := newTestTableInfo(t, false, false)
			input := NewDMLEvent(common.NewDispatcherID(), tableInfo.TableName.TableID, 100, 200, tableInfo)
			batch := NewBatchDMLEvent()
			require.NoError(t, batch.AppendDMLEvent(input))
			rawRows := []*common.RawKVEntry{
				{OpType: common.OpTypeDelete, OldValue: []byte("old")},
				{OpType: common.OpTypePut, Value: []byte("new")},
				{OpType: common.OpTypePut, Value: []byte("new"), OldValue: []byte("old")},
				{OpType: common.OpTypeDelete, OldValue: []byte("old")},
				{OpType: common.OpTypeDelete, OldValue: []byte("old")},
			}
			for i, raw := range rawRows {
				decode := func(raw *common.RawKVEntry, _ *common.TableInfo, rows *chunk.Chunk) (int, *integrity.Checksum, error) {
					count := 1
					if raw.IsUpdate() {
						count = 2
					}
					for range count {
						rows.AppendInt64(0, int64(i))
					}
					return count, tc.checksums[i], nil
				}
				require.NoError(t, input.AppendRow(raw, decode, nil, filter.DMLFilterContext{}))
			}
			require.EqualValues(t, 5, input.Length)
			require.Len(t, input.RowTypes, 6, "updates contain two physical rows")
			if tc.name == "all missing" {
				require.Nil(t, input.Checksum, "do not allocate when no row has a checksum")
			} else {
				require.Equal(t, tc.checksums, input.Checksum)
			}
			data, err := batch.Marshal()
			require.NoError(t, err)
			output := &BatchDMLEvent{}
			require.NoError(t, output.Unmarshal(data))
			output.AssembleRows(tableInfo)
			for _, dml := range []*DMLEvent{input, output.DMLEvents[0]} {
				for i, checksum := range tc.checksums {
					row, ok := dml.GetNextRow()
					require.True(t, ok, "logical row %d must not be skipped", i)
					require.Equal(t, checksum, row.Checksum)
					if !row.Row.IsEmpty() {
						require.EqualValues(t, i, row.Row.GetInt64(0))
					}
					if !row.PreRow.IsEmpty() {
						require.EqualValues(t, i, row.PreRow.GetInt64(0))
					}
				}
				_, ok := dml.GetNextRow()
				require.False(t, ok)
			}
		})
	}
}

func TestBatchDMLEventChecksumEncodeAndDecode(t *testing.T) {
	tableInfo := newTestTableInfo(t, false, false)
	batch := NewBatchDMLEvent()
	for _, checksums := range [][]*integrity.Checksum{
		{{Current: 123, Version: 1}, {Current: 456, Previous: 123, Version: 2, Corrupted: true}, {Previous: 456, Version: 1}},
		{{Current: 789, Version: 2}, {}, {Previous: 789, Version: 2}},
		{nil, {Current: 789, Version: 2}, nil},
		nil,
	} {
		dml := newDMLEventForTest(t, tableInfo,
			[]common.RowType{common.RowTypeInsert, common.RowTypeUpdate, common.RowTypeDelete},
			[][]any{{int64(1)}, {int64(2)}, {int64(3)}, {int64(4)}})
		dml.Checksum = checksums
		rows := dml.Rows
		require.NoError(t, batch.AppendDMLEvent(dml))
		batch.Rows.Append(rows, 0, rows.NumRows())
	}
	data, err := batch.Marshal()
	require.NoError(t, err)
	output := &BatchDMLEvent{}
	require.NoError(t, output.Unmarshal(data))
	output.AssembleRows(tableInfo)
	require.Len(t, output.DMLEvents, len(batch.DMLEvents))
	for i, expected := range batch.DMLEvents {
		actual := output.DMLEvents[i]
		require.Equal(t, expected.Checksum, actual.Checksum)
		for range expected.Len() {
			expectedRow, ok := expected.GetNextRow()
			require.True(t, ok)
			actualRow, ok := actual.GetNextRow()
			require.True(t, ok)
			require.Equal(t, expectedRow.RowType, actualRow.RowType)
			require.Equal(t, expectedRow.Checksum, actualRow.Checksum)
			if !expectedRow.Row.IsEmpty() {
				require.Equal(t, expectedRow.Row.GetInt64(0), actualRow.Row.GetInt64(0))
			}
			if !expectedRow.PreRow.IsEmpty() {
				require.Equal(t, expectedRow.PreRow.GetInt64(0), actualRow.PreRow.GetInt64(0))
			}
		}
		_, ok := actual.GetNextRow()
		require.False(t, ok)
	}
}

// TestBatchDMLEvent test the Marshal and Unmarshal of BatchDMLEvent.
func TestBatchDMLEvent(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.tk.MustExec("use test")
	ddlJob := helper.DDL2Job(createTableSQL)
	require.NotNil(t, ddlJob)

	dmlEvent := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, dmlEvent)

	batchDMLEvent := &BatchDMLEvent{
		Version:       BatchDMLEventVersion1,
		DMLEventCount: 1,
		DMLEvents:     []*DMLEvent{dmlEvent},
		Rows:          dmlEvent.Rows,
		TableInfo:     dmlEvent.TableInfo,
	}
	data, err := batchDMLEvent.Marshal()
	require.NoError(t, err)

	// Verify header format: [MAGIC(4B)][EVENT_TYPE(2B)][VERSION(2B)][PAYLOAD_LENGTH(8B)]
	require.Greater(t, len(data), 16, "data should include header")
	require.Equal(t, uint32(0xDA7A6A6A), binary.BigEndian.Uint32(data[0:4]), "magic bytes")
	require.Equal(t, uint16(TypeBatchDMLEvent), binary.BigEndian.Uint16(data[4:6]), "event type")
	require.Equal(t, uint16(BatchDMLEventVersion1), binary.BigEndian.Uint16(data[6:8]), "version")

	reverseEvents := &BatchDMLEvent{}
	// Set the TableInfo before unmarshal, it is used in Unmarshal.
	err = reverseEvents.Unmarshal(data)
	require.NoError(t, err)
	reverseEvents.AssembleRows(batchDMLEvent.TableInfo)
	require.Equal(t, len(reverseEvents.DMLEvents), 1)
	require.Equal(t, reverseEvents.DMLEventCount, batchDMLEvent.DMLEventCount)
	reverseEvent := reverseEvents.DMLEvents[0]
	// Compare the content of the two event's rows.
	require.Equal(t, dmlEvent.Rows.ToString(dmlEvent.TableInfo.GetFieldSlice()), reverseEvent.Rows.ToString(dmlEvent.TableInfo.GetFieldSlice()))
	for i := 0; i < dmlEvent.Rows.NumRows(); i++ {
		for j := 0; j < dmlEvent.Rows.NumCols(); j++ {
			require.Equal(t, dmlEvent.Rows.GetRow(i).GetRaw(j), reverseEvent.Rows.GetRow(i).GetRaw(j))
		}
	}

	require.False(t, reverseEvent.IsPaused())

	// Compare the remaining content of the two events.
	require.Equal(t, dmlEvent.TableInfo.GetFieldSlice(), reverseEvent.TableInfo.GetFieldSlice())
	dmlEvent.Rows = nil
	reverseEvent.Rows = nil
	reverseEvent.eventSize = 0
	dmlEvent.TableInfo = nil
	reverseEvent.TableInfo = nil
	require.Equal(t, dmlEvent, reverseEvent)

	// case 2: unsupported version
	batchDMLEvent.Version = 100
	data, err = batchDMLEvent.Marshal()
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported BatchDMLEvent version")
}

func TestBatchDMLEventAssembleRowsRebindsRoutedTableInfoForLocalRows(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.tk.MustExec("use test")
	helper.DDL2Job(createTableSQL)

	dmlEvent := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, dmlEvent)

	originTableInfo := dmlEvent.TableInfo
	routedTableInfo := originTableInfo.CloneWithRouting("target_schema", "target_table")
	require.NotNil(t, routedTableInfo)

	batchDMLEvent := &BatchDMLEvent{
		Version:       BatchDMLEventVersion1,
		DMLEventCount: 1,
		DMLEvents:     []*DMLEvent{dmlEvent},
		Rows:          dmlEvent.Rows,
		TableInfo:     originTableInfo,
	}

	batchDMLEvent.AssembleRows(routedTableInfo)

	require.Same(t, dmlEvent.Rows, batchDMLEvent.Rows)
	require.Same(t, routedTableInfo, batchDMLEvent.TableInfo)
	require.Same(t, routedTableInfo, batchDMLEvent.DMLEvents[0].TableInfo)
	require.Equal(t, "target_schema", batchDMLEvent.TableInfo.GetTargetSchemaName())
	require.Equal(t, "target_table", batchDMLEvent.TableInfo.GetTargetTableName())
	require.Contains(t, batchDMLEvent.TableInfo.GetPreInsertSQL(), common.QuoteSchema("target_schema", "target_table"))
}

func TestBatchDMLEventAssembleRowsKeepsOriginalTableInfoForLocalRowsWithoutRouting(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.tk.MustExec("use test")
	helper.DDL2Job(createTableSQL)

	dmlEvent := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, dmlEvent)

	originTableInfo := dmlEvent.TableInfo
	notRoutedTableInfo := originTableInfo.CloneWithRouting("", "")
	require.NotNil(t, notRoutedTableInfo)
	require.False(t, notRoutedTableInfo.TableName.IsRouted())
	notRoutedTableInfo.UpdateTS++

	batchDMLEvent := &BatchDMLEvent{
		Version:       BatchDMLEventVersion1,
		DMLEventCount: 1,
		DMLEvents:     []*DMLEvent{dmlEvent},
		Rows:          dmlEvent.Rows,
		TableInfo:     originTableInfo,
	}

	batchDMLEvent.AssembleRows(notRoutedTableInfo)

	require.Same(t, dmlEvent.Rows, batchDMLEvent.Rows)
	require.Same(t, originTableInfo, batchDMLEvent.TableInfo)
	require.Same(t, originTableInfo, batchDMLEvent.DMLEvents[0].TableInfo)
	require.Equal(t, "test", batchDMLEvent.TableInfo.GetTargetSchemaName())
	require.Equal(t, "t", batchDMLEvent.TableInfo.GetTargetTableName())
}

// TestBatchDMLEventAssembleRowsDecodesRemoteRawRows verifies size accounting
// before and after a remotely received batch decodes its raw row payload.
func TestBatchDMLEventAssembleRowsDecodesRemoteRawRows(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.tk.MustExec("use test")
	helper.DDL2Job(createTableSQL)

	dmlEvent := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, dmlEvent)

	batchDMLEvent := &BatchDMLEvent{
		Version:       BatchDMLEventVersion1,
		DMLEventCount: 1,
		DMLEvents:     []*DMLEvent{dmlEvent},
		Rows:          dmlEvent.Rows,
		TableInfo:     dmlEvent.TableInfo,
	}
	require.Equal(t, batchDMLEvent.Rows.MemoryUsage(), batchDMLEvent.GetSize())
	require.Positive(t, batchDMLEvent.GetSize())

	data, err := batchDMLEvent.Marshal()
	require.NoError(t, err)

	reverseEvents := &BatchDMLEvent{}
	err = reverseEvents.Unmarshal(data)
	require.NoError(t, err)
	require.Nil(t, reverseEvents.Rows)
	require.NotEmpty(t, reverseEvents.RawRows)
	require.Equal(t, int64(len(reverseEvents.RawRows)), reverseEvents.GetSize())

	reverseEvents.AssembleRows(batchDMLEvent.TableInfo)

	require.Nil(t, reverseEvents.RawRows)
	require.Equal(t, reverseEvents.Rows.MemoryUsage(), reverseEvents.GetSize())
	require.Positive(t, reverseEvents.GetSize())
	require.Same(t, batchDMLEvent.TableInfo, reverseEvents.TableInfo)
	require.Equal(t, batchDMLEvent.Rows.ToString(batchDMLEvent.TableInfo.GetFieldSlice()), reverseEvents.Rows.ToString(batchDMLEvent.TableInfo.GetFieldSlice()))
}

func TestEncodeAnddecodeV1(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.tk.MustExec("use test")
	ddlJob := helper.DDL2Job(createTableSQL)
	require.NotNil(t, ddlJob)

	dmlEvent := helper.DML2Event("test", "t", insertDataSQL)
	dmlEvent.Seq = 1000
	dmlEvent.Epoch = 10
	require.NotNil(t, dmlEvent)

	data, err := dmlEvent.encodeV1()
	require.NoError(t, err)

	reverseEvent := &DMLEvent{
		Version: DMLEventVersion1,
	}
	// Set the TableInfo before decode, it is used in decode.
	err = reverseEvent.decodeV1(data)
	require.NoError(t, err)

	// Compare the remaining content of the two events.
	dmlEvent.Rows = nil
	reverseEvent.Rows = nil
	reverseEvent.eventSize = 0
	dmlEvent.TableInfo = nil
	reverseEvent.TableInfo = nil
	require.Equal(t, dmlEvent, reverseEvent)
}

func TestBatchDMLEventAppendWithDifferentTableInfo(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.tk.MustExec("use test")

	// Create the first table and get its DML event
	ddlJob1 := helper.DDL2Job(createTableSQL)
	require.NotNil(t, ddlJob1)
	dmlEvent1 := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, dmlEvent1)

	// Create a second table with different structure to get different TableInfo
	createTableSQL2 := `create table t2 (
		id int primary key,
		name varchar(50),
		age int
	);`
	ddlJob2 := helper.DDL2Job(createTableSQL2)
	require.NotNil(t, ddlJob2)
	dmlEvent2 := helper.DML2Event("test", "t2", "insert into t2 values (1, 'test', 25);")
	require.NotNil(t, dmlEvent2)

	// Ensure the two events have different TableInfo versions
	require.NotEqual(t, dmlEvent1.TableInfo.GetUpdateTS(), dmlEvent2.TableInfo.GetUpdateTS())

	// Create a BatchDMLEvent and append the first event
	batchEvent := &BatchDMLEvent{}
	err := batchEvent.AppendDMLEvent(dmlEvent1)
	require.NoError(t, err)

	// Try to append the second event with different TableInfo - should fail
	err = batchEvent.AppendDMLEvent(dmlEvent2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "table info version mismatch")
	require.Contains(t, err.Error(), "currentDMLEventTableInfoVersion")
	require.Contains(t, err.Error(), "batchDMLTableInfoVersion")
}

func TestDMLEventHeaderValidation(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.tk.MustExec("use test")
	helper.DDL2Job(createTableSQL)

	dmlEvent := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, dmlEvent)

	data, err := dmlEvent.Marshal()
	require.NoError(t, err)

	// Make a copy for manipulation
	data2 := make([]byte, len(data))
	copy(data2, data)

	// Test 1: Invalid magic bytes
	data2[0] = 0xFF
	reverseEvent := &DMLEvent{}
	err = reverseEvent.Unmarshal(data2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid magic bytes")

	// Restore for next test
	copy(data2, data)

	// Test 2: Wrong event type
	binary.BigEndian.PutUint16(data2[4:6], uint16(TypeBatchDMLEvent))
	err = reverseEvent.Unmarshal(data2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "expected DMLEvent")

	// Restore for next test
	copy(data2, data)

	// Test 3: Unsupported version
	binary.BigEndian.PutUint16(data2[6:8], 99)
	err = reverseEvent.Unmarshal(data2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported DMLEvent version")

	// Test 4: Data too short
	shortData := []byte{0xDA, 0x7A, 0x6A}
	err = reverseEvent.Unmarshal(shortData)
	require.Error(t, err)
	require.Contains(t, err.Error(), "data too short")

	// Test 5: Incomplete payload
	incompleteData := make([]byte, 16)
	binary.BigEndian.PutUint32(incompleteData[0:4], 0xDA7A6A6A)
	binary.BigEndian.PutUint16(incompleteData[4:6], uint16(TypeDMLEvent))
	binary.BigEndian.PutUint16(incompleteData[6:8], uint16(DMLEventVersion1))
	binary.BigEndian.PutUint64(incompleteData[8:16], 100) // Claim 100 bytes but don't provide them
	err = reverseEvent.Unmarshal(incompleteData)
	require.Error(t, err)
	require.Contains(t, err.Error(), "incomplete data")
}

func TestBatchDMLEventHeaderValidation(t *testing.T) {
	helper := NewEventTestHelper(t)
	defer helper.Close()

	helper.tk.MustExec("use test")
	helper.DDL2Job(createTableSQL)

	dmlEvent := helper.DML2Event("test", "t", insertDataSQL)
	require.NotNil(t, dmlEvent)

	batchDMLEvent := &BatchDMLEvent{
		Version:   BatchDMLEventVersion1,
		DMLEvents: []*DMLEvent{dmlEvent},
		Rows:      dmlEvent.Rows,
		TableInfo: dmlEvent.TableInfo,
	}
	data, err := batchDMLEvent.Marshal()
	require.NoError(t, err)

	// Make a copy for manipulation
	data2 := make([]byte, len(data))
	copy(data2, data)

	// Test 1: Invalid magic bytes
	data2[0] = 0xFF
	reverseEvent := &BatchDMLEvent{}
	err = reverseEvent.Unmarshal(data2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid magic bytes")

	// Restore for next test
	copy(data2, data)

	// Test 2: Wrong event type
	binary.BigEndian.PutUint16(data2[4:6], uint16(TypeDMLEvent))
	err = reverseEvent.Unmarshal(data2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "expected BatchDMLEvent")

	// Restore for next test
	copy(data2, data)

	// Test 3: Unsupported version
	binary.BigEndian.PutUint16(data2[6:8], 99)
	err = reverseEvent.Unmarshal(data2)
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported BatchDMLEvent version")

	// Test 4: Data too short
	shortData := []byte{0xDA, 0x7A, 0x6A}
	err = reverseEvent.Unmarshal(shortData)
	require.Error(t, err)
	require.Contains(t, err.Error(), "data too short")

	// Test 5: Incomplete payload
	incompleteData := make([]byte, 16)
	binary.BigEndian.PutUint32(incompleteData[0:4], 0xDA7A6A6A)
	binary.BigEndian.PutUint16(incompleteData[4:6], uint16(TypeBatchDMLEvent))
	binary.BigEndian.PutUint16(incompleteData[6:8], uint16(BatchDMLEventVersion1))
	binary.BigEndian.PutUint64(incompleteData[8:16], 100) // Claim 100 bytes but don't provide them
	err = reverseEvent.Unmarshal(incompleteData)
	require.Error(t, err)
	require.Contains(t, err.Error(), "incomplete data")
}

func TestEventDecodersRejectUntrustedLengths(t *testing.T) {
	t.Run("overflowing header payload length", func(t *testing.T) {
		data := make([]byte, GetEventHeaderSize())
		binary.BigEndian.PutUint32(data[0:4], eventMagic)
		binary.BigEndian.PutUint16(data[4:6], uint16(TypeBatchDMLEvent))
		binary.BigEndian.PutUint16(data[6:8], uint16(BatchDMLEventVersion1))
		binary.BigEndian.PutUint64(data[8:16], ^uint64(0))
		_, _, err := ValidateAndExtractPayload(data, TypeBatchDMLEvent)
		require.Error(t, err)
	})

	t.Run("empty batch", func(t *testing.T) {
		payload := make([]byte, 8)
		data, err := MarshalEventWithHeader(TypeBatchDMLEvent, BatchDMLEventVersion1, payload)
		require.NoError(t, err)
		require.Error(t, (&BatchDMLEvent{}).Unmarshal(data))
	})

	t.Run("unbounded batch count", func(t *testing.T) {
		payload := make([]byte, 8)
		binary.BigEndian.PutUint64(payload, ^uint64(0))
		data, err := MarshalEventWithHeader(TypeBatchDMLEvent, BatchDMLEventVersion1, payload)
		require.NoError(t, err)
		require.Error(t, (&BatchDMLEvent{}).Unmarshal(data))
	})

	t.Run("invalid nested event size", func(t *testing.T) {
		payload := make([]byte, 16)
		binary.BigEndian.PutUint64(payload[0:8], 1)
		binary.BigEndian.PutUint64(payload[8:16], ^uint64(0))
		data, err := MarshalEventWithHeader(TypeBatchDMLEvent, BatchDMLEventVersion1, payload)
		require.NoError(t, err)
		require.Error(t, (&BatchDMLEvent{}).Unmarshal(data))
	})

	t.Run("unbounded DML row type count", func(t *testing.T) {
		payload := make([]byte, 80)
		binary.BigEndian.PutUint32(payload[72:76], ^uint32(0))
		data, err := MarshalEventWithHeader(TypeDMLEvent, DMLEventVersion1, payload)
		require.NoError(t, err)
		require.Error(t, (&DMLEvent{}).Unmarshal(data))
	})

	t.Run("unbounded DML row key count", func(t *testing.T) {
		payload := make([]byte, 80)
		binary.BigEndian.PutUint32(payload[76:80], ^uint32(0))
		data, err := MarshalEventWithHeader(TypeDMLEvent, DMLEventVersion1, payload)
		require.NoError(t, err)
		require.Error(t, (&DMLEvent{}).Unmarshal(data))
	})
}

func TestDMLEventPostCallbacks(t *testing.T) {
	t.Parallel()

	event := &DMLEvent{}
	var called atomic.Int64
	event.AddPostEnqueueFunc(func() {
		called.Inc()
	})
	event.AddPostEnqueueFunc(func() {
		called.Inc()
	})

	event.PostEnqueue()
	event.PostEnqueue()

	require.Equal(t, int64(2), called.Load())
	t.Run("post flush triggers post enqueue once", verifyDMLEventPostFlushTriggersPostEnqueueOnce)
	t.Run("post flush order and fallback", verifyDMLEventPostFlushRunsFlushBeforePostEnqueueFallback)
	t.Run("post enqueue concurrent with post flush", verifyDMLEventPostEnqueueConcurrentWithPostFlush)
	t.Run("detach callbacks", verifyDMLEventDetachPostCallbacks)
	t.Run("post flush metering hook", verifyDMLEventPostFlushMetering)
}

func verifyDMLEventPostFlushTriggersPostEnqueueOnce(t *testing.T) {
	t.Parallel()

	event := &DMLEvent{}
	var enqueueCalled atomic.Int64
	var flushCalled atomic.Int64
	event.AddPostEnqueueFunc(func() {
		enqueueCalled.Inc()
	})
	event.AddPostFlushFunc(func() {
		flushCalled.Inc()
	})

	event.PostFlush()
	event.PostFlush()

	require.Equal(t, int64(1), enqueueCalled.Load())
	require.Equal(t, int64(2), flushCalled.Load())
}

func verifyDMLEventPostFlushRunsFlushBeforePostEnqueueFallback(t *testing.T) {
	t.Parallel()

	event := &DMLEvent{}
	order := make([]string, 0, 3)
	event.AddPostFlushFunc(func() {
		order = append(order, "flush")
	})
	event.AddPostEnqueueFunc(func() {
		order = append(order, "enqueue")
	})

	event.PostFlush()
	event.PostFlush()

	require.Equal(t, []string{"flush", "enqueue", "flush"}, order)
}

func verifyDMLEventPostEnqueueConcurrentWithPostFlush(t *testing.T) {
	t.Parallel()

	event := &DMLEvent{}
	var enqueueCalled atomic.Int64
	event.AddPostEnqueueFunc(func() {
		enqueueCalled.Inc()
	})

	var wg sync.WaitGroup
	const loops = 256
	for i := 0; i < loops; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			event.PostEnqueue()
		}()
		go func() {
			defer wg.Done()
			event.PostFlush()
		}()
	}
	wg.Wait()

	require.Equal(t, int64(1), enqueueCalled.Load())
}

func verifyDMLEventDetachPostCallbacks(t *testing.T) {
	t.Parallel()

	event := &DMLEvent{}
	order := make([]string, 0, 3)
	event.AddPostFlushFunc(func() {
		order = append(order, "flush")
	})
	event.AddPostEnqueueFunc(func() {
		order = append(order, "enqueue")
	})

	postEnqueue, postFlush := event.DetachPostCallbacks()
	require.Empty(t, event.PostTxnFlushed)
	require.Empty(t, event.PostTxnEnqueued)

	postFlush()
	postEnqueue()
	event.PostFlush()

	require.Equal(t, []string{"flush", "enqueue"}, order)
}

func verifyDMLEventPostFlushMetering(t *testing.T) {
	t.Parallel()

	event := &DMLEvent{}
	var flushed uint64
	event.SetPostFlushMetering(128, func(n uint64) {
		flushed += n
	})
	event.PostFlush()
	require.Equal(t, uint64(128), flushed)

	_, postFlush := event.DetachPostCallbacks()
	require.Zero(t, event.meteringBytes)
	require.Nil(t, event.onMeteringFlush)
	postFlush()
	require.Equal(t, uint64(256), flushed)

	event.SetPostFlushMetering(64, func(n uint64) {
		flushed += n
	})
	event.ClearPostFlushFunc()
	event.PostFlush()
	require.Equal(t, uint64(256), flushed)

	// Filtering transfers metering callback ownership to the filtered event without double-counting.
	source := &DMLEvent{}
	source.SetPostFlushMetering(48, func(n uint64) {
		flushed += n
	})
	filtered := newFilteredDMLEvent(source, nil, nil, nil, nil, 0)
	source.PostFlush()
	require.Equal(t, uint64(256), flushed)
	filtered.PostFlush()
	require.Equal(t, uint64(304), flushed)
}
