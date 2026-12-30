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

package common

import (
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

const maxPooledRowsChunkBytes int64 = 64 << 10

// NewPooledRowsChunk allocates a pooled chunk sized to capacity rows for decoder output.
func NewPooledRowsChunk(fields []*types.FieldType, capacity int) *chunk.Chunk {
	return chunk.NewChunkFromPoolWithCapacity(fields, capacity)
}

// ReleasePooledRowsChunk returns chk to the chunk pool when its column count and
// capacity match the decoder pool bucket (capacity) and its memory stays within
// maxPooledRowsChunkBytes.
func ReleasePooledRowsChunk(chk *chunk.Chunk, fields []*types.FieldType, capacity int) {
	if chk != nil && capacity > 0 && len(fields) > 0 &&
		chk.NumCols() == len(fields) &&
		chk.Capacity() == capacity &&
		chk.NumRows() <= capacity &&
		chk.MemoryUsage() <= maxPooledRowsChunkBytes {
		chk.Destroy(capacity, fields)
	}
}

// ReleaseDMLEventRows returns a decoder-allocated DMLEvent.Rows chunk (1-row
// Insert/Delete or 2-row Update) to the matching pool bucket.
func ReleaseDMLEventRows(dml *commonEvent.DMLEvent) {
	if dml == nil || dml.Rows == nil || dml.TableInfo == nil || dml.PreviousTotalOffset != 0 {
		return
	}
	capacity := len(dml.RowTypes)
	if capacity < 1 || capacity > 2 {
		return
	}
	ReleasePooledRowsChunk(dml.Rows, dml.TableInfo.GetFieldSlice(), capacity)
}

// RowSkipper is optionally implemented by decoders that can inspect a pending DML
// row's CommitTs and discard its payload before decoding column values.
type RowSkipper interface {
	NextDMLCommitTs() uint64
	SkipDMLEvent()
}

// Decoder is an abstraction for events decoder.
type Decoder interface {
	// AddKeyValue add the received key and values to the decoder,
	// should be called before `HasNext`
	// decoder decode the key and value into the event format.
	AddKeyValue(key, value []byte)

	// HasNext returns
	//     1. the type of the next event
	//     2. a bool if the next event is exist
	//     3. error
	HasNext() (MessageType, bool)

	// NextResolvedEvent returns the next resolved event if exists
	NextResolvedEvent() uint64

	// NextDMLEvent returns the next DML event if exists
	NextDMLEvent() *commonEvent.DMLEvent

	// NextDDLEvent returns the next DDL event if exists
	NextDDLEvent() *commonEvent.DDLEvent
}

// EventDecoder is a Decoder whose instances can share a TableInfoProvider.
type EventDecoder interface {
	Decoder

	// ShareTableInfo reads and caches table info through the shared provider.
	ShareTableInfo(cache *TableInfoProvider)
}
