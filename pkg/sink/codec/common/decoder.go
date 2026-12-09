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

// NewRowsChunk allocates a pooled chunk sized to capacity rows and returns its
// matching destroy callback for DMLEvent.SetRowsReleaseFunc.
// Oversized or grown chunks are not returned to the small-capacity pool so
// burst merges do not inflate pooled column slices across steady-state decodes.
func NewRowsChunk(fields []*types.FieldType, capacity int) (*chunk.Chunk, func()) {
	chk := chunk.NewChunkFromPoolWithCapacity(fields, capacity)
	return chk, func() {
		if chk.NumRows() <= capacity && chk.MemoryUsage() <= maxPooledRowsChunkBytes {
			chk.Destroy(capacity, fields)
		}
	}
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
