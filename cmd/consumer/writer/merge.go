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

package writer

import (
	"reflect"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/integrity"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

func dmlBytes(dml *event.DMLEvent) int64 {
	return max(dml.Rows.MemoryUsage(), dml.ApproximateSize, 1)
}

func canMergeDML(prev, dml *event.DMLEvent) bool {
	return prev.CommitTs == dml.CommitTs &&
		prev.DispatcherID == dml.DispatcherID &&
		// mergeDMLEvent appends src.Rows from index 0 and filterRows indexes Rows
		// via PreviousTotalOffset + physicalOffset, which requires standalone chunks.
		prev.PreviousTotalOffset == 0 &&
		dml.PreviousTotalOffset == 0 &&
		int(prev.Length)+int(dml.Length) <= maxMergedDMLRows &&
		dmlBytes(prev)+dmlBytes(dml) <= maxMergedDMLBytes &&
		sameTableSchema(prev.TableInfo, dml.TableInfo)
}

func mergeDMLEvent(dst, src *event.DMLEvent) {
	dst.Rows.Append(src.Rows, 0, src.Rows.NumRows())
	codecCommon.ReleaseDMLEventRows(src)
	dst.RowTypes = append(dst.RowTypes, src.RowTypes...)
	// Checksums track logical rows (Length), whereas updates occupy two physical rows.
	if len(dst.Checksum) != 0 || len(src.Checksum) != 0 {
		if len(dst.Checksum) == 0 {
			dst.Checksum = make([]*integrity.Checksum, int(dst.Length))
		}
		srcChecksum := src.Checksum
		if len(srcChecksum) == 0 {
			srcChecksum = make([]*integrity.Checksum, int(src.Length))
		}
		dst.Checksum = append(dst.Checksum, srcChecksum...)
	}
	dst.Length += src.Length
	dst.ApproximateSize += src.ApproximateSize
	dst.PostTxnFlushed = append(dst.PostTxnFlushed, src.PostTxnFlushed...)
}

func rebuildDML(dml *event.DMLEvent, keep []bool, physicalRows int) *event.DMLEvent {
	filtered := event.NewDMLEvent(dml.DispatcherID, dml.PhysicalTableID, dml.StartTs, dml.CommitTs, dml.TableInfo)
	filtered.Version, filtered.Seq, filtered.Epoch = dml.Version, dml.Seq, dml.Epoch
	filtered.ReplicatingTs, filtered.TableInfoVersion, filtered.ApproximateSize = dml.ReplicatingTs, dml.TableInfoVersion, dml.ApproximateSize
	filtered.Rows = chunk.NewChunkWithCapacity(dml.TableInfo.GetFieldSlice(), physicalRows)
	if len(dml.PostTxnFlushed) != 0 {
		filtered.AddPostFlushFunc(dml.PostFlush)
	}

	var physicalOffset int
	for index, retain := range keep {
		width := 1
		if dml.RowTypes[physicalOffset] == common.RowTypeUpdate {
			width = 2
		}

		if retain {
			filtered.Rows.Append(dml.Rows, dml.PreviousTotalOffset+physicalOffset, dml.PreviousTotalOffset+physicalOffset+width)
			filtered.RowTypes = append(filtered.RowTypes, dml.RowTypes[physicalOffset:physicalOffset+width]...)
			if len(dml.Checksum) != 0 {
				filtered.Checksum = append(filtered.Checksum, dml.Checksum[index])
			}
			filtered.Length++
		}

		physicalOffset += width
	}

	codecCommon.ReleaseDMLEventRows(dml)
	return filtered
}

func sameTableSchema(a, b *common.TableInfo) bool {
	if a == b {
		return true
	}
	// Physical partitions share a logical table ID. A replacement table can
	// have the same name and columns but a different logical ID.
	return a.TableName.TableID == b.TableName.TableID &&
		a.GetUpdateTS() == b.GetUpdateTS() &&
		a.GetSchemaName() == b.GetSchemaName() &&
		a.GetTableName() == b.GetTableName() &&
		reflect.DeepEqual(a.GetColumns(), b.GetColumns()) &&
		reflect.DeepEqual(a.GetIndices(), b.GetIndices())
}
