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
	"slices"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

func dmlBytes(dml *event.DMLEvent) int64 {
	var size int64
	if dml.Rows != nil {
		size = dml.Rows.MemoryUsage()
	}
	return max(size, dml.ApproximateSize, 1)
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
	dstRowTypeCount := len(dst.RowTypes)
	srcRowTypeCount := len(src.RowTypes)
	if src.Rows != nil && src.Rows.NumRows() > 0 {
		switch dst.Rows {
		case nil:
			dst.Rows = src.Rows
		default:
			dst.Rows.Append(src.Rows, 0, src.Rows.NumRows())
		}
	}
	dst.RowTypes = append(dst.RowTypes, src.RowTypes...)
	dst.RowKeys = appendOptionalDMLValues(dst.RowKeys, src.RowKeys, dstRowTypeCount, srcRowTypeCount)
	// Checksums track logical rows (Length), whereas updates occupy two physical rows.
	dst.Checksum = appendOptionalDMLValues(dst.Checksum, src.Checksum, int(dst.Length), int(src.Length))
	dst.Length += src.Length
	dst.ApproximateSize += src.ApproximateSize
	dst.PostTxnEnqueued = append(dst.PostTxnEnqueued, src.PostTxnEnqueued...)
	dst.PostTxnFlushed = append(dst.PostTxnFlushed, src.PostTxnFlushed...)
}

func appendOptionalDMLValues[T any](dst, src []T, dstCount, srcCount int) []T {
	if len(dst) == 0 && len(src) == 0 {
		return nil
	}
	if len(dst) == 0 {
		dst = make([]T, dstCount)
	}
	if len(src) == 0 {
		src = make([]T, srcCount)
	}
	return append(dst, src...)
}

func rebuildDML(dml *event.DMLEvent, keep []bool, physicalRows int) *event.DMLEvent {
	filtered := event.NewDMLEvent(dml.DispatcherID, dml.PhysicalTableID, dml.StartTs, dml.CommitTs, dml.TableInfo)
	filtered.Version, filtered.Seq, filtered.Epoch = dml.Version, dml.Seq, dml.Epoch
	filtered.ReplicatingTs, filtered.TableInfoVersion, filtered.ApproximateSize = dml.ReplicatingTs, dml.TableInfoVersion, dml.ApproximateSize
	filtered.Rows = chunk.NewChunkWithCapacity(dml.TableInfo.GetFieldSlice(), physicalRows)
	filtered.AddPostFlushFunc(dml.PostFlush)
	filtered.AddPostEnqueueFunc(dml.PostEnqueue)

	var physicalOffset int
	for index, retain := range keep {
		width := 1
		if dml.RowTypes[physicalOffset] == common.RowTypeUpdate {
			width = 2
		}

		if retain {
			filtered.Rows.Append(dml.Rows, dml.PreviousTotalOffset+physicalOffset, dml.PreviousTotalOffset+physicalOffset+width)
			filtered.RowTypes = append(filtered.RowTypes, dml.RowTypes[physicalOffset:physicalOffset+width]...)
			if len(dml.RowKeys) != 0 {
				filtered.RowKeys = append(filtered.RowKeys, dml.RowKeys[physicalOffset:physicalOffset+width]...)
			}
			if len(dml.Checksum) != 0 {
				filtered.Checksum = append(filtered.Checksum, dml.Checksum[index])
			}
			filtered.Length++
		}

		physicalOffset += width
	}

	return filtered
}

func sameColumnInfo(a, b *timodel.ColumnInfo) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.ID == b.ID &&
		a.Offset == b.Offset &&
		a.State == b.State &&
		a.Hidden == b.Hidden &&
		a.Version == b.Version &&
		a.Name.O == b.Name.O &&
		a.GetType() == b.GetType() &&
		a.GetFlag() == b.GetFlag() &&
		a.GetFlen() == b.GetFlen() &&
		a.GetDecimal() == b.GetDecimal() &&
		a.GetCharset() == b.GetCharset() &&
		a.GetCollate() == b.GetCollate() &&
		slices.Equal(a.GetElems(), b.GetElems())
}

func sameIndexInfo(a, b *timodel.IndexInfo) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.ID == b.ID &&
		a.Name.O == b.Name.O &&
		a.Primary == b.Primary &&
		a.Unique == b.Unique &&
		a.State == b.State &&
		slices.EqualFunc(a.Columns, b.Columns, func(ca, cb *timodel.IndexColumn) bool {
			if ca == cb {
				return true
			}
			if ca == nil || cb == nil {
				return false
			}
			return ca.Offset == cb.Offset && ca.Length == cb.Length && ca.Name.O == cb.Name.O
		})
}

func sameTableSchema(a, b *common.TableInfo) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.GetUpdateTS() == b.GetUpdateTS() &&
		a.GetSchemaName() == b.GetSchemaName() &&
		a.GetTableName() == b.GetTableName() &&
		slices.EqualFunc(a.GetColumns(), b.GetColumns(), sameColumnInfo) &&
		slices.EqualFunc(a.GetIndices(), b.GetIndices(), sameIndexInfo)
}
