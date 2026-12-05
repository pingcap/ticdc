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
	"encoding/binary"
	"hash/maphash"
	"maps"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

type mutationBucket struct {
	// keys holds active dedup keys belonging to this TSO bucket.
	keys map[mutationKey]struct{}
	// minCommitTs tracks the earliest CommitTs present in keys.
	minCommitTs uint64
	// maxCommitTs tracks the latest CommitTs present in keys so expired buckets can drop whole.
	maxCommitTs uint64
	// peakLen records the high-water key count used to trigger shrink rehash.
	peakLen int
}

type tableMutations struct {
	// buckets stores TSO-shifted dedup buckets keyed by commitTs >> mutationBucketShift.
	buckets map[uint64]*mutationBucket
	// count tracks total active dedup keys retained across all buckets for this table.
	count int
	// minCommitTs caches the earliest CommitTs across buckets to skip unnecessary pruning.
	minCommitTs uint64
	// watermark stores the latest per-table stream watermark for single-partition tables.
	watermark uint64
	// pending stores the earliest per-table CommitTs still pending in Conductor.
	pending uint64
	// checkpoint stores the per-table durable checkpoint up to which keys are reclaimed.
	checkpoint uint64
}

type tableTsBound struct {
	minTs   uint64
	hasZero bool
}

// mutationKey identifies one logical row mutation in the active dedup window
// for a single table using a pointer-free 128-bit digest (with rowType folded
// into the digest).
type mutationKey struct {
	commitTs uint64
	handleLo uint64
	handleHi uint64
}

// mutationStore tracks active per-table dedup windows and reuses single-goroutine
// hashers and in-flight bound scratch space.
type mutationStore struct {
	// tables indexes active dedup state by physical table ID.
	tables map[int64]*tableMutations
	// count tracks total active dedup keys across all tables.
	count int
	// bytes stores the estimated heap bytes of all retained keys and buckets.
	bytes int64
	// inFlightBounds is a lazy scratch map populated during per-table checkpoint pruning.
	inFlightBounds map[int64]tableTsBound
	// hashLo computes the first 64 bits of the 128-bit handle digest.
	hashLo maphash.Hash
	// hashHi computes the second 64 bits of the 128-bit handle digest.
	hashHi maphash.Hash
}

func newMutationStore() mutationStore {
	s := mutationStore{
		tables: make(map[int64]*tableMutations),
	}
	s.hashLo.SetSeed(handleHashSeedLo)
	s.hashHi.SetSeed(handleHashSeedHi)
	return s
}

func (s *mutationStore) ensureTable(tableID int64) *tableMutations {
	tm := s.tables[tableID]
	if tm == nil {
		tm = &tableMutations{}
		s.tables[tableID] = tm
	}
	return tm
}

func (s *mutationStore) advanceTable(tableID int64, watermark, pending, globalCheckpoint uint64) {
	tm := s.tables[tableID]
	if tm == nil {
		if watermark <= globalCheckpoint {
			return
		}
		tm = s.ensureTable(tableID)
	}
	tm.watermark = max(tm.watermark, watermark)
	tm.pending = pending
}

func (s *mutationStore) clearTableWatermarks(globalCheckpoint uint64) {
	for tableID, tm := range s.tables {
		tm.watermark = 0
		tm.pending = 0
		if tm.count == 0 && tm.checkpoint <= globalCheckpoint {
			delete(s.tables, tableID)
		}
	}
}

func tableThroughWatermark(tm *tableMutations, pendingBound, inFlightBound tableTsBound) (uint64, bool) {
	if pendingBound.hasZero || inFlightBound.hasZero {
		return 0, false
	}
	through := tm.watermark
	if tm.pending != 0 {
		through = min(through, tm.pending-1)
	}
	if pendingBound.minTs != 0 {
		through = min(through, pendingBound.minTs-1)
	}
	if inFlightBound.minTs != 0 {
		through = min(through, inFlightBound.minTs-1)
	}
	return through, true
}

func (s *mutationStore) advanceTableCheckpoints(
	globalCheckpoint uint64,
	pendingDML []*event.DMLEvent,
	fetchInFlightBounds func(map[int64]tableTsBound),
) {
	if len(s.tables) == 0 {
		return
	}

	needTableBounds := false
	for _, tm := range s.tables {
		if tm.watermark > max(globalCheckpoint, tm.checkpoint) {
			needTableBounds = true
			break
		}
	}

	var (
		pendingBounds     map[int64]tableTsBound
		hasInFlightBounds bool
	)
	if needTableBounds {
		if len(pendingDML) > 0 {
			pendingBounds = make(map[int64]tableTsBound)
			for _, dml := range pendingDML {
				recordTableBound(pendingBounds, dml.PhysicalTableID, dml.CommitTs)
			}
		}
		if s.inFlightBounds == nil {
			s.inFlightBounds = make(map[int64]tableTsBound)
		}
		fetchInFlightBounds(s.inFlightBounds)
		hasInFlightBounds = len(s.inFlightBounds) > 0
	}

	for tableID, tm := range s.tables {
		through := globalCheckpoint
		if needTableBounds && tm.watermark > max(globalCheckpoint, tm.checkpoint) {
			var pb, ib tableTsBound
			if pendingBounds != nil {
				pb = pendingBounds[tableID]
			}
			if hasInFlightBounds {
				ib = s.inFlightBounds[tableID]
			}
			if cand, ok := tableThroughWatermark(tm, pb, ib); ok {
				through = max(through, cand)
			}
		}
		tm.checkpoint = max(tm.checkpoint, through)
		s.pruneTable(tm)
		if tm.count == 0 && tm.checkpoint <= globalCheckpoint && tm.watermark <= globalCheckpoint {
			delete(s.tables, tableID)
		}
	}
}

func (s *mutationStore) pruneTable(tm *tableMutations) {
	if tm.count == 0 || tm.checkpoint < tm.minCommitTs {
		return
	}
	var nextMin uint64
	for bid, b := range tm.buckets {
		if b.maxCommitTs <= tm.checkpoint {
			dropped := len(b.keys)
			delete(tm.buckets, bid)
			tm.count -= dropped
			s.count -= dropped
			s.bytes -= int64(dropped)*mutationEntryOverheadBytes + mutationBucketOverheadBytes
			continue
		}
		if b.minCommitTs > tm.checkpoint {
			if nextMin == 0 || b.minCommitTs < nextMin {
				nextMin = b.minCommitTs
			}
			continue
		}
		if bMin := s.pruneBucket(tm, bid, b); bMin != 0 && (nextMin == 0 || bMin < nextMin) {
			nextMin = bMin
		}
	}
	tm.minCommitTs = nextMin
	if tm.count == 0 {
		tm.buckets = nil
	}
}

func (s *mutationStore) pruneBucket(tm *tableMutations, bid uint64, b *mutationBucket) uint64 {
	var bMin, bMax uint64
	for key := range b.keys {
		if key.commitTs <= tm.checkpoint {
			delete(b.keys, key)
			tm.count--
			s.count--
			s.bytes -= mutationEntryOverheadBytes
			continue
		}
		if bMin == 0 || key.commitTs < bMin {
			bMin = key.commitTs
		}
		if key.commitTs > bMax {
			bMax = key.commitTs
		}
	}
	if len(b.keys) == 0 {
		delete(tm.buckets, bid)
		s.bytes -= mutationBucketOverheadBytes
		return 0
	}
	b.minCommitTs = bMin
	b.maxCommitTs = bMax
	if b.peakLen >= mutationBucketShrinkMinPeak && len(b.keys) <= b.peakLen/4 {
		shrunk := make(map[mutationKey]struct{}, len(b.keys))
		maps.Copy(shrunk, b.keys)
		b.keys = shrunk
		b.peakLen = len(shrunk)
	}
	return bMin
}

func (s *mutationStore) hashRowHandle(
	info *common.TableInfo,
	cols []*timodel.ColumnInfo,
	handleIDs []int64,
	rowType common.RowType,
	handleRow *chunk.Row,
) (uint64, uint64, bool) {
	s.hashLo.Reset()
	s.hashHi.Reset()

	var rowTypeTag [1]byte
	rowTypeTag[0] = byte(rowType)
	_, _ = s.hashLo.Write(rowTypeTag[:])
	_, _ = s.hashHi.Write(rowTypeTag[:])

	var buf [9]byte
	writeTaggedBytes := func(tag byte, p []byte) {
		buf[0] = tag
		binary.LittleEndian.PutUint64(buf[1:9], uint64(len(p)))
		_, _ = s.hashLo.Write(buf[:9])
		_, _ = s.hashHi.Write(buf[:9])
		_, _ = s.hashLo.Write(p)
		_, _ = s.hashHi.Write(p)
	}
	writeTaggedString := func(tag byte, str string) {
		buf[0] = tag
		binary.LittleEndian.PutUint64(buf[1:9], uint64(len(str)))
		_, _ = s.hashLo.Write(buf[:9])
		_, _ = s.hashHi.Write(buf[:9])
		_, _ = s.hashLo.WriteString(str)
		_, _ = s.hashHi.WriteString(str)
	}
	writeTaggedUint64 := func(tag byte, u uint64) {
		buf[0] = tag
		binary.LittleEndian.PutUint64(buf[1:9], u)
		_, _ = s.hashLo.Write(buf[:9])
		_, _ = s.hashHi.Write(buf[:9])
	}

	for _, id := range handleIDs {
		offset := info.MustGetColumnOffsetByID(id)
		if handleRow.IsNull(offset) {
			return 0, 0, false
		}
		col := cols[offset]
		switch col.GetType() {
		case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
			if mysql.HasUnsignedFlag(col.GetFlag()) {
				writeTaggedUint64(2, handleRow.GetUint64(offset))
				continue
			}
			writeTaggedUint64(1, uint64(handleRow.GetInt64(offset)))
		case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
			mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
			writeTaggedBytes(3, handleRow.GetBytes(offset))
		default:
			value := common.ExtractColVal(handleRow, col, offset)
			if value == nil {
				return 0, 0, false
			}
			switch v := value.(type) {
			case int64:
				writeTaggedUint64(1, uint64(v))
			case uint64:
				writeTaggedUint64(2, v)
			case int:
				writeTaggedUint64(1, uint64(v))
			case int32:
				writeTaggedUint64(1, uint64(int64(v)))
			case uint32:
				writeTaggedUint64(2, uint64(v))
			case string:
				writeTaggedString(3, v)
			case []byte:
				writeTaggedBytes(3, v)
			default:
				writeTaggedString(0, common.ColumnValueString(value))
			}
		}
	}
	return s.hashLo.Sum64(), s.hashHi.Sum64(), true
}

// filterRows drops replays covered by durable checkpoints or already written in
// the active window. Rows of a table without a handle cannot be matched by key
// once past checkpoint and pass through.
func (s *mutationStore) filterRows(dml *event.DMLEvent, globalCheckpoint uint64) (*event.DMLEvent, int64) {
	if dml.CommitTs == 0 {
		return dml, 0
	}
	tm := s.tables[dml.PhysicalTableID]
	if dml.CommitTs <= globalCheckpoint || (tm != nil && dml.CommitTs <= tm.checkpoint) {
		return nil, int64(dml.Len())
	}

	handleIDs := dml.TableInfo.GetOrderedHandleKeyColumnIDs()
	if len(handleIDs) == 0 {
		return dml, 0
	}
	cols := dml.TableInfo.GetColumns()
	bid := dml.CommitTs >> mutationBucketShift
	var bucket *mutationBucket
	if tm != nil {
		bucket = tm.buckets[bid]
	}

	var (
		keep         []bool
		seen         int
		kept         int
		physicalRows int
	)

	dml.Rewind()
	defer dml.Rewind()

	for row, ok := dml.GetNextRow(); ok; row, ok = dml.GetNextRow() {
		handleRow := row.Row
		if row.RowType != common.RowTypeInsert {
			handleRow = row.PreRow
		}

		handleLo, handleHi, hasHandle := s.hashRowHandle(dml.TableInfo, cols, handleIDs, row.RowType, &handleRow)
		retain := true
		if hasHandle {
			key := mutationKey{
				commitTs: dml.CommitTs,
				handleLo: handleLo,
				handleHi: handleHi,
			}
			retain = bucket == nil
			if !retain {
				_, exists := bucket.keys[key]
				retain = !exists
			}
			if retain {
				if tm == nil {
					tm = s.ensureTable(dml.PhysicalTableID)
				}
				bucket = s.recordKey(tm, bucket, bid, key)
			}
		}

		if keep == nil && !retain {
			keep = make([]bool, seen, dml.Len())
			for i := range seen {
				keep[i] = true
			}
		}
		if keep != nil {
			keep = append(keep, retain)
		}
		seen++
		if retain {
			kept++
			physicalRows++
			if row.RowType == common.RowTypeUpdate {
				physicalRows++
			}
		}
	}

	dropped := int64(seen - kept)
	if keep == nil {
		return dml, dropped
	}
	if kept == 0 {
		return nil, dropped
	}
	return rebuildDML(dml, keep, physicalRows), dropped
}

func (s *mutationStore) recordKey(tm *tableMutations, bucket *mutationBucket, bid uint64, key mutationKey) *mutationBucket {
	if bucket == nil {
		if tm.buckets == nil {
			tm.buckets = make(map[uint64]*mutationBucket)
		}
		bucket = &mutationBucket{
			keys:        make(map[mutationKey]struct{}),
			minCommitTs: key.commitTs,
			maxCommitTs: key.commitTs,
		}
		tm.buckets[bid] = bucket
		s.bytes += mutationBucketOverheadBytes
	}
	bucket.keys[key] = struct{}{}
	bucket.minCommitTs = min(bucket.minCommitTs, key.commitTs)
	bucket.maxCommitTs = max(bucket.maxCommitTs, key.commitTs)
	bucket.peakLen = max(bucket.peakLen, len(bucket.keys))
	tm.count++
	s.count++
	s.bytes += mutationEntryOverheadBytes
	if tm.minCommitTs == 0 || key.commitTs < tm.minCommitTs {
		tm.minCommitTs = key.commitTs
	}
	return bucket
}
