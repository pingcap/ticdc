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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/cmd/consumer/ddl"
	"github.com/pingcap/ticdc/downstreamadapter/sink/mock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/integrity"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func newTestTableInfo(id int64, name string, colNames ...string) *common.TableInfo {
	cols := make([]*model.ColumnInfo, 0, len(colNames))
	for i, colName := range colNames {
		ft := types.NewFieldType(mysql.TypeLong)
		if i == 0 {
			ft.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
		}
		cols = append(cols, &model.ColumnInfo{
			ID:        int64(i + 1),
			Name:      ast.NewCIStr(colName),
			Offset:    i,
			FieldType: *ft,
			State:     model.StatePublic,
			Version:   model.CurrLatestColumnInfoVersion,
		})
	}
	return common.WrapTableInfo("test", &model.TableInfo{
		ID:         id,
		Name:       ast.NewCIStr(name),
		Charset:    "utf8mb4",
		Collate:    "utf8mb4_bin",
		PKIsHandle: true,
		Columns:    cols,
		State:      model.StatePublic,
	})
}

func newInsertDML(info *common.TableInfo, commitTs uint64, vals ...int64) *event.DMLEvent {
	chk := chunk.NewChunkWithCapacity(info.GetFieldSlice(), 1)
	for i, val := range vals {
		chk.AppendInt64(i, val)
	}
	dml := event.NewDMLEvent(common.DispatcherID{}, info.TableName.TableID, commitTs-10, commitTs, info)
	if commitTs < 10 {
		dml.StartTs = commitTs
	}
	dml.Rows = chk
	dml.RowTypes = []common.RowType{common.RowTypeInsert}
	dml.Length = 1
	return dml
}

func newUpdateDML(info *common.TableInfo, commitTs uint64, preVals, vals []int64) *event.DMLEvent {
	chk := chunk.NewChunkWithCapacity(info.GetFieldSlice(), 2)
	for i, val := range preVals {
		chk.AppendInt64(i, val)
	}
	for i, val := range vals {
		chk.AppendInt64(i, val)
	}
	dml := event.NewDMLEvent(common.DispatcherID{}, info.TableName.TableID, commitTs-10, commitTs, info)
	dml.Rows = chk
	dml.RowTypes = []common.RowType{common.RowTypeUpdate, common.RowTypeUpdate}
	dml.Length = 1
	return dml
}

func newTestAlterDDL(info *common.TableInfo, finishedTs uint64, query string) *event.DDLEvent {
	return &event.DDLEvent{
		FinishedTs: finishedTs,
		Type:       byte(model.ActionAddColumn),
		SchemaName: info.GetSchemaName(),
		TableName:  info.GetTableName(),
		Query:      query,
		TableInfo:  info,
	}
}

func TestWriterAdvanceCheckpointNotifiesTarget(t *testing.T) {
	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	gomock.InOrder(
		target.EXPECT().AddCheckpointTs(uint64(100)).Times(1),
		target.EXPECT().AddCheckpointTs(uint64(149)).Times(1),
	)

	w := &Writer{
		target:         target,
		tableMutations: make(map[int64]*tableMutations),
	}

	w.Advance(100, 0)
	w.advanceCheckpoint()
	// Calling again without progress must not re-emit the same checkpoint.
	w.advanceCheckpoint()

	w.Advance(200, 150)
	w.advanceCheckpoint()

	require.Equal(t, uint64(149), w.Checkpoint())
}

func TestWriterReplayDedupAcrossCheckpointAndOutOfOrder(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	dml200 := newInsertDML(tInfo, 200, 1, 10)
	dml200Replay := newInsertDML(tInfo, 200, 1, 10)
	dml150 := newInsertDML(tInfo, 150, 2, 20)
	dml100Replay := newInsertDML(tInfo, 100, 3, 30)

	var replayed200Flushed, replayed100Flushed bool
	dml200Replay.AddPostFlushFunc(func() { replayed200Flushed = true })
	dml100Replay.AddPostFlushFunc(func() { replayed100Flushed = true })

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var written []uint64
	gomock.InOrder(
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			written = append(written, dml.CommitTs)
			dml.PostFlush()
		}).Times(1),
		target.EXPECT().AddCheckpointTs(uint64(100)).Times(1),
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			written = append(written, dml.CommitTs)
			dml.PostFlush()
		}).Times(1),
		target.EXPECT().AddCheckpointTs(uint64(200)).Times(1),
	)

	w := &Writer{
		target:         target,
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
	}

	w.Advance(100, 0)
	w.AddDML(dml200)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(100), w.Checkpoint())

	// An earlier commit above checkpoint (> 100, < 200) must still be written.
	w.AddDML(dml150)
	require.NoError(t, w.Flush(t.Context()))

	// Same-handle replay in (checkpoint, ...] is dropped by mutations; <= checkpoint is dropped directly.
	w.AddDML(dml200Replay)
	w.AddDML(dml100Replay)
	require.NoError(t, w.Flush(t.Context()))
	require.True(t, replayed200Flushed)
	require.True(t, replayed100Flushed)
	require.Equal(t, []uint64{200, 150}, written)

	w.Advance(200, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(200), w.Checkpoint())
	require.Empty(t, w.tableMutations)
}

func TestWriterFlushOrdersDMLBeforeDDLAndRetainsDDLWrites(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	dml100 := newInsertDML(tInfo, 100, 1, 10)
	tAfterInfo := newTestTableInfo(1, "t", "id", "v", "c")
	ddlEvent := newTestAlterDDL(tAfterInfo, 150, "alter table test.t add column c int")

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	gomock.InOrder(
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			dml.PostFlush()
		}).Times(1),
		target.EXPECT().FlushDMLBeforeBlock(ddlEvent).Return(nil).Times(1),
		target.EXPECT().WriteBlockEvent(ddlEvent).Return(nil).Times(1),
		target.EXPECT().AddCheckpointTs(uint64(200)).Times(1),
	)

	w := &Writer{
		target:         target,
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
	}

	w.AddDML(dml100)
	require.NoError(t, w.WriteDDL(t.Context(), ddlEvent))

	w.Advance(200, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(200), w.Checkpoint())
	_, ok := w.ddlWrites[ddl.KeyOf(ddlEvent)]
	require.True(t, ok)

	// Historical DDL replay after checkpoint advancement is still deduplicated.
	require.NoError(t, w.WriteDDL(t.Context(), ddlEvent))
}

func TestWriterFilterRowsPartialMultiRowWithUpdate(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	ins1Seen := newInsertDML(tInfo, 200, 1, 10)
	ins1Dup := newInsertDML(tInfo, 200, 1, 10)
	upd2 := newUpdateDML(tInfo, 200, []int64{2, 20}, []int64{2, 21})
	ins3 := newInsertDML(tInfo, 200, 3, 30)

	batch := event.NewDMLEvent(ins1Dup.DispatcherID, ins1Dup.PhysicalTableID, 190, 200, ins1Dup.TableInfo)
	batch.Rows = chunk.NewChunkWithCapacity(ins1Dup.TableInfo.GetFieldSlice(), 4)
	batch.Rows.Append(ins1Dup.Rows, 0, 1)
	batch.Rows.Append(upd2.Rows, 0, 2)
	batch.Rows.Append(ins3.Rows, 0, 1)
	batch.RowTypes = []common.RowType{
		common.RowTypeInsert,
		common.RowTypeUpdate, common.RowTypeUpdate,
		common.RowTypeInsert,
	}
	batch.RowKeys = [][]byte{[]byte("k1"), []byte("k2-pre"), []byte("k2-post"), []byte("k3")}
	batch.Checksum = []*integrity.Checksum{{Current: 1}, {Previous: 2, Current: 22}, {Current: 3}}
	batch.Length = 3

	var batchFlushed bool
	batch.AddPostFlushFunc(func() { batchFlushed = true })

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var filtered *event.DMLEvent
	gomock.InOrder(
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			dml.PostFlush()
		}).Times(1),
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			filtered = dml
			dml.PostFlush()
		}).Times(1),
	)

	w := &Writer{
		target:         target,
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
	}

	w.AddDML(ins1Seen)
	require.NoError(t, w.Flush(t.Context()))

	w.AddDML(batch)
	require.NoError(t, w.Flush(t.Context()))

	require.True(t, batchFlushed)
	require.NotNil(t, filtered)
	require.NotSame(t, batch, filtered)
	require.Equal(t, int32(2), filtered.Len())
	require.Equal(t, []common.RowType{common.RowTypeUpdate, common.RowTypeUpdate, common.RowTypeInsert}, filtered.RowTypes)
	require.Equal(t, [][]byte{[]byte("k2-pre"), []byte("k2-post"), []byte("k3")}, filtered.RowKeys)
	require.Equal(t, []*integrity.Checksum{{Previous: 2, Current: 22}, {Current: 3}}, filtered.Checksum)

	row0, ok := filtered.GetNextRow()
	require.True(t, ok)
	require.Equal(t, common.RowTypeUpdate, row0.RowType)
	require.Equal(t, int64(2), row0.PreRow.GetInt64(0))
	require.Equal(t, int64(20), row0.PreRow.GetInt64(1))
	require.Equal(t, int64(2), row0.Row.GetInt64(0))
	require.Equal(t, int64(21), row0.Row.GetInt64(1))

	row1, ok := filtered.GetNextRow()
	require.True(t, ok)
	require.Equal(t, common.RowTypeInsert, row1.RowType)
	require.Equal(t, int64(3), row1.Row.GetInt64(0))
	require.Equal(t, int64(30), row1.Row.GetInt64(1))

	_, ok = filtered.GetNextRow()
	require.False(t, ok)
}

func TestWriterAddDMLMergesSameTableCommitTsAndSetsDispatcherID(t *testing.T) {
	t1Info := newTestTableInfo(1, "t1", "id", "v")
	t2Info := newTestTableInfo(2, "t2", "id", "v")

	ins1 := newInsertDML(t1Info, 300, 1, 10)
	ins1.RowKeys = [][]byte{[]byte("t1-k1")}
	ins1.Checksum = []*integrity.Checksum{{Current: 11}}
	ins1.ApproximateSize = 16

	upd1 := newUpdateDML(t1Info, 300, []int64{2, 20}, []int64{2, 21})
	upd1.RowKeys = [][]byte{[]byte("t1-u2-pre"), []byte("t1-u2-post")}
	upd1.Checksum = []*integrity.Checksum{{Previous: 20, Current: 21}}
	upd1.ApproximateSize = 32

	t2Ins := newInsertDML(t2Info, 300, 1, 100)
	t2Ins.RowKeys = [][]byte{[]byte("t2-k1")}
	t2Ins.ApproximateSize = 20

	t1Second := newInsertDML(t1Info, 300, 3, 30)
	t1Second.RowKeys = [][]byte{[]byte("t1-k3")}
	t1Second.Checksum = []*integrity.Checksum{{Current: 33}}
	t1Second.ApproximateSize = 18

	t2Second := newInsertDML(t2Info, 300, 2, 200)
	t2Second.RowKeys = nil
	t2Second.ApproximateSize = 22

	var events []string
	ins1.AddPostEnqueueFunc(func() { events = append(events, "t1-1:enq") })
	ins1.AddPostFlushFunc(func() { events = append(events, "t1-1:flush") })
	upd1.AddPostEnqueueFunc(func() { events = append(events, "t1-u2:enq") })
	upd1.AddPostFlushFunc(func() { events = append(events, "t1-u2:flush") })
	t1Second.AddPostEnqueueFunc(func() { events = append(events, "t1-3:enq") })
	t1Second.AddPostFlushFunc(func() { events = append(events, "t1-3:flush") })

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	flushedByTable := make(map[int64]*event.DMLEvent)
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		flushedByTable[dml.PhysicalTableID] = dml
		dml.PostEnqueue()
		dml.PostFlush()
	}).Times(2)
	target.EXPECT().AddCheckpointTs(uint64(300)).Times(1)

	w := &Writer{
		target:         target,
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
	}
	w.Advance(300, 0)

	// Interleave t1 and t2 events at the same CommitTs=300.
	w.AddDML(ins1)
	w.AddDML(t2Ins)
	w.AddDML(upd1)
	w.AddDML(t2Second)
	w.AddDML(t1Second)

	require.Len(t, w.pendingDML, 2)
	require.NoError(t, w.Flush(t.Context()))
	require.Len(t, flushedByTable, 2)

	t1Merged := flushedByTable[ins1.PhysicalTableID]
	require.NotNil(t, t1Merged)
	require.Equal(t, int32(3), t1Merged.Len())
	require.Equal(t, 4, t1Merged.Rows.NumRows())
	require.Equal(t, []common.RowType{
		common.RowTypeInsert,
		common.RowTypeUpdate, common.RowTypeUpdate,
		common.RowTypeInsert,
	}, t1Merged.RowTypes)
	require.Equal(t, [][]byte{
		[]byte("t1-k1"), []byte("t1-u2-pre"), []byte("t1-u2-post"), []byte("t1-k3"),
	}, t1Merged.RowKeys)
	require.Equal(t, []*integrity.Checksum{
		{Current: 11}, {Previous: 20, Current: 21}, {Current: 33},
	}, t1Merged.Checksum)
	require.Equal(t, int64(16+32+18), t1Merged.ApproximateSize)
	require.Equal(t, common.DispatcherID{Low: uint64(ins1.PhysicalTableID)}, t1Merged.DispatcherID)
	require.Equal(t, []string{
		"t1-1:enq", "t1-u2:enq", "t1-3:enq",
		"t1-1:flush", "t1-u2:flush", "t1-3:flush",
	}, events)

	t2Merged := flushedByTable[t2Ins.PhysicalTableID]
	require.NotNil(t, t2Merged)
	require.Equal(t, int32(2), t2Merged.Len())
	require.Equal(t, [][]byte{[]byte("t2-k1"), nil}, t2Merged.RowKeys)
	require.Equal(t, int64(42), t2Merged.ApproximateSize)
	require.Equal(t, common.DispatcherID{Low: uint64(t2Ins.PhysicalTableID)}, t2Merged.DispatcherID)
	require.NotEqual(t, t1Merged.DispatcherID, t2Merged.DispatcherID)
}

func TestWriterAddDMLMergeBoundaries(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	tV2Info := newTestTableInfo(1, "t", "id", "v", "extra")
	row0A := newInsertDML(tInfo, 0, 1, 10)
	row0B := newInsertDML(tInfo, 0, 2, 20)

	w := &Writer{
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
	}

	// Zero CommitTs rows must never merge.
	w.AddDML(row0A)
	w.AddDML(row0B)
	require.Len(t, w.pendingDML, 2)
	w.pendingDML = nil

	// Different CommitTs or older CommitTs arriving after newer CommitTs must not merge across it.
	ts100A := newInsertDML(tInfo, 100, 3, 30)
	ts200 := newInsertDML(tInfo, 200, 4, 40)
	ts100B := newInsertDML(tInfo, 100, 5, 50)
	w.AddDML(ts100A)
	w.AddDML(ts200)
	w.AddDML(ts100B)
	require.Len(t, w.pendingDML, 3)
	w.pendingDML = nil

	// Schema mismatch at the same CommitTs must not merge.
	oldSchema := newInsertDML(tInfo, 300, 6, 60)
	newSchema := newInsertDML(tV2Info, 300, 7, 70, 1)
	w.AddDML(oldSchema)
	w.AddDML(newSchema)
	require.Len(t, w.pendingDML, 2)
	w.pendingDML = nil

	// A merged CommitTs event exceeding 1024 rows is preserved as one pending event.
	const mergedRows = 1029
	base := newInsertDML(tV2Info, 400, 8, 80, 1)
	for range mergedRows {
		dml := event.NewDMLEvent(common.DispatcherID{}, base.PhysicalTableID, base.StartTs, 400, base.TableInfo)
		dml.Rows = chunk.NewChunkWithCapacity(base.TableInfo.GetFieldSlice(), 1)
		dml.Rows.Append(base.Rows, 0, 1)
		dml.RowTypes = slices.Clone(base.RowTypes)
		dml.Length = 1
		w.AddDML(dml)
	}
	require.Len(t, w.pendingDML, 1)
	require.Equal(t, int32(mergedRows), w.pendingDML[0].Len())
	w.pendingDML = nil

	// Merging into an event whose Rows is nil must preserve src.Rows.
	dstNilRows := event.NewDMLEvent(common.DispatcherID{}, base.PhysicalTableID, base.StartTs, 500, base.TableInfo)
	srcWithRows := event.NewDMLEvent(common.DispatcherID{}, base.PhysicalTableID, base.StartTs, 500, base.TableInfo)
	srcWithRows.Rows = chunk.NewChunkWithCapacity(base.TableInfo.GetFieldSlice(), 1)
	srcWithRows.Rows.Append(base.Rows, 0, 1)
	srcWithRows.RowTypes = slices.Clone(base.RowTypes)
	srcWithRows.Length = 1
	w.AddDML(dstNilRows)
	w.AddDML(srcWithRows)
	require.Len(t, w.pendingDML, 1)
	require.Equal(t, int32(1), w.pendingDML[0].Len())
	require.NotNil(t, w.pendingDML[0].Rows)
	require.Equal(t, 1, w.pendingDML[0].Rows.NumRows())
}

func TestWriterAsyncCheckpointTracksMinInFlightAndSignalsDone(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	dml100 := newInsertDML(tInfo, 100, 1, 10)
	dml200 := newInsertDML(tInfo, 200, 2, 20)

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var submitted []*event.DMLEvent
	gomock.InOrder(
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			submitted = append(submitted, dml)
		}).Times(2),
		target.EXPECT().AddCheckpointTs(uint64(99)).Times(1),
		target.EXPECT().AddCheckpointTs(uint64(250)).Times(1),
	)

	w := &Writer{
		target:         target,
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
	}
	doneCh := w.Done()

	w.Advance(250, 0)
	w.AddDML(dml100)
	w.AddDML(dml200)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(99), w.Checkpoint())
	inFlightEvents, _ := w.InFlight()
	require.Equal(t, 2, inFlightEvents)
	written, _ := w.Stats()
	require.Zero(t, written)

	// Out-of-order completion of dml200 must keep checkpoint capped at 99 until dml100 finishes.
	submitted[1].PostFlush()
	<-doneCh
	w.SyncCheckpoint()
	require.Equal(t, uint64(99), w.Checkpoint())
	count, _ := w.MutationStats()
	require.Equal(t, 2, count)

	submitted[0].PostFlush()
	<-doneCh
	w.SyncCheckpoint()
	require.Equal(t, uint64(250), w.Checkpoint())
	require.Empty(t, w.tableMutations)
	inFlightEvents, inFlightBytes := w.InFlight()
	require.Zero(t, inFlightEvents)
	require.Zero(t, inFlightBytes)
	written, _ = w.Stats()
	require.Equal(t, int64(2), written)
}

func TestWriterAsyncWriteDDLWaitsForInFlightDML(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	dml100 := newInsertDML(tInfo, 100, 1, 10)
	tAfterInfo := newTestTableInfo(1, "t", "id", "v", "c")
	ddlEvent := newTestAlterDDL(tAfterInfo, 150, "alter table test.t add column c int")

	var (
		dmlFlushed            atomic.Bool
		flushObservedAfterDML atomic.Bool
		writeObservedAfterDML atomic.Bool
	)
	dml100.AddPostFlushFunc(func() { dmlFlushed.Store(true) })

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var submitted atomic.Pointer[event.DMLEvent]
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		submitted.Store(dml)
	}).Times(1)
	gomock.InOrder(
		target.EXPECT().FlushDMLBeforeBlock(ddlEvent).DoAndReturn(func(*event.DDLEvent) error {
			flushObservedAfterDML.Store(dmlFlushed.Load())
			return nil
		}).Times(1),
		target.EXPECT().WriteBlockEvent(ddlEvent).DoAndReturn(func(*event.DDLEvent) error {
			writeObservedAfterDML.Store(dmlFlushed.Load())
			return nil
		}).Times(1),
	)

	waiting := make(chan struct{}, 1)
	w := &Writer{
		target:         target,
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
		onWait: func() {
			select {
			case waiting <- struct{}{}:
			default:
			}
		},
	}
	w.AddDML(dml100)
	require.NoError(t, w.Flush(t.Context()))
	require.NotNil(t, submitted.Load())

	ddlDone := make(chan error, 1)
	go func() {
		ddlDone <- w.WriteDDL(t.Context(), ddlEvent)
	}()

	select {
	case <-waiting:
	case err := <-ddlDone:
		t.Fatalf("expected WriteDDL to block on in-flight DML, got %v", err)
	}
	submitted.Load().PostFlush()
	require.NoError(t, <-ddlDone)
	require.True(t, flushObservedAfterDML.Load())
	require.True(t, writeObservedAfterDML.Load())
}

func TestWriterAsyncSameTableSchemaBarrier(t *testing.T) {
	t1V1Info := newTestTableInfo(1, "t1", "id", "v")
	t2Info := newTestTableInfo(2, "t2", "id", "v")
	t1V2Info := newTestTableInfo(1, "t1", "id", "v", "c")
	t1V1 := newInsertDML(t1V1Info, 100, 1, 10)
	t2A := newInsertDML(t2Info, 100, 1, 10)
	t1V2 := newInsertDML(t1V2Info, 200, 2, 20, 30)

	var (
		t1V1Flushed          atomic.Bool
		t2AFlushed           atomic.Bool
		t1V2SawOldFlushed    atomic.Bool
		t1V2SawT2StillActive atomic.Bool
	)
	t1V1.AddPostFlushFunc(func() { t1V1Flushed.Store(true) })
	t2A.AddPostFlushFunc(func() { t2AFlushed.Store(true) })

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var (
		mu        sync.Mutex
		submitted []*event.DMLEvent
	)
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		mu.Lock()
		submitted = append(submitted, dml)
		idx := len(submitted)
		mu.Unlock()
		if idx == 3 {
			// t1(v2) must wait for t1(v1), while t2 may remain in-flight concurrently.
			t1V2SawOldFlushed.Store(t1V1Flushed.Load())
			t1V2SawT2StillActive.Store(!t2AFlushed.Load())
		}
	}).Times(3)

	waiting := make(chan struct{}, 1)
	w := &Writer{
		target:         target,
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
		onWait: func() {
			select {
			case waiting <- struct{}{}:
			default:
			}
		},
	}
	w.AddDML(t1V1)
	w.AddDML(t2A)
	require.NoError(t, w.Flush(t.Context()))
	inFlightEvents, _ := w.InFlight()
	require.Equal(t, 2, inFlightEvents)

	w.AddDML(t1V2)
	flushDone := make(chan error, 1)
	go func() {
		flushDone <- w.Flush(t.Context())
	}()

	select {
	case <-waiting:
	case err := <-flushDone:
		t.Fatalf("expected t1 schema change to block on prior in-flight schema, got %v", err)
	}

	mu.Lock()
	firstT1 := submitted[0]
	firstT2 := submitted[1]
	mu.Unlock()

	firstT1.PostFlush()
	require.NoError(t, <-flushDone)
	require.True(t, t1V2SawOldFlushed.Load())
	require.True(t, t1V2SawT2StillActive.Load())

	mu.Lock()
	secondT1 := submitted[2]
	mu.Unlock()
	secondT1.PostFlush()
	firstT2.PostFlush()
	require.NoError(t, w.Drain(t.Context()))
}

func TestWriterAsyncBackpressureAndOversizedProgress(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	dml1 := newInsertDML(tInfo, 100, 1, 10)
	dml1.ApproximateSize = 150
	dml2 := newInsertDML(tInfo, 200, 2, 20)
	dml2.ApproximateSize = 50
	dml3 := newInsertDML(tInfo, 300, 3, 30)
	dml4 := newInsertDML(tInfo, 400, 4, 40)

	var (
		dml1Flushed      atomic.Bool
		dml3Flushed      atomic.Bool
		dml2SawDML1Flush atomic.Bool
		dml4SawDML3Flush atomic.Bool
	)
	dml1.AddPostFlushFunc(func() { dml1Flushed.Store(true) })
	dml3.AddPostFlushFunc(func() { dml3Flushed.Store(true) })

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var (
		mu        sync.Mutex
		submitted []*event.DMLEvent
	)
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		mu.Lock()
		submitted = append(submitted, dml)
		idx := len(submitted)
		mu.Unlock()
		if idx == 2 {
			dml2SawDML1Flush.Store(dml1Flushed.Load())
		}
		if idx == 4 {
			dml4SawDML3Flush.Store(dml3Flushed.Load())
		}
	}).Times(4)

	waiting := make(chan struct{}, 1)
	w := &Writer{
		target:           target,
		tableMutations:   make(map[int64]*tableMutations),
		ddlWrites:        make(map[ddl.Key]struct{}),
		maxInFlightBytes: 100,
		onWait: func() {
			select {
			case waiting <- struct{}{}:
			default:
			}
		},
	}

	// An oversized transaction must proceed when no events are in-flight.
	expectedBytes := dmlBytes(dml1)
	require.Greater(t, expectedBytes, w.maxInFlightBytes)
	w.AddDML(dml1)
	require.NoError(t, w.Flush(t.Context()))
	inFlightEvents, inFlightBytes := w.InFlight()
	require.Equal(t, 1, inFlightEvents)
	require.Equal(t, expectedBytes, inFlightBytes)

	// Subsequent events block until in-flight bytes drop within budget.
	w.AddDML(dml2)
	flushDone := make(chan error, 1)
	go func() {
		flushDone <- w.Flush(t.Context())
	}()

	select {
	case <-waiting:
	case err := <-flushDone:
		t.Fatalf("expected backpressure to block dml2, got %v", err)
	}

	mu.Lock()
	first := submitted[0]
	mu.Unlock()
	first.PostFlush()
	require.NoError(t, <-flushDone)
	require.True(t, dml2SawDML1Flush.Load())

	mu.Lock()
	second := submitted[1]
	mu.Unlock()
	second.PostFlush()
	require.NoError(t, w.Drain(t.Context()))

	// Incoming DML size is included so partial budget cannot overshoot maxInFlightBytes.
	dml3Bytes := dmlBytes(dml3)
	dml4Bytes := dmlBytes(dml4)
	w.maxInFlightBytes = dml3Bytes + dml4Bytes - 1
	w.AddDML(dml3)
	require.NoError(t, w.Flush(t.Context()))

	w.AddDML(dml4)
	flushDone = make(chan error, 1)
	go func() {
		flushDone <- w.Flush(t.Context())
	}()

	select {
	case <-waiting:
	case err := <-flushDone:
		t.Fatalf("expected combined in-flight budget check to block dml4, got %v", err)
	}

	mu.Lock()
	third := submitted[2]
	mu.Unlock()
	third.PostFlush()
	require.NoError(t, <-flushDone)
	require.True(t, dml4SawDML3Flush.Load())

	mu.Lock()
	fourth := submitted[3]
	mu.Unlock()
	fourth.PostFlush()
	require.NoError(t, w.Drain(t.Context()))
}

func TestWriterMinMutationTsPruningAndAccounting(t *testing.T) {
	tInfo := newTestTableInfo(1, "t_keyed", "id", "v")

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		dml.PostFlush()
	}).AnyTimes()
	target.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()

	w := NewWithSink(target)

	// Out-of-order commits (200, 150, 300) track minMutationTs == 150 and accurate bytes.
	w.AddDML(newInsertDML(tInfo, 200, 1, 10))
	w.AddDML(newInsertDML(tInfo, 150, 2, 20))
	w.AddDML(newInsertDML(tInfo, 300, 3, 30))
	require.NoError(t, w.Flush(t.Context()))

	count, bytes := w.MutationStats()
	require.Equal(t, 3, count)
	require.Equal(t, int64(3)*mutationEntryOverheadBytes+mutationBucketOverheadBytes, bytes)
	require.Equal(t, uint64(150), w.tableMutations[tInfo.TableName.TableID].minCommitTs)

	// Advancing checkpoint below minMutationTs skips pruning and preserves all entries.
	w.Advance(140, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(140), w.Checkpoint())
	count, _ = w.MutationStats()
	require.Equal(t, 3, count)
	require.Equal(t, uint64(150), w.tableMutations[tInfo.TableName.TableID].minCommitTs)

	// Partial prune past 150 & 200 advances minMutationTs to 300.
	w.Advance(220, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(220), w.Checkpoint())
	count, partialBytes := w.MutationStats()
	require.Equal(t, 1, count)
	require.Greater(t, partialBytes, int64(0))
	require.Less(t, partialBytes, bytes)
	require.Equal(t, uint64(300), w.tableMutations[tInfo.TableName.TableID].minCommitTs)

	// Full prune clears map, bytes, and table entry.
	w.Advance(300, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(300), w.Checkpoint())
	count, fullZeroBytes := w.MutationStats()
	require.Zero(t, count)
	require.Zero(t, fullZeroBytes)
	require.Empty(t, w.tableMutations)
}

func TestWriterPerTableMutationPruningAheadOfGlobalCheckpoint(t *testing.T) {
	t1 := newTestTableInfo(1, "t1", "id", "v")
	t2 := newTestTableInfo(2, "t2", "id", "v")

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var inflight []*event.DMLEvent
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		if dml.CommitTs == 250 {
			inflight = append(inflight, dml)
			return
		}
		dml.PostFlush()
	}).AnyTimes()
	target.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()

	w := NewWithSink(target)
	w.Advance(100, 0)

	w.AddDML(newInsertDML(t1, 150, 1, 10))
	w.AddDML(newInsertDML(t1, 200, 2, 20))
	w.AddDML(newInsertDML(t2, 120, 1, 10))
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(100), w.Checkpoint())
	count, _ := w.MutationStats()
	require.Equal(t, 3, count)

	// Per-table progress for t1 reclaims t1 keys without advancing global checkpoint past 100.
	w.AdvanceTable(1, 200, 0)
	w.SyncCheckpoint()
	require.Equal(t, uint64(100), w.Checkpoint())
	count, _ = w.MutationStats()
	require.Equal(t, 1, count)
	require.Nil(t, w.tableMutations[1].buckets)
	require.Zero(t, w.tableMutations[1].count)
	require.Equal(t, uint64(200), w.tableMutations[1].checkpoint)

	// Late replay below t1's per-table checkpoint is dropped directly without touching t2.
	w.AddDML(newInsertDML(t1, 180, 1, 10))
	require.NoError(t, w.Flush(t.Context()))
	_, dropped := w.Stats()
	require.Equal(t, int64(1), dropped)

	// An in-flight t1 write at 250 caps t1's per-table checkpoint at 249 until PostFlush completes.
	w.AddDML(newInsertDML(t1, 250, 3, 30))
	require.NoError(t, w.Flush(t.Context()))
	w.AdvanceTable(1, 300, 0)
	w.SyncCheckpoint()
	require.Equal(t, uint64(249), w.tableMutations[1].checkpoint)
	count, _ = w.MutationStats()
	require.Equal(t, 2, count)

	for _, dml := range inflight {
		dml.PostFlush()
	}
	w.SyncCheckpoint()
	require.Equal(t, uint64(300), w.tableMutations[1].checkpoint)
	count, _ = w.MutationStats()
	require.Equal(t, 1, count)
	require.Nil(t, w.tableMutations[1].buckets)
	require.Zero(t, w.tableMutations[1].count)
}

func TestWriterInFlightMinCommitTsCacheAndCompositeHandleDedup(t *testing.T) {
	idFT := types.NewFieldType(mysql.TypeLong)
	idFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	keyFT := types.NewFieldType(mysql.TypeVarchar)
	keyFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	compInfo := common.WrapTableInfo("test", &model.TableInfo{
		ID:             10,
		Name:           ast.NewCIStr("comp"),
		Charset:        "utf8mb4",
		Collate:        "utf8mb4_bin",
		PKIsHandle:     false,
		IsCommonHandle: true,
		UpdateTS:       100,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("k1"), Offset: 0, FieldType: *keyFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("k2"), Offset: 1, FieldType: *keyFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
		},
		Indices: []*model.IndexInfo{{
			ID:      1,
			Name:    ast.NewCIStr("PRIMARY"),
			Primary: true,
			Unique:  true,
			State:   model.StatePublic,
			Columns: []*model.IndexColumn{
				{Name: ast.NewCIStr("k1"), Offset: 0, Length: types.UnspecifiedLength},
				{Name: ast.NewCIStr("k2"), Offset: 1, Length: types.UnspecifiedLength},
			},
		}},
		State: model.StatePublic,
	})

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var inflight []*event.DMLEvent
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		inflight = append(inflight, dml)
	}).AnyTimes()
	target.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()

	w := NewWithSink(target)
	makeCompDML := func(commitTs uint64, k1, k2 string) *event.DMLEvent {
		chk := chunk.NewChunkWithCapacity(compInfo.GetFieldSlice(), 1)
		chk.AppendString(0, k1)
		chk.AppendString(1, k2)
		startTs := commitTs
		if commitTs > 10 {
			startTs = commitTs - 10
		}
		dml := event.NewDMLEvent(common.DispatcherID{}, compInfo.TableName.TableID, startTs, commitTs, compInfo)
		dml.Rows = chk
		dml.RowTypes = []common.RowType{common.RowTypeInsert}
		dml.Length = 1
		return dml
	}

	// Length-delimited composite handle distinguishes ("ab","c") from ("a","bc") while deduping exact replay.
	w.AddDML(makeCompDML(150, "ab", "c"))
	w.AddDML(makeCompDML(150, "a", "bc"))
	w.AddDML(makeCompDML(150, "ab", "c"))
	// CommitTs==0 item blocks global checkpoint while present, then non-zero mins track out-of-order completions.
	w.AddDML(makeCompDML(0, "z", "0"))
	w.AddDML(makeCompDML(120, "k", "1"))
	w.AddDML(makeCompDML(200, "k", "2"))
	require.NoError(t, w.Flush(t.Context()))
	require.Len(t, inflight, 4) // ("ab","c") deduped cleanly; commitTs=0 stays ungrouped

	w.Advance(300, 0)
	w.SyncCheckpoint()
	require.Zero(t, w.Checkpoint())

	// Finish commitTs=0 first: min remaining is 120 -> checkpoint advances to 119.
	inflight[1].PostFlush()
	w.SyncCheckpoint()
	require.Equal(t, uint64(119), w.Checkpoint())

	// Finish higher commitTs=200 next: cached min 120 stays 119.
	inflight[3].PostFlush()
	w.SyncCheckpoint()
	require.Equal(t, uint64(119), w.Checkpoint())

	// Finish min commitTs=120: min recalculates to 150 -> checkpoint advances to 149.
	inflight[2].PostFlush()
	w.SyncCheckpoint()
	require.Equal(t, uint64(149), w.Checkpoint())

	// Finish remaining 150 item: checkpoint advances to watermark 300.
	inflight[0].PostFlush()
	w.SyncCheckpoint()
	require.Equal(t, uint64(300), w.Checkpoint())
}

func TestWriterMutationBucketEvictionAndShrink(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var written int
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		written += int(dml.Len())
		dml.PostFlush()
	}).AnyTimes()
	target.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()

	w := NewWithSink(target)

	bucket0Ts := uint64(100)
	ts1 := uint64(1) << mutationBucketShift
	ts2 := ts1 + 10
	bucket2Ts := uint64(2) << mutationBucketShift

	for i := int64(1); i <= 2; i++ {
		w.AddDML(newInsertDML(tInfo, bucket0Ts, i, i))
		w.AddDML(newInsertDML(tInfo, bucket2Ts, 10000+i, i))
	}
	const evictedInBucket1 = 1000
	const keptInBucket1 = 124 // 1124 total >= mutationBucketShrinkMinPeak (1024), 124 <= 1124/4
	for i := int64(1); i <= evictedInBucket1; i++ {
		w.AddDML(newInsertDML(tInfo, ts1, 100+i, i))
	}
	for i := int64(1); i <= keptInBucket1; i++ {
		w.AddDML(newInsertDML(tInfo, ts2, 5000+i, i))
	}
	require.NoError(t, w.Flush(t.Context()))

	totalExpected := 4 + evictedInBucket1 + keptInBucket1
	require.Equal(t, totalExpected, written)
	count, bytes := w.MutationStats()
	require.Equal(t, totalExpected, count)
	require.Equal(t, int64(totalExpected)*mutationEntryOverheadBytes+3*mutationBucketOverheadBytes, bytes)

	tm := w.tableMutations[tInfo.TableName.TableID]
	require.Len(t, tm.buckets, 3)

	// Whole-bucket drop for bucket 0.
	w.Advance(bucket0Ts, 0)
	w.SyncCheckpoint()
	require.Len(t, tm.buckets, 2)
	count, bytes = w.MutationStats()
	require.Equal(t, totalExpected-2, count)
	require.Equal(t, int64(totalExpected-2)*mutationEntryOverheadBytes+2*mutationBucketOverheadBytes, bytes)
	require.Equal(t, ts1, tm.minCommitTs)

	// Boundary-bucket prune past ts1 removes 1000 keys and triggers shrink rehash on bucket 1.
	w.Advance(ts1, 0)
	w.SyncCheckpoint()
	require.Len(t, tm.buckets, 2)
	b1 := tm.buckets[ts1>>mutationBucketShift]
	require.NotNil(t, b1)
	require.Equal(t, keptInBucket1, len(b1.keys))
	require.Equal(t, keptInBucket1, b1.peakLen)
	require.Equal(t, ts2, b1.minCommitTs)
	require.Equal(t, ts2, b1.maxCommitTs)
	require.Equal(t, ts2, tm.minCommitTs)

	count, bytes = w.MutationStats()
	require.Equal(t, keptInBucket1+2, count)
	require.Equal(t, int64(keptInBucket1+2)*mutationEntryOverheadBytes+2*mutationBucketOverheadBytes, bytes)

	// Surviving key at ts2 is still deduplicated after shrink.
	w.AddDML(newInsertDML(tInfo, ts2, 5001, 1))
	require.NoError(t, w.Flush(t.Context()))
	_, dropped := w.Stats()
	require.Equal(t, int64(1), dropped)

	// Emptying bucket 1 boundary-by-boundary subtracts bucket overhead cleanly too.
	w.Advance(ts2, 0)
	w.SyncCheckpoint()
	require.Len(t, tm.buckets, 1)
	count, bytes = w.MutationStats()
	require.Equal(t, 2, count)
	require.Equal(t, 2*mutationEntryOverheadBytes+mutationBucketOverheadBytes, bytes)

	// Advancing past bucket 2 clears everything.
	w.Advance(bucket2Ts, 0)
	w.SyncCheckpoint()
	count, bytes = w.MutationStats()
	require.Zero(t, count)
	require.Zero(t, bytes)
	require.Empty(t, w.tableMutations)
}

func TestWriterMutationDedupDistinguishesRowTypes(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var writtenTypes []common.RowType
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		writtenTypes = append(writtenTypes, dml.RowTypes[0])
		dml.PostFlush()
	}).Times(3)
	target.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()

	w := NewWithSink(target)

	makeDel := func(commitTs uint64, id, v int64) *event.DMLEvent {
		chk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 1)
		chk.AppendInt64(0, id)
		chk.AppendInt64(1, v)
		dml := event.NewDMLEvent(common.DispatcherID{}, tInfo.TableName.TableID, commitTs-10, commitTs, tInfo)
		dml.Rows = chk
		dml.RowTypes = []common.RowType{common.RowTypeDelete}
		dml.Length = 1
		return dml
	}

	w.AddDML(newInsertDML(tInfo, 200, 1, 10))
	require.NoError(t, w.Flush(t.Context()))
	w.AddDML(newUpdateDML(tInfo, 200, []int64{1, 10}, []int64{1, 20}))
	require.NoError(t, w.Flush(t.Context()))
	w.AddDML(makeDel(200, 1, 20))
	require.NoError(t, w.Flush(t.Context()))

	require.Equal(t, []common.RowType{common.RowTypeInsert, common.RowTypeUpdate, common.RowTypeDelete}, writtenTypes)
	count, _ := w.MutationStats()
	require.Equal(t, 3, count)

	// Exact replays of each row type must be dropped.
	w.AddDML(newInsertDML(tInfo, 200, 1, 10))
	require.NoError(t, w.Flush(t.Context()))
	w.AddDML(newUpdateDML(tInfo, 200, []int64{1, 10}, []int64{1, 20}))
	require.NoError(t, w.Flush(t.Context()))
	w.AddDML(makeDel(200, 1, 20))
	require.NoError(t, w.Flush(t.Context()))
	_, dropped := w.Stats()
	require.Equal(t, int64(3), dropped)
}

func TestWriterAddDMLMergeCaps(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	w := &Writer{
		tableMutations: make(map[int64]*tableMutations),
		ddlWrites:      make(map[ddl.Key]struct{}),
	}

	// Row-count cap splits once pending event reaches maxMergedDMLRows.
	for i := range maxMergedDMLRows + 1 {
		w.AddDML(newInsertDML(tInfo, 100, int64(i+1), int64(i)))
	}
	require.Len(t, w.pendingDML, 2)
	require.Equal(t, int32(maxMergedDMLRows), w.pendingDML[0].Len())
	require.Equal(t, int32(1), w.pendingDML[1].Len())
	w.pendingDML = nil

	// Byte-size cap splits once ApproximateSize would exceed maxMergedDMLBytes.
	large1 := newInsertDML(tInfo, 200, 1, 10)
	large1.ApproximateSize = (maxMergedDMLBytes / 2) + 1024
	large2 := newInsertDML(tInfo, 200, 2, 20)
	large2.ApproximateSize = (maxMergedDMLBytes / 2) + 1024
	w.AddDML(large1)
	w.AddDML(large2)
	require.Len(t, w.pendingDML, 2)
	w.pendingDML = nil

	// Populated Rows chunk bytes must also enforce maxMergedDMLBytes when ApproximateSize is zero.
	idFT := types.NewFieldType(mysql.TypeLong)
	idFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	strFT := types.NewFieldType(mysql.TypeVarchar)
	strInfo := common.WrapTableInfo("test", &model.TableInfo{
		ID:         2,
		Name:       ast.NewCIStr("big_rows"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *idFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("payload"), Offset: 1, FieldType: *strFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
		},
	})
	bigPayload := make([]byte, (maxMergedDMLBytes/2)+4096)
	newBigRow := func(id int64, buf []byte) *event.DMLEvent {
		chk := chunk.NewChunkWithCapacity(strInfo.GetFieldSlice(), 1)
		chk.AppendInt64(0, id)
		chk.AppendBytes(1, buf)
		dml := event.NewDMLEvent(common.DispatcherID{}, 2, 290, 300, strInfo)
		dml.Rows = chk
		dml.RowTypes = []common.RowType{common.RowTypeInsert}
		dml.Length = 1
		return dml
	}
	w.AddDML(newBigRow(1, bigPayload))
	w.AddDML(newBigRow(2, bigPayload))
	require.Len(t, w.pendingDML, 2)
	w.pendingDML = nil

	// Standalone oversized row (> maxMergedDMLBytes) still queues cleanly without merging a second row.
	oversized := make([]byte, maxMergedDMLBytes+4096)
	w.AddDML(newBigRow(3, oversized))
	w.AddDML(newBigRow(4, []byte("small")))
	require.Len(t, w.pendingDML, 2)
}
