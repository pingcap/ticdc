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

func TestWriterReplayDedupAndPartialFilter(t *testing.T) {
	tInfo := newTestTableInfo(1, "t", "id", "v")
	dml200 := newInsertDML(tInfo, 200, 1, 10)
	dml150 := newInsertDML(tInfo, 150, 2, 20)
	dml100Replay := newInsertDML(tInfo, 100, 3, 30)

	// Multi-row batch containing duplicate id=1@200 plus new UPDATE id=2 and INSERT id=3.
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

	var batchFlushed, replayed100Flushed bool
	batch.AddPostFlushFunc(func() { batchFlushed = true })
	dml100Replay.AddPostFlushFunc(func() { replayed100Flushed = true })

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	var (
		written  []uint64
		filtered *event.DMLEvent
	)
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
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			written = append(written, dml.CommitTs)
			filtered = dml
			dml.PostFlush()
		}).Times(1),
		target.EXPECT().AddCheckpointTs(uint64(200)).Times(1),
	)

	w := NewWithSink(target)

	w.Advance(100, 0)
	w.AddDML(dml200, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(100), w.Checkpoint())

	// Earlier commit above checkpoint (> 100, < 200) must still be written.
	w.AddDML(dml150, 0)
	require.NoError(t, w.Flush(t.Context()))

	// Checkpoint-covered replay is dropped; active-window duplicate in multi-row batch is stripped.
	w.AddDML(dml100Replay, 0)
	w.AddDML(batch, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.True(t, replayed100Flushed)
	require.True(t, batchFlushed)
	require.Equal(t, []uint64{200, 150, 200}, written)

	require.NotNil(t, filtered)
	require.NotSame(t, batch, filtered)
	require.Equal(t, int32(2), filtered.Len())
	require.Equal(t, []common.RowType{common.RowTypeUpdate, common.RowTypeUpdate, common.RowTypeInsert}, filtered.RowTypes)
	require.Equal(t, [][]byte{[]byte("k2-pre"), []byte("k2-post"), []byte("k3")}, filtered.RowKeys)
	require.Equal(t, []*integrity.Checksum{{Previous: 2, Current: 22}, {Current: 3}}, filtered.Checksum)

	w.Advance(200, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(200), w.Checkpoint())
	require.Empty(t, w.mutations.tables)
}

func TestWriterAddDMLMerge(t *testing.T) {
	t1Info := newTestTableInfo(1, "t1", "id", "v")
	t1V2Info := newTestTableInfo(1, "t1", "id", "v", "extra")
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

	var events []string
	var upd1RowsReleased bool
	upd1.SetRowsReleaseFunc(func() { upd1RowsReleased = true })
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

	w := NewWithSink(target)
	w.Advance(300, 0)

	// Consecutive rows of the same table, partition, and CommitTs merge while separate tables stay isolated.
	w.AddDML(ins1, 0)
	w.AddDML(upd1, 0)
	require.True(t, upd1RowsReleased)
	require.Empty(t, events)
	w.AddDML(t1Second, 0)
	w.AddDML(t2Ins, 0)

	require.Len(t, w.pendingDML, 2)
	require.NoError(t, w.Flush(t.Context()))
	require.Len(t, flushedByTable, 2)

	t1Merged := flushedByTable[ins1.PhysicalTableID]
	require.Equal(t, int32(3), t1Merged.Len())
	require.Equal(t, 4, t1Merged.Rows.NumRows())
	require.Equal(t, common.DispatcherID{Low: uint64(ins1.PhysicalTableID)}, t1Merged.DispatcherID)
	require.Equal(t, []string{
		"t1-1:enq", "t1-u2:enq", "t1-3:enq",
		"t1-1:flush", "t1-u2:flush", "t1-3:flush",
	}, events)

	// Different CommitTs, partition, or schema mismatch must not merge.
	w.AddDML(newInsertDML(t1Info, 400, 4, 40), 0)
	w.AddDML(newInsertDML(t1Info, 400, 8, 80), 1)
	w.AddDML(newInsertDML(t1Info, 500, 5, 50), 1)
	w.AddDML(newInsertDML(t1Info, 400, 6, 60), 1)
	w.AddDML(newInsertDML(t1V2Info, 400, 7, 70, 1), 1)
	require.Len(t, w.pendingDML, 5)
}

func TestWriterAsyncCheckpointTracksMinInFlight(t *testing.T) {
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

	w := NewWithSink(target)
	doneCh := w.Done()

	w.Advance(250, 0)
	w.AddDML(dml100, 0)
	w.AddDML(dml200, 0)
	require.NoError(t, w.Flush(t.Context()))
	require.Equal(t, uint64(99), w.Checkpoint())
	inFlightEvents, _ := w.InFlight()
	require.Equal(t, 2, inFlightEvents)

	// Out-of-order completion of dml200 must keep checkpoint capped at 99 until dml100 finishes.
	submitted[1].PostFlush()
	<-doneCh
	w.SyncCheckpoint()
	require.Equal(t, uint64(99), w.Checkpoint())

	submitted[0].PostFlush()
	<-doneCh
	w.SyncCheckpoint()
	require.Equal(t, uint64(250), w.Checkpoint())
	require.Empty(t, w.mutations.tables)
	inFlightEvents, inFlightBytes := w.InFlight()
	require.Zero(t, inFlightEvents)
	require.Zero(t, inFlightBytes)
	written, _ := w.Stats()
	require.Equal(t, int64(2), written)
}

func TestWriterAsyncWriteDDLBarrierAndDedup(t *testing.T) {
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
	w := NewWithSink(target)
	w.onWait = func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}
	w.AddDML(dml100, 0)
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
	_, ok := w.ddlWrites[ddl.KeyOf(ddlEvent)]
	require.True(t, ok)

	// Replayed DDL is skipped.
	require.NoError(t, w.WriteDDL(t.Context(), ddlEvent))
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
	w := NewWithSink(target)
	w.onWait = func() {
		select {
		case waiting <- struct{}{}:
		default:
		}
	}
	w.AddDML(t1V1, 0)
	w.AddDML(t2A, 0)
	require.NoError(t, w.Flush(t.Context()))
	inFlightEvents, _ := w.InFlight()
	require.Equal(t, 2, inFlightEvents)

	w.AddDML(t1V2, 0)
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

func TestWriterPerTableMutationPruning(t *testing.T) {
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

	w.AddDML(newInsertDML(t1, 150, 1, 10), 0)
	w.AddDML(newInsertDML(t1, 200, 2, 20), 0)
	w.AddDML(newInsertDML(t2, 120, 1, 10), 0)
	require.NoError(t, w.Flush(t.Context()))
	count, _ := w.MutationStats()
	require.Equal(t, 3, count)

	// Per-partition progress for (t1, P0) reclaims its keys without advancing global checkpoint
	// past 100 or dropping an earlier row on (t1, P1).
	t1P0 := tablePartition{tableID: 1, partition: 0}
	w.AdvanceTable(1, 0, 200, 0)
	w.SyncCheckpoint()
	require.Equal(t, uint64(100), w.Checkpoint())
	count, _ = w.MutationStats()
	require.Equal(t, 1, count)
	require.Equal(t, uint64(200), w.mutations.tables[t1P0].checkpoint)

	// Valid row on (t1, P1) below P0's checkpoint is written, while late replay on (t1, P0) is dropped.
	w.AddDML(newInsertDML(t1, 180, 9, 90), 1)
	w.AddDML(newInsertDML(t1, 180, 1, 10), 0)
	require.NoError(t, w.Flush(t.Context()))
	_, dropped := w.Stats()
	require.Equal(t, int64(1), dropped)

	// In-flight write on (t1, P0) at 250 caps its checkpoint at 249 until PostFlush completes.
	w.AddDML(newInsertDML(t1, 250, 3, 30), 0)
	require.NoError(t, w.Flush(t.Context()))
	w.AdvanceTable(1, 0, 300, 0)
	w.SyncCheckpoint()
	require.Equal(t, uint64(249), w.mutations.tables[t1P0].checkpoint)

	for _, dml := range inflight {
		dml.PostFlush()
	}
	w.SyncCheckpoint()
	require.Equal(t, uint64(300), w.mutations.tables[t1P0].checkpoint)
	count, _ = w.MutationStats()
	require.Equal(t, 2, count)
	require.Zero(t, w.mutations.tables[t1P0].count)
}
