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
	"testing"
	"testing/synctest"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/downstreamadapter/sink/mock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/integrity"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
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
	chk := codecCommon.NewPooledRowsChunk(info.GetFieldSlice(), 1)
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
	chk := codecCommon.NewPooledRowsChunk(info.GetFieldSlice(), 2)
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
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		written = append(written, dml.CommitTs)
		if len(written) == 3 {
			filtered = dml
		}
		dml.PostFlush()
	}).Times(3)
	gomock.InOrder(
		target.EXPECT().AddCheckpointTs(uint64(100)).Times(1),
		target.EXPECT().AddCheckpointTs(uint64(200)).Times(1),
	)

	w := NewWithSink(target, config.ProtocolSimple)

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
	upd1 := newUpdateDML(t1Info, 300, []int64{2, 20}, []int64{2, 21})
	t2Ins := newInsertDML(t2Info, 300, 1, 100)
	t1Second := newInsertDML(t1Info, 300, 3, 30)

	var events []string
	ins1.AddPostFlushFunc(func() { events = append(events, "t1-1:flush") })
	upd1.AddPostFlushFunc(func() { events = append(events, "t1-u2:flush") })
	t1Second.AddPostFlushFunc(func() { events = append(events, "t1-3:flush") })

	ctrl := gomock.NewController(t)
	target := mock.NewMockSink(ctrl)
	flushedByTable := make(map[int64]*event.DMLEvent)
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		flushedByTable[dml.PhysicalTableID] = dml
		dml.PostFlush()
	}).Times(2)
	target.EXPECT().AddCheckpointTs(uint64(300)).Times(1)

	w := NewWithSink(target, config.ProtocolSimple)
	w.Advance(300, 0)

	// Consecutive rows of the same table, partition, and CommitTs merge while separate tables stay isolated.
	w.AddDML(ins1, 0)
	w.AddDML(upd1, 0)
	require.Zero(t, upd1.Rows.NumCols())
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

	w := NewWithSink(target, config.ProtocolSimple)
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

func TestWriterAsyncBarriers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		partitioned := newTestTableInfo(100, "t1", "id", "v")
		p1 := newUpdateDML(partitioned, 100, []int64{1, 10}, []int64{1, 20})
		p1.PhysicalTableID = 201
		p2 := newInsertDML(partitioned, 100, 2, 10)
		p2.PhysicalTableID = 202
		other := newInsertDML(newTestTableInfo(2, "t2", "id", "v"), 100, 1, 10)

		// Model a filtered REMOVE PARTITIONING. Keep even the schema version
		// identical so only the logical table ID distinguishes the two writes.
		replacement := newTestTableInfo(300, "t1", "id", "v")
		update := newUpdateDML(replacement, 200, []int64{1, 20}, []int64{1, 30})
		altered := newTestTableInfo(300, "t1", "id", "v", "c")
		insert := newInsertDML(altered, 300, 3, 30, 40)
		ddl := &event.DDLEvent{
			FinishedTs: 350,
			Type:       byte(model.ActionAddColumn),
			SchemaName: altered.GetSchemaName(),
			TableName:  altered.GetTableName(),
			Query:      "alter table test.t1 add column d int",
			TableInfo:  newTestTableInfo(300, "t1", "id", "v", "c", "d"),
		}

		target := mock.NewMockSink(gomock.NewController(t))
		var submitted []*event.DMLEvent
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			submitted = append(submitted, dml)
		}).Times(5)
		var ddlStarted bool
		gomock.InOrder(
			target.EXPECT().FlushDMLBeforeBlock(ddl).Do(func(event.BlockEvent) {
				ddlStarted = true
			}).Return(nil),
			target.EXPECT().WriteBlockEvent(ddl).Return(nil),
		)

		w := NewWithSink(target, config.ProtocolSimple)
		w.AddDML(p1, 0)
		w.AddDML(p2, 1)
		w.AddDML(other, 0)
		w.AddDML(update, 0)
		done := make(chan error, 1)
		go func() { done <- w.Flush(t.Context()) }()
		synctest.Wait()

		// Both partitions and t2 can be in flight. The replacement must
		// wait for both old partitions, even within a single Flush.
		require.Equal(t, []*event.DMLEvent{p1, p2, other}, submitted)
		p1.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 3)
		require.Empty(t, done)
		p2.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 4)
		require.Same(t, update, submitted[3])
		require.NoError(t, <-done)

		// A schema change with the same ID still waits only for t1.
		w.AddDML(insert, 0)
		go func() { done <- w.Flush(t.Context()) }()
		synctest.Wait()
		require.Len(t, submitted, 4)
		require.Empty(t, done)
		update.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 5)
		require.NoError(t, <-done)
		require.Same(t, insert, submitted[4])

		// A real DDL must drain both tables before touching the sink.
		go func() { done <- w.WriteDDL(t.Context(), ddl) }()
		synctest.Wait()
		require.False(t, ddlStarted)
		insert.PostFlush()
		synctest.Wait()
		require.False(t, ddlStarted)
		other.PostFlush()
		require.NoError(t, <-done)
		require.True(t, ddlStarted)
		require.Empty(t, w.inFlightTables)
		require.Empty(t, w.inFlightPhysicalTables)
	})
}

func TestWriterSimplePartitionConflicts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		info := newTestTableInfo(100, "t", "id", "v")
		first := newInsertDML(info, 100, 1, 10)
		update := newUpdateDML(info, 110, []int64{1, 10}, []int64{3, 20})
		first.PhysicalTableID, update.PhysicalTableID = 201, 201
		independent := newInsertDML(info, 120, 2, 10)
		conflict := newInsertDML(info, 130, 1, 30)
		independent.PhysicalTableID, conflict.PhysicalTableID = 202, 202

		target := mock.NewMockSink(gomock.NewController(t))
		var submitted []*event.DMLEvent
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			submitted = append(submitted, dml)
		}).Times(4)

		w := NewWithSink(target, config.ProtocolSimple)
		w.AddDML(first, 0)
		w.AddDML(update, 0)
		w.AddDML(independent, 1)
		w.AddDML(conflict, 1)
		done := make(chan error, 1)
		go func() { done <- w.Flush(t.Context()) }()
		synctest.Wait()
		require.Equal(t, []*event.DMLEvent{first, update, independent}, submitted)

		// The update's before image still owns key 1 after the insert finishes.
		first.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 3)
		require.Empty(t, done)
		update.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 4)
		require.Same(t, conflict, submitted[3])
		require.NoError(t, <-done)
		independent.PostFlush()
		conflict.PostFlush()
		require.Empty(t, w.inFlightTables)
		require.Empty(t, w.inFlightPhysicalTables)
	})
}

func TestWriterFilteredRename(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// RENAME TABLE a TO b can leave both the ID and UpdateTS unchanged.
		a := newTestTableInfo(1, "a", "id")
		b := newTestTableInfo(1, "b", "id")
		first := newInsertDML(a, 100, 1)
		second := newInsertDML(a, 110, 2)
		renamed := newInsertDML(b, 200, 3)
		// A different table ID can take over the name with different casing.
		next := newTestTableInfo(2, "B", "id")
		next.TableName.Schema = "TEST"
		replacement := newInsertDML(next, 300, 3)
		caseOnly := newInsertDML(newTestTableInfo(2, "b", "id"), 400, 4)

		target := mock.NewMockSink(gomock.NewController(t))
		var submitted []*event.DMLEvent
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			submitted = append(submitted, dml)
		}).Times(5)

		w := NewWithSink(target, config.ProtocolSimple)
		w.AddDML(first, 0)
		w.AddDML(second, 0)
		w.AddDML(renamed, 0)
		w.AddDML(replacement, 0)
		w.AddDML(caseOnly, 0)
		done := make(chan error, 1)
		go func() { done <- w.Flush(t.Context()) }()
		synctest.Wait()
		require.Equal(t, []*event.DMLEvent{first, second}, submitted)

		// The sink must never have writes for both names in the same batch.
		second.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 2)
		require.Empty(t, done)
		first.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 3)
		require.Same(t, renamed, submitted[2])
		require.Empty(t, done)
		renamed.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 4)
		require.Same(t, replacement, submitted[3])
		require.Equal(t, "TEST", replacement.TableInfo.GetSchemaName())
		require.Equal(t, "B", replacement.TableInfo.GetTableName())
		require.Empty(t, done)

		// Even a case-only rename on the same ID must start a new batch.
		replacement.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 5)
		require.Same(t, caseOnly, submitted[4])
		require.NoError(t, <-done)
		caseOnly.PostFlush()
		require.Empty(t, w.inFlightTables)
		require.Empty(t, w.inFlightPhysicalTables)
	})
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

	w := NewWithSink(target, config.ProtocolSimple)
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
