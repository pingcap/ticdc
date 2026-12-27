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

package conductor

import (
	"cmp"
	"context"
	"fmt"
	"net/url"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/cmd/consumer/decode"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/cmd/consumer/writer"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	sinkmock "github.com/pingcap/ticdc/downstreamadapter/sink/mock"
	"github.com/pingcap/ticdc/pkg/cloudstorage"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/simple"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

type stubReader int32

func (r stubReader) Read(context.Context) ([]*source.Payload, error) { return nil, nil }
func (r stubReader) Partitions() int32                               { return int32(r) }
func (r stubReader) Close()                                          {}

type routedReader struct {
	stubReader
	router *eventrouter.EventRouter
}

func (r routedReader) EventRouter() *eventrouter.EventRouter { return r.router }

type stubPauserReader struct {
	stubReader
	paused  [][]int32
	resumed [][]int32
}

func (r *stubPauserReader) Pause(ids []int32)  { r.paused = append(r.paused, ids) }
func (r *stubPauserReader) Resume(ids []int32) { r.resumed = append(r.resumed, ids) }

type stubAckerReader struct {
	stubReader
	ackFn func(context.Context, source.AckPosition) error
}

func (r *stubAckerReader) Ack(ctx context.Context, pos source.AckPosition) error {
	return r.ackFn(ctx, pos)
}

func newTestSchemaTableInfo(schema string, id int64, name string, updateTS uint64, colNames ...string) *common.TableInfo {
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
	return common.WrapTableInfo(schema, &model.TableInfo{
		ID:         id,
		Name:       ast.NewCIStr(name),
		Charset:    "utf8mb4",
		Collate:    "utf8mb4_bin",
		PKIsHandle: true,
		UpdateTS:   updateTS,
		Columns:    cols,
		State:      model.StatePublic,
	})
}

func newTestTableInfo(id int64, name string, updateTS uint64, colNames ...string) *common.TableInfo {
	return newTestSchemaTableInfo("test", id, name, updateTS, colNames...)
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

func newAlterTableDDL(schema, table string, tableID int64, ts uint64) *event.DDLEvent {
	return &event.DDLEvent{
		FinishedTs: ts,
		Type:       byte(model.ActionAddColumn),
		SchemaName: schema,
		TableName:  table,
		Query:      fmt.Sprintf("ALTER TABLE %s.%s ADD COLUMN c INT", schema, table),
		BlockedTables: &event.InfluencedTables{
			InfluenceType: event.InfluenceTypeNormal,
			TableIDs:      []int64{tableID},
		},
	}
}

func newCreateTableDDL(schema, table string, ts uint64) *event.DDLEvent {
	return &event.DDLEvent{
		FinishedTs: ts,
		Type:       byte(model.ActionCreateTable),
		SchemaName: schema,
		TableName:  table,
		Query:      fmt.Sprintf("CREATE TABLE %s.%s (id INT PRIMARY KEY, v INT)", schema, table),
	}
}

func newRecordingWriter(t *testing.T) (*writer.Writer, *eventRecorder) {
	t.Helper()
	rec := &eventRecorder{}
	ctrl := gomock.NewController(t)
	target := sinkmock.NewMockSink(ctrl)
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		rec.events = append(rec.events, fmt.Sprintf("%s:dml@%d#%d", dml.TableInfo.GetTableName(), dml.CommitTs, dml.Len()))
		dml.PostFlush()
	}).AnyTimes()
	target.EXPECT().FlushDMLBeforeBlock(gomock.Any()).Return(nil).AnyTimes()
	target.EXPECT().WriteBlockEvent(gomock.Any()).DoAndReturn(func(block event.BlockEvent) error {
		ddlEvent := block.(*event.DDLEvent)
		name := cmp.Or(ddlEvent.TableName, ddlEvent.SchemaName)
		rec.events = append(rec.events, fmt.Sprintf("%s:ddl@%d", name, ddlEvent.GetCommitTs()))
		block.PostFlush()
		return nil
	}).AnyTimes()
	target.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()
	return writer.NewWithSink(target, config.ProtocolSimple), rec
}

type eventRecorder struct {
	events []string
}

func (r *eventRecorder) snapshot() []string { return r.events }
func (r *eventRecorder) reset()             { r.events = nil }

func newRecordedConductor(t *testing.T, partitions int32, gated bool) (*Conductor, *writer.Writer, *eventRecorder) {
	t.Helper()
	var fastFlush *FastFlushPolicy
	if gated {
		fastFlush = &FastFlushPolicy{allowDDL: false}
	}
	c := New(stubReader(partitions), nil, 0, fastFlush)
	w, rec := newRecordingWriter(t)
	return c, w, rec
}

type simpleTestHarness struct {
	c     *Conductor
	group *decode.Group
	enc   codecCommon.EventEncoder
}

func newSimpleTestConductor(t *testing.T, partitions int32, format codecCommon.EncodingFormatType) *simpleTestHarness {
	t.Helper()
	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	cfg.EncodingFormat = format
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)
	group := startDecodeGroup(t, "kafka://127.0.0.1:9092/topic", cfg)
	return &simpleTestHarness{
		c:     New(stubReader(partitions), group, 0, nil),
		group: group,
		enc:   enc,
	}
}

func (h *simpleTestHarness) acceptPayloads(t *testing.T, payloads ...*source.Payload) {
	t.Helper()
	require.NoError(t, h.group.Add(t.Context(), payloads))
	for range payloads {
		f := <-h.group.Output()
		require.NoError(t, f.Ready(t.Context()))
		h.c.accept(f)
	}
}

func startDecodeGroup(t *testing.T, rawURI string, cfg *codecCommon.Config) *decode.Group {
	t.Helper()
	upstreamURI, err := url.Parse(rawURI)
	require.NoError(t, err)
	group := decode.NewGroup(t.Context(), decode.Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
	})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- group.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		group.Close()
	})
	return group
}

func encodeSimpleRow(t *testing.T, enc codecCommon.EventEncoder, dml *event.DMLEvent, commitTs uint64) []byte {
	t.Helper()
	row, ok := dml.GetNextRow()
	require.True(t, ok)
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		PhysicalTableID: dml.PhysicalTableID,
		TableInfo:       dml.TableInfo,
		CommitTs:        commitTs,
		Event:           row,
		ColumnSelector:  columnselector.NewDefaultColumnSelector(),
		Callback:        func() {},
	}))
	msgs := enc.Build()
	require.Len(t, msgs, 1)
	return msgs[0].Value
}

func TestConductorConfirmPositions(t *testing.T) {
	var acked0, acked1 atomic.Int64
	reader := &stubAckerReader{
		stubReader: 2,
		ackFn: func(_ context.Context, pos source.AckPosition) error {
			switch pos.Partition {
			case 0:
				acked0.Store(pos.Offset)
			case 1:
				acked1.Store(pos.Offset)
			}
			return nil
		},
	}
	c := New(reader, nil, 0, nil)

	acceptAndRecord := func(e event.Event, partition int32, ackPos source.AckPosition) {
		marker := c.accept(&decode.Future{
			Events: []event.Event{e},
			AckPos: ackPos,
		})
		c.confirm.record(marker, partition, ackPos)
	}

	// Partition 0: larger CommitTs (500) followed by smaller CommitTs (150).
	t1 := newTestTableInfo(1, "t1", 100, "id", "v")
	acceptAndRecord(newInsertDML(t1, 500, 1, 10), 0, source.AckPosition{Partition: 0, Offset: 1})
	acceptAndRecord(newInsertDML(t1, 150, 2, 20), 0, source.AckPosition{Partition: 0, Offset: 2})
	// Partition 1: idle resolved payload (through=0).
	acceptAndRecord(&event.ResolvedEvent{ResolvedTs: 200}, 1, source.AckPosition{Partition: 1, Offset: 10})

	// At checkpoint 200, Partition 0 must NOT skip past through=500; Partition 1 acks offset 10.
	c.confirm.ackPositions(t.Context(), 200)
	require.Equal(t, int64(0), acked0.Load())
	require.Equal(t, int64(10), acked1.Load())

	// At checkpoint 500, Partition 0 acks offset 2 and clears its positions.
	c.confirm.ackPositions(t.Context(), 500)
	require.Equal(t, int64(2), acked0.Load())
	require.Empty(t, c.confirm.positions[0])
}

func TestDDLBarrierScopeAndCaseInsensitiveMatch(t *testing.T) {
	alterRename := &event.DDLEvent{
		Type:       byte(model.ActionRenameTable),
		SchemaName: "test",
		TableName:  "t2",
		Query:      "ALTER TABLE test.t1 RENAME TO test.t2",
	}
	alterRename.BlockedTables = codecCommon.GetBlockedTables(nil, alterRename)
	require.ElementsMatch(t, []event.SchemaTableName{
		{SchemaName: "test", TableName: "t2"},
		{SchemaName: "test", TableName: "t1"},
	}, ddlProcessedTables(alterRename))

	exchange := &event.DDLEvent{
		Type:       byte(model.ActionExchangeTablePartition),
		SchemaName: "test",
		TableName:  "p_tbl",
		Query:      "ALTER TABLE test.p_tbl EXCHANGE PARTITION p0 WITH TABLE test.n_tbl",
	}
	exchange.BlockedTables = codecCommon.GetBlockedTables(nil, exchange)
	require.ElementsMatch(t, []event.SchemaTableName{
		{SchemaName: "test", TableName: "p_tbl"},
		{SchemaName: "test", TableName: "n_tbl"},
	}, ddlProcessedTables(exchange))

	createLike := &event.DDLEvent{
		Type:       byte(model.ActionCreateTable),
		SchemaName: "test",
		TableName:  "t2",
		Query:      "CREATE TABLE test.t2 LIKE TEST.T1",
	}
	createLike.BlockedTables = codecCommon.GetBlockedTables(nil, createLike)
	createLikeBarrier := newDDLBarrier(createLike)
	require.True(t, createLikeBarrier.blocksTable(0, "test", "t1"))

	dropUpper := &event.DDLEvent{
		Type:       byte(model.ActionDropTable),
		SchemaName: "TEST",
		TableName:  "T1",
		Query:      "DROP TABLE TEST.T1",
	}
	dropUpper.BlockedTables = codecCommon.GetBlockedTables(nil, dropUpper)
	dropUpperBarrier := newDDLBarrier(dropUpper)
	require.True(t, ddlBarriersConflict(createLikeBarrier, dropUpperBarrier))

	c := New(stubReader(2), nil, 0, nil)
	c.tableSources[tableSourceKey{tableID: 1, partition: 0}] = &tableSourceEntry{name: event.SchemaTableName{SchemaName: "test", TableName: "t1"}}
	c.deleteTableSources(dropUpperBarrier)
	require.Empty(t, c.tableSources)

	c.tableSources[tableSourceKey{tableID: 1, partition: 0}] = &tableSourceEntry{name: event.SchemaTableName{SchemaName: "test", TableName: "t1"}}
	c.deleteSchemaTableSources("TEST")
	require.Empty(t, c.tableSources)

	// DB-scope and Global-scope barrier matching.
	dbBarrier := newDDLBarrier(&event.DDLEvent{
		FinishedTs:    200,
		Type:          byte(model.ActionDropSchema),
		SchemaName:    "db1",
		BlockedTables: &event.InfluencedTables{InfluenceType: event.InfluenceTypeDB},
	})
	require.True(t, dbBarrier.blocksTable(2, "db1", "t2"))
	require.False(t, dbBarrier.blocksTable(3, "db2", "t3"))

	allBarrier := newDDLBarrier(&event.DDLEvent{
		FinishedTs:    250,
		Type:          byte(model.ActionCreateView),
		SchemaName:    "db1",
		TableName:     "v1",
		BlockedTables: &event.InfluencedTables{InfluenceType: event.InfluenceTypeAll},
	})
	require.True(t, allBarrier.blocksTable(3, "db2", "t3"))
}

func TestConductorGlobalWatermarkGateOrdering(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 0, true)
	t1Info := newTestTableInfo(1, "t1", 100, "id", "v")
	t2Info := newTestTableInfo(2, "t2", 100, "id", "v")
	var order150 []string
	ins150 := newInsertDML(t1Info, 150, 1, 10)
	ins150.AddPostFlushFunc(func() { order150 = append(order150, "insert") })
	del150 := newInsertDML(t1Info, 150, 1, 10)
	del150.RowTypes = []common.RowType{common.RowTypeDelete}
	del150.AddPostFlushFunc(func() { order150 = append(order150, "delete") })

	for _, e := range []event.Event{
		ins150,
		del150,
		newAlterTableDDL("test", "t1", 1, 150),
		newInsertDML(t1Info, 160, 1, 10),
		newInsertDML(t2Info, 130, 2, 20),
	} {
		c.acceptEvent(e, 0)
	}

	c.advanceWatermark(140, 0)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{"t2:dml@130#1"}, rec.snapshot())
	require.Equal(t, uint64(140), w.Checkpoint())

	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{"t2:dml@130#1", "t1:dml@150#2", "t1:ddl@150"}, rec.snapshot())
	require.Equal(t, []string{"delete", "insert"}, order150)
	require.Equal(t, uint64(150), w.Checkpoint())

	c.advanceWatermark(160, 0)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{"t2:dml@130#1", "t1:dml@150#2", "t1:ddl@150", "t1:dml@160#1"}, rec.snapshot())
	require.Equal(t, uint64(160), w.Checkpoint())
	require.Empty(t, c.readyHeap)
	require.Empty(t, c.gatedHeap)
	require.Empty(t, c.pendingDML)
}

func TestConductorFlushUnblockedWithoutWatermark(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 2, false)

	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	t3 := newTestSchemaTableInfo("db1", 3, "t3", 210, "id", "v")

	// With W == 0, independent CREATEs and unblocked DMLs flush while ALTER waits on watermark.
	alterT1 := newAlterTableDDL("db1", "t1", 1, 200)
	c.acceptEvent(alterT1, 0)
	c.acceptEvent(newCreateTableDDL("db1", "t3", 210), 0)
	c.acceptEvent(newInsertDML(t1, 180, 1, 2), 0)
	c.acceptEvent(newInsertDML(t1, 250, 1, 2), 1)
	c.acceptEvent(newInsertDML(t2, 250, 1, 2), 1)
	c.acceptEvent(newInsertDML(t3, 260, 1, 2), 1)

	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{
		"t3:ddl@210",
		"t1:dml@180#1",
		"t2:dml@250#1",
		"t3:dml@260#1",
	}, rec.snapshot())
	require.Negative(t, c.pendingDML[1].heapIndex)
	require.Zero(t, w.Checkpoint())

	c.advanceWatermark(200, 0)
	c.advanceWatermark(200, 1)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{
		"t3:ddl@210",
		"t1:dml@180#1",
		"t2:dml@250#1",
		"t3:dml@260#1",
		"t1:ddl@200",
		"t1:dml@250#1",
	}, rec.snapshot())
	require.Equal(t, uint64(200), w.Checkpoint())
}

func TestConductorSimpleWaitingWatermarkAndWakeup(t *testing.T) {
	t1V1 := newTestTableInfo(1, "t1", 50, "id", "v")
	t1V2 := newTestTableInfo(1, "t1", 350, "id", "v", "c")

	h := newSimpleTestConductor(t, 2, codecCommon.EncodingFormatJSON)
	c, enc := h.c, h.enc
	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1V1))
	require.NoError(t, err)
	val100 := encodeSimpleRow(t, enc, newInsertDML(t1V1, 100, 1, 10), 100)
	val360 := encodeSimpleRow(t, enc, newInsertDML(t1V2, 360, 3, 30, 40), 360)

	alterDDL := newAlterTableDDL("test", "t1", 1, 350)
	alterDDL.TableInfo = t1V2
	alterDDL.MultipleTableInfos = []*common.TableInfo{t1V2, t1V1}
	alterMsg, err := enc.EncodeDDLEvent(alterDDL)
	require.NoError(t, err)

	w, rec := newRecordingWriter(t)

	// Buffer known-schema t1@100, then park missing-schema t1@360 in c.waiting.
	h.acceptPayloads(t,
		&source.Payload{AckPos: source.AckPosition{Partition: 0, Offset: 1}, Value: bootMsg.Value},
		&source.Payload{AckPos: source.AckPosition{Partition: 0, Offset: 2}, Value: val100},
	)
	require.GreaterOrEqual(t, c.pendingDML[1].heapIndex, 0)

	h.acceptPayloads(t, &source.Payload{AckPos: source.AckPosition{Partition: 1, Offset: 1}, Value: val360})
	require.Equal(t, uint64(360), c.waiting.minTs)
	require.Negative(t, c.pendingDML[1].heapIndex)

	// Advancing watermarks past waiting ts (380 >= 360): effectiveWatermark caps at 359
	// and buffered t1@100 keeps checkpoint < 100.
	c.advanceWatermark(380, 0)
	c.advanceWatermark(380, 1)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, uint64(359), c.effectiveWatermark())
	require.Less(t, w.Checkpoint(), uint64(100))

	// Wake with ALTER@350 and advance watermark past 360: all buffered/woken rows flush with zero drops.
	h.acceptPayloads(t, &source.Payload{AckPos: source.AckPosition{Partition: 1, Offset: 2}, Value: alterMsg.Value})
	require.Zero(t, c.waiting.count)
	require.Zero(t, c.waiting.minTs)
	c.advanceWatermark(400, 0)
	c.advanceWatermark(400, 1)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()

	writtenRows, droppedRows := w.Stats()
	require.Equal(t, int64(2), writtenRows)
	require.Zero(t, droppedRows)
	require.Equal(t, []string{"t1:dml@100#1", "t1:ddl@350", "t1:dml@360#1"}, rec.snapshot())
	require.Equal(t, uint64(400), w.Checkpoint())
	require.Zero(t, c.bufferedBytes)
}

func TestConductorSimpleCaseInsensitiveWaiting(t *testing.T) {
	h := newSimpleTestConductor(t, 1, codecCommon.EncodingFormatJSON)
	c := h.c
	old := newTestTableInfo(100, "t", 50, "id", "v")
	next := newTestSchemaTableInfo("TEST", 200, "T", 50, "id", "v")
	bootstrap := func(info *common.TableInfo) {
		msg, err := h.enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(info))
		require.NoError(t, err)
		h.acceptPayloads(t, &source.Payload{Value: msg.Value})
	}

	// Exercise both a queue already on the ready heap and a row that
	// arrives after the DELETE is parked.
	earlier := newTestTableInfo(90, "T", 20, "id", "v")
	c.acceptEvent(newInsertDML(earlier, 40, 2, 20), 0)
	del := newInsertDML(old, 100, 1, 10)
	del.RowTypes[0] = common.RowTypeDelete
	h.acceptPayloads(t, &source.Payload{Value: encodeSimpleRow(t, h.enc, del, 100)})

	// The replacement bootstrap must not supply the missing schema for the
	// old DELETE, even when both versions happen to match.
	bootstrap(next)
	require.Equal(t, 1, c.waiting.count)

	// Both spellings target the same downstream table. Only unrelated
	// writes can pass while the earlier DELETE is waiting for its schema.
	ins := newInsertDML(next, 200, 1, 30)
	h.acceptPayloads(t, &source.Payload{Value: encodeSimpleRow(t, h.enc, ins, 200)})
	c.acceptEvent(newInsertDML(newTestTableInfo(300, "other", 50, "id"), 210, 1), 0)
	w, rec := newRecordingWriter(t)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"other:dml@210#1"}, rec.snapshot())

	bootstrap(old)
	require.Empty(t, c.waiting.tables)
	require.Empty(t, c.parkedDML)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"other:dml@210#1", "T:dml@40#1", "t:dml@100#1", "T:dml@200#1"}, rec.snapshot())
}

func TestConductorSimpleCaseChangeAcrossPartitions(t *testing.T) {
	cfg := config.GetDefaultReplicaConfig()
	router, err := eventrouter.NewEventRouter(cfg.Sink, true, "topic", false, false)
	require.NoError(t, err)
	reader := routedReader{stubReader: 16, router: router}
	policy := NewFastFlushPolicy(source.KindKafka, reader, config.ProtocolSimple, cfg)
	c := New(reader, nil, 0, policy)
	w, rec := newRecordingWriter(t)
	partitionFor := func(info *common.TableInfo) int32 {
		gen := router.GetPartitionGenerator(info.GetSchemaName(), info.GetTableName())
		id, _, err := gen.GeneratePartitionIndexAndKey(nil, reader.Partitions(), info, 0)
		require.NoError(t, err)
		return id
	}

	// Filter DROP t and CREATE T. The default router hashes the original
	// spelling, so the new INSERT can arrive before the old DELETE.
	old := newTestTableInfo(100, "t", 50, "id", "v")
	next := newTestTableInfo(200, "T", 150, "id", "v")
	slow, fast := partitionFor(old), partitionFor(next)
	require.NotEqual(t, slow, fast)
	c.acceptEvent(newInsertDML(next, 200, 1, 30), fast)
	for i := range reader.Partitions() {
		if i != slow {
			c.advanceWatermark(200, i)
		}
	}
	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, rec.snapshot())

	del := newInsertDML(old, 100, 1, 10)
	del.RowTypes[0] = common.RowTypeDelete
	c.acceptEvent(del, slow)
	c.advanceWatermark(100, slow)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t:dml@100#1"}, rec.snapshot())
	c.advanceWatermark(200, slow)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t:dml@100#1", "T:dml@200#1"}, rec.snapshot())
	require.Equal(t, uint64(200), w.Checkpoint())

	require.True(t, policy.AllowDDL())
	require.True(t, NewFastFlushPolicy(source.KindKafka, stubReader(1), config.ProtocolSimple, cfg).AllowTable(next, 0))
	require.True(t, NewFastFlushPolicy(source.KindKafka, reader, config.ProtocolOpen, cfg).AllowTable(next, fast))
}

func TestConductorSimpleFilteredTruncate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cachedID int64
	}{
		{"old bootstrap", 100},
		{"replacement bootstrap", 200},
		{"later bootstrap after another truncate", 300},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSimpleTestConductor(t, 1, codecCommon.EncodingFormatJSON)
			old := newTestTableInfo(100, "t", 50, "id")
			next := newTestTableInfo(200, "t", 50, "id")
			decodeBootstrap := func(info *common.TableInfo) *decode.Future {
				boot, err := h.enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(info))
				require.NoError(t, err)
				require.NoError(t, h.group.Add(t.Context(), []*source.Payload{{Value: boot.Value}}))
				f := <-h.group.Output()
				require.NoError(t, f.Ready(t.Context()))
				return f
			}
			h.c.accept(decodeBootstrap(old))

			// A decoder can populate the shared cache ahead of earlier DMLs.
			// Hold back the futures so Conductor still sees source order.
			var replacement, later *decode.Future
			if tc.cachedID != 100 {
				replacement = decodeBootstrap(next)
			}
			if tc.cachedID == 300 {
				later = decodeBootstrap(newTestTableInfo(300, "t", 50, "id"))
			}

			del := newInsertDML(old, 110, 1)
			del.RowTypes[0] = common.RowTypeDelete
			h.acceptPayloads(t, &source.Payload{Value: encodeSimpleRow(t, h.enc, del, 110)})
			if replacement != nil {
				h.c.accept(replacement)
			}
			h.acceptPayloads(t, &source.Payload{Value: encodeSimpleRow(t, h.enc, newInsertDML(next, 210, 1), 210)})
			if later != nil {
				h.c.accept(later)
			}
			require.Contains(t, h.c.pendingDML, int64(100))
			require.Contains(t, h.c.pendingDML, int64(200))
			first := h.c.pendingDML[100].entries[0].event
			second := h.c.pendingDML[200].entries[0].event
			require.Same(t, first.TableInfo, second.TableInfo)
			require.Equal(t, tc.cachedID, first.TableInfo.TableName.TableID)

			requireSimpleWriteOrder(t, h.c, first, second)
		})
	}
}

func requireSimpleWriteOrder(t *testing.T, c *Conductor, first, second *event.DMLEvent, independent ...*event.DMLEvent) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		target := sinkmock.NewMockSink(gomock.NewController(t))
		var submitted []*event.DMLEvent
		target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
			submitted = append(submitted, dml)
		}).Times(2 + len(independent))
		w := writer.NewWithSink(target, config.ProtocolSimple)
		done := make(chan error, 1)
		go func() { done <- c.flush(t.Context(), w) }()
		synctest.Wait()
		require.Equal(t, append([]*event.DMLEvent{first}, independent...), submitted)
		require.Empty(t, done)
		first.PostFlush()
		synctest.Wait()
		require.Len(t, submitted, 2+len(independent))
		require.Same(t, second, submitted[len(submitted)-1])
		require.NoError(t, <-done)
		for _, dml := range submitted[1:] {
			dml.PostFlush()
		}
	})
}

func TestConductorSimpleFilteredTruncatePartition(t *testing.T) {
	// PRIMARY KEY (p, id), UNIQUE KEY uk (p, v(1)), PARTITION BY HASH(p).
	intType := types.NewFieldType(mysql.TypeLong)
	intType.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	strType := types.NewFieldType(mysql.TypeVarchar)
	strType.SetFlen(8)
	strType.SetCharset("utf8mb4")
	strType.SetCollate("utf8mb4_bin")
	info := common.WrapTableInfo("test", &model.TableInfo{
		ID: 100, Name: ast.NewCIStr("t"), UpdateTS: 50, IsCommonHandle: true,
		Columns: []*model.ColumnInfo{
			{ID: 1, Offset: 0, Name: ast.NewCIStr("p"), State: model.StatePublic, FieldType: *intType},
			{ID: 2, Offset: 1, Name: ast.NewCIStr("id"), State: model.StatePublic, FieldType: *intType},
			{ID: 3, Offset: 2, Name: ast.NewCIStr("v"), State: model.StatePublic, FieldType: *strType},
		},
		Indices: []*model.IndexInfo{
			{ID: 1, Name: ast.NewCIStr("PRIMARY"), Primary: true, Unique: true, State: model.StatePublic, Columns: []*model.IndexColumn{
				{Name: ast.NewCIStr("p"), Offset: 0, Length: types.UnspecifiedLength},
				{Name: ast.NewCIStr("id"), Offset: 1, Length: types.UnspecifiedLength},
			}},
			{ID: 2, Name: ast.NewCIStr("uk"), Unique: true, State: model.StatePublic, Columns: []*model.IndexColumn{
				{Name: ast.NewCIStr("p"), Offset: 0, Length: types.UnspecifiedLength},
				{Name: ast.NewCIStr("v"), Offset: 2, Length: 1},
			}},
		},
	})
	for _, format := range []codecCommon.EncodingFormatType{codecCommon.EncodingFormatJSON, codecCommon.EncodingFormatAvro} {
		t.Run(string(format), func(t *testing.T) {
			h := newSimpleTestConductor(t, 1, format)
			boot, err := h.enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(info))
			require.NoError(t, err)
			h.acceptPayloads(t, &source.Payload{Value: boot.Value})
			insert := func(physicalID int64, ts uint64, p, id int64, v string) *event.DMLEvent {
				dml := newInsertDML(info, ts, p, id)
				dml.Rows.AppendString(2, v)
				dml.PhysicalTableID = physicalID
				h.acceptPayloads(t, &source.Payload{Value: encodeSimpleRow(t, h.enc, dml, ts)})
				require.Contains(t, h.c.pendingDML, physicalID)
				return h.c.pendingDML[physicalID].entries[0].event
			}
			first := insert(201, 100, 1, 10, "aa")
			other := insert(202, 110, 2, 10, "aa")
			// TRUNCATE PARTITION p1 changes only the physical ID. The new
			// primary key is different but the unique key is still (1, 'a').
			second := insert(301, 200, 1, 20, "ab")
			require.Zero(t, first.TableInfo.GetIndex("uk").Columns[1].Length)
			requireSimpleWriteOrder(t, h.c, first, second, other)
		})
	}
}

func TestConductorSimpleIndexRoutingOrder(t *testing.T) {
	cfg := config.GetDefaultReplicaConfig()
	cfg.Sink.DispatchRules = []*config.DispatchRule{{Matcher: []string{"test.t"}, PartitionRule: "index-value"}}
	router, err := eventrouter.NewEventRouter(cfg.Sink, true, "topic", false, false)
	require.NoError(t, err)
	reader := routedReader{stubReader: 16, router: router}
	policy := NewFastFlushPolicy(source.KindKafka, reader, config.ProtocolSimple, cfg)
	c := New(reader, nil, 0, policy)
	w, rec := newRecordingWriter(t)

	// The handle values have the same indexed prefix but Kafka hashes the
	// complete values. Deliver the replacement row on the fast stream first.
	ft := types.NewFieldType(mysql.TypeVarchar)
	ft.SetCharset("utf8mb4")
	ft.SetCollate("utf8mb4_bin")
	ft.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	schema := &model.TableInfo{
		ID: 301, Name: ast.NewCIStr("t"), UpdateTS: 50, IsCommonHandle: true,
		Columns: []*model.ColumnInfo{{ID: 1, Name: ast.NewCIStr("v"), State: model.StatePublic, FieldType: *ft}},
		Indices: []*model.IndexInfo{{
			ID: 1, Name: ast.NewCIStr("PRIMARY"), Primary: true, Unique: true, State: model.StatePublic,
			Columns: []*model.IndexColumn{{Name: ast.NewCIStr("v"), Offset: 0}},
		}},
	}
	info := common.NewTableInfo4Decoder("test", schema)
	info.UnknownIndexPrefixes = true
	insert := func(info *common.TableInfo, physicalID int64, ts uint64, val string) int32 {
		dml := newInsertDML(info, ts)
		dml.Rows.AppendString(0, val)
		dml.PhysicalTableID = physicalID
		row, ok := dml.GetNextRow()
		require.True(t, ok)
		dml.Rewind()
		generator := router.GetPartitionGenerator("test", dml.TableInfo.GetTableName())
		part, _, err := generator.GeneratePartitionIndexAndKey(&row, reader.Partitions(), dml.TableInfo, dml.CommitTs)
		require.NoError(t, err)
		c.acceptEvent(dml, part)
		return part
	}
	advanceAll := func(ts uint64) {
		for i := range reader.Partitions() {
			c.advanceWatermark(ts, i)
		}
	}
	fast := insert(info, 301, 200, "ab")
	c.advanceWatermark(200, fast)
	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, rec.snapshot())
	slow := insert(info, 201, 100, "aa")
	require.NotEqual(t, fast, slow)
	advanceAll(220)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t:dml@100#1", "t:dml@200#1"}, rec.snapshot())

	// A filtered rename can change a split stream to a table-routed one.
	// The renamed row must wait even before the pre-rename row arrives.
	rec.reset()
	next := schema.Clone()
	next.Name = ast.NewCIStr("renamed")
	renamed := common.NewTableInfo4Decoder("test", next)
	renamed.UnknownIndexPrefixes = true
	insert(renamed, 301, 350, "cd")
	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, rec.snapshot())
	insert(info, 301, 300, "bc")
	advanceAll(310)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t:dml@300#1"}, rec.snapshot())
	advanceAll(350)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t:dml@300#1", "renamed:dml@350#1"}, rec.snapshot())

	// A new integer handle cannot establish how earlier rows were routed.
	require.False(t, policy.AllowTable(newTestTableInfo(500, "t", 400, "id"), 0))
	require.True(t, NewFastFlushPolicy(source.KindKafka, stubReader(1), config.ProtocolSimple, cfg).AllowTable(info, 0))
	require.True(t, NewFastFlushPolicy(source.KindKafka, reader, config.ProtocolOpen, cfg).AllowTable(info, 0))
}

func TestConductorFastFlushPerTablePruneAndGatedTables(t *testing.T) {
	c := New(stubReader(2), nil, 0, nil)
	c.gateTable(2)
	w, rec := newRecordingWriter(t)

	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	c.advanceWatermark(100, 0)
	c.advanceWatermark(100, 1)

	// Multi-partition fast-flush t1 flushes immediately on both P0 and P1 while gated t2 waits on W=100.
	c.acceptEvent(newInsertDML(t1, 150, 1, 10), 0)
	c.acceptEvent(newInsertDML(t1, 200, 2, 20), 1)
	c.acceptEvent(newInsertDML(t2, 250, 3, 30), 0)

	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{"t1:dml@150#1", "t1:dml@200#1"}, rec.snapshot())
	require.Equal(t, uint64(100), w.Checkpoint())

	// P0 advances to 300 while slow P1 stays at 100: (t1, P0) prunes dedup keys up to 300,
	// leaving (t1, P1)'s key untouched so earlier valid rows on P1 are not dropped.
	c.advanceWatermark(300, 0)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, uint64(100), w.Checkpoint())
	count, mutBytes := w.MutationStats()
	require.Equal(t, 1, count)
	require.Positive(t, mutBytes)

	rec.reset()
	c.acceptEvent(newInsertDML(t1, 180, 9, 90), 1)
	c.advanceWatermark(250, 1)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{"t1:dml@180#1", "t2:dml@250#1"}, rec.snapshot())
}

func TestConductorPacingHysteresis(t *testing.T) {
	pr := &stubPauserReader{stubReader: 3}
	c := New(pr, nil, 0, nil)

	// P0=200 > min(100), P2 tied at 100: both pause at pausePendingBytes.
	c.advanceWatermark(200, 0)
	c.advanceWatermark(100, 1)
	c.advanceWatermark(100, 2)
	c.pacer.sync(pausePendingBytes, c.waiting.maxTs)
	require.Equal(t, [][]int32{{0, 2}}, pr.paused)
	require.Equal(t, []bool{true, false, true}, c.pacer.paused)

	// Hysteresis keeps throttling above resumeBytes and clears at resumeBytes.
	c.pacer.sync(c.pacer.resumeBytes+1, c.waiting.maxTs)
	require.True(t, c.pacer.throttling)

	c.pacer.sync(c.pacer.resumeBytes, c.waiting.maxTs)
	require.False(t, c.pacer.throttling)
	require.Zero(t, c.pacer.pausedCount())
	require.Equal(t, [][]int32{{0, 2}}, pr.resumed)
}

func TestConductorDynamicFileMultiDispatcher(t *testing.T) {
	cfg := codecCommon.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"
	group := startDecodeGroup(t, "file://"+t.TempDir(), cfg)

	schema := &cloudstorage.SchemaFile{
		Schema:       "db1",
		Table:        "t1",
		TableVersion: 100,
		Columns: []cloudstorage.TableCol{
			{Name: "id", Tp: "int", IsPK: "true"},
			{Name: "v", Tp: "int", Nullable: "true"},
		},
	}
	row := []byte(`{"id":0,"database":"db1","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":4},"mysqlType":{"id":"int","v":"int"},"data":[{"id":"1","v":"10"}],"old":null,"_tidb":{"commitTs":150}}` + "\n")

	require.NoError(t, group.Add(t.Context(), []*source.Payload{{
		Kind:  source.PayloadStorageDML,
		Value: row,
		File: &source.File{
			TableID:         1,
			Schema:          schema,
			MultiDispatcher: true,
		},
	}}))
	f := <-group.Output()
	require.NoError(t, f.Ready(t.Context()))
	require.Nil(t, f.Payload)
	require.Equal(t, int64(1), f.MultiDispatcherTableID)

	c, w, rec := newRecordedConductor(t, 0, false)
	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	c.acceptEvent(newCreateTableDDL("db1", "t1", 120), 0)
	c.acceptEvent(newInsertDML(t1, 140, 1, 1), 0)
	c.acceptEvent(newInsertDML(t2, 160, 2, 2), 0)
	require.True(t, c.fastFlush.AllowDDL())

	c.accept(f)
	require.True(t, c.fastFlush.AllowDDL())
	_, gated := c.gatedTables[1]
	require.True(t, gated)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{"t1:ddl@120", "t2:dml@160#1"}, rec.snapshot())

	rec.reset()
	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, []string{"t1:dml@140#1", "t1:dml@150#1"}, rec.snapshot())
}

func TestConductorRunAdvancesCheckpointWhenIdle(t *testing.T) {
	t1Info := newTestTableInfo(1, "t1", 100, "id", "v")
	dml1 := newInsertDML(t1Info, 100, 1, 10)

	h := newSimpleTestConductor(t, 1, codecCommon.EncodingFormatJSON)
	bootMsg, err := h.enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1Info))
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, h.enc, dml1, 100)
	resolvedMsg, err := h.enc.EncodeCheckpointEvent(100)
	require.NoError(t, err)

	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig(), config.ProtocolSimple)
	writerCtx, writerCancel := context.WithCancel(t.Context())
	writerDone := make(chan error, 1)
	go func() {
		writerDone <- w.Start(writerCtx)
	}()
	t.Cleanup(func() {
		writerCancel()
		<-writerDone
	})

	runCtx, cancel := context.WithCancel(t.Context())
	conductorDone := make(chan error, 1)
	go func() {
		conductorDone <- h.c.Start(runCtx, h.group.Output(), w)
	}()

	acked := make(chan struct{}, 1)
	h.c.confirm.acker = &stubAckerReader{
		stubReader: 1,
		ackFn: func(_ context.Context, pos source.AckPosition) error {
			if pos.Offset == 3 {
				select {
				case acked <- struct{}{}:
				default:
				}
			}
			return nil
		},
	}
	require.NoError(t, h.group.Add(t.Context(), []*source.Payload{
		{Value: bootMsg.Value, AckPos: source.AckPosition{Partition: 0, Offset: 1}},
		{Value: dmlVal, AckPos: source.AckPosition{Partition: 0, Offset: 2}},
		{Value: resolvedMsg.Value, AckPos: source.AckPosition{Partition: 0, Offset: 3}},
	}))

	<-acked
	cancel()
	require.ErrorIs(t, <-conductorDone, context.Canceled)
	require.Equal(t, uint64(100), w.Checkpoint())
	require.Equal(t, uint64(100), h.c.Checkpoint())

	// Pending DDL barrier clamps Conductor.Checkpoint until the DDL itself flushes.
	h2, w2, _ := newRecordedConductor(t, 1, false)
	h2.acceptEvent(newAlterTableDDL("test", "t1", 1, 150), 0)
	h2.advanceWatermark(140, 0)
	require.NoError(t, h2.flush(t.Context(), w2))
	w2.SyncCheckpoint()
	h2.publishCheckpoint(w2)
	require.Equal(t, uint64(140), w2.Checkpoint())
	require.Equal(t, uint64(140), h2.Checkpoint())

	h2.advanceWatermark(160, 0)
	w2.Advance(160, 0)
	w2.SyncCheckpoint()
	h2.publishCheckpoint(w2)
	require.Equal(t, uint64(160), w2.Checkpoint())
	require.Equal(t, uint64(149), h2.Checkpoint())

	require.NoError(t, h2.flush(t.Context(), w2))
	w2.SyncCheckpoint()
	h2.publishCheckpoint(w2)
	require.Equal(t, uint64(160), h2.Checkpoint())
}
