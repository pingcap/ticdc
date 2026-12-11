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
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/cmd/consumer/decode"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	sourcemock "github.com/pingcap/ticdc/cmd/consumer/source/mock"
	"github.com/pingcap/ticdc/cmd/consumer/writer"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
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

func newMockReader(t *testing.T, partitions int32) *sourcemock.MockReader {
	t.Helper()
	ctrl := gomock.NewController(t)
	reader := sourcemock.NewMockReader(ctrl)
	reader.EXPECT().Partitions().Return(partitions).AnyTimes()
	return reader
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

func newSchemaDDL(action model.ActionType, schema string, ts uint64) *event.DDLEvent {
	verb := "CREATE"
	if action == model.ActionDropSchema {
		verb = "DROP"
	}
	return &event.DDLEvent{
		FinishedTs: ts,
		Type:       byte(action),
		SchemaName: schema,
		Query:      fmt.Sprintf("%s DATABASE %s", verb, schema),
		BlockedTables: &event.InfluencedTables{
			InfluenceType: event.InfluenceTypeDB,
		},
	}
}

func newCreateViewDDL(schema, view string, ts uint64) *event.DDLEvent {
	return &event.DDLEvent{
		FinishedTs: ts,
		Type:       byte(model.ActionCreateView),
		SchemaName: schema,
		TableName:  view,
		Query:      fmt.Sprintf("CREATE VIEW %s.%s AS SELECT 1", schema, view),
		BlockedTables: &event.InfluencedTables{
			InfluenceType: event.InfluenceTypeAll,
		},
	}
}

func startBlackholeWriter(t *testing.T) *writer.Writer {
	t.Helper()
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- w.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return w
}

func newRecordingWriter(t *testing.T) (*writer.Writer, *eventRecorder) {
	t.Helper()
	rec := &eventRecorder{}
	ctrl := gomock.NewController(t)
	target := sinkmock.NewMockSink(ctrl)
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		rec.mu.Lock()
		rec.events = append(rec.events, fmt.Sprintf("%s:dml@%d#%d", dml.TableInfo.GetTableName(), dml.CommitTs, dml.Len()))
		rec.mu.Unlock()
		dml.PostFlush()
	}).AnyTimes()
	target.EXPECT().FlushDMLBeforeBlock(gomock.Any()).Return(nil).AnyTimes()
	target.EXPECT().WriteBlockEvent(gomock.Any()).DoAndReturn(func(block event.BlockEvent) error {
		ddlEvent := block.(*event.DDLEvent)
		name := cmp.Or(ddlEvent.TableName, ddlEvent.SchemaName)
		rec.mu.Lock()
		rec.events = append(rec.events, fmt.Sprintf("%s:ddl@%d", name, ddlEvent.GetCommitTs()))
		rec.mu.Unlock()
		block.PostFlush()
		return nil
	}).AnyTimes()
	target.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()
	return writer.NewWithSink(target), rec
}

type eventRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *eventRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

func (r *eventRecorder) reset() {
	r.mu.Lock()
	r.events = nil
	r.mu.Unlock()
}

func newRecordedConductor(t *testing.T, partitions int32, gated bool) (*Conductor, *writer.Writer, *eventRecorder) {
	t.Helper()
	var canFastFlush func(info *common.TableInfo, partition int32) bool
	if gated {
		canFastFlush = func(*common.TableInfo, int32) bool { return false }
	}
	c := New(newMockReader(t, partitions), codecCommon.NewTableInfoProvider(), nil, 0, canFastFlush)
	w, rec := newRecordingWriter(t)
	return c, w, rec
}

type mockPauserReader struct {
	*sourcemock.MockReader
	*sourcemock.MockPauser
}

func newPacedConductor(
	t *testing.T,
	partitions int32,
	schemas *codecCommon.TableInfoProvider,
	decoder *decode.Group,
) (*Conductor, *sourcemock.MockPauser) {
	t.Helper()
	ctrl := gomock.NewController(t)
	mr := sourcemock.NewMockReader(ctrl)
	mr.EXPECT().Partitions().Return(partitions).AnyTimes()
	mp := sourcemock.NewMockPauser(ctrl)
	return New(mockPauserReader{MockReader: mr, MockPauser: mp}, schemas, decoder, 0, nil), mp
}

type simpleTestHarness struct {
	c     *Conductor
	group *decode.Group
	enc   codecCommon.EventEncoder
}

func newSimpleTestConductor(t *testing.T, partitions int32) *simpleTestHarness {
	t.Helper()
	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)
	group := startDecodeGroup(t, "kafka://127.0.0.1:9092/topic", cfg)
	return &simpleTestHarness{
		c:     New(newMockReader(t, partitions), group.Schemas(), group, 0, nil),
		group: group,
		enc:   enc,
	}
}

func (h *simpleTestHarness) acceptPayloads(t *testing.T, payloads ...*source.Payload) uint64 {
	t.Helper()
	require.NoError(t, h.group.Add(t.Context(), payloads))
	var marker uint64
	for range payloads {
		f := <-h.group.Output()
		require.NoError(t, f.Ready(t.Context()))
		marker = h.c.accept(f)
	}
	return marker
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

type testAckerReader struct {
	source.Reader
	ackFn func(context.Context, source.AckPosition) error
}

func (r *testAckerReader) Ack(ctx context.Context, pos source.AckPosition) error {
	return r.ackFn(ctx, pos)
}

func TestConductorConfirmPositions(t *testing.T) {
	var acked0, acked1 atomic.Int64
	reader := &testAckerReader{
		Reader: newMockReader(t, 2),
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
	c := New(reader, codecCommon.NewTableInfoProvider(), nil, 0, nil)

	acceptAndRecord := func(e event.Event, payload *source.Payload) {
		marker := c.accept(&decode.Future{
			Events:  []event.Event{e},
			Payload: payload,
		})
		c.confirm.record(marker, payload.Partition, payload.Confirmable, payload.AckPos)
	}

	// Partition 0: larger CommitTs (500) followed by smaller CommitTs (150).
	t1 := newTestTableInfo(1, "t1", 100, "id", "v")
	acceptAndRecord(newInsertDML(t1, 500, 1, 10), &source.Payload{
		Partition:   0,
		Offset:      1,
		Confirmable: true,
		AckPos:      source.AckPosition{Partition: 0, Offset: 1},
	})
	acceptAndRecord(newInsertDML(t1, 150, 2, 20), &source.Payload{
		Partition:   0,
		Offset:      2,
		Confirmable: true,
		AckPos:      source.AckPosition{Partition: 0, Offset: 2},
	})
	// Partition 1: idle resolved payload (through=0).
	acceptAndRecord(&event.ResolvedEvent{ResolvedTs: 200}, &source.Payload{
		Partition:   1,
		Offset:      10,
		Confirmable: true,
		AckPos:      source.AckPosition{Partition: 1, Offset: 10},
	})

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
	setDDLTableNames(alterRename)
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
	setDDLTableNames(exchange)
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
	setDDLTableNames(createLike)
	createLikeBarrier := newDDLBarrier(createLike)
	require.True(t, createLikeBarrier.blocksTable(0, "test", "t1"))

	dropUpper := &event.DDLEvent{
		Type:       byte(model.ActionDropTable),
		SchemaName: "TEST",
		TableName:  "T1",
		Query:      "DROP TABLE TEST.T1",
	}
	setDDLTableNames(dropUpper)
	dropUpperBarrier := newDDLBarrier(dropUpper)
	require.True(t, ddlBarriersConflict(createLikeBarrier, dropUpperBarrier))

	c := New(newMockReader(t, 2), codecCommon.NewTableInfoProvider(), nil, 0, nil)
	c.tableSources[tableSourceKey{tableID: 1, partition: 0}] = &tableSourceEntry{name: event.SchemaTableName{SchemaName: "test", TableName: "t1"}}
	c.deleteTableSources(dropUpperBarrier)
	require.Empty(t, c.tableSources)

	c.tableSources[tableSourceKey{tableID: 1, partition: 0}] = &tableSourceEntry{name: event.SchemaTableName{SchemaName: "test", TableName: "t1"}}
	c.deleteSchemaTableSources("TEST")
	require.Empty(t, c.tableSources)
}

func TestConductorGlobalWatermarkGateOrdering(t *testing.T) {
	c := New(newMockReader(t, 0), codecCommon.NewTableInfoProvider(), nil, 0, func(*common.TableInfo, int32) bool { return false })
	w := startBlackholeWriter(t)

	t1Info := common.WrapTableInfo("test", &model.TableInfo{ID: 1, Name: ast.NewCIStr("t1")})
	t2Info := common.WrapTableInfo("test", &model.TableInfo{ID: 2, Name: ast.NewCIStr("t2")})

	var mu sync.Mutex
	var flushed []string
	record := func(label string) func() {
		return func() {
			mu.Lock()
			flushed = append(flushed, label)
			mu.Unlock()
		}
	}
	newDML := func(tableID int64, info *common.TableInfo, commitTs uint64, rt common.RowType, label string) *event.DMLEvent {
		dml := &event.DMLEvent{
			PhysicalTableID: tableID,
			CommitTs:        commitTs,
			TableInfo:       info,
			Rows:            chunk.NewChunkWithCapacity(nil, 0),
			RowTypes:        []common.RowType{rt},
			Length:          1,
		}
		dml.AddPostFlushFunc(record(label))
		return dml
	}

	ddl150 := &event.DDLEvent{
		FinishedTs: 150,
		Type:       byte(model.ActionAddColumn),
		SchemaName: "test",
		TableName:  "t1",
		Query:      "ALTER TABLE test.t1 ADD COLUMN c INT",
	}
	ddl150.AddPostFlushFunc(record("t1:ddl@150"))
	for _, e := range []event.Event{
		newDML(1, t1Info, 150, common.RowTypeInsert, "t1:insert@150"),
		newDML(1, t1Info, 150, common.RowTypeDelete, "t1:delete@150"),
		ddl150,
		newDML(1, t1Info, 160, common.RowTypeInsert, "t1:insert@160"),
		newDML(2, t2Info, 130, common.RowTypeInsert, "t2:insert@130"),
	} {
		c.acceptEvent(e, &source.Payload{})
	}

	c.advanceWatermark(140, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t2:insert@130"}, flushed)
	require.Equal(t, uint64(140), w.Checkpoint())

	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t2:insert@130", "t1:delete@150", "t1:insert@150", "t1:ddl@150"}, flushed)
	require.Equal(t, uint64(150), w.Checkpoint())

	c.advanceWatermark(160, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t2:insert@130", "t1:delete@150", "t1:insert@150", "t1:ddl@150", "t1:insert@160"}, flushed)
	require.Equal(t, uint64(160), w.Checkpoint())
	require.Empty(t, c.readyHeap)
	require.Empty(t, c.gatedHeap)
	require.Empty(t, c.pendingDML)
}

func TestConductorPerTableDDLBlocking(t *testing.T) {
	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	t3 := newTestSchemaTableInfo("db2", 3, "t3", 100, "id", "v")

	c, w, rec := newRecordedConductor(t, 0, true)

	// Table scope: ALTER db1.t1@100 blocks only t1@120, leaving db1.t2@120 and db2.t3@80 unblocked.
	alterT1 := newAlterTableDDL("db1", "t1", 1, 100)
	c.acceptEvent(alterT1, &source.Payload{})
	c.acceptEvent(newCreateTableDDL("db1", "t4", 150), &source.Payload{})
	c.acceptEvent(newInsertDML(t1, 120, 1, 2), &source.Payload{})
	c.acceptEvent(newInsertDML(t2, 120, 1, 2), &source.Payload{})
	c.acceptEvent(newInsertDML(t3, 80, 1, 2), &source.Payload{})
	require.Negative(t, c.pendingDML[1].heapIndex)
	require.GreaterOrEqual(t, c.pendingDML[2].heapIndex, 0)

	c.advanceWatermark(160, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{
		"t1:ddl@100",
		"t4:ddl@150",
		"t3:dml@80#1",
		"t1:dml@120#1",
		"t2:dml@120#1",
	}, rec.snapshot())

	// DB scope: DROP DATABASE db1@200 blocks db1.t2@210 while leaving db2.t3@210 unblocked.
	rec.reset()
	dropDB1 := newSchemaDDL(model.ActionDropSchema, "db1", 200)
	c.acceptEvent(dropDB1, &source.Payload{})
	c.acceptEvent(newInsertDML(t2, 210, 1, 2), &source.Payload{})
	c.acceptEvent(newInsertDML(t3, 210, 1, 2), &source.Payload{})
	require.Negative(t, c.pendingDML[2].heapIndex)
	require.GreaterOrEqual(t, c.pendingDML[3].heapIndex, 0)

	// Global scope: CREATE VIEW (InfluenceTypeAll) blocks all tables including db2.t3.
	c.acceptEvent(newCreateViewDDL("db1", "v1", 250), &source.Payload{})
	require.True(t, c.rowBlockedByDDL(t3.TableName.TableID, queuedDML{commitTs: 260, event: newInsertDML(t3, 260, 1, 2)}))

	c.advanceWatermark(300, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, uint64(300), w.Checkpoint())
	require.Empty(t, c.pendingDML)
	require.Empty(t, c.pendingDDL)
}

func TestConductorFlushUnblockedWithoutWatermark(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 2, false)

	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	t3 := newTestSchemaTableInfo("db1", 3, "t3", 210, "id", "v")

	// With W == 0, independent CREATEs and unblocked DMLs flush while ALTER waits on watermark.
	alterT1 := newAlterTableDDL("db1", "t1", 1, 200)
	c.acceptEvent(alterT1, &source.Payload{Partition: 0})
	c.acceptEvent(newCreateTableDDL("db1", "t3", 210), &source.Payload{Partition: 0})
	c.acceptEvent(newInsertDML(t1, 180, 1, 2), &source.Payload{Partition: 0})
	c.acceptEvent(newInsertDML(t1, 250, 1, 2), &source.Payload{Partition: 1})
	c.acceptEvent(newInsertDML(t2, 250, 1, 2), &source.Payload{Partition: 1})
	c.acceptEvent(newInsertDML(t3, 260, 1, 2), &source.Payload{Partition: 1})

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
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
	require.NoError(t, w.Drain(t.Context()))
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

	h := newSimpleTestConductor(t, 2)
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
		&source.Payload{Partition: 0, Offset: 1, Value: bootMsg.Value},
		&source.Payload{Partition: 0, Offset: 2, Value: val100},
	)
	require.GreaterOrEqual(t, c.pendingDML[1].heapIndex, 0)

	h.acceptPayloads(t, &source.Payload{Partition: 1, Offset: 1, Value: val360})
	require.Equal(t, uint64(360), c.waiting.minTs)
	require.Negative(t, c.pendingDML[1].heapIndex)

	// Advancing watermarks past waiting ts (380 >= 360): effectiveWatermark/ReleasedWatermark cap at 359
	// and buffered t1@100 keeps checkpoint < 100.
	c.advanceWatermark(380, 0)
	c.advanceWatermark(380, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, uint64(359), c.effectiveWatermark())
	require.Equal(t, uint64(359), h.group.Schemas().ReleasedWatermark())
	require.Less(t, w.Checkpoint(), uint64(100))

	// Wake with ALTER@350 and advance watermark past 360: all buffered/woken rows flush with zero drops.
	h.acceptPayloads(t, &source.Payload{Partition: 1, Offset: 2, Value: alterMsg.Value})
	require.Zero(t, c.waiting.count)
	require.Zero(t, c.waiting.minTs)
	c.advanceWatermark(400, 0)
	c.advanceWatermark(400, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))

	writtenRows, droppedRows := w.Stats()
	require.Equal(t, int64(2), writtenRows)
	require.Zero(t, droppedRows)
	require.Equal(t, []string{"t1:dml@100#1", "t1:ddl@350", "t1:dml@360#1"}, rec.snapshot())
	require.Equal(t, uint64(400), w.Checkpoint())
	require.Zero(t, c.bufferedBytes)
}

func TestConductorFastFlushPerTablePruneAndGatedTables(t *testing.T) {
	canFastFlush := func(info *common.TableInfo, _ int32) bool {
		// Model index-value(PK): fast-flush multi-partition db1.t1 while gating db1.t2.
		return info == nil || info.GetSchemaName() != "db1" || info.GetTableName() != "t2"
	}
	c := New(newMockReader(t, 2), codecCommon.NewTableInfoProvider(), nil, 0, canFastFlush)
	w, rec := newRecordingWriter(t)

	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	c.advanceWatermark(100, 0)
	c.advanceWatermark(100, 1)

	// Multi-partition fast-flush t1 flushes immediately on both P0 and P1 while gated t2 waits on W=100.
	c.acceptEvent(newInsertDML(t1, 150, 1, 10), &source.Payload{Partition: 0})
	c.acceptEvent(newInsertDML(t1, 200, 2, 20), &source.Payload{Partition: 1})
	c.acceptEvent(newInsertDML(t2, 250, 3, 30), &source.Payload{Partition: 0})

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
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
	c.acceptEvent(newInsertDML(t1, 180, 9, 90), &source.Payload{Partition: 1})
	c.advanceWatermark(250, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:dml@180#1", "t2:dml@250#1"}, rec.snapshot())
}

func TestConductorRenameClearsTableSource(t *testing.T) {
	c := New(newMockReader(t, 2), codecCommon.NewTableInfoProvider(), nil, 0, nil)
	w, rec := newRecordingWriter(t)

	oldInfo := newTestSchemaTableInfo("test", 1, "t1", 100, "id", "v")
	newInfo := newTestSchemaTableInfo("test", 1, "t2", 200, "id", "v")

	c.acceptEvent(newInsertDML(oldInfo, 100, 1, 10), &source.Payload{Partition: 1})
	c.advanceWatermark(150, 0)
	c.advanceWatermark(150, 1)
	require.NoError(t, c.flush(t.Context(), w))

	renameDDL := &event.DDLEvent{
		FinishedTs: 200,
		Type:       byte(model.ActionRenameTable),
		SchemaName: "test",
		TableName:  "t2",
		Query:      "RENAME TABLE test.t1 TO test.t2",
		BlockedTables: &event.InfluencedTables{
			InfluenceType: event.InfluenceTypeNormal,
			TableIDs:      []int64{1},
		},
	}
	c.acceptEvent(renameDDL, &source.Payload{Partition: 0})
	c.advanceWatermark(200, 0)
	c.advanceWatermark(500, 1)
	require.NoError(t, c.flush(t.Context(), w))

	// Renamed DML@250 on P0 must not be dropped by P1's stale watermark.
	c.acceptEvent(newInsertDML(newInfo, 250, 2, 20), &source.Payload{Partition: 0})
	require.NoError(t, c.flush(t.Context(), w))

	require.Equal(t, []string{"t1:dml@100#1", "t2:ddl@200", "t2:dml@250#1"}, rec.snapshot())
}

func TestConductorPacingHysteresis(t *testing.T) {
	c, mp := newPacedConductor(t, 3, codecCommon.NewTableInfoProvider(), nil)
	w := startBlackholeWriter(t)
	defer func() {
		require.NoError(t, w.Drain(t.Context()))
	}()

	gomock.InOrder(
		mp.EXPECT().Pause([]int32{0, 2}).Times(1),
		mp.EXPECT().Resume([]int32{0, 2}).Times(1),
	)

	// P0=200 > min(100), P2 tied at 100: both pause at pausePendingBytes.
	c.advanceWatermark(200, 0)
	c.advanceWatermark(100, 1)
	c.advanceWatermark(100, 2)
	c.bufferedBytes = pausePendingBytes
	c.syncPacer(w)
	require.Equal(t, []bool{true, false, true}, c.pacer.paused)

	// Hysteresis keeps throttling above resumeBytes and clears at resumeBytes.
	c.bufferedBytes = c.pacer.resumeBytes + 1
	c.pacer.sync(c.bufferedBytes, c.waiting.maxTs)
	require.True(t, c.pacer.throttling)

	c.bufferedBytes = c.pacer.resumeBytes
	c.pacer.sync(c.bufferedBytes, c.waiting.maxTs)
	require.False(t, c.pacer.throttling)
	require.Zero(t, c.pacer.pausedCount())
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
		Value: row,
		File: &source.File{
			TableID:         1,
			Schema:          schema,
			MultiDispatcher: true,
		},
	}}))
	f := <-group.Output()
	require.NoError(t, f.Ready(t.Context()))
	require.Nil(t, f.Payload.File)
	require.Equal(t, int64(1), f.MultiDispatcherTableID)

	c, w, rec := newRecordedConductor(t, 0, false)
	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	c.acceptEvent(newCreateTableDDL("db1", "t1", 120), &source.Payload{})
	c.acceptEvent(newInsertDML(t1, 140, 1, 1), &source.Payload{})
	c.acceptEvent(newInsertDML(t2, 160, 2, 2), &source.Payload{})
	require.True(t, c.canFastFlushDDL())

	c.accept(f)
	require.True(t, c.canFastFlushDDL())
	_, gated := c.gatedTables[1]
	require.True(t, gated)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:ddl@120", "t2:dml@160#1"}, rec.snapshot())

	rec.reset()
	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:dml@140#1", "t1:dml@150#1"}, rec.snapshot())
}

func TestConductorRunAdvancesCheckpointWhenIdle(t *testing.T) {
	t1Info := newTestTableInfo(1, "t1", 100, "id", "v")
	dml1 := newInsertDML(t1Info, 100, 1, 10)

	h := newSimpleTestConductor(t, 1)
	bootMsg, err := h.enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1Info))
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, h.enc, dml1, 100)
	resolvedMsg, err := h.enc.EncodeCheckpointEvent(100)
	require.NoError(t, err)

	w := startBlackholeWriter(t)
	runCtx, cancel := context.WithCancel(t.Context())
	conductorDone := make(chan error, 1)
	go func() {
		conductorDone <- h.c.Start(runCtx, h.group.Output(), w)
	}()

	acked := make(chan struct{}, 1)
	h.c.confirm.acker = &testAckerReader{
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
		{Partition: 0, Offset: 1, Value: bootMsg.Value, Confirmable: true, AckPos: source.AckPosition{Partition: 0, Offset: 1}},
		{Partition: 0, Offset: 2, Value: dmlVal, Confirmable: true, AckPos: source.AckPosition{Partition: 0, Offset: 2}},
		{Partition: 0, Offset: 3, Value: resolvedMsg.Value, Confirmable: true, AckPos: source.AckPosition{Partition: 0, Offset: 3}},
	}))

	<-acked
	cancel()
	require.ErrorIs(t, <-conductorDone, context.Canceled)
	require.Equal(t, uint64(100), w.Checkpoint())
}
