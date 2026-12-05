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
	"time"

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

type mockNotifierReader struct {
	*sourcemock.MockReader
	*sourcemock.MockSchemaNotifier
}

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
	if commitTs < 10 {
		dml.StartTs = commitTs
	}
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

func newPooledRow(
	info *common.TableInfo,
	commitTs uint64,
	rowType common.RowType,
	released *atomic.Int64,
	rows ...[]int64,
) *event.DMLEvent {
	chk, rel := codecCommon.NewRowsChunk(info.GetFieldSlice(), len(rows))
	rowTypes := make([]common.RowType, 0, len(rows))
	for _, vals := range rows {
		for col, v := range vals {
			chk.AppendInt64(col, v)
		}
		rowTypes = append(rowTypes, rowType)
	}
	startTs := commitTs - 5
	if commitTs < 5 {
		startTs = commitTs
	}
	dml := event.NewDMLEvent(common.DispatcherID{}, info.TableName.TableID, startTs, commitTs, info)
	dml.Rows = chk
	dml.RowTypes = rowTypes
	dml.Length = 1
	dml.AddPostFlushFunc(func() {
		if released != nil {
			released.Add(1)
		}
		rel()
	})
	return dml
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
	c := New(newMockReader(t, partitions), codecCommon.NewTableInfoProvider(), nil, 0)
	if gated {
		c.RequireWatermarkGate()
	}
	w, rec := newRecordingWriter(t)
	return c, w, rec
}

func newPacedConductor(
	t *testing.T,
	partitions int32,
	schemas *codecCommon.TableInfoProvider,
	decoder *decode.Group,
) (*Conductor, *sourcemock.MockPauser) {
	return newPacedConductorWithPause(t, partitions, schemas, decoder, 0)
}

func newPacedConductorWithPause(
	t *testing.T,
	partitions int32,
	schemas *codecCommon.TableInfoProvider,
	decoder *decode.Group,
	pauseBytes int64,
) (*Conductor, *sourcemock.MockPauser) {
	t.Helper()
	ctrl := gomock.NewController(t)
	mr := sourcemock.NewMockReader(ctrl)
	mr.EXPECT().Partitions().Return(partitions).AnyTimes()
	mp := sourcemock.NewMockPauser(ctrl)
	return New(mockPauserReader{MockReader: mr, MockPauser: mp}, schemas, decoder, pauseBytes), mp
}

type simpleTestHarness struct {
	c     *Conductor
	group *decode.Group
	enc   codecCommon.EventEncoder
}

func newSimpleTestConductor(t *testing.T, partitions int32, validator source.Validator) *simpleTestHarness {
	t.Helper()
	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)
	group := startSimpleGroup(t, cfg, validator)
	return &simpleTestHarness{
		c:     New(newMockReader(t, partitions), group.Schemas(), group, 0),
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

func startDecodeGroup(t *testing.T, rawURI string, cfg *codecCommon.Config, validator source.Validator) *decode.Group {
	t.Helper()
	upstreamURI, err := url.Parse(rawURI)
	require.NoError(t, err)
	group := decode.NewGroup(t.Context(), decode.Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
		Validator:     validator,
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

func startSimpleGroup(t *testing.T, cfg *codecCommon.Config, validator source.Validator) *decode.Group {
	t.Helper()
	return startDecodeGroup(t, "kafka://127.0.0.1:9092/topic", cfg, validator)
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

func TestConductorPositionsNonMonotonicIdleAndBoundedMemory(t *testing.T) {
	c := New(newMockReader(t, 2), codecCommon.NewTableInfoProvider(), nil, 0)

	// Partition 0: larger CommitTs (500) followed by smaller CommitTs (150).
	var acked0 atomic.Int64

	acceptAndRecord := func(e event.Event, payload *source.Payload) {
		marker := c.accept(&decode.Future{
			Events:  []event.Event{e},
			Payload: payload,
		})
		c.recordPosition(marker, payload)
	}

	dmlHigh := &event.DMLEvent{CommitTs: 500, PhysicalTableID: 1}
	acceptAndRecord(dmlHigh, &source.Payload{
		Partition: 0,
		Offset:    1,
		Ack: func(context.Context) error {
			acked0.Store(1)
			return nil
		},
	})

	dmlLow := &event.DMLEvent{CommitTs: 150, PhysicalTableID: 1}
	acceptAndRecord(dmlLow, &source.Payload{
		Partition: 0,
		Offset:    2,
		Ack: func(context.Context) error {
			acked0.Store(2)
			return nil
		},
	})

	// Partition 1: idle partition receives only ResolvedEvent.
	var acked1 atomic.Int64
	acceptAndRecord(&event.ResolvedEvent{ResolvedTs: 200}, &source.Payload{
		Partition: 1,
		Offset:    10,
		Ack: func(context.Context) error {
			acked1.Store(10)
			return nil
		},
	})

	confirm := func(checkpoint uint64) {
		c.ackPositions(t.Context(), checkpoint)
	}

	// At checkpoint 200, Partition 0 must NOT skip past through=500 to ack offset 2.
	// Partition 1's idle resolved payload (through=0 <= 200) must ack offset 10.
	confirm(200)
	require.Equal(t, int64(0), acked0.Load())
	require.Equal(t, int64(10), acked1.Load())

	// At checkpoint 500, Partition 0 acks offset 2 and clears its slice.
	confirm(500)
	require.Equal(t, int64(2), acked0.Load())
	require.Empty(t, c.positions[0])

	// Repeated enqueue + partial confirm keeps slice capacity bounded.
	for i := uint64(1); i <= 2000; i++ {
		acceptAndRecord(&event.DMLEvent{CommitTs: 1000 + i, PhysicalTableID: 1}, &source.Payload{
			Partition: 0,
			Ack: func(context.Context) error {
				return nil
			},
		})
		if i%10 == 0 {
			confirm(1000 + i - 1)
			require.Less(t, cap(c.positions[0]), 256)
		}
	}
	confirm(5000)
	require.Empty(t, c.positions[0])

	// Consecutive positions sharing through coalesce unless tail is already covered by checkpoint.
	var coalesced int
	acceptAndRecord(&event.DMLEvent{CommitTs: 200, PhysicalTableID: 1}, &source.Payload{
		Partition: 1,
		Ack: func(context.Context) error {
			coalesced = 1
			return nil
		},
	})
	acceptAndRecord(&event.DMLEvent{CommitTs: 150, PhysicalTableID: 1}, &source.Payload{
		Partition: 1,
		Ack: func(context.Context) error {
			coalesced = 2
			return nil
		},
	})
	require.Len(t, c.positions[1], 1)

	c.observeCheckpoint(200)
	acceptAndRecord(&event.DMLEvent{CommitTs: 200, PhysicalTableID: 1}, &source.Payload{
		Partition: 1,
		Ack: func(context.Context) error {
			coalesced = 3
			return nil
		},
	})
	require.Len(t, c.positions[1], 2)
	confirm(200)
	require.Equal(t, 3, coalesced)
}

func TestDDLBarrierScopeRenameAndExchange(t *testing.T) {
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

	renameTables := &event.DDLEvent{
		Type:       byte(model.ActionRenameTables),
		SchemaName: "test",
		TableName:  "t3",
		Query:      "RENAME TABLE test.t1 TO test.t3, test.t2 TO test.t4",
	}
	setDDLTableNames(renameTables)
	require.ElementsMatch(t, []event.SchemaTableName{
		{SchemaName: "test", TableName: "t3"},
		{SchemaName: "test", TableName: "t1"},
		{SchemaName: "test", TableName: "t2"},
		{SchemaName: "test", TableName: "t4"},
	}, ddlProcessedTables(renameTables))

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
}

func TestConductorUnifiedWatermarkGateRowOrderAndHeapBlocking(t *testing.T) {
	c := New(newMockReader(t, 0), codecCommon.NewTableInfoProvider(), nil, 0)
	c.RequireWatermarkGate()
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
	for _, tc := range []struct {
		e event.Event
	}{
		{newDML(1, t1Info, 150, common.RowTypeInsert, "t1:insert@150")},
		{newDML(1, t1Info, 150, common.RowTypeDelete, "t1:delete@150")},
		{ddl150},
		{newDML(1, t1Info, 160, common.RowTypeInsert, "t1:insert@160")},
		{newDML(2, t2Info, 130, common.RowTypeInsert, "t2:insert@130")},
	} {
		c.acceptEvent(tc.e, &source.Payload{})
	}

	c.advanceWatermark(140, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t2:insert@130"}, flushed)
	require.Equal(t, uint64(140), w.Checkpoint())
	require.Len(t, c.readyHeap, 1)
	require.Equal(t, len(c.readyHeap), len(c.pendingDML))

	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t2:insert@130", "t1:delete@150", "t1:insert@150", "t1:ddl@150"}, flushed)
	require.Equal(t, uint64(150), w.Checkpoint())
	require.Len(t, c.readyHeap, 1)
	require.Equal(t, len(c.readyHeap), len(c.pendingDML))

	c.advanceWatermark(160, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t2:insert@130", "t1:delete@150", "t1:insert@150", "t1:ddl@150", "t1:insert@160"}, flushed)
	require.Equal(t, uint64(160), w.Checkpoint())
	require.Empty(t, c.readyHeap)
	require.Empty(t, c.pendingDML)
}

func TestConductorEffectiveWatermarkPendingDecode(t *testing.T) {
	t1Info := newTestTableInfo(1, "t1", 100, "id", "v")
	dml1 := newInsertDML(t1Info, 100, 1, 10)

	h := newSimpleTestConductor(t, 2, nil)
	c, enc := h.c, h.enc

	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1Info))
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, enc, dml1, 200)

	w, rec := newRecordingWriter(t)

	dml250 := newInsertDML(t1Info, 250, 2, 20)

	// Pending Simple DML at CommitTs=200 must cap effectiveW at 199 even when W=300.
	require.Equal(t, uint64(200), h.acceptPayloads(t, &source.Payload{Partition: 0, Offset: 1, Value: dmlVal}))

	require.Equal(t, 1, c.waitingCount)
	require.Equal(t, uint64(200), c.minWaitingTs)

	c.accept(&decode.Future{
		Payload: &source.Payload{Partition: 0, Offset: 2},
		Events: []event.Event{
			newAlterTableDDL("test", "t1", 0, 220),
			dml250,
			&event.ResolvedEvent{ResolvedTs: 300},
		},
	})
	c.accept(&decode.Future{
		Payload: &source.Payload{Partition: 1, Offset: 1},
		Events:  []event.Event{&event.ResolvedEvent{ResolvedTs: 300}},
	})

	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, uint64(199), c.effectiveWatermark())
	require.Equal(t, uint64(199), h.group.Schemas().ReleasedWatermark())
	require.Empty(t, rec.snapshot())
	require.Equal(t, uint64(199), w.Checkpoint())

	// Bootstrap wakes waiting DML in conductor, freeing effectiveW and checkpoint to 300.
	h.acceptPayloads(t, &source.Payload{Partition: 1, Offset: 2, Value: bootMsg.Value})
	require.Zero(t, c.waitingCount)
	require.Zero(t, c.minWaitingTs)
	q := c.pendingDML[t1Info.TableName.TableID]
	require.NotNil(t, q)
	require.Len(t, q.entries, 2)
	require.Equal(t, uint64(200), q.entries[0].commitTs)
	require.Equal(t, uint64(250), q.entries[1].commitTs)

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	writtenRows, droppedRows := w.Stats()
	require.Equal(t, int64(2), writtenRows)
	require.Zero(t, droppedRows)
	require.Equal(t, uint64(300), c.effectiveWatermark())
	require.Equal(t, uint64(300), h.group.Schemas().ReleasedWatermark())
	require.Equal(t, []string{"t1:dml@200#1", "t1:ddl@220", "t1:dml@250#1"}, rec.snapshot())
	require.Equal(t, uint64(300), w.Checkpoint())
	require.Zero(t, c.bufferedBytes)
}

func TestConductorBlockedTableReentersReadyHeapAndCreateTableLike(t *testing.T) {
	ctrl := gomock.NewController(t)
	notifier := sourcemock.NewMockSchemaNotifier(ctrl)
	gomock.InOrder(
		notifier.EXPECT().MarkProcessed([]event.SchemaTableName{{SchemaName: "test", TableName: "t1"}}, uint64(150)).Times(1),
		notifier.EXPECT().MarkProcessed([]event.SchemaTableName{{SchemaName: "test", TableName: "t2"}}, uint64(200)).Times(1),
	)
	mockReader := sourcemock.NewMockReader(ctrl)
	mockReader.EXPECT().Partitions().Return(int32(0)).AnyTimes()
	reader := mockNotifierReader{
		MockReader:         mockReader,
		MockSchemaNotifier: notifier,
	}
	c := New(reader, codecCommon.NewTableInfoProvider(), nil, 0)
	c.RequireWatermarkGate()
	w := startBlackholeWriter(t)

	t1Info := common.WrapTableInfo("test", &model.TableInfo{ID: 1, Name: ast.NewCIStr("t1")})
	var mu sync.Mutex
	var flushed []string
	record := func(label string) func() {
		return func() {
			mu.Lock()
			flushed = append(flushed, label)
			mu.Unlock()
		}
	}
	newDML := func(commitTs uint64, label string) *event.DMLEvent {
		dml := &event.DMLEvent{
			PhysicalTableID: 1,
			CommitTs:        commitTs,
			TableInfo:       t1Info,
			Rows:            chunk.NewChunkWithCapacity(nil, 0),
			RowTypes:        []common.RowType{common.RowTypeInsert},
			Length:          1,
		}
		dml.AddPostFlushFunc(record(label))
		return dml
	}

	// Queue ALTER@150 and DML@160 first so t1 stays blocked, then deliver an earlier DML@140.
	ddl150 := &event.DDLEvent{
		FinishedTs: 150,
		Type:       byte(model.ActionAddColumn),
		SchemaName: "test",
		TableName:  "t1",
		Query:      "ALTER TABLE test.t1 ADD COLUMN c INT",
	}
	ddl150.AddPostFlushFunc(record("t1:ddl@150"))
	c.acceptEvent(ddl150, &source.Payload{})
	c.acceptEvent(newDML(160, "t1:dml@160"), &source.Payload{})
	require.Empty(t, c.readyHeap)
	require.Len(t, c.pendingDML, 1)
	require.Negative(t, c.pendingDML[1].heapIndex)

	c.acceptEvent(newDML(140, "t1:dml@140"), &source.Payload{})
	require.Len(t, c.readyHeap, 1)
	require.GreaterOrEqual(t, c.pendingDML[1].heapIndex, 0)

	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:dml@140", "t1:ddl@150"}, flushed)

	// CREATE TABLE ... LIKE ... fences both tables while marking only the created table processed.
	createLike := &event.DDLEvent{
		FinishedTs: 200,
		Type:       byte(model.ActionCreateTable),
		SchemaName: "test",
		TableName:  "t2",
		Query:      "CREATE TABLE test.t2 LIKE test.t1",
	}
	createLike.AddPostFlushFunc(record("t2:create_like@200"))
	c.acceptEvent(createLike, &source.Payload{})
	require.Equal(t, []event.SchemaTableName{
		{SchemaName: "test", TableName: "t2"},
		{SchemaName: "test", TableName: "t1"},
	}, createLike.BlockedTableNames)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:dml@140", "t1:ddl@150"}, flushed)

	c.advanceWatermark(200, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:dml@140", "t1:ddl@150", "t1:dml@160", "t2:create_like@200"}, flushed)
}

func TestConductorWaitsWatermarkForOutOfOrderCreateDDLs(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 2, true)

	// Partition 0 delivers CREATE TABLE@120 before partition 1 delivers CREATE DATABASE@100.
	c.acceptEvent(newCreateTableDDL("test", "t", 120), &source.Payload{Partition: 0})
	c.advanceWatermark(120, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, rec.snapshot())

	c.acceptEvent(newSchemaDDL(model.ActionCreateSchema, "test", 100), &source.Payload{Partition: 1})
	c.advanceWatermark(120, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"test:ddl@100", "t:ddl@120"}, rec.snapshot())
	require.Empty(t, c.pendingDDL)
}

func TestConductorFlushDrainsWholeCommitTsGroupAndPreservesRoundBoundForZeroTs(t *testing.T) {
	var flushedCount atomic.Int32
	var mu sync.Mutex
	var drainedOrder []int64

	c := New(newMockReader(t, 0), codecCommon.NewTableInfoProvider(), nil, 0)
	w := startBlackholeWriter(t)

	t1Info := common.WrapTableInfo("test", &model.TableInfo{ID: 1, Name: ast.NewCIStr("t1")})
	t2Info := common.WrapTableInfo("test", &model.TableInfo{ID: 2, Name: ast.NewCIStr("t2")})
	newDML := func(tableID int64, info *common.TableInfo, commitTs uint64, rt common.RowType) *event.DMLEvent {
		dml := &event.DMLEvent{
			PhysicalTableID: tableID,
			CommitTs:        commitTs,
			TableInfo:       info,
			Rows:            chunk.NewChunkWithCapacity(nil, 0),
			RowTypes:        []common.RowType{rt},
			Length:          1,
		}
		dml.AddPostFlushFunc(func() {
			flushedCount.Add(1)
			if commitTs == 100 {
				mu.Lock()
				drainedOrder = append(drainedOrder, tableID)
				mu.Unlock()
			}
		})
		return dml
	}

	// Queue roundRows+5 rows for t1@100 and 2 rows for t2@100 (both with Delete & Insert).
	t1GroupRows := roundRows + 5
	c.acceptEvent(newDML(1, t1Info, 100, common.RowTypeDelete), &source.Payload{})
	for i := 1; i < t1GroupRows; i++ {
		c.acceptEvent(newDML(1, t1Info, 100, common.RowTypeInsert), &source.Payload{})
	}
	c.acceptEvent(newDML(2, t2Info, 100, common.RowTypeInsert), &source.Payload{})
	c.acceptEvent(newDML(2, t2Info, 100, common.RowTypeDelete), &source.Payload{})

	c.advanceWatermark(100, 0)
	ddlIdx, first := c.nextReady()
	require.Equal(t, -1, ddlIdx)
	require.NotNil(t, first)
	require.Equal(t, int64(1), first.tableID)

	// Entire t1@100 group (including rows past roundRows) must drain together before t2@100.
	drainedRows, _ := c.drainTransaction(first, w)
	require.Equal(t, t1GroupRows, drainedRows)
	require.Nil(t, c.pendingDML[1])
	require.Len(t, c.pendingDML[2].entries, 2)

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))

	mu.Lock()
	order := slices.Clone(drainedOrder)
	mu.Unlock()
	require.Len(t, order, t1GroupRows+2)
	for i := range t1GroupRows {
		require.Equal(t, int64(1), order[i])
	}
	require.Equal(t, int64(2), order[t1GroupRows])
	require.Equal(t, int64(2), order[t1GroupRows+1])
	require.Equal(t, int32(t1GroupRows+2), flushedCount.Load())

	// CommitTs == 0 rows must drain singly inside round bounds instead of all at once.
	flushedCount.Store(0)
	zeroRows := roundRows + 10
	for range zeroRows {
		c.acceptEvent(newDML(1, t1Info, 0, common.RowTypeInsert), &source.Payload{})
	}
	ddlIdx, zeroFirst := c.nextReady()
	require.Equal(t, -1, ddlIdx)
	require.NotNil(t, zeroFirst)
	drainedZero, _ := c.drainTransaction(zeroFirst, w)
	require.Equal(t, 1, drainedZero)
	require.Len(t, c.pendingDML[1].entries, zeroRows-1)

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, int32(zeroRows), flushedCount.Load())
}

func TestConductorSimpleCrossPartitionWakeupAndPrePostSchema(t *testing.T) {
	preT1Info := newTestTableInfo(1, "t1", 100, "id", "v")
	postT1Info := newTestTableInfo(1, "t1", 200, "id", "v", "c")
	t2Info := newTestTableInfo(2, "t2", 60, "id", "v")
	preDML := newInsertDML(preT1Info, 100, 1, 10)
	postDML := newInsertDML(postT1Info, 200, 2, 20, 30)
	t2DML := newInsertDML(t2Info, 60, 3, 30)
	alterDDL := newAlterTableDDL("test", "t1", postT1Info.TableName.TableID, 200)
	alterDDL.TableInfo = postT1Info
	alterDDL.MultipleTableInfos = []*common.TableInfo{postT1Info, preT1Info}

	ctrl := gomock.NewController(t)
	validator := sourcemock.NewMockValidator(ctrl)
	var (
		mu     sync.Mutex
		checks = make(map[uint64][2]int64)
	)
	const (
		t1PreCount = 150
		t2Count    = 2
	)
	validator.EXPECT().CheckDML(gomock.Any(), gomock.Any(), gomock.Any()).Do(
		func(dml *event.DMLEvent, partition int32, offset int64) {
			mu.Lock()
			checks[dml.CommitTs] = [2]int64{int64(partition), offset}
			mu.Unlock()
		},
	).Times(t1PreCount + 1 + t2Count)

	h := newSimpleTestConductor(t, 4, validator)
	c, enc := h.c, h.enc
	w := startBlackholeWriter(t)

	preVal := encodeSimpleRow(t, enc, preDML, 180)
	postVal := encodeSimpleRow(t, enc, postDML, 210)
	t2Val := encodeSimpleRow(t, enc, t2DML, 190)

	alterMsg, err := enc.EncodeDDLEvent(alterDDL)
	require.NoError(t, err)
	t2BootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t2Info))
	require.NoError(t, err)

	var payloads []*source.Payload
	for i := range t1PreCount {
		payloads = append(payloads, &source.Payload{
			Partition: 0,
			Offset:    int64(10 + i),
			Value:     preVal,
		})
	}
	payloads = append(payloads, &source.Payload{
		Partition: 1,
		Offset:    20,
		Value:     postVal,
	})
	for i := range t2Count {
		payloads = append(payloads, &source.Payload{
			Partition: 2,
			Offset:    int64(200 + i),
			Value:     t2Val,
		})
	}

	addErr := make(chan error, 1)
	go func() {
		addErr <- h.group.Add(t.Context(), payloads)
	}()
	for range len(payloads) {
		f := <-h.group.Output()
		require.NoError(t, f.Ready(t.Context()))
		c.accept(f)
	}
	require.NoError(t, <-addErr)
	require.Equal(t, t1PreCount+1+t2Count, c.waitingCount)
	require.Equal(t, uint64(180), c.minWaitingTs)

	// Out-of-order Bootstrap(t2) wakes only t2 waiters while t1 stays parked at minWaitingTs=180.
	h.acceptPayloads(t, &source.Payload{Partition: 3, Offset: 1, Value: t2BootMsg.Value})
	require.Equal(t, t1PreCount+1, c.waitingCount)
	require.Equal(t, uint64(180), c.minWaitingTs)

	// ALTER wakes both PreTableSchema (t1@180) and post-DDL (t1@210) waiters with original partition/offset.
	h.acceptPayloads(t, &source.Payload{Partition: 3, Offset: 2, Value: alterMsg.Value})
	require.Empty(t, c.waiting)
	require.Zero(t, c.waitingCount)
	require.Zero(t, c.minWaitingTs)

	mu.Lock()
	require.Equal(t, [2]int64{0, 10 + t1PreCount - 1}, checks[180])
	require.Equal(t, [2]int64{1, 20}, checks[210])
	require.Equal(t, [2]int64{2, 201}, checks[190])
	mu.Unlock()

	for p := range int32(4) {
		c.advanceWatermark(250, p)
	}
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, uint64(250), w.Checkpoint())
	require.Zero(t, c.bufferedBytes)
}

func TestConductorDDLWakesAllMultipleTableInfos(t *testing.T) {
	d1Info := newTestTableInfo(1, "t1", 100, "id", "v")
	d2Info := newTestTableInfo(2, "t2", 200, "id", "v")
	d3Info := newTestTableInfo(3, "t3", 300, "id", "v")
	d3DML := newInsertDML(d3Info, 310, 1, 10)

	h := newSimpleTestConductor(t, 1, nil)
	c := h.c
	dmlVal := encodeSimpleRow(t, h.enc, d3DML, 310)
	h.acceptPayloads(t, &source.Payload{Partition: 0, Offset: 1, Value: dmlVal})
	require.Equal(t, 1, c.waitingCount)
	require.Equal(t, uint64(310), c.minWaitingTs)

	// DDL carries three tables; the 3rd table in MultipleTableInfos must still wake t3's waiting DML.
	c.acceptEvent(&event.DDLEvent{
		FinishedTs:         300,
		SchemaName:         "test",
		TableName:          "t1",
		Query:              "DROP TABLE test.t1, test.t2, test.t3",
		TableInfo:          d1Info,
		MultipleTableInfos: []*common.TableInfo{d1Info, d2Info, d3Info},
	}, &source.Payload{Partition: 0, Offset: 2})

	require.Empty(t, c.waiting)
	require.Zero(t, c.waitingCount)
	require.Zero(t, c.minWaitingTs)
	c.advanceWatermark(400, 0)
	require.Equal(t, uint64(400), c.effectiveWatermark())
}

func TestConductorRunAdvancesCheckpointWhenAsyncWriterCompletesIdle(t *testing.T) {
	t1Info := newTestTableInfo(1, "t1", 100, "id", "v")
	dml1 := newInsertDML(t1Info, 100, 1, 10)

	h := newSimpleTestConductor(t, 1, nil)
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
	noopAck := func(context.Context) error {
		return nil
	}
	require.NoError(t, h.group.Add(t.Context(), []*source.Payload{
		{
			Partition: 0,
			Offset:    1,
			Value:     bootMsg.Value,
			Ack:       noopAck,
		},
		{
			Partition: 0,
			Offset:    2,
			Value:     dmlVal,
			Ack:       noopAck,
		},
		{
			Partition: 0,
			Offset:    3,
			Value:     resolvedMsg.Value,
			Ack: func(context.Context) error {
				select {
				case acked <- struct{}{}:
				default:
				}
				return nil
			},
		},
	}))

	<-acked
	cancel()
	require.ErrorIs(t, <-conductorDone, context.Canceled)
	require.Equal(t, uint64(100), w.Checkpoint())
}

type mockPauserReader struct {
	*sourcemock.MockReader
	*sourcemock.MockPauser
}

func TestConductorPacingSteadyStateAndThresholdHysteresis(t *testing.T) {
	c, mp := newPacedConductor(t, 3, codecCommon.NewTableInfoProvider(), nil)
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{0, 2}).Times(1),
		mp.EXPECT().Resume([]int32{0, 2}).Times(1),
	)

	// Below pausePendingBytes: even with watermark skew (including minWatermark == 0), no stream is paused.
	c.advanceWatermark(100, 0)
	c.bufferedBytes = pausePendingBytes - 1
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.False(t, c.pacer.throttling)
	require.Zero(t, c.pacer.pausedCount())

	// At pausePendingBytes: only lowest-ID min stream (stream 1 at 0) stays active;
	// ahead stream 0 and tied stream 2 both pause.
	c.bufferedBytes = pausePendingBytes
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.True(t, c.pacer.throttling)
	require.True(t, c.pacer.paused[0])
	require.False(t, c.pacer.paused[1])
	require.True(t, c.pacer.paused[2])
	require.Equal(t, 2, c.pacer.pausedCount())

	// Between c.pacer.resumeBytes and pausePendingBytes: hysteresis keeps throttling active.
	c.bufferedBytes = c.pacer.resumeBytes + 1
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.True(t, c.pacer.throttling)
	require.True(t, c.pacer.paused[0])
	require.True(t, c.pacer.paused[2])

	// At c.pacer.resumeBytes: throttling clears and paused streams resume.
	c.bufferedBytes = c.pacer.resumeBytes
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.False(t, c.pacer.throttling)
	require.False(t, c.pacer.paused[0])
	require.False(t, c.pacer.paused[2])
	require.Zero(t, c.pacer.pausedCount())
}

func TestConductorPacingResumesWhenMinWatermarkCatchesUp(t *testing.T) {
	c, mp := newPacedConductor(t, 2, codecCommon.NewTableInfoProvider(), nil)
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
		mp.EXPECT().Pause([]int32{1}).Times(1),
		mp.EXPECT().Resume([]int32{1}).Times(1),
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
	)
	w := startBlackholeWriter(t)
	defer func() {
		require.NoError(t, w.Drain(t.Context()))
	}()

	info := newTestTableInfo(1, "t1", 100, "id", "v")
	c.acceptEvent(newInsertDML(info, 200, 1, 2), &source.Payload{Partition: 0})
	initialBytes := c.bufferedBytes
	require.Greater(t, initialBytes, int64(0))

	// Simulate high buffered memory while stream 0 leads stream 1 -> stream 0 pauses.
	c.advanceWatermark(100, 1)
	c.advanceWatermark(200, 0)
	c.bufferedBytes = pausePendingBytes
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.True(t, c.pacer.paused[0])

	// While still throttling, stream 1 catches up to 200 -> hands off to lowest-ID tied stream 0.
	c.advanceWatermark(200, 1)
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.False(t, c.pacer.paused[0])
	require.True(t, c.pacer.paused[1])
	require.Equal(t, 1, c.pacer.pausedCount())

	// Stream 0 advances to 300 while still throttling -> stream 1 becomes sole min and resumes.
	c.advanceWatermark(300, 0)
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.True(t, c.pacer.paused[0])
	require.False(t, c.pacer.paused[1])
	require.Equal(t, 1, c.pacer.pausedCount())

	// Flushing buffered DMLs drains memory below resumePendingBytes and resumes stream 0.
	c.bufferedBytes = initialBytes
	require.NoError(t, c.flush(t.Context(), w))
	require.Zero(t, c.bufferedBytes)
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.Zero(t, c.pacer.pausedCount())
}

func TestConductorPacingSerializesAllTiedPartitions(t *testing.T) {
	c, mp := newPacedConductor(t, 3, codecCommon.NewTableInfoProvider(), nil)
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{1, 2}).Times(1),
		mp.EXPECT().Resume([]int32{1}).Times(1),
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{2}).Times(1),
		mp.EXPECT().Pause([]int32{1}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
		mp.EXPECT().Pause([]int32{2}).Times(1),
		mp.EXPECT().Resume([]int32{1, 2}).Times(1),
	)

	c.advanceWatermark(100, 0)
	c.advanceWatermark(100, 1)
	c.advanceWatermark(100, 2)
	c.pacer.sync(pausePendingBytes, 0, 0)
	require.Equal(t, []bool{false, true, true}, c.pacer.paused)

	c.advanceWatermark(200, 0)
	c.pacer.sync(pausePendingBytes, 0, 0)
	require.Equal(t, []bool{true, false, true}, c.pacer.paused)

	c.advanceWatermark(200, 1)
	c.pacer.sync(pausePendingBytes, 0, 0)
	require.Equal(t, []bool{true, true, false}, c.pacer.paused)

	c.advanceWatermark(200, 2)
	c.pacer.sync(pausePendingBytes, 0, 0)
	require.Equal(t, []bool{false, true, true}, c.pacer.paused)

	c.pacer.sync(c.pacer.resumeBytes, 0, 0)
	require.Zero(t, c.pacer.pausedCount())
}

func TestConductorPacingResumesBehindMaxWaitingTs(t *testing.T) {
	c, mp := newPacedConductor(t, 4, codecCommon.NewTableInfoProvider(), nil)
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{0, 1, 2}).Times(1),
		mp.EXPECT().Resume([]int32{1, 2}).Times(1),
	)

	c.advanceWatermark(10, 3)
	c.advanceWatermark(100, 2)
	c.advanceWatermark(300, 1)
	c.advanceWatermark(400, 0)
	c.bufferedBytes = pausePendingBytes
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.True(t, c.pacer.paused[0])
	require.True(t, c.pacer.paused[1])
	require.True(t, c.pacer.paused[2])
	require.False(t, c.pacer.paused[3])

	// Park two Simple DMLs at CommitTs=200 and CommitTs=300: stream 1 at 300
	// (== maxWaitingTs) and stream 2 at 100 resume, while stream 0 at 400 stays paused.
	c.acceptPending([]*simple.PendingMessage{
		{Schema: "test", Table: "t2", SchemaVersion: 200, CommitTs: 200, Bytes: 512},
		{Schema: "test", Table: "t3", SchemaVersion: 300, CommitTs: 300, Bytes: 512},
	}, &source.Payload{Partition: 2, Offset: 1})
	require.Equal(t, uint64(200), c.minWaitingTs)
	require.Equal(t, uint64(300), c.maxWaitingTs)
	c.pacer.sync(c.bufferedBytes, c.maxWaitingTs, 0)
	require.True(t, c.pacer.paused[0])
	require.False(t, c.pacer.paused[1])
	require.False(t, c.pacer.paused[2])
	require.Equal(t, 1, c.pacer.pausedCount())
}

func TestConductorPerTableDDLBlocking(t *testing.T) {
	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	t3 := newTestSchemaTableInfo("db2", 3, "t3", 100, "id", "v")

	t.Run("table scope", func(t *testing.T) {
		c, w, rec := newRecordedConductor(t, 0, true)

		// t1 ALTER@100 blocks t1@120, while unrelated t2@120 and CREATE TABLE t4@150 do not block each other.
		alterT1 := newAlterTableDDL("db1", "t1", 1, 100)
		c.acceptEvent(alterT1, &source.Payload{})
		c.acceptEvent(newCreateTableDDL("db1", "t4", 150), &source.Payload{})
		c.acceptEvent(newInsertDML(t1, 120, 1, 2), &source.Payload{})
		c.acceptEvent(newInsertDML(t2, 120, 1, 2), &source.Payload{})
		c.acceptEvent(newInsertDML(t3, 180, 1, 2), &source.Payload{})

		// At watermark=70: DDL@100 waits for watermark, yet t1@120 is already blocked behind DDL@100
		// while t2@120 and t3@180 remain unblocked in readyHeap.
		c.advanceWatermark(70, 0)
		require.NoError(t, c.flush(t.Context(), w))
		require.NoError(t, w.Drain(t.Context()))
		require.Empty(t, rec.snapshot())
		require.Negative(t, c.pendingDML[1].heapIndex)
		require.GreaterOrEqual(t, c.pendingDML[2].heapIndex, 0)
		require.GreaterOrEqual(t, c.pendingDML[3].heapIndex, 0)

		// Unrelated db2.t3@80 does not block db1.t1:alter@100, so nextReady prioritizes the
		// table-scoped DDL when watermark reaches 100 and leaves checkpoint behind t3@80 until t3@80 flushes.
		c.acceptEvent(newInsertDML(t3, 80, 1, 2), &source.Payload{})
		c.advanceWatermark(100, 0)
		ddlIdx, _ := c.nextReady()
		require.Equal(t, 0, ddlIdx)
		require.Same(t, alterT1, c.popDDLAt(ddlIdx).event)
		require.NoError(t, w.WriteDDL(t.Context(), alterT1))
		c.advanceWriter(w)
		w.SyncCheckpoint()
		require.Equal(t, uint64(79), w.Checkpoint())

		// Flushing drains db2.t3@80 and unblocked t1@120/t2@120 once watermark advances past 150.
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
	})

	t.Run("db and global scope", func(t *testing.T) {
		c, w, rec := newRecordedConductor(t, 0, true)

		// DROP DATABASE db1@200 blocks db1.t2@210, leaving db2.t3@210 unblocked.
		dropDB1 := newSchemaDDL(model.ActionDropSchema, "db1", 200)
		c.acceptEvent(dropDB1, &source.Payload{})
		c.acceptEvent(newInsertDML(t2, 210, 1, 2), &source.Payload{})
		c.acceptEvent(newInsertDML(t3, 210, 1, 2), &source.Payload{})
		require.Negative(t, c.pendingDML[2].heapIndex)
		require.GreaterOrEqual(t, c.pendingDML[3].heapIndex, 0)

		c.acceptEvent(newInsertDML(t3, 190, 1, 2), &source.Payload{})
		c.advanceWatermark(200, 0)
		ddlIdx, _ := c.nextReady()
		require.Equal(t, 0, ddlIdx)
		require.Same(t, dropDB1, c.pendingDDL[ddlIdx].event)

		require.NoError(t, c.flush(t.Context(), w))
		require.NoError(t, w.Drain(t.Context()))
		require.Equal(t, []string{"db1:ddl@200", "t3:dml@190#1"}, rec.snapshot())
		require.Equal(t, uint64(200), w.Checkpoint())

		// CREATE VIEW (InfluenceTypeAll) blocks all tables including db2.t3.
		c.acceptEvent(newCreateViewDDL("db1", "v1", 250), &source.Payload{})
		require.True(t, c.rowBlockedByDDL(t3.TableName.TableID, queuedDML{commitTs: 260, event: newInsertDML(t3, 260, 1, 2)}))

		c.advanceWatermark(300, 0)
		require.NoError(t, c.flush(t.Context(), w))
		require.NoError(t, w.Drain(t.Context()))
		require.Equal(t, uint64(300), w.Checkpoint())
		require.Empty(t, c.pendingDML)
		require.Empty(t, c.pendingDDL)
	})
}

func TestConductorFlushUnblockedWithoutWatermark(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 2, false)

	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 2, "t2", 100, "id", "v")
	t3 := newTestSchemaTableInfo("db1", 3, "t3", 210, "id", "v")

	// Without any resolved watermark (W == 0), independent CREATEs and unblocked DMLs flush immediately.
	c.acceptEvent(newSchemaDDL(model.ActionCreateSchema, "db1", 100), &source.Payload{Partition: 0})
	c.acceptEvent(newCreateTableDDL("db1", "t1", 120), &source.Payload{Partition: 0})
	c.acceptEvent(newInsertDML(t1, 150, 1, 2), &source.Payload{Partition: 0})
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"db1:ddl@100", "t1:ddl@120", "t1:dml@150#1"}, rec.snapshot())
	require.Zero(t, c.effectiveWatermark())
	require.Zero(t, w.Checkpoint())

	// ALTER TABLE db1.t1@200 waits on watermark, yet db1.t1@180, unrelated db1.t2@250, and
	// independent CREATE TABLE db1.t3@210 + db1.t3@260 all flush immediately, while db1.t1@250
	// stays blocked until watermark >= 200.
	rec.reset()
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
	require.Len(t, c.pendingDDL, 1)
	require.Same(t, alterT1, c.pendingDDL[0].event)
	require.Negative(t, c.pendingDML[1].heapIndex)
	require.Zero(t, w.Checkpoint())

	// Once watermark reaches 200, alterT1@200 and blocked db1.t1@250 flush.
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
	require.Empty(t, c.pendingDML)
	require.Empty(t, c.pendingDDL)
}

func TestConductorConcurrentDecodeDDLDedupOrdersBeforeSamePartitionDML(t *testing.T) {
	t1Pre := newTestTableInfo(1, "t1", 100, "id", "v")
	t1Post := newTestTableInfo(1, "t1", 200, "id", "v", "c")
	t2Info := newTestTableInfo(2, "t2", 100, "id", "v")

	h := newSimpleTestConductor(t, 2, nil)
	c, enc := h.c, h.enc
	bootT1, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1Pre))
	require.NoError(t, err)
	bootT2, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t2Info))
	require.NoError(t, err)
	alterDDL := newAlterTableDDL("test", "t1", t1Post.TableName.TableID, 200)
	alterDDL.TableInfo = t1Post
	alterDDL.MultipleTableInfos = []*common.TableInfo{t1Post, t1Pre}
	alterMsg, err := enc.EncodeDDLEvent(alterDDL)
	require.NoError(t, err)
	t2Val := encodeSimpleRow(t, enc, newInsertDML(t2Info, 150, 1, 10), 150)
	t1PostVal := encodeSimpleRow(t, enc, newInsertDML(t1Post, 210, 2, 20, 30), 210)

	w, rec := newRecordingWriter(t)

	// Load initial table schemas.
	h.acceptPayloads(t,
		&source.Payload{Partition: 0, Offset: 1, Value: bootT1.Value},
		&source.Payload{Partition: 0, Offset: 2, Value: bootT2.Value},
	)

	// Queue P1 DMLs ahead of P1 ALTER@200 + P1 INSERT@210, followed by duplicate P0 ALTER@200.
	// P0 finishes decoding ALTER@200 before acceptance, yet Conductor accepts in submission order
	// and must execute ALTER@200 once before t1@210.
	const fillerCount = 4
	payloads := make([]*source.Payload, 0, fillerCount+3)
	for i := range fillerCount {
		payloads = append(payloads, &source.Payload{Partition: 1, Offset: int64(10 + i), Value: t2Val})
	}
	payloads = append(payloads,
		&source.Payload{Partition: 1, Offset: 100, Value: alterMsg.Value},
		&source.Payload{Partition: 1, Offset: 101, Value: t1PostVal},
		&source.Payload{Partition: 0, Offset: 10, Value: alterMsg.Value},
	)
	require.NoError(t, h.group.Add(t.Context(), payloads))

	futures := make([]*decode.Future, 0, len(payloads))
	for range payloads {
		futures = append(futures, <-h.group.Output())
	}
	p1Fillers := futures[:fillerCount]
	p1Alter, p1DML, p0DupAlter := futures[fillerCount], futures[fillerCount+1], futures[fillerCount+2]

	// Ensure P0's duplicate DDL future is already decoded before draining submission order.
	require.NoError(t, p0DupAlter.Ready(t.Context()))
	for _, f := range append(slices.Clone(p1Fillers), p1Alter, p1DML) {
		require.NoError(t, f.Ready(t.Context()))
		c.accept(f)
	}
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.NotContains(t, rec.snapshot(), "t1:dml@210#1")

	// Duplicate P0 ALTER@200 returns commitTs marker without queuing a second DDL.
	require.Equal(t, uint64(200), c.accept(p0DupAlter))
	require.Len(t, c.pendingDDL, 1)

	c.advanceWatermark(220, 0)
	c.advanceWatermark(220, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))

	written := rec.snapshot()
	alterIdx := slices.Index(written, "t1:ddl@200")
	dml210Idx := slices.Index(written, "t1:dml@210#1")
	require.NotEqual(t, -1, alterIdx)
	require.NotEqual(t, -1, dml210Idx)
	require.Less(t, alterIdx, dml210Idx)
	require.Equal(t, -1, slices.Index(written[alterIdx+1:], "t1:ddl@200"))
}

func TestConductorSimpleWaitingDoesNotDropEarlierBufferedRows(t *testing.T) {
	t1V1 := newTestTableInfo(1, "t1", 50, "id", "v")
	t1V2 := newTestTableInfo(1, "t1", 350, "id", "v", "c")

	h := newSimpleTestConductor(t, 2, nil)
	c, enc := h.c, h.enc
	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1V1))
	require.NoError(t, err)
	val100 := encodeSimpleRow(t, enc, newInsertDML(t1V1, 100, 1, 10), 100)
	val300 := encodeSimpleRow(t, enc, newInsertDML(t1V1, 300, 2, 20), 300)
	val360 := encodeSimpleRow(t, enc, newInsertDML(t1V2, 360, 3, 30, 40), 360)

	alterDDL := newAlterTableDDL("test", "t1", 1, 350)
	alterDDL.TableInfo = t1V2
	alterDDL.MultipleTableInfos = []*common.TableInfo{t1V2, t1V1}
	alterMsg, err := enc.EncodeDDLEvent(alterDDL)
	require.NoError(t, err)

	w, rec := newRecordingWriter(t)

	// Load schema v50 and buffer decoded t1@100 and t1@300.
	h.acceptPayloads(t,
		&source.Payload{Partition: 0, Offset: 1, Value: bootMsg.Value},
		&source.Payload{Partition: 0, Offset: 2, Value: val100},
		&source.Payload{Partition: 0, Offset: 3, Value: val300},
	)
	require.GreaterOrEqual(t, c.pendingDML[1].heapIndex, 0)

	// Park schema v350 pending row t1@360, moving t1 off readyHeap.
	h.acceptPayloads(t, &source.Payload{Partition: 1, Offset: 1, Value: val360})
	require.Equal(t, uint64(360), c.minWaitingTs)
	require.Negative(t, c.pendingDML[1].heapIndex)

	// Advance watermarks to 340 while t1@100 and t1@300 sit off-heap: checkpoint must stay < 100.
	c.advanceWatermark(340, 0)
	c.advanceWatermark(340, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Less(t, w.Checkpoint(), uint64(100))

	// Wake with ALTER@350 and advance watermark past 360: all three rows must write with zero drops.
	h.acceptPayloads(t, &source.Payload{Partition: 1, Offset: 2, Value: alterMsg.Value})
	c.advanceWatermark(400, 0)
	c.advanceWatermark(400, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))

	writtenRows, droppedRows := w.Stats()
	require.Equal(t, int64(3), writtenRows)
	require.Zero(t, droppedRows)
	require.Equal(t, []string{
		"t1:dml@100#1",
		"t1:dml@300#1",
		"t1:ddl@350",
		"t1:dml@360#1",
	}, rec.snapshot())
	require.Equal(t, uint64(400), w.Checkpoint())
}

func TestConductorTSDispatcherOrdersCrossPartitionSamePK(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 2, true)
	t1 := newTestTableInfo(1, "t1", 100, "id", "v")
	del100 := newPooledRow(t1, 100, common.RowTypeDelete, nil, []int64{1, 10})
	ins110 := newInsertDML(t1, 110, 1, 20)

	// Partition 1 delivers INSERT id=1 @110 before partition 0 delivers DELETE id=1 @100.
	c.acceptEvent(ins110, &source.Payload{Partition: 1})
	c.advanceWatermark(110, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, rec.snapshot())

	c.acceptEvent(del100, &source.Payload{Partition: 0})
	c.advanceWatermark(110, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:dml@100#1", "t1:dml@110#1"}, rec.snapshot())
}

func TestConductorPacingIncludesWriterMutationBytes(t *testing.T) {
	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	t1 := newTestTableInfo(1, "t1", 100, "id", "v")
	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1))
	require.NoError(t, err)
	wm200Msg, err := enc.EncodeCheckpointEvent(200)
	require.NoError(t, err)
	wm100Msg, err := enc.EncodeCheckpointEvent(100)
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, enc, newInsertDML(t1, 150, 1, 10), 150)

	group := startSimpleGroup(t, cfg, nil)
	c, mp := newPacedConductor(t, 2, group.Schemas(), group)
	paused := make(chan struct{}, 1)
	mp.EXPECT().Pause([]int32{0}).Do(func([]int32) {
		select {
		case paused <- struct{}{}:
		default:
		}
	}).Times(1)
	mp.EXPECT().Resume([]int32{0}).Times(1)

	w, _ := newRecordingWriter(t)

	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 0, Offset: 1, Value: bootMsg.Value},
	}))
	fBoot := <-group.Output()
	require.NoError(t, fBoot.Ready(t.Context()))
	c.accept(fBoot)

	// Preload c.bufferedBytes just below pausePendingBytes before c.Start begins so writing one
	// keyed row inside c.run pushes c.bufferedBytes + mutationBytes >= pausePendingBytes.
	c.bufferedBytes = pausePendingBytes - 1

	runCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- c.Start(runCtx, group.Output(), w)
	}()

	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 0, Offset: 2, Value: wm200Msg.Value},
		{Partition: 1, Offset: 1, Value: wm100Msg.Value},
		{Partition: 1, Offset: 2, Value: dmlVal},
	}))

	select {
	case <-paused:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for pacer Pause")
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	count, mutationBytes := w.MutationStats()
	require.Equal(t, 1, count)
	require.Greater(t, mutationBytes, int64(0))

	// Prune w.mutations past 150 and lower c.bufferedBytes below c.pacer.resumeBytes -> Resume fires.
	c.bufferedBytes = c.pacer.resumeBytes / 2
	c.advanceWatermark(200, 1)
	c.advanceWriter(w)
	w.SyncCheckpoint()
	_, mbAfter := w.MutationStats()
	require.Zero(t, mbAfter)
	c.pacer.sync(c.bufferedBytes+mbAfter, c.maxWaitingTs, 0)
	require.Zero(t, c.pacer.pausedCount())
}

func TestConductorCreateTableForeignKeyWaitsForParentDDL(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 0, false)

	alterParent := newAlterTableDDL("db1", "parent", 10, 100)
	createChildTableFK := newCreateTableDDL("db1", "child_tbl", 110)
	createChildTableFK.Query = "CREATE TABLE db1.child_tbl (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES db1.parent(pid))"
	createChildColRef := newCreateTableDDL("db1", "child_col", 120)
	createChildColRef.Query = "CREATE TABLE db1.child_col (id INT PRIMARY KEY, pid INT REFERENCES db1.parent(pid))"

	c.acceptEvent(alterParent, &source.Payload{})
	c.acceptEvent(createChildTableFK, &source.Payload{})
	c.acceptEvent(createChildColRef, &source.Payload{})

	// Only child table names should appear in ddlProcessedTables; FK parent must stay untouched.
	require.Equal(t, []event.SchemaTableName{{SchemaName: "db1", TableName: "child_tbl"}}, ddlProcessedTables(createChildTableFK))
	require.Equal(t, []event.SchemaTableName{{SchemaName: "db1", TableName: "child_col"}}, ddlProcessedTables(createChildColRef))

	// At watermark=50, alterParent waits for watermark and both FK child CREATEs must wait behind it.
	c.advanceWatermark(50, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Empty(t, rec.snapshot())
	require.Len(t, c.pendingDDL, 3)

	// Advancing watermark to 100 unblocks alterParent@100; dependent FK child CREATEs wait for watermark >= 120.
	c.advanceWatermark(100, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"parent:ddl@100"}, rec.snapshot())
	require.Len(t, c.pendingDDL, 2)

	c.advanceWatermark(120, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{
		"parent:ddl@100",
		"child_tbl:ddl@110",
		"child_col:ddl@120",
	}, rec.snapshot())
}

func TestConductorDDLIndexAndWaitingIndexConsistency(t *testing.T) {
	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	t1Upper := newTestSchemaTableInfo("DB1", 98, "T1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db2", 2, "t2", 100, "id", "v")
	otherT1 := newTestSchemaTableInfo("other", 99, "t1", 100, "id")

	t.Run("ddl index scopes and exact case", func(t *testing.T) {
		c := New(newMockReader(t, 2), codecCommon.NewTableInfoProvider(), nil, 0)
		renameBare := &event.DDLEvent{
			FinishedTs: 180,
			Type:       byte(model.ActionRenameTable),
			TableName:  "t1",
			Query:      "RENAME TABLE t1 TO t1_new",
		}
		for _, ddlEvent := range []*event.DDLEvent{
			newAlterTableDDL("db1", "t1", 1, 100),
			newCreateTableDDL("db2", "t3", 120),
			newSchemaDDL(model.ActionDropSchema, "db2", 150),
			renameBare,
			newCreateViewDDL("db1", "v1", 220),
		} {
			c.acceptEvent(ddlEvent, &source.Payload{})
		}
		// ddl@120 (db2.t3) is ahead of dropping db2@150 and does not conflict with alter db1.t1@100.
		require.True(t, c.canBypassDDL(1))
		require.False(t, c.canBypassDDL(2))

		cases := []struct {
			name        string
			id          int64
			info        *common.TableInfo
			ts          uint64
			wantBlocked bool
		}{
			{name: "at alter boundary", id: 1, info: t1, ts: 100, wantBlocked: false},
			{name: "past table alter", id: 1, info: t1, ts: 110, wantBlocked: true},
			{name: "exact case mismatch ignored", id: 98, info: t1Upper, ts: 110, wantBlocked: false},
			{name: "at db drop boundary", id: 2, info: t2, ts: 150, wantBlocked: false},
			{name: "past db drop", id: 2, info: t2, ts: 160, wantBlocked: true},
			{name: "past bare rename", id: 99, info: otherT1, ts: 190, wantBlocked: true},
			{name: "at global view boundary", id: 98, info: t1Upper, ts: 220, wantBlocked: false},
			{name: "past global view", id: 98, info: t1Upper, ts: 230, wantBlocked: true},
			{name: "nil info before tableless ddl", id: 0, info: nil, ts: 110, wantBlocked: false},
			{name: "nil info past tableless ddl", id: 0, info: nil, ts: 130, wantBlocked: true},
		}
		for _, tc := range cases {
			entry := queuedDML{commitTs: tc.ts, event: &event.DMLEvent{TableInfo: tc.info}}
			require.Equal(t, tc.wantBlocked, c.rowBlockedByDDL(tc.id, entry), tc.name)
		}

		// Enabling watermark gate disables DDL bypass on all pending barriers.
		c.RequireWatermarkGate()
		c.acceptEvent(newCreateTableDDL("db2", "t4", 240), &source.Payload{})
		c.acceptEvent(newCreateTableDDL("db2", "t5", 115), &source.Payload{})
		for i := range c.pendingDDL {
			require.False(t, c.canBypassDDL(i))
		}
		require.False(t, c.rowBlockedByDDL(98, queuedDML{commitTs: 110, event: &event.DMLEvent{TableInfo: t1Upper}}))
		require.True(t, c.rowBlockedByDDL(2, queuedDML{commitTs: 160, event: &event.DMLEvent{TableInfo: t2}}))
	})

	t.Run("waiting tables exact case", func(t *testing.T) {
		h := newSimpleTestConductor(t, 2, nil)
		c := h.c

		t1V200 := newTestSchemaTableInfo("db1", 1, "t1", 200, "id", "v")
		val300 := encodeSimpleRow(t, h.enc, newInsertDML(t1V200, 300, 1, 10), 300)
		val310 := encodeSimpleRow(t, h.enc, newInsertDML(t1V200, 310, 2, 20), 310)
		h.acceptPayloads(t,
			&source.Payload{Partition: 0, Offset: 1, Value: val300},
			&source.Payload{Partition: 0, Offset: 2, Value: val310},
		)
		require.True(t, c.tableHasWaiting(t1))
		require.False(t, c.tableHasWaiting(t1Upper))
		require.False(t, c.tableHasWaiting(t2))

		c.wakeWaiting(t1V200)
		require.False(t, c.tableHasWaiting(t1))
	})
}

func TestConductorParkedDMLAndMaterializedChunkPool(t *testing.T) {
	h := newSimpleTestConductor(t, 1, nil)
	c := h.c
	w, _ := newRecordingWriter(t)

	assertParkedInvariant := func() {
		t.Helper()
		require.Equal(t, len(c.pendingDML), len(c.readyHeap)+len(c.parkedDML))
		for id, q := range c.parkedDML {
			require.Negative(t, q.heapIndex, "parked table %d has non-negative heapIndex", id)
			require.Same(t, c.pendingDML[id], q)
		}
		for _, q := range c.readyHeap {
			require.NotContains(t, c.parkedDML, q.tableID)
		}
	}

	t1 := newTestSchemaTableInfo("db", 1, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db", 2, "t2", 100, "id", "v")
	t3 := newTestSchemaTableInfo("db", 3, "t3", 100, "id", "v")

	// ALTER on t1@180 stays pending; DML on t1@190 enters directly into parkedDML.
	c.acceptEvent(newAlterTableDDL("db", "t1", 1, 180), &source.Payload{})
	c.acceptEvent(newInsertDML(t1, 190, 1, 10), &source.Payload{})
	c.acceptEvent(newInsertDML(t1, 190, 2, 20), &source.Payload{})
	assertParkedInvariant()
	require.Contains(t, c.parkedDML, int64(1))
	require.Empty(t, c.readyHeap)

	// Unblocked t3@200 puts readyHeap[0] ahead of a global DDL@195, yet hasBlockedDMLThrough
	// must still observe parked t1@190.
	c.acceptEvent(newInsertDML(t3, 200, 1, 30), &source.Payload{})
	assertParkedInvariant()
	require.True(t, c.hasBlockedDMLThrough(newDDLBarrier(newCreateViewDDL("db", "v1", 195))))

	// Waiting schema row parks unblocked t2@140 into parkedDML below pendingDDL[0]=180 and
	// readyHeap[0]=200; advanceWriter must clamp checkpoint to parked t2@140-1=139.
	c.acceptEvent(newInsertDML(t2, 140, 1, 40), &source.Payload{})
	assertParkedInvariant()
	t2V200 := newTestSchemaTableInfo("db", 2, "t2", 200, "id", "v")
	val250 := encodeSimpleRow(t, h.enc, newInsertDML(t2V200, 250, 2, 50), 250)
	h.acceptPayloads(t, &source.Payload{Partition: 0, Offset: 1, Value: val250})
	assertParkedInvariant()
	require.Contains(t, c.parkedDML, int64(2))

	c.advanceWatermark(220, 0)
	c.advanceWriter(w)
	w.SyncCheckpoint()
	require.Equal(t, uint64(139), w.Checkpoint())

	c.wakeWaiting(t2V200)
	assertParkedInvariant()
	require.NotContains(t, c.parkedDML, int64(2))

	// Advance watermark to flush alter@180, promoting parked t1@190 and draining everything cleanly.
	c.advanceWatermark(300, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	assertParkedInvariant()
	require.Empty(t, c.pendingDML)
	require.Empty(t, c.parkedDML)
	require.Empty(t, c.readyHeap)
	require.Zero(t, c.bufferedBytes)
}

func TestConductorDynamicFileRequireWatermarkGate(t *testing.T) {
	cfg := codecCommon.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"
	group := startDecodeGroup(t, "file://"+t.TempDir(), cfg, nil)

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

	decodeFile := func(flagged bool) *decode.Future {
		require.NoError(t, group.Add(t.Context(), []*source.Payload{{
			Value: row,
			File: &source.File{
				TableID:              1,
				Schema:               schema,
				RequireWatermarkGate: flagged,
			},
		}}))
		f := <-group.Output()
		require.NoError(t, f.Ready(t.Context()))
		require.NotNil(t, f.Payload)
		require.Nil(t, f.Payload.File)
		require.Equal(t, flagged, f.RequireWatermarkGate)
		return f
	}

	// Unflagged storage file keeps bypass active on a fresh conductor.
	cUnflagged, wUnflagged, recUnflagged := newRecordedConductor(t, 0, false)
	cUnflagged.acceptEvent(newCreateTableDDL("db1", "t1", 120), &source.Payload{})
	cUnflagged.accept(decodeFile(false))
	require.Equal(t, WatermarkGateNone, cUnflagged.watermarkGate)
	require.NoError(t, cUnflagged.flush(t.Context(), wUnflagged))
	require.NoError(t, wUnflagged.Drain(t.Context()))
	require.Equal(t, []string{"t1:ddl@120", "t1:dml@150#1"}, recUnflagged.snapshot())

	// A file-level RequireWatermarkGate hint survives Payload.File cleanup and activates gating.
	c, w, rec := newRecordedConductor(t, 0, false)
	c.acceptEvent(newCreateTableDDL("db1", "t1", 120), &source.Payload{})
	require.Equal(t, WatermarkGateNone, c.watermarkGate)

	c.accept(decodeFile(true))
	require.Equal(t, WatermarkGateGlobal, c.watermarkGate)

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Empty(t, rec.snapshot())

	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:ddl@120", "t1:dml@150#1"}, rec.snapshot())
}

func TestConductorWriterDoneResumesPausedPartitions(t *testing.T) {
	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	t1 := newTestTableInfo(1, "t1", 40, "id", "v")
	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1))
	require.NoError(t, err)
	wm140Msg, err := enc.EncodeCheckpointEvent(140)
	require.NoError(t, err)
	wm160Msg, err := enc.EncodeCheckpointEvent(160)
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, enc, newInsertDML(t1, 150, 1, 10), 150)

	group := startSimpleGroup(t, cfg, nil)
	c, mp := newPacedConductor(t, 2, group.Schemas(), group)
	resumed := make(chan struct{})
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{1}).Times(1),
		mp.EXPECT().Resume([]int32{1}).Do(func([]int32) {
			close(resumed)
		}).Times(1),
	)

	ctrl := gomock.NewController(t)
	target := sinkmock.NewMockSink(ctrl)
	submitted := make(chan *event.DMLEvent, 1)
	target.EXPECT().AddDMLEvent(gomock.Any()).Do(func(dml *event.DMLEvent) {
		submitted <- dml
	}).Times(1)
	target.EXPECT().FlushDMLBeforeBlock(gomock.Any()).Return(nil).AnyTimes()
	target.EXPECT().AddCheckpointTs(gomock.Any()).AnyTimes()
	w := writer.NewWithSink(target)

	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 0, Offset: 1, Value: bootMsg.Value},
	}))
	fBoot := <-group.Output()
	require.NoError(t, fBoot.Ready(t.Context()))
	c.accept(fBoot)

	// Start throttling with partition 1 paused above minWatermark, then pin total
	// memory at c.pacer.resumeBytes so the active write's mutationBytes alone keeps it throttled.
	c.advanceWatermark(100, 0)
	c.advanceWatermark(200, 1)
	c.pacer.sync(pausePendingBytes, 0, 0)
	require.True(t, c.pacer.paused[1])
	c.bufferedBytes = c.pacer.resumeBytes

	runCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- c.Start(runCtx, group.Output(), w)
	}()

	acked := make(chan struct{})
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 1, Offset: 1, Value: dmlVal},
		{Partition: 0, Offset: 2, Value: wm160Msg.Value},
		{
			Partition: 0,
			Offset:    3,
			Value:     wm140Msg.Value,
			Ack: func(context.Context) error {
				close(acked)
				return nil
			},
		},
	}))

	dml := <-submitted
	// Partition 0's resolved-140 ack confirms after all three queued futures finish syncPacer.
	select {
	case <-acked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for barrier position confirmation")
	}

	select {
	case <-resumed:
		t.Fatal("partition resumed before in-flight write pruned mutations")
	default:
	}

	// Completing the in-flight write fires writerDone -> SyncCheckpoint prunes mutations -> Resume fires.
	dml.PostFlush()

	select {
	case <-resumed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for writerDone to resume paused partition")
	}

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.NoError(t, w.Drain(t.Context()))
}

func TestConductorGatedUnresolvedWaitingFreezesProgress(t *testing.T) {
	h := newSimpleTestConductor(t, 2, nil)
	c := h.c
	c.RequireWatermarkGate()
	w, rec := newRecordingWriter(t)

	// Park an unresolved row for db.t1@200 while another table db.t2@250 and db.t3 CREATE@220 wait on high watermarks.
	t1Missing := newTestSchemaTableInfo("db", 1, "t1", 200, "id", "v")
	t2 := newTestSchemaTableInfo("db", 2, "t2", 100, "id", "v")
	val200 := encodeSimpleRow(t, h.enc, newInsertDML(t1Missing, 200, 1, 10), 200)
	h.acceptPayloads(t, &source.Payload{Partition: 0, Offset: 1, Value: val200})

	c.acceptEvent(newCreateTableDDL("db", "t3", 220), &source.Payload{Partition: 1})
	c.acceptEvent(newInsertDML(t2, 250, 2, 20), &source.Payload{Partition: 1})
	c.advanceWatermark(500, 0)
	c.advanceWatermark(500, 1)

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, uint64(199), c.effectiveWatermark())
	require.Equal(t, uint64(199), w.Checkpoint())
	require.Empty(t, rec.snapshot())
}

func TestConductorPartitionZeroGatingFlushesAheadOfSlowPartitionAndPrunesMutations(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 3, false)
	c.SetWatermarkGate(WatermarkGatePartitionZero)

	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	c.advanceWatermark(100, 0)
	c.advanceWatermark(100, 1)
	c.advanceWatermark(100, 2)

	// P0 advances to W_0=500 with CREATE TABLE t1@120 and ALTER TABLE t1@300,
	// while P2 stays pinned at 100 (global effectiveWatermark remains 100).
	c.acceptEvent(newCreateTableDDL("db1", "t1", 120), &source.Payload{Partition: 0})
	c.acceptEvent(newAlterTableDDL("db1", "t1", 1, 300), &source.Payload{Partition: 0})
	c.advanceWatermark(500, 0)

	c.acceptEvent(newInsertDML(t1, 150, 1, 10), &source.Payload{Partition: 1})
	c.acceptEvent(newInsertDML(t1, 200, 2, 20), &source.Payload{Partition: 1})
	c.acceptEvent(newInsertDML(t1, 350, 3, 30), &source.Payload{Partition: 1})

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	// CREATE@120 and pre-ALTER DMLs (150, 200) flush immediately via W_0=500, while
	// ALTER@300 and post-ALTER t1@350 remain blocked on global effectiveWatermark=100.
	require.Equal(t, []string{"t1:ddl@120", "t1:dml@150#1", "t1:dml@200#1"}, rec.snapshot())
	require.Equal(t, uint64(100), w.Checkpoint())
	count, _ := w.MutationStats()
	require.Equal(t, 2, count)

	// Advance P1 to W_1=500 while P2 still lags at 100: global checkpoint stays 100,
	// while t1's mutation keys (150, 200) are pruned once P1 reaches minBlockingDDLTs(300)-1 = 299.
	c.advanceWatermark(500, 1)
	require.NoError(t, c.flush(t.Context(), w))
	w.SyncCheckpoint()
	require.Equal(t, uint64(100), w.Checkpoint())
	count, mutBytes := w.MutationStats()
	require.Zero(t, count)
	require.Zero(t, mutBytes)

	// Once slow P2 catches up past 300, ALTER@300 executes and t1@350 flushes.
	rec.reset()
	c.advanceWatermark(350, 2)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:ddl@300", "t1:dml@350#1"}, rec.snapshot())
}

func TestConductorPacingWakesPartitionZeroForDDLGateTarget(t *testing.T) {
	c, mp := newPacedConductor(t, 3, codecCommon.NewTableInfoProvider(), nil)
	c.SetWatermarkGate(WatermarkGatePartitionZero)
	w := startBlackholeWriter(t)
	defer func() {
		require.NoError(t, w.Drain(t.Context()))
	}()

	gomock.InOrder(
		// Initially P0=200 > min(100), P2 tied at 100 != minIdx(1): both pause.
		mp.EXPECT().Pause([]int32{0, 2}).Times(1),
		// Once P1 buffers a DML at commitTs=300 (> W_0=200), P0 wakes to deliver DDLs.
		mp.EXPECT().Resume([]int32{0}).Times(1),
		// Once P0 reaches W_0=300, ddlGateTargetTs clears and P0 pauses again while throttling.
		mp.EXPECT().Pause([]int32{0}).Times(1),
	)

	c.advanceWatermark(200, 0)
	c.advanceWatermark(100, 1)
	c.advanceWatermark(100, 2)
	c.bufferedBytes = pausePendingBytes
	c.syncPacer(w)
	require.Equal(t, []bool{true, false, true}, c.pacer.paused)

	t1 := newTestTableInfo(1, "t1", 100, "id", "v")
	c.acceptEvent(newInsertDML(t1, 300, 1, 10), &source.Payload{Partition: 1})
	require.Equal(t, uint64(300), c.ddlGateTargetTs())
	c.syncPacer(w)
	require.Equal(t, []bool{false, false, true}, c.pacer.paused)

	c.advanceWatermark(300, 0)
	require.Zero(t, c.ddlGateTargetTs())
	c.syncPacer(w)
	require.Equal(t, []bool{true, false, true}, c.pacer.paused)
}

func TestConductorNoneGatePerTablePruningAndSimpleWaiting(t *testing.T) {
	h := newSimpleTestConductor(t, 2, nil)
	c := h.c
	require.Equal(t, WatermarkGateNone, c.watermarkGate)
	w, rec := newRecordingWriter(t)

	t1 := newTestSchemaTableInfo("db1", 1, "t1", 100, "id", "v")
	// P1 gets a Simple DML before schema arrives -> parked in waiting -> wakeWaiting records source partition.
	val150 := encodeSimpleRow(t, h.enc, newInsertDML(t1, 150, 1, 10), 150)
	h.acceptPayloads(t, &source.Payload{Partition: 1, Offset: 1, Value: val150})
	require.True(t, c.tableHasWaiting(t1))

	bootMsg, err := h.enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1))
	require.NoError(t, err)
	h.acceptPayloads(t, &source.Payload{Partition: 0, Offset: 1, Value: bootMsg.Value})
	require.False(t, c.tableHasWaiting(t1))
	require.Equal(t, int32(1), c.tableSources[1].partition)

	// P1 gets a second Simple DML after schema is cached -> acceptPending immediate path records source partition.
	val180 := encodeSimpleRow(t, h.enc, newInsertDML(t1, 180, 2, 20), 180)
	h.acceptPayloads(t, &source.Payload{Partition: 1, Offset: 2, Value: val180})

	// Simulate advanceWriter running right after W_1=200 arrives, before flush drains 150/180:
	// tm.checkpoint clamps to 149 and lastTableAdvanceWMVer caches the current watermark version.
	c.advanceWatermark(100, 0)
	c.advanceWatermark(200, 1)
	c.advanceWriter(w)
	w.SyncCheckpoint()
	require.Equal(t, uint64(100), w.Checkpoint())

	// Flushing drains 150/180 without any new watermark event; dirtyTableSources must still
	// update AdvanceTable(1, 200, 0) so t1 prunes to 0 while global checkpoint stays 100.
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:dml@150#1", "t1:dml@180#1"}, rec.snapshot())
	require.Equal(t, uint64(100), w.Checkpoint())
	count, _ := w.MutationStats()
	require.Zero(t, count)
}

func TestConductorRenameTableClearsRoutesPreservesCheckpointAndNewPartitionRows(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 3, false)
	c.SetWatermarkGate(WatermarkGatePartitionZero)

	t1 := newTestSchemaTableInfo("test", 1, "t1", 100, "id", "v")
	c.advanceWatermark(100, 0)
	c.advanceWatermark(100, 1)
	c.advanceWatermark(100, 2)

	// Pre-rename row on P1 at ts=110 with RENAME TABLE at ts=200 queued on P0.
	renameDDL := &event.DDLEvent{
		FinishedTs: 200,
		Type:       byte(model.ActionRenameTable),
		SchemaName: "test",
		TableName:  "t1_new",
		Query:      "RENAME TABLE test.t1 TO test.t1_new",
		BlockedTables: &event.InfluencedTables{
			InfluenceType: event.InfluenceTypeNormal,
			TableIDs:      []int64{1},
		},
		BlockedTableNames: []event.SchemaTableName{
			{SchemaName: "test", TableName: "t1"},
			{SchemaName: "test", TableName: "t1_new"},
		},
	}
	c.acceptEvent(renameDDL, &source.Payload{Partition: 0})
	c.acceptEvent(newInsertDML(t1, 110, 1, 10), &source.Payload{Partition: 1})

	// P0 and P1 advance to 150 while P2 stays at 100: row@110 flushes and prunes up to min(150, 199)=150.
	c.advanceWatermark(150, 0)
	c.advanceWatermark(150, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:dml@110#1"}, rec.snapshot())
	count, _ := w.MutationStats()
	require.Zero(t, count)

	// Advance all partitions to 200 so RENAME executes and clears routes + table watermarks.
	rec.reset()
	c.advanceWatermark(200, 0)
	c.advanceWatermark(200, 1)
	c.advanceWatermark(200, 2)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1_new:ddl@200"}, rec.snapshot())
	require.Empty(t, c.tableSources)

	// Post-rename DML for the same physical tableID=1 arrives on new partition P2 at ts=250.
	// Retained tm.checkpoint <= 150 must not drop ts=250, and P2 advances to prune it while P1 lags at 200.
	rec.reset()
	t1New := newTestSchemaTableInfo("test", 1, "t1_new", 200, "id", "v")
	c.acceptEvent(newInsertDML(t1New, 250, 2, 20), &source.Payload{Partition: 2})
	c.advanceWatermark(300, 0)
	c.advanceWatermark(300, 2)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1_new:dml@250#1"}, rec.snapshot())
	require.Equal(t, int32(2), c.tableSources[1].partition)
	require.Equal(t, uint64(200), w.Checkpoint())
	count, _ = w.MutationStats()
	require.Zero(t, count)
}

func TestConductorPartitionZeroReadyBypassDDLBypassesEarlierModifyingDDL(t *testing.T) {
	c, w, rec := newRecordedConductor(t, 2, false)
	c.SetWatermarkGate(WatermarkGatePartitionZero)

	c.advanceWatermark(100, 0)
	c.advanceWatermark(100, 1)

	// P0 delivers modifying ALTER test.t1@120 followed by independent CREATE test.t2@150 and W_0=200.
	// Slow P1 stays at 100 (global effectiveWatermark=100 < 120).
	c.acceptEvent(newAlterTableDDL("test", "t1", 1, 120), &source.Payload{Partition: 0})
	c.acceptEvent(newCreateTableDDL("test", "t2", 150), &source.Payload{Partition: 0})
	c.advanceWatermark(200, 0)

	t2 := newTestSchemaTableInfo("test", 2, "t2", 150, "id", "v")
	c.acceptEvent(newInsertDML(t2, 160, 1, 10), &source.Payload{Partition: 1})

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t2:ddl@150", "t2:dml@160#1"}, rec.snapshot())
	require.Len(t, c.pendingDDL, 1)
	require.Equal(t, uint64(120), c.pendingDDL[0].commitTs)

	// Once P1 catches up to 120, ALTER test.t1@120 executes.
	rec.reset()
	c.advanceWatermark(120, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, []string{"t1:ddl@120"}, rec.snapshot())
	require.Empty(t, c.pendingDDL)
}

func TestConductorDropTableAndSchemaPruneTableSources(t *testing.T) {
	c, w, _ := newRecordedConductor(t, 2, false)
	c.SetWatermarkGate(WatermarkGatePartitionZero)

	t1 := newTestSchemaTableInfo("db1", 10, "t1", 100, "id", "v")
	t2 := newTestSchemaTableInfo("db1", 11, "t2", 100, "id", "v")
	t3 := newTestSchemaTableInfo("db2", 12, "t3", 100, "id", "v")
	for _, info := range []*common.TableInfo{t1, t2, t3} {
		c.acceptEvent(newInsertDML(info, 110, 1, 1), &source.Payload{Partition: 1})
	}
	require.Len(t, c.tableSources, 3)

	// Name-only DROP TABLE (as decoded by canal-json without TableIDs) removes db1.t1.
	dropTableDDL := &event.DDLEvent{
		FinishedTs: 150,
		Type:       byte(model.ActionDropTable),
		SchemaName: "db1",
		TableName:  "t1",
		Query:      "DROP TABLE db1.t1",
	}
	c.acceptEvent(dropTableDDL, &source.Payload{Partition: 0})
	c.advanceWatermark(160, 0)
	c.advanceWatermark(160, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.NotContains(t, c.tableSources, int64(10))
	require.Contains(t, c.tableSources, int64(11))
	require.Contains(t, c.tableSources, int64(12))

	// DROP DATABASE removes all remaining sources under db1 while retaining db2.t3.
	c.acceptEvent(newSchemaDDL(model.ActionDropSchema, "db1", 200), &source.Payload{Partition: 0})
	c.advanceWatermark(200, 0)
	c.advanceWatermark(200, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.NotContains(t, c.tableSources, int64(11))
	require.Contains(t, c.tableSources, int64(12))
}

func TestConductorRunBatchesQueuedFuturesIntoMergedDML(t *testing.T) {
	h := newSimpleTestConductor(t, 1, nil)
	c := h.c
	w, rec := newRecordingWriter(t)

	t1 := newTestTableInfo(1, "t1", 100, "id", "v")
	bootMsg, err := h.enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1))
	require.NoError(t, err)
	h.acceptPayloads(t, &source.Payload{Partition: 0, Offset: 1, Value: bootMsg.Value})

	val1 := encodeSimpleRow(t, h.enc, newInsertDML(t1, 120, 1, 10), 120)
	val2 := encodeSimpleRow(t, h.enc, newInsertDML(t1, 120, 2, 20), 120)
	val3 := encodeSimpleRow(t, h.enc, newInsertDML(t1, 120, 3, 30), 120)
	wmMsg, err := h.enc.EncodeCheckpointEvent(120)
	require.NoError(t, err)

	payloads := []*source.Payload{
		{Partition: 0, Offset: 2, Value: val1},
		{Partition: 0, Offset: 3, Value: val2},
		{Partition: 0, Offset: 4, Value: val3},
		{Partition: 0, Offset: 5, Value: wmMsg.Value},
	}
	require.NoError(t, h.group.Add(t.Context(), payloads))
	tasks := make(chan *decode.Future, len(payloads))
	for range payloads {
		f := <-h.group.Output()
		require.NoError(t, f.Ready(t.Context()))
		tasks <- f
	}

	runCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- c.run(runCtx, tasks, w)
	}()

	require.Eventually(t, func() bool {
		return len(rec.snapshot()) == 1
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, []string{"t1:dml@120#3"}, rec.snapshot())

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Eventually(t, func() bool {
		w.SyncCheckpoint()
		return w.Checkpoint() == 120
	}, 2*time.Second, 10*time.Millisecond)
}

func TestConductorDDLGateTargetTsSelectsEarliestBarrierAndCustomPacerThresholds(t *testing.T) {
	c, mp := newPacedConductorWithPause(t, 2, codecCommon.NewTableInfoProvider(), nil, 1024)
	c.SetWatermarkGate(WatermarkGatePartitionZero)
	w := startBlackholeWriter(t)
	defer func() {
		require.NoError(t, w.Drain(t.Context()))
	}()

	c.advanceWatermark(100, 0)
	c.advanceWatermark(100, 1)

	// Modifying ALTER@150 holds pendingDDL[0], while two independent CREATEs at 250 and 500
	// land in readyBypassDDL and t1@400 sits at readyHeap[0]. ddlGateTargetTs must wake P0
	// only up to the earliest unlocking barrier (250), not max(500).
	c.acceptEvent(newAlterTableDDL("db1", "t_block", 1, 150), &source.Payload{Partition: 0})
	c.acceptEvent(newCreateTableDDL("db1", "t_fast", 250), &source.Payload{Partition: 0})
	c.acceptEvent(newCreateTableDDL("db1", "t_later", 500), &source.Payload{Partition: 0})
	t2 := newTestSchemaTableInfo("db1", 2, "t_other", 100, "id", "v")
	c.acceptEvent(newInsertDML(t2, 400, 1, 10), &source.Payload{Partition: 1})
	require.Equal(t, uint64(250), c.ddlGateTargetTs())

	// Custom pause/resume thresholds (1024 / 512) trigger throttling on small pods.
	c.advanceWatermark(200, 0)
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
	)
	c.ddlGateTargetTs()
	c.bufferedBytes = 1024
	// Use zero waiting/target so P0 pauses solely due to threshold being hit while P0 > P1.
	c.pacer.sync(1024, 0, 0)
	require.Equal(t, []bool{true, false}, c.pacer.paused)

	c.pacer.sync(512, 0, 0)
	require.Equal(t, []bool{false, false}, c.pacer.paused)
}

func TestConductorRenameClearsTableSourceBeforeAdvanceWriter(t *testing.T) {
	c := New(newMockReader(t, 2), codecCommon.NewTableInfoProvider(), nil, 0)
	c.SetWatermarkGate(WatermarkGateNone)
	w, rec := newRecordingWriter(t)

	oldInfo := newTestSchemaTableInfo("test", 1, "t1", 100, "id", "v")
	newInfo := newTestSchemaTableInfo("test", 1, "t2", 200, "id", "v")

	// Table 1 initially arrives on partition 1 and flushes at commitTs 100.
	c.acceptEvent(newInsertDML(oldInfo, 100, 1, 10), &source.Payload{Partition: 1})
	c.advanceWatermark(150, 0)
	c.advanceWatermark(150, 1)
	require.NoError(t, c.flush(t.Context(), w))

	// RENAME@200 arrives with old partition P1 already at 500 while new partition P2 is at 200.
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

	// Renamed DML@250 arriving on P0 must not be dropped as stale by P1's 500 watermark.
	c.acceptEvent(newInsertDML(newInfo, 250, 2, 20), &source.Payload{Partition: 0})
	require.NoError(t, c.flush(t.Context(), w))

	require.Equal(t, []string{"t1:dml@100#1", "t2:ddl@200", "t2:dml@250#1"}, rec.snapshot())
}
