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
	"context"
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
	"github.com/tikv/client-go/v2/oracle"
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

func newTestTableInfo(id int64, name string, updateTS uint64, colNames ...string) *common.TableInfo {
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
		UpdateTS:   updateTS,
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

func newTestAlterDDL(info *common.TableInfo, finishedTs uint64, query string) *event.DDLEvent {
	return &event.DDLEvent{
		FinishedTs: finishedTs,
		Type:       byte(model.ActionAddColumn),
		SchemaName: info.GetSchemaName(),
		TableName:  info.GetTableName(),
		Query:      query,
		TableInfo:  info,
		BlockedTables: &event.InfluencedTables{
			InfluenceType: event.InfluenceTypeNormal,
			TableIDs:      []int64{info.TableName.TableID},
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

func startSimpleGroup(t *testing.T, cfg *codecCommon.Config, validator source.Validator) *decode.Group {
	t.Helper()
	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/topic")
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
	c := New(newMockReader(t, 2), codecCommon.NewTableInfoProvider(), nil)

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
	c := New(newMockReader(t, 0), codecCommon.NewTableInfoProvider(), nil)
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

	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1Info))
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, enc, dml1, 200)

	group := startSimpleGroup(t, cfg, nil)
	c := New(newMockReader(t, 2), group.Schemas(), group)
	w := startBlackholeWriter(t)

	var mu sync.Mutex
	var flushed []string
	record := func(label string) func() {
		return func() {
			mu.Lock()
			flushed = append(flushed, label)
			mu.Unlock()
		}
	}
	dml250 := newInsertDML(t1Info, 250, 2, 20)
	dml250.AddPostFlushFunc(record("t1:dml@250"))

	// Pending Simple DML at CommitTs=200 must cap effectiveW at 199 even when W=300.
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 0, Offset: 1, Value: dmlVal},
	}))
	fPending := <-group.Output()
	require.NoError(t, fPending.Ready(t.Context()))
	require.Empty(t, fPending.Events)
	require.Len(t, fPending.Pending, 1)
	require.Equal(t, uint64(200), c.accept(fPending))

	require.Equal(t, 1, c.waitingCount)
	require.Equal(t, uint64(200), c.minWaitingTs)

	ddl220 := &event.DDLEvent{
		FinishedTs: 220,
		Type:       byte(model.ActionAddColumn),
		SchemaName: "test",
		TableName:  "t1",
		Query:      "ALTER TABLE test.t1 ADD COLUMN c INT",
	}
	ddl220.AddPostFlushFunc(record("t1:ddl@220"))
	c.accept(&decode.Future{
		Payload: &source.Payload{Partition: 0, Offset: 2},
		Events: []event.Event{
			ddl220,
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
	require.Equal(t, uint64(199), group.Schemas().ReleasedWatermark())
	require.Empty(t, flushed)
	require.Equal(t, uint64(199), w.Checkpoint())

	// Bootstrap wakes waiting DML in conductor, freeing effectiveW and checkpoint to 300.
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 1, Offset: 2, Value: bootMsg.Value},
	}))
	fBoot := <-group.Output()
	require.NoError(t, fBoot.Ready(t.Context()))
	require.Len(t, fBoot.Events, 1)
	require.True(t, fBoot.Events[0].(*event.DDLEvent).IsBootstrap)

	c.accept(fBoot)
	require.Zero(t, c.waitingCount)
	require.Zero(t, c.minWaitingTs)
	q := c.pendingDML[t1Info.TableName.TableID]
	require.NotNil(t, q)
	require.Len(t, q.rows, 2)
	require.Equal(t, uint64(200), q.rows[0].CommitTs)
	q.rows[0].AddPostFlushFunc(record("t1:dml@200"))

	require.NoError(t, c.flush(t.Context(), w))
	require.NoError(t, w.Drain(t.Context()))
	require.Equal(t, uint64(300), c.effectiveWatermark())
	require.Equal(t, uint64(300), group.Schemas().ReleasedWatermark())
	require.Equal(t, []string{"t1:dml@200", "t1:ddl@220", "t1:dml@250"}, flushed)
	require.Equal(t, uint64(300), w.Checkpoint())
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
	c := New(reader, codecCommon.NewTableInfoProvider(), nil)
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
	c := New(newMockReader(t, 2), codecCommon.NewTableInfoProvider(), nil)
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())

	var flushed []string
	createTable := &event.DDLEvent{
		FinishedTs: 120,
		Type:       byte(model.ActionCreateTable),
		SchemaName: "test",
		TableName:  "t",
		Query:      "CREATE TABLE test.t (id INT PRIMARY KEY)",
	}
	createTable.AddPostFlushFunc(func() {
		flushed = append(flushed, "create_table@120")
	})
	createDB := &event.DDLEvent{
		FinishedTs: 100,
		Type:       byte(model.ActionCreateSchema),
		SchemaName: "test",
		Query:      "CREATE DATABASE test",
	}
	createDB.AddPostFlushFunc(func() {
		flushed = append(flushed, "create_db@100")
	})

	// Partition 0 delivers CREATE TABLE@120 before partition 1 delivers CREATE DATABASE@100.
	c.acceptEvent(createTable, &source.Payload{Partition: 0})
	c.advanceWatermark(120, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, flushed)

	c.acceptEvent(createDB, &source.Payload{Partition: 1})
	c.advanceWatermark(120, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"create_db@100", "create_table@120"}, flushed)
	require.Empty(t, c.pendingDDL)
}

func TestConductorFlushDrainsWholeCommitTsGroupAndPreservesRoundBoundForZeroTs(t *testing.T) {
	var flushedCount atomic.Int32
	var mu sync.Mutex
	var drainedOrder []int64

	c := New(newMockReader(t, 0), codecCommon.NewTableInfoProvider(), nil)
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
	ddlEvent, first := c.nextReady()
	require.Nil(t, ddlEvent)
	require.NotNil(t, first)
	require.Equal(t, int64(1), first.PhysicalTableID)

	// Entire t1@100 group (including rows past roundRows) must drain together before t2@100.
	drainedRows, _ := c.drainTransaction(first, w)
	require.Equal(t, t1GroupRows, drainedRows)
	require.Nil(t, c.pendingDML[1])
	require.Len(t, c.pendingDML[2].rows, 2)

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
	ddlEvent, zeroFirst := c.nextReady()
	require.Nil(t, ddlEvent)
	require.NotNil(t, zeroFirst)
	drainedZero, _ := c.drainTransaction(zeroFirst, w)
	require.Equal(t, 1, drainedZero)
	require.Len(t, c.pendingDML[1].rows, zeroRows-1)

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
	alterDDL := newTestAlterDDL(postT1Info, 200, "alter table test.t1 add column c int")
	alterDDL.MultipleTableInfos = []*common.TableInfo{postT1Info, preT1Info}

	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	preVal := encodeSimpleRow(t, enc, preDML, 180)
	postVal := encodeSimpleRow(t, enc, postDML, 210)
	t2Val := encodeSimpleRow(t, enc, t2DML, 190)

	alterMsg, err := enc.EncodeDDLEvent(alterDDL)
	require.NoError(t, err)
	t2BootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t2Info))
	require.NoError(t, err)

	const t1PreCount = 150
	const t2Count = 2
	ctrl := gomock.NewController(t)
	validator := sourcemock.NewMockValidator(ctrl)
	var (
		mu     sync.Mutex
		checks = make(map[uint64][2]int64)
	)
	validator.EXPECT().CheckDML(gomock.Any(), gomock.Any(), gomock.Any()).Do(
		func(dml *event.DMLEvent, partition int32, offset int64) {
			mu.Lock()
			checks[dml.CommitTs] = [2]int64{int64(partition), offset}
			mu.Unlock()
		},
	).Times(t1PreCount + 1 + t2Count)

	group := startSimpleGroup(t, cfg, validator)
	c := New(newMockReader(t, 4), group.Schemas(), group)
	w := startBlackholeWriter(t)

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
		addErr <- group.Add(t.Context(), payloads)
	}()
	for range len(payloads) {
		f := <-group.Output()
		require.NoError(t, f.Ready(t.Context()))
		c.accept(f)
	}
	require.NoError(t, <-addErr)
	require.Equal(t, t1PreCount+1+t2Count, c.waitingCount)
	require.Equal(t, uint64(180), c.minWaitingTs)

	// Out-of-order Bootstrap(t2) wakes only t2 waiters while t1 stays parked at minWaitingTs=180.
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 3, Offset: 1, Value: t2BootMsg.Value},
	}))
	fBoot2 := <-group.Output()
	require.NoError(t, fBoot2.Ready(t.Context()))
	c.accept(fBoot2)
	require.Equal(t, t1PreCount+1, c.waitingCount)
	require.Equal(t, uint64(180), c.minWaitingTs)

	// ALTER wakes both PreTableSchema (t1@180) and post-DDL (t1@210) waiters with original partition/offset.
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 3, Offset: 2, Value: alterMsg.Value},
	}))
	fAlter := <-group.Output()
	require.NoError(t, fAlter.Ready(t.Context()))
	c.accept(fAlter)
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
}

func TestConductorDDLWakesAllMultipleTableInfos(t *testing.T) {
	d1Info := newTestTableInfo(1, "t1", 100, "id", "v")
	d2Info := newTestTableInfo(2, "t2", 200, "id", "v")
	d3Info := newTestTableInfo(3, "t3", 300, "id", "v")
	d3DML := newInsertDML(d3Info, 310, 1, 10)

	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, enc, d3DML, 310)

	group := startSimpleGroup(t, cfg, nil)
	c := New(newMockReader(t, 1), group.Schemas(), group)
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 0, Offset: 1, Value: dmlVal},
	}))
	f := <-group.Output()
	require.NoError(t, f.Ready(t.Context()))
	c.accept(f)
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

	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t1Info))
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, enc, dml1, 100)
	resolvedMsg, err := enc.EncodeCheckpointEvent(100)
	require.NoError(t, err)

	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/topic")
	require.NoError(t, err)
	group := decode.NewGroup(t.Context(), decode.Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
	})

	c := New(newMockReader(t, 1), group.Schemas(), group)
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())

	runCtx, cancel := context.WithCancel(t.Context())
	groupDone := make(chan error, 1)
	writerDone := make(chan error, 1)
	conductorDone := make(chan error, 1)
	go func() {
		groupDone <- group.Run(runCtx)
	}()
	go func() {
		writerDone <- w.Start(runCtx)
	}()
	go func() {
		conductorDone <- c.Start(runCtx, group.Output(), w)
	}()

	acked := make(chan struct{}, 1)
	noopAck := func(context.Context) error {
		return nil
	}
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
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
	require.ErrorIs(t, <-writerDone, context.Canceled)
	require.ErrorIs(t, <-groupDone, context.Canceled)
	group.Close()
	require.Equal(t, uint64(100), w.Checkpoint())
}

type mockPauserReader struct {
	*sourcemock.MockReader
	*sourcemock.MockPauser
}

func tsAt(sec int64) uint64 {
	return oracle.ComposeTS(sec*1000, 0)
}

func TestConductorPacingStartupAndWatermarkLead(t *testing.T) {
	ctrl := gomock.NewController(t)
	mr := sourcemock.NewMockReader(ctrl)
	mr.EXPECT().Partitions().Return(int32(3)).AnyTimes()
	mp := sourcemock.NewMockPauser(ctrl)
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
	)

	c := New(mockPauserReader{MockReader: mr, MockPauser: mp}, codecCommon.NewTableInfoProvider(), nil)

	// Startup (minWatermark == 0): stream 0 at 10s pauses while stream 2 has not reported.
	c.advanceWatermark(tsAt(10), 0)
	c.syncPacing()
	require.True(t, c.pacer.paused[0])
	require.False(t, c.pacer.paused[1])
	require.False(t, c.pacer.paused[2])
	require.Equal(t, 1, c.pacer.pausedCount)

	// Once all streams report 10s, stream 0 resumes.
	c.advanceWatermark(tsAt(10), 1)
	c.advanceWatermark(tsAt(10), 2)
	c.syncPacing()
	require.False(t, c.pacer.paused[0])
	require.Zero(t, c.pacer.pausedCount)

	// Lead of 4s (< 5s) stays unpaused.
	c.advanceWatermark(tsAt(14), 0)
	c.syncPacing()
	require.False(t, c.pacer.paused[0])

	// Lead of 5s (>= 5s) pauses stream 0.
	c.advanceWatermark(tsAt(15), 0)
	c.syncPacing()
	require.True(t, c.pacer.paused[0])

	// Slow streams reach 12s (lead = 3s > 2s): hysteresis keeps stream 0 paused.
	c.advanceWatermark(tsAt(12), 1)
	c.advanceWatermark(tsAt(12), 2)
	c.syncPacing()
	require.True(t, c.pacer.paused[0])

	// Slow streams reach 13s (lead = 2s <= 2s): stream 0 resumes.
	c.advanceWatermark(tsAt(13), 1)
	c.advanceWatermark(tsAt(13), 2)
	c.syncPacing()
	require.False(t, c.pacer.paused[0])
	require.Zero(t, c.pacer.pausedCount)
}

func TestConductorPacingDDLBarrierAndMinWatermarkCatchup(t *testing.T) {
	ctrl := gomock.NewController(t)
	mr := sourcemock.NewMockReader(ctrl)
	mr.EXPECT().Partitions().Return(int32(2)).AnyTimes()
	mp := sourcemock.NewMockPauser(ctrl)
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
	)

	c := New(mockPauserReader{MockReader: mr, MockPauser: mp}, codecCommon.NewTableInfoProvider(), nil)
	w := startBlackholeWriter(t)
	defer func() {
		require.NoError(t, w.Drain(t.Context()))
	}()

	info := newTestTableInfo(1, "t1", 100, "id", "v")
	// Queue a DDL at 11s; stream 0 advances to 12s while stream 1 is at 10s
	// (lead = 2s < 5s, but resolved > headDDLTs so stream 0 pauses).
	c.acceptEvent(newTestAlterDDL(info, tsAt(11), "ALTER TABLE test.t1 ADD COLUMN c INT"), &source.Payload{Partition: 0})
	c.advanceWatermark(tsAt(10), 1)
	c.advanceWatermark(tsAt(12), 0)
	c.syncPacing()
	require.True(t, c.pacer.paused[0])
	require.Equal(t, 1, c.pacer.pausedCount)

	// Even before flushing DDL, if stream 1 catches up to 12s, !ahead resumes stream 0 (no deadlock).
	c.advanceWatermark(tsAt(12), 1)
	c.syncPacing()
	require.False(t, c.pacer.paused[0])
	require.Zero(t, c.pacer.pausedCount)

	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, c.pendingDDL)

	// Queue a second DDL at 13s; stream 0 at 14s pauses, then resumes after stream 1 reaches 13s and flush executes the DDL.
	c.acceptEvent(newTestAlterDDL(info, tsAt(13), "ALTER TABLE test.t1 ADD COLUMN d INT"), &source.Payload{Partition: 0})
	c.advanceWatermark(tsAt(14), 0)
	c.syncPacing()
	require.True(t, c.pacer.paused[0])

	c.advanceWatermark(tsAt(13), 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, c.pendingDDL)
	c.syncPacing()
	require.False(t, c.pacer.paused[0])
	require.Zero(t, c.pacer.pausedCount)
}

func TestConductorPacingResumesBehindMinWaitingTs(t *testing.T) {
	ctrl := gomock.NewController(t)
	mr := sourcemock.NewMockReader(ctrl)
	mr.EXPECT().Partitions().Return(int32(3)).AnyTimes()
	mp := sourcemock.NewMockPauser(ctrl)
	gomock.InOrder(
		mp.EXPECT().Pause([]int32{0}).Times(1),
		mp.EXPECT().Resume([]int32{0}).Times(1),
	)

	c := New(mockPauserReader{MockReader: mr, MockPauser: mp}, codecCommon.NewTableInfoProvider(), nil)

	c.advanceWatermark(tsAt(10), 2)
	c.advanceWatermark(tsAt(12), 1)
	c.advanceWatermark(tsAt(16), 0)
	c.syncPacing()
	require.True(t, c.pacer.paused[0])

	// A Simple DML waiting for schema at 20s arrives on stream 1;
	// stream 0 is only at 16s (< 20s) and may hold that schema DDL, so it resumes.
	c.acceptPending([]*simple.PendingMessage{{
		Schema:        "test",
		Table:         "t2",
		SchemaVersion: 200,
		CommitTs:      tsAt(20),
	}}, &source.Payload{Partition: 1, Offset: 1})
	require.Equal(t, tsAt(20), c.minWaitingTs)
	c.syncPacing()
	require.False(t, c.pacer.paused[0])
	require.Zero(t, c.pacer.pausedCount)
}
