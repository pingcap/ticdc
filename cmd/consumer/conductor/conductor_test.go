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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/pingcap/ticdc/cmd/consumer/decode"
	"github.com/pingcap/ticdc/cmd/consumer/source"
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
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

type stubReader struct {
	partitions int32
}

func (s *stubReader) Read(context.Context) ([]*source.Payload, error) { return nil, nil }
func (s *stubReader) Partitions() int32                               { return s.partitions }
func (s *stubReader) Close()                                          {}

type stubSchemaNotifierReader struct {
	stubReader
	processed []struct {
		tables    []event.SchemaTableName
		timestamp uint64
	}
}

func (s *stubSchemaNotifierReader) MarkProcessed(tables []event.SchemaTableName, timestamp uint64) {
	s.processed = append(s.processed, struct {
		tables    []event.SchemaTableName
		timestamp uint64
	}{
		tables:    tables,
		timestamp: timestamp,
	})
}

func TestConductorFlushDDLWithoutDML(t *testing.T) {
	c := New(&stubReader{partitions: 0}, codecCommon.NewTableInfoProvider(), nil)
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())

	var flushed []string
	for i, q := range []string{"CREATE TABLE test.t1 (id INT PRIMARY KEY)", "CREATE TABLE test.t2 (id INT PRIMARY KEY)"} {
		ddl := &event.DDLEvent{
			FinishedTs: uint64(100 + i),
			Type:       byte(model.ActionCreateTable),
			SchemaName: "test",
			TableName:  "t" + string(rune('1'+i)),
			Query:      q,
		}
		query := q
		ddl.AddPostFlushFunc(func() {
			flushed = append(flushed, query)
		})
		c.accept(ddl, &source.Payload{Partition: 0})
	}

	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, flushed)

	c.advanceWatermark(101, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{
		"CREATE TABLE test.t1 (id INT PRIMARY KEY)",
		"CREATE TABLE test.t2 (id INT PRIMARY KEY)",
	}, flushed)
	require.Empty(t, c.pendingDDL)
}

func TestConductorPositionsNonMonotonicIdleAndBoundedMemory(t *testing.T) {
	c := New(&stubReader{partitions: 2}, codecCommon.NewTableInfoProvider(), nil)

	// Partition 0: larger CommitTs (500) followed by smaller CommitTs (150).
	var acked0 atomic.Int64

	acceptAndRecord := func(e event.Event, payload *source.Payload) {
		marker := c.acceptFuture(&decode.Future{
			Events:  []event.Event{e},
			Payload: payload,
		})
		c.recordPosition(marker, payload)
	}

	dmlHigh := &event.DMLEvent{CommitTs: 500, PhysicalTableID: 1}
	acceptAndRecord(dmlHigh, &source.Payload{Partition: 0, Offset: 1, Ack: func(context.Context) error {
		acked0.Store(1)
		return nil
	}})

	dmlLow := &event.DMLEvent{CommitTs: 150, PhysicalTableID: 1}
	acceptAndRecord(dmlLow, &source.Payload{Partition: 0, Offset: 2, Ack: func(context.Context) error {
		acked0.Store(2)
		return nil
	}})

	// Partition 1: idle partition receives only ResolvedEvent.
	var acked1 atomic.Int64
	acceptAndRecord(&event.ResolvedEvent{ResolvedTs: 200}, &source.Payload{Partition: 1, Offset: 10, Ack: func(context.Context) error {
		acked1.Store(10)
		return nil
	}})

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
			Ack:       func(context.Context) error { return nil },
		})
		if i%10 == 0 {
			confirm(1000 + i - 1)
			require.LessOrEqual(t, cap(c.positions[0]), 64)
		}
	}
	confirm(5000)
	require.Empty(t, c.positions[0])
}

func TestDDLBarrierScopeRenameExchangeAndCaseInsensitive(t *testing.T) {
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
	c := New(&stubReader{partitions: 0}, codecCommon.NewTableInfoProvider(), nil)
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())

	writerCtx, cancel := context.WithCancel(t.Context())
	writerDone := make(chan error, 1)
	go func() {
		writerDone <- w.Start(writerCtx)
	}()
	defer func() {
		cancel()
		<-writerDone
	}()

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
		c.accept(tc.e, &source.Payload{})
	}

	c.advanceWatermark(140, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t2:insert@130"}, flushed)
	require.Equal(t, uint64(140), w.Checkpoint())
	require.Len(t, c.readyHeap, 1)
	require.Equal(t, len(c.readyHeap), len(c.pendingDML))

	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t2:insert@130", "t1:delete@150", "t1:insert@150", "t1:ddl@150"}, flushed)
	require.Equal(t, uint64(150), w.Checkpoint())
	require.Len(t, c.readyHeap, 1)
	require.Equal(t, len(c.readyHeap), len(c.pendingDML))

	c.advanceWatermark(160, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t2:insert@130", "t1:delete@150", "t1:insert@150", "t1:ddl@150", "t1:insert@160"}, flushed)
	require.Equal(t, uint64(160), w.Checkpoint())
	require.Empty(t, c.readyHeap)
	require.Empty(t, c.pendingDML)
}

func TestConductorEffectiveWatermarkPendingDecode(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	bootDDL := helper.DDL2Event("create table test.t1(id int primary key, v int)")
	dml1 := helper.DML2Event("test", "t1", "insert into test.t1 values (1, 10)")
	bootDDL.TableInfo.UpdateTS = 100
	dml1.TableInfo.UpdateTS = 100

	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(bootDDL.TableInfo))
	require.NoError(t, err)

	row1, ok := dml1.GetNextRow()
	require.True(t, ok)
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		PhysicalTableID: dml1.PhysicalTableID,
		TableInfo:       dml1.TableInfo,
		CommitTs:        200,
		Event:           row1,
		ColumnSelector:  columnselector.NewDefaultColumnSelector(),
		Callback:        func() {},
	}))
	dmlMsgs := enc.Build()
	require.Len(t, dmlMsgs, 1)

	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/topic")
	require.NoError(t, err)
	group := decode.NewGroup(t.Context(), decode.Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
	})

	runCtx, cancelRun := context.WithCancel(t.Context())
	runDone := make(chan error, 1)
	go func() {
		runDone <- group.Run(runCtx)
	}()
	defer func() {
		cancelRun()
		require.ErrorIs(t, <-runDone, context.Canceled)
		group.Close()
	}()

	c := New(&stubReader{partitions: 2}, group.Schemas(), group)
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())

	writerCtx, cancelWriter := context.WithCancel(t.Context())
	writerDone := make(chan error, 1)
	go func() {
		writerDone <- w.Start(writerCtx)
	}()
	defer func() {
		cancelWriter()
		<-writerDone
	}()

	var mu sync.Mutex
	var flushed []string
	record := func(label string) func() {
		return func() {
			mu.Lock()
			flushed = append(flushed, label)
			mu.Unlock()
		}
	}
	dml250 := helper.DML2Event("test", "t1", "insert into test.t1 values (2, 20)")
	dml250.CommitTs = 250
	dml250.AddPostFlushFunc(record("t1:dml@250"))

	// Pending Simple DML at CommitTs=200 must cap effectiveW at 199 even when W=300.
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 0, Offset: 1, Value: dmlMsgs[0].Value},
	}))
	fPending := <-group.Output()
	require.NoError(t, fPending.Ready(t.Context()))
	require.Empty(t, fPending.Events)
	require.Len(t, fPending.Pending, 1)
	require.Equal(t, uint64(200), c.acceptFuture(fPending))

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
	c.acceptFuture(&decode.Future{
		Payload: &source.Payload{Partition: 0, Offset: 2},
		Events: []event.Event{
			ddl220,
			dml250,
			&event.ResolvedEvent{ResolvedTs: 300},
		},
	})
	c.acceptFuture(&decode.Future{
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

	c.acceptFuture(fBoot)
	require.Zero(t, c.waitingCount)
	require.Zero(t, c.minWaitingTs)
	q := c.pendingDML[bootDDL.TableInfo.TableName.TableID]
	require.NotNil(t, q)
	require.Len(t, q.rows, 2)
	require.Equal(t, uint64(200), q.rows[0].CommitTs)
	q.rows[0].AddPostFlushFunc(record("t1:dml@200"))

	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, uint64(300), c.effectiveWatermark())
	require.Equal(t, uint64(300), group.Schemas().ReleasedWatermark())
	require.Equal(t, []string{"t1:dml@200", "t1:ddl@220", "t1:dml@250"}, flushed)
	require.Equal(t, uint64(300), w.Checkpoint())
}

func TestConductorBlockedTableReentersReadyHeapAndCreateTableLike(t *testing.T) {
	c := New(&stubReader{partitions: 0}, codecCommon.NewTableInfoProvider(), nil)
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())

	writerCtx, cancel := context.WithCancel(t.Context())
	writerDone := make(chan error, 1)
	go func() {
		writerDone <- w.Start(writerCtx)
	}()
	defer func() {
		cancel()
		<-writerDone
	}()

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
	c.accept(ddl150, &source.Payload{})
	c.accept(newDML(160, "t1:dml@160"), &source.Payload{})
	require.Empty(t, c.readyHeap)
	require.Len(t, c.pendingDML, 1)
	require.Negative(t, c.pendingDML[1].heapIndex)

	c.accept(newDML(140, "t1:dml@140"), &source.Payload{})
	require.Len(t, c.readyHeap, 1)
	require.GreaterOrEqual(t, c.pendingDML[1].heapIndex, 0)

	c.advanceWatermark(150, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t1:dml@140", "t1:ddl@150"}, flushed)

	// CREATE TABLE ... LIKE ... references a source table, so it must wait for W >= FinishedTs.
	createLike := &event.DDLEvent{
		FinishedTs: 200,
		Type:       byte(model.ActionCreateTable),
		SchemaName: "test",
		TableName:  "t2",
		Query:      "CREATE TABLE test.t2 LIKE test.t1",
	}
	createLike.AddPostFlushFunc(record("t2:create_like@200"))
	c.accept(createLike, &source.Payload{})
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t1:dml@140", "t1:ddl@150"}, flushed)

	c.advanceWatermark(200, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"t1:dml@140", "t1:ddl@150", "t1:dml@160", "t2:create_like@200"}, flushed)
}

func TestConductorCreateTableLikeMarksOnlyCreatedTableProcessed(t *testing.T) {
	reader := &stubSchemaNotifierReader{}
	c := New(reader, codecCommon.NewTableInfoProvider(), nil)

	createLike := &event.DDLEvent{
		FinishedTs: 200,
		Type:       byte(model.ActionCreateTable),
		SchemaName: "test",
		TableName:  "t2",
		Query:      "CREATE TABLE test.t2 LIKE test.t1",
	}
	c.accept(createLike, &source.Payload{})
	require.Len(t, reader.processed, 1)
	require.Equal(t, uint64(200), reader.processed[0].timestamp)
	require.Equal(t, []event.SchemaTableName{{SchemaName: "test", TableName: "t2"}}, reader.processed[0].tables)
	require.Equal(t, []event.SchemaTableName{
		{SchemaName: "test", TableName: "t2"},
		{SchemaName: "test", TableName: "t1"},
	}, createLike.BlockedTableNames)
}

func TestConductorWaitsWatermarkForOutOfOrderCreateDDLs(t *testing.T) {
	c := New(&stubReader{partitions: 2}, codecCommon.NewTableInfoProvider(), nil)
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
	c.accept(createTable, &source.Payload{Partition: 0})
	c.advanceWatermark(120, 0)
	require.NoError(t, c.flush(t.Context(), w))
	require.Empty(t, flushed)

	c.accept(createDB, &source.Payload{Partition: 1})
	c.advanceWatermark(120, 1)
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, []string{"create_db@100", "create_table@120"}, flushed)
}

func TestConductorFlushDrainsWholeCommitTsGroupAndPreservesRoundBoundForZeroTs(t *testing.T) {
	var flushedCount atomic.Int32
	var drainedOrder []int64
	var observedPendingT2OnT1 []int
	var observedRemainingOnZero []int

	c := New(&stubReader{partitions: 0}, codecCommon.NewTableInfoProvider(), nil)
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())

	writerCtx, cancel := context.WithCancel(t.Context())
	writerDone := make(chan error, 1)
	go func() {
		writerDone <- w.Start(writerCtx)
	}()
	defer func() {
		cancel()
		<-writerDone
	}()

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
				drainedOrder = append(drainedOrder, tableID)
				if tableID == 1 && c.pendingDML[2] != nil {
					observedPendingT2OnT1 = append(observedPendingT2OnT1, len(c.pendingDML[2].rows))
				}
				return
			}
			var remaining int
			if q := c.pendingDML[1]; q != nil {
				remaining = len(q.rows)
			}
			observedRemainingOnZero = append(observedRemainingOnZero, remaining)
		})
		return dml
	}

	// Queue roundRows+5 rows for t1@100 and 2 rows for t2@100 (both with Delete & Insert).
	t1GroupRows := roundRows + 5
	c.accept(newDML(1, t1Info, 100, common.RowTypeDelete), &source.Payload{})
	for i := 1; i < t1GroupRows; i++ {
		c.accept(newDML(1, t1Info, 100, common.RowTypeInsert), &source.Payload{})
	}
	c.accept(newDML(2, t2Info, 100, common.RowTypeInsert), &source.Payload{})
	c.accept(newDML(2, t2Info, 100, common.RowTypeDelete), &source.Payload{})

	c.advanceWatermark(100, 0)
	require.NoError(t, c.flush(t.Context(), w))

	// Entire t1@100 group (including rows past roundRows) must drain contiguously in a single
	// flush round before t2@100 begins.
	require.Len(t, drainedOrder, t1GroupRows+2)
	require.Len(t, observedPendingT2OnT1, t1GroupRows)
	for i := range t1GroupRows {
		require.Equal(t, int64(1), drainedOrder[i])
		require.Equal(t, 2, observedPendingT2OnT1[i])
	}
	require.Equal(t, int64(2), drainedOrder[t1GroupRows])
	require.Equal(t, int64(2), drainedOrder[t1GroupRows+1])
	require.Equal(t, int32(t1GroupRows+2), flushedCount.Load())

	// CommitTs == 0 rows must still honor roundRows instead of draining unboundedly in one round.
	flushedCount.Store(0)
	zeroRows := roundRows + 10
	for range zeroRows {
		c.accept(newDML(1, t1Info, 0, common.RowTypeInsert), &source.Payload{})
	}
	require.NoError(t, c.flush(t.Context(), w))
	require.Len(t, observedRemainingOnZero, zeroRows)
	require.Equal(t, 10, observedRemainingOnZero[roundRows-1])
	require.Equal(t, 0, observedRemainingOnZero[roundRows])
	require.Equal(t, int32(zeroRows), flushedCount.Load())
}

type checkValidator struct {
	mu     sync.Mutex
	checks map[uint64][2]int64
}

func (v *checkValidator) CheckDML(dml *event.DMLEvent, partition int32, offset int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.checks[dml.CommitTs] = [2]int64{int64(partition), offset}
}

func TestConductorSimpleCrossPartitionWakeupAndPrePostSchema(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	preDDL := helper.DDL2Event("create table test.t1(id int primary key, v int)")
	preDML := helper.DML2Event("test", "t1", "insert into test.t1 values (1, 10)")
	alterDDL := helper.DDL2Event("alter table test.t1 add column c int")
	postDML := helper.DML2Event("test", "t1", "insert into test.t1 values (2, 20, 30)")
	t2BootDDL := helper.DDL2Event("create table test.t2(id int primary key, v int)")
	t2DML := helper.DML2Event("test", "t2", "insert into test.t2 values (3, 30)")

	preDDL.TableInfo.UpdateTS = 100
	preDML.TableInfo.UpdateTS = 100
	alterDDL.FinishedTs = 200
	alterDDL.TableInfo.UpdateTS = 200
	alterDDL.MultipleTableInfos = []*common.TableInfo{alterDDL.TableInfo, preDDL.TableInfo}
	postDML.TableInfo.UpdateTS = 200
	t2BootDDL.TableInfo.UpdateTS = 60
	t2DML.TableInfo.UpdateTS = 60

	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	preRow, ok := preDML.GetNextRow()
	require.True(t, ok)
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		TableInfo:      preDML.TableInfo,
		CommitTs:       180,
		Event:          preRow,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}))
	preMsgs := enc.Build()
	require.Len(t, preMsgs, 1)

	postRow, ok := postDML.GetNextRow()
	require.True(t, ok)
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		TableInfo:      postDML.TableInfo,
		CommitTs:       210,
		Event:          postRow,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}))
	postMsgs := enc.Build()
	require.Len(t, postMsgs, 1)

	t2Row, ok := t2DML.GetNextRow()
	require.True(t, ok)
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		TableInfo:      t2DML.TableInfo,
		CommitTs:       190,
		Event:          t2Row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}))
	t2Msgs := enc.Build()
	require.Len(t, t2Msgs, 1)

	alterMsg, err := enc.EncodeDDLEvent(alterDDL)
	require.NoError(t, err)
	t2BootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t2BootDDL.TableInfo))
	require.NoError(t, err)

	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/topic")
	require.NoError(t, err)
	validator := &checkValidator{checks: make(map[uint64][2]int64)}
	group := decode.NewGroup(t.Context(), decode.Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
		Validator:     validator,
	})

	runCtx, cancelRun := context.WithCancel(t.Context())
	runDone := make(chan error, 1)
	go func() {
		runDone <- group.Run(runCtx)
	}()
	defer func() {
		cancelRun()
		require.ErrorIs(t, <-runDone, context.Canceled)
		group.Close()
	}()

	c := New(&stubReader{partitions: 4}, group.Schemas(), group)
	w := writer.New(t.Context(), "blackhole://", config.GetDefaultReplicaConfig())

	writerCtx, cancelWriter := context.WithCancel(t.Context())
	writerDone := make(chan error, 1)
	go func() {
		writerDone <- w.Start(writerCtx)
	}()
	defer func() {
		cancelWriter()
		<-writerDone
	}()

	const t1PreCount = 150
	const t2Count = 2
	var payloads []*source.Payload
	for i := range t1PreCount {
		payloads = append(payloads, &source.Payload{
			Partition: 0,
			Offset:    int64(10 + i),
			Value:     preMsgs[0].Value,
		})
	}
	payloads = append(payloads, &source.Payload{
		Partition: 1,
		Offset:    20,
		Value:     postMsgs[0].Value,
	})
	for i := range t2Count {
		payloads = append(payloads, &source.Payload{
			Partition: 2,
			Offset:    int64(200 + i),
			Value:     t2Msgs[0].Value,
		})
	}

	addErr := make(chan error, 1)
	go func() {
		addErr <- group.Add(t.Context(), payloads)
	}()
	for range len(payloads) {
		f := <-group.Output()
		require.NoError(t, f.Ready(t.Context()))
		c.acceptFuture(f)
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
	c.acceptFuture(fBoot2)
	require.Equal(t, t1PreCount+1, c.waitingCount)
	require.Equal(t, uint64(180), c.minWaitingTs)

	// ALTER wakes both PreTableSchema (t1@180) and post-DDL (t1@210) waiters with original partition/offset.
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 3, Offset: 2, Value: alterMsg.Value},
	}))
	fAlter := <-group.Output()
	require.NoError(t, fAlter.Ready(t.Context()))
	c.acceptFuture(fAlter)
	require.Empty(t, c.waiting)
	require.Zero(t, c.waitingCount)
	require.Zero(t, c.minWaitingTs)

	validator.mu.Lock()
	require.Equal(t, [2]int64{0, 10 + t1PreCount - 1}, validator.checks[180])
	require.Equal(t, [2]int64{1, 20}, validator.checks[210])
	require.Equal(t, [2]int64{2, 201}, validator.checks[190])
	validator.mu.Unlock()

	for p := range int32(4) {
		c.advanceWatermark(250, p)
	}
	require.NoError(t, c.flush(t.Context(), w))
	require.Equal(t, uint64(250), w.Checkpoint())
}

func TestConductorDDLWakesAllMultipleTableInfos(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	d1 := helper.DDL2Event("create table test.t1(id int primary key, v int)")
	d2 := helper.DDL2Event("create table test.t2(id int primary key, v int)")
	d3 := helper.DDL2Event("create table test.t3(id int primary key, v int)")
	d3.TableInfo.UpdateTS = 300
	d3DML := helper.DML2Event("test", "t3", "insert into test.t3 values (1, 10)")

	cfg := codecCommon.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)
	row, ok := d3DML.GetNextRow()
	require.True(t, ok)
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		TableInfo:      d3.TableInfo,
		CommitTs:       310,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}))
	msgs := enc.Build()

	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/topic")
	require.NoError(t, err)
	group := decode.NewGroup(t.Context(), decode.Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
	})
	runCtx, cancel := context.WithCancel(t.Context())
	runDone := make(chan error, 1)
	go func() {
		runDone <- group.Run(runCtx)
	}()
	defer func() {
		cancel()
		require.ErrorIs(t, <-runDone, context.Canceled)
		group.Close()
	}()

	c := New(&stubReader{partitions: 1}, group.Schemas(), group)
	require.NoError(t, group.Add(t.Context(), []*source.Payload{{Partition: 0, Offset: 1, Value: msgs[0].Value}}))
	f := <-group.Output()
	require.NoError(t, f.Ready(t.Context()))
	c.acceptFuture(f)
	require.Equal(t, 1, c.waitingCount)
	require.Equal(t, uint64(310), c.minWaitingTs)

	// DDL carries three tables; the 3rd table in MultipleTableInfos must still wake t3's waiting DML.
	c.accept(&event.DDLEvent{
		FinishedTs:         300,
		SchemaName:         "test",
		TableName:          "t1",
		Query:              "DROP TABLE test.t1, test.t2, test.t3",
		TableInfo:          d1.TableInfo,
		MultipleTableInfos: []*common.TableInfo{d1.TableInfo, d2.TableInfo, d3.TableInfo},
	}, &source.Payload{Partition: 0, Offset: 2})

	require.Empty(t, c.waiting)
	require.Zero(t, c.waitingCount)
	require.Zero(t, c.minWaitingTs)
	c.advanceWatermark(400, 0)
	require.Equal(t, uint64(400), c.effectiveWatermark())
}

func TestConductorMemoryBoundsForPositionsAndQueues(t *testing.T) {
	c := New(&stubReader{partitions: 1}, codecCommon.NewTableInfoProvider(), nil)

	// Consecutive positions sharing the same through coalesce onto the latest Ack.
	var lastAcked int
	for i := 1; i <= 5; i++ {
		idx := i
		c.recordPosition(200, &source.Payload{
			Partition: 0,
			Ack:       func(context.Context) error { lastAcked = idx; return nil },
		})
	}
	require.Len(t, c.positions[0], 1)

	// Once through <= checkpoint, recordPosition must not overwrite the ack slot in flight.
	c.observeCheckpoint(200)
	c.recordPosition(200, &source.Payload{
		Partition: 0,
		Ack:       func(context.Context) error { lastAcked = 99; return nil },
	})
	require.Len(t, c.positions[0], 2)
	c.ackPositions(t.Context(), 200)
	require.Equal(t, 99, lastAcked)

	// dropPositions shrinks oversized slice when len*4 < cap.
	c.positions[0] = make([]sourcePosition, 200, 2048)
	c.dropPositions(0, 100)
	require.Len(t, c.positions[0], 100)
	require.Less(t, cap(c.positions[0]), 512)

	// popDDL releases backing array when empty.
	c.queueDDL(&event.DDLEvent{FinishedTs: 10, Query: "CREATE DATABASE d1"})
	_ = c.popDDL()
	require.Nil(t, c.pendingDDL)

	// popDML compacts tableQueue.rows after draining a spike without reaching 0.
	const totalRows = 1200
	for i := range totalRows {
		c.queueDML(&event.DMLEvent{PhysicalTableID: 7, CommitTs: uint64(100 + i)})
	}
	q := c.pendingDML[7]
	require.GreaterOrEqual(t, cap(q.rows), totalRows)
	for i := range 1050 {
		c.popDML(&event.DMLEvent{PhysicalTableID: 7, CommitTs: uint64(100 + i)})
	}
	require.Equal(t, 150, len(q.rows))
	require.Less(t, cap(q.rows), 512)
}
