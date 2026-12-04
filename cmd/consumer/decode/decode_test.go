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

package decode

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/jarcoal/httpmock"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	sourcemock "github.com/pingcap/ticdc/cmd/consumer/source/mock"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/pkg/cloudstorage"
	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/debezium"
	"github.com/pingcap/ticdc/pkg/sink/codec/open"
	"github.com/pingcap/ticdc/pkg/sink/codec/schemamanager"
	"github.com/pingcap/ticdc/pkg/sink/codec/simple"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func newTestTableInfo(id int64, name string, updateTS uint64, colNames ...string) *commonType.TableInfo {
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
	return commonType.WrapTableInfo("test", &model.TableInfo{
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

func newInsertDML(info *commonType.TableInfo, commitTs uint64, vals ...int64) *event.DMLEvent {
	chk := chunk.NewChunkWithCapacity(info.GetFieldSlice(), 1)
	for i, val := range vals {
		chk.AppendInt64(i, val)
	}
	dml := event.NewDMLEvent(commonType.DispatcherID{}, info.TableName.TableID, commitTs-10, commitTs, info)
	dml.Rows = chk
	dml.RowTypes = []commonType.RowType{commonType.RowTypeInsert}
	dml.Length = 1
	return dml
}

func waitReady(t *testing.T, f *Future, runDone chan error) {
	t.Helper()
	select {
	case <-f.done:
	case err := <-runDone:
		runDone <- err
		require.NoError(t, err, "decoder group exited before future became ready")
		t.Fatal("decoder group exited before future became ready")
	case <-t.Context().Done():
		require.NoError(t, context.Cause(t.Context()))
	}
}

func TestDecodeStorageCanalJSONSharesAlignedTableInfo(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"

	group := &Group{codecConfig: cfg}
	row1 := `{"id":0,"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":4},"mysqlType":{"id":"int","v":"int"},"data":[{"id":"1","v":"10"}],"old":null,"_tidb":{"commitTs":200}}`
	row2 := `{"id":0,"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":4},"mysqlType":{"id":"int","v":"int"},"data":[{"id":"2","v":"20"}],"old":null,"_tidb":{"commitTs":201}}`

	const tableVersion uint64 = 150
	const tableID int64 = 42
	f := &Future{
		Payload: &source.Payload{
			Value: []byte(row1 + "\n" + row2 + "\n"),
			File: &source.File{
				TableID: tableID,
				Schema: &cloudstorage.SchemaFile{
					Schema:       "test",
					Table:        "t1",
					TableVersion: tableVersion,
					Columns: []cloudstorage.TableCol{
						{Name: "id", Tp: "int", IsPK: "true"},
						{Name: "v", Tp: "int", Nullable: "true"},
					},
				},
			},
		},
	}

	require.NoError(t, group.decodeStorage(t.Context(), f))
	require.Len(t, f.Events, 2)

	dml1 := f.Events[0].(*event.DMLEvent)
	dml2 := f.Events[1].(*event.DMLEvent)
	t.Cleanup(func() {
		dml1.PostFlush()
		dml2.PostFlush()
	})

	require.Same(t, dml1.TableInfo, dml2.TableInfo)
	require.Equal(t, tableVersion, dml1.TableInfo.UpdateTS)
	require.Equal(t, tableID, dml1.PhysicalTableID)
	require.Equal(t, tableID, dml2.PhysicalTableID)
}

func TestDecodeGroupBroadcastDDLDedupBootstrapAndStaleSkip(t *testing.T) {
	t1Info := newTestTableInfo(1, "t1", 50, "id", "v")
	ddlEvent := &event.DDLEvent{
		FinishedTs: 100,
		Type:       byte(model.ActionCreateTable),
		SchemaName: "test",
		TableName:  "t1",
		Query:      "create table test.t1(id int primary key, v int)",
		TableInfo:  t1Info,
		BlockedTables: &event.InfluencedTables{
			InfluenceType: event.InfluenceTypeNormal,
			TableIDs:      []int64{t1Info.TableName.TableID},
		},
	}
	dmlEvent := newInsertDML(t1Info, 200, 1, 10)
	t2Info := newTestTableInfo(2, "t2", 150, "id")

	cfg := common.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	ddlMsg, err := enc.EncodeDDLEvent(ddlEvent)
	require.NoError(t, err)
	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(t2Info))
	require.NoError(t, err)
	dmlVal := encodeSimpleRow(t, enc, dmlEvent, 200)

	schemas := common.NewTableInfoProvider()
	newSimple := func() common.EventDecoder {
		raw, err := simple.NewDecoder(t.Context(), cfg, nil, nil)
		require.NoError(t, err)
		raw.ShareTableInfo(schemas)
		return raw
	}
	group := &Group{
		codecConfig: cfg,
		schemas:     schemas,
	}
	dec0 := newSimple()
	dec1 := newSimple()

	// Partition 1 decodes and forwards the DDL.
	f1 := &Future{Payload: &source.Payload{Partition: 1, Value: ddlMsg.Value}}
	require.NoError(t, group.decodeInput(t.Context(), dec1, f1))
	require.Len(t, f1.Events, 1)

	// Partition 0 also forwards the DDL so Conductor can deduplicate in accept order.
	f0 := &Future{Payload: &source.Payload{Partition: 0, Value: ddlMsg.Value}}
	require.NoError(t, group.decodeInput(t.Context(), dec0, f0))
	require.Len(t, f0.Events, 1)

	// Bootstrap updates shared schemas and forwards the Bootstrap event to conductor.
	fBoot := &Future{Payload: &source.Payload{Partition: 1, Value: bootMsg.Value}}
	require.NoError(t, group.decodeInput(t.Context(), dec1, fBoot))
	require.Len(t, fBoot.Events, 1)
	bootEvent := fBoot.Events[0].(*event.DDLEvent)
	require.True(t, bootEvent.IsBootstrap)
	require.NotNil(t, schemas.Read("test", "t2", 150))

	// Replayed DML with CommitTs <= ReleasedWatermark is skipped without emitting Pending.
	schemas.ReleaseBefore(200)
	fStale := &Future{Payload: &source.Payload{Partition: 0, Value: dmlVal}}
	require.NoError(t, group.decodeInput(t.Context(), dec0, fStale))
	require.Empty(t, fStale.Events)
	require.Empty(t, fStale.Pending)
}

func TestDecodeGroupConcurrentPoolPreservesOrderAndDynamicPartitions(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true

	// 1. MQ group decoupled from partitions handles partition counts > decodeConcurrency and preserves submission order.
	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/test-topic")
	require.NoError(t, err)
	opts := Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
	}

	group := NewGroup(t.Context(), opts)
	require.Len(t, group.decoders, decodeConcurrency)
	require.Len(t, group.queues, decodeConcurrency)

	runCtx, cancel := context.WithCancel(t.Context())
	runDone := make(chan error, 1)
	go func() {
		runDone <- group.Run(runCtx)
	}()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-runDone, context.Canceled)
		group.Close()
	})

	partitions := []int32{0, 1, 5, 17, 35}
	var payloads []*source.Payload
	for i, part := range partitions {
		val := fmt.Appendf(nil,
			`{"id":0,"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4},"mysqlType":{"id":"int"},"data":[{"id":"1"}],"old":null,"_tidb":{"commitTs":%d}}`,
			100+i,
		)
		payloads = append(payloads, &source.Payload{Partition: part, Value: val})
	}
	require.NoError(t, group.Add(t.Context(), payloads))

	for i, part := range partitions {
		f := <-group.Output()
		waitReady(t, f, runDone)
		require.Equal(t, part, f.Payload.Partition)
		require.Len(t, f.Events, 1)
		dml := f.Events[0].(*event.DMLEvent)
		dml.PostFlush()
		require.Equal(t, uint64(100+i), dml.CommitTs)
	}

	// 2. Storage group decodes across multiple concurrent decoders while preserving submission order.
	storageURI, err := url.Parse("file://" + t.TempDir())
	require.NoError(t, err)
	storageOpts := Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   storageURI,
	}

	storageGroup := NewGroup(t.Context(), storageOpts)
	storageCtx, storageCancel := context.WithCancel(t.Context())
	storageDone := make(chan error, 1)
	go func() {
		storageDone <- storageGroup.Run(storageCtx)
	}()
	t.Cleanup(func() {
		storageCancel()
		require.ErrorIs(t, <-storageDone, context.Canceled)
		storageGroup.Close()
	})

	var storagePayloads []*source.Payload
	for i := range 4 {
		val := fmt.Appendf(nil,
			`{"id":0,"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4},"mysqlType":{"id":"int"},"data":[{"id":"1"}],"old":null,"_tidb":{"commitTs":%d}}`,
			200+i,
		)
		storagePayloads = append(storagePayloads, &source.Payload{
			Value: val,
			File: &source.File{
				TableID: int64(10 + i),
				Schema: &cloudstorage.SchemaFile{
					Schema:       "test",
					Table:        "t1",
					TableVersion: 150,
					Columns:      []cloudstorage.TableCol{{Name: "id", Tp: "int", IsPK: "true"}},
				},
			},
		})
	}
	require.NoError(t, storageGroup.Add(t.Context(), storagePayloads))

	for i := range 4 {
		f := <-storageGroup.Output()
		waitReady(t, f, storageDone)
		dml := f.Events[0].(*event.DMLEvent)
		dml.PostFlush()
		require.Equal(t, uint64(200+i), dml.CommitTs)
	}
}

func TestDecodeGroupDebeziumAvroSharesSchemaManager(t *testing.T) {
	const registryURL = "http://127.0.0.1:8081"

	httpmock.Activate()
	defer httpmock.DeactivateAndReset()

	var (
		mu         sync.Mutex
		nextID     int
		schemas    = make(map[int]string)
		lookupHits atomic.Int32
	)
	httpmock.RegisterResponder(http.MethodGet, registryURL, httpmock.NewStringResponder(http.StatusOK, "{}"))
	httpmock.RegisterResponder(http.MethodPost, `=~^http://127\.0\.0\.1:8081/subjects/.+/versions$`,
		func(r *http.Request) (*http.Response, error) {
			body, err := io.ReadAll(r.Body)
			require.NoError(t, err)
			var req struct {
				Schema string `json:"schema"`
			}
			require.NoError(t, json.Unmarshal(body, &req))
			mu.Lock()
			nextID++
			id := nextID
			schemas[id] = req.Schema
			mu.Unlock()
			return httpmock.NewJsonResponse(http.StatusOK, map[string]int{"id": id})
		})
	httpmock.RegisterResponder(http.MethodGet, `=~^http://127\.0\.0\.1:8081/schemas/ids/\d+$`,
		func(r *http.Request) (*http.Response, error) {
			lookupHits.Add(1)
			id, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/schemas/ids/"))
			require.NoError(t, err)
			mu.Lock()
			schema, ok := schemas[id]
			mu.Unlock()
			if !ok {
				return httpmock.NewStringResponse(http.StatusNotFound, "Not Found"), nil
			}
			return httpmock.NewJsonResponse(http.StatusOK, map[string]any{"id": id, "schema": schema})
		})

	cfg := common.NewConfig(config.ProtocolDebeziumAvro)
	cfg.AvroConfluentSchemaRegistry = registryURL
	cfg.EnableTiDBExtension = true
	cfg.AvroEnableWatermark = true

	encMgr, err := schemamanager.NewConfluentSchemaManager(t.Context(), registryURL, nil)
	require.NoError(t, err)
	defer encMgr.Close()

	encoder, err := debezium.NewAvroBatchEncoder(cfg, "db1", encMgr)
	require.NoError(t, err)
	msg, err := encoder.EncodeCheckpointEvent(12345)
	require.NoError(t, err)
	require.NotNil(t, msg)

	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/test-topic")
	require.NoError(t, err)
	opts := Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
	}

	group := NewGroup(t.Context(), opts)
	require.NotNil(t, group.schemaManager)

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

	var payloads []*source.Payload
	for p := range int32(20) {
		payloads = append(payloads, &source.Payload{Partition: p, Key: msg.Key, Value: msg.Value})
	}
	require.NoError(t, group.Add(t.Context(), payloads))

	for range payloads {
		f := <-group.Output()
		waitReady(t, f, runDone)
		require.Len(t, f.Events, 1)
		resolved := f.Events[0].(*event.ResolvedEvent)
		require.Equal(t, uint64(12345), resolved.ResolvedTs)
	}
	// Shared SchemaManager singleflights and caches lookup across all decoders.
	require.Equal(t, int32(len(schemas)), lookupHits.Load())
}

func encodeSimpleRow(t *testing.T, enc common.EventEncoder, dml *event.DMLEvent, commitTs uint64) []byte {
	t.Helper()
	row, ok := dml.GetNextRow()
	require.True(t, ok)
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		TableInfo:      dml.TableInfo,
		CommitTs:       commitTs,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}))
	msgs := enc.Build()
	require.Len(t, msgs, 1)
	return msgs[0].Value
}

func TestDecodeGroupSimplePendingAndDecodePending(t *testing.T) {
	preInfo := newTestTableInfo(1, "t1", 100, "id", "v")
	postInfo := newTestTableInfo(1, "t1", 200, "id", "v", "c")
	preDML := newInsertDML(preInfo, 100, 1, 10)
	postDML := newInsertDML(postInfo, 200, 2, 20, 30)
	alterDDL := &event.DDLEvent{
		FinishedTs:         200,
		Type:               byte(model.ActionAddColumn),
		SchemaName:         "test",
		TableName:          "t1",
		Query:              "alter table test.t1 add column c int",
		TableInfo:          postInfo,
		MultipleTableInfos: []*commonType.TableInfo{postInfo, preInfo},
		BlockedTables: &event.InfluencedTables{
			InfluenceType: event.InfluenceTypeNormal,
			TableIDs:      []int64{postInfo.TableName.TableID},
		},
	}

	cfg := common.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	preVal := encodeSimpleRow(t, enc, preDML, 180)
	postVal := encodeSimpleRow(t, enc, postDML, 210)

	alterMsg, err := enc.EncodeDDLEvent(alterDDL)
	require.NoError(t, err)

	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/topic")
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	validator := sourcemock.NewMockValidator(ctrl)
	gomock.InOrder(
		validator.EXPECT().CheckDML(gomock.Any(), int32(0), int64(10)).Times(1),
		validator.EXPECT().CheckDML(gomock.Any(), int32(1), int64(20)).Times(1),
	)
	group := NewGroup(t.Context(), Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
		Validator:     validator,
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

	// Submit >128 missing-schema DMLs concurrently; Output drains them via Pending without blocking.
	const totalMissing = 130
	missingPayloads := make([]*source.Payload, 0, totalMissing+1)
	for i := range totalMissing {
		missingPayloads = append(missingPayloads, &source.Payload{
			Partition: 0,
			Offset:    int64(i),
			Value:     preVal,
		})
	}
	missingPayloads = append(missingPayloads, &source.Payload{Partition: 1, Offset: 20, Value: postVal})

	addErr := make(chan error, 1)
	go func() {
		addErr <- group.Add(t.Context(), missingPayloads)
	}()

	var (
		prePending  *simple.PendingMessage
		postPending *simple.PendingMessage
	)
	for range len(missingPayloads) {
		f := <-group.Output()
		waitReady(t, f, runDone)
		require.Empty(t, f.Events)
		require.Len(t, f.Pending, 1)
		if f.Payload.Partition == 0 {
			prePending = f.Pending[0]
			continue
		}
		postPending = f.Pending[0]
	}
	require.NoError(t, <-addErr)
	require.NotNil(t, prePending)
	require.NotNil(t, postPending)

	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 2, Offset: 30, Value: alterMsg.Value},
	}))
	fAlter := <-group.Output()
	waitReady(t, fAlter, runDone)
	require.Len(t, fAlter.Events, 1)
	alterEvent := fAlter.Events[0].(*event.DDLEvent)
	require.NotNil(t, alterEvent)

	// Conductor decodes parked pre- and post-schema DMLs through DecodePending.
	dml180 := group.DecodePending(prePending, alterEvent.MultipleTableInfos[1], 0, 10)
	dml210 := group.DecodePending(postPending, alterEvent.TableInfo, 1, 20)
	dml180.PostFlush()
	dml210.PostFlush()
	require.Equal(t, uint64(180), dml180.CommitTs)
	require.Equal(t, uint64(210), dml210.CommitTs)

	// Duplicate ALTER still forwards the DDL event; Conductor deduplicates in accept order.
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 3, Offset: 40, Value: alterMsg.Value},
	}))
	fDup := <-group.Output()
	waitReady(t, fDup, runDone)
	require.Len(t, fDup.Events, 1)
	require.Equal(t, uint64(200), fDup.Events[0].GetCommitTs())
}

func TestDecodeGroupPreservesRequireWatermarkGateAcrossCleanup(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"

	upstreamURI, err := url.Parse("file://" + t.TempDir())
	require.NoError(t, err)
	group := NewGroup(t.Context(), Options{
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

	schema := &cloudstorage.SchemaFile{
		Schema:       "test",
		Table:        "t1",
		TableVersion: 100,
		Columns: []cloudstorage.TableCol{
			{Name: "id", Tp: "int", IsPK: "true"},
			{Name: "v", Tp: "int", Nullable: "true"},
		},
	}
	row := `{"id":0,"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4,"v":4},"mysqlType":{"id":"int","v":"int"},"data":[{"id":"1","v":"10"}],"old":null,"_tidb":{"commitTs":150}}` + "\n"

	for _, flagged := range []bool{false, true} {
		require.NoError(t, group.Add(t.Context(), []*source.Payload{{
			Value: []byte(row),
			File: &source.File{
				TableID:              42,
				Schema:               schema,
				RequireWatermarkGate: flagged,
			},
		}}))
		f := <-group.Output()
		waitReady(t, f, runDone)
		require.NotNil(t, f.Payload)
		require.Nil(t, f.Payload.File)
		require.Equal(t, flagged, f.RequireWatermarkGate)
		for _, ev := range f.Events {
			if dml, ok := ev.(*event.DMLEvent); ok {
				dml.PostFlush()
			}
		}
	}
}

func TestDecodeGroupOpenSkipsRowsAndSynchronizesDDLBarrier(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolOpen)
	enc, err := open.NewBatchEncoder(cfg, nil)
	require.NoError(t, err)

	intFT := types.NewFieldType(mysql.TypeLong)
	intFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	tInfo := commonType.WrapTableInfo("test", &model.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("t1"),
		PKIsHandle: true,
		UpdateTS:   100,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
		},
	})

	// Batch 1: commitTs 100 and 120 are <= checkpoint(120) so both skip; 150 stays.
	for i, ts := range []uint64{100, 120, 150} {
		chk := chunk.NewChunkWithCapacity(tInfo.GetFieldSlice(), 1)
		chk.AppendInt64(0, int64(i+1))
		require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
			TableInfo: tInfo, CommitTs: ts,
			Event:          event.RowChange{Row: chk.GetRow(0), RowType: commonType.RowTypeInsert},
			ColumnSelector: columnselector.NewDefaultColumnSelector(), Callback: func() {},
		}))
	}
	batch1 := enc.Build()
	require.Len(t, batch1, 1)

	// DDL@160 invalidates schema before Batch 2 DML@180.
	ddlMsg, err := enc.EncodeDDLEvent(&event.DDLEvent{
		SchemaName: "test",
		TableName:  "t1",
		FinishedTs: 160,
		Type:       byte(model.ActionAddColumn),
		Query:      "ALTER TABLE test.t1 ADD COLUMN c INT",
	})
	require.NoError(t, err)
	require.True(t, openPayloadHasDDL(ddlMsg.Key))
	require.False(t, openPayloadHasDDL(batch1[0].Key))

	tInfoAfter := commonType.WrapTableInfo("test", &model.TableInfo{
		ID:         1,
		Name:       ast.NewCIStr("t1"),
		PKIsHandle: true,
		UpdateTS:   160,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0, FieldType: *intFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
			{ID: 2, Name: ast.NewCIStr("c"), Offset: 1, FieldType: *intFT, State: model.StatePublic, Version: model.CurrLatestColumnInfoVersion},
		},
	})
	chkAfter := chunk.NewChunkWithCapacity(tInfoAfter.GetFieldSlice(), 1)
	chkAfter.AppendInt64(0, 99)
	chkAfter.AppendInt64(1, 777)
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		TableInfo: tInfoAfter, CommitTs: 180,
		Event:          event.RowChange{Row: chkAfter.GetRow(0), RowType: commonType.RowTypeInsert},
		ColumnSelector: columnselector.NewDefaultColumnSelector(), Callback: func() {},
	}))
	batch2 := enc.Build()
	require.Len(t, batch2, 1)

	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/topic?protocol=open-protocol")
	require.NoError(t, err)
	group := NewGroup(t.Context(), Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   upstreamURI,
	})
	var durable atomic.Uint64
	durable.Store(120)
	group.SetDurableCheckpoint(durable.Load)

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

	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 0, Offset: 1, Key: batch1[0].Key, Value: batch1[0].Value},
		{Partition: 0, Offset: 2, Key: ddlMsg.Key, Value: ddlMsg.Value},
		{Partition: 0, Offset: 3, Key: batch2[0].Key, Value: batch2[0].Value},
	}))

	f1 := <-group.Output()
	waitReady(t, f1, runDone)
	require.Equal(t, int64(2), f1.SkippedRows)
	require.Len(t, f1.Events, 1)
	dml1 := f1.Events[0].(*event.DMLEvent)
	require.Equal(t, uint64(150), dml1.CommitTs)
	require.Len(t, dml1.TableInfo.GetColumns(), 1)
	dml1.PostFlush()

	fDDL := <-group.Output()
	waitReady(t, fDDL, runDone)
	require.Len(t, fDDL.Events, 1)

	f2 := <-group.Output()
	waitReady(t, f2, runDone)
	require.Zero(t, f2.SkippedRows)
	require.Len(t, f2.Events, 1)
	dml2 := f2.Events[0].(*event.DMLEvent)
	require.Equal(t, uint64(180), dml2.CommitTs)
	require.Len(t, dml2.TableInfo.GetColumns(), 2)
	dml2.PostFlush()
}
