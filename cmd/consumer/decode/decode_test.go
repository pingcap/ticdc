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

	"github.com/jarcoal/httpmock"
	"github.com/pingcap/ticdc/cmd/consumer/ddl"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/pkg/cloudstorage"
	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/debezium"
	"github.com/pingcap/ticdc/pkg/sink/codec/schemamanager"
	"github.com/pingcap/ticdc/pkg/sink/codec/simple"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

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
	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	ddlEvent := helper.DDL2Event("create table test.t1(id int primary key, v int)")
	dmlEvent := helper.DML2Event("test", "t1", "insert into test.t1 values (1, 10)")
	bootDDL := helper.DDL2Event("create table test.t2(id int primary key)")
	bootDDL.TableInfo.UpdateTS = 150

	cfg := common.NewConfig(config.ProtocolSimple)
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)

	ddlMsg, err := enc.EncodeDDLEvent(ddlEvent)
	require.NoError(t, err)
	bootMsg, err := enc.EncodeDDLEvent(codec.NewBootstrapDDLEvent(bootDDL.TableInfo))
	require.NoError(t, err)

	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	dmlEvent.TableInfo.UpdateTS = 50
	require.NoError(t, enc.AppendRowChangedEvent(t.Context(), "topic", &event.RowEvent{
		TableInfo:      dmlEvent.TableInfo,
		CommitTs:       200,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}))
	dmlMsgs := enc.Build()
	require.Len(t, dmlMsgs, 1)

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
		seenDDLs:    make(map[ddl.Key]struct{}),
	}
	dec0 := newSimple()
	dec1 := newSimple()

	// Partition 1 arrives before partition 0 and forwards the DDL.
	f1 := &Future{Payload: &source.Payload{Partition: 1, Value: ddlMsg.Value}}
	require.NoError(t, group.decodeInput(t.Context(), dec1, f1))
	require.Len(t, f1.Events, 1)
	require.Zero(t, f1.Marker)

	// Partition 0 drops the duplicate DDL after updating state, keeping commit-ts as Marker.
	f0 := &Future{Payload: &source.Payload{Partition: 0, Value: ddlMsg.Value}}
	require.NoError(t, group.decodeInput(t.Context(), dec0, f0))
	require.Empty(t, f0.Events)
	require.Equal(t, ddlEvent.GetCommitTs(), f0.Marker)

	// Bootstrap updates shared schemas and forwards the Bootstrap event to conductor.
	fBoot := &Future{Payload: &source.Payload{Partition: 1, Value: bootMsg.Value}}
	require.NoError(t, group.decodeInput(t.Context(), dec1, fBoot))
	require.Len(t, fBoot.Events, 1)
	bootEvent := fBoot.Events[0].(*event.DDLEvent)
	require.True(t, bootEvent.IsBootstrap)
	require.Zero(t, fBoot.Marker)
	require.NotNil(t, schemas.Read("test", "t2", 150))

	// Replayed DML with CommitTs <= ReleasedWatermark is skipped without emitting Pending.
	schemas.ReleaseBefore(200)
	fStale := &Future{Payload: &source.Payload{Partition: 0, Value: dmlMsgs[0].Value}}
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

func TestDecodeGroupDebeziumAvroSharesSchemaManagerAndCloses(t *testing.T) {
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

type checkValidator struct {
	mu     sync.Mutex
	checks map[uint64][2]int64
}

func (v *checkValidator) CheckDML(dml *event.DMLEvent, partition int32, offset int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.checks[dml.CommitTs] = [2]int64{int64(partition), offset}
}

func TestDecodeGroupSimplePendingAndDecodePending(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	preDDL := helper.DDL2Event("create table test.t1(id int primary key, v int)")
	preDML := helper.DML2Event("test", "t1", "insert into test.t1 values (1, 10)")
	alterDDL := helper.DDL2Event("alter table test.t1 add column c int")
	postDML := helper.DML2Event("test", "t1", "insert into test.t1 values (2, 20, 30)")

	preDDL.TableInfo.UpdateTS = 100
	preDML.TableInfo.UpdateTS = 100
	alterDDL.FinishedTs = 200
	alterDDL.TableInfo.UpdateTS = 200
	alterDDL.MultipleTableInfos = []*commonType.TableInfo{alterDDL.TableInfo, preDDL.TableInfo}
	postDML.TableInfo.UpdateTS = 200

	cfg := common.NewConfig(config.ProtocolSimple)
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

	alterMsg, err := enc.EncodeDDLEvent(alterDDL)
	require.NoError(t, err)

	upstreamURI, err := url.Parse("kafka://127.0.0.1:9092/topic")
	require.NoError(t, err)
	validator := &checkValidator{checks: make(map[uint64][2]int64)}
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
			Value:     preMsgs[0].Value,
		})
	}
	missingPayloads = append(missingPayloads, &source.Payload{Partition: 1, Offset: 20, Value: postMsgs[0].Value})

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
	validator.mu.Lock()
	require.Equal(t, [2]int64{0, 10}, validator.checks[180])
	require.Equal(t, [2]int64{1, 20}, validator.checks[210])
	validator.mu.Unlock()

	// Duplicate ALTER drops the DDL while retaining commit-ts as Marker.
	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{Partition: 3, Offset: 40, Value: alterMsg.Value},
	}))
	fDup := <-group.Output()
	waitReady(t, fDup, runDone)
	require.Empty(t, fDup.Events)
	require.Equal(t, uint64(200), fDup.Marker)
}

func TestDecodeStorageDDLScopes(t *testing.T) {
	group := &Group{codecConfig: common.NewConfig(config.ProtocolCanalJSON)}
	cases := []struct {
		name   string
		schema cloudstorage.SchemaFile
		want   event.InfluenceType
	}{
		{
			name: "table",
			schema: cloudstorage.SchemaFile{
				Schema: "test", Table: "t1", TableVersion: 100,
				Type: byte(model.ActionAddColumn), Query: "ALTER TABLE test.t1 ADD COLUMN v INT",
			},
			want: event.InfluenceTypeNormal,
		},
		{
			name: "database",
			schema: cloudstorage.SchemaFile{
				Schema: "test", TableVersion: 200,
				Type: byte(model.ActionCreateSchema), Query: "CREATE DATABASE test",
			},
			want: event.InfluenceTypeDB,
		},
		{
			name: "global-empty-schema",
			schema: cloudstorage.SchemaFile{
				TableVersion: 300,
				Type:         byte(model.ActionCreateTable), Query: "CREATE TABLE test.t2(id INT)",
			},
			want: event.InfluenceTypeAll,
		},
		{
			name: "global-view",
			schema: cloudstorage.SchemaFile{
				Schema: "test", Table: "v1", TableVersion: 400,
				Type: byte(model.ActionCreateView), Query: "CREATE VIEW test.v1 AS SELECT 1",
			},
			want: event.InfluenceTypeAll,
		},
	}

	for _, tc := range cases {
		f := &Future{Payload: &source.Payload{File: &source.File{Schema: &tc.schema}}}
		require.NoError(t, group.decodeStorage(t.Context(), f), tc.name)
		require.Len(t, f.Events, 1)
		ddlEvent := f.Events[0].(*event.DDLEvent)
		require.Equal(t, tc.want, ddlEvent.BlockedTables.InfluenceType, tc.name)
		require.Equal(t, tc.schema.TableVersion, ddlEvent.FinishedTs)
		require.Equal(t, tc.schema.TableVersion, ddlEvent.TableInfo.UpdateTS)
		require.Equal(t, tc.schema.Query, ddlEvent.Query)
	}
}

func TestDecodeGroupReleasesPayloadAndBoundsStorageQueues(t *testing.T) {
	storageURI, err := url.Parse("file:///tmp/storage")
	require.NoError(t, err)
	storageGroup := NewGroup(t.Context(), Options{
		CodecConfig:   common.NewConfig(config.ProtocolCanalJSON),
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   storageURI,
	})
	require.Equal(t, decodeConcurrency, cap(storageGroup.output))
	require.Equal(t, storageQueueSize, cap(storageGroup.queues[0]))

	kafkaURI, err := url.Parse("kafka://127.0.0.1:9092/topic")
	require.NoError(t, err)
	cfg := common.NewConfig(config.ProtocolSimple)
	group := NewGroup(t.Context(), Options{
		CodecConfig:   cfg,
		ReplicaConfig: config.GetDefaultReplicaConfig(),
		UpstreamURI:   kafkaURI,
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

	helper := event.NewEventTestHelper(t)
	defer helper.Close()
	ddlEvent := helper.DDL2Event("create table test.t1(id int primary key)")
	enc, err := simple.NewEncoder(cfg, nil)
	require.NoError(t, err)
	msg, err := enc.EncodeDDLEvent(ddlEvent)
	require.NoError(t, err)

	var acked bool
	key := []byte("k")
	require.NoError(t, group.Add(t.Context(), []*source.Payload{{
		Partition: 2,
		Offset:    99,
		Key:       key,
		Value:     msg.Value,
		Ack:       func(context.Context) error { acked = true; return nil },
	}}))

	f := <-group.Output()
	require.NoError(t, f.Ready(t.Context()))
	require.Equal(t, int64(len(key)+len(msg.Value)), f.Bytes)
	require.Nil(t, f.Payload.Key)
	require.Nil(t, f.Payload.Value)
	require.Nil(t, f.Payload.File)
	require.Equal(t, int32(2), f.Payload.Partition)
	require.Equal(t, int64(99), f.Payload.Offset)
	require.NoError(t, f.Payload.Ack(t.Context()))
	require.True(t, acked)
}
