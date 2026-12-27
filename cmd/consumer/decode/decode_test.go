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
	"fmt"
	"net/url"
	"testing"

	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/pkg/cloudstorage"
	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/open"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func startTestGroup(t *testing.T, rawURI string, cfg *common.Config) *Group {
	t.Helper()
	upstreamURI, err := url.Parse(rawURI)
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
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-runDone, context.Canceled)
		group.Close()
	})
	return group
}

func TestDecodeGroupPreservesOrder(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	group := startTestGroup(t, "kafka://127.0.0.1:9092/test-topic", cfg)

	partitions := []int32{0, 1, 17}
	var payloads []*source.Payload
	for i, part := range partitions {
		val := fmt.Appendf(nil,
			`{"id":0,"database":"test","table":"t1","pkNames":["id"],"isDdl":false,"type":"INSERT","es":1,"ts":1,"sql":"","sqlType":{"id":4},"mysqlType":{"id":"int"},"data":[{"id":"1"}],"old":null,"_tidb":{"commitTs":%d}}`,
			100+i,
		)
		payloads = append(payloads, &source.Payload{AckPos: source.AckPosition{Partition: part}, Value: val})
	}
	require.NoError(t, group.Add(t.Context(), payloads))

	for i, part := range partitions {
		f := <-group.Output()
		require.NoError(t, f.Ready(t.Context()))
		require.Equal(t, part, f.AckPos.Partition)
		require.Len(t, f.Events, 1)
		dml := f.Events[0].(*event.DMLEvent)
		dml.PostFlush()
		require.Equal(t, uint64(100+i), dml.CommitTs)
	}
}

func TestStorageCanalJSONTableIDsAcrossWorkers(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolCanalJSON)
	cfg.EnableTiDBExtension = true
	cfg.Terminator = "\n"
	group := &Group{codecConfig: cfg, schemas: common.NewTableInfoProvider()}
	decode := func(state *storageDecodeState, name string, physicalID int64) int64 {
		t.Helper()
		f := &Future{Payload: &source.Payload{
			Kind: source.PayloadStorageDML,
			File: &source.File{
				Schema:  &cloudstorage.SchemaFile{Schema: "test", Table: name, TableVersion: 100},
				TableID: physicalID,
			},
			Value: fmt.Appendf(nil, `{"database":"test","table":%q,"pkNames":["id"],"type":"INSERT","mysqlType":{"id":"int"},"data":[{"id":"1"}],"_tidb":{"commitTs":101}}`, name),
		}}
		require.NoError(t, group.decodeStorage(t.Context(), state, f))
		require.Len(t, f.Events, 1)
		dml := f.Events[0].(*event.DMLEvent)
		defer common.ReleaseDMLEventRows(dml)
		require.Equal(t, physicalID, dml.PhysicalTableID)
		return dml.TableInfo.TableName.TableID
	}

	// Workers can encounter tables in different orders across files.
	var first, second storageDecodeState
	otherID := decode(&first, "other", 1)
	id := decode(&first, "t", 2)
	require.NotEqual(t, otherID, id)
	require.Equal(t, id, decode(&second, "t", 3))
}

func TestDecodeGroupOpenSkipAndDDLSchemaChange(t *testing.T) {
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

	group := startTestGroup(t, "kafka://127.0.0.1:9092/topic?protocol=open-protocol", cfg)
	group.SetDurableCheckpoint(func() uint64 { return 120 })

	require.NoError(t, group.Add(t.Context(), []*source.Payload{
		{AckPos: source.AckPosition{Partition: 0, Offset: 1}, Key: batch1[0].Key, Value: batch1[0].Value},
		{AckPos: source.AckPosition{Partition: 0, Offset: 2}, Key: ddlMsg.Key, Value: ddlMsg.Value},
		{AckPos: source.AckPosition{Partition: 0, Offset: 3}, Key: batch2[0].Key, Value: batch2[0].Value},
	}))

	f1 := <-group.Output()
	require.NoError(t, f1.Ready(t.Context()))
	require.Equal(t, int64(2), f1.SkippedRows)
	require.Len(t, f1.Events, 1)
	dml1 := f1.Events[0].(*event.DMLEvent)
	require.Equal(t, uint64(150), dml1.CommitTs)
	require.Len(t, dml1.TableInfo.GetColumns(), 1)
	dml1.PostFlush()

	fDDL := <-group.Output()
	require.NoError(t, fDDL.Ready(t.Context()))
	require.Len(t, fDDL.Events, 1)

	f2 := <-group.Output()
	require.NoError(t, f2.Ready(t.Context()))
	require.Zero(t, f2.SkippedRows)
	require.Len(t, f2.Events, 1)
	dml2 := f2.Events[0].(*event.DMLEvent)
	require.Equal(t, uint64(180), dml2.CommitTs)
	require.Len(t, dml2.TableInfo.GetColumns(), 2)
	dml2.PostFlush()
}
