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
// See the License for the specific language governing permissions and
// limitations under the License.

package codec

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/schemamanager"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestAvroDDLAndDMLEncodersShareSchemaManager(t *testing.T) {
	var connectionChecks atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		connectionChecks.Add(1)
		_, _ = w.Write([]byte("{}"))
	}))
	defer registry.Close()

	encoderConfig := common.NewConfig(config.ProtocolDebeziumAvro)
	encoderConfig.AvroConfluentSchemaRegistry = registry.URL
	schemaM, err := schemamanager.NewSchemaManager(t.Context(), encoderConfig)
	require.NoError(t, err)

	concurrency := 4
	sinkConfig := &config.SinkConfig{EncoderConcurrency: &concurrency}
	encoderGroup, err := NewEncoderGroup(
		sinkConfig, encoderConfig, nil, schemaM, encoderConfig.ChangefeedID)
	require.NoError(t, err)
	require.Len(t, encoderGroup.rowEventEncoders, concurrency)

	ddlEncoder, err := NewEventEncoder(encoderConfig, nil, schemaM)
	require.NoError(t, err)
	require.NotNil(t, ddlEncoder)
	require.Equal(t, int32(1), connectionChecks.Load())
}

func TestSimpleMaterializedViewBootstrap(t *testing.T) {
	for _, tc := range []struct {
		format        common.EncodingFormatType
		interval      int64
		count         int32
		allPartitions bool
	}{
		{common.EncodingFormatJSON, 0, 100, true},
		{common.EncodingFormatAvro, 60, 0, false},
	} {
		t.Run(string(tc.format), func(t *testing.T) {
			cfg := config.GetDefaultReplicaConfig().Sink
			cfg.Protocol = util.AddressOf("simple")
			cfg.SendBootstrapIntervalInSec = &tc.interval
			cfg.SendBootstrapInMsgCount = &tc.count
			cfg.SendBootstrapToAllPartition = &tc.allPartitions
			enc := common.NewConfig(config.ProtocolSimple)
			enc.EncodingFormat = tc.format
			group, err := NewEncoderGroup(cfg, enc, nil, nil, enc.ChangefeedID)
			require.NoError(t, err)
			require.NotNil(t, group.bootstrapWorker)
			require.False(t, group.bootstrapWorker.periodic)
			decoder, err := NewEventDecoder(t.Context(), enc, "topic", nil, nil, nil)
			require.NoError(t, err)

			// AddEvents queues the schema and row synchronously. Inspect their order
			// before starting any background encoders.
			key := event.TopicPartitionKey{Topic: "topic", Partition: 1, TotalPartition: 2}
			partitions := int32(1)
			if tc.allPartitions {
				partitions = key.TotalPartition
			}
			check := func(id int64, version uint64, isMV bool, wantBootstraps int32) {
				t.Helper()
				info := &model.TableInfo{
					ID:       id,
					Name:     ast.NewCIStr("t"),
					UpdateTS: version,
					Columns: []*model.ColumnInfo{{
						ID:        1,
						Name:      ast.NewCIStr("k"),
						State:     model.StatePublic,
						FieldType: *types.NewFieldType(mysql.TypeLong),
					}},
				}
				if isMV {
					info.MaterializedView = &model.MaterializedViewInfo{}
				}
				row := &event.RowEvent{PhysicalTableID: id, TableInfo: commonType.NewTableInfo4Decoder("test", info)}
				require.NoError(t, group.AddEvents(t.Context(), key, row))
				require.Len(t, group.Output(), int(wantBootstraps)+1)
				for partition := range wantBootstraps {
					f := <-group.Output()
					require.Equal(t, key.Topic, f.Key.Topic)
					require.Equal(t, partition, f.Key.Partition)
					require.Len(t, f.Messages, 1)
					decoder.AddKeyValue(nil, f.Messages[0].Value)
					kind, ok := decoder.HasNext()
					require.True(t, ok)
					require.Equal(t, common.MessageTypeDDL, kind)
					ddl := decoder.NextDDLEvent()
					require.True(t, ddl.IsBootstrap)
					require.Empty(t, ddl.Query)
					require.Equal(t, id, ddl.TableInfo.TableName.TableID)
					require.Equal(t, version, ddl.TableInfo.GetUpdateTS())
				}
				dml := <-group.Output()
				require.Len(t, dml.events, 1)
				require.Same(t, row, dml.events[0])
			}
			check(1, 10, false, 0) // Ordinary table with bootstrap disabled.
			check(2, 20, true, partitions)
			check(2, 20, true, 0)
			check(3, 30, true, partitions) // Out-of-place refresh.
			check(3, 30, true, 0)
			check(3, 40, true, partitions) // New version of the same table.
		})
	}
}
