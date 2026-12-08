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

package metering

import (
	"sync/atomic"
	"testing"

	meteringconfig "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func newTestTableInfo(unknownCol bool) *common.TableInfo {
	thirdType := types.NewFieldType(mysql.TypeVarchar)
	if unknownCol {
		thirdType = types.NewFieldType(mysql.TypeGeometry)
	}
	return common.WrapTableInfo("test", &model.TableInfo{
		ID:   100,
		Name: ast.NewCIStr("t"),
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				FieldType: *types.NewFieldType(mysql.TypeLong),
				State:     model.StatePublic,
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("name"),
				FieldType: *types.NewFieldType(mysql.TypeVarchar),
				State:     model.StatePublic,
			},
			{
				ID:        3,
				Name:      ast.NewCIStr("secret"),
				FieldType: *thirdType,
				State:     model.StatePublic,
			},
		},
		State: model.StatePublic,
	})
}

func newTestDMLEvent(tableInfo *common.TableInfo) *commonEvent.DMLEvent {
	chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 2)
	chk.AppendInt64(0, 1)
	chk.AppendString(1, "ab")
	chk.AppendString(2, "xyz")
	return &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      chk,
		RowTypes:  []common.RowType{common.RowTypeInsert},
		Length:    1,
	}
}

func TestNewDMLMeterAndColumnSelector(t *testing.T) {
	origCfg := config.GetGlobalServerConfig()
	t.Cleanup(func() {
		config.StoreGlobalServerConfig(origCfg)
	})

	cfID := common.NewChangeFeedIDWithName("cf-dml", "default")
	cfCfg := &config.ChangefeedConfig{
		SinkConfig: &config.SinkConfig{
			ColumnSelectors: []*config.ColumnSelector{
				{
					Matcher: []string{"test.t"},
					Columns: []string{"id", "name"},
				},
			},
		},
	}

	// Disabled global metering returns nil without error.
	disabledServerCfg := config.GetDefaultServerConfig().Clone()
	disabledServerCfg.Metering = nil
	config.StoreGlobalServerConfig(disabledServerCfg)
	m, err := NewDMLMeter(cfID, common.KafkaSinkType, cfCfg, func(uint64) {})
	require.NoError(t, err)
	require.Nil(t, m)

	// Calling AttachPostFlushCallbacks on nil receiver is a safe no-op.
	tableInfo := newTestTableInfo(false)
	ev := newTestDMLEvent(tableInfo)
	m.AttachPostFlushCallbacks([]*commonEvent.DMLEvent{ev})
	ev.PostFlush()

	// Enabled global metering applies column selectors for Kafka/Pulsar/CloudStorage only.
	enabledServerCfg := config.GetDefaultServerConfig().Clone()
	enabledServerCfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(t.TempDir())
	config.StoreGlobalServerConfig(enabledServerCfg)

	var kafkaBytes atomic.Uint64
	kafkaMeter, err := NewDMLMeter(cfID, common.KafkaSinkType, cfCfg, func(n uint64) { kafkaBytes.Add(n) })
	require.NoError(t, err)
	require.NotNil(t, kafkaMeter)
	kafkaEv := newTestDMLEvent(tableInfo)
	kafkaMeter.AttachPostFlushCallbacks([]*commonEvent.DMLEvent{kafkaEv})
	kafkaEv.PostFlush()
	require.Equal(t, uint64(6), kafkaBytes.Load())

	var mysqlBytes atomic.Uint64
	mysqlMeter, err := NewDMLMeter(cfID, common.MysqlSinkType, cfCfg, func(n uint64) { mysqlBytes.Add(n) })
	require.NoError(t, err)
	require.NotNil(t, mysqlMeter)
	mysqlEv := newTestDMLEvent(tableInfo)
	mysqlMeter.AttachPostFlushCallbacks([]*commonEvent.DMLEvent{mysqlEv})
	// Measurement must rewind so sink can read the row again.
	row, ok := mysqlEv.GetNextRow()
	require.True(t, ok)
	require.Equal(t, int64(1), row.Row.GetInt64(0))
	mysqlEv.PostFlush()
	require.Equal(t, uint64(9), mysqlBytes.Load())

	// Invalid column selector propagates error for MQ sinks.
	badCfg := &config.ChangefeedConfig{
		SinkConfig: &config.SinkConfig{
			ColumnSelectors: []*config.ColumnSelector{
				{
					Matcher: []string{"test.[invalid"},
					Columns: []string{"id"},
				},
			},
		},
	}
	badMeter, err := NewDMLMeter(cfID, common.KafkaSinkType, badCfg, func(uint64) {})
	require.Error(t, err)
	require.Nil(t, badMeter)
}

func TestMeasureDMLEventV1FailOpenOnUnknownType(t *testing.T) {
	t.Parallel()

	tableInfo := newTestTableInfo(true)
	chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1)
	chk.AppendInt64(0, 7)
	chk.AppendString(1, "ok")
	chk.AppendBytes(2, []byte{1, 2, 3})
	ev := &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      chk,
		RowTypes:  []common.RowType{common.RowTypeInsert},
		Length:    1,
	}

	var counter atomic.Uint64
	meter := NewDMLMeterWithSelector(common.NewChangeFeedIDWithName("cf-fail-open", "default"), nil, func(n uint64) {
		counter.Add(n)
	})
	meter.AttachPostFlushCallbacks([]*commonEvent.DMLEvent{ev})
	ev.PostFlush()
	require.Equal(t, uint64(6), counter.Load())
}
