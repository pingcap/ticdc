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
	"github.com/pingcap/ticdc/pkg/integrity"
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
	m, err := NewDMLMeter(common.KafkaSinkType, cfCfg, func(uint64) {})
	require.NoError(t, err)
	require.Nil(t, m)

	// Calling AttachPostFlushCallbacks on nil receiver is a safe no-op.
	tableInfo := newTestTableInfo(false)
	ev := newTestDMLEvent(tableInfo)
	m.AttachPostFlushCallbacks([]*commonEvent.DMLEvent{ev})
	ev.PostFlush()

	// Enabled global metering applies column selectors for Kafka, Pulsar, and CloudStorage,
	// and invalidates its cached TableInfo plan when switching tables within a single batch.
	enabledServerCfg := config.GetDefaultServerConfig().Clone()
	enabledServerCfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(t.TempDir())
	config.StoreGlobalServerConfig(enabledServerCfg)

	otherTableInfo := common.WrapTableInfo("test", &model.TableInfo{
		ID:      101,
		Name:    ast.NewCIStr("other"),
		Columns: tableInfo.GetColumns(),
		State:   model.StatePublic,
	})
	for _, sinkType := range []common.SinkType{common.KafkaSinkType, common.PulsarSinkType, common.CloudStorageSinkType} {
		var mqBytes atomic.Uint64
		mqMeter, err := NewDMLMeter(sinkType, cfCfg, func(n uint64) { mqBytes.Add(n) })
		require.NoError(t, err)
		require.NotNil(t, mqMeter)
		ev1 := newTestDMLEvent(tableInfo)
		ev2 := newTestDMLEvent(otherTableInfo)
		mqMeter.AttachPostFlushCallbacks([]*commonEvent.DMLEvent{ev1, ev2})
		ev1.PostFlush()
		ev2.PostFlush()
		require.Equal(t, uint64(15), mqBytes.Load())
	}

	var mysqlBytes atomic.Uint64
	mysqlMeter, err := NewDMLMeter(common.MysqlSinkType, cfCfg, func(n uint64) { mysqlBytes.Add(n) })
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
	badMeter, err := NewDMLMeter(common.KafkaSinkType, badCfg, func(uint64) {})
	require.Error(t, err)
	require.Nil(t, badMeter)
}

func TestMeasureDMLEventV1FallbackOnUnknownType(t *testing.T) {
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
	meter := &DMLMeter{
		addBytes: func(n uint64) { counter.Add(n) },
	}
	meter.AttachPostFlushCallbacks([]*commonEvent.DMLEvent{ev})
	ev.PostFlush()
	require.Equal(t, uint64(9), counter.Load())
}

func TestDMLMeterBatchOffsetAndZeroAlloc(t *testing.T) {
	tableInfo := newTestTableInfo(false)
	chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 5)
	// Row 0: Insert -> 4 + 2 + 3 = 9
	chk.AppendInt64(0, 1)
	chk.AppendString(1, "ab")
	chk.AppendString(2, "xyz")
	// Rows 1..2: Update (PreRow + Row) -> (4+1+1) + (4+4+1[null]) = 15
	chk.AppendInt64(0, 1)
	chk.AppendString(1, "a")
	chk.AppendString(2, "k")
	chk.AppendInt64(0, 1)
	chk.AppendString(1, "abcd")
	chk.AppendNull(2)
	// Row 3: Delete -> 4 + 0 + 2 = 6
	chk.AppendInt64(0, 2)
	chk.AppendString(1, "")
	chk.AppendString(2, "zz")

	ev1 := &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      chk,
		RowTypes:  []common.RowType{common.RowTypeInsert},
		Length:    1,
	}
	ev2 := &commonEvent.DMLEvent{
		TableInfo:           tableInfo,
		Rows:                chk,
		RowTypes:            []common.RowType{common.RowTypeUpdate, common.RowTypeUpdate, common.RowTypeDelete},
		Length:              2,
		PreviousTotalOffset: 1,
	}

	var counter atomic.Uint64
	meter := &DMLMeter{addBytes: func(n uint64) { counter.Add(n) }}
	events := []*commonEvent.DMLEvent{ev1, ev2}
	// Warm the TableInfo plan cache, then assert AttachPostFlushCallbacks allocates 0 bytes.
	meter.AttachPostFlushCallbacks(events)
	allocs := testing.AllocsPerRun(10, func() {
		ev1.ClearPostFlushFunc()
		ev2.ClearPostFlushFunc()
		meter.AttachPostFlushCallbacks(events)
	})
	require.Zero(t, allocs)

	ev1.PostFlush()
	ev2.PostFlush()
	require.Equal(t, uint64(30), counter.Load())

	// Truncated Checksum bounds measurement to the surviving logical rows,
	// advancing by 2 chunk rows per RowTypeUpdate.
	counter.Store(0)
	truncInsert := &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      chk,
		RowTypes:  []common.RowType{common.RowTypeInsert, common.RowTypeUpdate, common.RowTypeUpdate},
		Checksum:  []*integrity.Checksum{{}},
		Length:    2,
	}
	truncUpdate := &commonEvent.DMLEvent{
		TableInfo:           tableInfo,
		Rows:                chk,
		RowTypes:            []common.RowType{common.RowTypeUpdate, common.RowTypeUpdate, common.RowTypeDelete},
		Checksum:            []*integrity.Checksum{{}},
		Length:              2,
		PreviousTotalOffset: 1,
	}
	meter.AttachPostFlushCallbacks([]*commonEvent.DMLEvent{truncInsert, truncUpdate})
	truncInsert.PostFlush()
	truncUpdate.PostFlush()
	require.Equal(t, uint64(9+15), counter.Load())
}
