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

package dispatcher

import (
	"sync/atomic"
	"testing"

	meteringconfig "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/ticdc/downstreamadapter/metering"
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

func newMeteringTestTableInfo() *common.TableInfo {
	cols := []*model.ColumnInfo{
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
			FieldType: *types.NewFieldType(mysql.TypeVarchar),
			State:     model.StatePublic,
		},
		{
			ID:                  4,
			Name:                ast.NewCIStr("virt"),
			FieldType:           *types.NewFieldType(mysql.TypeLong),
			GeneratedExprString: "id + 1",
			GeneratedStored:     false,
			State:               model.StatePublic,
		},
	}
	return common.WrapTableInfo("test", &model.TableInfo{
		ID:      100,
		Name:    ast.NewCIStr("t"),
		Columns: cols,
		State:   model.StatePublic,
	})
}

func newMeteringTestDMLEvent(tableInfo *common.TableInfo) *commonEvent.DMLEvent {
	chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 4)
	// Row 0: Insert (id=1 [4B], name="ab" [2B], secret="xyz" [3B]) => 9B
	chk.AppendInt64(0, 1)
	chk.AppendString(1, "ab")
	chk.AppendString(2, "xyz")
	if len(tableInfo.GetColumns()) == 4 {
		chk.AppendNull(3)
	}
	// Row 1 (PreRow) & Row 2 (Row): Update => 9B + 9B = 18B
	chk.AppendInt64(0, 1)
	chk.AppendString(1, "ab")
	chk.AppendString(2, "xyz")
	if len(tableInfo.GetColumns()) == 4 {
		chk.AppendNull(3)
	}
	chk.AppendInt64(0, 1)
	chk.AppendString(1, "abcd")
	chk.AppendNull(2)
	if len(tableInfo.GetColumns()) == 4 {
		chk.AppendNull(3)
	}
	// Row 3: Delete PreRow (id=2 [4B], name="" [0B], secret="k" [1B]) => 5B
	chk.AppendInt64(0, 2)
	chk.AppendString(1, "")
	chk.AppendString(2, "k")
	if len(tableInfo.GetColumns()) == 4 {
		chk.AppendNull(3)
	}

	return &commonEvent.DMLEvent{
		TableInfo: tableInfo,
		Rows:      chk,
		RowTypes:  []common.RowType{common.RowTypeInsert, common.RowTypeUpdate, common.RowTypeUpdate, common.RowTypeDelete},
		Length:    3,
	}
}

func TestDispatcherTrafficMeteringAndColumnSelectors(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	cfg := original.Clone()
	cfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(t.TempDir())
	config.StoreGlobalServerConfig(cfg)

	tableInfo := newMeteringTestTableInfo()
	filteredCFConfig := &config.ChangefeedConfig{
		SinkConfig: &config.SinkConfig{
			ColumnSelectors: []*config.ColumnSelector{
				{
					Matcher: []string{"test.t"},
					Columns: []string{"id", "name"},
				},
			},
		},
	}

	for _, tc := range []struct {
		name     string
		mode     int64
		sinkType common.SinkType
		cfConfig *config.ChangefeedConfig
		expected uint64
	}{
		{name: "mysql all columns", mode: common.DefaultMode, sinkType: common.MysqlSinkType, expected: 32},
		{name: "mq filtered columns", mode: common.DefaultMode, sinkType: common.KafkaSinkType, cfConfig: filteredCFConfig, expected: 24},
		{name: "redo excluded", mode: common.RedoMode, sinkType: common.MysqlSinkType, expected: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var counter atomic.Uint64
			sharedInfo := newTestSharedInfo(false, false, nil)
			dmlMeter, err := metering.NewDMLMeter(tc.sinkType, tc.cfConfig, func(n uint64) { counter.Add(n) })
			require.NoError(t, err)
			sharedInfo.SetTrafficMetering(dmlMeter)

			testSink := newDispatcherTestSink(t, common.MysqlSinkType)
			d := &BasicDispatcher{
				mode:          tc.mode,
				sink:          testSink.sink,
				sharedInfo:    sharedInfo,
				tableProgress: NewTableProgress(),
			}

			event := newMeteringTestDMLEvent(tableInfo)
			ok := d.AddDMLEventsToSink([]*commonEvent.DMLEvent{event}, func() {})
			require.True(t, ok)
			require.Len(t, testSink.dmls, 1)

			// Counter must only increment when PostFlush runs, not before flush.
			require.Zero(t, counter.Load())

			// Sink must still see all 3 rows because measurement rewinds the event.
			rowsSeen := 0
			for {
				if _, hasNext := testSink.dmls[0].GetNextRow(); !hasNext {
					break
				}
				rowsSeen++
			}
			require.Equal(t, 3, rowsSeen)

			testSink.dmls[0].PostFlush()
			require.Equal(t, tc.expected, counter.Load())
		})
	}
}
