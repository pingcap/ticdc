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

func TestDispatcherTrafficMeteringModeBoundary(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	cfg := original.Clone()
	cfg.Metering = meteringconfig.NewMeteringConfig().WithLocalFS(t.TempDir())
	config.StoreGlobalServerConfig(cfg)

	tableInfo := common.WrapTableInfo("test", &model.TableInfo{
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
		},
		State: model.StatePublic,
	})

	for _, tc := range []struct {
		name     string
		mode     int64
		expected uint64
	}{
		{name: "default mode meters on PostFlush", mode: common.DefaultMode, expected: 6},
		{name: "redo mode skips metering", mode: common.RedoMode, expected: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var counter atomic.Uint64
			sharedInfo := newTestSharedInfo(false, false, nil)
			dmlMeter, err := metering.NewDMLMeter(common.MysqlSinkType, nil, func(n uint64) { counter.Add(n) })
			require.NoError(t, err)
			sharedInfo.SetTrafficMetering(dmlMeter)

			testSink := newDispatcherTestSink(t, common.MysqlSinkType)
			d := &BasicDispatcher{
				mode:          tc.mode,
				sink:          testSink.sink,
				sharedInfo:    sharedInfo,
				tableProgress: NewTableProgress(),
			}

			chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1)
			chk.AppendInt64(0, 1)
			chk.AppendString(1, "ab")
			event := &commonEvent.DMLEvent{
				TableInfo: tableInfo,
				Rows:      chk,
				RowTypes:  []common.RowType{common.RowTypeInsert},
				Length:    1,
			}

			ok := d.AddDMLEventsToSink([]*commonEvent.DMLEvent{event}, func() {})
			require.True(t, ok)
			require.Len(t, testSink.dmls, 1)

			// Counter must only increment when PostFlush runs, not before flush.
			require.Zero(t, counter.Load())

			// Sink must still see the row because measurement rewinds the event.
			_, hasNext := testSink.dmls[0].GetNextRow()
			require.True(t, hasNext)

			testSink.dmls[0].PostFlush()
			require.Equal(t, tc.expected, counter.Load())
		})
	}
}
