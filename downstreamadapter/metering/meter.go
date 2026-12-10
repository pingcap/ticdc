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
	"sync"
	"sync/atomic"

	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/metering"
)

type measuredColumn struct {
	offset   int32
	typeCode byte
}

type Meter struct {
	selectors        *columnselector.ColumnSelectors
	addBytes         func(uint64)
	tableColumns     sync.Map // *common.TableInfo -> []measuredColumn
	cachedTableCount atomic.Int64
}

func NewMeter(
	sinkType common.SinkType,
	cfConfig *config.ChangefeedConfig,
	addBytes func(uint64),
) (*Meter, error) {
	serverCfg := config.GetGlobalServerConfig()
	if serverCfg == nil || !metering.IsEnabled(serverCfg.Metering) || addBytes == nil {
		return nil, nil
	}
	var selectors *columnselector.ColumnSelectors
	switch sinkType {
	case common.KafkaSinkType, common.PulsarSinkType, common.CloudStorageSinkType:
		if cfConfig != nil && cfConfig.SinkConfig != nil && len(cfConfig.SinkConfig.ColumnSelectors) > 0 {
			var err error
			selectors, err = columnselector.New(cfConfig.SinkConfig, cfConfig.CaseSensitive)
			if err != nil {
				return nil, err
			}
		}
	}
	return &Meter{
		selectors: selectors,
		addBytes:  addBytes,
	}, nil
}

func (m *Meter) AttachDMLPostFlush(events []*commonEvent.DMLEvent) {
	if m == nil {
		return
	}
	var (
		lastTableInfo *common.TableInfo
		cols          []measuredColumn
	)
	for _, event := range events {
		if event.TableInfo != lastTableInfo {
			lastTableInfo = event.TableInfo
			cols = m.measuredColumns(lastTableInfo)
		}
		if bytes := measureDMLEvent(event, cols); bytes > 0 {
			event.AddPostFlushFunc(func() { m.addBytes(bytes) })
		}
	}
}

func (m *Meter) measuredColumns(tableInfo *common.TableInfo) []measuredColumn {
	if cached, ok := m.tableColumns.Load(tableInfo); ok {
		return cached.([]measuredColumn)
	}
	selector := m.selectors.GetForTableInfo(tableInfo)
	schemaCols := tableInfo.GetColumns()
	cols := make([]measuredColumn, 0, len(schemaCols))
	for idx, col := range schemaCols {
		if col.IsVirtualGenerated() {
			continue
		}
		if !selector.Select(col) {
			continue
		}
		cols = append(cols, measuredColumn{
			offset:   int32(idx),
			typeCode: col.GetType(),
		})
	}
	const maxCachedTables = 4096
	if m.cachedTableCount.Load() < maxCachedTables {
		if _, loaded := m.tableColumns.LoadOrStore(tableInfo, cols); !loaded {
			m.cachedTableCount.Add(1)
		}
	}
	return cols
}

func measureDMLEvent(event *commonEvent.DMLEvent, cols []measuredColumn) uint64 {
	start := event.PreviousTotalOffset
	end := start + len(event.RowTypes)
	var total uint64
	for _, col := range cols {
		total += metering.MeasureColumnV1(event.Rows.Column(int(col.offset)), start, end, col.typeCode)
	}
	return total
}
