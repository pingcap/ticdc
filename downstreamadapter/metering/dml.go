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
	"github.com/pingcap/tidb/pkg/meta/model"
)

const maxCachedTablePlans = 4096

type measuredColumn struct {
	offset   int32
	typeCode byte
}

// DMLMeter measures canonical effective_bytes for DML events in a changefeed
// and attaches zero-allocation PostFlush hooks to accumulate bytes once downstream flush succeeds.
type DMLMeter struct {
	selectors *columnselector.ColumnSelectors
	addBytes  func(uint64)
	plans     sync.Map // *common.TableInfo -> []measuredColumn
	planCount atomic.Int64
}

// NewDMLMeter initializes a DMLMeter for a DispatcherManager when traffic metering
// is enabled in the global server config. It returns (nil, nil) when disabled.
func NewDMLMeter(
	sinkType common.SinkType,
	cfConfig *config.ChangefeedConfig,
	addBytes func(uint64),
) (*DMLMeter, error) {
	serverCfg := config.GetGlobalServerConfig()
	if serverCfg == nil || !metering.IsEnabled(serverCfg.Metering) || addBytes == nil {
		return nil, nil
	}
	selectors, err := newColumnSelectors(sinkType, cfConfig)
	if err != nil {
		return nil, err
	}
	return &DMLMeter{
		selectors: selectors,
		addBytes:  addBytes,
	}, nil
}

// AttachPostFlushCallbacks measures each event in events and registers a zero-allocation
// PostFlush metering hook to report its effective bytes once flushed to the downstream sink.
// Calling this on a nil DMLMeter is a safe no-op.
func (m *DMLMeter) AttachPostFlushCallbacks(events []*commonEvent.DMLEvent) {
	if m == nil || m.addBytes == nil || len(events) == 0 {
		return
	}
	var lastTableInfo *common.TableInfo
	var plan []measuredColumn
	for _, event := range events {
		if event == nil || event.TableInfo == nil || event.Rows == nil || event.Len() == 0 {
			continue
		}
		if event.TableInfo != lastTableInfo {
			lastTableInfo = event.TableInfo
			plan = m.planForTableInfo(lastTableInfo)
		}
		if bytes := measureEventWithPlan(event, plan); bytes > 0 {
			event.SetPostFlushMetering(bytes, m.addBytes)
		}
	}
}

func newColumnSelectors(
	sinkType common.SinkType,
	cfConfig *config.ChangefeedConfig,
) (*columnselector.ColumnSelectors, error) {
	switch sinkType {
	case common.KafkaSinkType, common.PulsarSinkType, common.CloudStorageSinkType:
	default:
		return nil, nil
	}
	if cfConfig == nil || cfConfig.SinkConfig == nil || len(cfConfig.SinkConfig.ColumnSelectors) == 0 {
		return nil, nil
	}
	return columnselector.New(cfConfig.SinkConfig, cfConfig.CaseSensitive)
}

func (m *DMLMeter) planForTableInfo(tableInfo *common.TableInfo) []measuredColumn {
	if cached, ok := m.plans.Load(tableInfo); ok {
		return cached.([]measuredColumn)
	}
	var selector commonEvent.Selector
	if m.selectors != nil {
		selector = m.selectors.GetForTableInfo(tableInfo)
	}
	cols := tableInfo.GetColumns()
	plan := appendMeasuredColumns(make([]measuredColumn, 0, len(cols)), cols, selector)
	if m.planCount.Load() < maxCachedTablePlans {
		if _, loaded := m.plans.LoadOrStore(tableInfo, plan); !loaded {
			m.planCount.Add(1)
		}
	}
	return plan
}

func appendMeasuredColumns(dst []measuredColumn, cols []*model.ColumnInfo, selector commonEvent.Selector) []measuredColumn {
	for idx, col := range cols {
		if col == nil || col.IsVirtualGenerated() {
			continue
		}
		if selector != nil && !selector.Select(col) {
			continue
		}
		dst = append(dst, measuredColumn{
			offset:   int32(idx),
			typeCode: col.GetType(),
		})
	}
	return dst
}

func dmlEventRowRange(event *commonEvent.DMLEvent) (start, end int) {
	chunkRows := len(event.RowTypes)
	if len(event.Checksum) > 0 && len(event.Checksum) < int(event.Length) {
		chunkRows = 0
		logicalLimit := len(event.Checksum)
		for logical := 0; logical < logicalLimit && chunkRows < len(event.RowTypes); logical++ {
			if event.RowTypes[chunkRows] == common.RowTypeUpdate {
				chunkRows += 2
			} else {
				chunkRows++
			}
		}
		if chunkRows > len(event.RowTypes) {
			chunkRows = len(event.RowTypes)
		}
	}
	start = event.PreviousTotalOffset
	if start < 0 || chunkRows <= 0 {
		return 0, 0
	}
	end = min(start+chunkRows, event.Rows.NumRows())
	if start >= end {
		return 0, 0
	}
	return start, end
}

func measureEventWithPlan(event *commonEvent.DMLEvent, plan []measuredColumn) uint64 {
	start, end := dmlEventRowRange(event)
	if start >= end {
		return 0
	}
	numCols := event.Rows.NumCols()
	var total uint64
	for _, cp := range plan {
		if int(cp.offset) >= numCols {
			continue
		}
		total += metering.MeasureColumnV1(event.Rows.Column(int(cp.offset)), start, end, cp.typeCode)
	}
	return total
}
