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
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/metering"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// DMLMeter measures canonical effective_bytes for DML events in a changefeed
// and attaches PostFlush callbacks to accumulate bytes once downstream flush succeeds.
type DMLMeter struct {
	selectorFn func(*common.TableInfo) commonEvent.Selector
	addBytes   func(uint64)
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
	selectorFn, err := newColumnSelector(sinkType, cfConfig)
	if err != nil {
		return nil, err
	}
	return NewDMLMeterWithSelector(selectorFn, addBytes), nil
}

// NewDMLMeterWithSelector builds a DMLMeter with an explicit selector lookup function.
// It returns nil when addBytes is nil.
func NewDMLMeterWithSelector(
	selectorFn func(*common.TableInfo) commonEvent.Selector,
	addBytes func(uint64),
) *DMLMeter {
	if addBytes == nil {
		return nil
	}
	return &DMLMeter{
		selectorFn: selectorFn,
		addBytes:   addBytes,
	}
}

// AttachPostFlushCallbacks measures each event in events and registers a PostFlush
// callback to report its effective bytes once flushed to the downstream sink.
// Calling this on a nil DMLMeter is a safe no-op.
func (m *DMLMeter) AttachPostFlushCallbacks(events []*commonEvent.DMLEvent) {
	if m == nil || m.addBytes == nil || len(events) == 0 {
		return
	}
	var lastTableInfo *common.TableInfo
	var selector commonEvent.Selector
	for _, event := range events {
		if m.selectorFn != nil && event.TableInfo != lastTableInfo {
			lastTableInfo = event.TableInfo
			selector = m.selectorFn(lastTableInfo)
		}
		if bytes := MeasureDMLEventV1(event, selector); bytes > 0 {
			m.addPostFlush(event, bytes)
		}
	}
}

func (m *DMLMeter) addPostFlush(event *commonEvent.DMLEvent, bytes uint64) {
	event.AddPostFlushFunc(func() {
		m.addBytes(bytes)
	})
}

func appliesColumnSelector(sinkType common.SinkType) bool {
	switch sinkType {
	case common.KafkaSinkType, common.PulsarSinkType, common.CloudStorageSinkType:
		return true
	default:
		return false
	}
}

func newColumnSelector(
	sinkType common.SinkType,
	cfConfig *config.ChangefeedConfig,
) (func(*common.TableInfo) commonEvent.Selector, error) {
	if !appliesColumnSelector(sinkType) || cfConfig == nil || cfConfig.SinkConfig == nil ||
		len(cfConfig.SinkConfig.ColumnSelectors) == 0 {
		return nil, nil
	}
	selectors, err := columnselector.New(cfConfig.SinkConfig, cfConfig.CaseSensitive)
	if err != nil {
		return nil, err
	}
	return func(tableInfo *common.TableInfo) commonEvent.Selector {
		return selectors.GetForTableInfo(tableInfo)
	}, nil
}

// MeasureDMLEventV1 computes the canonical effective_bytes for all logical rows
// in event matching selector, and rewinds event so downstream sinks read from
// the first row.
func MeasureDMLEventV1(event *commonEvent.DMLEvent, selector commonEvent.Selector) uint64 {
	if event == nil || event.TableInfo == nil || event.Rows == nil || event.Len() == 0 {
		return 0
	}
	defer event.Rewind()

	cols := event.TableInfo.GetColumns()
	if len(cols) == 0 {
		return 0
	}

	var total uint64
	for {
		rowChange, ok := event.GetNextRow()
		if !ok {
			break
		}
		switch rowChange.RowType {
		case common.RowTypeInsert:
			total += measureRowV1(rowChange.Row, cols, selector)
		case common.RowTypeDelete:
			total += measureRowV1(rowChange.PreRow, cols, selector)
		case common.RowTypeUpdate:
			total += measureRowV1(rowChange.PreRow, cols, selector)
			total += measureRowV1(rowChange.Row, cols, selector)
		}
	}
	return total
}

func measureRowV1(row chunk.Row, cols []*model.ColumnInfo, selector commonEvent.Selector) uint64 {
	if row.IsEmpty() {
		return 0
	}
	var total uint64
	for idx, col := range cols {
		if col == nil || col.IsVirtualGenerated() {
			continue
		}
		if selector != nil && !selector.Select(col) {
			continue
		}
		total += metering.MeasureValueV1(row, idx, col.GetType())
	}
	return total
}
