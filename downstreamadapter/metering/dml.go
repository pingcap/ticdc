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
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	pkgmetering "github.com/pingcap/ticdc/pkg/metering"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

const measureErrorLogIntervalSeconds int64 = 60

// DMLMeter measures canonical effective_bytes for DML events in a changefeed
// and attaches PostFlush callbacks to accumulate bytes once downstream flush succeeds.
type DMLMeter struct {
	changefeedID            common.ChangeFeedID
	selectorFn              func(*common.TableInfo) commonEvent.Selector
	addBytes                func(uint64)
	lastMeasureErrorLogUnix atomic.Int64
}

// NewDMLMeter initializes a DMLMeter for a DispatcherManager when traffic metering
// is enabled in the global server config. It returns (nil, nil) when disabled.
func NewDMLMeter(
	changefeedID common.ChangeFeedID,
	sinkType common.SinkType,
	cfConfig *config.ChangefeedConfig,
	addBytes func(uint64),
) (*DMLMeter, error) {
	serverCfg := config.GetGlobalServerConfig()
	if serverCfg == nil || !pkgmetering.IsEnabled(serverCfg.Metering) || addBytes == nil {
		return nil, nil
	}
	selectorFn, err := newColumnSelector(sinkType, cfConfig)
	if err != nil {
		return nil, err
	}
	return NewDMLMeterWithSelector(changefeedID, selectorFn, addBytes), nil
}

// NewDMLMeterWithSelector builds a DMLMeter with an explicit selector lookup function.
// It returns nil when addBytes is nil.
func NewDMLMeterWithSelector(
	changefeedID common.ChangeFeedID,
	selectorFn func(*common.TableInfo) commonEvent.Selector,
	addBytes func(uint64),
) *DMLMeter {
	if addBytes == nil {
		return nil
	}
	return &DMLMeter{
		changefeedID: changefeedID,
		selectorFn:   selectorFn,
		addBytes:     addBytes,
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
		bytes, err := MeasureDMLEventV1(event, selector)
		if err != nil {
			m.recordMeasureError(err)
		}
		if bytes > 0 {
			m.addPostFlush(event, bytes)
		}
	}
}

func (m *DMLMeter) addPostFlush(event *commonEvent.DMLEvent, bytes uint64) {
	event.AddPostFlushFunc(func() {
		m.addBytes(bytes)
	})
}

func (m *DMLMeter) recordMeasureError(err error) {
	reason := "value_error"
	if errors.Is(err, pkgmetering.ErrUnsupportedSQLType) {
		reason = "unsupported_type"
	}
	now := time.Now().Unix()
	prev := m.lastMeasureErrorLogUnix.Load()
	if now-prev >= measureErrorLogIntervalSeconds && m.lastMeasureErrorLogUnix.CompareAndSwap(prev, now) {
		log.Warn("traffic metering column measurement error, treating column as 0 bytes",
			zap.Stringer("changefeedID", m.changefeedID),
			zap.String("reason", reason),
			zap.Error(err))
	}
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
// the first row. Unknown SQL column types are counted as 0 bytes (fail-open)
// while returning the first encountered error for diagnostics.
func MeasureDMLEventV1(event *commonEvent.DMLEvent, selector commonEvent.Selector) (uint64, error) {
	if event == nil || event.TableInfo == nil || event.Rows == nil || event.Len() == 0 {
		return 0, nil
	}
	defer event.Rewind()

	cols := event.TableInfo.GetColumns()
	if len(cols) == 0 {
		return 0, nil
	}

	var total uint64
	var firstErr error
	addRow := func(row chunk.Row) {
		n, err := measureRowV1(row, cols, selector)
		total += n
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for {
		rowChange, ok := event.GetNextRow()
		if !ok {
			break
		}
		switch rowChange.RowType {
		case common.RowTypeInsert:
			addRow(rowChange.Row)
		case common.RowTypeDelete:
			addRow(rowChange.PreRow)
		case common.RowTypeUpdate:
			addRow(rowChange.PreRow)
			addRow(rowChange.Row)
		}
	}
	return total, firstErr
}

func measureRowV1(row chunk.Row, cols []*model.ColumnInfo, selector commonEvent.Selector) (uint64, error) {
	if row.IsEmpty() {
		return 0, nil
	}
	var total uint64
	var firstErr error
	for idx, col := range cols {
		if col == nil || col.IsVirtualGenerated() {
			continue
		}
		if selector != nil && !selector.Select(col) {
			continue
		}
		n, err := pkgmetering.MeasureValueV1(row, idx, col.GetType())
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		total += n
	}
	return total, firstErr
}
