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

package dispatchermanager

import (
	"sync/atomic"

	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
)

var nextDmEpoch atomic.Uint64

// meteringCounter tracks monotonically increasing flushed traffic bytes for one
// changefeed DispatcherManager instance.
type meteringCounter struct {
	dmEpoch       uint64
	totalBytes    atomic.Uint64
	lastSentBytes atomic.Uint64
}

func newMeteringCounter() meteringCounter {
	return meteringCounter{
		dmEpoch: nextDmEpoch.Add(1),
	}
}

func (c *meteringCounter) Add(bytes uint64) {
	c.totalBytes.Add(bytes)
}

func (c *meteringCounter) Snapshot() (dmEpoch, totalBytes uint64) {
	return c.dmEpoch, c.totalBytes.Load()
}

func (c *meteringCounter) MarkSent(totalBytes uint64) {
	for {
		prev := c.lastSentBytes.Load()
		if totalBytes <= prev {
			return
		}
		if c.lastSentBytes.CompareAndSwap(prev, totalBytes) {
			return
		}
	}
}

func (c *meteringCounter) HasUnsent() bool {
	return c.totalBytes.Load() > c.lastSentBytes.Load()
}

func appliesColumnSelector(sinkType common.SinkType) bool {
	switch sinkType {
	case common.KafkaSinkType, common.PulsarSinkType, common.CloudStorageSinkType:
		return true
	default:
		return false
	}
}

// newMeteringColumnSelector returns the column selector used by traffic
// metering, or nil when the sink or config does not define one.
func newMeteringColumnSelector(
	sinkType common.SinkType,
	cfConfig *config.ChangefeedConfig,
) (func(*common.TableInfo) commonEvent.Selector, error) {
	if !appliesColumnSelector(sinkType) || cfConfig.SinkConfig == nil ||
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
