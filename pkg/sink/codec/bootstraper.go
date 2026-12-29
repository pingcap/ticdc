// Copyright 2023 PingCAP, Inc.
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
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

const (
	bootstrapWorkerTickerInterval = 5 * time.Second
	bootstrapWorkerGCInterval     = 30 * time.Second

	defaultMaxInactiveDuration = 30 * time.Minute
)

// bootstrapWorker queues Simple schemas on demand and optionally resends them periodically.
type bootstrapWorker struct {
	changefeedID                commonType.ChangeFeedID
	activeTables                sync.Map
	rowEventEncoder             common.EventEncoder
	periodic                    bool
	sendBootstrapInterval       time.Duration
	sendBootstrapInMsgCount     int32
	sendBootstrapToAllPartition bool
	outCh                       chan<- *future
}

// newBootstrapWorker creates a new bootstrapWorker instance
func newBootstrapWorker(
	changefeedID commonType.ChangeFeedID,
	outCh chan<- *future,
	rowEventEncoder common.EventEncoder,
	cfg *config.SinkConfig,
) *bootstrapWorker {
	periodic := cfg.ShouldSendBootstrapMsg()
	interval := util.GetOrZero(cfg.SendBootstrapIntervalInSec)
	count := util.GetOrZero(cfg.SendBootstrapInMsgCount)
	if periodic {
		log.Info("periodic bootstrap enabled for Simple protocol",
			zap.Stringer("changefeed", changefeedID),
			zap.Int64("sendBootstrapIntervalInSec", interval),
			zap.Int32("sendBootstrapInMsgCount", count))
	}
	return &bootstrapWorker{
		changefeedID:                changefeedID,
		outCh:                       outCh,
		rowEventEncoder:             rowEventEncoder,
		activeTables:                sync.Map{},
		periodic:                    periodic,
		sendBootstrapInterval:       time.Duration(interval) * time.Second,
		sendBootstrapInMsgCount:     count,
		sendBootstrapToAllPartition: util.GetOrZero(cfg.SendBootstrapToAllPartition),
	}
}

func (b *bootstrapWorker) run(ctx context.Context) error {
	var sendTick <-chan time.Time
	if b.periodic {
		ticker := time.NewTicker(bootstrapWorkerTickerInterval)
		defer ticker.Stop()
		sendTick = ticker.C
	}
	gcTicker := time.NewTicker(bootstrapWorkerGCInterval)
	defer gcTicker.Stop()

	var err error
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sendTick:
			b.activeTables.Range(func(_, value interface{}) bool {
				table := value.(*tableStatistic)
				if !table.shouldSendBootstrapMsg(b.sendBootstrapInterval, b.sendBootstrapInMsgCount) {
					return true
				}
				err = b.sendBootstrapMsg(ctx, table)
				return err == nil
			})
			if err != nil {
				return errors.Trace(err)
			}
		case <-gcTicker.C:
			b.gcInactiveTables()
		}
	}
}

func (b *bootstrapWorker) addEvent(
	ctx context.Context,
	key commonEvent.TopicPartitionKey,
	row *commonEvent.RowEvent,
) error {
	// An out-of-place MV refresh changes the schema version without emitting
	// a DDL. Simple consumers need that version before the first row uses it.
	isMV := row.TableInfo.IsMaterializedView()
	if !b.periodic && !isMV {
		return nil
	}
	if value, ok := b.activeTables.Load(row.TableInfo.TableName.TableID); ok {
		table := value.(*tableStatistic)
		if !isMV || table.version.Load() == row.TableInfo.GetUpdateTS() {
			table.update(row, key.TotalPartition)
			return nil
		}
	}

	table := newTableStatistic(key, row)
	if err := b.sendBootstrapMsg(ctx, table); err != nil {
		return err
	}
	// Publish the table to the periodic sender only after its schema is queued.
	b.activeTables.Store(table.id, table)
	return nil
}

// sendBootstrapMsg queues the schema on the configured partitions.
func (b *bootstrapWorker) sendBootstrapMsg(ctx context.Context, table *tableStatistic) error {
	table.reset()
	tableInfo := table.tableInfo.Load().(*commonType.TableInfo)
	events, err := b.generateEvents(table.topic, table.totalPartition.Load(), tableInfo)
	if err != nil {
		return errors.Trace(err)
	}
	for _, e := range events {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case b.outCh <- e:
		}
	}
	return nil
}

func NewBootstrapDDLEvent(tableInfo *commonType.TableInfo) *commonEvent.DDLEvent {
	return &commonEvent.DDLEvent{
		FinishedTs:  0,
		TableInfo:   tableInfo,
		IsBootstrap: true,
	}
}

func (b *bootstrapWorker) generateEvents(
	topic string,
	totalPartition int32,
	tableInfo *commonType.TableInfo,
) ([]*future, error) {
	res := make([]*future, 0, totalPartition)
	msg, err := b.rowEventEncoder.EncodeDDLEvent(NewBootstrapDDLEvent(tableInfo))
	if err != nil {
		return nil, errors.Trace(err)
	}
	// If sendBootstrapToAllPartition is true, send bootstrap message to all partition
	// Otherwise, send bootstrap message to partition 0.
	if !b.sendBootstrapToAllPartition {
		totalPartition = 1
	}
	for i := int32(0); i < totalPartition; i++ {
		f := &future{
			Key: commonEvent.TopicPartitionKey{
				Topic:     topic,
				Partition: i,
			},
			done:     make(chan struct{}),
			Messages: []*common.Message{msg},
		}
		close(f.done)
		res = append(res, f)
	}
	return res, nil
}

func (b *bootstrapWorker) gcInactiveTables() {
	b.activeTables.Range(func(key, value interface{}) bool {
		table := value.(*tableStatistic)
		if table.isInactive(defaultMaxInactiveDuration) {
			log.Info("A table is removed from the bootstrap worker",
				zap.Int64("tableID", table.id),
				zap.String("topic", table.topic),
				zap.Stringer("changefeed", b.changefeedID))
			b.activeTables.Delete(key)
		}
		return true
	})
}

// tableStatistic is used to record the statistics of a table
type tableStatistic struct {
	// id is the table's ID, it will not change
	id int64
	// topic is the table's topic, it will not change
	topic string
	// totalPartition is the partition number of the corresponding topic
	totalPartition atomic.Int32
	// counter is the number of row event sent since last bootstrap message sent
	// It is used to check if the bootstrap message should be sent
	counter atomic.Int32
	// lastMsgReceivedTime is the last time the row event is received
	// It is used to check if the table is inactive
	lastMsgReceivedTime atomic.Value
	// lastSendTime is the last time the bootstrap message is sent
	// It is used to check if the bootstrap message should be sent
	lastSendTime atomic.Value
	// version is the table version
	// It is used to check if the table schema is changed since last bootstrap message sent
	version atomic.Uint64
	// tableInfo is the tableInfo of the table
	// It is used to generate bootstrap message
	tableInfo atomic.Value
}

func newTableStatistic(key commonEvent.TopicPartitionKey, row *commonEvent.RowEvent) *tableStatistic {
	res := &tableStatistic{
		id:    row.TableInfo.TableName.TableID,
		topic: key.Topic,
	}
	res.totalPartition.Store(key.TotalPartition)
	res.counter.Add(1)
	res.lastMsgReceivedTime.Store(time.Now())
	res.lastSendTime.Store(time.Unix(0, 0))
	res.version.Store(row.TableInfo.GetUpdateTS())
	res.tableInfo.Store(row.TableInfo)
	return res
}

func (t *tableStatistic) shouldSendBootstrapMsg(
	sendBootstrapInterval time.Duration,
	sendBootstrapMsgCountInterval int32,
) bool {
	lastSendTime := t.lastSendTime.Load().(time.Time)
	return time.Since(lastSendTime) >= sendBootstrapInterval ||
		t.counter.Load() >= sendBootstrapMsgCountInterval
}

func (t *tableStatistic) update(row *commonEvent.RowEvent, totalPartition int32) {
	t.counter.Add(1)
	t.lastMsgReceivedTime.Store(time.Now())

	// Note(dongmen): Rename Table DDL is a special case,
	// the TableInfo.Name is changed but the TableInfo.UpdateTs is not changed.
	if t.version.Load() != row.TableInfo.GetUpdateTS() ||
		t.tableInfo.Load().(*commonType.TableInfo).TableName.Table != row.TableInfo.TableName.Table {
		t.version.Store(row.TableInfo.GetUpdateTS())
		t.tableInfo.Store(row.TableInfo)
	}
	if t.totalPartition.Load() != totalPartition {
		t.totalPartition.Store(totalPartition)
	}
}

func (t *tableStatistic) isInactive(maxInactiveDuration time.Duration) bool {
	lastMsgReceivedTime := t.lastMsgReceivedTime.Load().(time.Time)
	return time.Since(lastMsgReceivedTime) > maxInactiveDuration
}

func (t *tableStatistic) reset() {
	t.lastSendTime.Store(time.Now())
	t.counter.Store(0)
}
