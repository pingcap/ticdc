// Copyright 2024 PingCAP, Inc.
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

package kafka

import (
	"context"
	"net/url"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/downstreamadapter/sink/helper"
	"github.com/pingcap/ticdc/downstreamadapter/sink/metrics"
	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	"github.com/pingcap/ticdc/downstreamadapter/sink/topicmanager"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/codec"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/schemamanager"
	"github.com/pingcap/ticdc/pkg/sink/kafka"
	"github.com/pingcap/ticdc/pkg/sink/kafka/claimcheck"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/ticdc/utils/chann"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	// batchSize is the maximum size of the number of messages in a batch.
	batchSize = 2048
)

type sink struct {
	changefeedID common.ChangeFeedID

	dmlProducer      kafka.AsyncProducer
	ddlProducer      kafka.SyncProducer
	metricsCollector kafka.MetricsCollector

	comp       components
	statistics *statistics.Statistics

	protocol      config.Protocol
	partitionRule helper.DDLDispatchRule

	checkpointChan   chan uint64
	tableSchemaStore *commonEvent.TableSchemaStore

	eventChan *chann.UnlimitedChannel[*commonEvent.DMLEvent, any]
	rowChan   *chann.UnlimitedChannel[*commonEvent.MQRowEvent, any]

	// isNormal indicate whether the sink is in the normal state.
	isNormal  *atomic.Bool
	ctx       context.Context
	writeGate *writelease.Gate
}

func (s *sink) SinkType() common.SinkType {
	return common.KafkaSinkType
}

func Verify(ctx context.Context, changefeedID common.ChangeFeedID, uri *url.URL, sinkConfig *config.SinkConfig, caseSensitive bool) error {
	protocol, err := helper.GetProtocol(util.GetOrZero(sinkConfig.Protocol))
	if err != nil {
		return err
	}

	topic, err := helper.GetTopic(uri)
	if err != nil {
		return err
	}

	options := kafka.NewOptions()
	if err = options.Apply(changefeedID, uri, sinkConfig); err != nil {
		return err
	}
	options.Topic = topic

	encoderConfig, err := helper.GetEncoderConfig(
		changefeedID, uri, protocol, sinkConfig,
		options.MaxMessageBytes, options.MaxBatchedBytes,
	)
	if err != nil {
		return err
	}
	if options.Client == kafka.KafkaClientFranz {
		encoderConfig.WithKafkaRecordBatchSize()
	}

	claimCheck, err := claimcheck.New(ctx, encoderConfig.LargeMessageHandle, changefeedID)
	if err != nil {
		return err
	}
	defer claimCheck.Close()

	isAvroLike := protocol == config.ProtocolAvro || protocol == config.ProtocolDebeziumAvro
	if _, err = eventrouter.NewEventRouter(sinkConfig, caseSensitive, topic, false, isAvroLike); err != nil {
		return err
	}

	if _, err = columnselector.New(sinkConfig, caseSensitive); err != nil {
		return err
	}

	factory, err := kafka.NewFactory(ctx, options, changefeedID, nil)
	if err != nil {
		return err
	}
	defer factory.Close()

	adminClient, err := factory.AdminClient(ctx)
	if err != nil {
		return err
	}
	defer adminClient.Close()

	err = topicmanager.EnsureTopic(ctx, changefeedID, topic, options.DeriveTopicConfig(), adminClient)
	if err != nil {
		return err
	}

	var schemaM schemamanager.SchemaManager
	if isAvroLike {
		schemaM, err = schemamanager.NewSchemaManager(ctx, encoderConfig)
		if err != nil {
			return err
		}
	}

	_, err = codec.NewEventEncoder(encoderConfig, claimCheck, schemaM)
	if err != nil {
		return err
	}
	return nil
}

func resolveDDLDispatchRule(protocol config.Protocol, sinkConfig *config.SinkConfig) helper.DDLDispatchRule {
	if sinkConfig == nil {
		return helper.GetDDLDispatchRule(protocol)
	}
	switch util.GetOrZero(sinkConfig.DDLDispatchRule) {
	case config.DDLDispatchRulePartitionAll:
		return helper.PartitionAll
	case config.DDLDispatchRulePartitionZero:
		return helper.PartitionZero
	default:
		return helper.GetDDLDispatchRule(protocol)
	}
}

func New(
	ctx context.Context, changefeedID common.ChangeFeedID, sinkURI *url.URL, sinkConfig *config.SinkConfig, caseSensitive bool, keyspaceID uint32,
) (*sink, error) {
	stats := statistics.New(changefeedID, keyspaceID)
	comp, protocol, err := newKafkaSinkComponent(ctx, changefeedID, sinkURI, sinkConfig, caseSensitive, stats)
	if err != nil {
		stats.Close()
		return nil, err
	}
	partitionRule := resolveDDLDispatchRule(protocol, sinkConfig)
	return newWithComponents(ctx, changefeedID, stats, protocol, partitionRule, comp)
}

func newWithComponents(
	ctx context.Context,
	changefeedID common.ChangeFeedID,
	stats *statistics.Statistics,
	protocol config.Protocol,
	partitionRule helper.DDLDispatchRule,
	comp components,
) (*sink, error) {
	var (
		err           error
		asyncProducer kafka.AsyncProducer
		syncProducer  kafka.SyncProducer
	)
	defer func() {
		if err == nil {
			return
		}
		if syncProducer != nil {
			syncProducer.Close()
		}
		if asyncProducer != nil {
			asyncProducer.Close()
		}
		comp.close()
		stats.Close()
	}()

	asyncProducer, err = comp.factory.AsyncProducer(ctx)
	if err != nil {
		return nil, err
	}

	syncProducer, err = comp.factory.SyncProducer(ctx)
	if err != nil {
		return nil, err
	}
	return &sink{
		changefeedID:     changefeedID,
		dmlProducer:      asyncProducer,
		ddlProducer:      syncProducer,
		metricsCollector: comp.factory.MetricsCollector(comp.adminClient),

		partitionRule: partitionRule,
		protocol:      protocol,
		comp:          comp,
		statistics:    stats,

		checkpointChan: make(chan uint64, 16),
		eventChan:      chann.NewUnlimitedChannelDefault[*commonEvent.DMLEvent](),
		rowChan:        chann.NewUnlimitedChannelDefault[*commonEvent.MQRowEvent](),

		isNormal: atomic.NewBool(true),
		ctx:      ctx,
	}, nil
}

func (s *sink) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return s.sendCheckpoint(ctx)
	})
	g.Go(func() error {
		return s.dmlProducer.AsyncRunCallback(ctx)
	})
	g.Go(func() error {
		return s.sendDMLEvent(ctx)
	})
	if s.metricsCollector != nil {
		g.Go(func() error {
			s.metricsCollector.Run(ctx)
			return nil
		})
	}
	err := g.Wait()
	s.isNormal.Store(false)
	return err
}

func (s *sink) IsNormal() bool {
	return s.isNormal.Load()
}

func (s *sink) AddDMLEvent(event *commonEvent.DMLEvent) {
	if !s.isNormal.Load() {
		return
	}
	s.eventChan.Push(event)
}

func (s *sink) SetWriteGate(gate *writelease.Gate) {
	s.writeGate = gate
	if s.comp.claimCheck != nil {
		s.comp.claimCheck.SetWriteGate(gate)
	}
}

func (s *sink) FlushDMLBeforeBlock(_ commonEvent.BlockEvent) error {
	return nil
}

func (s *sink) WriteBlockEvent(event commonEvent.BlockEvent) error {
	var err error
	switch v := event.(type) {
	case *commonEvent.DDLEvent:
		err = s.sendDDLEvent(v)
	default:
		log.Error("unsupported kafka sink block event type",
			zap.String("namespace", s.changefeedID.Keyspace()),
			zap.String("changefeed", s.changefeedID.Name()),
			zap.String("eventType", commonEvent.TypeToString(event.GetType())))
		return errors.ErrInvalidEventType.GenWithStackByArgs(commonEvent.TypeToString(event.GetType()))
	}
	if err != nil {
		s.isNormal.Store(false)
		return err
	}
	event.PostFlush()
	return nil
}

func (s *sink) close() {
	s.isNormal.Store(false)
	s.eventChan.Close()
	s.rowChan.Close()
}

func (s *sink) sendDMLEvent(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return s.calculateKeyPartitions(ctx)
	})

	g.Go(func() error {
		return s.comp.encoderGroup.Run(ctx)
	})

	g.Go(func() error {
		if s.protocol.IsBatchEncode() {
			return s.batchEncodeRun(ctx)
		}
		return s.nonBatchEncodeRun(ctx)
	})

	g.Go(func() error {
		// UnlimitedChannel will block when there is no event, they cannot dirrectly find ctx.Done()
		// Thus, we need to close the channel when the context is done
		defer s.close()
		return s.sendMessages(ctx)
	})
	return g.Wait()
}

func (s *sink) calculateKeyPartitions(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		default:
			event, ok := s.eventChan.Get()
			if !ok {
				return nil
			}
			schema := event.TableInfo.GetSchemaName()
			table := event.TableInfo.GetTableName()
			topic := s.comp.eventRouter.GetTopicForRowChange(schema, table)
			if err := writelease.WaitForWrite(ctx, s.writeGate); err != nil {
				return err
			}
			partitionNum, err := s.comp.topicManager.GetPartitionNum(ctx, topic)
			if err != nil {
				return err
			}

			partitionGenerator := s.comp.eventRouter.GetPartitionGenerator(schema, table)
			selector := s.comp.columnSelector.GetForTableInfo(event.TableInfo)
			events, err := helper.NewMQRowEvents(event, topic, partitionNum, partitionGenerator, selector)
			if err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			default:
			}
			s.rowChan.Push(events...)
		}
	}
}

func (s *sink) nonBatchEncodeRun(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		default:
			event, ok := s.rowChan.Get()
			if !ok {
				return nil
			}
			if err := s.comp.encoderGroup.AddEvents(ctx, event.Key, &event.RowEvent); err != nil {
				return err
			}
		}
	}
}

func (s *sink) batchEncodeRun(ctx context.Context) error {
	metricBatchDuration := metrics.WorkerBatchDuration.WithLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
	metricBatchSize := metrics.WorkerBatchSize.WithLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
	defer func() {
		metrics.WorkerBatchDuration.DeleteLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
		metrics.WorkerBatchSize.DeleteLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
	}()

	msgsBuf := make([]*commonEvent.MQRowEvent, 0, batchSize)
	for {
		start := time.Now()
		msgs, err := s.batch(ctx, msgsBuf)
		if err != nil {
			return err
		}
		if len(msgs) == 0 {
			continue
		}

		metricBatchSize.Observe(float64(len(msgs)))
		metricBatchDuration.Observe(time.Since(start).Seconds())

		// Group messages by its TopicPartitionKey before adding them to the encoder group.
		groupedMsgs := s.group(msgs)
		for key, msg := range groupedMsgs {
			if err = s.comp.encoderGroup.AddEvents(ctx, key, msg...); err != nil {
				return err
			}
		}
	}
}

// batch collects a batch of messages from w.msgChan into buffer.
// It returns the number of messages collected.
// Note: It will block until at least one message is received.
func (s *sink) batch(ctx context.Context, buffer []*commonEvent.MQRowEvent) ([]*commonEvent.MQRowEvent, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
		msgs, ok := s.rowChan.GetMultipleNoGroup(buffer)
		if !ok {
			return nil, nil
		}
		buffer = buffer[:0]
		return msgs, nil
	}
}

// group groups messages by its key.
func (s *sink) group(msgs []*commonEvent.MQRowEvent) map[commonEvent.TopicPartitionKey][]*commonEvent.RowEvent {
	groupedMsgs := make(map[commonEvent.TopicPartitionKey][]*commonEvent.RowEvent)
	for _, msg := range msgs {
		if _, ok := groupedMsgs[msg.Key]; !ok {
			groupedMsgs[msg.Key] = make([]*commonEvent.RowEvent, 0)
		}
		groupedMsgs[msg.Key] = append(groupedMsgs[msg.Key], &msg.RowEvent)
	}
	return groupedMsgs
}

func (s *sink) sendMessages(ctx context.Context) error {
	metricSendMessageDuration := metrics.WorkerSendMessageDuration.WithLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
	defer metrics.WorkerSendMessageDuration.DeleteLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())

	var err error
	outCh := s.comp.encoderGroup.Output()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case future, ok := <-outCh:
			if !ok {
				return nil
			}
			if err = future.Ready(ctx); err != nil {
				return err
			}
			for _, message := range future.Messages {
				if err = writelease.WaitForWrite(ctx, s.writeGate); err != nil {
					return err
				}
				start := time.Now()
				helper.TrackDMLMessage(message, s.statistics)
				if err = s.dmlProducer.AsyncSend(ctx, future.Key.Topic, future.Key.Partition, message); err != nil {
					return err
				}
				metricSendMessageDuration.Observe(time.Since(start).Seconds())
			}
		}
	}
}

func (s *sink) sendDDLEvent(event *commonEvent.DDLEvent) error {
	for _, e := range event.GetEvents() {
		message, err := s.comp.encoder.EncodeDDLEvent(e)
		if err != nil {
			return err
		}
		if message == nil {
			log.Info("kafka ddl event skipped",
				zap.String("keyspace", s.changefeedID.Keyspace()), zap.String("changefeed", s.changefeedID.Name()),
				zap.Uint64("startTs", e.GetStartTs()), zap.Uint64("commitTs", e.GetCommitTs()),
				zap.String("query", e.Query))
			continue
		}
		codecCommon.SetDDLMessageLogInfo(message, e)
		topic := s.comp.eventRouter.GetTopicForDDL(e)
		if err := writelease.WaitForWrite(s.ctx, s.writeGate); err != nil {
			return err
		}
		// Notice: We must call GetPartitionNum here,
		// which will be responsible for automatically creating topics when they don't exist.
		// If it is not called here and kafka has `auto.create.topics.enable` turned on,
		// then the auto-created topic will not be created as configured by ticdc.
		partitionNum, err := s.comp.topicManager.GetPartitionNum(s.ctx, topic)
		if err != nil {
			return err
		}
		if err := writelease.WaitForWrite(s.ctx, s.writeGate); err != nil {
			return err
		}
		err = s.statistics.RecordDDLExecution(e.GetDDLType().String(), func() error {
			if s.partitionRule == helper.PartitionAll {
				return s.ddlProducer.SendMessages(s.ctx, topic, partitionNum, message)
			}
			return s.ddlProducer.SendMessage(s.ctx, topic, 0, message)
		})
		if err != nil {
			return err
		}
		log.Info("kafka ddl event sent",
			zap.String("keyspace", s.changefeedID.Keyspace()), zap.String("changefeed", s.changefeedID.Name()),
			zap.Uint64("startTs", e.GetStartTs()), zap.Uint64("commitTs", e.GetCommitTs()),
			zap.String("partitionRule", s.partitionRule.String()), zap.Int32("partitionNum", partitionNum),
			zap.String("query", e.GetDDLQuery()))
	}
	return nil
}

func (s *sink) AddCheckpointTs(ts uint64) {
	select {
	case s.checkpointChan <- ts:
	case <-s.ctx.Done():
		return
		// We can just drop the checkpoint ts if the channel is full to avoid blocking since the checkpointTs will come indefinitely
	default:
	}
}

func (s *sink) sendCheckpoint(ctx context.Context) error {
	checkpointTsMessageDuration := metrics.CheckpointTsMessageDuration.WithLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
	checkpointTsMessageCount := metrics.CheckpointTsMessageCount.WithLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
	defer func() {
		metrics.CheckpointTsMessageDuration.DeleteLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
		metrics.CheckpointTsMessageCount.DeleteLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
	}()

	var (
		msg          *codecCommon.Message
		partitionNum int32
		err          error
	)
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case ts, ok := <-s.checkpointChan:
			if !ok {
				return nil
			}

			start := time.Now()
			msg, err = s.comp.encoder.EncodeCheckpointEvent(ts)
			if err != nil {
				return err
			}
			if msg == nil {
				continue
			}
			codecCommon.SetCheckpointMessageLogInfo(msg, ts)
			if !writelease.CanWrite(s.writeGate) {
				continue
			}

			tableNames := s.getAllTableNames(ts)
			// NOTICE: When there are no tables to replicate,
			// we need to send checkpoint ts to the default topic.
			// This will be compatible with the old behavior.
			if len(tableNames) == 0 {
				topic := s.comp.eventRouter.GetDefaultTopic()
				partitionNum, err = s.comp.topicManager.GetPartitionNum(ctx, topic)
				if err != nil {
					return err
				}
				if !writelease.CanWrite(s.writeGate) {
					continue
				}
				err = s.ddlProducer.SendMessages(ctx, topic, partitionNum, msg)
				if err != nil {
					return err
				}
			} else {
				topics := s.comp.eventRouter.GetActiveTopics(tableNames)
				for _, topic := range topics {
					partitionNum, err = s.comp.topicManager.GetPartitionNum(ctx, topic)
					if err != nil {
						return err
					}
					if !writelease.CanWrite(s.writeGate) {
						break
					}
					err = s.ddlProducer.SendMessages(ctx, topic, partitionNum, msg)
					if err != nil {
						return err
					}
				}
			}
			checkpointTsMessageCount.Inc()
			checkpointTsMessageDuration.Observe(time.Since(start).Seconds())
		}
	}
}

func (s *sink) SetTableSchemaStore(tableSchemaStore *commonEvent.TableSchemaStore) {
	s.tableSchemaStore = tableSchemaStore
}

func (s *sink) getAllTableNames(ts uint64) []*commonEvent.SchemaTableName {
	if s.tableSchemaStore == nil {
		return nil
	}
	return s.tableSchemaStore.GetAllTableNames(ts, true)
}

func (s *sink) Close() {
	s.close()
	s.ddlProducer.Close()
	s.dmlProducer.Close()
	s.comp.close()
	s.statistics.Close()
}

func (s *sink) BatchCount() int {
	return 4096
}

func (s *sink) BatchBytes() int {
	return 0
}
