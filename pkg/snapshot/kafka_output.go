// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"net/url"
	"strconv"

	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/downstreamadapter/sink/helper"
	"github.com/pingcap/ticdc/downstreamadapter/sink/topicmanager"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/sink/codec"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/schemamanager"
	"github.com/pingcap/ticdc/pkg/sink/kafka"
	"github.com/pingcap/ticdc/pkg/sink/kafka/claimcheck"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/writelease"
	"golang.org/x/sync/errgroup"
)

// kafkaContext owns immutable routing/encoding settings and shared topic metadata.
// Producers and encoders belong to individual workers, never this context.
type kafkaContext struct {
	router          *eventrouter.EventRouter
	columns         *columnselector.ColumnSelectors
	topics          topicmanager.TopicManager
	admin           kafka.AdminClient
	metadataFactory kafka.Factory
	broadcastDDL    bool
	claimCheck      *claimcheck.ClaimCheck
	gate            *writelease.Gate
}

func (s *kafkaContext) close() {
	if s.topics != nil {
		s.topics.Close()
	}
	if s.admin != nil {
		s.admin.Close()
	}
	if s.claimCheck != nil {
		s.claimCheck.Close()
	}
	if s.metadataFactory != nil {
		s.metadataFactory.Close()
	}
}

// newKafkaWriter creates a real factory/client for every worker for both Kafka
// implementations. In particular, franz producers from one factory share a client.
func newKafkaWriter(ctx context.Context, cfg *config.ChangefeedConfig, uri *url.URL,
	gate *writelease.Gate, statistics *metrics.SnapshotStatistics,
) (_ *Writer, err error) {
	shared := &kafkaContext{gate: gate}
	var outputs []snapshotOutput
	defer func() {
		if err != nil {
			for _, output := range outputs {
				output.Close()
			}
			shared.close()
		}
	}()
	wireProtocol, err := helper.GetProtocol(util.GetOrZero(cfg.SinkConfig.Protocol))
	if err != nil {
		return nil, err
	}
	topic, err := helper.GetTopic(uri)
	if err != nil {
		return nil, err
	}
	options := kafka.NewOptions()
	if err = options.Apply(cfg.ChangefeedID, uri, cfg.SinkConfig); err != nil {
		return nil, err
	}
	options.Topic = topic
	shared.metadataFactory, err = kafka.NewFactory(ctx, options, cfg.ChangefeedID, nil)
	if err != nil {
		return nil, err
	}
	shared.admin, err = shared.metadataFactory.AdminClient(ctx)
	if err != nil {
		return nil, err
	}
	shared.topics, err = topicmanager.GetTopicManagerAndTryCreateTopic(
		ctx, cfg.ChangefeedID, topic, options.DeriveTopicConfig(), shared.admin,
	)
	if err != nil {
		return nil, err
	}
	avro := wireProtocol == config.ProtocolAvro || wireProtocol == config.ProtocolDebeziumAvro
	shared.router, err = eventrouter.NewEventRouter(cfg.SinkConfig, cfg.CaseSensitive, topic, false, avro)
	if err != nil {
		return nil, err
	}
	shared.columns, err = columnselector.New(cfg.SinkConfig, cfg.CaseSensitive)
	if err != nil {
		return nil, err
	}
	encoderConfig, err := helper.GetEncoderConfig(
		cfg.ChangefeedID, uri, wireProtocol, cfg.SinkConfig, options.MaxMessageBytes, options.MaxBatchedBytes,
	)
	if err != nil {
		return nil, err
	}
	if cfg.TimeZone != "" {
		encoderConfig.TimeZone, err = util.GetTimezone(cfg.TimeZone)
		if err != nil {
			return nil, err
		}
	}
	if options.Client == kafka.KafkaClientFranz {
		encoderConfig.WithKafkaRecordBatchSize()
	}
	shared.claimCheck, err = claimcheck.New(ctx, encoderConfig.LargeMessageHandle, cfg.ChangefeedID)
	if err != nil {
		return nil, err
	}
	if shared.claimCheck != nil {
		shared.claimCheck.SetWriteGate(gate)
	}
	var schemaManager schemamanager.SchemaManager
	if avro {
		schemaManager, err = schemamanager.NewSchemaManager(ctx, encoderConfig)
		if err != nil {
			return nil, err
		}
	}
	var first *kafkaOutput
	for i := 0; i < cfg.Snapshot.ApplyConcurrency(); i++ {
		output := &kafkaOutput{shared: shared}
		if i == 0 {
			first = output
		}
		// Include partial construction in cleanup before making network resources.
		outputs = append(outputs, output)
		workerOptions := *options
		output.factory, err = kafka.NewSnapshotFactory(ctx, &workerOptions, cfg.ChangefeedID, strconv.Itoa(i))
		if err != nil {
			return nil, err
		}
		workerConfig := *encoderConfig
		workerConfig.WithMaxMessageBytes(workerOptions.MaxMessageBytes).WithMaxBatchedBytes(workerOptions.MaxBatchedBytes)
		if err = workerConfig.Validate(); err != nil {
			return nil, err
		}
		output.encoder, err = codec.NewEventEncoder(&workerConfig, shared.claimCheck, schemaManager)
		if err != nil {
			return nil, err
		}
		output.producer, err = output.factory.AsyncProducer(ctx)
		if err != nil {
			return nil, err
		}
		output.collector = output.factory.MetricsCollector(shared.admin)
	}
	writer := newWriter(ctx, outputs, cfg.Snapshot, cfg.Epoch, statistics, encoderConfig.TimeZone)
	if wireProtocol == config.ProtocolCanalJSON {
		rule := config.ResolveDDLDispatchRule(wireProtocol, cfg.SinkConfig.DDLDispatchRule)
		shared.broadcastDDL = rule == config.DDLDispatchRulePartitionAll
		writer.publishSchema = first.publishSchema
	}
	writer.cleanup = shared.close
	return writer, nil
}

type kafkaOutput struct {
	shared    *kafkaContext
	encoder   codecCommon.EventEncoder
	factory   kafka.Factory
	producer  kafka.AsyncProducer
	collector kafka.MetricsCollector
}

// Route initial Canal-JSON DDLs like incremental DDLs. The first worker is
// idle until all schema messages have been delivered.
func (o *kafkaOutput) publishSchema(ctx context.Context, ddls []bootstrap.InitialDDL) error {
	if len(ddls) == 0 {
		return nil
	}
	s := o.shared
	producer, err := s.metadataFactory.SyncProducer(ctx)
	if err != nil {
		return protocol.Invalid("cannot initialize snapshot DDL producer (%T)", err)
	}
	defer producer.Close()
	for _, ddl := range ddls {
		if err := ctx.Err(); err != nil {
			return protocol.Wrap(err)
		}
		event := ddl.Event
		message, err := o.encoder.EncodeDDLEvent(event)
		if err != nil {
			return protocol.Invalid("cannot encode snapshot DDL (%T)", err)
		}
		codecCommon.SetDDLMessageLogInfo(message, event)
		topic := s.router.GetTopicForDDL(event)
		if err := writelease.WaitForWrite(ctx, s.gate); err != nil {
			return err
		}
		partitions, err := s.topics.GetPartitionNum(ctx, topic)
		if err != nil {
			return protocol.Invalid("cannot resolve snapshot DDL topic (%T)", err)
		}
		if err := writelease.WaitForWrite(ctx, s.gate); err != nil {
			return err
		}
		if s.broadcastDDL {
			err = producer.SendMessages(ctx, topic, partitions, message)
		} else {
			err = producer.SendMessage(ctx, topic, 0, message)
		}
		if err != nil {
			return protocol.Invalid("cannot send snapshot DDL (%T)", err)
		}
	}
	return nil
}

// Write encodes one bounded batch on its owning worker. Kafka callbacks retain
// the batch's ACK accounting while the worker continues filling its own budget.
func (o *kafkaOutput) Write(ctx context.Context, event *commonEvent.DMLEvent) error {
	s := o.shared
	schema, table := event.TableInfo.GetSchemaName(), event.TableInfo.GetTableName()
	topic := s.router.GetTopicForRowChange(schema, table)
	if err := writelease.WaitForWrite(ctx, s.gate); err != nil {
		return err
	}
	partitions, err := s.topics.GetPartitionNum(ctx, topic)
	if err != nil {
		return err
	}
	rows, err := helper.NewMQRowEvents(
		event, topic, partitions, s.router.GetPartitionGenerator(schema, table), s.columns.GetForTableInfo(event.TableInfo),
	)
	if err != nil {
		return err
	}
	groups := make(map[commonEvent.TopicPartitionKey][]*commonEvent.RowEvent)
	for _, row := range rows {
		groups[row.Key] = append(groups[row.Key], &row.RowEvent)
	}
	for key, group := range groups {
		for _, row := range group {
			if err = o.encoder.AppendRowChangedEvent(ctx, key.Topic, row); err != nil {
				return err
			}
		}
		messages := o.encoder.Build()
		if err = codecCommon.AttachMessageLogInfo(messages, group); err != nil {
			return protocol.Wrap(err)
		}
		for _, message := range messages {
			if err = writelease.WaitForWrite(ctx, s.gate); err != nil {
				return err
			}
			if err = o.producer.AsyncSend(ctx, key.Topic, key.Partition, message); err != nil {
				return err
			}
		}
	}
	return nil
}

func (o *kafkaOutput) Run(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error { return o.producer.AsyncRunCallback(ctx) })
	if o.collector != nil {
		group.Go(func() error { o.collector.Run(ctx); return nil })
	}
	return group.Wait()
}

func (o *kafkaOutput) Close() {
	if o.producer != nil {
		kafka.CloseSnapshotProducer(o.producer)
	}
	if o.factory != nil {
		o.factory.Close()
	}
}
