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

package source

import (
	"cmp"
	"context"
	"crypto/tls"
	"maps"
	"math"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter/partition"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/security"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/zap"
)

var (
	_ Pauser              = (*kafkaReader)(nil)
	_ Acker               = (*kafkaReader)(nil)
	_ EventRouterProvider = (*kafkaReader)(nil)
)

type kafkaRouteEntry struct {
	fixedPartition int32
	isTable        bool
	gen            partition.Generator
}

// kafkaReader consumes records from a Kafka topic and verifies partition routing.
type kafkaReader struct {
	protocol   config.Protocol
	router     *eventrouter.EventRouter
	client     *kgo.Client
	topic      string
	partitions int32
	routeMu    sync.Mutex
	routeCache atomic.Pointer[map[event.SchemaTableName]kafkaRouteEntry]
}

// EventRouter returns the partition router owned by this Kafka reader.
func (c *kafkaReader) EventRouter() *eventrouter.EventRouter {
	return c.router
}

func newKafkaReader(ctx context.Context, opts Options) *kafkaReader {
	upstreamURI := opts.UpstreamURI
	replicaConfig := opts.ReplicaConfig
	codecConfig := opts.CodecConfig
	topic := strings.Trim(upstreamURI.Path, "/")

	isAvroLike := codecConfig.Protocol == config.ProtocolAvro || codecConfig.Protocol == config.ProtocolDebeziumAvro
	router, err := eventrouter.NewEventRouter(replicaConfig.Sink, util.GetOrZero(replicaConfig.CaseSensitive), topic, false, isAvroLike)
	if err != nil {
		log.Panic("kafka event routing configuration is invalid", zap.Error(err))
	}

	brokerMaxReadBytes := int32(min(max(int64(32<<20), int64(codecConfig.MaxMessageBytes)+(4<<20)), math.MaxInt32))
	kafkaOptions := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(upstreamURI.Host, ",")...),
		kgo.ConsumerGroup(opts.ConsumerID),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.Balancers(kgo.RangeBalancer()),
		kgo.FetchMaxBytes(4 << 20),
		kgo.FetchMaxPartitionBytes(1 << 20),
		kgo.MaxConcurrentFetches(4),
		kgo.FetchMaxWait(100 * time.Millisecond),
		kgo.BrokerMaxReadBytes(brokerMaxReadBytes),
	}

	if tlsConfig := kafkaTLSConfig(upstreamURI, opts.TLS); tlsConfig != nil {
		kafkaOptions = append(kafkaOptions, kgo.DialTLSConfig(tlsConfig))
	}

	client, err := kgo.NewClient(kafkaOptions...)
	if err != nil {
		log.Panic("kafka client initialization failed", zap.Error(err))
	}

	metadata, err := kadm.NewClient(client).Metadata(ctx, topic)
	if err != nil {
		log.Panic("kafka topic metadata lookup failed", zap.String("topic", topic), zap.Error(err))
	}

	topicMetadata, ok := metadata.Topics[topic]
	if !ok || topicMetadata.Err != nil || len(topicMetadata.Partitions) == 0 {
		log.Panic("kafka topic metadata is unavailable", zap.String("topic", topic), zap.Error(topicMetadata.Err), zap.Int("partitionCount", len(topicMetadata.Partitions)))
	}

	partitions := int32(len(topicMetadata.Partitions))
	log.Info("kafka consumer initialized", zap.String("topic", topic), zap.Int32("partitions", partitions))
	r := &kafkaReader{
		protocol:   codecConfig.Protocol,
		router:     router,
		client:     client,
		topic:      topic,
		partitions: partitions,
	}
	emptyRoutes := make(map[event.SchemaTableName]kafkaRouteEntry)
	r.routeCache.Store(&emptyRoutes)
	return r
}

func (c *kafkaReader) Partitions() int32 {
	return c.partitions
}

func (c *kafkaReader) Pause(ids []int32) {
	c.client.PauseFetchPartitions(map[string][]int32{c.topic: ids})
}

func (c *kafkaReader) Resume(ids []int32) {
	c.client.ResumeFetchPartitions(map[string][]int32{c.topic: ids})
}

func (c *kafkaReader) Ack(ctx context.Context, pos AckPosition) error {
	position := kgo.Record{
		Topic:       c.topic,
		Partition:   pos.Partition,
		Offset:      pos.Offset,
		LeaderEpoch: pos.LeaderEpoch,
	}
	if err := c.client.CommitRecords(ctx, &position); err != nil {
		return errors.WrapError(errors.ErrInternalCheckFailed, err, "commit Kafka offsets")
	}
	return nil
}

func (c *kafkaReader) Read(ctx context.Context) ([]*Payload, error) {
	fetches := c.client.PollRecords(ctx, readBatchRows)
	if err := fetches.Err(); err != nil {
		log.Error("read fetches failed", zap.Error(err))
		return nil, err
	}

	n := fetches.NumRecords()
	elems := make([]Payload, n)
	batch := make([]*Payload, 0, n)
	i := 0
	for iterator := fetches.RecordIter(); !iterator.Done(); {
		record := iterator.Next()
		p := &elems[i]
		i++
		*p = Payload{
			Partition:   record.Partition,
			Key:         record.Key,
			Value:       record.Value,
			Offset:      record.Offset,
			Confirmable: true,
			AckPos: AckPosition{
				Partition:   record.Partition,
				Offset:      record.Offset,
				LeaderEpoch: record.LeaderEpoch,
			},
		}
		batch = append(batch, p)
	}

	return batch, nil
}

func (c *kafkaReader) Close() {
	c.client.Close()
}

func kafkaTLSConfig(upstreamURI *url.URL, tlsOpts TLSOptions) *tls.Config {
	query := upstreamURI.Query()
	ca := cmp.Or(query.Get("ca"), tlsOpts.CA)
	cert := cmp.Or(query.Get("cert"), tlsOpts.Cert)
	key := cmp.Or(query.Get("key"), tlsOpts.Key)
	if upstreamURI.Scheme != config.KafkaSSLScheme && cmp.Or(ca, cert, key) == "" {
		return nil
	}
	if ca != "" {
		cfg, err := (&security.Credential{CAPath: ca, CertPath: cert, KeyPath: key}).ToTLSConfig()
		if err != nil {
			log.Panic("kafka TLS configuration failed", zap.Error(errors.WrapError(errors.ErrKafkaInvalidConfig, err)))
		}
		return cfg
	}

	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if cert != "" {
		certificate, err := tls.LoadX509KeyPair(cert, key)
		if err != nil {
			log.Panic("kafka client certificate loading failed", zap.Error(errors.WrapError(errors.ErrKafkaInvalidConfig, err)))
		}
		tlsConfig.Certificates = []tls.Certificate{certificate}
	}
	return tlsConfig
}

func (c *kafkaReader) routeForTable(key event.SchemaTableName, info *common.TableInfo, part int32, offset int64, commitTs uint64) kafkaRouteEntry {
	routes := *c.routeCache.Load()
	if entry, found := routes[key]; found {
		return entry
	}

	c.routeMu.Lock()
	defer c.routeMu.Unlock()

	routes = *c.routeCache.Load()
	if entry, found := routes[key]; found {
		return entry
	}

	generator := c.router.GetPartitionGenerator(key.SchemaName, key.TableName)
	var entry kafkaRouteEntry
	if tableGen, ok := generator.(*partition.TablePartitionGenerator); ok {
		expected, _, err := tableGen.GeneratePartitionIndexAndKey(nil, c.partitions, info, commitTs)
		if err != nil {
			log.Panic("kafka DML partition calculation failed",
				zap.String("topic", c.topic), zap.Int32("partition", part), zap.Int64("offset", offset),
				zap.String("schema", key.SchemaName), zap.String("table", key.TableName), zap.Error(err))
		}
		entry = kafkaRouteEntry{isTable: true, fixedPartition: expected}
	} else {
		entry = kafkaRouteEntry{gen: generator}
	}

	next := maps.Clone(routes)
	next[key] = entry
	c.routeCache.Store(&next)
	return entry
}

func (c *kafkaReader) CheckDML(dml *event.DMLEvent, part int32, offset int64) {
	key := event.SchemaTableName{
		SchemaName: dml.TableInfo.GetSchemaName(),
		TableName:  dml.TableInfo.GetTableName(),
	}
	entry := c.routeForTable(key, dml.TableInfo, part, offset, dml.CommitTs)
	if entry.isTable {
		if entry.fixedPartition != part {
			log.Panic("kafka DML was dispatched to the wrong partition",
				zap.String("topic", c.topic), zap.Int32("partition", part), zap.Int32("expectedPartition", entry.fixedPartition),
				zap.Int32("partitionCount", c.partitions), zap.Int64("offset", offset),
				zap.String("schema", key.SchemaName), zap.String("table", key.TableName), zap.Uint64("commitTs", dml.CommitTs))
		}
		return
	}

	skipKeyOnlyDelete := c.protocol == config.ProtocolAvro && (len(dml.RowTypes) == 2 && dml.RowTypes[0] == common.RowTypeDelete && dml.RowTypes[1] == common.RowTypeInsert)

	for row, ok := dml.GetNextRow(); ok; row, ok = dml.GetNextRow() {
		// Avro UPDATE without a before image produces a keyed delete and a
		// complete insert. Only the insert can reproduce routing by nonkey columns.
		if skipKeyOnlyDelete && row.RowType == common.RowTypeDelete {
			continue
		}

		expected, _, err := entry.gen.GeneratePartitionIndexAndKey(&row, c.partitions, dml.TableInfo, dml.CommitTs)
		if err != nil {
			log.Panic("kafka DML partition calculation failed",
				zap.String("topic", c.topic), zap.Int32("partition", part), zap.Int64("offset", offset),
				zap.String("schema", key.SchemaName), zap.String("table", key.TableName), zap.Error(err))
		}
		if expected != part {
			log.Panic("kafka DML was dispatched to the wrong partition",
				zap.String("topic", c.topic), zap.Int32("partition", part), zap.Int32("expectedPartition", expected),
				zap.Int32("partitionCount", c.partitions), zap.Int64("offset", offset),
				zap.String("schema", key.SchemaName), zap.String("table", key.TableName), zap.Uint64("commitTs", dml.CommitTs))
		}
	}
	dml.Rewind()
}
