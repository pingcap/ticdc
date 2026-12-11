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

package main

import (
	"cmp"
	"context"
	"math"
	"net/url"
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/conductor"
	"github.com/pingcap/ticdc/cmd/consumer/decode"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/cmd/consumer/writer"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter/partition"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/logger"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/version"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const memoryLimitRatio = 0.8

type consumer struct {
	reader    source.Reader
	decoder   *decode.Group
	conductor *conductor.Conductor
	writer    *writer.Writer
}

func newConsumer(ctx context.Context, options *options) *consumer {
	logLevel := cmp.Or(strings.TrimSpace(options.logLevel), "info")
	if err := logger.InitLogger(&logger.Config{
		Level: logLevel,
		File:  options.logFile,
	}); err != nil {
		log.Panic("consumer logger initialization failed", zap.Error(err))
	}

	version.LogVersionInfo("consumer")
	pauseBytes := configureMemoryLimit()

	tz := resolveTimezone(options.timezone)

	upstreamURI := parseRequiredURI(options.upstreamURI)
	sourceType := source.TypeOf(upstreamURI)
	consumerID := resolveConsumerID(options)

	replicaConfig := loadReplicaConfig(options.configFile, upstreamURI, options)
	codecConfig := newCodecConfig(upstreamURI, replicaConfig, options.schemaRegistryURI)
	codecConfig.TimeZone = tz
	logConsumerConfig(sourceType, consumerID, upstreamURI, options.downstreamURI, replicaConfig, codecConfig)

	reader := source.Open(ctx, source.Options{
		UpstreamURI:   upstreamURI,
		ConsumerID:    consumerID,
		ReplicaConfig: replicaConfig,
		CodecConfig:   codecConfig,
		FlushInterval: options.flushInterval,
		TLS: source.TLSOptions{
			CA:   options.ca,
			Cert: options.cert,
			Key:  options.key,
		},
		PulsarAuth: source.PulsarAuthOptions{
			TLSCertificatePath: options.authTLSCertificatePath,
			TLSPrivateKeyPath:  options.authTLSPrivateKeyPath,
		},
	})

	validator, _ := reader.(source.Validator)

	decoder := decode.NewGroup(ctx, decode.Options{
		CodecConfig:     codecConfig,
		ReplicaConfig:   replicaConfig,
		UpstreamURI:     upstreamURI,
		UpstreamTiDBDSN: options.upstreamTiDBDSN,
		Validator:       validator,
	})

	canFastFlush := buildFastFlushMatcher(sourceType, reader.Partitions(), upstreamURI, codecConfig, replicaConfig)
	cond := conductor.New(reader, decoder.Schemas(), decoder, pauseBytes, canFastFlush)
	fastFlush := canFastFlush == nil || canFastFlush(nil, 0)
	log.Info("consumer fast flush configured",
		zap.Bool("fastFlush", fastFlush),
		zap.Bool("perTableFastFlush", canFastFlush != nil && fastFlush),
		zap.String("sourceType", string(sourceType)),
		zap.Int32("partitions", reader.Partitions()),
		zap.String("protocol", codecConfig.Protocol.String()),
		zap.Int64("pausePendingBytes", pauseBytes),
		zap.Int64("resumePendingBytes", pauseBytes/2))

	w := writer.New(ctx, options.downstreamURI, replicaConfig)
	decoder.SetDurableCheckpoint(w.Checkpoint)

	c := &consumer{
		reader:    reader,
		decoder:   decoder,
		conductor: cond,
		writer:    w,
	}
	return c
}

func (c *consumer) start(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		return c.readSource(ctx)
	})

	g.Go(func() error {
		return c.decoder.Run(ctx)
	})

	g.Go(func() error {
		return c.conductor.Start(ctx, c.decoder.Output(), c.writer)
	})

	g.Go(func() error {
		return c.writer.Start(ctx)
	})

	err := g.Wait()
	c.reader.Close()
	c.decoder.Close()
	return err
}

func (c *consumer) readSource(ctx context.Context) error {
	for {
		payloads, err := c.reader.Read(ctx)
		if err != nil {
			return err
		}

		if err := c.decoder.Add(ctx, payloads); err != nil {
			return err
		}
	}
}

func resolveTimezone(raw string) *time.Location {
	timezone := cmp.Or(strings.TrimSpace(raw), "System")
	tz, err := util.GetTimezone(timezone)
	if err != nil {
		log.Panic("consumer timezone parsing failed", zap.String("tz", timezone), zap.Error(err))
	}
	serverCfg := config.GetGlobalServerConfig().Clone()
	serverCfg.TZ = timezone
	config.StoreGlobalServerConfig(serverCfg)
	return tz
}

func resolveConsumerID(opts *options) string {
	if id := cmp.Or(strings.TrimSpace(opts.consumerID), strings.TrimSpace(opts.consumerGroupID)); id != "" {
		return id
	}
	return "consumer_" + uuid.New().String()
}

func pacerPauseBytes(goMemLimit int64) int64 {
	if goMemLimit <= 0 || goMemLimit == math.MaxInt64 {
		return 1 << 30
	}
	return min(int64(1<<30), max(int64(64<<20), goMemLimit/4))
}

func configureMemoryLimit() int64 {
	if existing := debug.SetMemoryLimit(-1); existing != math.MaxInt64 {
		return pacerPauseBytes(existing)
	}
	total, err := util.GetMemoryLimit()
	if err != nil || total == 0 {
		return pacerPauseBytes(0)
	}
	limit := int64(float64(total) * memoryLimitRatio)
	if limit <= 0 {
		return pacerPauseBytes(0)
	}
	debug.SetMemoryLimit(limit)
	log.Info("consumer memory limit configured",
		zap.Uint64("totalMemoryBytes", total),
		zap.Int64("goMemLimitBytes", limit))
	return pacerPauseBytes(limit)
}

func hasSplittingKafkaDispatchRule(replicaConfig *config.ReplicaConfig) bool {
	for _, rule := range replicaConfig.Sink.DispatchRules {
		if rule.IndexName != "" || len(rule.Columns) > 0 {
			return true
		}
		switch strings.ToLower(rule.PartitionRule) {
		case "", "default", "table":
		default:
			return true
		}
	}
	return false
}

func hasSecondaryUniqueKey(info *common.TableInfo) bool {
	hasPK := info.HasPrimaryKey()
	uniqueCount := 0
	for _, idx := range info.GetIndices() {
		if !idx.Unique {
			continue
		}
		if hasPK && !idx.Primary {
			return true
		}
		uniqueCount++
		if uniqueCount > 1 {
			return true
		}
	}
	return false
}

type cachedFastFlush struct {
	info    *common.TableInfo
	allowed bool
}

func buildFastFlushMatcher(
	sourceType source.Kind,
	partitions int32,
	upstreamURI *url.URL,
	codecConfig *codecCommon.Config,
	replicaConfig *config.ReplicaConfig,
) func(info *common.TableInfo, partition int32) bool {
	switch sourceType {
	case source.KindStorage:
		return nil
	case source.KindKafka:
		if partitions == 1 {
			return nil
		}
	default:
		// Pulsar sends DDLs unkeyed round-robin to an arbitrary partition.
		return func(*common.TableInfo, int32) bool {
			return false
		}
	}

	partitionZero := config.ResolveDDLDispatchRule(codecConfig.Protocol, replicaConfig.Sink.DDLDispatchRule) == config.DDLDispatchRulePartitionZero
	hasSplit := hasSplittingKafkaDispatchRule(replicaConfig)
	if !partitionZero && !hasSplit {
		return nil
	}
	if !hasSplit {
		return func(info *common.TableInfo, part int32) bool {
			return info == nil || part == 0
		}
	}

	topic := strings.Trim(upstreamURI.Path, "/")
	isAvroLike := codecConfig.Protocol == config.ProtocolAvro || codecConfig.Protocol == config.ProtocolDebeziumAvro
	router, err := eventrouter.NewEventRouter(replicaConfig.Sink, util.GetOrZero(replicaConfig.CaseSensitive), topic, false, isAvroLike)
	if err != nil {
		log.Panic("consumer event routing configuration is invalid", zap.Error(err))
	}
	outputRawChangeEvent := replicaConfig.Sink.KafkaConfig.GetOutputRawChangeEvent()

	var (
		lastInfo    *common.TableInfo
		lastAllowed bool
		cache       = make(map[int64]cachedFastFlush)
	)
	return func(info *common.TableInfo, part int32) bool {
		if info == nil {
			return true
		}
		if partitionZero && part != 0 {
			return false
		}
		if info == lastInfo {
			return lastAllowed
		}
		tableID := info.TableName.TableID
		if tableID != 0 {
			if entry, ok := cache[tableID]; ok && entry.info == info {
				lastInfo, lastAllowed = info, entry.allowed
				return entry.allowed
			}
		}

		var allowed bool
		switch g := router.GetPartitionGenerator(info.GetSchemaName(), info.GetTableName()).(type) {
		case *partition.TablePartitionGenerator:
			allowed = true
		case *partition.IndexValuePartitionGenerator:
			allowed = !partitionZero && !outputRawChangeEvent && g.IndexName == "" && !hasSecondaryUniqueKey(info)
		default:
			allowed = false
		}

		if tableID != 0 {
			cache[tableID] = cachedFastFlush{info: info, allowed: allowed}
		}
		lastInfo, lastAllowed = info, allowed
		return allowed
	}
}
