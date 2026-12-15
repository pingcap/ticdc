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
	"runtime/debug"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/conductor"
	"github.com/pingcap/ticdc/cmd/consumer/decode"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/cmd/consumer/writer"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/logger"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/version"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const memoryLimitRatio = 0.8

type consumer struct {
	reader          source.Reader
	decoder         *decode.Group
	conductor       *conductor.Conductor
	writer          *writer.Writer
	httpAddr        string
	enableProfiling bool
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

	fastFlush := conductor.NewFastFlushPolicy(sourceType, reader, codecConfig.Protocol, replicaConfig)
	cond := conductor.New(reader, decoder, pauseBytes, fastFlush)
	log.Info("consumer fast flush configured",
		zap.Bool("fastFlush", fastFlush.AllowDDL()),
		zap.Bool("perTableFastFlush", fastFlush != nil && fastFlush.AllowDDL()),
		zap.String("sourceType", string(sourceType)),
		zap.Int32("partitions", reader.Partitions()),
		zap.String("protocol", codecConfig.Protocol.String()),
		zap.Int64("pausePendingBytes", pauseBytes),
		zap.Int64("resumePendingBytes", pauseBytes/2))

	w := writer.New(ctx, options.downstreamURI, replicaConfig)
	decoder.SetDurableCheckpoint(w.Checkpoint)

	c := &consumer{
		reader:          reader,
		decoder:         decoder,
		conductor:       cond,
		writer:          w,
		httpAddr:        strings.TrimSpace(options.addr),
		enableProfiling: options.enableProfiling,
	}
	return c
}

func (c *consumer) start(ctx context.Context) error {
	defer c.decoder.Close()
	defer c.reader.Close()

	var serveHTTP func() error
	if c.httpAddr != "" {
		var err error
		_, serveHTTP, err = startHTTPServer(ctx, c.httpAddr, c.enableProfiling, c.conductor.Checkpoint)
		if err != nil {
			return err
		}
	}

	g, ctx := errgroup.WithContext(ctx)
	if serveHTTP != nil {
		g.Go(serveHTTP)
	}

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

	return g.Wait()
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

func configureMemoryLimit() int64 {
	if existing := debug.SetMemoryLimit(-1); existing != math.MaxInt64 {
		return min(int64(1<<30), max(int64(64<<20), existing/4))
	}
	total, err := util.GetMemoryLimit()
	if err != nil || total == 0 {
		return 1 << 30
	}
	limit := int64(float64(total) * memoryLimitRatio)
	if limit <= 0 {
		return 1 << 30
	}
	debug.SetMemoryLimit(limit)
	log.Info("consumer memory limit configured",
		zap.Uint64("totalMemoryBytes", total),
		zap.Int64("goMemLimitBytes", limit))
	return min(int64(1<<30), max(int64(64<<20), limit/4))
}
