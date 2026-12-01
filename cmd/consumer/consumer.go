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
	"context"
	"net/url"
	"strings"

	"github.com/google/uuid"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/conductor"
	"github.com/pingcap/ticdc/cmd/consumer/decode"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/cmd/consumer/writer"
	"github.com/pingcap/ticdc/pkg/logger"
	"github.com/pingcap/ticdc/pkg/version"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

type consumer struct {
	reader    source.Reader
	decoder   *decode.Group
	conductor *conductor.Conductor
	writer    *writer.Writer
}

func newConsumer(ctx context.Context, options *options) *consumer {
	logLevel := strings.TrimSpace(options.logLevel)
	if logLevel == "" {
		logLevel = "info"
	}
	if err := logger.InitLogger(&logger.Config{
		Level: logLevel,
		File:  options.logFile,
	}); err != nil {
		log.Panic("consumer logger initialization failed", zap.Error(err))
	}

	version.LogVersionInfo("consumer")

	upstreamURI := parseRequiredURI(options.upstreamURI)
	applyLegacyFlags(upstreamURI, options)
	sourceType := source.TypeOf(upstreamURI)
	consumerID := options.consumerID
	if strings.TrimSpace(consumerID) == "" {
		consumerID = options.consumerGroupID
	}
	if strings.TrimSpace(consumerID) == "" {
		consumerID = "consumer_" + uuid.NewString()
	}

	replicaConfig := loadReplicaConfig(options.configFile, upstreamURI)
	codecConfig := newCodecConfig(upstreamURI, replicaConfig)
	logConsumerConfig(sourceType, consumerID, upstreamURI, options.downstreamURI, replicaConfig, codecConfig)

	reader := source.Open(ctx, source.Options{
		UpstreamURI:   upstreamURI,
		ConsumerID:    consumerID,
		ReplicaConfig: replicaConfig,
		CodecConfig:   codecConfig,
	})

	var validator source.Validator
	if v, ok := reader.(source.Validator); ok {
		validator = v
	}

	decoder := decode.NewGroup(ctx, decode.Options{
		CodecConfig:   codecConfig,
		ReplicaConfig: replicaConfig,
		UpstreamURI:   upstreamURI,
		Validator:     validator,
	})

	c := &consumer{
		reader:    reader,
		decoder:   decoder,
		conductor: conductor.New(reader, decoder.Schemas(), decoder),
		writer:    writer.New(ctx, options.downstreamURI, replicaConfig),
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

func applyLegacyFlags(upstreamURI *url.URL, opts *options) {
	query := upstreamURI.Query()
	changed := false
	if opts.schemaRegistryURI != "" && query.Get("schema-registry") == "" {
		query.Set("schema-registry", opts.schemaRegistryURI)
		changed = true
	}
	if opts.upstreamTiDBDSN != "" && query.Get("upstream-tidb-dsn") == "" {
		query.Set("upstream-tidb-dsn", opts.upstreamTiDBDSN)
		changed = true
	}
	if changed {
		upstreamURI.RawQuery = query.Encode()
	}
}
