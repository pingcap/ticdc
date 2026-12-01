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
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/logger"
	"github.com/pingcap/ticdc/pkg/util"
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

	timezone := strings.TrimSpace(options.timezone)
	if timezone == "" {
		timezone = "System"
	}
	tz, err := util.GetTimezone(timezone)
	if err != nil {
		log.Panic("consumer timezone parsing failed", zap.String("tz", timezone), zap.Error(err))
	}
	serverCfg := config.GetGlobalServerConfig().Clone()
	serverCfg.TZ = timezone
	config.StoreGlobalServerConfig(serverCfg)

	upstreamURI := parseRequiredURI(options.upstreamURI)
	applyUpstreamURIOptions(upstreamURI, options)
	sourceType := source.TypeOf(upstreamURI)
	consumerID := options.consumerID
	if strings.TrimSpace(consumerID) == "" {
		consumerID = options.consumerGroupID
	}
	if strings.TrimSpace(consumerID) == "" {
		consumerID = "consumer_" + uuid.NewString()
	}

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
	})

	var validator source.Validator
	if v, ok := reader.(source.Validator); ok {
		validator = v
	}

	decoder := decode.NewGroup(ctx, decode.Options{
		CodecConfig:     codecConfig,
		ReplicaConfig:   replicaConfig,
		UpstreamURI:     upstreamURI,
		UpstreamTiDBDSN: options.upstreamTiDBDSN,
		Validator:       validator,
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

func applyUpstreamURIOptions(upstreamURI *url.URL, opts *options) {
	uriParams := []struct {
		key   string
		value string
	}{
		// Kafka and Pulsar TLS transport credentials.
		{"ca", opts.ca},
		{"cert", opts.cert},
		{"key", opts.key},

		// Pulsar mTLS and OAuth2 client authentication.
		{"auth-tls-certificate-path", opts.authTLSCertificatePath},
		{"auth-tls-private-key-path", opts.authTLSPrivateKeyPath},
		{"oauth2-private-key", opts.oauth2PrivateKey},
		{"oauth2-issuer-url", opts.oauth2IssuerURL},
		{"oauth2-client-id", opts.oauth2ClientID},
		{"oauth2-scope", opts.oauth2Scope},
		{"oauth2-audience", opts.oauth2Audience},
	}

	query := upstreamURI.Query()
	changed := false
	for _, param := range uriParams {
		if param.value != "" && query.Get(param.key) == "" {
			query.Set(param.key, param.value)
			changed = true
		}
	}
	if changed {
		upstreamURI.RawQuery = query.Encode()
	}
}
