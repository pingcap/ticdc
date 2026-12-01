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
	"net/http"
	_ "net/http/pprof" //nolint:gosec // pprof is served on 127.0.0.1 only and gated by --enable-profiling.
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

const profileAddress = "127.0.0.1:6060"

type options struct {
	// Common options shared across Kafka, Pulsar, and Storage sources.
	upstreamURI     string
	downstreamURI   string
	configFile      string
	consumerID      string
	logFile         string
	logLevel        string
	timezone        string
	enableProfiling bool

	// Kafka options for consumer group, Avro/Debezium schema lookup, and upstream row lookup.
	consumerGroupID   string
	schemaRegistryURI string
	upstreamTiDBDSN   string

	// Transport TLS options shared by Kafka and Pulsar sources.
	ca   string
	cert string
	key  string

	// Pulsar authentication options for mTLS and OAuth2 connections.
	authTLSCertificatePath string
	authTLSPrivateKeyPath  string
	oauth2PrivateKey       string
	oauth2IssuerURL        string
	oauth2ClientID         string
	oauth2Scope            string
	oauth2Audience         string

	// Storage options for cloud storage scan cadence and DML file naming.
	flushInterval     time.Duration
	fileIndexWidth    int
	fileIndexWidthSet bool
}

func main() {
	os.Exit(run())
}

func run() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := newCommand().ExecuteContext(ctx); err != nil {
		if ctx.Err() != nil {
			return 0
		}

		log.Error("consumer command failed", zap.Error(err))
		return 1
	}

	return 0
}

func newCommand() *cobra.Command {
	options := &options{}
	command := &cobra.Command{
		Use:           "cdc_consumer",
		Short:         "Consume TiCDC events and write them to a downstream sink",
		SilenceErrors: true,
		SilenceUsage:  true,
		Args:          cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			ctx := command.Context()
			options.fileIndexWidthSet = command.Flags().Changed("file-index-width")
			if options.enableProfiling {
				server := &http.Server{
					Addr:              profileAddress,
					ReadHeaderTimeout: 5 * time.Second,
				}
				go func() {
					if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
						log.Warn("consumer profiling server failed", zap.Error(err))
					}
				}()
			}

			return newConsumer(ctx, options).start(ctx)
		},
	}

	command.SetFlagErrorFunc(func(_ *cobra.Command, err error) error {
		return errors.WrapError(errors.ErrInvalidReplicaConfig, err, "parse consumer flags")
	})

	flags := command.Flags()

	// Common options (Kafka, Pulsar, and Storage).
	flags.StringVar(&options.upstreamURI, "upstream-uri", "", "Kafka, Pulsar, or Storage source URI")
	flags.StringVar(&options.downstreamURI, "downstream-uri", "", "downstream sink URI")
	flags.StringVar(&options.configFile, "config", "", "consumer configuration file")
	flags.StringVar(&options.consumerID, "consumer-id", "",
		"Kafka group ID or Pulsar subscription name (random if omitted)")
	flags.StringVar(&options.logFile, "log-file", "cdc_consumer.log", "log file path")
	flags.StringVar(&options.logLevel, "log-level", "info", "log level")
	flags.StringVar(&options.timezone, "tz", "System", "consumer time zone")
	flags.BoolVar(&options.enableProfiling, "enable-profiling", false, "enable pprof on "+profileAddress)

	// Kafka options (consumer group, Avro schema registry, and handle-key-only / claim-check upstream lookup).
	flags.StringVar(&options.consumerGroupID, "consumer-group-id", "",
		"Kafka consumer group ID (alias for --consumer-id)")
	flags.StringVar(&options.schemaRegistryURI, "schema-registry-uri", "",
		"Kafka Avro/Debezium-Avro schema registry URI")
	flags.StringVar(&options.upstreamTiDBDSN, "upstream-tidb-dsn", "",
		"upstream TiDB DSN for Kafka handle-key-only, simple, and claim-check lookup")

	// Kafka and Pulsar TLS transport options.
	flags.StringVar(&options.ca, "ca", "", "CA certificate path for Kafka/Pulsar TLS")
	flags.StringVar(&options.cert, "cert", "", "client certificate path for Kafka/Pulsar TLS")
	flags.StringVar(&options.key, "key", "", "client private key path for Kafka/Pulsar TLS")

	// Pulsar authentication options (mTLS and OAuth2).
	flags.StringVar(&options.authTLSCertificatePath, "auth-tls-certificate-path", "",
		"Pulsar mTLS authentication certificate path")
	flags.StringVar(&options.authTLSPrivateKeyPath, "auth-tls-private-key-path", "",
		"Pulsar mTLS authentication private key path")
	flags.StringVar(&options.oauth2PrivateKey, "oauth2-private-key", "", "Pulsar OAuth2 private key path")
	flags.StringVar(&options.oauth2IssuerURL, "oauth2-issuer-url", "", "Pulsar OAuth2 issuer URL")
	flags.StringVar(&options.oauth2ClientID, "oauth2-client-id", "", "Pulsar OAuth2 client ID")
	flags.StringVar(&options.oauth2Scope, "oauth2-scope", "", "Pulsar OAuth2 scope")
	flags.StringVar(&options.oauth2Audience, "oauth2-audience", "", "Pulsar OAuth2 audience")

	// Storage options (scan interval and DML file index formatting).
	flags.DurationVar(&options.flushInterval, "flush-interval", 2*time.Second, "storage scan interval")
	flags.IntVar(&options.fileIndexWidth, "file-index-width",
		config.DefaultFileIndexWidth, "storage file index width")

	return command
}
