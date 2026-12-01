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
	"path/filepath"
	"syscall"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/spf13/cobra"
	"go.uber.org/zap"
)

const profileAddress = "127.0.0.1:6060"

type options struct {
	upstreamURI       string
	downstreamURI     string
	configFile        string
	consumerID        string
	logFile           string
	logLevel          string
	consumerGroupID   string
	schemaRegistryURI string
	upstreamTiDBDSN   string
	enableProfiling   bool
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
	flags.StringVar(&options.upstreamURI, "upstream-uri", "", "Kafka, Pulsar, or Storage source URI")
	flags.StringVar(&options.downstreamURI, "downstream-uri", "", "downstream sink URI")
	flags.StringVar(&options.configFile, "config", "", "consumer configuration file")
	flags.StringVar(&options.consumerID, "consumer-id", "",
		"Kafka group ID or Pulsar subscription name (random if omitted)")
	flags.StringVar(&options.logFile, "log-file", defaultLogFileName(), "log file path")
	flags.BoolVar(&options.enableProfiling, "enable-profiling", false, "enable pprof on "+profileAddress)

	// Legacy CLI flags kept hidden so copied legacy consumer names work on older branches.
	var ignored string
	flags.StringVar(&options.logLevel, "log-level", "info", "log level")
	flags.StringVar(&options.consumerGroupID, "consumer-group-id", "", "legacy alias for --consumer-id")
	flags.StringVar(&options.schemaRegistryURI, "schema-registry-uri", "", "legacy schema registry URI")
	flags.StringVar(&options.upstreamTiDBDSN, "upstream-tidb-dsn", "", "legacy upstream TiDB DSN")
	legacyStringFlags := []string{
		"log-level",
		"consumer-group-id",
		"schema-registry-uri",
		"upstream-tidb-dsn",
		"tz",
		"ca",
		"cert",
		"key",
		"flush-interval",
		"file-index-width",
		"oauth2-private-key",
		"oauth2-issuer-url",
		"oauth2-client-id",
		"oauth2-scope",
		"oauth2-audience",
		"auth-tls-certificate-path",
		"auth-tls-private-key-path",
	}
	for _, name := range legacyStringFlags[4:] {
		flags.StringVar(&ignored, name, "", "legacy compatibility flag (ignored)")
	}
	for _, name := range legacyStringFlags {
		_ = flags.MarkHidden(name)
	}

	return command
}

func defaultLogFileName() string {
	base := filepath.Base(os.Args[0])
	if base == "" || base == "." || base == string(filepath.Separator) {
		return "cdc_consumer.log"
	}
	return base + ".log"
}
