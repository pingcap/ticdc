// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"net/url"

	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/kafka"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/util"
)

func Validate(cfg *config.ChangefeedConfig) error {
	if cfg.Snapshot == nil {
		return protocol.Invalid("missing snapshot configuration")
	}
	if err := cfg.Snapshot.ValidateRuntime(); err != nil {
		return err
	}
	if cfg.Snapshot.BackupURI == "" || (cfg.Snapshot.BackupDigest != "" && len(cfg.Snapshot.BackupDigest) != 64) {
		return protocol.Invalid("snapshot requires a backup URI and, for pre-packed input, a SHA256 digest")
	}
	uri, err := url.Parse(cfg.SinkURI)
	if err != nil {
		return protocol.Wrap(util.MaskSensitiveDataInURLError(err))
	}
	switch uri.Scheme {
	case config.KafkaScheme, config.KafkaSSLScheme:
		options := kafka.NewOptions()
		if err = options.Apply(cfg.ChangefeedID, uri, cfg.SinkConfig); err != nil {
			return err
		}
		if options.RequiredAcks == kafka.NoResponse {
			return protocol.Invalid("snapshot requires Kafka acknowledgements")
		}
	case config.MySQLScheme, config.MySQLSSLScheme, config.TiDBScheme, config.TiDBSSLScheme:
		if cfg.BDRMode || cfg.EnableActiveActive {
			return protocol.Invalid("snapshot SQL supports ordinary one-way replication")
		}
		if cfg.SinkConfig != nil {
			if len(cfg.SinkConfig.ColumnSelectors) != 0 {
				return protocol.Invalid("snapshot SQL does not support column selectors")
			}
			for _, rule := range cfg.SinkConfig.DispatchRules {
				if rule != nil && (rule.TargetSchema != "" || rule.TargetTable != "") {
					return protocol.Invalid("snapshot SQL does not support table routing")
				}
			}
		}
	case config.S3Scheme, config.FileScheme, config.GCSScheme, config.GSScheme, config.AzblobScheme, config.AzureScheme:
	default:
		return protocol.Invalid("snapshot supports TiDB, Kafka and cloud storage sinks")
	}
	if cfg.Consistent != nil && util.GetOrZero(cfg.Consistent.Level) != "none" && util.GetOrZero(cfg.Consistent.Level) != "" {
		return protocol.Invalid("snapshot does not support redo")
	}
	if cfg.Filter != nil && len(cfg.Filter.EventFilters) > 0 {
		return protocol.Invalid("snapshot does not support event filters")
	}
	return nil
}
