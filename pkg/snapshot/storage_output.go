// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"net/url"

	"github.com/pingcap/ticdc/downstreamadapter/sink/cloudstorage"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/writelease"
)

func newStorageWriter(
	ctx context.Context, cfg *config.ChangefeedConfig, keyspaceID uint32,
	gate *writelease.Gate, statistics *metrics.SnapshotStatistics,
) (*Writer, error) {
	uri, err := url.Parse(cfg.SinkURI)
	if err != nil {
		return nil, protocol.Invalid("invalid snapshot storage URI")
	}
	zone, err := util.GetTimezone(cfg.TimeZone)
	if err != nil {
		return nil, err
	}
	// Dispatcher-scoped files keep parallel ranges and retries independent.
	sk, err := cloudstorage.New(ctx, cfg.ChangefeedID, uri, cfg.SinkConfig, cfg.CaseSensitive, true, nil, keyspaceID)
	if err != nil {
		return nil, protocol.Invalid("cannot initialize snapshot storage (%T)", err)
	}
	sk.SetWriteGate(gate)
	writer := newWriter(ctx, []snapshotOutput{storageOutput{sk}}, cfg.Snapshot, cfg.Epoch, statistics, zone)
	writer.publishSchema = func(ctx context.Context, ddls []bootstrap.InitialDDL) error {
		for _, ddl := range ddls {
			if err := sk.WriteSnapshotDDL(ctx, ddl.Event, ddl.PhysicalIDs); err != nil {
				return protocol.Invalid("cannot write snapshot schema file (%T)", err)
			}
		}
		return nil
	}
	return writer, nil
}
