// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"

	"github.com/pingcap/ticdc/downstreamadapter/sink"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/writelease"
)

func newStorageWriter(
	ctx context.Context, cfg *config.ChangefeedConfig, keyspaceID uint32,
	gate *writelease.Gate, statistics *metrics.SnapshotStatistics,
) (*Writer, error) {
	snapshotSinkCfg := *cfg
	// Concurrent ranges and retries use independent dispatcher IDs. Include those
	// IDs in storage filenames so their successful writes cannot overwrite each
	// other, without changing the configuration used by incremental replication.
	snapshotSinkCfg.EnableTableAcrossNodes = true
	zone, err := util.GetTimezone(cfg.TimeZone)
	if err != nil {
		return nil, err
	}
	sk, err := sink.New(ctx, &snapshotSinkCfg, cfg.ChangefeedID, keyspaceID)
	if err != nil {
		return nil, protocol.Invalid("cannot initialize snapshot storage (%T)", err)
	}
	sk.SetWriteGate(gate)
	return newWriter(ctx, []snapshotOutput{storageOutput{sk}}, cfg.Snapshot, cfg.Epoch, statistics, zone), nil
}
