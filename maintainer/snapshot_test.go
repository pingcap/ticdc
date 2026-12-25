// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package maintainer

import (
	"context"
	"fmt"
	"testing"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/server/watcher"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"
)

func TestSnapshotMaintainerCanStopBeforeDispatcherBootstrap(t *testing.T) {
	for _, cascade := range []bool{false, true} {
		t.Run(fmt.Sprint(cascade), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg := config.GetDefaultReplicaConfig()
			cfg.Snapshot = &protocol.Config{}
			m := &Maintainer{nodeManager: watcher.NewNodeManager(nil, nil), removed: atomic.NewBool(false), ctx: ctx, cancel: cancel, changefeedID: common.NewChangeFeedIDWithName("snapshot-stop", common.DefaultKeyspaceName), info: &config.ChangeFeedInfo{Config: cfg}, snapshotRunning: true}
			maintainerGauge.WithLabelValues(m.changefeedID.Keyspace(), m.changefeedID.Name()).Inc()
			defer maintainerGauge.DeleteLabelValues(m.changefeedID.Keyspace(), m.changefeedID.Name())
			m.onRemoveMaintainer(cascade, false)
			require.True(t, m.removed.Load())
			require.True(t, m.removing.Load())
			require.Equal(t, int32(heartbeatpb.ComponentState_Stopped), m.scheduleState.Load())
			require.ErrorIs(t, ctx.Err(), context.Canceled)
		})
	}
}
