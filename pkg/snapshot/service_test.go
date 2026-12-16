// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/messaging"
	messagingmock "github.com/pingcap/ticdc/pkg/messaging/mock"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/stretchr/testify/require"
)

func TestRemoteStatusKeepsOriginalExecutorAfterMaintainerMove(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprint(failed), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			repo := NewMockRepository(ctrl)
			nodes := NewMockNodes(ctrl)
			a := &node.Info{ID: "executor", AdvertiseAddr: "original:8300"}
			b := &node.Info{ID: "maintainer", AdvertiseAddr: "new:8300"}
			id := common.NewChangeFeedIDWithName("remote", common.DefaultKeyspaceName)
			repo.EXPECT().LoadSnapshot(gomock.Any(), id, uint64(7)).Return(&protocol.State{Executor: a.AdvertiseAddr, Phase: "APPLYING"}, nil)
			nodes.EXPECT().GetAliveNodes().Return(map[node.ID]*node.Info{a.ID: a, b.ID: b})
			ma := messagingmock.NewMockMessageCenter(ctrl)
			mb := messagingmock.NewMockMessageCenter(ctrl)
			for _, mc := range []*messagingmock.MockMessageCenter{ma, mb} {
				mc.EXPECT().RegisterHandler(controlTopic, gomock.Any())
				mc.EXPECT().DeRegisterHandler(controlTopic)
			}
			sa := NewService(context.Background(), a, nodes, repo, ma, nil)
			sb := NewService(context.Background(), b, nodes, repo, mb, nil)
			defer sa.Close(context.Background())
			defer sb.Close(context.Background())
			done := make(chan struct{})
			close(done)
			j := &execution{epoch: 7, cancel: func() {}, done: done}
			if failed {
				j.err = protocol.Invalid("CSE retries exhausted")
			}
			sa.jobs[id] = j
			mb.EXPECT().SendCommand(gomock.Any()).DoAndReturn(func(m *messaging.TargetMessage) error {
				require.Equal(t, a.ID, m.To)
				m.From = b.ID
				return sa.handle(context.Background(), m)
			})
			ma.EXPECT().SendCommand(gomock.Any()).DoAndReturn(func(m *messaging.TargetMessage) error {
				require.Equal(t, b.ID, m.To)
				m.From = a.ID
				return sb.handle(context.Background(), m)
			})
			cfg := &config.ChangefeedConfig{ChangefeedID: id, Epoch: 7, StartTS: 42, SinkURI: "file:///unused", Snapshot: &protocol.Config{BackupURI: "existing", BackupDigest: strings.Repeat("0", 64)}}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := sb.Bootstrap(ctx, cfg, 1)
			if failed {
				require.ErrorContains(t, err, "CSE retries exhausted")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

type borrowedStorage struct {
	kv.Storage
	closed bool
}

func (s *borrowedStorage) Close() error { s.closed = true; return nil }
func TestSchemaFreezeDoesNotCloseServerStorage(t *testing.T) {
	storage := &borrowedStorage{}
	calls := 0
	service := &Service{storage: func(context.Context, string) (kv.Storage, error) { calls++; return storage, nil }}
	cfg := &config.ChangefeedConfig{Filter: &config.FilterConfig{Rules: []string{"invalid-filter-pattern"}}}
	_, _, err := service.freezeSchema(context.Background(), cfg)
	require.Error(t, err)
	require.Equal(t, 1, calls)
	require.False(t, storage.closed)
}

func TestSnapshotBackupSelection(t *testing.T) {
	cfg := &config.ChangefeedConfig{SinkURI: "file:///unused", Snapshot: &protocol.Config{}}
	require.Error(t, Validate(cfg))
	cfg.Snapshot.BackupURI = "s3://bucket/prefix/backup/20261201/120000.meta"
	require.NoError(t, Validate(cfg))
	cfg.Snapshot.BackupDigest = "truncated"
	require.Error(t, Validate(cfg))
	cfg.Snapshot.BackupDigest = protocol.Digest(nil)
	require.NoError(t, Validate(cfg))
}

func TestSnapshotDestinationIdentity(t *testing.T) {
	a := destinationIdentity("tidb://user:old@db:4000/?time-zone=UTC")
	require.Equal(t, a, destinationIdentity("tidb://user:new@db:4000/?time-zone=UTC"))
	require.NotEqual(t, a, destinationIdentity("tidb://user:old@other:4000/?time-zone=UTC"))
	require.NotEqual(t, a, destinationIdentity("tidb://user:old@db:4000/?time-zone=SYSTEM"))
}

func TestSnapshotStopWaitsForCurrentExecutor(t *testing.T) {
	id := common.NewChangeFeedIDWithName("stop", common.DefaultKeyspaceName)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	j := &execution{epoch: 2, cancel: cancel, done: make(chan struct{})}
	s := &Service{jobs: map[common.ChangeFeedID]*execution{id: j}}
	previous := config.GetGlobalServerConfig()
	server := *previous
	server.DataDir = t.TempDir()
	config.StoreGlobalServerConfig(&server)
	t.Cleanup(func() { config.StoreGlobalServerConfig(previous) })
	dir := snapshotDir(server.DataDir, id)
	pack := filepath.Join(dir, "br", "job", "prepare")
	require.NoError(t, os.MkdirAll(pack, 0o700))
	require.True(t, s.TryStop(id, 1, true))
	require.DirExists(t, pack)
	require.NoError(t, ctx.Err())
	require.False(t, s.TryStop(id, 2, true))
	require.DirExists(t, pack)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	close(j.done)
	require.True(t, s.TryStop(id, 2, false))
	require.DirExists(t, pack)
	require.True(t, s.TryStop(id, 2, true))
	require.NoDirExists(t, dir)
	require.True(t, s.TryStop(id, 2, true))
	require.Empty(t, s.jobs)
	require.Error(t, s.handle(t.Context(), &messaging.TargetMessage{}))
}

func TestSnapshotRejectsUnsupportedSettings(t *testing.T) {
	cfg := &config.ChangefeedConfig{Snapshot: &protocol.Config{BackupURI: "backup"}, SinkURI: "tidb://db?dry-run=true"}
	require.ErrorContains(t, Validate(cfg), "dry-run")
	cfg.SinkURI = "file:///tmp/snapshot"
	cfg.Filter = &config.FilterConfig{IgnoreTxnStartTs: []uint64{42}}
	require.ErrorContains(t, Validate(cfg), "ignore-txn-start-ts")
	cfg.Filter = nil
	cfg.SinkConfig = &config.SinkConfig{DispatchRules: []*config.DispatchRule{{TargetTable: "other"}}}
	require.ErrorContains(t, Validate(cfg), "routing")
	cfg.SinkURI = "kafka://broker/topic"
	wire := "simple"
	cfg.SinkConfig = &config.SinkConfig{Protocol: &wire}
	require.ErrorContains(t, Validate(cfg), "protocol")
}
