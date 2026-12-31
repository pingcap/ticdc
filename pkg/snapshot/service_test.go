// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/stretchr/testify/require"
)

func TestSnapshotValidationStopsAtCommit(t *testing.T) {
	repo := NewMockRepository(gomock.NewController(t))
	id := common.NewChangeFeedIDWithName("resume", common.DefaultKeyspaceName)
	cfg := &config.ChangefeedConfig{
		ChangefeedID: id, Epoch: 7, StartTS: 42, SinkURI: "tidb://db",
		Snapshot: &protocol.Config{BackupURI: "s3://bucket/data.packed.meta"},
		Filter:   &config.FilterConfig{IgnoreTxnStartTs: []uint64{101}},
	}
	s := NewService("new", repo, nil)
	for _, state := range []*protocol.State{nil, {SnapshotTS: 42, Phase: "APPLYING"}} {
		repo.EXPECT().LoadSnapshot(gomock.Any(), id, cfg.Epoch).Return(state, nil)
		require.ErrorContains(t, s.Bootstrap(t.Context(), cfg, 1), "ignore-txn-start-ts")
	}
	committed := &protocol.State{SnapshotTS: 42, Phase: "SNAPSHOT_COMMITTED"}
	repo.EXPECT().LoadSnapshot(gomock.Any(), id, cfg.Epoch).Return(committed, nil)
	require.NoError(t, s.Bootstrap(t.Context(), cfg, 1))
	require.Empty(t, s.jobs)
}

func TestMaintainerBindsLocallyBeforeStarting(t *testing.T) {
	repo := NewMockRepository(gomock.NewController(t))
	id := common.NewChangeFeedIDWithName("move", common.DefaultKeyspaceName)
	cfg := &config.ChangefeedConfig{ChangefeedID: id, Epoch: 7, StartTS: 42, SinkURI: "file:///unused", Snapshot: &protocol.Config{BackupURI: "backup"}}
	state := &protocol.State{Executor: "old", SnapshotTS: 42, InputDigest: "frozen", TargetPreparationStarted: true, Applied: 2, PlanRef: protocol.ObjectRef{URI: "old"}}
	repo.EXPECT().LoadSnapshot(gomock.Any(), id, uint64(7)).Return(state, nil)
	repo.EXPECT().Bind(gomock.Any(), id, uint64(7), gomock.Any(), "old").Return(protocol.Invalid("fenced"))
	s := NewService("new", repo, nil)
	require.ErrorContains(t, s.Bootstrap(t.Context(), cfg, 1), "fenced")
	require.Equal(t, "new", state.Executor)
	require.Empty(t, state.PlanRef)
	require.Zero(t, state.Applied)
	require.True(t, state.TargetPreparationStarted)
	require.Equal(t, "frozen", state.InputDigest)
	require.Empty(t, s.jobs)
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
	cfg.Snapshot.BackupURI = "s3://bucket/prefix/100000.packed.meta"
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

func TestMaintainerHandoffWaitsForDrain(t *testing.T) {
	repo := NewMockRepository(gomock.NewController(t))
	id := common.NewChangeFeedIDWithName("handoff", common.DefaultKeyspaceName)
	service := NewService("local", repo, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	started, stopping := make(chan uint64, 2), make(chan uint64, 2)
	release := make(chan struct{})
	// Pause an in-flight metadata read to expose the interval between
	// cancellation and the prior execution releasing its resources.
	repo.EXPECT().LoadSnapshot(gomock.Any(), id, gomock.Any()).DoAndReturn(func(request context.Context, _ common.ChangeFeedID, epoch uint64) (*protocol.State, error) {
		started <- epoch
		<-request.Done()
		stopping <- epoch
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, protocol.Wrap(request.Err())
	}).Times(2)
	start := func(epoch uint64) <-chan error {
		cfg := &config.ChangefeedConfig{ChangefeedID: id, Epoch: epoch, StartTS: 42, SinkURI: "file:///unused", Snapshot: &protocol.Config{BackupURI: "backup"}}
		done := make(chan error, 1)
		go func() { done <- service.Bootstrap(ctx, cfg, 1) }()
		return done
	}
	expect := func(ch <-chan uint64, epoch uint64) {
		t.Helper()
		select {
		case got := <-ch:
			require.Equal(t, epoch, got)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	first := start(1)
	expect(started, 1)
	second := start(2)
	expect(stopping, 1)
	require.Empty(t, started)
	release <- struct{}{}
	require.ErrorIs(t, <-first, context.Canceled)
	expect(started, 2)
	require.ErrorContains(t, <-start(1), "stale snapshot owner")
	closed := make(chan error, 1)
	go func() { closed <- service.Close(ctx) }()
	expect(stopping, 2)
	require.Empty(t, closed)
	close(release)
	require.ErrorIs(t, <-second, context.Canceled)
	require.NoError(t, <-closed)
	require.ErrorContains(t, <-start(3), "service stopped")
	require.Empty(t, service.jobs)
}

func TestSnapshotStopWaitsForCurrentExecutor(t *testing.T) {
	id := common.NewChangeFeedIDWithName("stop", common.DefaultKeyspaceName)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	repo := NewMockRepository(gomock.NewController(t))
	s := NewService("local", repo, nil)
	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	repo.EXPECT().LoadSnapshot(gomock.Any(), id, uint64(2)).DoAndReturn(func(request context.Context, _ common.ChangeFeedID, _ uint64) (*protocol.State, error) {
		entered <- request
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, protocol.Wrap(request.Err())
	})
	cfg := &config.ChangefeedConfig{ChangefeedID: id, Epoch: 2, StartTS: 42, SinkURI: "file:///unused", Snapshot: &protocol.Config{BackupURI: "backup"}}
	previous := config.GetGlobalServerConfig()
	server := *previous
	server.DataDir = t.TempDir()
	config.StoreGlobalServerConfig(&server)
	t.Cleanup(func() { config.StoreGlobalServerConfig(previous) })
	dir := snapshotDir(server.DataDir, id)
	artifacts := filepath.Join(dir, "cdc", "job", "tasks")
	require.NoError(t, os.MkdirAll(artifacts, 0o700))
	done := make(chan error, 1)
	go func() { done <- s.Bootstrap(ctx, cfg, 1) }()
	var job context.Context
	select {
	case job = <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.True(t, s.TryStop(id, 1, true))
	require.DirExists(t, artifacts)
	require.NoError(t, job.Err())
	require.False(t, s.TryStop(id, 2, true))
	require.DirExists(t, artifacts)
	require.ErrorIs(t, job.Err(), context.Canceled)
	close(release)
	require.ErrorIs(t, <-done, context.Canceled)
	require.True(t, s.TryStop(id, 2, false))
	require.DirExists(t, artifacts)
	require.True(t, s.TryStop(id, 2, true))
	require.NoDirExists(t, dir)
	require.True(t, s.TryStop(id, 2, true))
	require.Empty(t, s.jobs)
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
