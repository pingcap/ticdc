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
// See the License for the specific language governing permissions and
// limitations under the License.

package coordinator

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/ticdc/coordinator/changefeed"
	"github.com/pingcap/ticdc/coordinator/gccleaner"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"go.uber.org/atomic"
	"golang.org/x/sync/semaphore"
)

type noopGCManager struct{}

var _ gc.Manager = noopGCManager{}

func (noopGCManager) TryUpdateServiceGCSafepoint(ctx context.Context, checkpointTs common.Ts) (bool, error) {
	return true, nil
}

func (noopGCManager) TryDeleteServiceGCSafepoint(ctx context.Context) error {
	return nil
}

func (noopGCManager) CheckStaleCheckpointTs(keyspaceID uint32, changefeedID common.ChangeFeedID, checkpointTs common.Ts) error {
	return nil
}

func (noopGCManager) ResolveKeyspaceGCScope(ctx context.Context, keyspaceID uint32) (uint32, error) {
	return keyspaceID, nil
}

func (noopGCManager) TryUpdateKeyspaceGCBarrier(ctx context.Context, scopeID uint32, keyspaces []common.KeyspaceMeta, checkpointTs common.Ts) (bool, error) {
	return true, nil
}

func (noopGCManager) RenewSharedGCBarrier(context.Context) error {
	return nil
}

func (noopGCManager) DeleteKeyspaceGCBarrier(ctx context.Context, scopeID uint32, keyspaces []common.KeyspaceMeta) error {
	return nil
}

type blockingPdClient struct {
	pd.Client

	startedOnce sync.Once
	undoStarted chan struct{}
	releaseUndo chan struct{}
}

func (c *blockingPdClient) markStarted() {
	c.startedOnce.Do(func() { close(c.undoStarted) })
}

func (c *blockingPdClient) UpdateServiceGCSafePoint(
	ctx context.Context, serviceID string, ttl int64, safePoint uint64,
) (uint64, error) {
	c.markStarted()
	select {
	case <-c.releaseUndo:
		return safePoint, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (c *blockingPdClient) GetGCStatesClient(keyspaceID uint32) pdgc.GCStatesClient {
	return &blockingGCStatesClient{parent: c}
}

func (c *blockingPdClient) GetMinServiceSafePointV2(ctx context.Context, keyspaceID uint32) (uint64, error) {
	return 0, nil
}

func (c *blockingPdClient) SetServiceSafePointV2(
	ctx context.Context, keyspaceID uint32, serviceID string, ttl int64, safePoint uint64,
) (uint64, error) {
	return safePoint, nil
}

func (c *blockingPdClient) DeleteServiceSafePointV2(
	ctx context.Context, keyspaceID uint32, serviceID string,
) (uint64, error) {
	c.markStarted()
	select {
	case <-c.releaseUndo:
		return 0, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

type blockingGCStatesClient struct {
	parent *blockingPdClient
}

func (c *blockingGCStatesClient) SetGCBarrier(
	ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration,
) (*pdgc.GCBarrierInfo, error) {
	return pdgc.NewGCBarrierInfo(barrierID, barrierTS, ttl, time.Now()), nil
}

func (c *blockingGCStatesClient) DeleteGCBarrier(ctx context.Context, barrierID string) (*pdgc.GCBarrierInfo, error) {
	c.parent.markStarted()
	select {
	case <-c.parent.releaseUndo:
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *blockingGCStatesClient) GetGCState(ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
	return pdgc.GCState{}, nil
}

func (c *blockingGCStatesClient) SetGlobalGCBarrier(
	ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration,
) (*pdgc.GlobalGCBarrierInfo, error) {
	return pdgc.NewGlobalGCBarrierInfo(barrierID, barrierTS, ttl, time.Now()), nil
}

func (c *blockingGCStatesClient) DeleteGlobalGCBarrier(
	ctx context.Context, barrierID string,
) (*pdgc.GlobalGCBarrierInfo, error) {
	return nil, nil
}

func (c *blockingGCStatesClient) GetAllKeyspacesGCStates(
	ctx context.Context, opts ...pdgc.GCStatesAPIOption,
) (pdgc.ClusterGCStates, error) {
	return pdgc.NewClusterGCStatesWithoutGlobalGCBarriers(map[uint32]pdgc.GCState{}), nil
}

func TestTryClearEnsureGCSafepointDoesNotBlockChangefeedChanges(t *testing.T) {
	undoStarted := make(chan struct{})
	releaseUndo := make(chan struct{})
	pdClient := &blockingPdClient{
		undoStarted: undoStarted,
		releaseUndo: releaseUndo,
	}

	co := &coordinator{
		controller: &Controller{
			initialized:  atomic.NewBool(true),
			changefeedDB: changefeed.NewChangefeedDB(1),
		},
		gcManager:          noopGCManager{},
		pdClient:           pdClient,
		pdClock:            pdutil.NewClock4Test(),
		changefeedChangeCh: make(chan []*changefeedChange),
		gcCleaner:          gccleaner.New(pdClient),
		lastTickTime:       time.Now(),
		gcTickInterval:     100 * time.Millisecond,
		classicGCLock:      semaphore.NewWeighted(1),
	}

	cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	co.gcCleaner.Add(cfID, 1, gc.ChangefeedGCServiceID("test-gc-service"+gc.EnsureGCServiceCreating, cfID))

	errCh := make(chan error, 2)
	ctx, cancel := context.WithCancel(context.Background())

	go func() { errCh <- co.gcCleaner.Run(ctx) }()
	go func() { errCh <- co.run(ctx) }()
	t.Cleanup(func() {
		cancel()
		close(releaseUndo)
		<-errCh
		<-errCh
	})
	select {
	case <-undoStarted:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timeout waiting for undo ensure gc safepoint")
	}

	select {
	case co.changefeedChangeCh <- nil:
	case <-time.After(200 * time.Millisecond):
		require.FailNow(t, "changefeedChangeCh send blocked by tryClearEnsureGCSafepoint")
	}
}

func TestTemporaryGCProtectionWaitsForCoveredCheckpoint(t *testing.T) {
	client := &blockingPdClient{undoStarted: make(chan struct{}), releaseUndo: make(chan struct{})}
	db := changefeed.NewChangefeedDB(1)
	co := &coordinator{
		controller: &Controller{changefeedDB: db},
		gcCleaner:  gccleaner.New(client),
	}
	id := common.NewChangeFeedIDWithName("old-checkpoint", common.DefaultKeyspaceName)
	feed := changefeed.NewChangefeed(id, &config.ChangeFeedInfo{
		ChangefeedID: id, KeyspaceID: 1, State: config.StateStopped, Config: config.GetDefaultReplicaConfig(),
	}, 100, false)
	db.AddStoppedChangefeed(feed)
	co.gcCleaner.Add(id, 1, "current-resume")
	removed := common.NewChangeFeedIDWithName("removed", common.DefaultKeyspaceName)
	co.gcCleaner.Add(removed, 1, "already-removed")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	done := make(chan error, 1)
	go func() { done <- co.gcCleaner.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})

	co.gcCleaner.BeginGCTick()
	co.finishGCTick(func(uint32) (uint64, bool) { return 199, true })
	select {
	case <-client.undoStarted:
	case <-ctx.Done():
		t.Fatal("the removed changefeed's cleanup did not reach PD")
	}
	// The ready batch was taken before the delete started. Only the
	// removed feed's entry may be in that batch.
	require.Equal(t, 1, co.gcCleaner.PendingLen())
	close(client.releaseUndo)

	co.gcCleaner.BeginGCTick()
	co.finishGCTick(func(uint32) (uint64, bool) { return 99, true })
	require.Eventually(t, func() bool { return co.gcCleaner.PendingLen() == 0 }, time.Second, 10*time.Millisecond)
}
