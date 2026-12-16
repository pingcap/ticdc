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

package gccleaner

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
	pdgc "github.com/tikv/pd/client/clients/gc"
)

type errorPdClient struct {
	pd.Client
	err error
}

func (c *errorPdClient) UpdateServiceGCSafePoint(ctx context.Context, serviceID string, ttl int64, safePoint uint64) (uint64, error) {
	return 0, c.err
}

func (c *errorPdClient) GetGCStatesClient(keyspaceID uint32) pdgc.GCStatesClient {
	return &errorGCStatesClient{err: c.err}
}

func (c *errorPdClient) GetMinServiceSafePointV2(ctx context.Context, keyspaceID uint32) (uint64, error) {
	return 0, c.err
}

func (c *errorPdClient) SetServiceSafePointV2(
	ctx context.Context, keyspaceID uint32, serviceID string, ttl int64, safePoint uint64,
) (uint64, error) {
	return 0, c.err
}

func (c *errorPdClient) DeleteServiceSafePointV2(ctx context.Context, keyspaceID uint32, serviceID string) (uint64, error) {
	return 0, c.err
}

type errorGCStatesClient struct {
	err error
}

func (c *errorGCStatesClient) SetGCBarrier(ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
	return pdgc.NewGCBarrierInfo(barrierID, barrierTS, ttl, time.Now()), c.err
}

func (c *errorGCStatesClient) DeleteGCBarrier(ctx context.Context, barrierID string) (*pdgc.GCBarrierInfo, error) {
	return nil, c.err
}

func (c *errorGCStatesClient) GetGCState(ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
	return pdgc.GCState{}, c.err
}

func (c *errorGCStatesClient) SetGlobalGCBarrier(
	ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration,
) (*pdgc.GlobalGCBarrierInfo, error) {
	return nil, c.err
}

func (c *errorGCStatesClient) DeleteGlobalGCBarrier(ctx context.Context, barrierID string) (*pdgc.GlobalGCBarrierInfo, error) {
	return nil, c.err
}

func (c *errorGCStatesClient) GetAllKeyspacesGCStates(
	ctx context.Context, opts ...pdgc.GCStatesAPIOption,
) (pdgc.ClusterGCStates, error) {
	return pdgc.ClusterGCStates{}, c.err
}

type countingPdClient struct {
	pd.Client
	callCount atomic.Int32
	onDelete  func(context.Context, string) error
}

func (c *countingPdClient) UpdateServiceGCSafePoint(ctx context.Context, serviceID string, ttl int64, safePoint uint64) (uint64, error) {
	return safePoint, c.recordDelete(ctx, serviceID)
}

func (c *countingPdClient) GetGCStatesClient(keyspaceID uint32) pdgc.GCStatesClient {
	return &countingGCStatesClient{parent: c}
}

func (c *countingPdClient) GetMinServiceSafePointV2(ctx context.Context, keyspaceID uint32) (uint64, error) {
	return 0, nil
}

func (c *countingPdClient) SetServiceSafePointV2(
	ctx context.Context, keyspaceID uint32, serviceID string, ttl int64, safePoint uint64,
) (uint64, error) {
	return safePoint, nil
}

func (c *countingPdClient) DeleteServiceSafePointV2(ctx context.Context, keyspaceID uint32, serviceID string) (uint64, error) {
	return 0, c.recordDelete(ctx, serviceID)
}

func (c *countingPdClient) recordDelete(ctx context.Context, serviceID string) error {
	c.callCount.Add(1)
	if c.onDelete != nil {
		return c.onDelete(ctx, serviceID)
	}
	return nil
}

type countingGCStatesClient struct {
	parent *countingPdClient
}

func (c *countingGCStatesClient) SetGCBarrier(ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
	return pdgc.NewGCBarrierInfo(barrierID, barrierTS, ttl, time.Now()), nil
}

func (c *countingGCStatesClient) DeleteGCBarrier(ctx context.Context, barrierID string) (*pdgc.GCBarrierInfo, error) {
	return nil, c.parent.recordDelete(ctx, barrierID)
}

func (c *countingGCStatesClient) GetGCState(ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
	return pdgc.GCState{}, nil
}

func (c *countingGCStatesClient) SetGlobalGCBarrier(
	ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration,
) (*pdgc.GlobalGCBarrierInfo, error) {
	return pdgc.NewGlobalGCBarrierInfo(barrierID, barrierTS, ttl, time.Now()), nil
}

func (c *countingGCStatesClient) DeleteGlobalGCBarrier(ctx context.Context, barrierID string) (*pdgc.GlobalGCBarrierInfo, error) {
	return nil, nil
}

func (c *countingGCStatesClient) GetAllKeyspacesGCStates(
	ctx context.Context, opts ...pdgc.GCStatesAPIOption,
) (pdgc.ClusterGCStates, error) {
	return pdgc.NewClusterGCStatesWithoutGlobalGCBarriers(map[uint32]pdgc.GCState{}), nil
}

func TestCleanerGating(t *testing.T) {
	client := &countingPdClient{}
	cleaner := New(client)

	key := protection{keyspaceID: 1, serviceID: "test-creating"}
	cleaner.Add(common.ChangeFeedID{}, key.keyspaceID, key.serviceID)

	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(0), client.callCount.Load())

	cleaner.BeginGCTick()
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(0), client.callCount.Load())

	cleaner.OnGCTickFinished(allowCleanup)
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(1), client.callCount.Load())
}

func TestKeyspaceGCTickAllowsCleanupAfterPartialSuccess(t *testing.T) {
	client := &countingPdClient{}
	cleaner := New(client)
	first := protection{keyspaceID: 1, serviceID: "first-resuming"}
	second := protection{keyspaceID: 2, serviceID: "second-resuming"}
	cleaner.Add(common.ChangeFeedID{}, first.keyspaceID, first.serviceID)
	cleaner.Add(common.ChangeFeedID{}, second.keyspaceID, second.serviceID)

	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(func(_ common.ChangeFeedID, keyspaceID uint32) bool { return keyspaceID != 2 })
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(1), client.callCount.Load())
	require.Equal(t, 1, cleaner.PendingLen())
	require.Equal(t, second.serviceID, cleaner.waiting[common.ChangeFeedID{}][0].serviceID)

	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(2), client.callCount.Load())
	require.Zero(t, cleaner.PendingLen())
}

func TestTryClearDoesNotUndoTaskAddedInSameTick(t *testing.T) {
	client := &countingPdClient{}
	cleaner := New(client)

	key := protection{keyspaceID: 1, serviceID: "test-creating"}

	cleaner.BeginGCTick()
	cleaner.Add(common.ChangeFeedID{}, key.keyspaceID, key.serviceID)
	cleaner.OnGCTickFinished(allowCleanup)

	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(0), client.callCount.Load())
	require.Equal(t, 1, cleaner.PendingLen())

	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(1), client.callCount.Load())
	require.Zero(t, cleaner.PendingLen())
}

func TestTryClearRequeuesRemainingTasksOnError(t *testing.T) {
	client := &errorPdClient{err: context.Canceled}
	cleaner := New(client)

	first := protection{keyspaceID: 1, serviceID: "first-creating"}
	second := protection{keyspaceID: 1, serviceID: "second-creating"}
	cleaner.Add(common.ChangeFeedID{}, first.keyspaceID, first.serviceID)
	cleaner.Add(common.ChangeFeedID{}, second.keyspaceID, second.serviceID)
	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)

	require.False(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))

	require.Len(t, cleaner.ready, 2)
	require.Equal(t, first.serviceID, cleaner.ready[0].serviceID)
	require.Equal(t, second.serviceID, cleaner.ready[1].serviceID)
}

func TestCleanerDrainsReadyBatchesAfterOneGCTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		const attempts = 2*maxTasksPerBatch + 1
		deleted := make(chan string, attempts+1)
		client := &countingPdClient{onDelete: func(_ context.Context, serviceID string) error {
			deleted <- serviceID
			return nil
		}}
		cleaner := New(client)
		id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
		for i := range attempts {
			cleaner.Add(id, 1, "resume-"+strconv.Itoa(i))
		}
		cleaner.BeginGCTick()
		cleaner.Add(id, 1, "during-refresh")
		cleaner.OnGCTickFinished(allowCleanup)
		go func() { _ = cleaner.Run(ctx) }()
		synctest.Wait()
		require.Len(t, deleted, maxTasksPerBatch)
		time.Sleep(2 * cleanupBatchInterval)
		synctest.Wait()
		require.Len(t, deleted, attempts)
		for i := range attempts {
			require.Equal(t, "resume-"+strconv.Itoa(i), <-deleted)
		}
		require.Equal(t, 1, cleaner.PendingLen())

		cleaner.BeginGCTick()
		cleaner.OnGCTickFinished(allowCleanup)
		time.Sleep(cleanupBatchInterval)
		synctest.Wait()
		require.Len(t, deleted, 1)
		require.Equal(t, "during-refresh", <-deleted)
		require.Zero(t, cleaner.PendingLen())
	})
}

func TestCleanerDropsExpiredAttemptsWithoutDeletingUncoveredProtection(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	cfg := original.Clone()
	cfg.GcTTL = 7200
	config.StoreGlobalServerConfig(cfg)
	require.EqualValues(t, 3600, gc.ChangefeedTemporaryGCTTL())
	cfg = cfg.Clone()
	cfg.GcTTL = 120
	config.StoreGlobalServerConfig(cfg)
	synctest.Test(t, func(t *testing.T) {
		client := &countingPdClient{}
		cleaner := New(client)
		removed := common.NewChangeFeedIDWithName("removed", common.DefaultKeyspaceName)
		id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
		cleaner.Add(removed, 1, "expired-ready")
		cleaner.OnChangefeedRemoved(removed)
		cleaner.Add(id, 1, "expired-waiting")
		time.Sleep(119 * time.Second)
		cleaner.Add(id, 1, "recent")
		cleaner.BeginGCTick()
		require.Equal(t, 3, cleaner.PendingLen())
		time.Sleep(time.Second)
		cleaner.BeginGCTick()
		require.True(t, cleaner.tryClearEnsureGCSafepoint(t.Context()))
		require.Zero(t, client.callCount.Load())
		require.Equal(t, 1, cleaner.PendingLen())
		require.Equal(t, "recent", cleaner.waiting[id][0].serviceID)
	})
}

func TestRemovedChangefeedReleasesOnlyItsOwnProtections(t *testing.T) {
	client := &countingPdClient{}
	cleaner := New(client)
	oldFeed := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	recreated := common.NewChangeFeedIDWithName(oldFeed.Name(), oldFeed.Keyspace())
	for i := 0; i <= maxTasksPerBatch; i++ {
		cleaner.Add(oldFeed, 1, "old-attempt-"+strconv.Itoa(i))
	}
	other := protection{keyspaceID: 1, serviceID: "recreated"}
	cleaner.Add(recreated, other.keyspaceID, other.serviceID)

	cleaner.OnChangefeedRemoved(oldFeed)
	select {
	case <-cleaner.triggerCh:
	default:
		t.Fatal("changefeed removal did not wake the cleaner")
	}
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.EqualValues(t, maxTasksPerBatch, client.callCount.Load())
	select {
	case <-cleaner.triggerCh:
	default:
		t.Fatal("the cleaner did not wake for the remaining protection")
	}
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.EqualValues(t, maxTasksPerBatch+1, client.callCount.Load())
	require.Equal(t, 1, cleaner.PendingLen())
	require.Contains(t, cleaner.waiting, recreated)
}

func TestRemovedChangefeedCleanupRetriesWithoutGCTick(t *testing.T) {
	client := &errorPdClient{err: context.Canceled}
	cleaner := New(client)
	id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	cleaner.Add(id, 1, "test-resuming")
	cleaner.OnChangefeedRemoved(id)
	select {
	case <-cleaner.triggerCh:
	default:
		t.Fatal("changefeed removal did not wake the cleaner")
	}

	require.False(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, 1, cleaner.PendingLen())
	select {
	case <-cleaner.triggerCh:
	default:
		t.Fatal("the failed deletion did not schedule a retry")
	}

	client.err = nil
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Zero(t, cleaner.PendingLen())
}

func TestRemovalDuringCleanupKeepsFailedDeletionEligible(t *testing.T) {
	id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	client := &countingPdClient{}
	cleaner := New(client)
	client.onDelete = func(context.Context, string) error {
		cleaner.OnChangefeedRemoved(id)
		return context.Canceled
	}
	cleaner.Add(id, 1, "test-creating")
	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	<-cleaner.triggerCh
	require.False(t, cleaner.tryClearEnsureGCSafepoint(t.Context()))
	require.NotEmpty(t, cleaner.triggerCh)
	client.onDelete = nil
	require.True(t, cleaner.tryClearEnsureGCSafepoint(t.Context()))
	require.Zero(t, cleaner.PendingLen())
}

func TestFailedRemovedProtectionDoesNotBlockOtherKeyspaces(t *testing.T) {
	var deleted []string
	client := &countingPdClient{onDelete: func(_ context.Context, serviceID string) error {
		if serviceID == "failed" {
			return context.Canceled
		}
		deleted = append(deleted, serviceID)
		return nil
	}}
	cleaner := New(client)
	id := common.NewChangeFeedIDWithName("removed", "ks1")
	cleaner.Add(id, 1, "failed")
	cleaner.OnChangefeedRemoved(id)
	active := common.NewChangeFeedIDWithName("active", "ks2")
	for i := range maxTasksPerBatch {
		cleaner.Add(active, 2, strconv.Itoa(i))
	}
	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	require.False(t, cleaner.tryClearEnsureGCSafepoint(t.Context()))
	require.Len(t, deleted, maxTasksPerBatch-1)
	require.False(t, cleaner.tryClearEnsureGCSafepoint(t.Context()))
	require.Len(t, deleted, maxTasksPerBatch)
	require.Equal(t, 1, cleaner.PendingLen())
	require.Equal(t, "failed", cleaner.ready[0].serviceID)
}

func TestInFlightCleanupKeepsNextAttempt(t *testing.T) {
	for _, operation := range []string{"creating", "resuming"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			oldFeed := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
			newFeed := oldFeed
			if operation == "creating" {
				newFeed = common.NewChangeFeedIDWithName(oldFeed.Name(), oldFeed.Keyspace())
			}
			oldID := "ticdc-" + operation + "-default_feed-old"
			newID := "ticdc-" + operation + "-default_feed-new"
			barriers := map[string]uint64{oldID: 199}
			started := make(chan struct{})
			release := make(chan struct{})
			client := &countingPdClient{onDelete: func(ctx context.Context, serviceID string) error {
				if serviceID == oldID {
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				delete(barriers, serviceID)
				return nil
			}}
			cleaner := New(client)
			cleaner.Add(oldFeed, 1, oldID)
			cleaner.BeginGCTick()
			cleaner.OnGCTickFinished(allowCleanup)

			done := make(chan bool, 1)
			go func() { done <- cleaner.tryClearEnsureGCSafepoint(ctx) }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("old cleanup did not reach PD")
			}

			barriers[newID] = 99
			cleaner.Add(newFeed, 1, newID)
			close(release)
			require.True(t, <-done)
			require.Equal(t, map[string]uint64{newID: 99}, barriers)
			ready := cleaner.takeReady()
			require.Empty(t, ready)

			cleaner.BeginGCTick()
			cleaner.OnGCTickFinished(allowCleanup)
			require.True(t, cleaner.tryClearEnsureGCSafepoint(ctx))
			require.Empty(t, barriers)
		})
	}
}

func allowCleanup(common.ChangeFeedID, uint32) bool { return true }
