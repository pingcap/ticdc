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
	"time"

	"github.com/pingcap/ticdc/pkg/common"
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
	onDelete  func(context.Context, string)
}

func (c *countingPdClient) UpdateServiceGCSafePoint(ctx context.Context, serviceID string, ttl int64, safePoint uint64) (uint64, error) {
	c.recordDelete(ctx, serviceID)
	return safePoint, nil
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
	c.recordDelete(ctx, serviceID)
	return 0, nil
}

func (c *countingPdClient) recordDelete(ctx context.Context, serviceID string) {
	if c.onDelete != nil {
		c.onDelete(ctx, serviceID)
	}
	c.callCount.Add(1)
}

type countingGCStatesClient struct {
	parent *countingPdClient
}

func (c *countingGCStatesClient) SetGCBarrier(ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
	return pdgc.NewGCBarrierInfo(barrierID, barrierTS, ttl, time.Now()), nil
}

func (c *countingGCStatesClient) DeleteGCBarrier(ctx context.Context, barrierID string) (*pdgc.GCBarrierInfo, error) {
	c.parent.recordDelete(ctx, barrierID)
	return nil, nil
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
	require.NotContains(t, cleaner.pending, first)
	require.Contains(t, cleaner.pending, second)

	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(2), client.callCount.Load())
	require.Empty(t, cleaner.pending)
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
	require.Len(t, cleaner.pending, 1)
	require.Contains(t, cleaner.pending, key)

	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(1), client.callCount.Load())
	require.Len(t, cleaner.pending, 0)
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

	require.Contains(t, cleaner.pending, first)
	require.Contains(t, cleaner.pending, second)
}

func TestTryClearOnlyProcessesLimitedTasksPerTick(t *testing.T) {
	client := &countingPdClient{}
	cleaner := New(client)

	for i := 0; i < 5; i++ {
		cleaner.Add(common.ChangeFeedID{}, 1, "test-creating-"+strconv.Itoa(i))
	}
	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	<-cleaner.triggerCh

	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Equal(t, int32(4), client.callCount.Load())
	require.Len(t, cleaner.pending, 1)
	require.Empty(t, cleaner.triggerCh)
}

func TestRemovedChangefeedReleasesOnlyItsOwnProtections(t *testing.T) {
	client := &countingPdClient{}
	cleaner := New(client)
	oldFeed := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	recreated := common.NewChangeFeedIDWithName(oldFeed.Name(), oldFeed.Keyspace())
	for i := 0; i <= maxTasksPerTick; i++ {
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
	require.EqualValues(t, maxTasksPerTick, client.callCount.Load())
	select {
	case <-cleaner.triggerCh:
	default:
		t.Fatal("the cleaner did not wake for the remaining protection")
	}
	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.EqualValues(t, maxTasksPerTick+1, client.callCount.Load())
	require.Len(t, cleaner.pending, 1)
	require.Contains(t, cleaner.pending, other)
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
	require.Empty(t, cleaner.pending)
}

func TestRemovalDuringCleanupKeepsFailedDeletionEligible(t *testing.T) {
	cleaner := New(&countingPdClient{})
	id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	cleaner.Add(id, 1, "test-creating")
	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	require.NotEmpty(t, cleaner.triggerCh)
	<-cleaner.triggerCh
	tasks, _ := cleaner.takeReady(1)
	require.Len(t, tasks, 1)

	cleaner.OnChangefeedRemoved(id)
	require.NotEmpty(t, cleaner.triggerCh)
	<-cleaner.triggerCh
	// A deletion that was already in flight fails after the feed was removed.
	cleaner.requeue(tasks)
	select {
	case <-cleaner.triggerCh:
	default:
		t.Fatal("the failed in-flight deletion did not schedule a retry")
	}

	require.True(t, cleaner.tryClearEnsureGCSafepoint(context.Background()))
	require.Empty(t, cleaner.pending)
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
			client := &countingPdClient{onDelete: func(ctx context.Context, serviceID string) {
				if serviceID == oldID {
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
						return
					}
				}
				delete(barriers, serviceID)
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
			ready, _ := cleaner.takeReady(1)
			require.Empty(t, ready)

			cleaner.BeginGCTick()
			cleaner.OnGCTickFinished(allowCleanup)
			require.True(t, cleaner.tryClearEnsureGCSafepoint(ctx))
			require.Empty(t, barriers)
		})
	}
}

func allowCleanup(common.ChangeFeedID, uint32) bool { return true }
