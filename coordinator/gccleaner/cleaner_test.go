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
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
)

type countingPdClient struct {
	gc.MockPDClient
	calls    []string
	onDelete func(context.Context, string) error
}

func (c *countingPdClient) UpdateServiceGCSafePoint(ctx context.Context, serviceID string, ttl int64, safePoint uint64) (uint64, error) {
	return safePoint, c.recordDelete(ctx, serviceID)
}

func (c *countingPdClient) GetGCStatesClient(keyspaceID uint32) pdgc.GCStatesClient {
	return &countingGCStatesClient{parent: c}
}

func (c *countingPdClient) DeleteServiceSafePointV2(ctx context.Context, keyspaceID uint32, serviceID string) (uint64, error) {
	return 0, c.recordDelete(ctx, serviceID)
}

func (c *countingPdClient) recordDelete(ctx context.Context, serviceID string) error {
	c.calls = append(c.calls, serviceID)
	if c.onDelete != nil {
		return c.onDelete(ctx, serviceID)
	}
	return nil
}

type countingGCStatesClient struct {
	pdgc.GCStatesClient
	parent *countingPdClient
}

func (c *countingGCStatesClient) DeleteGCBarrier(ctx context.Context, barrierID string) (*pdgc.GCBarrierInfo, error) {
	return nil, c.parent.recordDelete(ctx, barrierID)
}

func TestCleanerGating(t *testing.T) {
	client := &countingPdClient{}
	cleaner := New(client)
	id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
	check := func(stage string, pending int, want ...string) {
		cleaner.tryClearEnsureGCSafepoint(t.Context())
		t.Run(stage, func(t *testing.T) {
			require.Equal(t, want, client.calls)
			require.Equal(t, pending, cleaner.PendingLen())
		})
	}

	cleaner.Add(id, 1, "before")
	check("before tick", 1)
	cleaner.BeginGCTick()
	check("tick in progress", 1)
	cleaner.Add(id, 1, "during")
	cleaner.OnGCTickFinished(allowCleanup)
	check("only earlier protection released", 1, "before")
	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	check("next tick releases protection added during refresh", 0, "before", "during")
}

func TestKeyspaceGCTickAllowsCleanupAfterPartialSuccess(t *testing.T) {
	client := &countingPdClient{}
	cleaner := New(client)
	// The same feed name in two keyspaces must follow each keyspace's refresh result.
	cleaner.Add(common.NewChangeFeedIDWithName("feed", "healthy"), 1, "healthy-resuming")
	cleaner.Add(common.NewChangeFeedIDWithName("feed", "unavailable"), 2, "unavailable-resuming")

	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(func(_ common.ChangeFeedID, keyspaceID uint32) bool { return keyspaceID == 1 })
	cleaner.tryClearEnsureGCSafepoint(t.Context())
	require.Equal(t, []string{"healthy-resuming"}, client.calls)

	cleaner.BeginGCTick()
	cleaner.OnGCTickFinished(allowCleanup)
	cleaner.tryClearEnsureGCSafepoint(t.Context())
	require.Equal(t, []string{"healthy-resuming", "unavailable-resuming"}, client.calls)
}

func TestCleanerDrainsReadyBatchesAfterOneGCTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const attempts = 2*maxTasksPerBatch + 1
		client := &countingPdClient{}
		cleaner := New(client)
		id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
		for i := range attempts {
			cleaner.Add(id, 1, "resume-"+strconv.Itoa(i))
		}
		cleaner.BeginGCTick()
		cleaner.Add(id, 1, "during-refresh")
		cleaner.OnGCTickFinished(allowCleanup)
		go func() { _ = cleaner.Run(t.Context()) }()
		synctest.Wait()
		require.Equal(t, attempts+1-maxTasksPerBatch, cleaner.PendingLen())
		synctest.Sleep(2 * cleanupBatchInterval)
		require.Len(t, client.calls, attempts)
		for i := range attempts {
			require.Equal(t, "resume-"+strconv.Itoa(i), client.calls[i])
		}
		require.Equal(t, 1, cleaner.PendingLen())

		cleaner.BeginGCTick()
		cleaner.OnGCTickFinished(allowCleanup)
		synctest.Sleep(cleanupBatchInterval)
		require.Len(t, client.calls, attempts+1)
		require.Equal(t, "during-refresh", client.calls[attempts])
		require.Zero(t, cleaner.PendingLen())
	})
}

func TestCleanerDropsExpiredAttemptsWithoutDeletingUncoveredProtection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &countingPdClient{}
		cleaner := New(client)
		removed := common.NewChangeFeedIDWithName("removed", common.DefaultKeyspaceName)
		id := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
		// A failed delete can expire in the retry queue before the next tick.
		client.onDelete = func(context.Context, string) error { return context.DeadlineExceeded }
		cleaner.Add(removed, 1, "expired-retry")
		cleaner.OnChangefeedRemoved(removed)
		cleaner.tryClearEnsureGCSafepoint(t.Context())
		require.Equal(t, 1, cleaner.PendingLen())
		client.onDelete = nil
		cleaner.Add(removed, 1, "expired-ready")
		cleaner.OnChangefeedRemoved(removed)
		cleaner.Add(id, 1, "expired-waiting")
		time.Sleep(time.Hour - time.Second)
		cleaner.Add(id, 1, "recent")
		require.Equal(t, 4, cleaner.PendingLen())
		time.Sleep(time.Second)
		cleaner.BeginGCTick()
		cleaner.tryClearEnsureGCSafepoint(t.Context())
		require.Equal(t, []string{"expired-retry"}, client.calls)
		require.Equal(t, 1, cleaner.PendingLen())
		cleaner.OnGCTickFinished(allowCleanup)
		cleaner.tryClearEnsureGCSafepoint(t.Context())
		require.Equal(t, []string{"expired-retry", "recent"}, client.calls)
	})
}

func TestRemovedChangefeedReleasesOnlyItsOwnProtections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &countingPdClient{}
		cleaner := New(client)
		old := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
		recreated := common.NewChangeFeedIDWithName(old.Name(), old.Keyspace())
		cleaner.Add(old, 1, "old-create")
		cleaner.Add(old, 1, "old-resume")
		cleaner.Add(recreated, 1, "new-create")
		go func() { _ = cleaner.Run(t.Context()) }()
		cleaner.OnChangefeedRemoved(old)
		synctest.Wait()
		require.ElementsMatch(t, []string{"old-create", "old-resume"}, client.calls)

		// Removing the previous incarnation must leave the new attempt intact.
		cleaner.BeginGCTick()
		cleaner.OnGCTickFinished(allowCleanup)
		synctest.Sleep(cleanupBatchInterval)
		require.Len(t, client.calls, 3)
		require.Equal(t, "new-create", client.calls[2])
	})
}

func TestFailedRemovedProtectionDoesNotBlockOtherKeyspaces(t *testing.T) {
	fail := true
	client := &countingPdClient{onDelete: func(ctx context.Context, serviceID string) error {
		if serviceID == "failed" && fail {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			require.Greater(t, time.Until(deadline), time.Second)
			fail = false
			return context.DeadlineExceeded
		}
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
	cleaner.tryClearEnsureGCSafepoint(t.Context())
	require.Len(t, client.calls, maxTasksPerBatch)
	cleaner.tryClearEnsureGCSafepoint(t.Context())
	require.Len(t, client.calls, maxTasksPerBatch+1)
	require.Equal(t, "failed", client.calls[0])
	require.NotContains(t, client.calls[1:], "failed")
	require.Equal(t, 1, cleaner.PendingLen())
	cleaner.BeginGCTick()
	cleaner.tryClearEnsureGCSafepoint(t.Context())
	require.Equal(t, []string{"failed"}, client.calls[maxTasksPerBatch+1:])
	require.Zero(t, cleaner.PendingLen())
}

func TestInFlightCleanupKeepsNextAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		client := &countingPdClient{onDelete: func(context.Context, string) error {
			<-release
			return nil
		}}
		cleaner := New(client)
		feed := common.NewChangeFeedIDWithName("feed", common.DefaultKeyspaceName)
		cleaner.Add(feed, 1, "old-create")
		cleaner.BeginGCTick()
		cleaner.OnGCTickFinished(allowCleanup)
		go cleaner.tryClearEnsureGCSafepoint(t.Context())
		synctest.Wait()
		require.Equal(t, []string{"old-create"}, client.calls)

		// Both a resume of the same instance and a replacement need fresh protection.
		for serviceID, id := range map[string]common.ChangeFeedID{
			"resume":     feed,
			"new-create": common.NewChangeFeedIDWithName(feed.Name(), feed.Keyspace()),
		} {
			cleaner.Add(id, 1, serviceID)
		}
		close(release)
		synctest.Wait()
		cleaner.tryClearEnsureGCSafepoint(t.Context())
		require.Equal(t, []string{"old-create"}, client.calls)

		cleaner.BeginGCTick()
		cleaner.OnGCTickFinished(allowCleanup)
		cleaner.tryClearEnsureGCSafepoint(t.Context())
		require.ElementsMatch(t, []string{"resume", "new-create"}, client.calls[1:])
	})
}

func allowCleanup(common.ChangeFeedID, uint32) bool { return true }
