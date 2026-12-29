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
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/coordinator/gccleaner"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
)

type cleanupGCStatesClient struct {
	pdgc.GCStatesClient
	onDelete func(context.Context, string) error
}

<<<<<<< HEAD
func (noopGCManager) CheckStaleCheckpointTs(keyspaceID uint32, changefeedID common.ChangeFeedID, checkpointTs common.Ts) error {
	return nil
}

func (noopGCManager) TryUpdateKeyspaceGCBarrier(ctx context.Context, keyspaceID uint32, keyspaceName string, checkpointTs common.Ts) error {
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
=======
func (c cleanupGCStatesClient) DeleteGCBarrier(ctx context.Context, id string) (*pdgc.GCBarrierInfo, error) {
	return nil, c.onDelete(ctx, id)
}

func runTestGCCleaner(t *testing.T, co *coordinator, onDelete func(context.Context, string) error) {
	t.Helper()
	co.gcCleaner = gccleaner.New(&gc.MockPDClient{
		UpdateServiceGCSafePointFunc: func(ctx context.Context, id string, _ int64, ts uint64) (uint64, error) {
			return ts, onDelete(ctx, id)
		},
		DeleteServiceSafePointV2Func: func(ctx context.Context, _ uint32, id string) (uint64, error) {
			return 0, onDelete(ctx, id)
		},
		GetGCStatesClientFunc: func(uint32) pdgc.GCStatesClient {
			return cleanupGCStatesClient{onDelete: onDelete}
		},
	})
	go func() { _ = co.gcCleaner.Run(t.Context()) }()
>>>>>>> d5eca774c (coordinator: remove stale Next-Gen keyspace GC protection (#7101))
}

func TestTryClearEnsureGCSafepointDoesNotBlockChangefeedChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co, _, _, manager := newGCTestCoordinator(t)
		co.changefeedChangeCh = make(chan []*changefeedChange)
		if kerneltype.IsClassic() {
			manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).Return(nil)
		}
		started := make(chan struct{})
		runTestGCCleaner(t, co, func(ctx context.Context, _ string) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
		id := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
		co.gcCleaner.Add(id, 1, "creating")
		runTestCoordinator(t, co)
		synctest.Sleep(co.gcTickInterval)
		select {
		case <-started:
		default:
			t.Fatal("cleanup never reached PD")
		}
		select {
		case co.changefeedChangeCh <- nil:
		default:
			t.Fatal("pending PD cleanup blocked changefeed changes")
		}
	})
}

func TestTemporaryGCProtectionWaitsForCoveredCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name    string
		busy    bool
		barrier uint64
	}{
		{"API write in progress", true, 99},
		{"snapshot not covered", false, 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				co, db, backend, _ := newGCTestCoordinator(t)
				var deleted []string
				runTestGCCleaner(t, co, func(_ context.Context, id string) error {
					deleted = append(deleted, id)
					return nil
				})
				// A rewind to 100 needs the snapshot at 99.
				feed := addGCFeed(db, common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}, "rewind", config.StateStopped, 200)
				expectResumeChangefeed(t, backend, feed.ID, feed, 100)
				require.NoError(t, co.ResumeChangefeed(t.Context(), feed.ID, 100, true, "current-resume"))
				tick := func(barrier uint64) {
					co.gcCleaner.BeginGCTick()
					co.finishGCTick(func(uint32) (uint64, bool) { return barrier, true })
				}
				removed := common.NewChangeFeedIDWithName("removed", common.DefaultKeyspaceName)
				co.gcCleaner.Add(removed, 1, "already-removed")
				if tc.busy {
					co.controller.apiLock.Lock()
				}
				tick(tc.barrier)
				if tc.busy {
					co.controller.apiLock.Unlock()
				}
				synctest.Wait()
				if tc.busy {
					require.Empty(t, deleted)
				} else {
					require.Equal(t, []string{"already-removed"}, deleted)
				}
				tick(99)
				synctest.Sleep(time.Second)
				require.ElementsMatch(t, []string{"already-removed", "current-resume"}, deleted)
				require.Zero(t, co.gcCleaner.PendingLen())
			})
		})
	}
}
