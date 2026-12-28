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
}

func TestTryClearEnsureGCSafepointDoesNotBlockChangefeedChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co, _, _, manager := newGCTestCoordinator(t)
		co.changefeedChangeCh = make(chan []*changefeedChange)
		if kerneltype.IsClassic() {
			manager.EXPECT().TryDeleteServiceGCSafepoint(gomock.Any()).Return(nil)
		}
		started := false
		runTestGCCleaner(t, co, func(ctx context.Context, _ string) error {
			started = true
			<-ctx.Done()
			return ctx.Err()
		})
		id := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
		co.gcCleaner.Add(id, 1, "creating")
		runTestCoordinator(t, co)
		synctest.Sleep(co.gcTickInterval)
		require.True(t, started)
		select {
		case co.changefeedChangeCh <- nil:
		default:
			t.Fatal("pending PD cleanup blocked changefeed changes")
		}
	})
}

func TestTemporaryGCProtectionWaitsForCoveredCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		co, db, backend, _ := newGCTestCoordinator(t)
		var deleted []string
		runTestGCCleaner(t, co, func(_ context.Context, id string) error {
			deleted = append(deleted, id)
			return nil
		})
		// A rewind needs the snapshot at 99 even if PD still protects timestamp 100.
		feed := addGCFeed(db, common.KeyspaceMeta{ID: 1, Name: common.DefaultKeyspaceName}, "rewind", config.StateStopped, 200)
		expectResumeChangefeed(t, backend, feed.ID, feed, 100)
		require.NoError(t, co.ResumeChangefeed(t.Context(), feed.ID, 100, true, "current-resume"))
		removed := common.NewChangeFeedIDWithName("removed", common.DefaultKeyspaceName)
		co.gcCleaner.Add(removed, 1, "already-removed")

		tick := func(barrier uint64) {
			co.gcCleaner.BeginGCTick()
			co.finishGCTick(func(uint32) (uint64, bool) { return barrier, true })
		}
		co.controller.apiLock.Lock()
		tick(99)
		co.controller.apiLock.Unlock()
		synctest.Wait()
		require.Empty(t, deleted)
		require.Equal(t, 2, co.gcCleaner.PendingLen())

		tick(100)
		synctest.Wait()
		require.Equal(t, []string{"already-removed"}, deleted)
		tick(99)
		synctest.Sleep(time.Second)
		require.Equal(t, []string{"already-removed", "current-resume"}, deleted)
		require.Zero(t, co.gcCleaner.PendingLen())
	})
}
