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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package metering

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	meteringconfig "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestAccumulatorConcurrencyAndDeletion(t *testing.T) {
	t.Parallel()

	acc := newAccumulator()

	cf1 := common.NewChangeFeedIDWithName("cf-1", "ks-concurrency")
	acc.observe(cf1, 0, 0)

	// Initial epoch 1 counts from 0.
	acc.observe(cf1, 1, 100)

	// Duplicate or regressed totals in the same epoch are ignored without double-counting.
	acc.observe(cf1, 1, 100)
	acc.observe(cf1, 1, 80)

	// Snapshot pending state, then concurrently observe more bytes AND delete cf1 before commit.
	records, total := acc.snapshot()
	require.Equal(t, uint64(100), total)
	require.Len(t, records, 1)
	require.Equal(t, uint64(100), records[0].EffectiveBytes)

	acc.observe(cf1, 1, 125)
	acc.forget(cf1)

	// Commit must deduct only the snapshotted 100 bytes, leaving 25.
	acc.commit(records)

	// Next upload commits the remaining 25 bytes and cleans up the pending entry.
	records, total = acc.snapshot()
	require.Equal(t, uint64(25), total)
	require.Len(t, records, 1)
	require.Equal(t, uint64(25), records[0].EffectiveBytes)
	acc.commit(records)
	records, total = acc.snapshot()
	require.Zero(t, total)
	require.Empty(t, records)
}

func TestAccumulatorSteadyStatePacketLossDuplicateAndReorder(t *testing.T) {
	t.Parallel()

	acc := newAccumulator()
	cf1 := common.NewChangeFeedIDWithName("cf-1", "ks-1")
	cf2 := common.NewChangeFeedIDWithName("cf-2", "ks-1")

	acc.observe(cf1, 0, 0)
	acc.observe(cf2, 5, 1000)

	committed := make(map[string]uint64)
	commitCycle := func(wantCycleTotal uint64) {
		records, total := acc.snapshot()
		require.Equal(t, wantCycleTotal, total)
		for _, rec := range records {
			committed[rec.ChangefeedID.Name()] += rec.EffectiveBytes
		}
		acc.commit(records)
	}

	// Cycle 1:
	// - cf1 (epoch 1): 100 dropped, 300 arrives, 300 duplicated, 150 out-of-order => +300
	// - cf2 (epoch 5): 1100 dropped, 1400 arrives, 1200 out-of-order, 1400 duplicated => +400
	acc.observe(cf1, 1, 300)
	acc.observe(cf1, 1, 300)
	acc.observe(cf1, 1, 150)
	acc.observe(cf2, 5, 1400)
	acc.observe(cf2, 5, 1200)
	acc.observe(cf2, 5, 1400)
	commitCycle(700)
	require.Equal(t, uint64(300), committed["cf-1"])
	require.Equal(t, uint64(400), committed["cf-2"])

	// Cycle 2:
	// - cf1 (epoch 1): 450 dropped, 700 arrives, 500 out-of-order, 700 duplicated => +400 (total 700)
	// - cf2 (epoch 5): 1850 arrives, 1600 out-of-order => +450 (total 850)
	acc.observe(cf1, 1, 700)
	acc.observe(cf1, 1, 500)
	acc.observe(cf1, 1, 700)
	acc.observe(cf2, 5, 1850)
	acc.observe(cf2, 5, 1600)
	commitCycle(850)

	require.Equal(t, uint64(700), committed["cf-1"])
	require.Equal(t, uint64(850), committed["cf-2"])
	require.Equal(t, uint64(1550), committed["cf-1"]+committed["cf-2"])
	records, total := acc.snapshot()
	require.Empty(t, records)
	require.Zero(t, total)
}

func TestAccumulatorLifecyclePauseResumeDelete(t *testing.T) {
	t.Parallel()

	acc := newAccumulator()
	cf1 := common.NewChangeFeedIDWithName("cf-1", "ks-1")

	// Active epoch 1 accumulates traffic through Pause final close report (300).
	acc.observe(cf1, 0, 0)
	acc.observe(cf1, 1, 100)
	acc.observe(cf1, 1, 300)
	records, total := acc.snapshot()
	require.Equal(t, uint64(300), total)
	acc.commit(records)

	// Idle period while paused produces no pending delta.
	records, total = acc.snapshot()
	require.Empty(t, records)
	require.Zero(t, total)

	// Resume allocates maintainer_epoch = 2 > 1; Coordinator counts from 0 without
	// dropping against pre-pause lastTotal (300) or double-counting pre-pause bytes.
	acc.observe(cf1, 2, 120)

	// Delete calls forget(cf1), clearing baseline while preserving unreported pending (120).
	acc.forget(cf1)

	records, total = acc.snapshot()
	require.Equal(t, uint64(120), total)
	require.Len(t, records, 1)
	require.Equal(t, "cf-1", records[0].ChangefeedID.Name())
	require.Equal(t, uint64(120), records[0].EffectiveBytes)
	acc.commit(records)
	records, total = acc.snapshot()
	require.Empty(t, records)
	require.Zero(t, total)
}

func TestWithShutdownGrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		parent, cancelParent := context.WithCancel(t.Context())
		uploadCtx, cleanup := withShutdownGrace(parent, 10*time.Second)

		// Canceling parent must not cancel uploadCtx immediately.
		cancelParent()
		synctest.Wait()
		require.NoError(t, uploadCtx.Err())

		// uploadCtx remains active until the full grace duration elapses.
		time.Sleep(9 * time.Second)
		synctest.Wait()
		require.NoError(t, uploadCtx.Err())

		time.Sleep(time.Second)
		synctest.Wait()
		require.ErrorIs(t, uploadCtx.Err(), context.Canceled)
		cleanup()

		// Completing before parent cancellation cancels uploadCtx immediately via cleanup.
		parent2, cancelParent2 := context.WithCancel(t.Context())
		defer cancelParent2()
		uploadCtx2, cleanup2 := withShutdownGrace(parent2, 10*time.Second)
		require.NoError(t, uploadCtx2.Err())
		cleanup2()
		require.ErrorIs(t, uploadCtx2.Err(), context.Canceled)
	})
}

func TestReporterHandleTickShutdownGraceNoDoubleUpload(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	putStarted := make(chan struct{})
	releasePut := make(chan struct{})
	var mu sync.Mutex
	var putPaths []string
	persisted := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead:
			mu.Lock()
			ok := persisted
			mu.Unlock()
			if ok {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			_, _ = io.ReadAll(r.Body)
			close(putStarted)
			<-releasePut
			mu.Lock()
			persisted = true
			putPaths = append(putPaths, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	cfg := original.Clone()
	cfg.ClusterID = "cluster-1"
	cfg.Metering = meteringconfig.NewMeteringConfig().
		WithS3("us-east-1", "bucket").
		WithEndpoint(server.URL).
		WithAWSConfig(&meteringconfig.MeteringAWSConfig{AccessKey: "test", SecretAccessKey: "test", S3ForcePathStyle: true})
	config.StoreGlobalServerConfig(cfg)

	reporter, err := New()
	require.NoError(t, err)
	t.Cleanup(reporter.Close)

	cf := common.NewChangeFeedIDWithName("cf-grace", common.DefaultKeyspaceName)
	reporter.Observe(cf, 0, 0)
	reporter.Observe(cf, 1, 250)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	type result struct {
		done bool
		err  error
	}
	resCh := make(chan result, 1)
	go func() {
		done, runErr := reporter.handleTick(ctx, time.Now())
		resCh <- result{done: done, err: runErr}
	}()

	select {
	case <-putStarted:
	case res := <-resCh:
		t.Fatalf("handleTick exited before upload started: done=%v err=%v", res.done, res.err)
	}
	cancel()
	close(releasePut)

	res := <-resCh
	require.True(t, res.done)
	require.NoError(t, res.err)

	mu.Lock()
	require.Len(t, putPaths, 1)
	mu.Unlock()
	records, total := reporter.accumulator.snapshot()
	require.Empty(t, records)
	require.Zero(t, total)
}
