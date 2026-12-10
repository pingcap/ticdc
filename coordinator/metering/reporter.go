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
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/metering_sdk/writer"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metering"
	"github.com/pingcap/ticdc/pkg/retry"
	"go.uber.org/zap"
)

const (
	reportInterval       = time.Minute
	shutdownFlushTimeout = 10 * time.Second
	maxShutdownAttempts  = 5
)

// Reporter owns per-changefeed traffic aggregation and schedules per-minute delta
// uploads and shutdown flush for one coordinator term.
type Reporter struct {
	uploader    *metering.Uploader
	accumulator *accumulator
}

// New initializes the coordinator metering Reporter from the global server config.
// It returns (nil, nil) when metering is disabled locally.
func New() (*Reporter, error) {
	serverCfg := config.GetGlobalServerConfig()
	if serverCfg == nil || !metering.IsEnabled(serverCfg.Metering) {
		return nil, nil
	}
	uploader, err := metering.NewUploader(serverCfg.Metering, serverCfg.ClusterID)
	if err != nil {
		return nil, err
	}
	return &Reporter{
		uploader:    uploader,
		accumulator: newAccumulator(),
	}, nil
}

// New4Test creates an in-memory Reporter without an object storage uploader for unit tests.
func New4Test() *Reporter {
	return &Reporter{
		accumulator: newAccumulator(),
	}
}

// Anchor records the initial (maintainer_epoch, metering_bytes) baseline for cfID
// without adding historical totals to pending bytes.
func (r *Reporter) Anchor(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
	if r == nil {
		return
	}
	r.accumulator.anchor(cfID, maintainerEpoch, totalBytes)
}

// Observe records a cumulative metering report from a maintainer for cfID.
func (r *Reporter) Observe(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
	if r == nil {
		return
	}
	r.accumulator.observe(cfID, maintainerEpoch, totalBytes)
}

// Forget releases baseline tracking for cfID while preserving unreported pending bytes.
func (r *Reporter) Forget(cfID common.ChangeFeedID) {
	if r == nil {
		return
	}
	r.accumulator.forget(cfID)
}

// PendingBytes returns a sorted snapshot of unreported per-changefeed records and total bytes.
func (r *Reporter) PendingBytes() ([]metering.Record, uint64) {
	if r == nil {
		return nil, 0
	}
	return r.accumulator.snapshot()
}

// Run periodically uploads pending traffic deltas once per minute until ctx is canceled.
// ErrFileExists defers the batch to the next minute slot; any other error after exhausting
// per-upload retries is returned so the coordinator resigns without running a shutdown flush.
func (r *Reporter) Run(ctx context.Context) error {
	ticker := time.NewTicker(reportInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.flushOnShutdown()
			return nil
		case tickTime := <-ticker.C:
			if done, err := r.handleTick(ctx, tickTime); done || err != nil {
				return err
			}
		}
	}
}

func (r *Reporter) handleTick(ctx context.Context, tickTime time.Time) (bool, error) {
	uploadCtx, cleanup := withShutdownGrace(ctx, shutdownFlushTimeout)
	err := r.reportAt(uploadCtx, tickTime)
	cleanup()

	if ctx.Err() != nil {
		if err == nil || errors.Is(err, writer.ErrFileExists) {
			r.flushOnShutdown()
		}
		return true, nil
	}
	if err != nil && !errors.Is(err, writer.ErrFileExists) {
		return true, err
	}
	return false, nil
}

func withShutdownGrace(parent context.Context, grace time.Duration) (context.Context, func()) {
	uploadCtx, cancel := context.WithCancel(context.WithoutCancel(parent))
	var mu sync.Mutex
	var timer *time.Timer
	done := false
	stopWatch := context.AfterFunc(parent, func() {
		mu.Lock()
		defer mu.Unlock()
		if !done {
			timer = time.AfterFunc(grace, cancel)
		}
	})
	cleanup := func() {
		stopWatch()
		mu.Lock()
		done = true
		if timer != nil {
			timer.Stop()
		}
		mu.Unlock()
		cancel()
	}
	return uploadCtx, cleanup
}

func (r *Reporter) reportAt(ctx context.Context, reportTime time.Time) error {
	records, total := r.accumulator.snapshot()
	if len(records) == 0 {
		return nil
	}
	ts := reportTime.Truncate(time.Minute).Unix()

	err := r.uploader.Upload(ctx, ts, records)
	if err != nil {
		if errors.Is(err, writer.ErrFileExists) {
			uploadErrorTotal.WithLabelValues(uploadErrorReasonConflict).Inc()
			log.Warn("traffic metering object already exists, deferring upload to next minute",
				zap.Int64("timestamp", ts),
				zap.Int("recordCount", len(records)),
				zap.Error(err))
			return err
		}
		uploadErrorTotal.WithLabelValues(uploadErrorReasonFailure).Inc()
		log.Error("upload traffic metering delta failed",
			zap.Int64("timestamp", ts),
			zap.Int("recordCount", len(records)),
			zap.Error(err))
		return err
	}

	r.accumulator.commit(records)
	uploadedBytesTotal.Add(float64(total))
	return nil
}

// flushOnShutdown performs a best-effort bounded flush of unreported pending deltas before exit.
func (r *Reporter) flushOnShutdown() {
	if !r.accumulator.hasPending() {
		return
	}
	flushTS := time.Now().Truncate(time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), shutdownFlushTimeout)
	defer cancel()

	err := retry.Do(ctx, func() error {
		flushTS = flushTS.Add(time.Minute)
		return r.reportAt(ctx, flushTS)
	}, retry.WithMaxTries(maxShutdownAttempts),
		retry.WithIsRetryableErr(func(err error) bool {
			return errors.Is(err, writer.ErrFileExists)
		}),
	)
	if err == nil {
		return
	}
	log.Error("flush traffic metering on shutdown failed",
		zap.Int64("timestamp", flushTS.Unix()),
		zap.Error(err))
}

// Close releases the underlying storage uploader and deletes per-changefeed gauges
// tracked by this coordinator term.
func (r *Reporter) Close() {
	r.accumulator.deleteAllMetrics()
	if r.uploader != nil {
		r.uploader.Close()
	}
}
