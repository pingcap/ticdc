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
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/metering_sdk/writer"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metering"
	"go.uber.org/zap"
)

const (
	reportInterval       = time.Minute
	shutdownFlushTimeout = 10 * time.Second
	maxShutdownAttempts  = 5
)

// Reporter schedules per-minute delta uploads and shutdown flush for one coordinator term.
type Reporter struct {
	uploader    *metering.Uploader
	accumulator *Accumulator
}

// New initializes the coordinator metering Reporter and its Accumulator from the
// global server config. It returns (nil, nil) when metering is disabled locally.
func New() (*Reporter, error) {
	serverCfg := config.GetGlobalServerConfig()
	if serverCfg == nil || !metering.IsEnabled(serverCfg.Metering) {
		return nil, nil
	}
	uploader, err := metering.NewUploader(serverCfg.Metering, serverCfg.ClusterID)
	if err != nil {
		return nil, err
	}
	return NewReporter(uploader, NewAccumulator()), nil
}

// NewReporter wraps a configured storage uploader and accumulator into a scheduled Reporter.
func NewReporter(uploader *metering.Uploader, accumulator *Accumulator) *Reporter {
	return &Reporter{
		uploader:    uploader,
		accumulator: accumulator,
	}
}

// Accumulator returns the in-memory accumulator bound to this reporter.
func (r *Reporter) Accumulator() *Accumulator {
	return r.accumulator
}

// Run periodically uploads pending traffic deltas at whole-minute boundaries until ctx is canceled.
// ErrFileExists defers the batch to the next minute slot; any other error after exhausting
// per-upload retries is returned so the coordinator resigns without running a shutdown flush.
func (r *Reporter) Run(ctx context.Context) error {
	next := time.Now().Truncate(reportInterval).Add(reportInterval)

	for waitUntil(ctx, next) {
		if err := r.reportAt(ctx, next); err != nil {
			if ctx.Err() != nil {
				break
			}
			if !errors.Is(err, writer.ErrFileExists) {
				return err
			}
		}
		next = next.Add(reportInterval)
		if now := time.Now(); !now.Before(next) {
			next = now.Truncate(reportInterval).Add(reportInterval)
		}
	}
	r.flushOnShutdown()
	return nil
}

// waitUntil blocks until deadline or ctx cancellation and reports whether deadline was reached.
func waitUntil(ctx context.Context, deadline time.Time) bool {
	wait := time.Until(deadline)
	if wait <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (r *Reporter) reportAt(ctx context.Context, reportTime time.Time) error {
	snap := r.accumulator.Snapshot()
	if len(snap.Records) == 0 {
		return nil
	}
	ts := reportTime.Truncate(time.Minute).Unix()

	err := r.uploader.Upload(ctx, ts, snap.Records)
	if err != nil {
		if ctx.Err() == nil {
			if errors.Is(err, writer.ErrFileExists) {
				uploadConflictTotal.Inc()
				log.Warn("traffic metering object already exists, deferring upload to next minute",
					zap.Int64("timestamp", ts),
					zap.Int("recordCount", len(snap.Records)),
					zap.Error(err))
			} else {
				uploadFailureTotal.Inc()
				log.Error("upload traffic metering delta failed",
					zap.Int64("timestamp", ts),
					zap.Int("recordCount", len(snap.Records)),
					zap.Error(err))
			}
		}
		return err
	}

	r.accumulator.Commit(snap)
	uploadedBytesTotal.Add(float64(snap.Total))
	return nil
}

// flushOnShutdown performs a best-effort bounded flush of unreported pending deltas before exit.
func (r *Reporter) flushOnShutdown() {
	if !r.accumulator.HasPending() {
		return
	}
	flushTS := time.Now().Truncate(time.Minute).Add(time.Minute)
	flushCtx, cancel := context.WithTimeout(context.Background(), shutdownFlushTimeout)
	defer cancel()

	var err error
	for range maxShutdownAttempts {
		err = r.reportAt(flushCtx, flushTS)
		if err == nil || !errors.Is(err, writer.ErrFileExists) || flushCtx.Err() != nil {
			break
		}
		flushTS = flushTS.Add(time.Minute)
	}
	if err != nil {
		if flushCtx.Err() != nil {
			uploadFailureTotal.Inc()
		}
		log.Error("flush traffic metering on shutdown failed",
			zap.Int64("timestamp", flushTS.Unix()),
			zap.Error(err))
	}
}

// Close releases the underlying storage uploader and deletes per-changefeed gauges
// tracked by this coordinator term.
func (r *Reporter) Close() {
	r.accumulator.deleteAllMetrics()
	r.uploader.Close()
}
