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
	pkgmetering "github.com/pingcap/ticdc/pkg/metering"
	"go.uber.org/zap"
)

const (
	reportInterval       = time.Minute
	shutdownFlushTimeout = 10 * time.Second
	maxShutdownAttempts  = 5
)

// Reporter schedules per-minute delta uploads and shutdown flush for one coordinator term.
type Reporter struct {
	reporter         *pkgmetering.Reporter
	accumulator      *Accumulator
	uncertainTS      int64
	uncertainRecords []pkgmetering.Record
}

// New initializes the coordinator metering Reporter and its Accumulator from the
// global server config. It returns (nil, nil) when metering is disabled locally.
func New() (*Reporter, error) {
	serverCfg := config.GetGlobalServerConfig()
	if serverCfg == nil || !pkgmetering.IsEnabled(serverCfg.Metering) {
		return nil, nil
	}
	reporter, err := pkgmetering.NewReporter(serverCfg.Metering, serverCfg.ClusterID)
	if err != nil {
		return nil, err
	}
	return NewReporter(reporter, NewAccumulator()), nil
}

// NewReporter wraps a configured storage reporter and accumulator into a scheduled Reporter.
func NewReporter(reporter *pkgmetering.Reporter, accumulator *Accumulator) *Reporter {
	return &Reporter{
		reporter:    reporter,
		accumulator: accumulator,
	}
}

// Accumulator returns the in-memory accumulator bound to this reporter.
func (r *Reporter) Accumulator() *Accumulator {
	return r.accumulator
}

// Run periodically uploads pending traffic deltas at whole-minute boundaries until ctx is canceled.
func (r *Reporter) Run(ctx context.Context) error {
	next := time.Now().Truncate(reportInterval).Add(reportInterval)

	for waitUntil(ctx, next) {
		// reportAt logs its own failures; the pending bytes stay in the accumulator
		// and are retried on the next tick.
		_ = r.reportAt(ctx, next)
		next = next.Add(reportInterval)
		if now := time.Now(); !now.Before(next) {
			next = now.Truncate(reportInterval).Add(reportInterval)
		}
	}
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

func (r *Reporter) resolveUncertain(ctx context.Context) error {
	if len(r.uncertainRecords) == 0 {
		return nil
	}
	persisted, err := r.reporter.ResolveUncertainUpload(ctx)
	if err != nil {
		log.Warn("failed to verify uncertain traffic metering upload",
			zap.Int64("timestamp", r.uncertainTS),
			zap.Int("recordCount", len(r.uncertainRecords)),
			zap.Error(err))
		return err
	}
	if persisted {
		r.accumulator.Commit(r.uncertainRecords)
	}
	r.uncertainTS = 0
	r.uncertainRecords = nil
	return nil
}

func (r *Reporter) reportAt(ctx context.Context, reportTime time.Time) error {
	if err := r.resolveUncertain(ctx); err != nil {
		return err
	}
	records, _ := r.accumulator.Snapshot()
	if len(records) == 0 {
		return nil
	}
	ts := reportTime.Truncate(time.Minute).Unix()

	err := r.reporter.Report(ctx, ts, records)
	if err != nil {
		if r.reporter.HasUncertainUpload() {
			r.uncertainTS = ts
			r.uncertainRecords = records
		}
		log.Warn("failed to upload traffic metering delta",
			zap.Int64("timestamp", ts),
			zap.Int("recordCount", len(records)),
			zap.Error(err))
		return err
	}

	r.accumulator.Commit(records)
	return nil
}

// FlushOnShutdown performs a best-effort bounded flush of unreported pending deltas before exit.
func (r *Reporter) FlushOnShutdown() {
	if !r.accumulator.HasPending() && len(r.uncertainRecords) == 0 {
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
		log.Warn("shutdown traffic metering flush did not complete",
			zap.Int64("timestamp", flushTS.Unix()),
			zap.Error(err))
	}
}

// Close releases the underlying storage reporter.
func (r *Reporter) Close() {
	r.reporter.Close()
}
