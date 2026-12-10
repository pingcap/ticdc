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
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metering"
	"github.com/pingcap/ticdc/pkg/retry"
	"go.uber.org/zap"
)

type Reporter struct {
	uploader    *metering.Uploader
	accumulator *accumulator
}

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

func (r *Reporter) Observe(cfID common.ChangeFeedID, maintainerEpoch, totalBytes uint64) {
	if r == nil {
		return
	}
	r.accumulator.observe(cfID, maintainerEpoch, totalBytes)
}

func (r *Reporter) Forget(cfID common.ChangeFeedID) {
	if r == nil {
		return
	}
	r.accumulator.forget(cfID)
}

// Run periodically uploads pending traffic deltas once per minute until ctx is canceled.
// ErrFileExists defers the batch to the next minute slot; any other error after exhausting
// per-upload retries is returned so the coordinator resigns without running a shutdown flush.
func (r *Reporter) Run(ctx context.Context) error {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.flushOnShutdown()
			return nil
		case tickTime := <-ticker.C:
			err := r.reportAt(ctx, tickTime)
			if errors.Is(err, context.Canceled) {
				r.flushOnShutdown()
				return nil
			}
			if err != nil && !errors.Is(err, writer.ErrFileExists) {
				log.Error("upload traffic metering delta failed",
					zap.Int64("timestamp", tickTime.Truncate(time.Minute).Unix()),
					zap.Error(err))
				return err
			}
		}
	}
}

func (r *Reporter) reportAt(ctx context.Context, reportTime time.Time) error {
	records, total := r.accumulator.snapshot()
	if len(records) == 0 {
		return nil
	}
	ts := reportTime.Truncate(time.Minute).Unix()

	start := time.Now()
	err := r.uploader.Upload(ctx, ts, records)
	uploadDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return err
		}
		if errors.Is(err, writer.ErrFileExists) {
			uploadErrorTotal.WithLabelValues("conflict").Inc()
			return err
		}
		uploadErrorTotal.WithLabelValues("failure").Inc()
		return err
	}

	r.accumulator.commit(records)
	uploadedBytesTotal.Add(float64(total))
	return nil
}

func (r *Reporter) flushOnShutdown() {
	// Start from the next whole-minute slot because the current minute is typically already
	// occupied by the periodic upload (OverwriteExisting = false). On ErrFileExists from rapid
	// failovers, advance by 1 minute per retry (up to 5 tries within the 10s shutdown budget).
	flushTS := time.Now().Truncate(time.Minute).Add(time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err := retry.Do(ctx, func() error {
		err := r.reportAt(ctx, flushTS)
		if errors.Is(err, writer.ErrFileExists) {
			flushTS = flushTS.Add(time.Minute)
		}
		return err
	}, retry.WithMaxTries(5),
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

func (r *Reporter) Close() {
	r.accumulator.deleteAllMetrics()
	if r.uploader != nil {
		r.uploader.Close()
	}
}
