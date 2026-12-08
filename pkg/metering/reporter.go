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

// Package metering provides configuration validation, canonical SQL value
// sizing, and object-storage reporting for TiCDC changefeed traffic metering.
package metering

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/metering_sdk/common"
	"github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/metering_sdk/storage"
	"github.com/pingcap/metering_sdk/writer"
	"github.com/pingcap/metering_sdk/writer/metering"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

const (
	// RecordVersion1 identifies the flat v1 changefeed metering record format.
	RecordVersion1 = "1"
	// BytesUnit is the MeteringValue unit for byte-denominated traffic metrics.
	BytesUnit = "Bytes"

	reportCategory = "ticdc"
	writeTimeout   = 10 * time.Second
	writeAttempts  = 3
)

// Record represents one changefeed traffic delta uploaded per minute.
type Record struct {
	KeyspaceName   string
	ChangefeedName string
	EffectiveBytes uint64
}

// Reporter uploads per-changefeed traffic deltas synchronously via Metering SDK.
// The caller retains responsibility for in-memory accumulation, scheduling, and
// retaining deltas across unsuccessful Report attempts.
type Reporter struct {
	mu            sync.Mutex
	inner         *meteringwriter.MeteringWriter
	tracker       *uploadTracker
	selfID        string
	uncertainPath string
	closed        bool
}

// uploadTracker records the storage object path passed to Upload. It relies on
// pagination remaining disabled so each Report attempt targets at most one object.
type uploadTracker struct {
	storage.ObjectStorageProvider
	lastUploadPath string
}

func (u *uploadTracker) Upload(ctx context.Context, path string, data io.Reader) error {
	u.lastUploadPath = path
	return u.ObjectStorageProvider.Upload(ctx, path, data)
}

// NewReporter initializes the SDK writer without starting background goroutines.
// It validates the config locally and configures OverwriteExisting = false to
// protect per-minute delta objects. The owner must call Close after all Report
// calls return.
func NewReporter(c *config.MeteringConfig, clusterID string) (*Reporter, error) {
	if !IsEnabled(c) {
		return nil, errors.ErrInvalidServerOption.GenWithStack("metering: destination is required")
	}
	if err := ValidateConfig(c); err != nil {
		return nil, err
	}
	// Replace '-' with '_' because the SDK forbids dashes in self_id path segments.
	selfID := strings.ReplaceAll(strings.TrimSpace(clusterID), "-", "_")
	if selfID == "" {
		return nil, errors.ErrInvalidServerOption.GenWithStack("metering: cluster-id must not be empty")
	}
	provider, err := storage.NewObjectStorageProvider(c.ToProviderConfig())
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalStorageAPI, util.MaskSensitiveDataInURLError(err))
	}
	tracker := &uploadTracker{ObjectStorageProvider: provider}
	return &Reporter{
		inner:   meteringwriter.NewMeteringWriterFromConfig(tracker, config.DefaultConfig().WithOverwriteExisting(false), c),
		tracker: tracker,
		selfID:  selfID,
	}, nil
}

// Report uploads all changefeed delta records for timestamp into one merged object.
// Overwriting an existing object at the same timestamp is disabled; if the object
// already exists on the initial attempt, Report fails immediately with ErrFileExists.
func (r *Reporter) Report(ctx context.Context, timestamp int64, records []Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errors.ErrMeteringReporterClosed.GenWithStackByArgs()
	}
	if r.uncertainPath != "" {
		return errors.ErrMeteringInvalidBatch.GenWithStackByArgs("previous uncertain upload must be resolved before reporting")
	}
	if len(records) == 0 {
		return nil
	}

	items := make([]map[string]any, 0, len(records))
	for _, record := range records {
		if record.KeyspaceName == "" {
			return errors.ErrMeteringInvalidBatch.GenWithStackByArgs("keyspace name must not be empty")
		}
		if record.ChangefeedName == "" {
			return errors.ErrMeteringInvalidBatch.GenWithStackByArgs("changefeed name must not be empty")
		}
		items = append(items, map[string]any{
			"version":    RecordVersion1,
			"cluster_id": record.KeyspaceName,
			"changefeed": record.ChangefeedName,
			"effective_bytes": common.MeteringValue{
				Value: record.EffectiveBytes,
				Unit:  BytesUnit,
			},
		})
	}

	return r.write(ctx, &common.MeteringData{
		SelfID:    r.selfID,
		Timestamp: timestamp,
		Category:  reportCategory,
		Data:      items,
	})
}

// HasUncertainUpload reports whether the last failed Report invoked storage Upload
// and its persistence could not be confirmed before returning an error.
func (r *Reporter) HasUncertainUpload() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.uncertainPath != ""
}

// ResolveUncertainUpload checks storage to determine whether an uncertain upload
// actually persisted. On success, it clears the pending probe path and returns
// whether the object exists; on error, it preserves the path for a later probe.
func (r *Reporter) ResolveUncertainUpload(ctx context.Context) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.uncertainPath == "" {
		return false, nil
	}
	if r.closed {
		return false, errors.ErrMeteringReporterClosed.GenWithStackByArgs()
	}
	probeCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	exists, err := r.tracker.Exists(probeCtx, r.uncertainPath)
	cancel()
	if err != nil {
		return false, errors.WrapError(errors.ErrExternalStorageAPI, util.MaskSensitiveDataInURLError(err))
	}
	r.uncertainPath = ""
	return exists, nil
}

func (r *Reporter) write(ctx context.Context, data *common.MeteringData) (err error) {
	r.tracker.lastUploadPath = ""
	r.uncertainPath = ""
	defer func() {
		if err != nil && r.tracker.lastUploadPath != "" {
			r.uncertainPath = r.tracker.lastUploadPath
		}
	}()

	for attempt := range writeAttempts {
		if attempt > 0 {
			timer := time.NewTimer(time.Duration(attempt) * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
				return errors.WrapError(errors.ErrExternalStorageAPI, ctx.Err())
			case <-timer.C:
			}
		}
		if err = ctx.Err(); err != nil {
			return errors.WrapError(errors.ErrExternalStorageAPI, err)
		}
		hadPriorUpload := r.tracker.lastUploadPath != ""
		attemptCtx, cancel := context.WithTimeout(ctx, writeTimeout)
		err = r.inner.Write(attemptCtx, data)
		cancel()
		if err == nil {
			return nil
		}
		if !errors.Is(err, writer.ErrFileExists) {
			if ctx.Err() != nil || isPermanentUploadError(err) {
				break
			}
			continue
		}
		if hadPriorUpload {
			// A prior attempt confirmed absence before calling Upload, so ErrFileExists on
			// retry means that earlier Upload succeeded on storage.
			return nil
		}
		break
	}
	return errors.WrapError(errors.ErrExternalStorageAPI, util.MaskSensitiveDataInURLError(err))
}

type httpStatusCoder interface {
	HTTPStatusCode() int
}

func isPermanentUploadError(err error) bool {
	var coder httpStatusCoder
	if !errors.As(err, &coder) {
		return false
	}
	switch coder.HTTPStatusCode() {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return true
	default:
		return false
	}
}

// Close releases the SDK writer after an in-flight Report finishes. It is idempotent.
func (r *Reporter) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.closed {
		r.closed = true
		if err := r.inner.Close(); err != nil {
			log.Warn("metering writer close failed",
				zap.Error(errors.WrapError(errors.ErrExternalStorageAPI, util.MaskSensitiveDataInURLError(err))))
		}
	}
}
