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
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/log"
	meteringCommon "github.com/pingcap/metering_sdk/common"
	"github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/metering_sdk/storage"
	"github.com/pingcap/metering_sdk/writer"
	metering "github.com/pingcap/metering_sdk/writer/metering"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/retry"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

const (
	RecordVersion1 = "1"
	BytesUnit      = "Bytes"
)

type Record struct {
	ChangefeedID   common.ChangeFeedID
	EffectiveBytes uint64
}

type Uploader struct {
	mu         sync.Mutex
	writer     *metering.MeteringWriter
	tracker    *uploadTracker
	replacer   *strings.Replacer
	selfID     string
	uploadedTS int64
	closed     bool
}

type sanitizedError struct {
	err     error
	message string
}

func (e *sanitizedError) Error() string { return e.message }

func (e *sanitizedError) Unwrap() error { return e.err }

func newErrorReplacer(c *config.MeteringConfig) *strings.Replacer {
	if c == nil {
		return nil
	}
	var pairs []string
	add := func(val, replacement string) {
		if val != "" && val != replacement {
			pairs = append(pairs, val, replacement)
		}
	}
	if endpoint := strings.TrimRight(strings.TrimSpace(c.Endpoint), "/"); endpoint != "" {
		add(endpoint, util.MaskSensitiveDataInEndpoint(endpoint))
	}
	if c.AWS != nil {
		add(c.AWS.AccessKey, "xxxxx")
		add(c.AWS.SecretAccessKey, "xxxxx")
		add(c.AWS.SessionToken, "xxxxx")
	}
	if c.OSS != nil {
		add(c.OSS.AccessKey, "xxxxx")
		add(c.OSS.SecretAccessKey, "xxxxx")
		add(c.OSS.SessionToken, "xxxxx")
	}
	if c.COS != nil {
		add(c.COS.AccessKey, "xxxxx")
		add(c.COS.SecretAccessKey, "xxxxx")
		add(c.COS.SessionToken, "xxxxx")
	}
	if c.TOS != nil {
		add(c.TOS.AccessKey, "xxxxx")
		add(c.TOS.SecretAccessKey, "xxxxx")
		add(c.TOS.SessionToken, "xxxxx")
	}
	if c.Azure != nil {
		add(c.Azure.AccountKey, "xxxxx")
		add(c.Azure.SASToken, "xxxxx")
	}
	if len(pairs) == 0 {
		return nil
	}
	return strings.NewReplacer(pairs...)
}

func sanitizeStorageError(err error, replacer *strings.Replacer) error {
	if err == nil {
		return nil
	}
	err = util.MaskSensitiveDataInURLError(err)
	if replacer == nil {
		return err
	}
	msg := replacer.Replace(err.Error())
	if msg == err.Error() {
		return err
	}
	return &sanitizedError{err: err, message: msg}
}

// uploadTracker records whether the active write attempt invoked storage Upload so a
// retry hitting ErrFileExists can recognize that an earlier attempt already persisted.
type uploadTracker struct {
	storage.ObjectStorageProvider
	uploaded bool
}

func (u *uploadTracker) Upload(ctx context.Context, path string, data io.Reader) error {
	u.uploaded = true
	return u.ObjectStorageProvider.Upload(ctx, path, data)
}

func NewUploader(c *config.MeteringConfig, clusterID string, coordinatorVersion int64) (*Uploader, error) {
	// Replace '-' with '_' because the SDK forbids dashes in self_id path segments.
	normalizedClusterID := strings.ReplaceAll(strings.TrimSpace(clusterID), "-", "_")
	if normalizedClusterID == "" {
		return nil, errors.ErrInvalidServerOption.GenWithStack("metering: cluster-id must not be empty")
	}
	if coordinatorVersion < 0 {
		return nil, errors.ErrInvalidServerOption.GenWithStack("metering: coordinator version must be non-negative")
	}
	replacer := newErrorReplacer(c)
	provider, err := storage.NewObjectStorageProvider(c.ToProviderConfig())
	if err != nil {
		return nil, errors.WrapError(errors.ErrExternalStorageAPI, sanitizeStorageError(err, replacer))
	}
	tracker := &uploadTracker{ObjectStorageProvider: provider}
	return &Uploader{
		writer:   metering.NewMeteringWriterFromConfig(tracker, config.DefaultConfig().WithOverwriteExisting(false), c),
		tracker:  tracker,
		replacer: replacer,
		selfID:   fmt.Sprintf("%s_%d", normalizedClusterID, coordinatorVersion),
	}, nil
}

func (u *Uploader) Upload(ctx context.Context, timestamp int64, records []Record) error {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return errors.ErrInternalCheckFailed.GenWithStackByArgs("metering uploader is closed")
	}
	if len(records) == 0 {
		return nil
	}

	items := make([]map[string]any, 0, len(records))
	for _, record := range records {
		items = append(items, map[string]any{
			"version":    RecordVersion1,
			"cluster_id": record.ChangefeedID.Keyspace(),
			"changefeed": record.ChangefeedID.Name(),
			"effective_bytes": meteringCommon.MeteringValue{
				Value: record.EffectiveBytes,
				Unit:  BytesUnit,
			},
		})
	}

	return u.write(ctx, &meteringCommon.MeteringData{
		SelfID:    u.selfID,
		Timestamp: timestamp,
		Category:  "ticdc",
		Data:      items,
	})
}

func (u *Uploader) write(ctx context.Context, data *meteringCommon.MeteringData) error {
	u.tracker.uploaded = u.uploadedTS == data.Timestamp

	// Retry transient storage/network failures so periodic uploads do not immediately fail and trigger
	// coordinator resign (which drops unreported in-memory deltas). With 5 tries, an 8s per-attempt
	// timeout, and 1s-5s backoff, fast failures recover over ~6s-15s while worst-case timeouts stay
	// within the 60s reporting interval (5*8s + 15s = 55s); shutdown flushes remain capped by ctx (10s).
	err := retry.Do(ctx, func() error {
		ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		err := u.writer.Write(ctx, data)
		cancel()
		if err == nil {
			return nil
		}
		if errors.Is(err, writer.ErrFileExists) && u.tracker.uploaded {
			// A prior attempt confirmed absence before calling Upload, and self_id isolates
			// this coordinator term, so ErrFileExists means that earlier Upload succeeded.
			return nil
		}
		return err
	}, retry.WithBackoffBaseDelay(1000),
		retry.WithBackoffMaxDelay(5000),
		retry.WithMaxTries(5),
		retry.WithIsRetryableErr(isRetryableUploadError),
	)
	u.uploadedTS = 0
	if err != nil && u.tracker.uploaded {
		u.uploadedTS = data.Timestamp
	}
	return errors.WrapError(errors.ErrExternalStorageAPI, sanitizeStorageError(err, u.replacer))
}

// httpStatusCoder matches errors exposing an HTTP status code (such as AWS S3
// smithy responses) to fail fast on 401/403/404; providers whose SDK errors do
// not implement this interface fall back to the 5-try retry limit.
type httpStatusCoder interface {
	error
	HTTPStatusCode() int
}

func isRetryableUploadError(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, writer.ErrFileExists) {
		return false
	}
	var coder httpStatusCoder
	if errors.As(err, &coder) {
		switch coder.HTTPStatusCode() {
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
			return false
		}
	}
	return true
}

func (u *Uploader) Close() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.closed {
		return
	}
	u.closed = true
	if err := u.writer.Close(); err != nil {
		log.Warn("close traffic metering writer failed",
			zap.Error(errors.WrapError(errors.ErrExternalStorageAPI, sanitizeStorageError(err, u.replacer))))
	}
}
