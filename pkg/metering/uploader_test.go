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

package metering_test

import (
	"compress/gzip"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/metering_sdk/reader/metering"
	"github.com/pingcap/metering_sdk/storage"
	"github.com/pingcap/metering_sdk/writer"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metering"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

func TestUploaderRecords(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	dir := t.TempDir()
	cfg := config.NewMeteringConfig().WithLocalFS(dir).WithPrefix("test").WithSharedPoolID("1234567890123456789")
	const total = uint64(1<<53 + 1)
	records := []metering.Record{
		{
			ChangefeedID:   common.NewChangeFeedIDWithName("changefeed-1", "12345678901234567890"),
			EffectiveBytes: total,
		},
		{
			ChangefeedID:   common.NewChangeFeedIDWithName("changefeed-2", "12345678901234567891"),
			EffectiveBytes: 42,
		},
	}
	u, err := metering.NewUploader(cfg, "cluster-a", 1)
	require.NoError(t, err)
	defer u.Close()

	ts := time.Now().Truncate(time.Minute).Unix()
	require.NoError(t, u.Upload(t.Context(), ts, records))

	checkRecords := func(timestamp int64, selfID string, expected []metering.Record) {
		t.Helper()
		base := filepath.Join(dir, "test/metering/ru", strconv.FormatInt(timestamp, 10), "ticdc/1234567890123456789")
		f, openErr := os.Open(filepath.Join(base, selfID+"-0.json.gz"))
		require.NoError(t, openErr)
		gz, gzErr := gzip.NewReader(f)
		require.NoError(t, gzErr)
		var payload struct {
			Timestamp    int64  `json:"timestamp"`
			Category     string `json:"category"`
			SelfID       string `json:"self_id"`
			SharedPoolID string `json:"shared_pool_id"`
			Part         int    `json:"part"`
			Data         []struct {
				Version        string `json:"version"`
				ClusterID      string `json:"cluster_id"`
				Changefeed     string `json:"changefeed"`
				EffectiveBytes struct {
					Value uint64 `json:"value"`
					Unit  string `json:"unit"`
				} `json:"effective_bytes"`
			} `json:"data"`
		}
		require.NoError(t, json.UnmarshalRead(gz, &payload, json.RejectUnknownMembers(true)))
		require.NoError(t, gz.Close())
		require.NoError(t, f.Close())
		require.Equal(t, timestamp, payload.Timestamp)
		require.Equal(t, "ticdc", payload.Category)
		require.Equal(t, selfID, payload.SelfID)
		require.Equal(t, "1234567890123456789", payload.SharedPoolID)
		require.Zero(t, payload.Part)
		require.Len(t, payload.Data, len(expected))
		for i, rec := range expected {
			require.Equal(t, metering.RecordVersion1, payload.Data[i].Version)
			require.Equal(t, rec.ChangefeedID.Keyspace(), payload.Data[i].ClusterID)
			require.Equal(t, rec.ChangefeedID.Name(), payload.Data[i].Changefeed)
			require.Equal(t, rec.EffectiveBytes, payload.Data[i].EffectiveBytes.Value)
			require.Equal(t, metering.BytesUnit, payload.Data[i].EffectiveBytes.Unit)
		}
	}
	checkRecords(ts, "cluster_a_1", records)

	provider, err := storage.NewObjectStorageProvider(cfg.ToProviderConfig())
	require.NoError(t, err)
	reader := meteringreader.NewMeteringReader(provider, config.DefaultConfig())
	defer reader.Close()
	path := fmt.Sprintf("metering/ru/%d/ticdc/1234567890123456789/cluster_a_1-0.json.gz", ts)
	info, err := reader.GetFileInfo(path)
	require.NoError(t, err)
	require.Equal(t, "cluster_a_1", info.SelfID)
	data, err := reader.ReadFile(t.Context(), path)
	require.NoError(t, err)
	require.Len(t, data.Data, 2)
	require.Equal(t, "12345678901234567890", data.Data[0]["cluster_id"])

	updated := []metering.Record{{
		ChangefeedID:   common.NewChangeFeedIDWithName("changefeed-1", "12345678901234567890"),
		EffectiveBytes: 99,
	}}
	err = u.Upload(t.Context(), ts, updated)
	require.ErrorIs(t, err, writer.ErrFileExists)
	checkRecords(ts, "cluster_a_1", records)

	// Overlapping coordinator terms target distinct objects and do not overwrite each other.
	u2, err := metering.NewUploader(cfg, "cluster-a", 2)
	require.NoError(t, err)
	defer u2.Close()
	require.NoError(t, u2.Upload(t.Context(), ts, updated))
	checkRecords(ts, "cluster_a_1", records)
	checkRecords(ts, "cluster_a_2", updated)

	nextTS := ts + 60
	require.NoError(t, u.Upload(t.Context(), nextTS, updated))
	checkRecords(ts, "cluster_a_1", records)
	checkRecords(nextTS, "cluster_a_1", updated)

	u.Close()
	u.Close()
	err = u.Upload(t.Context(), nextTS+60, records)
	require.ErrorIs(t, err, errors.ErrInternalCheckFailed)
	require.ErrorContains(t, err, "closed")
}

func TestUploaderUploadFailuresAndExists(t *testing.T) {
	for _, tc := range []struct {
		name              string
		failures          int
		failureStatusCode int
		headFailures      int
		fileExists        bool
		putPersisted      bool
		cancelUpload      bool
	}{
		{name: "last attempt succeeds", failures: 4},
		{name: "retry exhausted", failures: 5},
		{name: "permanent forbidden error fails without retry", failures: 5, failureStatusCode: http.StatusForbidden},
		{name: "file already exists", fileExists: true},
		{name: "head failure before pre-existing file", headFailures: 1, fileExists: true},
		{name: "put persisted before transient error", failures: 1, putPersisted: true},
		{name: "cancel in-flight upload", cancelUpload: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			var (
				mu       sync.Mutex
				paths    []string
				payloads [][]byte
			)
			heads := 0
			persistedOnPut := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch r.Method {
				case http.MethodHead:
					heads++
					if heads <= tc.headFailures {
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
					if tc.fileExists || persistedOnPut {
						w.WriteHeader(http.StatusOK)
						return
					}
					w.WriteHeader(http.StatusNotFound)
				case http.MethodPut:
					payload, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read upload: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					paths = append(paths, r.URL.Path)
					payloads = append(payloads, payload)
					if tc.cancelUpload {
						cancel()
						<-r.Context().Done()
						return
					}
					if tc.putPersisted {
						persistedOnPut = true
					}
					if len(paths) <= tc.failures {
						statusCode := tc.failureStatusCode
						if statusCode == 0 {
							statusCode = http.StatusBadRequest
						}
						w.WriteHeader(statusCode)
						_, _ = io.WriteString(w, "<Error><Code>InvalidRequest</Code><Message>injected upload failure</Message></Error>")
						return
					}
					w.WriteHeader(http.StatusOK)
				default:
					t.Errorf("unexpected storage operation: %s", r.Method)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			cfg := config.NewMeteringConfig().WithS3("us-east-1", "bucket").WithEndpoint(server.URL).
				WithAWSConfig(&config.MeteringAWSConfig{AccessKey: "test", SecretAccessKey: "test", S3ForcePathStyle: true})
			uploader, err := metering.NewUploader(cfg, "default", 1)
			require.NoError(t, err)
			defer uploader.Close()
			ts := time.Now().Truncate(time.Minute).Unix()
			err = uploader.Upload(ctx, ts, []metering.Record{
				{ChangefeedID: common.NewChangeFeedIDWithName("payments", "tenant-a"), EffectiveBytes: 42},
			})
			mu.Lock()
			gotHeads := heads
			gotPaths := slices.Clone(paths)
			gotPayloads := slices.Clone(payloads)
			mu.Unlock()
			require.Greater(t, gotHeads, 0, "OverwriteExisting = false must check object existence first")
			switch {
			case tc.fileExists:
				require.ErrorIs(t, err, writer.ErrFileExists)
				require.Equal(t, tc.headFailures+1, gotHeads, "ErrFileExists must not be retried")
				require.Empty(t, gotPaths)
			case tc.putPersisted:
				require.NoError(t, err)
				require.Equal(t, 2, gotHeads)
				require.Len(t, gotPaths, 1, "already-persisted batch must commit without duplicate PUT")
			case tc.cancelUpload:
				require.ErrorIs(t, err, context.Canceled)
				require.Len(t, gotPaths, 1, "cancellation must stop further uploads")
			case tc.failureStatusCode != 0:
				require.Error(t, err)
				require.Len(t, gotPaths, 1, "permanent HTTP error must fail fast without retrying")
			case tc.failures == 5:
				require.ErrorContains(t, err, "injected upload failure")
				require.Len(t, gotPaths, 5, "upload must terminate after the configured retry budget")
			default:
				require.NoError(t, err)
				require.Len(t, gotPaths, tc.failures+1)
			}
			for i := 1; i < len(gotPaths); i++ {
				require.Equal(t, gotPaths[0], gotPaths[i], "retry must retain the batch identity")
				require.Equal(t, gotPayloads[0], gotPayloads[i], "retry must retain the batch content")
			}
		})
	}
}

func TestUploaderCancellationAndValidation(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
	dir := t.TempDir()
	_, err := metering.NewUploader(config.NewMeteringConfig().WithLocalFS(dir), "   ", 1)
	require.ErrorIs(t, err, errors.ErrInvalidServerOption)
	_, err = metering.NewUploader(config.NewMeteringConfig().WithLocalFS(dir), "default", -1)
	require.ErrorIs(t, err, errors.ErrInvalidServerOption)

	u, err := metering.NewUploader(config.NewMeteringConfig().WithLocalFS(dir), "default", 1)
	require.NoError(t, err)
	defer u.Close()

	ts := time.Now().Truncate(time.Minute).Unix()
	records := []metering.Record{{ChangefeedID: common.NewChangeFeedIDWithName("payments", "tenant-a"), EffectiveBytes: 10}}
	require.NoError(t, u.Upload(t.Context(), ts, nil))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, u.Upload(ctx, ts, records), context.Canceled)

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestUploaderSanitizesSDKErrors(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	cfg := config.NewMeteringConfig().
		WithS3("us-west-2", "metering-bucket").
		WithEndpoint("https://user:metering-endpoint-password@s3.example.com?token=metering-endpoint-token&region=west").
		WithAWSConfig(&config.MeteringAWSConfig{
			AccessKey:       "metering-access",
			SecretAccessKey: "metering-secret",
			SessionToken:    "metering-token",
		})
	u, err := metering.NewUploader(cfg, "default", 1)
	require.NoError(t, err)
	defer u.Close()

	err = u.Upload(t.Context(), time.Now().Truncate(time.Minute).Unix(), []metering.Record{
		{ChangefeedID: common.NewChangeFeedIDWithName("payments", "tenant-a"), EffectiveBytes: 10},
	})
	require.ErrorIs(t, err, errors.ErrExternalStorageAPI)
	require.Contains(t, err.Error(), "region=west")
	for _, secret := range []string{
		"metering-endpoint-password", "metering-endpoint-token",
		"metering-access", "metering-secret", "metering-token",
	} {
		require.NotContains(t, err.Error(), secret)
	}
}
