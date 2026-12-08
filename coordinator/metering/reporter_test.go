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
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	meteringconfig "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/ticdc/pkg/common"
	pkgmetering "github.com/pingcap/ticdc/pkg/metering"
	"github.com/stretchr/testify/require"
)

type decodedMeteringFile struct {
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

func TestReporterResolvesUncertainUploadAndClose(t *testing.T) {
	for _, tc := range []struct {
		name            string
		persistOnFinal  bool
		expectedNextVal uint64
	}{
		{name: "persisted on final attempt commits prior batch", persistOnFinal: true, expectedNextVal: 250},
		{name: "not persisted merges prior batch into next minute", persistOnFinal: false, expectedNextVal: 750},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t1 := time.Now().Truncate(time.Minute)
			t2 := t1.Add(time.Minute)
			t1Seg := "/" + strconv.FormatInt(t1.Unix(), 10) + "/"
			t2Seg := "/" + strconv.FormatInt(t2.Unix(), 10) + "/"

			var mu sync.Mutex
			objects := make(map[string]decodedMeteringFile)
			t1PutCount := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch r.Method {
				case http.MethodHead:
					if _, ok := objects[r.URL.Path]; ok {
						w.WriteHeader(http.StatusOK)
					} else {
						w.WriteHeader(http.StatusNotFound)
					}
				case http.MethodPut:
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read upload: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					gz, err := gzip.NewReader(bytes.NewReader(body))
					if err != nil {
						t.Errorf("gzip reader: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					var payload decodedMeteringFile
					if err := json.NewDecoder(gz).Decode(&payload); err != nil {
						t.Errorf("decode upload: %v", err)
						_ = gz.Close()
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if err := gz.Close(); err != nil {
						t.Errorf("close gzip: %v", err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}

					if strings.Contains(r.URL.Path, t1Seg) {
						t1PutCount++
						if tc.persistOnFinal && t1PutCount == 3 {
							objects[r.URL.Path] = payload
						}
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					objects[r.URL.Path] = payload
					w.WriteHeader(http.StatusOK)
				default:
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))
			defer server.Close()

			cfg := meteringconfig.NewMeteringConfig().WithS3("us-east-1", "bucket").WithEndpoint(server.URL).
				WithAWSConfig(&meteringconfig.MeteringAWSConfig{AccessKey: "test", SecretAccessKey: "test", S3ForcePathStyle: true})
			inner, err := pkgmetering.NewReporter(cfg, "cluster-1")
			require.NoError(t, err)

			acc := NewAccumulator()
			mr := NewReporter(inner, acc)
			cf := common.NewChangeFeedIDWithName("cf-a", "ks-a")
			acc.Anchor(cf, 0, 0)
			acc.Observe(cf, 1, 500)

			// All attempts fail on t1, leaving upload persistence uncertain.
			err = mr.reportAt(t.Context(), t1)
			require.Error(t, err)
			require.True(t, inner.HasUncertainUpload())
			require.Len(t, mr.uncertainRecords, 1)

			// Additional bytes arrive before t2; reportAt(t2) must probe t1 first.
			acc.Observe(cf, 1, 750)
			require.NoError(t, mr.reportAt(t.Context(), t2))
			require.False(t, inner.HasUncertainUpload())
			require.Empty(t, mr.uncertainRecords)
			_, remaining := acc.Snapshot()
			require.Zero(t, remaining)

			mu.Lock()
			var t2Payload *decodedMeteringFile
			for p, f := range objects {
				if strings.Contains(p, t2Seg) {
					cp := f
					t2Payload = &cp
				}
			}
			mu.Unlock()
			require.NotNil(t, t2Payload)
			require.Len(t, t2Payload.Data, 1)
			require.Equal(t, tc.expectedNextVal, t2Payload.Data[0].EffectiveBytes.Value)

			mr.Close()
			require.ErrorContains(t, inner.Report(t.Context(), 0, nil), "closed")
		})
	}
}
