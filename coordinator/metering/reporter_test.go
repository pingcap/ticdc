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
	"context"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	meteringconfig "github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestReporterShutdownResolvesInterruptedPutWithoutDoubleCount(t *testing.T) {
	original := config.GetGlobalServerConfig()
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })

	for _, tc := range []struct {
		name               string
		stayUnavailable    bool
		expectStoredTotals map[string]uint64
		expectPutCount     int
	}{
		{
			name:               "resolves persisted put and flushes remaining delta",
			expectStoredTotals: map[string]uint64{"cf-a": 620},
			expectPutCount:     2,
		},
		{
			name:               "aborts shutdown flush on unconfirmed interrupted put",
			stayUnavailable:    true,
			expectStoredTotals: map[string]uint64{"cf-a": 500},
			expectPutCount:     1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				mu      sync.Mutex
				objects = make(map[string][]byte)
				puts    int
				cf      = common.NewChangeFeedIDWithName("cf-a", "ks-a")
				rep     *Reporter
			)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				switch r.Method {
				case http.MethodHead:
					if puts > 0 && tc.stayUnavailable {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					if _, ok := objects[r.URL.Path]; ok {
						w.WriteHeader(http.StatusOK)
						return
					}
					w.WriteHeader(http.StatusNotFound)
				case http.MethodPut:
					puts++
					payload, _ := io.ReadAll(r.Body)
					if puts == 1 {
						objects[r.URL.Path] = payload
						w.WriteHeader(http.StatusInternalServerError)
						if !tc.stayUnavailable {
							rep.Observe(cf, 1, 620)
						}
						cancel()
						return
					}
					objects[r.URL.Path] = payload
					w.WriteHeader(http.StatusOK)
				}
			}))
			defer server.Close()

			cfg := original.Clone()
			cfg.ClusterID = "cluster-1"
			cfg.Metering = meteringconfig.NewMeteringConfig().
				WithS3("us-east-1", "bucket").
				WithEndpoint(server.URL).
				WithSharedPoolID("pool1").
				WithAWSConfig(&meteringconfig.MeteringAWSConfig{AccessKey: "test", SecretAccessKey: "test", S3ForcePathStyle: true})
			config.StoreGlobalServerConfig(cfg)

			var err error
			rep, err = New(1)
			require.NoError(t, err)
			defer rep.Close()

			rep.Observe(cf, 0, 0)
			rep.Observe(cf, 1, 500)
			require.ErrorIs(t, rep.reportTick(ctx, time.Now()), context.Canceled)

			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, tc.expectPutCount, puts)

			totals := make(map[string]uint64)
			for _, raw := range objects {
				gz, gzErr := gzip.NewReader(bytes.NewReader(raw))
				require.NoError(t, gzErr)
				var payload struct {
					Data []struct {
						Changefeed     string `json:"changefeed"`
						EffectiveBytes struct {
							Value uint64 `json:"value"`
						} `json:"effective_bytes"`
					} `json:"data"`
				}
				require.NoError(t, json.UnmarshalRead(gz, &payload))
				require.NoError(t, gz.Close())
				for _, item := range payload.Data {
					totals[item.Changefeed] += item.EffectiveBytes.Value
				}
			}
			require.Equal(t, tc.expectStoredTotals, totals)
		})
	}
}
