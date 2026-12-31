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

package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
<<<<<<< HEAD
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
=======
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
>>>>>>> 32c43f8bf (api, metrics: remove changefeed operation history from metrics (#7233))
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestChangefeedOperationMiddlewareRecordsSuccessfulMutation(t *testing.T) {
	core, observed := observer.New(zap.InfoLevel)
	t.Cleanup(log.ReplaceGlobals(zap.New(core), nil))

	const details = "overwrite_checkpoint_ts=true new_checkpoint_ts=123"
	router := gin.New()
	router.POST("/api/v2/changefeeds/:changefeed_id/resume",
		ChangefeedOperationMiddleware("resume"),
		func(c *gin.Context) {
			SetChangefeedOperationTarget(c, "ks1", "test")
			SetChangefeedOperationDetails(c, details)
			c.Status(http.StatusOK)
		},
	)

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v2/changefeeds/test/resume", nil)
	req.SetBasicAuth("alice", "")
	router.ServeHTTP(recorder, req)

	require.Equal(t, http.StatusOK, recorder.Code)
	entries := observed.FilterMessage("changefeed operation").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.Equal(t, "ks1", fields["keyspace"])
	require.Equal(t, "test", fields["changefeedID"])
	require.Equal(t, "resume", fields["operation"])
	require.Equal(t, "success", fields["result"])
	require.Equal(t, "alice", fields["username"])
	require.Equal(t, details, fields["details"])
	require.NotContains(t, fields, "error")
}

func TestChangefeedOperationMiddlewareRecordsFailedMutation(t *testing.T) {
	core, observed := observer.New(zap.InfoLevel)
	t.Cleanup(log.ReplaceGlobals(zap.New(core), nil))

	router := gin.New()
	router.PUT("/api/v2/changefeeds/:changefeed_id",
		ErrorHandleMiddleware(),
		ChangefeedOperationMiddleware("update"),
		func(c *gin.Context) {
			_ = c.Error(errors.ErrAPIInvalidParam.GenWithStackByArgs("invalid update"))
		},
	)

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/api/v2/changefeeds/test?keyspace=ks1", nil)
	router.ServeHTTP(recorder, req)

<<<<<<< HEAD
	require.Len(t, recentChangefeedOperations.events, 1)
	require.Equal(t, "failed", recentChangefeedOperations.events[0].result)
	require.Equal(t, "anonymous", recentChangefeedOperations.events[0].username)
	require.Equal(t, "update rejected because state is normal", recentChangefeedOperations.events[0].err)
}

// TestRecentChangefeedOperationStoreEvictsOldestMetric verifies that the recent
// operation cache preserves only the newest bounded rows and removes the evicted
// metric series to avoid unbounded label cardinality.
func TestRecentChangefeedOperationStoreEvictsOldestMetric(t *testing.T) {
	resetRecentChangefeedOperationStateForTest(t)
	store := newRecentChangefeedOperationStore(2)
	now := time.UnixMilli(1_700_000_000_000)

	first := changefeedOperationMetricLabels{eventID: "1"}
	second := changefeedOperationMetricLabels{eventID: "2"}
	third := changefeedOperationMetricLabels{eventID: "3"}
	t.Cleanup(func() {
		for _, labels := range []changefeedOperationMetricLabels{first, second, third} {
			metrics.ChangefeedOperationTimeGauge.DeleteLabelValues(labels.labelValues()...)
		}
	})
	store.record(first, now)
	store.record(second, now.Add(time.Millisecond))
	store.record(third, now.Add(2*time.Millisecond))

	require.Equal(t, []changefeedOperationMetricLabels{second, third}, store.events)
	require.Equal(t, float64(0), testutil.ToFloat64(metricsGaugeForTest(first)))
	require.Equal(t, float64(now.Add(time.Millisecond).UnixMilli()), testutil.ToFloat64(metricsGaugeForTest(second)))
	require.Equal(t, float64(now.Add(2*time.Millisecond).UnixMilli()), testutil.ToFloat64(metricsGaugeForTest(third)))
}

// TestNormalizeChangefeedOperationMetricText verifies that dashboard labels are
// kept single-line and bounded so a malformed request cannot create oversized
// operation-history fields.
func TestNormalizeChangefeedOperationMetricText(t *testing.T) {
	longText := strings.Repeat("a", changefeedOperationMetricTextLimit+10)
	require.Equal(t, "a b", normalizeChangefeedOperationMetricText("a\n b"))
	require.Equal(t, changefeedOperationMetricTextLimit, len(normalizeChangefeedOperationMetricText(longText)))
	require.True(t, strings.HasSuffix(normalizeChangefeedOperationMetricText(longText), "..."))
}

func resetRecentChangefeedOperationStateForTest(t *testing.T) {
	t.Helper()
	for _, labels := range recentChangefeedOperations.events {
		metrics.ChangefeedOperationTimeGauge.DeleteLabelValues(labels.labelValues()...)
	}
	recentChangefeedOperations = newRecentChangefeedOperationStore(changefeedOperationHistoryLimit)
	atomic.StoreUint64(&changefeedOperationEventID, 0)
}

func metricsGaugeForTest(labels changefeedOperationMetricLabels) prometheus.Gauge {
	return metrics.ChangefeedOperationTimeGauge.WithLabelValues(labels.labelValues()...)
=======
	require.Equal(t, http.StatusBadRequest, recorder.Code)
	entries := observed.FilterMessage("changefeed operation").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	require.EqualValues(t, recorder.Code, fields["status"])
	require.Equal(t, "ks1", fields["keyspace"])
	require.Equal(t, "test", fields["changefeedID"])
	require.Equal(t, "update", fields["operation"])
	require.Equal(t, "failed", fields["result"])
	require.Equal(t, "anonymous", fields["username"])
	require.Contains(t, fields["error"], "invalid update")
>>>>>>> 32c43f8bf (api, metrics: remove changefeed operation history from metrics (#7233))
}
