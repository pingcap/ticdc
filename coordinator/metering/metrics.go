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
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	uploadErrorReasonConflict = "conflict"
	uploadErrorReasonFailure  = "failure"
)

var (
	uploadedBytesTotal = prometheus.NewCounter(
		prometheus.CounterOpts{
			Namespace: "ticdc",
			Subsystem: "metering",
			Name:      "uploaded_bytes_total",
			Help:      "Total metered effective bytes successfully uploaded.",
		})

	pendingBytesGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "ticdc",
			Subsystem: "metering",
			Name:      "pending_bytes",
			Help:      "Current unreported metered effective bytes buffered in coordinator memory per changefeed.",
		}, []string{metrics.GetKeyspaceLabel(), "changefeed"})

	uploadErrorTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "ticdc",
			Subsystem: "metering",
			Name:      "upload_error_total",
			Help:      "Total number of traffic metering upload errors by reason.",
		}, []string{"reason"})

	uploadDuration = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "ticdc",
			Subsystem: "metering",
			Name:      "upload_duration_seconds",
			Help:      "Bucketed histogram of traffic metering upload duration in seconds.",
			Buckets:   prometheus.ExponentialBuckets(0.01, 2, 13),
		})
)

// RegisterMetrics registers the metrics owned by this package.
func RegisterMetrics(registry *prometheus.Registry) {
	registry.MustRegister(uploadedBytesTotal)
	registry.MustRegister(pendingBytesGauge)
	registry.MustRegister(uploadErrorTotal)
	registry.MustRegister(uploadDuration)
}
