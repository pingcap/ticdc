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
// See the License for the specific language governing permissions and
// limitations under the License.

package progress

import (
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

var (
	unfinishedCount = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "ticdc",
			Subsystem: "progress",
			Name:      "unfinished_items",
			Help:      "Number of unfinished items in a progress chain.",
		}, []string{metrics.GetKeyspaceLabel(), "changefeed", "chain"})

	unfinishedOldest = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: "ticdc",
			Subsystem: "progress",
			Name:      "unfinished_oldest_duration_seconds",
			Help:      "Elapsed time in seconds of the oldest unfinished item in a progress chain.",
		}, []string{metrics.GetKeyspaceLabel(), "changefeed", "chain"})

	stageDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "ticdc",
			Subsystem: "progress",
			Name:      "stage_duration_seconds",
			Help:      "Bucketed histogram of time spent in each progress stage.",
			Buckets:   []float64{0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600},
		}, []string{metrics.GetKeyspaceLabel(), "changefeed", "chain", "stage"})

	failedCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "ticdc",
			Subsystem: "progress",
			Name:      "failed_total",
			Help:      "Total number of failed progress items by reason.",
		}, []string{"chain", "reason"})

	skippedCount = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "ticdc",
			Subsystem: "progress",
			Name:      "skipped_total",
			Help:      "Total number of skipped progress items by reason.",
		}, []string{"chain", "reason"})
)

// RegisterMetrics registers the metrics owned by this package.
func RegisterMetrics(registry *prometheus.Registry) {
	registry.MustRegister(unfinishedCount)
	registry.MustRegister(unfinishedOldest)
	registry.MustRegister(stageDuration)
	registry.MustRegister(failedCount)
	registry.MustRegister(skippedCount)
}
