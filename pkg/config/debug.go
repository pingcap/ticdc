// Copyright 2021 PingCAP, Inc.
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

package config

import (
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/errors"
	"go.uber.org/zap"
)

const (
	// DefaultOldStartTsScanLowPriorityThreshold is the default lag threshold for
	// classifying scan tasks as low priority.
	DefaultOldStartTsScanLowPriorityThreshold = 10 * time.Minute

	// DefaultLogPullerMemoryQuota is the default Log Puller soft memory limit.
	DefaultLogPullerMemoryQuota uint64 = 1024 * 1024 * 1024

	// DefaultLogPullerScanBaseSize is the default base memory estimate for one
	// initial scan.
	DefaultLogPullerScanBaseSize uint64 = 8 * 1024 * 1024
)

// DebugConfig represents config for ticdc unexposed feature configurations
type DebugConfig struct {
	DB *DBConfig `toml:"db" json:"db"`

	Messages *MessagesConfig `toml:"messages" json:"messages"`

	// Scheduler is the configuration of the two-phase scheduler.
	Scheduler *SchedulerConfig `toml:"scheduler" json:"scheduler"`

	// Puller is the configuration of the puller.
	Puller *PullerConfig `toml:"puller" json:"puller"`

	EventStore *EventStoreConfig `toml:"event-store" json:"event_store"`

	SchemaStore *SchemaStoreConfig `toml:"schema-store" json:"schema_store"`

	EventService *EventServiceConfig `toml:"event-service" json:"event_service"`

	// EnableKafkaFranzGo is a temporary migration switch that makes franz-go the
	// default Kafka sink client. The kafka-client URI parameter takes precedence.
	EnableKafkaFranzGo bool `toml:"enable-kafka-franz-go" json:"enable_kafka_franz_go"`
}

// ValidateAndAdjust validates and adjusts the debug configuration
func (c *DebugConfig) ValidateAndAdjust() error {
	if err := c.Messages.ValidateAndAdjust(); err != nil {
		return errors.Trace(err)
	}
	if err := c.DB.ValidateAndAdjust(); err != nil {
		return errors.Trace(err)
	}
	if err := c.Scheduler.ValidateAndAdjust(); err != nil {
		return errors.Trace(err)
	}
	if c.Puller == nil {
		c.Puller = NewDefaultPullerConfig()
	}
	c.Puller.ValidateAndAdjust()
	return c.Puller.SpanSplit.Validate()
}

// PullerConfig represents config for puller
type PullerConfig struct {
	SpanSplit PullerSplitConfig `toml:"span-split" json:"span_split"`

	// EnableResolvedTsStuckDetection is used to enable resolved ts stuck detection.
	EnableResolvedTsStuckDetection bool `toml:"enable-resolved-ts-stuck-detection" json:"enable_resolved_ts_stuck_detection"`
	// ResolvedTsStuckInterval is the interval of checking resolved ts stuck.
	ResolvedTsStuckInterval TomlDuration `toml:"resolved-ts-stuck-interval" json:"resolved_ts_stuck_interval"`
	// LogRegionDetails determines whether logs Region details or not in puller and kv-client.
	LogRegionDetails bool `toml:"log-region-details" json:"log_region_details"`

	// PendingRegionRequestQueueSize is the approximate normal initial-scan window
	// for one TiKV store. It is divided among the store's puller workers.
	PendingRegionRequestQueueSize int `toml:"pending-region-request-queue-size" json:"pending_region_request_queue_size"`
	// RegionRequestMaxWindowMultiplier controls the maximum window available to
	// previously initialized regions and regions whose scan lag is below the
	// configured low-priority threshold.
	// The approximate maximum store window is PendingRegionRequestQueueSize
	// multiplied by this value.
	RegionRequestMaxWindowMultiplier int `toml:"region-request-max-window-multiplier" json:"region_request_max_window_multiplier"`
	// OldStartTsScanLowPriorityThreshold is the lag threshold for scan priority.
	// Scans within this threshold are scheduled as high priority. Older scans
	// remain low priority until their span catches up once.
	OldStartTsScanLowPriorityThreshold TomlDuration `toml:"old-start-ts-scan-low-priority-threshold" json:"old_start_ts_scan_low_priority_threshold"`
	// MemoryQuota is the log puller's local soft memory limit in bytes.
	MemoryQuota uint64 `toml:"memory-quota" json:"memory_quota"`
	// ScanBaseSize is the base memory estimate reserved for one admitted initial
	// scan. The actual estimate grows logarithmically with scan lag, up to a
	// bounded multiple of this value. The estimate contributes to MemoryQuota
	// pressure and throttles new low-priority scans; it is not an actual memory
	// allocation or a per-scan hard limit.
	ScanBaseSize uint64 `toml:"scan-base-size" json:"scan_base_size"`
}

// NewDefaultPullerConfig return the default puller configuration
func NewDefaultPullerConfig() *PullerConfig {
	return &PullerConfig{
		SpanSplit:                        *NewDefaultPullerSplitConfig(),
		EnableResolvedTsStuckDetection:   false,
		ResolvedTsStuckInterval:          TomlDuration(5 * time.Minute),
		LogRegionDetails:                 false,
		PendingRegionRequestQueueSize:    32, // This value is chosen to reduce the impact of new changefeeds on existing ones.
		RegionRequestMaxWindowMultiplier: 4,  // Allows high-priority scans to use up to 4 * PendingRegionRequestQueueSize.
		OldStartTsScanLowPriorityThreshold: TomlDuration(
			DefaultOldStartTsScanLowPriorityThreshold),
		MemoryQuota:  DefaultLogPullerMemoryQuota,
		ScanBaseSize: DefaultLogPullerScanBaseSize,
	}
}

// ValidateAndAdjust validates and adjusts puller configuration.
func (c *PullerConfig) ValidateAndAdjust() {
	defaultCfg := NewDefaultPullerConfig()
	if c.PendingRegionRequestQueueSize <= 0 {
		log.Warn("pending region request queue size must be positive, use default value",
			zap.Int("value", c.PendingRegionRequestQueueSize),
			zap.Int("default", defaultCfg.PendingRegionRequestQueueSize))
		c.PendingRegionRequestQueueSize = defaultCfg.PendingRegionRequestQueueSize
	}
	if c.RegionRequestMaxWindowMultiplier <= 0 {
		log.Warn("region request max window multiplier must be positive, use default value",
			zap.Int("value", c.RegionRequestMaxWindowMultiplier),
			zap.Int("default", defaultCfg.RegionRequestMaxWindowMultiplier))
		c.RegionRequestMaxWindowMultiplier = defaultCfg.RegionRequestMaxWindowMultiplier
	}
	if c.OldStartTsScanLowPriorityThreshold <= 0 {
		c.OldStartTsScanLowPriorityThreshold = TomlDuration(DefaultOldStartTsScanLowPriorityThreshold)
	}
	if c.MemoryQuota == 0 {
		log.Warn("log puller memory quota must be positive, use default value",
			zap.Uint64("default", defaultCfg.MemoryQuota))
		c.MemoryQuota = defaultCfg.MemoryQuota
	}
	if c.ScanBaseSize == 0 {
		log.Warn("log puller scan base size must be positive, use default value",
			zap.Uint64("default", defaultCfg.ScanBaseSize))
		c.ScanBaseSize = defaultCfg.ScanBaseSize
	}
}

// PullerSplitConfig controls how this server pulls a table key range that covers
// many TiKV Regions. When enabled, one subscription can use several internal
// spans, each with its own event processing and Region progress tracking.
// The caller still receives events and resolved timestamps for the original
// subscription through its existing callbacks. These settings apply to new
// subscriptions for all changefeeds served by this server.
type PullerSplitConfig struct {
	// EnableSpanSplit counts Regions at subscription creation and enables
	// splitting when the count exceeds RegionThreshold. Enabled by default.
	EnableSpanSplit bool `toml:"enabled" json:"enabled"`
	// RegionThreshold is the Region count above which a subscription can split.
	// Splitting requires more Regions than both RegionThreshold and RegionCountPerSpan.
	RegionThreshold int `toml:"region-threshold" json:"region_threshold"`
	// RegionCountPerSpan is the target number of Regions per internal span at
	// creation; the last span may have fewer. The chosen key boundaries remain
	// fixed when TiKV later splits or merges Regions.
	RegionCountPerSpan int `toml:"region-count-per-span" json:"region_count_per_span"`
}

// NewDefaultPullerSplitConfig returns the server's default split settings.
func NewDefaultPullerSplitConfig() *PullerSplitConfig {
	return &PullerSplitConfig{
		EnableSpanSplit:    true,
		RegionThreshold:    500000,
		RegionCountPerSpan: 100000,
	}
}

// Validate checks the minimum Region counts for span splitting.
func (c *PullerSplitConfig) Validate() error {
	if c.RegionThreshold < 200000 {
		return errors.ErrInvalidServerOption.GenWithStack(
			"debug.puller.span-split.region-threshold must be at least 200000")
	}
	if c.RegionCountPerSpan < 100000 {
		return errors.ErrInvalidServerOption.GenWithStack(
			"debug.puller.span-split.region-count-per-span must be at least 100000")
	}
	return nil
}

type EventStoreConfig struct {
	CompressionThreshold int `toml:"compression-threshold" json:"compression_threshold"`

	// EnableZstdCompression controls whether to enable zstd compression for large values.
	EnableZstdCompression bool `toml:"enable-zstd-compression" json:"enable_zstd_compression"`

	EnableDataSharing bool `toml:"enable-data-sharing" json:"enable_data_sharing"`
	// EnableRedoDataSharing reuses exact local subscriptions between normal and
	// redo dispatchers of the same changefeed. Disabled by default for A/B tests.
	EnableRedoDataSharing bool `toml:"enable-redo-data-sharing" json:"enable_redo_data_sharing"`
}

// NewDefaultEventStoreConfig returns the default event store configuration.
func NewDefaultEventStoreConfig() *EventStoreConfig {
	return &EventStoreConfig{
		CompressionThreshold:  16384, // 16KB
		EnableZstdCompression: false,
		EnableDataSharing:     false,
	}
}

// SchemaStoreConfig represents config for schema store
type SchemaStoreConfig struct {
	EnableGC bool `toml:"enable-gc" json:"enable_gc"`

	// IgnoreDDLCommitTs is a list of commit ts of ddl jobs to be ignored by schema store.
	IgnoreDDLCommitTs []uint64 `toml:"ignore-ddl-commit-ts" json:"ignore_ddl_commit_ts"`
}

// NewDefaultSchemaStoreConfig return the default schema store configuration
func NewDefaultSchemaStoreConfig() *SchemaStoreConfig {
	return &SchemaStoreConfig{
		EnableGC:          false,
		IgnoreDDLCommitTs: []uint64{},
	}
}

// EventServiceConfig represents config for event service
type EventServiceConfig struct {
	ScanTaskQueueSize int `toml:"scan-task-queue-size" json:"scan_task_queue_size"`
	ScanLimitInBytes  int `toml:"scan-limit-in-bytes" json:"scan_limit_in_bytes"`

	// DMLEventMaxRows is the maximum number of rows in a DML event when split txn is enabled.
	DMLEventMaxRows int32 `toml:"dml-event-max-rows" json:"dml_event_max_rows"`
	// DMLEventMaxBytes is the maximum size of a DML event in bytes when split txn is enabled.
	DMLEventMaxBytes int64 `toml:"dml-event-max-bytes" json:"dml_event_max_bytes"`

	// LargeTxnThresholdInBytes is the raw KV size threshold for row-level large transaction scan interrupt
	// and split update insert spill.
	LargeTxnThresholdInBytes int64 `toml:"large-txn-threshold-in-bytes" json:"large_txn_threshold_in_bytes"`

	EnableScanWindow bool `toml:"enable-scan-window" json:"enable_scan_window"`

	// FIXME: For now we found cdc may OOM when there is a large amount of events to be sent to event collector from a remote event service.
	// So we add this config to be able to disable remote event service in such scenario.
	// TODO: Remove this config after we find a proper way to fix the OOM issue.
	// Ref: https://github.com/pingcap/ticdc/issues/1784
	EnableRemoteEventService bool `toml:"enable-remote-event-service" json:"enable_remote_event_service"`
}

// NewDefaultEventServiceConfig return the default event service configuration
func NewDefaultEventServiceConfig() *EventServiceConfig {
	return &EventServiceConfig{
		ScanTaskQueueSize:        1024 * 8,
		ScanLimitInBytes:         1024 * 1024 * 256, // 256MB
		DMLEventMaxRows:          256,
		DMLEventMaxBytes:         1024 * 1024 * 1, // 1MB
		LargeTxnThresholdInBytes: 1024 * 1024 * 1, // 1MB
		EnableScanWindow:         true,
		EnableRemoteEventService: true,
	}
}
