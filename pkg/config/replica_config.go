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
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/config/outdated"
	cerror "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/integrity"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/ticdc/pkg/redo"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

const (
	PerformanceModeThroughput = "throughput"
	PerformanceModeLowLatency = "low-latency"

	// minSyncPointInterval is the minimum of SyncPointInterval can be set.
	minSyncPointInterval = time.Second * 30
	// minSyncPointRetention is the minimum of SyncPointRetention can be set.
	minSyncPointRetention                = time.Hour * 1
	minChangeFeedErrorStuckDuration      = time.Minute * 30
	defaultActiveActiveProgressInterval  = time.Minute * 30
	defaultActiveActiveSyncStatsInterval = time.Minute
	// DefaultTiDBSourceID is the default source ID of TiDB cluster.
	DefaultTiDBSourceID = 1

	MaxEventCollectorBatchCount = 8192
)

var defaultReplicaConfig = &ReplicaConfig{
	PerformanceMode:    util.AddressOf(PerformanceModeThroughput),
	MemoryQuota:        util.AddressOf(uint64(DefaultChangefeedMemoryQuota)),
	CaseSensitive:      util.AddressOf(false),
	CheckGCSafePoint:   util.AddressOf(true),
	EnableRedoIOCheck:  util.AddressOf(true),
	EnableSyncPoint:    util.AddressOf(false),
	EnableTableMonitor: util.AddressOf(false),
	SyncPointInterval:  util.AddressOf(10 * time.Minute),
	SyncPointRetention: util.AddressOf(24 * time.Hour),
	BDRMode:            util.AddressOf(false),
	Filter:             NewDefaultFilterConfig(),
	EnableActiveActive: util.AddressOf(false),
	Mounter: &MounterConfig{
		WorkerNum: 16,
	},
	Sink: &SinkConfig{
		CSVConfig: &CSVConfig{
			Quote:                string(DoubleQuoteChar),
			Delimiter:            Comma,
			NullString:           NULL,
			BinaryEncodingMethod: BinaryEncodingBase64,
		},
		EncoderConcurrency:               util.AddressOf(DefaultEncoderGroupConcurrency),
		Terminator:                       util.AddressOf(CRLF),
		DateSeparator:                    util.AddressOf(DateSeparatorDay),
		EnablePartitionSeparator:         util.AddressOf(true),
		OnlyOutputUpdatedColumns:         util.AddressOf(false),
		DeleteOnlyOutputHandleKeyColumns: util.AddressOf(false),
		ContentCompatible:                util.AddressOf(false),
		TiDBSourceID:                     DefaultTiDBSourceID,
		AdvanceTimeoutInSec:              util.AddressOf(DefaultAdvanceTimeoutInSec),
		SendBootstrapIntervalInSec:       util.AddressOf(DefaultSendBootstrapIntervalInSec),
		SendBootstrapInMsgCount:          util.AddressOf(DefaultSendBootstrapInMsgCount),
		SendBootstrapToAllPartition:      util.AddressOf(DefaultSendBootstrapToAllPartition),
		SendAllBootstrapAtStart:          util.AddressOf(DefaultSendAllBootstrapAtStart),
		DebeziumDisableSchema:            util.AddressOf(false),
		OpenProtocol:                     &OpenProtocolConfig{OutputOldValue: true},
		Debezium:                         &DebeziumConfig{OutputOldValue: DefaultDebeziumOutputOldValue},
	},
	Consistent: &ConsistentConfig{
		Level:                 util.AddressOf("none"),
		MaxLogSize:            util.AddressOf(redo.DefaultMaxLogSize),
		FlushIntervalInMs:     util.AddressOf(int64(redo.DefaultFlushIntervalInMs)),
		MetaFlushIntervalInMs: util.AddressOf(int64(redo.DefaultMetaFlushIntervalInMs)),
		EncodingWorkerNum:     util.AddressOf(redo.DefaultEncodingWorkerNum),
		FlushWorkerNum:        util.AddressOf(redo.DefaultFlushWorkerNum),
		Storage:               util.AddressOf(""),
		UseFileBackend:        util.AddressOf(false),
		Compression:           util.AddressOf(""),
		SpoolDiskQuota:        util.AddressOf(redo.DefaultSpoolDiskQuota),
		MemoryUsage: &ConsistentMemoryUsage{
			MemoryQuotaPercentage: 50,
		},
	},
	Scheduler: &ChangefeedSchedulerConfig{
		EnableTableAcrossNodes:     util.AddressOf(false),
		RegionThreshold:            util.AddressOf(10_000),
		WriteKeyThreshold:          util.AddressOf(0),
		SchedulingTaskCountPerNode: util.AddressOf(20),  // TODO: choose a btter value
		RegionCountPerSpan:         util.AddressOf(100), // TODO: choose a btter value
		RegionCountRefreshInterval: util.AddressOf(DefaultRegionRefreshInterval),
		EnableSplittableCheck:      util.AddressOf(false),
		ForceSplit:                 util.AddressOf(false),
		BalanceScoreThreshold:      util.AddressOf(20),
		MinTrafficPercentage:       util.AddressOf(0.8),
		MaxTrafficPercentage:       util.AddressOf(1.25),
	},
	Integrity: &integrity.Config{
		IntegrityCheckLevel:   util.AddressOf(integrity.CheckLevelNone),
		CorruptionHandleLevel: util.AddressOf(integrity.CorruptionHandleLevelWarn),
	},
	ChangefeedErrorStuckDuration: util.AddressOf(time.Minute * 30),
	SyncedStatus: &SyncedStatusConfig{
		SyncedCheckInterval: util.AddressOf(int64(5 * 60)),
		CheckpointInterval:  util.AddressOf(int64(15)),
	},
	ActiveActiveProgressInterval:  util.AddressOf(defaultActiveActiveProgressInterval),
	ActiveActiveSyncStatsInterval: util.AddressOf(defaultActiveActiveSyncStatsInterval),
}

// GetDefaultReplicaConfig returns the default replica config.
func GetDefaultReplicaConfig() *ReplicaConfig {
	return defaultReplicaConfig.Clone()
}

// Duration wrap time.Duration to override UnmarshalText func
type Duration struct {
	time.Duration
}

// ReplicaConfig represents some addition replication config for a changefeed
type ReplicaConfig replicaConfig

type replicaConfig struct {
	// Pause is a CLI create-only option, forwarded to the API creation request.
	// It does not control the state of an existing changefeed.
	Pause            *bool            `toml:"pause" json:"pause,omitempty"`
	Snapshot         *protocol.Config `toml:"snapshot" json:"snapshot,omitempty"`
	PerformanceMode  *string          `toml:"performance-mode" json:"performance-mode,omitempty"`
	MemoryQuota      *uint64          `toml:"memory-quota" json:"memory-quota,omitempty"`
	CaseSensitive    *bool            `toml:"case-sensitive" json:"case-sensitive,omitempty"`
	ForceReplicate   *bool            `toml:"force-replicate" json:"force-replicate,omitempty"`
	CheckGCSafePoint *bool            `toml:"check-gc-safe-point" json:"check-gc-safe-point,omitempty"`
	// AllowSameCluster allows the downstream to be the same TiDB logical cluster as the upstream.
	// By default TiCDC rejects such a changefeed to avoid self-replication loops. Set it to true
	// only when the changefeed cannot capture its own writes, for example when the downstream
	// tables are not matched by the changefeed's filter.
	AllowSameCluster *bool `toml:"allow-same-cluster" json:"allow-same-cluster,omitempty"`
	// EnableRedoIOCheck controls whether consistency storage validation should
	// perform an I/O accessibility check. This field is internal only.
	EnableRedoIOCheck *bool `toml:"-" json:"-"`
	// EnableSyncPoint is only available when the downstream is a Database.
	EnableSyncPoint    *bool `toml:"enable-sync-point" json:"enable-sync-point,omitempty"`
	EnableTableMonitor *bool `toml:"enable-table-monitor" json:"enable-table-monitor"`
	// IgnoreIneligibleTable is used to store the user's config when creating a changefeed.
	// not used in the changefeed's lifecycle.
	IgnoreIneligibleTable *bool `toml:"ignore-ineligible-table" json:"ignore-ineligible-table,omitempty"`

	// BDR(Bidirectional Replication) is a feature that allows users to
	// replicate data of same tables from TiDB-1 to TiDB-2 and vice versa.
	// This feature is only available for TiDB.
	BDRMode *bool `toml:"bdr-mode" json:"bdr-mode,omitempty"`
	// SyncPointInterval is only available when the downstream is DB.
	SyncPointInterval *time.Duration `toml:"sync-point-interval" json:"sync-point-interval,omitempty"`
	// SyncPointRetention is only available when the downstream is DB.
	SyncPointRetention *time.Duration `toml:"sync-point-retention" json:"sync-point-retention,omitempty"`
	Filter             *FilterConfig  `toml:"filter" json:"filter,omitempty"`
	Mounter            *MounterConfig `toml:"mounter" json:"mounter,omitempty"`
	Sink               *SinkConfig    `toml:"sink" json:"sink,omitempty"`
	// Consistent is only available for DB downstream with redo feature enabled.
	Consistent *ConsistentConfig `toml:"consistent" json:"consistent,omitempty"`
	// Scheduler is the configuration for scheduler.
	Scheduler *ChangefeedSchedulerConfig `toml:"scheduler" json:"scheduler,omitempty"`
	// Integrity is only available when the downstream is MQ.
	Integrity                    *integrity.Config   `toml:"integrity" json:"integrity"`
	ChangefeedErrorStuckDuration *time.Duration      `toml:"changefeed-error-stuck-duration" json:"changefeed-error-stuck-duration,omitempty"`
	SyncedStatus                 *SyncedStatusConfig `toml:"synced-status" json:"synced-status,omitempty"`

	// EnableActiveActive enables active-active replication mode on top of BDR.
	// It requires BDRMode to be true and is only supported by TiDB and storage sinks.
	EnableActiveActive *bool `toml:"enable-active-active" json:"enable-active-active,omitempty"`
	// ActiveActiveProgressInterval controls how often the MySQL/TiDB sink updates the
	// active-active progress table in EnableActiveActive mode (for hard delete safety checks).
	ActiveActiveProgressInterval *time.Duration `toml:"active-active-progress-interval" json:"active-active-progress-interval,omitempty"`
	// ActiveActiveSyncStatsInterval controls how often MySQL/TiDB sink queries
	// the TiDB session variable @@tidb_cdc_active_active_sync_stats for conflict statistics.
	// Set it to 0 to disable metric collection.
	// This option only takes effect when EnableActiveActive is true and the downstream is TiDB.
	ActiveActiveSyncStatsInterval *time.Duration `toml:"active-active-sync-stats-interval" json:"active-active-sync-stats-interval,omitempty"`

	// these fields are used by the event collector dynamic stream to achieve better batch performance.
	// it's not initialized in the defaultReplicaConfig by the purpose.
	// if it's set, will override the default value which derived from the internal sink.
	EventCollectorBatchCount *int `toml:"event-collector-batch-count" json:"event-collector-batch-count,omitempty"`
	EventCollectorBatchBytes *int `toml:"event-collector-batch-bytes" json:"event-collector-batch-bytes,omitempty"`

	// Deprecated: we don't use this field since v8.0.0.
	SQLMode string `toml:"sql-mode" json:"sql-mode"`
}

// Value implements the driver.Valuer interface
func (c ReplicaConfig) Value() (driver.Value, error) {
	cfg, err := c.Marshal()
	if err != nil {
		return nil, err
	}

	// TODO: refactor the meaningless type conversion.
	return []byte(cfg), nil
}

// Scan implements the sql.Scanner interface
func (c *ReplicaConfig) Scan(value interface{}) error {
	b, ok := value.([]byte)
	if !ok {
		return errors.New("type assertion to []byte failed")
	}

	return c.UnmarshalJSON(b)
}

// Marshal returns the json marshal format of a ReplicationConfig
func (c *ReplicaConfig) Marshal() (string, error) {
	cfg, err := json.Marshal(c)
	if err != nil {
		return "", cerror.WrapError(cerror.ErrEncodeFailed, errors.Annotatef(err, "Unmarshal data: %v", c))
	}
	return string(cfg), nil
}

// UnmarshalJSON unmarshals into *ReplicationConfig from json marshal byte slice
func (c *ReplicaConfig) UnmarshalJSON(data []byte) error {
	// The purpose of casting ReplicaConfig to replicaConfig is to avoid recursive calls UnmarshalJSON,
	// resulting in stack overflow
	r := (*replicaConfig)(c)
	err := json.Unmarshal(data, &r)
	if err != nil {
		return cerror.WrapError(cerror.ErrDecodeFailed, err)
	}
	v1 := outdated.ReplicaConfigV1{}
	err = v1.Unmarshal(data)
	if err != nil {
		return cerror.WrapError(cerror.ErrDecodeFailed, err)
	}
	r.fillFromV1(&v1)
	return nil
}

// Clone clones a replica config
func (c *ReplicaConfig) Clone() *ReplicaConfig {
	str, err := c.Marshal()
	if err != nil {
		log.Panic("failed to marshal replica config",
			zap.Error(cerror.WrapError(cerror.ErrDecodeFailed, err)))
	}
	clone := new(ReplicaConfig)
	err = clone.UnmarshalJSON([]byte(str))
	if err != nil {
		log.Panic("failed to unmarshal replica config",
			zap.Error(cerror.WrapError(cerror.ErrDecodeFailed, err)))
	}
	if c.EnableRedoIOCheck != nil {
		clone.EnableRedoIOCheck = util.AddressOf(*c.EnableRedoIOCheck)
	}
	return clone
}

func (c *replicaConfig) fillFromV1(v1 *outdated.ReplicaConfigV1) {
	if v1 == nil || v1.Sink == nil {
		return
	}
	for _, dispatch := range v1.Sink.DispatchRules {
		c.Sink.DispatchRules = append(c.Sink.DispatchRules, &DispatchRule{
			Matcher:        []string{fmt.Sprintf("%s.%s", dispatch.Schema, dispatch.Name)},
			DispatcherRule: dispatch.Rule,
		})
	}
}

// ValidateAndAdjust verifies and adjusts the replica configuration.
func (c *ReplicaConfig) ValidateAndAdjust(sinkURI *url.URL) error { // check sink uri
	performanceMode := util.GetOrZero(c.PerformanceMode)
	if performanceMode == "" {
		c.PerformanceMode = util.AddressOf(PerformanceModeThroughput)
	} else if performanceMode != PerformanceModeThroughput && performanceMode != PerformanceModeLowLatency {
		return cerror.ErrInvalidReplicaConfig.FastGenByArgs(
			fmt.Sprintf("unknown performance mode: %s", performanceMode))
	}

	enableRedoIOCheck := true
	if c.EnableRedoIOCheck != nil {
		enableRedoIOCheck = *c.EnableRedoIOCheck
	}

	if c.Sink != nil {
		err := c.Sink.validateAndAdjust(sinkURI)
		if err != nil {
			return err
		}
	}
	txnOrderMatcher, err := ordering.NewTxnOrderMatcher(c.Sink.GetTxnOrderTables(GetScheme(sinkURI)), util.GetOrZero(c.CaseSensitive))
	if err != nil {
		return err
	}

	if c.Consistent != nil {
		err := c.Consistent.validateAndAdjust(enableRedoIOCheck)
		if err != nil {
			return err
		}
	}

	// check sync point config
	if util.GetOrZero(c.EnableSyncPoint) {
		if !IsMySQLCompatibleScheme(GetScheme(sinkURI)) {
			return cerror.ErrInvalidReplicaConfig.
				FastGenByArgs("The SyncPoint must be disabled when the downstream is not tidb or mysql")
		}
		if c.SyncPointInterval != nil &&
			*c.SyncPointInterval < minSyncPointInterval {
			return cerror.ErrInvalidReplicaConfig.
				FastGenByArgs(
					fmt.Sprintf("The SyncPointInterval:%s must be larger than %s",
						c.SyncPointInterval.String(),
						minSyncPointInterval.String()))
		}
		if c.SyncPointRetention != nil &&
			*c.SyncPointRetention < minSyncPointRetention {
			return cerror.ErrInvalidReplicaConfig.
				FastGenByArgs(
					fmt.Sprintf("The SyncPointRetention:%s must be larger than %s",
						c.SyncPointRetention.String(),
						minSyncPointRetention.String()))
		}
	}
	if util.GetOrZero(c.MemoryQuota) == uint64(0) {
		c.FixMemoryQuota()
	}
	if c.Scheduler == nil {
		c.FixScheduler(false)
	} else {
		err := c.Scheduler.ValidateAndAdjust(sinkURI)
		if err != nil {
			return err
		}
	}
	if txnOrderMatcher != nil && util.GetOrZero(c.Scheduler.EnableTableAcrossNodes) {
		// A table must have one dispatcher to preserve its transaction order.
		return cerror.ErrInvalidReplicaConfig.FastGenByArgs(
			"sink.mysql-config.txn-order-tables cannot be used with scheduler.enable-table-across-nodes = true")
	}

	if c.Integrity != nil {
		switch strings.ToLower(sinkURI.Scheme) {
		case KafkaScheme, KafkaSSLScheme:
		default:
			if c.Integrity.Enabled() {
				log.Warn("integrity checksum only support kafka sink now, disable integrity")
				c.Integrity.IntegrityCheckLevel = util.AddressOf(integrity.CheckLevelNone)
			}
		}

		if err := c.Integrity.Validate(); err != nil {
			return err
		}

		if c.Integrity.Enabled() && len(c.Sink.ColumnSelectors) != 0 {
			log.Error("it's not allowed to enable the integrity check and column selector at the same time")
			return cerror.ErrInvalidReplicaConfig.GenWithStack(
				"integrity check enabled and column selector set, not allowed")

		}
	}

	if c.ChangefeedErrorStuckDuration != nil &&
		*c.ChangefeedErrorStuckDuration < minChangeFeedErrorStuckDuration {
		return cerror.ErrInvalidReplicaConfig.
			FastGenByArgs(
				fmt.Sprintf("The ChangefeedErrorStuckDuration:%f must be larger than %f Seconds",
					c.ChangefeedErrorStuckDuration.Seconds(),
					minChangeFeedErrorStuckDuration.Seconds()))
	}

	// allow the batch count and batch bytes set to 0, to disable the batch mechanism
	if c.EventCollectorBatchCount != nil && *c.EventCollectorBatchCount < 0 {
		return cerror.ErrInvalidReplicaConfig.FastGenByArgs("event-collector-batch-count must be set not smaller than 0")
	}
	if c.EventCollectorBatchCount != nil && *c.EventCollectorBatchCount > MaxEventCollectorBatchCount {
		return cerror.ErrInvalidReplicaConfig.FastGenByArgs(
			"event-collector-batch-count must be set not larger than %d", MaxEventCollectorBatchCount,
		)
	}
	if c.EventCollectorBatchBytes != nil && *c.EventCollectorBatchBytes < 0 {
		return cerror.ErrInvalidReplicaConfig.FastGenByArgs("event-collector-batch-bytes must be set not smaller than 0")
	}
	if c.ActiveActiveProgressInterval == nil {
		interval := defaultActiveActiveProgressInterval
		c.ActiveActiveProgressInterval = util.AddressOf(interval)
	}
	if *c.ActiveActiveProgressInterval <= 0 {
		return cerror.ErrInvalidReplicaConfig.
			FastGenByArgs("the active-active-progress-interval must be larger than 0")
	}

	if c.ActiveActiveSyncStatsInterval == nil {
		interval := defaultActiveActiveSyncStatsInterval
		c.ActiveActiveSyncStatsInterval = util.AddressOf(interval)
	}
	if *c.ActiveActiveSyncStatsInterval < 0 {
		return cerror.ErrInvalidReplicaConfig.
			FastGenByArgs("the active-active-sync-stats-interval must be larger than or equal to 0")
	}

	if util.GetOrZero(c.EnableActiveActive) {
		scheme := GetScheme(sinkURI)
		if IsMySQLCompatibleScheme(scheme) {
			if !util.GetOrZero(c.BDRMode) {
				return cerror.ErrInvalidReplicaConfig.
					FastGenByArgs("enable-active-active with mysql-class downstream requires bdr-mode to be true")
			}
		} else if !IsStorageScheme(scheme) {
			return cerror.ErrInvalidReplicaConfig.
				FastGenByArgs("enable-active-active only supports tidb sink and storage sink")
		}
		if c.Consistent != nil && redo.IsConsistentEnabled(util.GetOrZero(c.Consistent.Level)) {
			return cerror.ErrInvalidReplicaConfig.
				FastGenByArgs("enable-active-active is incompatible with redo log/consistency feature, please disable redo")
		}
	}

	return nil
}

func (c *ReplicaConfig) IsLowLatencyMode() bool {
	return c != nil && util.GetOrZero(c.PerformanceMode) == PerformanceModeLowLatency
}

// FixScheduler adjusts scheduler to default value
func (c *ReplicaConfig) FixScheduler(inheritV66 bool) {
	if c.Scheduler == nil {
		c.Scheduler = defaultReplicaConfig.Clone().Scheduler
		return
	}
}

// FixMemoryQuota adjusts memory quota to default value
func (c *ReplicaConfig) FixMemoryQuota() {
	c.MemoryQuota = util.AddressOf(uint64(DefaultChangefeedMemoryQuota))
}

// MaskSensitiveData masks sensitive data in ReplicaConfig
func (c *ReplicaConfig) MaskSensitiveData() {
	if c.Snapshot != nil {
		c.Snapshot.BackupURI = util.MaskSensitiveDataInURI(c.Snapshot.BackupURI)
	}
	if c.Sink != nil {
		c.Sink.MaskSensitiveData()
	}
	if c.Consistent != nil {
		c.Consistent.MaskSensitiveData()
	}
}
