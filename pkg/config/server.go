// Copyright 2020 PingCAP, Inc.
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
	"encoding/json"
	"fmt"
	"net"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/log"
	"github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/metering_sdk/storage"
	cerror "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/security"
	"github.com/pingcap/ticdc/pkg/util"
	"go.uber.org/zap"
)

const (
	// clusterIDMaxLen is the max length of cdc server cluster id
	clusterIDMaxLen = 128
	// DefaultSortDir is the default value of sort-dir, it will be a subordinate directory of data-dir.
	DefaultSortDir = "/tmp/sorter"

	// DefaultRedoDir is a subordinate directory path of data-dir.
	DefaultRedoDir = "/tmp/redo"

	// DebugConfigurationItem is the name of debug configurations
	DebugConfigurationItem = "debug"

	// DefaultChangefeedMemoryQuota is the default memory quota for each changefeed.
	DefaultChangefeedMemoryQuota = 1024 * 1024 * 1024 // 1GB.

	// DisableMemoryLimit is the default max memory percentage for TiCDC server.
	// 0 means no memory limit.
	DisableMemoryLimit = 0

	// EnablePDForwarding is the value of whether to enable PD client forwarding function.
	// The PD client will forward the requests throughthe follower
	// If there is a network partition problem between TiCDC and PD leader.
	EnablePDForwarding = true

	// DefaultBasicEventHandlerConcurrency is used to calculate the number of workers for
	// eventService and eventCollector.
	DefaultBasicEventHandlerConcurrency = 32
)

var (
	clusterIDRe = regexp.MustCompile(`^[a-zA-Z0-9]+(-[a-zA-Z0-9]+)*$`)

	// ReservedClusterIDs contains a list of reserved cluster id,
	// these words are the part of old cdc etcd key prefix
	// like: /tidb/cdc/owner
	ReservedClusterIDs = []string{
		"owner", "capture", "task",
		"changefeed", "job", "meta",
	}
)

func init() {
	StoreGlobalServerConfig(GetDefaultServerConfig())
}

// LogFileConfig represents log file config for server
type LogFileConfig struct {
	MaxSize    int `toml:"max-size" json:"max-size"`
	MaxDays    int `toml:"max-days" json:"max-days"`
	MaxBackups int `toml:"max-backups" json:"max-backups"`
}

// LogConfig represents log config for server
type LogConfig struct {
	File              *LogFileConfig `toml:"file" json:"file"`
	InternalErrOutput string         `toml:"error-output" json:"error-output"`
}

var defaultServerConfig = &ServerConfig{
	Newarch:       false,
	Addr:          "127.0.0.1:8300",
	AdvertiseAddr: "",
	LogFile:       "",
	LogLevel:      "info",
	Log: &LogConfig{
		File: &LogFileConfig{
			MaxSize:    300,
			MaxDays:    0,
			MaxBackups: 0,
		},
		InternalErrOutput: "stderr",
	},
	DataDir: "",
	GcTTL:   24 * 60 * 60, // 24H
	TZ:      "System",
	// Disabled by default. When enabled in next-gen mode, TiCDC uses
	// service safepoint v2 instead of GC barriers.
	EnableLegacySafePoint: false,
	// The default election-timeout in PD is 3s and minimum session TTL is 5s,
	// which is calculated by `math.Ceil(3 * election-timeout / 2)`, we choose
	// default capture session ttl to 10s to increase robust to PD jitter,
	// however it will decrease RTO when single TiCDC node error happens.
	CaptureSessionTTL:      10,
	OwnerFlushInterval:     TomlDuration(50 * time.Millisecond),
	ProcessorFlushInterval: TomlDuration(50 * time.Millisecond),
	Sorter: &SorterConfig{
		SortDir:       DefaultSortDir,
		CacheSizeInMB: 128, // By default, use 128M memory as sorter cache.
	},
	Security:   &security.Credential{},
	KVClient:   NewDefaultKVClientConfig(),
	Encryption: NewDefaultEncryptionConfig(),
	Debug: &DebugConfig{
		DB:       NewDefaultDBConfig(),
		Messages: defaultMessageConfig.Clone(),

		Scheduler:    NewDefaultSchedulerConfig(),
		Puller:       NewDefaultPullerConfig(),
		EventStore:   NewDefaultEventStoreConfig(),
		SchemaStore:  NewDefaultSchemaStoreConfig(),
		EventService: NewDefaultEventServiceConfig(),
	},
	ClusterID:              "default",
	GcTunerMemoryThreshold: DisableMemoryLimit,
	MemoryLimitPercentage:  0.75,
}

// ServerConfig represents a config for server
type ServerConfig struct {
	Newarch       bool   `toml:"newarch" json:"newarch"`
	Addr          string `toml:"addr" json:"addr"`
	AdvertiseAddr string `toml:"advertise-addr" json:"advertise-addr"`

	LogFile  string     `toml:"log-file" json:"log-file"`
	LogLevel string     `toml:"log-level" json:"log-level"`
	Log      *LogConfig `toml:"log" json:"log"`

	DataDir string `toml:"data-dir" json:"data-dir"`

	GcTTL int64  `toml:"gc-ttl" json:"gc-ttl"`
	TZ    string `toml:"tz" json:"tz"`

	EnableLegacySafePoint bool `toml:"enable-legacy-safepoint" json:"enable-legacy-safepoint"`

	CaptureSessionTTL int `toml:"capture-session-ttl" json:"capture-session-ttl"`

	OwnerFlushInterval     TomlDuration `toml:"owner-flush-interval" json:"owner-flush-interval"`
	ProcessorFlushInterval TomlDuration `toml:"processor-flush-interval" json:"processor-flush-interval"`

	Sorter     *SorterConfig        `toml:"sorter" json:"sorter"`
	Security   *security.Credential `toml:"security" json:"security"`
	KVClient   *KVClientConfig      `toml:"kv-client" json:"kv-client"`
	Encryption *EncryptionConfig    `toml:"encryption" json:"encryption"`
	Debug      *DebugConfig         `toml:"debug" json:"debug"`
	ClusterID  string               `toml:"cluster-id" json:"cluster-id"`

	// Metering intentionally reuses github.com/pingcap/metering_sdk/config.MeteringConfig
	// so the [metering] TOML schema stays aligned with PD (see pd/server/config/config.go).
	// Treat any metering_sdk upgrade as configuration compatibility-sensitive and audit
	// MaskedForDisplay whenever new provider credential fields are added.
	Metering *config.MeteringConfig `toml:"metering" json:"metering,omitempty"`

	// Deprecated: we don't use this field anymore.
	GcTunerMemoryThreshold uint64  `toml:"gc-tuner-memory-threshold" json:"gc-tuner-memory-threshold"`
	MemoryLimitPercentage  float64 `toml:"memory-limit-percentage" json:"memory-limit-percentage"`

	// Deprecated: we don't use this field anymore.
	PerTableMemoryQuota uint64 `toml:"per-table-memory-quota" json:"per-table-memory-quota"`
	// Deprecated: we don't use this field anymore.
	MaxMemoryPercentage int `toml:"max-memory-percentage" json:"max-memory-percentage"`
}

// Marshal returns the json marshal format of a ServerConfig
func (c *ServerConfig) Marshal() (string, error) {
	cfg, err := json.Marshal(c)
	if err != nil {
		return "", cerror.WrapError(cerror.ErrEncodeFailed, errors.Annotatef(err, "Unmarshal data: %v", c))
	}
	return string(cfg), nil
}

// Unmarshal unmarshals into *ServerConfig from json marshal byte slice
func (c *ServerConfig) Unmarshal(data []byte) error {
	err := json.Unmarshal(data, c)
	if err != nil {
		return cerror.WrapError(cerror.ErrDecodeFailed, err)
	}
	return nil
}

// String implements the Stringer interface
func (c *ServerConfig) String() string {
	s, _ := c.MaskedForDisplay().Marshal()
	return s
}

// MaskedForDisplay returns a copy suitable for logs and API responses.
// It does not modify the active server configuration.
func (c *ServerConfig) MaskedForDisplay() *ServerConfig {
	if c == nil {
		return nil
	}
	masked := *c
	if c.Metering != nil {
		m := *c.Metering
		m.Endpoint = util.MaskSensitiveDataInURIForError(m.Endpoint)
		if c.Metering.AWS != nil {
			aws := *c.Metering.AWS
			aws.AccessKey = maskConfiguredSecret(aws.AccessKey)
			aws.SecretAccessKey = maskConfiguredSecret(aws.SecretAccessKey)
			aws.SessionToken = maskConfiguredSecret(aws.SessionToken)
			m.AWS = &aws
		}
		if c.Metering.OSS != nil {
			oss := *c.Metering.OSS
			oss.AccessKey = maskConfiguredSecret(oss.AccessKey)
			oss.SecretAccessKey = maskConfiguredSecret(oss.SecretAccessKey)
			oss.SessionToken = maskConfiguredSecret(oss.SessionToken)
			m.OSS = &oss
		}
		if c.Metering.COS != nil {
			cos := *c.Metering.COS
			cos.AccessKey = maskConfiguredSecret(cos.AccessKey)
			cos.SecretAccessKey = maskConfiguredSecret(cos.SecretAccessKey)
			cos.SessionToken = maskConfiguredSecret(cos.SessionToken)
			m.COS = &cos
		}
		if c.Metering.Azure != nil {
			azure := *c.Metering.Azure
			azure.AccountKey = maskConfiguredSecret(azure.AccountKey)
			azure.SASToken = maskConfiguredSecret(azure.SASToken)
			m.Azure = &azure
		}
		masked.Metering = &m
	}
	if c.Encryption != nil {
		encryption := *c.Encryption
		masked.Encryption = &encryption
		if c.Encryption.KMS != nil {
			kms := *c.Encryption.KMS
			encryption.KMS = &kms
			if kms.AWS != nil {
				aws := *kms.AWS
				aws.Endpoint = util.MaskSensitiveDataInURIForError(aws.Endpoint)
				aws.AccessKey = maskConfiguredSecret(aws.AccessKey)
				aws.SecretAccessKey = maskConfiguredSecret(aws.SecretAccessKey)
				aws.SessionToken = maskConfiguredSecret(aws.SessionToken)
				kms.AWS = &aws
			}
			if kms.GCP != nil {
				gcp := *kms.GCP
				gcp.Endpoint = util.MaskSensitiveDataInURIForError(gcp.Endpoint)
				gcp.CredentialsJSON = maskConfiguredSecret(gcp.CredentialsJSON)
				kms.GCP = &gcp
			}
		}
	}
	return &masked
}

func maskConfiguredSecret(value string) string {
	if value == "" {
		return ""
	}
	return "xxxxx"
}

// Clone clones a replication
func (c *ServerConfig) Clone() *ServerConfig {
	str, err := c.Marshal()
	if err != nil {
		log.Panic("failed to marshal replica config",
			zap.Error(cerror.WrapError(cerror.ErrDecodeFailed, err)))
	}
	clone := new(ServerConfig)
	err = clone.Unmarshal([]byte(str))
	if err != nil {
		log.Panic("failed to unmarshal replica config",
			zap.Error(cerror.WrapError(cerror.ErrDecodeFailed, err)))
	}
	return clone
}

// ValidateAndAdjust validates and adjusts the server configuration
func (c *ServerConfig) ValidateAndAdjust() error {
	if !isValidClusterID(c.ClusterID) {
		return cerror.ErrInvalidServerOption.GenWithStack(fmt.Sprintf("bad cluster-id"+
			"please match the pattern \"^[a-zA-Z0-9]+(\\-[a-zA-Z0-9]+)*$\", and not the list of"+
			" following reserved world: %s"+
			"eg, \"simple-cluster-id\"", strings.Join(ReservedClusterIDs, ",")))
	}
	if c.Addr == "" {
		return cerror.ErrInvalidServerOption.GenWithStack("empty address")
	}
	if c.AdvertiseAddr == "" {
		c.AdvertiseAddr = c.Addr
	}
	// Advertise address must be specified.
	if idx := strings.LastIndex(c.AdvertiseAddr, ":"); idx >= 0 {
		ip := net.ParseIP(c.AdvertiseAddr[:idx])
		// Skip nil as it could be a domain name.
		if ip != nil && ip.IsUnspecified() {
			return cerror.ErrInvalidServerOption.GenWithStack("advertise address must be specified as a valid IP")
		}
	} else {
		return cerror.ErrInvalidServerOption.GenWithStack("advertise address or address does not contain a port")
	}
	if c.GcTTL == 0 {
		return cerror.ErrInvalidServerOption.GenWithStack("empty GC TTL is not allowed")
	}
	// 5s is minimum lease ttl in etcd(PD)
	if c.CaptureSessionTTL < 5 {
		log.Warn("capture session ttl too small, set to default value 10s")
		c.CaptureSessionTTL = 10
	}

	if c.Security != nil {
		if c.Security.ClientUserRequired {
			if len(c.Security.ClientAllowedUser) == 0 {
				log.Error("client-allowed-user should not be empty when client-user-required is true")
				return cerror.ErrInvalidServerOption.GenWithStack("client-allowed-user should not be empty when client-user-required is true")
			}
			if !c.Security.IsTLSEnabled() {
				log.Warn("client-allowed-user is true, but tls is not enabled." +
					"It's highly recommended to enable TLS to secure the communication")
			}
		}
		if c.Security.IsTLSEnabled() {
			var err error
			_, err = c.Security.ToTLSConfig()
			if err != nil {
				return errors.Annotate(err, "invalidate TLS config")
			}
			_, err = c.Security.ToGRPCDialOption()
			if err != nil {
				return errors.Annotate(err, "invalidate TLS config")
			}
		}
	}

	defaultCfg := GetDefaultServerConfig()
	if c.Sorter == nil {
		c.Sorter = defaultCfg.Sorter
	}
	c.Sorter.SortDir = DefaultSortDir
	err := c.Sorter.ValidateAndAdjust()
	if err != nil {
		return err
	}

	if c.KVClient == nil {
		c.KVClient = defaultCfg.KVClient
	}
	if err = c.KVClient.ValidateAndAdjust(); err != nil {
		return errors.Trace(err)
	}

	if c.Encryption == nil {
		c.Encryption = defaultCfg.Encryption
	}

	if c.Debug == nil {
		c.Debug = defaultCfg.Debug
	}
	if err = c.Debug.ValidateAndAdjust(); err != nil {
		return errors.Trace(err)
	}
	if err = validateMeteringConfig(c.Metering); err != nil {
		return err
	}
	return nil
}

func validateMeteringConfig(c *config.MeteringConfig) error {
	if c == nil || c.Type == "" {
		return nil
	}
	switch c.Type {
	case storage.ProviderTypeS3:
		if strings.TrimSpace(c.Bucket) == "" {
			return cerror.ErrInvalidServerOption.GenWithStack("metering bucket must not be empty for %s", c.Type)
		}
		return nil
	case storage.ProviderTypeCOS:
		if strings.TrimSpace(c.Bucket) == "" {
			return cerror.ErrInvalidServerOption.GenWithStack("metering bucket must not be empty for %s", c.Type)
		}
		if strings.TrimSpace(c.Region) == "" && strings.TrimSpace(c.Endpoint) == "" {
			return cerror.ErrInvalidServerOption.GenWithStack("metering region or endpoint must not be empty for %s", c.Type)
		}
		return nil
	case storage.ProviderTypeAzure:
		if strings.TrimSpace(c.Bucket) == "" {
			return cerror.ErrInvalidServerOption.GenWithStack("metering bucket must not be empty for %s", c.Type)
		}
		accountName := ""
		accountKey := ""
		if c.Azure != nil {
			accountName = strings.TrimSpace(c.Azure.AccountName)
			accountKey = strings.TrimSpace(c.Azure.AccountKey)
		}
		if strings.TrimSpace(c.Endpoint) == "" && accountName == "" {
			return cerror.ErrInvalidServerOption.GenWithStack("metering endpoint or azure.account-name must not be empty for %s", c.Type)
		}
		if accountKey != "" && accountName == "" {
			return cerror.ErrInvalidServerOption.GenWithStack("metering azure.account-name must not be empty when azure.account-key is set")
		}
		return nil
	case storage.ProviderTypeOSS:
		if strings.TrimSpace(c.Bucket) == "" {
			return cerror.ErrInvalidServerOption.GenWithStack("metering bucket must not be empty for %s", c.Type)
		}
		if strings.TrimSpace(c.Region) == "" {
			return cerror.ErrInvalidServerOption.GenWithStack("metering region must not be empty for %s", c.Type)
		}
		return nil
	case storage.ProviderTypeLocalFS:
		return nil
	default:
		return cerror.ErrInvalidServerOption.GenWithStack("unsupported metering storage type: %s", c.Type)
	}
}

// GetDefaultServerConfig returns the default server config
func GetDefaultServerConfig() *ServerConfig {
	return defaultServerConfig.Clone()
}

var globalServerConfig atomic.Value

// GetGlobalServerConfig returns the global configuration for this server.
// It should store configuration from command line and configuration file.
// Other parts of the system can read the global configuration use this function.
func GetGlobalServerConfig() *ServerConfig {
	return globalServerConfig.Load().(*ServerConfig)
}

// StoreGlobalServerConfig stores a new config to the globalServerConfig. It mostly uses in the test to avoid some data races.
func StoreGlobalServerConfig(config *ServerConfig) {
	globalServerConfig.Store(config)
}

// TomlDuration is a duration with a custom json decoder and toml decoder
type TomlDuration time.Duration

// UnmarshalText is the toml decoder
func (d *TomlDuration) UnmarshalText(text []byte) error {
	stdDuration, err := time.ParseDuration(string(text))
	if err != nil {
		return err
	}
	*d = TomlDuration(stdDuration)
	return nil
}

// UnmarshalJSON is the json decoder
func (d *TomlDuration) UnmarshalJSON(b []byte) error {
	var stdDuration time.Duration
	if err := json.Unmarshal(b, &stdDuration); err != nil {
		return err
	}
	*d = TomlDuration(stdDuration)
	return nil
}

// isValidClusterID returns true if the cluster ID matches
// the pattern "^[a-zA-Z0-9]+(\-[a-zA-Z0-9]+)*$", length no more than `clusterIDMaxLen`,
// eg, "simple-cluster-id".
func isValidClusterID(clusterID string) bool {
	valid := clusterID != "" && len(clusterID) <= clusterIDMaxLen &&
		clusterIDRe.MatchString(clusterID)
	if !valid {
		return false
	}
	for _, reserved := range ReservedClusterIDs {
		if reserved == clusterID {
			return false
		}
	}
	return true
}
