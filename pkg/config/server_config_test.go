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
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/pingcap/metering_sdk/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestServerConfigMarshal(t *testing.T) {
	t.Parallel()
	conf := GetDefaultServerConfig()
	conf.Addr = "192.155.22.33:8887"
	b, err := conf.Marshal()
	require.NoError(t, err)
	conf2 := new(ServerConfig)
	err = conf2.Unmarshal([]byte(b))
	require.NoError(t, err)
	require.Equal(t, conf, conf2)
}

func TestServerMeteringConfig(t *testing.T) {
	t.Parallel()
	cfg := GetDefaultServerConfig()
	require.Nil(t, cfg.Metering)
	md, err := toml.Decode(`
[metering]
type = "s3"
region = "us-west-2"
bucket = "metering-bucket"
shared-pool-id = "pool1"
[metering.aws]
access-key = "test-access"
secret-access-key = "test-secret"
session-token = "test-token"
`, cfg)
	require.NoError(t, err)
	require.Empty(t, md.Undecoded())
	require.NoError(t, cfg.ValidateAndAdjust())
	clone := cfg.Clone()
	require.Equal(t, cfg, clone)
	clone.Metering.AWS.SecretAccessKey = "changed"
	require.Equal(t, "test-secret", cfg.Metering.AWS.SecretAccessKey)
	cfg.Metering.Endpoint = "https://user:endpoint-secret@s3.us-west-2.amazonaws.com?token=url-secret&region=west"
	cfg.Metering.TOS = &config.MeteringTOSConfig{
		AccessKey:       "tos-access-secret",
		SecretAccessKey: "tos-secret-key",
		SessionToken:    "tos-session-secret",
	}
	cfg.Metering.Azure = &config.MeteringAzureConfig{
		AccountName: "azure-acct",
		AccountKey:  "azure-key-secret",
		SASToken:    "azure-sas-secret",
	}
	logged := cfg.String()
	for _, secret := range []string{
		"test-access", "test-secret", "test-token",
		"tos-access-secret", "tos-secret-key", "tos-session-secret",
		"endpoint-secret", "url-secret", "azure-key-secret", "azure-sas-secret",
	} {
		require.NotContains(t, logged, secret)
	}
	for _, visible := range []string{
		`"type":"s3"`, `"region":"us-west-2"`, `"bucket":"metering-bucket"`, `"shared-pool-id":"pool1"`,
		`"access-key":"xxxxx"`, `"secret-access-key":"xxxxx"`, `"session-token":"xxxxx"`,
		`"account-name":"azure-acct"`, `"account-key":"xxxxx"`, `"sas-token":"xxxxx"`,
		`token=xxxxx`, `region=west`,
	} {
		require.Contains(t, logged, visible)
	}
	require.Equal(t, "test-secret", cfg.Metering.AWS.SecretAccessKey)
	require.Equal(t, "tos-secret-key", cfg.Metering.TOS.SecretAccessKey)

	cosCfg := cfg.Clone()
	cosCfg.Metering = config.NewMeteringConfig().
		WithCOS("ap-beijing", "metering-bucket").
		WithEndpoint("alice:cos-endpoint-password@cos.example.com?token=cos-endpoint-token&region=ap-beijing")
	cosLogged := cosCfg.String()
	require.NotContains(t, cosLogged, "cos-endpoint-password")
	require.NotContains(t, cosLogged, "cos-endpoint-token")
	require.Contains(t, cosLogged, "alice:xxxxx@cos.example.com")
	require.Contains(t, cosLogged, "token=xxxxx")
	require.Equal(t,
		"alice:cos-endpoint-password@cos.example.com?token=cos-endpoint-token&region=ap-beijing",
		cosCfg.Metering.Endpoint)

	for _, tc := range []struct {
		m       *config.MeteringConfig
		wantErr string
	}{
		{m: &config.MeteringConfig{Bucket: "unused"}},
		{m: config.NewMeteringConfig().WithLocalFS(t.TempDir())},
		{m: config.NewMeteringConfig().WithOSS("cn-hangzhou", "bkt")},
		{m: config.NewMeteringConfig().WithCOS("ap-guangzhou", "bkt")},
		{m: &config.MeteringConfig{Type: "cos", Bucket: "bkt", Endpoint: "https://cos.example.com"}},
		{m: config.NewMeteringConfig().WithAzure("acct", "bkt")},
		{m: &config.MeteringConfig{Type: "azure", Bucket: "bkt", Endpoint: "https://acct.blob.core.windows.net"}},
		{m: &config.MeteringConfig{Type: "unknown"}, wantErr: "unsupported metering storage type"},
		{m: &config.MeteringConfig{Type: "gcs", Bucket: "bkt"}, wantErr: "unsupported metering storage type"},
		{m: &config.MeteringConfig{Type: "s3"}, wantErr: "metering bucket must not be empty"},
		{m: &config.MeteringConfig{Type: "cos"}, wantErr: "metering bucket must not be empty"},
		{m: &config.MeteringConfig{Type: "cos", Bucket: "bkt"}, wantErr: "metering region or endpoint must not be empty"},
		{m: &config.MeteringConfig{Type: "azure"}, wantErr: "metering bucket must not be empty"},
		{m: &config.MeteringConfig{Type: "azure", Bucket: "bkt"}, wantErr: "metering endpoint or azure.account-name must not be empty"},
		{m: &config.MeteringConfig{
			Type:     "azure",
			Bucket:   "bkt",
			Endpoint: "https://acct.blob.core.windows.net",
			Azure:    &config.MeteringAzureConfig{AccountKey: "key"},
		}, wantErr: "metering azure.account-name must not be empty"},
		{m: &config.MeteringConfig{Type: "oss", Region: "cn-hangzhou"}, wantErr: "metering bucket must not be empty"},
		{m: &config.MeteringConfig{Type: "oss", Bucket: "bkt"}, wantErr: "metering region must not be empty"},
	} {
		c := GetDefaultServerConfig()
		c.Metering = tc.m
		err := c.ValidateAndAdjust()
		if tc.wantErr != "" {
			require.ErrorIs(t, err, errors.ErrInvalidServerOption)
			require.ErrorContains(t, err, tc.wantErr)
			continue
		}
		require.NoError(t, err)
	}
}

func TestServerConfigStringMasksKMSCredentials(t *testing.T) {
	originalMode := errors.RedactLogEnabled.Load()
	t.Cleanup(func() { errors.RedactLogEnabled.Store(originalMode) })
	conf := GetDefaultServerConfig()
	conf.Encryption.KMS.AWS.AccessKey = "aws-access-secret"
	conf.Encryption.KMS.AWS.SecretAccessKey = "aws-private-secret"
	conf.Encryption.KMS.AWS.SessionToken = "aws-session-secret"
	conf.Encryption.KMS.AWS.Endpoint = "https://kms.example.com/path?authorization=Bearer%20aws-authorization-secret&region=west"
	conf.Encryption.KMS.GCP.CredentialsJSON = `{"private_key":"gcp-private-secret"}`

	for _, mode := range []string{errors.RedactLogDisable, errors.RedactLogMarker, errors.RedactLogEnable} {
		errors.RedactLogEnabled.Store(mode)
		logged := conf.String()
		for _, secret := range []string{
			"aws-access-secret", "aws-private-secret", "aws-session-secret",
			"aws-authorization-secret", "gcp-private-secret",
		} {
			require.NotContains(t, logged, secret)
		}
		require.Contains(t, logged, `"secret_access_key":"xxxxx"`)
		require.Contains(t, logged, `"credentials_json":"xxxxx"`)
		require.Contains(t, logged, `authorization=xxxxx`)
		require.Contains(t, logged, `region=west`)
	}
	require.Equal(t, "aws-private-secret", conf.Encryption.KMS.AWS.SecretAccessKey)
	require.Equal(t, `{"private_key":"gcp-private-secret"}`, conf.Encryption.KMS.GCP.CredentialsJSON)
}

func TestServerConfigDecodeEnableLegacySafePoint(t *testing.T) {
	t.Parallel()

	configPath := filepath.Join(t.TempDir(), "server.toml")
	configContent := strings.TrimSpace(`
enable-legacy-safepoint = true
`)
	require.NoError(t, os.WriteFile(configPath, []byte(configContent), 0o644))

	cfg := GetDefaultServerConfig()
	require.False(t, cfg.EnableLegacySafePoint)

	metaData, err := toml.DecodeFile(configPath, cfg)
	require.NoError(t, err)
	require.Empty(t, metaData.Undecoded())
	require.True(t, cfg.EnableLegacySafePoint)
}

func TestServerConfigDecodeEnableKafkaFranzGo(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		name    string
		content string
		enabled bool
	}{
		{name: "default"},
		{name: "disabled", content: "[debug]\nenable-kafka-franz-go = false\n"},
		{name: "enabled", content: "[debug]\nenable-kafka-franz-go = true\n", enabled: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := GetDefaultServerConfig()
			metaData, err := toml.Decode(test.content, cfg)
			require.NoError(t, err)
			require.Empty(t, metaData.Undecoded())
			require.Equal(t, test.enabled, cfg.Debug.EnableKafkaFranzGo)
			require.Equal(t, test.enabled, cfg.Clone().Debug.EnableKafkaFranzGo)
		})
	}
}

func TestServerConfigClone(t *testing.T) {
	t.Parallel()
	conf := GetDefaultServerConfig()
	require.Equal(t, int64(1024*1024), conf.Debug.EventService.LargeTxnThresholdInBytes)
	conf.Addr = "192.155.22.33:8887"
	conf.Sorter.SortDir = "/tmp"
	conf2 := conf.Clone()
	require.Equal(t, conf, conf2)
	conf2.Sorter.SortDir = "/tmp/sorter"
	require.Equal(t, "/tmp", conf.Sorter.SortDir)
}

func TestServerConfigExposeEncryptionAtRoot(t *testing.T) {
	t.Parallel()

	serverConfigType := reflect.TypeOf(ServerConfig{})
	encryptionField, ok := serverConfigType.FieldByName("Encryption")
	require.True(t, ok)
	require.Equal(t, "encryption", encryptionField.Tag.Get("toml"))

	debugConfigType := reflect.TypeOf(DebugConfig{})
	_, ok = debugConfigType.FieldByName("Encryption")
	require.False(t, ok)
}

func TestServerConfigDecodeEncryptionConfigAtRoot(t *testing.T) {
	t.Parallel()

	configPath := filepath.Join(t.TempDir(), "server.toml")
	configContent := strings.TrimSpace(`
[encryption]
enable-encryption = true
meta-refresh-interval = "2h"
meta-cache-ttl = "30m"
allow-degrade-on-error = false

  [encryption.kms.aws]
  region = "us-west-2"
`)
	require.NoError(t, os.WriteFile(configPath, []byte(configContent), 0o644))

	cfg := GetDefaultServerConfig()
	metaData, err := toml.DecodeFile(configPath, cfg)
	require.NoError(t, err)
	require.Empty(t, metaData.Undecoded())

	encryptionValue := reflect.ValueOf(cfg).Elem().FieldByName("Encryption")
	require.True(t, encryptionValue.IsValid())
	require.False(t, encryptionValue.IsNil())

	encryptionConfig := encryptionValue.Elem()
	require.True(t, encryptionConfig.FieldByName("EnableEncryption").Bool())
	require.Equal(t, TomlDuration(2*time.Hour), encryptionConfig.FieldByName("MetaRefreshInterval").Interface().(TomlDuration))
	require.Equal(t, TomlDuration(30*time.Minute), encryptionConfig.FieldByName("MetaCacheTTL").Interface().(TomlDuration))
	require.False(t, encryptionConfig.FieldByName("AllowDegradeOnError").Bool())

	kmsValue := encryptionConfig.FieldByName("KMS")
	require.False(t, kmsValue.IsNil())
	awsValue := kmsValue.Elem().FieldByName("AWS")
	require.False(t, awsValue.IsNil())
	require.Equal(t, "us-west-2", awsValue.Elem().FieldByName("Region").String())
}

func TestServerConfigValidateAndAdjust(t *testing.T) {
	t.Parallel()
	conf := new(ServerConfig)

	require.Regexp(t, ".*bad cluster-id.*", conf.ValidateAndAdjust())
	conf.ClusterID = "__backup__"
	require.Regexp(t, ".*bad cluster-id.*", conf.ValidateAndAdjust())
	conf.ClusterID = "default"
	require.Regexp(t, ".*empty address", conf.ValidateAndAdjust())
	conf.Addr = "cdc:1234"
	require.Regexp(t, ".*empty GC TTL is not allowed", conf.ValidateAndAdjust())
	conf.GcTTL = 60
	require.Nil(t, conf.ValidateAndAdjust())
	require.Equal(t, conf.Addr, conf.AdvertiseAddr)
	conf.AdvertiseAddr = "advertise:1234"
	require.Nil(t, conf.ValidateAndAdjust())
	require.Equal(t, "cdc:1234", conf.Addr)
	require.Equal(t, "advertise:1234", conf.AdvertiseAddr)
	conf.AdvertiseAddr = "0.0.0.0:1234"
	require.Regexp(t, ".*must be specified.*", conf.ValidateAndAdjust())
	conf.Addr = "0.0.0.0:1234"
	require.Regexp(t, ".*must be specified.*", conf.ValidateAndAdjust())
	conf.AdvertiseAddr = "advertise"
	require.Regexp(t, ".*does not contain a port", conf.ValidateAndAdjust())
	conf.AdvertiseAddr = "advertise:1234"
	conf.Debug.Messages.ServerWorkerPoolSize = 0
	require.Nil(t, conf.ValidateAndAdjust())
	require.Equal(t, GetDefaultServerConfig().Encryption, conf.Encryption)
	require.EqualValues(t, GetDefaultServerConfig().Debug.Messages.ServerWorkerPoolSize, conf.Debug.Messages.ServerWorkerPoolSize)
}

func TestDBConfigValidateAndAdjust(t *testing.T) {
	t.Parallel()
	conf := GetDefaultServerConfig().Clone().Debug.DB

	require.Nil(t, conf.ValidateAndAdjust())
	conf.Compression = "none"
	require.Nil(t, conf.ValidateAndAdjust())
	conf.Compression = "snappy"
	require.Nil(t, conf.ValidateAndAdjust())
	conf.Compression = "invalid"
	require.Error(t, conf.ValidateAndAdjust())
}

func TestKVClientConfigValidateAndAdjust(t *testing.T) {
	t.Parallel()
	conf := GetDefaultServerConfig().Clone().KVClient

	require.Nil(t, conf.ValidateAndAdjust())
	conf.RegionRetryDuration = TomlDuration(time.Second)
	require.Nil(t, conf.ValidateAndAdjust())
	conf.RegionRetryDuration = -TomlDuration(time.Second)
	require.Error(t, conf.ValidateAndAdjust())
}

func TestSchedulerConfigValidateAndAdjust(t *testing.T) {
	t.Parallel()
	conf := GetDefaultServerConfig().Clone().Debug.Scheduler
	require.Nil(t, conf.ValidateAndAdjust())

	conf = GetDefaultServerConfig().Clone().Debug.Scheduler
	conf.HeartbeatTick = -1
	require.Error(t, conf.ValidateAndAdjust())
	conf.HeartbeatTick = 0
	require.Error(t, conf.ValidateAndAdjust())

	conf = GetDefaultServerConfig().Clone().Debug.Scheduler
	conf.CollectStatsTick = -1
	require.Error(t, conf.ValidateAndAdjust())
	conf.CollectStatsTick = 0
	require.Error(t, conf.ValidateAndAdjust())

	conf = GetDefaultServerConfig().Clone().Debug.Scheduler
	conf.MaxTaskConcurrency = -1
	require.Error(t, conf.ValidateAndAdjust())
	conf.MaxTaskConcurrency = 0
	require.Error(t, conf.ValidateAndAdjust())

	conf = GetDefaultServerConfig().Clone().Debug.Scheduler
	conf.CheckBalanceInterval = -1
	require.Error(t, conf.ValidateAndAdjust())
	conf.CheckBalanceInterval = TomlDuration(time.Second)
	require.Error(t, conf.ValidateAndAdjust())

	conf = GetDefaultServerConfig().Clone().Debug.Scheduler
	conf.AddTableBatchSize = 0
	require.Error(t, conf.ValidateAndAdjust())

	conf = GetDefaultServerConfig().Clone().Debug.Scheduler
	conf.BalanceMoveBatchSize = 0
	require.Error(t, conf.ValidateAndAdjust())
}

func TestIsValidClusterID(t *testing.T) {
	cases := []struct {
		id    string
		valid bool
	}{
		{"owner", false},
		{"capture", false},
		{"task", false},
		{"changefeed", false},
		{"job", false},
		{"meta", false},
		{"__backup__", false},
		{"", false},
		{"12345678901234567890123456789012345678901234567890123456789012345678901234567890" +
			"1234567890123456789012345678901234567890123456789", false},
		{"12345678901234567890123456789012345678901234567890123456789012345678901234567890" +
			"123456789012345678901234567890123456789012345678", true},
		{"default", true},
	}
	for _, c := range cases {
		t.Log(c.id)
		require.Equal(t, c.valid, isValidClusterID(c.id))
	}
}
