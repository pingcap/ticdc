// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.
package v2

import (
	"encoding/json"
	"testing"

	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestSinkConfigDateSeparator(t *testing.T) {
	t.Parallel()

	var sinkConfig SinkConfig
	require.NoError(t, json.Unmarshal([]byte(`{"date_separator":"DAY"}`), &sinkConfig))
	require.Equal(t, config.DateSeparatorDay, util.GetOrZero(sinkConfig.DateSeparator))

	err := json.Unmarshal([]byte(`{"date_separator":"week"}`), &SinkConfig{})
	require.Error(t, err)
	require.ErrorContains(t, err, "CDC:ErrStorageSinkInvalidConfig")
}

func TestSinkDispatchRulesUpdate(t *testing.T) {
	storedRules := []*DispatchRule{{Matcher: []string{"src.*"}, TargetSchema: "dst"}}
	for _, tc := range []struct {
		name  string
		rules []*DispatchRule
	}{
		{name: "omitted"},
		{name: "clear", rules: []*DispatchRule{}},
		{name: "replace", rules: []*DispatchRule{{Matcher: []string{"new_src.*"}, TargetSchema: "new_dst"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &ReplicaConfig{Sink: &SinkConfig{DispatchRules: tc.rules}}
			converted := ToAPIReplicaConfig(cfg.ToInternalReplicaConfig())
			require.Equal(t, tc.rules, converted.Sink.DispatchRules)

			info, err := (&ChangeFeedInfo{Config: converted}).Clone()
			require.NoError(t, err)
			require.Equal(t, tc.rules, info.Config.Sink.DispatchRules)

			body, err := json.Marshal(info.Config)
			require.NoError(t, err)
			stored := &ReplicaConfig{Sink: &SinkConfig{DispatchRules: storedRules}}
			require.NoError(t, json.Unmarshal(body, stored))
			want := tc.rules
			if tc.rules == nil {
				want = storedRules
			}
			require.Equal(t, want, stored.Sink.DispatchRules)
		})
	}
}

func TestMySQLTxnOrderTablesUpdate(t *testing.T) {
	storedRules := []string{"app.orders"}
	for _, rules := range [][]string{nil, {}, {"app.ledger"}} {
		cfg := &ReplicaConfig{Sink: &SinkConfig{MySQLConfig: &MySQLConfig{TxnOrderTables: rules}}}
		converted := ToAPIReplicaConfig(cfg.ToInternalReplicaConfig())
		require.Equal(t, rules, converted.Sink.MySQLConfig.TxnOrderTables)
		info, err := (&ChangeFeedInfo{Config: converted}).Clone()
		require.NoError(t, err)
		require.Equal(t, rules, info.Config.Sink.MySQLConfig.TxnOrderTables)
		body, err := json.Marshal(info.Config)
		require.NoError(t, err)
		stored := &ReplicaConfig{Sink: &SinkConfig{MySQLConfig: &MySQLConfig{TxnOrderTables: storedRules}}}
		require.NoError(t, json.Unmarshal(body, stored))
		want := rules
		if rules == nil {
			want = storedRules
		}
		require.Equal(t, want, stored.Sink.MySQLConfig.TxnOrderTables)
	}
}

func TestChangeFeedInfoCloneWithMaskedSensitiveData(t *testing.T) {
	info := &ChangeFeedInfo{
		ID:      "test",
		SinkURI: "kafka://user:sink-password-sentinel@127.0.0.1:9092/topic?secret=uri-secret-sentinel",
		Config: &ReplicaConfig{
			Sink: &SinkConfig{
				SchemaRegistry: util.AddressOf("https://registry.example.com?access-key=registry-secret-sentinel"),
				KafkaConfig: &KafkaConfig{
					KafkaClientID:         util.AddressOf("visible-client-id"),
					SASLPassword:          util.AddressOf("plain-password-sentinel"),
					SASLGssAPIPassword:    util.AddressOf("gssapi-password-sentinel"),
					SASLOAuthClientSecret: util.AddressOf("oauth-secret-sentinel"),
					SASLOAuthTokenURL:     util.AddressOf("https://oauth.example.com/token?client_secret=token-url-secret-sentinel"),
					LargeMessageHandle:    &LargeMessageHandleConfig{ClaimCheckStorageURI: new("s3://bucket/prefix?access-key=claim-check-secret-sentinel")},
					GlueSchemaRegistryConfig: &GlueSchemaRegistryConfig{
						AccessKey:       new("glue-access-sentinel"),
						SecretAccessKey: new("glue-secret-sentinel"),
						Token:           new("glue-token-sentinel"),
					},
				},
				PulsarConfig: &PulsarConfig{
					AuthenticationToken: util.AddressOf("pulsar-token-sentinel"),
					BasicPassword:       util.AddressOf("pulsar-password-sentinel"),
					OAuth2: &PulsarOAuth2{
						OAuth2PrivateKey: new("pulsar-private-key-sentinel"),
						OAuth2IssuerURL:  new("https://user:pulsar-issuer-secret-sentinel@oauth.example.com"),
					},
				},
			},
			Consistent: &ConsistentConfig{Storage: util.AddressOf("s3://bucket/prefix?access-key=consistent-secret-sentinel")},
		},
	}
	original, err := info.Marshal()
	require.NoError(t, err)

	masked, err := info.CloneWithMaskedSensitiveData()
	require.NoError(t, err)
	output, err := masked.Marshal()
	require.NoError(t, err)
	require.NotContains(t, output, "sentinel")
	require.NotContains(t, output, "memory_quota")
	require.Contains(t, output, "visible-client-id")
	require.Nil(t, masked.Config.Sink.KafkaConfig.Key)
	after, err := info.Marshal()
	require.NoError(t, err)
	require.Equal(t, original, after)
}

// TestReplicaConfigConversion verifies API/internal replica config conversion,
// including round-tripping the optional event collector batch overrides.
func TestReplicaConfigConversion(t *testing.T) {
	t.Parallel()

	// Test case 1: All fields are set
	apiCfg := &ReplicaConfig{
		PerformanceMode:       util.AddressOf(config.PerformanceModeLowLatency),
		MemoryQuota:           util.AddressOf(uint64(1024)),
		CaseSensitive:         util.AddressOf(true),
		ForceReplicate:        util.AddressOf(true),
		IgnoreIneligibleTable: util.AddressOf(true),
		CheckGCSafePoint:      util.AddressOf(true),
		EnableSyncPoint:       util.AddressOf(true),
		EnableTableMonitor:    util.AddressOf(true),
		BDRMode:               util.AddressOf(true),
		AllowSameCluster:      util.AddressOf(true),
		Sink: &SinkConfig{
			DDLDispatchRule: new(string(config.DDLDispatchRulePartitionAll)),
			CloudStorageConfig: &CloudStorageConfig{
				UseTableIDAsPath: util.AddressOf(true),
				SpoolDiskQuota:   util.AddressOf(int64(1024)),
				SpoolBaseDir:     util.AddressOf("/tmp/ticdc-spool"),
			},
			DebeziumConfig: &DebeziumConfig{
				IncludeStartTs:             util.AddressOf(true),
				DecimalHandlingMode:        util.AddressOf("string"),
				BigintUnsignedHandlingMode: util.AddressOf("string"),
				BinaryHandlingMode:         util.AddressOf("hex"),
			},
			SimpleConfig: &SimpleConfig{
				IncludeStartTs: util.AddressOf(true),
			},
			KafkaConfig: &KafkaConfig{
				SASLOAuthCA:       util.AddressOf("/etc/ssl/oauth-ca.pem"),
				SASLMechanism:     util.AddressOf("OAUTHBEARER"),
				SASLOAuthProvider: util.AddressOf("AWS_MSK_IAM"),
				AWSMSKIAM: &AWSMSKIAMConfig{
					Region:          "us-west-2",
					RoleARN:         "arn:aws:iam::123456789012:role/ticdc-msk",
					RoleSessionName: "ticdc",
					ExternalID:      "external-id",
				},
			},
			DispatchRules: []*DispatchRule{
				nil,
				{
					Matcher:      []string{"src.orders"},
					TargetSchema: "dst_orders",
				},
				nil,
				{
					Matcher:      []string{"src.customers"},
					TargetSchema: "dst_customers",
				},
			},
		},
		Mounter: &MounterConfig{
			WorkerNum: util.AddressOf(16),
		},
		Scheduler: &ChangefeedSchedulerConfig{
			EnableTableAcrossNodes: util.AddressOf(true),
			RegionThreshold:        util.AddressOf(1000),
		},
		Integrity: &IntegrityConfig{
			IntegrityCheckLevel:   util.AddressOf("correctness"),
			CorruptionHandleLevel: util.AddressOf("warn"),
		},
		Consistent: &ConsistentConfig{
			Level:             util.AddressOf("eventual"),
			MaxLogSize:        util.AddressOf(int64(128)),
			FlushIntervalInMs: util.AddressOf(int64(2000)),
			Storage:           util.AddressOf("s3://test"),
			SpoolDiskQuota:    util.AddressOf(int64(2048)),
		},
	}

	internalCfg := apiCfg.ToInternalReplicaConfig()
	require.Equal(t, config.PerformanceModeLowLatency, util.GetOrZero(internalCfg.PerformanceMode))
	require.Equal(t, uint64(1024), util.GetOrZero(internalCfg.MemoryQuota))
	require.True(t, util.GetOrZero(internalCfg.CaseSensitive))
	require.True(t, util.GetOrZero(internalCfg.ForceReplicate))
	require.True(t, util.GetOrZero(internalCfg.IgnoreIneligibleTable))
	require.True(t, util.GetOrZero(internalCfg.CheckGCSafePoint))
	require.True(t, util.GetOrZero(internalCfg.EnableSyncPoint))
	require.True(t, util.GetOrZero(internalCfg.EnableTableMonitor))
	require.True(t, util.GetOrZero(internalCfg.BDRMode))
	require.True(t, util.GetOrZero(internalCfg.AllowSameCluster))
	require.Equal(t, config.DDLDispatchRulePartitionAll, util.GetOrZero(internalCfg.Sink.DDLDispatchRule))
	require.True(t, util.GetOrZero(internalCfg.Sink.CloudStorageConfig.UseTableIDAsPath))
	require.Equal(t, int64(1024), util.GetOrZero(internalCfg.Sink.CloudStorageConfig.SpoolDiskQuota))
	require.Equal(t, "/tmp/ticdc-spool", util.GetOrZero(internalCfg.Sink.CloudStorageConfig.SpoolBaseDir))
	require.True(t, util.GetOrZero(internalCfg.Sink.Debezium.IncludeStartTs))
	require.Equal(t, "string", util.GetOrZero(internalCfg.Sink.Debezium.DecimalHandlingMode))
	require.Equal(t, "string", util.GetOrZero(internalCfg.Sink.Debezium.BigintUnsignedHandlingMode))
	require.Equal(t, "hex", util.GetOrZero(internalCfg.Sink.Debezium.BinaryHandlingMode))
	require.True(t, util.GetOrZero(internalCfg.Sink.Simple.IncludeStartTs))
	require.Equal(t, "/etc/ssl/oauth-ca.pem", util.GetOrZero(internalCfg.Sink.KafkaConfig.SASLOAuthCA))
	require.Equal(t, "AWS_MSK_IAM", util.GetOrZero(internalCfg.Sink.KafkaConfig.SASLOAuthProvider))
	require.Equal(t, "us-west-2", internalCfg.Sink.KafkaConfig.AWSMSKIAM.Region)
	require.Equal(t, "arn:aws:iam::123456789012:role/ticdc-msk", internalCfg.Sink.KafkaConfig.AWSMSKIAM.RoleARN)
	require.Equal(t, "ticdc", internalCfg.Sink.KafkaConfig.AWSMSKIAM.RoleSessionName)
	require.Equal(t, "external-id", internalCfg.Sink.KafkaConfig.AWSMSKIAM.ExternalID)
	require.Equal(t, []*config.DispatchRule{
		{
			Matcher:      []string{"src.orders"},
			TargetSchema: "dst_orders",
		},
		{
			Matcher:      []string{"src.customers"},
			TargetSchema: "dst_customers",
		},
	}, internalCfg.Sink.DispatchRules)
	require.Equal(t, internalCfg.Mounter.WorkerNum, *apiCfg.Mounter.WorkerNum)
	require.True(t, util.GetOrZero(internalCfg.Scheduler.EnableTableAcrossNodes))
	require.Equal(t, 1000, util.GetOrZero(internalCfg.Scheduler.RegionThreshold))
	require.Equal(t, "correctness", util.GetOrZero(internalCfg.Integrity.IntegrityCheckLevel))
	require.Equal(t, "warn", util.GetOrZero(internalCfg.Integrity.CorruptionHandleLevel))
	require.Equal(t, "eventual", util.GetOrZero(internalCfg.Consistent.Level))
	require.Equal(t, int64(128), util.GetOrZero(internalCfg.Consistent.MaxLogSize))
	require.Equal(t, int64(2000), util.GetOrZero(internalCfg.Consistent.FlushIntervalInMs))
	require.Equal(t, "s3://test", util.GetOrZero(internalCfg.Consistent.Storage))
	require.Equal(t, int64(2048), util.GetOrZero(internalCfg.Consistent.SpoolDiskQuota))
	// output_old_value is omitted in apiCfg and must keep its default (true).
	require.True(t, internalCfg.Sink.Debezium.OutputOldValue)

	// An explicit output_old_value must be honored.
	apiCfgDebezium := &ReplicaConfig{
		Sink: &SinkConfig{
			DebeziumConfig: &DebeziumConfig{
				OutputOldValue: util.AddressOf(false),
				IncludeStartTs: util.AddressOf(true),
			},
		},
	}
	internalDebezium := apiCfgDebezium.ToInternalReplicaConfig()
	require.False(t, internalDebezium.Sink.Debezium.OutputOldValue)
	require.True(t, util.GetOrZero(internalDebezium.Sink.Debezium.IncludeStartTs))
	require.Nil(t, internalDebezium.Sink.Debezium.DecimalHandlingMode)
	require.Nil(t, internalDebezium.Sink.Debezium.BigintUnsignedHandlingMode)
	require.Nil(t, internalDebezium.Sink.Debezium.BinaryHandlingMode)

	for _, tc := range []struct {
		name      string
		value     *bool
		jsonField string
	}{
		{name: "omitted"},
		{name: "false", value: util.AddressOf(false), jsonField: `"replace_null_with_default":false`},
		{name: "true", value: util.AddressOf(true), jsonField: `"replace_null_with_default":true`},
	} {
		t.Run("Debezium NULL replacement/"+tc.name, func(t *testing.T) {
			apiCfg := &ReplicaConfig{Sink: &SinkConfig{DebeziumConfig: &DebeziumConfig{
				ReplaceNullWithDefault: tc.value,
			}}}
			internal := apiCfg.ToInternalReplicaConfig()
			require.Equal(t, tc.value, internal.Sink.Debezium.ReplaceNullWithDefault)
			roundTrip := ToAPIReplicaConfig(internal).Sink.DebeziumConfig
			require.Equal(t, tc.value, roundTrip.ReplaceNullWithDefault)
			body, err := json.Marshal(roundTrip)
			require.NoError(t, err)
			if tc.value == nil {
				require.Nil(t, internal.Sink.Debezium.ReplaceNullWithDefault)
				require.Nil(t, roundTrip.ReplaceNullWithDefault)
				require.NotContains(t, string(body), "replace_null_with_default")
			} else {
				require.NotSame(t, tc.value, internal.Sink.Debezium.ReplaceNullWithDefault)
				require.NotSame(t, internal.Sink.Debezium.ReplaceNullWithDefault, roundTrip.ReplaceNullWithDefault)
				require.Contains(t, string(body), tc.jsonField)
			}
		})
	}

	// Test case 2: Nil fields (should use defaults or be nil)
	apiCfgNil := &ReplicaConfig{}
	internalCfgNil := apiCfgNil.ToInternalReplicaConfig()
	// Check defaults from GetDefaultReplicaConfig which ToInternalReplicaConfig uses as base
	defaultCfg := config.GetDefaultReplicaConfig()
	require.Equal(t, util.GetOrZero(defaultCfg.MemoryQuota), util.GetOrZero(internalCfgNil.MemoryQuota))
	require.Equal(t, util.GetOrZero(defaultCfg.CaseSensitive), util.GetOrZero(internalCfgNil.CaseSensitive))
	require.Nil(t, internalCfgNil.Sink.DDLDispatchRule)

	// Test case 3: Conversion back to API config
	internalCfg.Sink.DispatchRules = append(
		[]*config.DispatchRule{nil}, internalCfg.Sink.DispatchRules...)
	internalCfg.Sink.DispatchRules = append(internalCfg.Sink.DispatchRules, nil)
	apiCfgBack := ToAPIReplicaConfig(internalCfg)
	require.Equal(t, config.PerformanceModeLowLatency, util.GetOrZero(apiCfgBack.PerformanceMode))
	require.Equal(t, uint64(1024), *apiCfgBack.MemoryQuota)
	require.True(t, *apiCfgBack.CaseSensitive)
	require.True(t, *apiCfgBack.ForceReplicate)
	require.True(t, *apiCfgBack.AllowSameCluster)
	require.True(t, *apiCfgBack.IgnoreIneligibleTable)
	require.Equal(t, string(config.DDLDispatchRulePartitionAll), util.GetOrZero(apiCfgBack.Sink.DDLDispatchRule))
	require.True(t, *apiCfgBack.Sink.CloudStorageConfig.UseTableIDAsPath)
	require.Equal(t, int64(1024), *apiCfgBack.Sink.CloudStorageConfig.SpoolDiskQuota)
	require.Equal(t, "/tmp/ticdc-spool", *apiCfgBack.Sink.CloudStorageConfig.SpoolBaseDir)
	require.True(t, util.GetOrZero(apiCfgBack.Sink.DebeziumConfig.IncludeStartTs))
	require.Equal(t, "string", util.GetOrZero(apiCfgBack.Sink.DebeziumConfig.DecimalHandlingMode))
	require.Equal(t, "string", util.GetOrZero(apiCfgBack.Sink.DebeziumConfig.BigintUnsignedHandlingMode))
	require.Equal(t, "hex", util.GetOrZero(apiCfgBack.Sink.DebeziumConfig.BinaryHandlingMode))
	require.True(t, util.GetOrZero(apiCfgBack.Sink.SimpleConfig.IncludeStartTs))
	require.True(t, util.GetOrZero(apiCfgBack.Sink.DebeziumConfig.OutputOldValue))
	require.Equal(t, "/etc/ssl/oauth-ca.pem", util.GetOrZero(apiCfgBack.Sink.KafkaConfig.SASLOAuthCA))
	require.Equal(t, "AWS_MSK_IAM", *apiCfgBack.Sink.KafkaConfig.SASLOAuthProvider)
	require.Equal(t, "us-west-2", apiCfgBack.Sink.KafkaConfig.AWSMSKIAM.Region)
	require.Equal(t, "arn:aws:iam::123456789012:role/ticdc-msk", apiCfgBack.Sink.KafkaConfig.AWSMSKIAM.RoleARN)
	require.Equal(t, "ticdc", apiCfgBack.Sink.KafkaConfig.AWSMSKIAM.RoleSessionName)
	require.Equal(t, "external-id", apiCfgBack.Sink.KafkaConfig.AWSMSKIAM.ExternalID)
	require.Equal(t, []*DispatchRule{
		{
			Matcher:      []string{"src.orders"},
			TargetSchema: "dst_orders",
		},
		{
			Matcher:      []string{"src.customers"},
			TargetSchema: "dst_customers",
		},
	}, apiCfgBack.Sink.DispatchRules)
	require.Equal(t, 16, *apiCfgBack.Mounter.WorkerNum)
	require.True(t, *apiCfgBack.Scheduler.EnableTableAcrossNodes)
	require.Equal(t, "correctness", *apiCfgBack.Integrity.IntegrityCheckLevel)
	require.Equal(t, "eventual", *apiCfgBack.Consistent.Level)
	require.Equal(t, int64(2048), *apiCfgBack.Consistent.SpoolDiskQuota)

	// Test case 4: batch fields round trip and nil preservation
	apiBatchCfg := &ReplicaConfig{
		EventCollectorBatchCount: util.AddressOf(4096),
		EventCollectorBatchBytes: util.AddressOf(2048),
	}
	internalBatchCfg := apiBatchCfg.ToInternalReplicaConfig()
	require.NotNil(t, internalBatchCfg.EventCollectorBatchCount)
	require.NotNil(t, internalBatchCfg.EventCollectorBatchBytes)
	require.Equal(t, 4096, *internalBatchCfg.EventCollectorBatchCount)
	require.Equal(t, 2048, *internalBatchCfg.EventCollectorBatchBytes)

	apiBatchCfgBack := ToAPIReplicaConfig(internalBatchCfg)
	require.NotNil(t, apiBatchCfgBack.EventCollectorBatchCount)
	require.NotNil(t, apiBatchCfgBack.EventCollectorBatchBytes)
	require.Equal(t, 4096, *apiBatchCfgBack.EventCollectorBatchCount)
	require.Equal(t, 2048, *apiBatchCfgBack.EventCollectorBatchBytes)

	apiBatchZeroCfg := &ReplicaConfig{
		EventCollectorBatchCount: util.AddressOf(0),
		EventCollectorBatchBytes: util.AddressOf(0),
	}
	internalBatchZeroCfg := apiBatchZeroCfg.ToInternalReplicaConfig()
	require.NotNil(t, internalBatchZeroCfg.EventCollectorBatchCount)
	require.NotNil(t, internalBatchZeroCfg.EventCollectorBatchBytes)
	require.Equal(t, 0, *internalBatchZeroCfg.EventCollectorBatchCount)
	require.Equal(t, 0, *internalBatchZeroCfg.EventCollectorBatchBytes)

	apiBatchZeroCfgBack := ToAPIReplicaConfig(internalBatchZeroCfg)
	require.NotNil(t, apiBatchZeroCfgBack.EventCollectorBatchCount)
	require.NotNil(t, apiBatchZeroCfgBack.EventCollectorBatchBytes)
	require.Equal(t, 0, *apiBatchZeroCfgBack.EventCollectorBatchCount)
	require.Equal(t, 0, *apiBatchZeroCfgBack.EventCollectorBatchBytes)

	internalCfgNoBatch := (&ReplicaConfig{}).ToInternalReplicaConfig()
	require.Nil(t, internalCfgNoBatch.EventCollectorBatchCount)
	require.Nil(t, internalCfgNoBatch.EventCollectorBatchBytes)

	internalCfgNoBatchBack := config.GetDefaultReplicaConfig()
	internalCfgNoBatchBack.EventCollectorBatchCount = nil
	internalCfgNoBatchBack.EventCollectorBatchBytes = nil
	apiNoBatch := ToAPIReplicaConfig(internalCfgNoBatchBack)
	require.Nil(t, apiNoBatch.EventCollectorBatchCount)
	require.Nil(t, apiNoBatch.EventCollectorBatchBytes)
}

func TestReplicaConfigConversionBatchFields(t *testing.T) {
	t.Parallel()

	apiCfg := &ReplicaConfig{
		EventCollectorBatchCount: util.AddressOf(4096),
		EventCollectorBatchBytes: util.AddressOf(2048),
	}
	internalCfg := apiCfg.ToInternalReplicaConfig()
	require.Equal(t, 4096, util.GetOrZero(internalCfg.EventCollectorBatchCount))
	require.Equal(t, 2048, util.GetOrZero(internalCfg.EventCollectorBatchBytes))

	apiCfgBack := ToAPIReplicaConfig(internalCfg)
	require.NotNil(t, apiCfgBack.EventCollectorBatchCount)
	require.NotNil(t, apiCfgBack.EventCollectorBatchBytes)
	require.Equal(t, 4096, *apiCfgBack.EventCollectorBatchCount)
	require.Equal(t, 2048, *apiCfgBack.EventCollectorBatchBytes)

	apiCfgNil := &ReplicaConfig{}
	internalCfgNil := apiCfgNil.ToInternalReplicaConfig()
	defaultCfg := config.GetDefaultReplicaConfig()
	require.Equal(
		t,
		util.GetOrZero(defaultCfg.EventCollectorBatchCount),
		util.GetOrZero(internalCfgNil.EventCollectorBatchCount),
	)
	require.Equal(
		t,
		util.GetOrZero(defaultCfg.EventCollectorBatchBytes),
		util.GetOrZero(internalCfgNil.EventCollectorBatchBytes),
	)

	internalCfgNoBatch := config.GetDefaultReplicaConfig()
	internalCfgNoBatch.EventCollectorBatchCount = nil
	internalCfgNoBatch.EventCollectorBatchBytes = nil
	apiNoBatch := ToAPIReplicaConfig(internalCfgNoBatch)
	require.Nil(t, apiNoBatch.EventCollectorBatchCount)
	require.Nil(t, apiNoBatch.EventCollectorBatchBytes)
}

func TestReplicaConfigConversionRedoBatchField(t *testing.T) {
	t.Parallel()

	apiCfg := &ReplicaConfig{
		Consistent: &ConsistentConfig{
			EventCollectorBatchCount: util.AddressOf(4096),
		},
	}

	internalCfg := apiCfg.ToInternalReplicaConfig()
	require.NotNil(t, internalCfg.Consistent)
	require.Equal(t, 4096, util.GetOrZero(internalCfg.Consistent.EventCollectorBatchCount))

	apiCfgBack := ToAPIReplicaConfig(internalCfg)
	require.NotNil(t, apiCfgBack.Consistent)
	require.NotNil(t, apiCfgBack.Consistent.EventCollectorBatchCount)
	require.Equal(t, 4096, *apiCfgBack.Consistent.EventCollectorBatchCount)
}

func TestReplicaConfigConversionMySQLAsyncDDLTimeout(t *testing.T) {
	t.Parallel()

	apiCfg := &ReplicaConfig{
		Sink: &SinkConfig{
			MySQLConfig: &MySQLConfig{
				AsyncDDLTimeout: util.AddressOf("45m"),
				TxnOrderTables:  []string{"app.orders", "app.ledger_*"},
			},
		},
	}

	internalCfg := apiCfg.ToInternalReplicaConfig()
	require.NotNil(t, internalCfg.Sink.MySQLConfig)
	require.Equal(t, "45m", util.GetOrZero(internalCfg.Sink.MySQLConfig.AsyncDDLTimeout))
	require.Equal(t, apiCfg.Sink.MySQLConfig.TxnOrderTables, internalCfg.Sink.MySQLConfig.TxnOrderTables)

	apiCfgBack := ToAPIReplicaConfig(internalCfg)
	require.NotNil(t, apiCfgBack.Sink.MySQLConfig)
	require.Equal(t, "45m", util.GetOrZero(apiCfgBack.Sink.MySQLConfig.AsyncDDLTimeout))
	require.Equal(t, apiCfg.Sink.MySQLConfig.TxnOrderTables, apiCfgBack.Sink.MySQLConfig.TxnOrderTables)
}

func TestReplicaConfigCodecConfigConversion(t *testing.T) {
	t.Parallel()

	apiCfg := &ReplicaConfig{
		Sink: &SinkConfig{
			KafkaConfig: &KafkaConfig{
				CodecConfig: &CodecConfig{
					EnableTiDBExtension:            util.AddressOf(true),
					MaxBatchSize:                   util.AddressOf(16),
					AvroEnableWatermark:            util.AddressOf(true),
					AvroDecimalHandlingMode:        util.AddressOf("string"),
					AvroBigintUnsignedHandlingMode: util.AddressOf("string"),
					AvroIncludeBeforeValue:         util.AddressOf(true),
					EncodingFormat:                 util.AddressOf("avro"),
				},
			},
		},
	}

	internalCfg := apiCfg.ToInternalReplicaConfig()
	require.NotNil(t, internalCfg.Sink.KafkaConfig)
	require.NotNil(t, internalCfg.Sink.KafkaConfig.CodecConfig)
	require.True(t, util.GetOrZero(internalCfg.Sink.KafkaConfig.CodecConfig.AvroIncludeBeforeValue))

	apiCfgBack := ToAPIReplicaConfig(internalCfg)
	require.NotNil(t, apiCfgBack.Sink.KafkaConfig)
	require.NotNil(t, apiCfgBack.Sink.KafkaConfig.CodecConfig)
	require.True(t, util.GetOrZero(apiCfgBack.Sink.KafkaConfig.CodecConfig.AvroIncludeBeforeValue))
}
