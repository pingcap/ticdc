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
	"encoding/json"
	"net/url"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestTxnOrderTables(t *testing.T) {
	for _, scheme := range []string{"mysql", "mysql+ssl", "tidb", "tidb+ssl"} {
		cfg := GetDefaultReplicaConfig()
		cfg.Sink.MySQLConfig = &MySQLConfig{TxnOrderTables: []string{"APP.orders", "app.ledger_*", "!app.ledger_skip"}}
		cfg.Scheduler.ForceSplit = util.AddressOf(true)
		uri, err := url.Parse(scheme + "://127.0.0.1/")
		require.NoError(t, err)
		require.NoError(t, cfg.ValidateAndAdjust(uri))
		require.False(t, util.GetOrZero(cfg.Scheduler.EnableTableAcrossNodes))
		f, err := ordering.NewTxnOrderMatcher(cfg.Sink.GetTxnOrderTables(scheme), false)
		require.NoError(t, err)
		require.True(t, f.Match("app", "orders"))
		require.True(t, f.Match("APP", "LEDGER_1"))
		require.False(t, f.Match("app", "ledger_skip"))
		require.False(t, f.Match("app", "other"))
		f, err = ordering.NewTxnOrderMatcher(cfg.Sink.MySQLConfig.TxnOrderTables, true)
		require.NoError(t, err)
		require.False(t, f.Match("app", "orders"))
		require.True(t, f.Match("APP", "orders"))
		require.Equal(t, cfg.Sink.MySQLConfig.TxnOrderTables, cfg.Clone().Sink.MySQLConfig.TxnOrderTables)
		for _, forceSplit := range []bool{false, true} {
			cfg.Scheduler.EnableTableAcrossNodes = util.AddressOf(true)
			cfg.Scheduler.ForceSplit = util.AddressOf(forceSplit)
			err := cfg.ValidateAndAdjust(uri)
			require.ErrorIs(t, err, errors.ErrInvalidReplicaConfig)
			require.ErrorContains(t, err, "txn-order-tables")
			require.ErrorContains(t, err, "enable-table-across-nodes")
			require.True(t, util.GetOrZero(cfg.Scheduler.EnableTableAcrossNodes))
		}
		cfg.Sink.MySQLConfig.TxnOrderTables = nil
		require.NoError(t, cfg.ValidateAndAdjust(uri))
		require.True(t, util.GetOrZero(cfg.Scheduler.EnableTableAcrossNodes))
	}
	cfg := GetDefaultReplicaConfig()
	_, err := toml.Decode("[sink.mysql-config]\ntxn-order-tables = [\"app.orders\", \"app.ledger_*\"]", cfg)
	require.NoError(t, err)
	require.Equal(t, []string{"app.orders", "app.ledger_*"}, cfg.Sink.MySQLConfig.TxnOrderTables)
	cfg.Sink.MySQLConfig.TxnOrderTables = []string{"invalid"}
	uri, err := url.Parse("mysql://127.0.0.1/")
	require.NoError(t, err)
	require.ErrorContains(t, cfg.ValidateAndAdjust(uri), "txn-order-tables")
	cfg.Scheduler.EnableTableAcrossNodes = util.AddressOf(true)
	for _, sinkURI := range []string{"kafka://127.0.0.1/topic?protocol=open-protocol", "blackhole://", "s3://bucket/prefix?protocol=csv"} {
		uri, err := url.Parse(sinkURI)
		require.NoError(t, err)
		require.NoError(t, cfg.ValidateAndAdjust(uri))
		require.True(t, util.GetOrZero(cfg.Scheduler.EnableTableAcrossNodes))
		require.Nil(t, cfg.Sink.GetTxnOrderTables(uri.Scheme))
		require.Equal(t, []string{"invalid"}, cfg.Sink.MySQLConfig.TxnOrderTables)
	}
	f, err := ordering.NewTxnOrderMatcher(nil, false)
	require.NoError(t, err)
	require.Nil(t, f)
}

func TestDecodeAWSMSKIAMConfig(t *testing.T) {
	t.Parallel()

	var replicaConfig ReplicaConfig
	metadata, err := toml.Decode(`
[sink.kafka-config]
sasl-mechanism = "OAUTHBEARER"
sasl-oauth-provider = "AWS_MSK_IAM"
enable-tls = true

[sink.kafka-config.aws-msk-iam]
region = "ap-northeast-1"
role-arn = "arn:aws:iam::123456789012:role/TiCDCMSKProducer"
role-session-name = "ticdc"
external-id = "external-id"
`, &replicaConfig)
	require.NoError(t, err)
	require.Empty(t, metadata.Undecoded())
	require.NotNil(t, replicaConfig.Sink)
	require.NotNil(t, replicaConfig.Sink.KafkaConfig)
	require.Equal(t, &AWSMSKIAMConfig{
		Region:          "ap-northeast-1",
		RoleARN:         "arn:aws:iam::123456789012:role/TiCDCMSKProducer",
		RoleSessionName: "ticdc",
		ExternalID:      "external-id",
	}, replicaConfig.Sink.KafkaConfig.AWSMSKIAM)
}

func TestDateSeparatorSerialization(t *testing.T) {
	t.Parallel()

	var jsonConfig SinkConfig
	require.NoError(t, json.Unmarshal([]byte(`{"date-separator":"DAY"}`), &jsonConfig))
	require.Equal(t, DateSeparatorDay, util.GetOrZero(jsonConfig.DateSeparator))

	encoded, err := json.Marshal(jsonConfig)
	require.NoError(t, err)
	require.JSONEq(t, `{"date-separator":"day","integrity":null}`, string(encoded))

	var tomlConfig SinkConfig
	_, err = toml.Decode(`date-separator = "Month"`, &tomlConfig)
	require.NoError(t, err)
	require.Equal(t, DateSeparatorMonth, util.GetOrZero(tomlConfig.DateSeparator))

	err = json.Unmarshal([]byte(`{"date-separator":"week"}`), &SinkConfig{})
	require.Error(t, err)
	require.True(t, errors.ErrStorageSinkInvalidConfig.Equal(err), "%+v", err)

	_, err = toml.Decode(`date-separator = "week"`, &SinkConfig{})
	require.Error(t, err)
	require.ErrorContains(t, err, "CDC:ErrStorageSinkInvalidConfig")
}

func TestValidateTxnAtomicity(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		sinkURI        string
		expectedErr    string
		shouldSplitTxn bool
	}{
		{
			sinkURI:        "mysql://normal:123456@127.0.0.1:3306",
			expectedErr:    "",
			shouldSplitTxn: true,
		},
		{
			sinkURI:        "mysql://normal:123456@127.0.0.1:3306?transaction-atomicity=table",
			expectedErr:    "",
			shouldSplitTxn: false,
		},
		{
			sinkURI:        "mysql://normal:123456@127.0.0.1:3306?transaction-atomicity=none",
			expectedErr:    "",
			shouldSplitTxn: true,
		},
		{
			sinkURI:     "mysql://normal:123456@127.0.0.1:3306?transaction-atomicity=global",
			expectedErr: "global level atomicity is not supported by.*",
		},
		{
			sinkURI:     "tidb://normal:123456@127.0.0.1:3306?protocol=canal",
			expectedErr: ".*protocol canal is incompatible with tidb scheme.*",
		},
		{
			sinkURI:     "tidb://normal:123456@127.0.0.1:3306?protocol=default",
			expectedErr: ".*protocol default is incompatible with tidb scheme.*",
		},
		{
			sinkURI:     "tidb://normal:123456@127.0.0.1:3306?protocol=random",
			expectedErr: ".*protocol .* is incompatible with tidb scheme.*",
		},
		{
			sinkURI:        "blackhole://normal:123456@127.0.0.1:3306?transaction-atomicity=none",
			expectedErr:    "",
			shouldSplitTxn: true,
		},
		{
			sinkURI: "kafka://127.0.0.1:9092?transaction-atomicity=none" +
				"&protocol=open-protocol",
			expectedErr:    "",
			shouldSplitTxn: true,
		},
		{
			sinkURI:        "kafka://127.0.0.1:9092?protocol=default",
			expectedErr:    "",
			shouldSplitTxn: true,
		},
		{
			sinkURI:     "kafka://127.0.0.1:9092?transaction-atomicity=none",
			expectedErr: ".*unknown .* message protocol for sink.*",
		},
		{
			sinkURI: "kafka://127.0.0.1:9092?transaction-atomicity=table" +
				"&protocol=open-protocol",
			expectedErr: "table level atomicity is not supported by kafka scheme",
		},
		{
			sinkURI: "kafka://127.0.0.1:9092?transaction-atomicity=invalid" +
				"&protocol=open-protocol",
			expectedErr: "invalid level atomicity is not supported by kafka scheme",
		},
		{
			sinkURI: "pulsar://127.0.0.1:6550?transaction-atomicity=invalid" +
				"&protocol=open-protocol",
			expectedErr: "invalid level atomicity is not supported by pulsar scheme",
		},
		{
			sinkURI:        "pulsar://127.0.0.1:6550/test?protocol=canal-json",
			shouldSplitTxn: true,
		},
	}

	for _, tc := range testCases {
		cfg := SinkConfig{
			DispatchRules: []*DispatchRule{
				nil,
				{Matcher: []string{"src.orders"}, DispatcherRule: "table"},
				nil,
				{Matcher: []string{"src.customers"}, DispatcherRule: "table"},
			},
		}
		parsedSinkURI, err := url.Parse(tc.sinkURI)
		require.Nil(t, err)
		if tc.expectedErr == "" {
			require.Nil(t, cfg.validateAndAdjust(parsedSinkURI))
			require.Equal(t, tc.shouldSplitTxn, util.GetOrZero(cfg.TxnAtomicity).ShouldSplitTxn())
			require.Len(t, cfg.DispatchRules, 2)
			require.Equal(t, []string{"src.orders"}, cfg.DispatchRules[0].Matcher)
			require.Equal(t, []string{"src.customers"}, cfg.DispatchRules[1].Matcher)
		} else {
			require.Regexp(t, tc.expectedErr, cfg.validateAndAdjust(parsedSinkURI))
		}
	}
}

func TestValidateProtocol(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		sinkConfig *SinkConfig
		sinkURI    string
		result     string
	}{
		{
			sinkConfig: &SinkConfig{
				Protocol: util.AddressOf("default"),
			},
			sinkURI: "kafka://127.0.0.1:9092?protocol=whatever",
			result:  "whatever",
		},
		{
			sinkConfig: &SinkConfig{},
			sinkURI:    "kafka://127.0.0.1:9092?protocol=default",
			result:     "default",
		},
		{
			sinkConfig: &SinkConfig{
				Protocol: util.AddressOf("default"),
			},
			sinkURI: "kafka://127.0.0.1:9092",
			result:  "default",
		},
		{
			sinkConfig: &SinkConfig{
				Protocol: util.AddressOf("default"),
			},
			sinkURI: "pulsar://127.0.0.1:6650",
			result:  "default",
		},
		{
			sinkConfig: &SinkConfig{
				Protocol: util.AddressOf("canal-json"),
			},
			sinkURI: "pulsar://127.0.0.1:6650/test?protocol=canal-json",
			result:  "canal-json",
		},
	}
	for _, c := range testCases {
		parsedSinkURI, err := url.Parse(c.sinkURI)
		require.Nil(t, err)
		c.sinkConfig.validateAndAdjustSinkURI(parsedSinkURI)
		require.Equal(t, c.result, util.GetOrZero(c.sinkConfig.Protocol))
	}
}

func TestApplyParameterBySinkURI(t *testing.T) {
	t.Parallel()
	kafkaURI := "kafka://127.0.0.1:9092?protocol=whatever&transaction-atomicity=none"
	testCases := []struct {
		sinkConfig           *SinkConfig
		sinkURI              string
		expectedErr          string
		expectedProtocol     string
		expectedTxnAtomicity AtomicityLevel
	}{
		// test only config file
		{
			sinkConfig: &SinkConfig{
				Protocol:     util.AddressOf("default"),
				TxnAtomicity: util.AddressOf(noneTxnAtomicity),
			},
			sinkURI:              "kafka://127.0.0.1:9092",
			expectedProtocol:     "default",
			expectedTxnAtomicity: noneTxnAtomicity,
		},
		// test only sink uri
		{
			sinkConfig:           &SinkConfig{},
			sinkURI:              kafkaURI,
			expectedProtocol:     "whatever",
			expectedTxnAtomicity: noneTxnAtomicity,
		},
		// test conflict scenarios
		{
			sinkConfig: &SinkConfig{
				Protocol:     util.AddressOf("default"),
				TxnAtomicity: util.AddressOf(tableTxnAtomicity),
			},
			sinkURI:              kafkaURI,
			expectedProtocol:     "whatever",
			expectedTxnAtomicity: noneTxnAtomicity,
			expectedErr:          "incompatible configuration in sink uri",
		},
		{
			sinkConfig: &SinkConfig{
				Protocol:     util.AddressOf("default"),
				TxnAtomicity: util.AddressOf(unknownTxnAtomicity),
			},
			sinkURI:              kafkaURI,
			expectedProtocol:     "whatever",
			expectedTxnAtomicity: noneTxnAtomicity,
			expectedErr:          "incompatible configuration in sink uri",
		},
	}
	for _, tc := range testCases {
		parsedSinkURI, err := url.Parse(tc.sinkURI)
		require.Nil(t, err)
		err = tc.sinkConfig.applyParameterBySinkURI(parsedSinkURI)

		require.Equal(t, util.AddressOf(tc.expectedProtocol), tc.sinkConfig.Protocol)
		require.Equal(t, util.AddressOf(tc.expectedTxnAtomicity), tc.sinkConfig.TxnAtomicity)
		if tc.expectedErr == "" {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, tc.expectedErr)
		}
	}
}

func TestValidateDDLDispatchRule(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name     string
		sinkURI  string
		protocol string
		rule     DDLDispatchRule
		wantErr  string
	}{
		{
			name:     "unset keeps protocol default",
			sinkURI:  "kafka://127.0.0.1:9092?protocol=canal-json",
			protocol: "canal-json",
		},
		{
			name:     "canal-json all partitions",
			sinkURI:  "kafka://127.0.0.1:9092?protocol=canal-json",
			protocol: "canal-json",
			rule:     DDLDispatchRulePartitionAll,
		},
		{
			name:     "canal zero on ssl",
			sinkURI:  "kafka+ssl://127.0.0.1:9093?protocol=canal",
			protocol: "canal",
			rule:     DDLDispatchRulePartitionZero,
		},
		{
			name:     "pulsar rejected",
			sinkURI:  "pulsar://127.0.0.1:6650/test?protocol=canal-json",
			protocol: "canal-json",
			rule:     DDLDispatchRulePartitionAll,
			wantErr:  "only supported for Kafka",
		},
		{
			name:     "non-canal protocol rejected",
			sinkURI:  "kafka://127.0.0.1:9092?protocol=open-protocol",
			protocol: "open-protocol",
			rule:     DDLDispatchRulePartitionAll,
			wantErr:  "only supported for canal and canal-json",
		},
		{
			name:     "invalid value rejected",
			sinkURI:  "kafka://127.0.0.1:9092?protocol=canal-json",
			protocol: "canal-json",
			rule:     DDLDispatchRule("all"),
			wantErr:  "invalid ddl-dispatch-rule",
		},
		{
			name:    "invalid uri value rejected",
			sinkURI: "kafka://127.0.0.1:9092?protocol=canal-json&ddl-dispatch-rule=invalid",
			wantErr: "invalid ddl-dispatch-rule",
		},
		{
			name:    "mysql rejected",
			sinkURI: "mysql://127.0.0.1:3306/test",
			rule:    DDLDispatchRulePartitionAll,
			wantErr: "only supported for Kafka",
		},
		{
			name:     "storage rejected",
			sinkURI:  "s3://bucket/test?protocol=canal-json",
			protocol: "canal-json",
			rule:     DDLDispatchRulePartitionAll,
			wantErr:  "only supported for Kafka",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := &SinkConfig{}
			if tc.protocol != "" {
				cfg.Protocol = new(tc.protocol)
			}
			if tc.rule != "" {
				cfg.DDLDispatchRule = new(tc.rule)
			}
			parsedSinkURI, err := url.Parse(tc.sinkURI)
			require.NoError(t, err)
			err = cfg.validateAndAdjust(parsedSinkURI)
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

func TestApplyDDLDispatchRule(t *testing.T) {
	t.Parallel()

	var cfg SinkConfig
	_, err := toml.Decode("ddl-dispatch-rule = \"partition-all\"", &cfg)
	require.NoError(t, err)
	require.Equal(t, new(DDLDispatchRulePartitionAll), cfg.DDLDispatchRule)

	cfg = SinkConfig{Protocol: new("canal-json")}
	sinkURI, err := url.Parse("kafka://127.0.0.1:9092?ddl-dispatch-rule=partition-all")
	require.NoError(t, err)
	require.NoError(t, cfg.applyParameterBySinkURI(sinkURI))
	require.Equal(t, new(DDLDispatchRulePartitionAll), cfg.DDLDispatchRule)

	conflict := SinkConfig{
		Protocol:        new("canal-json"),
		DDLDispatchRule: new(DDLDispatchRulePartitionZero),
	}
	err = conflict.applyParameterBySinkURI(sinkURI)
	require.ErrorContains(t, err, "incompatible configuration in sink uri")
	require.Equal(t, new(DDLDispatchRulePartitionAll), conflict.DDLDispatchRule)

	var resetCfg SinkConfig
	_, err = toml.Decode("ddl-dispatch-rule = \"\"", &resetCfg)
	require.NoError(t, err)
	require.Equal(t, new(DDLDispatchRule("")), resetCfg.DDLDispatchRule)
	canalURI, err := url.Parse("kafka://127.0.0.1:9092?protocol=canal-json")
	require.NoError(t, err)
	require.NoError(t, resetCfg.validateAndAdjust(canalURI))
	require.Nil(t, resetCfg.DDLDispatchRule)

	resetCfg = SinkConfig{
		Protocol:        new("canal-json"),
		DDLDispatchRule: new(DDLDispatchRulePartitionAll),
	}
	emptyURI, err := url.Parse("kafka://127.0.0.1:9092?protocol=canal-json&ddl-dispatch-rule=")
	require.NoError(t, err)
	require.NoError(t, resetCfg.validateAndAdjust(emptyURI))
	require.Nil(t, resetCfg.DDLDispatchRule)
}

func TestResolveDDLDispatchRule(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name     string
		protocol Protocol
		rule     *DDLDispatchRule
		expected DDLDispatchRule
	}{
		{
			name:     "unset rule canal-json",
			protocol: ProtocolCanalJSON,
			expected: DDLDispatchRulePartitionZero,
		},
		{
			name:     "unset rule open",
			protocol: ProtocolOpen,
			expected: DDLDispatchRulePartitionAll,
		},
		{
			name:     "empty rule open fallback",
			protocol: ProtocolOpen,
			rule:     new(DDLDispatchRule("")),
			expected: DDLDispatchRulePartitionAll,
		},
		{
			name:     "canal all",
			protocol: ProtocolCanal,
			rule:     new(DDLDispatchRulePartitionAll),
			expected: DDLDispatchRulePartitionAll,
		},
		{
			name:     "canal-json all",
			protocol: ProtocolCanalJSON,
			rule:     new(DDLDispatchRulePartitionAll),
			expected: DDLDispatchRulePartitionAll,
		},
		{
			name:     "canal-json zero",
			protocol: ProtocolCanalJSON,
			rule:     new(DDLDispatchRulePartitionZero),
			expected: DDLDispatchRulePartitionZero,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.expected, ResolveDDLDispatchRule(tc.protocol, tc.rule))
		})
	}
}

func TestCheckCompatibilityWithSinkURI(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		newSinkConfig        *SinkConfig
		oldSinkConfig        *SinkConfig
		newsinkURI           string
		expectedErr          string
		expectedProtocol     *string
		expectedTxnAtomicity *AtomicityLevel
	}{
		// test no update
		{
			newSinkConfig:        &SinkConfig{},
			oldSinkConfig:        &SinkConfig{},
			newsinkURI:           "kafka://",
			expectedProtocol:     nil,
			expectedTxnAtomicity: nil,
		},
		// test update config return err
		{
			newSinkConfig: &SinkConfig{
				TxnAtomicity: util.AddressOf(tableTxnAtomicity),
			},
			oldSinkConfig: &SinkConfig{
				TxnAtomicity: util.AddressOf(noneTxnAtomicity),
			},
			newsinkURI:           "kafka://127.0.0.1:9092?transaction-atomicity=none",
			expectedErr:          "incompatible configuration in sink uri",
			expectedProtocol:     nil,
			expectedTxnAtomicity: util.AddressOf(noneTxnAtomicity),
		},
		// test update compatible config
		{
			newSinkConfig: &SinkConfig{
				Protocol: util.AddressOf("canal"),
			},
			oldSinkConfig: &SinkConfig{
				TxnAtomicity: util.AddressOf(noneTxnAtomicity),
			},
			newsinkURI:           "kafka://127.0.0.1:9092?transaction-atomicity=none",
			expectedProtocol:     util.AddressOf("canal"),
			expectedTxnAtomicity: util.AddressOf(noneTxnAtomicity),
		},
		// test update sinkuri
		{
			newSinkConfig: &SinkConfig{
				TxnAtomicity: util.AddressOf(noneTxnAtomicity),
			},
			oldSinkConfig: &SinkConfig{
				TxnAtomicity: util.AddressOf(noneTxnAtomicity),
			},
			newsinkURI:           "kafka://127.0.0.1:9092?transaction-atomicity=table",
			expectedProtocol:     nil,
			expectedTxnAtomicity: util.AddressOf(tableTxnAtomicity),
		},
	}
	for _, tc := range testCases {
		err := tc.newSinkConfig.CheckCompatibilityWithSinkURI(tc.oldSinkConfig, tc.newsinkURI)
		if tc.expectedErr == "" {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, tc.expectedErr)
		}
		require.Equal(t, tc.expectedProtocol, tc.newSinkConfig.Protocol)
		require.Equal(t, tc.expectedTxnAtomicity, tc.newSinkConfig.TxnAtomicity)
	}
}

func TestCheckCompatibilityWithSinkURIMasksCredentialsInParseError(t *testing.T) {
	t.Parallel()

	err := new(SinkConfig).CheckCompatibilityWithSinkURI(
		new(SinkConfig), "mysql://root:verysecure@127.0.0.1/%zz")
	require.Error(t, err)
	require.NotContains(t, err.Error(), "verysecure")
	require.Contains(t, err.Error(), "invalid URL escape")
}

func TestValidateTableRoute(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name    string
		cfg     *SinkConfig
		wantErr string
	}{
		{
			name: "valid routing rule",
			cfg: &SinkConfig{
				DispatchRules: []*DispatchRule{
					{
						Matcher:      []string{"db1.*"},
						TargetSchema: "archive",
						TargetTable:  "{table}_bak",
					},
				},
			},
		},
		{
			name: "invalid target schema expression",
			cfg: &SinkConfig{
				DispatchRules: []*DispatchRule{
					{
						Matcher:      []string{"db1.*"},
						TargetSchema: "{bad}",
						TargetTable:  "{table}_bak",
					},
				},
			},
			wantErr: "target-schema",
		},
		{
			name: "mq dispatch rule ignored",
			cfg: &SinkConfig{
				DispatchRules: []*DispatchRule{
					{
						Matcher:       []string{"db1.*"},
						PartitionRule: "columns",
						Columns:       []string{"id"},
					},
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.cfg.validateTableRoute()
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantErr)
			}
		})
	}
}

func TestValidateRoutingExpression(t *testing.T) {
	t.Parallel()

	validExpressions := []string{
		"",
		"archive",
		"orders_bak",
		"archive_v2",
		"db-01.table_02",
		"{schema}",
		"{table}",
		"{schema}_{table}",
		"{table}_bak",
		"bak_{table}_v2",
		"{schema}_backup",
		"archive_{schema}_{table}_v2",
		"prefix_{schema}_middle_{table}_suffix",
		"{schema}_{schema}_{table}",
	}

	for _, expr := range validExpressions {
		name := expr
		if name == "" {
			name = "empty"
		}
		t.Run(name, func(t *testing.T) {
			require.NoError(t, validateRoutingExpression("target-table", expr))
		})
	}
}

func TestValidateRoutingExpressionRejectsInvalidExpressions(t *testing.T) {
	t.Parallel()

	invalidExpressions := []string{
		"{invalid}",
		"{Schema}",
		"{TABLE}",
		"{schema",
		"schema}",
		"{table",
		"{",
		"}",
		"{{schema}}",
		"{schema}{bad}",
		"prefix_{schema}_{bad}",
	}

	for _, expr := range invalidExpressions {
		t.Run(expr, func(t *testing.T) {
			err := validateRoutingExpression("target-table", expr)
			require.Error(t, err)
			code, ok := errors.RFCCode(err)
			require.True(t, ok)
			require.Equal(t, errors.ErrInvalidTableRoutingRule.RFCCode(), code)
		})
	}
}

func TestValidateAndAdjustCSVConfig(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		config  *CSVConfig
		wantErr string
	}{
		{
			name: "valid quote",
			config: &CSVConfig{
				Quote:                "\"",
				Delimiter:            ",",
				BinaryEncodingMethod: BinaryEncodingBase64,
			},
			wantErr: "",
		},
		{
			name: "quote has multiple characters",
			config: &CSVConfig{
				Quote: "***",
			},
			wantErr: "csv config quote contains more than one character",
		},
		{
			name: "quote contains line break character",
			config: &CSVConfig{
				Quote: "\n",
			},
			wantErr: "csv config quote cannot be line break character",
		},
		{
			name: "valid delimiter1",
			config: &CSVConfig{
				Quote:                "\"",
				Delimiter:            ",",
				BinaryEncodingMethod: BinaryEncodingHex,
			},
			wantErr: "",
		},
		{
			name: "valid delimiter with 2 characters",
			config: &CSVConfig{
				Quote:                "\"",
				Delimiter:            "FE",
				BinaryEncodingMethod: BinaryEncodingHex,
			},
			wantErr: "",
		},
		{
			name: "valid delimiter with 3 characters",
			config: &CSVConfig{
				Quote:                "\"",
				Delimiter:            "|@|",
				BinaryEncodingMethod: BinaryEncodingHex,
			},
			wantErr: "",
		},
		{
			name: "delimiter is empty",
			config: &CSVConfig{
				Quote:     "'",
				Delimiter: "",
			},
			wantErr: "csv config delimiter cannot be empty",
		},
		{
			name: "delimiter contains line break character",
			config: &CSVConfig{
				Quote:     "'",
				Delimiter: "\r",
			},
			wantErr: "csv config delimiter contains line break characters",
		},
		{
			name: "delimiter contains more than three characters",
			config: &CSVConfig{
				Quote:     "'",
				Delimiter: "FEFA",
			},
			wantErr: "csv config delimiter contains more than three characters, note that escape " +
				"sequences can only be used in double quotes in toml configuration items.",
		},
		{
			name: "delimiter and quote are same",
			config: &CSVConfig{
				Quote:     "'",
				Delimiter: "'",
			},
			wantErr: "csv config quote and delimiter has common characters which is not allowed",
		},
		{
			name: "delimiter and quote contain common characters",
			config: &CSVConfig{
				Quote:     "E",
				Delimiter: "FE",
			},
			wantErr: "csv config quote and delimiter has common characters which is not allowed",
		},
		{
			name: "invalid binary encoding method",
			config: &CSVConfig{
				Quote:                "\"",
				Delimiter:            ",",
				BinaryEncodingMethod: "invalid",
			},
			wantErr: "csv config binary-encoding-method can only be hex or base64",
		},
	}
	for _, c := range tests {
		tc := c
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := &SinkConfig{
				CSVConfig: tc.config,
			}
			if tc.wantErr == "" {
				require.Nil(t, s.CSVConfig.validateAndAdjust())
			} else {
				require.Regexp(t, tc.wantErr, s.CSVConfig.validateAndAdjust())
			}
		})
	}
}

func TestValidateAndAdjustStorageConfig(t *testing.T) {
	t.Parallel()

	sinkURI, err := url.Parse("s3://bucket?protocol=csv")
	require.NoError(t, err)
	s := GetDefaultReplicaConfig()
	s.Sink.DispatchRules = []*DispatchRule{
		nil,
		{Matcher: []string{"src.*"}, DispatcherRule: "table"},
		nil,
	}
	err = s.ValidateAndAdjust(sinkURI)
	require.NoError(t, err)
	require.Equal(t, DefaultFileIndexWidth, util.GetOrZero(s.Sink.FileIndexWidth))
	require.Len(t, s.Sink.DispatchRules, 1)
	require.Equal(t, "table", s.Sink.DispatchRules[0].PartitionRule)

	err = s.ValidateAndAdjust(sinkURI)
	require.NoError(t, err)
	require.Equal(t, DefaultFileIndexWidth, util.GetOrZero(s.Sink.FileIndexWidth))

	s.Sink.FileIndexWidth = util.AddressOf(16)
	err = s.ValidateAndAdjust(sinkURI)
	require.NoError(t, err)
	require.Equal(t, 16, util.GetOrZero(s.Sink.FileIndexWidth))
}

func TestShouldSendBootstrapMsg(t *testing.T) {
	t.Parallel()
	sinkConfig := GetDefaultReplicaConfig().Sink
	require.False(t, sinkConfig.ShouldSendBootstrapMsg())

	protocol := "simple"
	sinkConfig.Protocol = &protocol
	require.True(t, sinkConfig.ShouldSendBootstrapMsg())

	count := int32(0)
	sinkConfig.SendBootstrapInMsgCount = &count
	require.False(t, sinkConfig.ShouldSendBootstrapMsg())
}

func TestShouldSendAllBootstrapAtStart(t *testing.T) {
	t.Parallel()
	sinkConfig := GetDefaultReplicaConfig().Sink
	protocol := "simple"
	sinkConfig.Protocol = &protocol
	require.False(t, sinkConfig.ShouldSendAllBootstrapAtStart())

	should := true
	sinkConfig.SendAllBootstrapAtStart = &should
	require.True(t, sinkConfig.ShouldSendAllBootstrapAtStart())
}
