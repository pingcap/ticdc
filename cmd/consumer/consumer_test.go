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

package main

import (
	"math"
	"net/url"
	"testing"

	"github.com/pingcap/ticdc/cmd/consumer/conductor"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestWatermarkGateMode(t *testing.T) {
	defaultCfg := config.GetDefaultReplicaConfig()

	withRules := func(rules ...*config.DispatchRule) *config.ReplicaConfig {
		cfg := config.GetDefaultReplicaConfig()
		cfg.Sink.DispatchRules = rules
		return cfg
	}
	legacyCfg := withRules(&config.DispatchRule{Matcher: []string{"*.*"}, DispatcherRule: "ts"})
	avroURI, err := url.Parse("kafka://127.0.0.1:9092/test?protocol=avro")
	require.NoError(t, err)
	require.NoError(t, legacyCfg.ValidateAndAdjust(avroURI))
	withSplitStorage := func(enabled bool) *config.ReplicaConfig {
		cfg := config.GetDefaultReplicaConfig()
		cfg.Scheduler.EnableTableAcrossNodes = new(enabled)
		return cfg
	}

	cases := []struct {
		name       string
		sourceType source.Kind
		partitions int32
		protocol   config.Protocol
		cfg        *config.ReplicaConfig
		want       conductor.WatermarkGate
	}{
		{"pulsar global", source.KindPulsar, 4, config.ProtocolOpen, defaultCfg, conductor.WatermarkGateGlobal},
		{"canal-json default partition-zero", source.KindKafka, 4, config.ProtocolCanalJSON, defaultCfg, conductor.WatermarkGatePartitionZero},
		{"canal-json multi-part ts global", source.KindKafka, 4, config.ProtocolCanalJSON, withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "ts"}), conductor.WatermarkGateGlobal},
		{"canal-json single-part ts partition-zero", source.KindKafka, 1, config.ProtocolCanalJSON, withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "ts"}), conductor.WatermarkGatePartitionZero},
		{"open uppercase default/table none", source.KindKafka, 4, config.ProtocolOpen, withRules(&config.DispatchRule{Matcher: []string{"test.a"}, PartitionRule: "DEFAULT"}, &config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "TABLE"}), conductor.WatermarkGateNone},
		{"open uppercase TS global", source.KindKafka, 4, config.ProtocolOpen, withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "TS"}), conductor.WatermarkGateGlobal},
		{"avro legacy dispatcher ts global", source.KindKafka, 4, config.ProtocolAvro, legacyCfg, conductor.WatermarkGateGlobal},
		{"simple columns rule global", source.KindKafka, 4, config.ProtocolSimple, withRules(&config.DispatchRule{Matcher: []string{"*.*"}, Columns: []string{"v"}}), conductor.WatermarkGateGlobal},
		{"open index-value rule global", source.KindKafka, 4, config.ProtocolOpen, withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "index-value", IndexName: "uk_idx"}), conductor.WatermarkGateGlobal},
		{"storage default none", source.KindStorage, 0, config.ProtocolCsv, withSplitStorage(false), conductor.WatermarkGateNone},
		{"storage split global", source.KindStorage, 0, config.ProtocolCanalJSON, withSplitStorage(true), conductor.WatermarkGateGlobal},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, watermarkGateMode(tc.sourceType, tc.partitions, tc.protocol, tc.cfg))
		})
	}

	require.Equal(t, "none", conductor.WatermarkGateNone.String())
	require.Equal(t, "partition-zero", conductor.WatermarkGatePartitionZero.String())
	require.Equal(t, "global", conductor.WatermarkGateGlobal.String())
}

func TestResolvePacerThresholds(t *testing.T) {
	require.Equal(t, int64(1<<30), pacerPauseBytes(0))
	require.Equal(t, int64(1<<30), pacerPauseBytes(math.MaxInt64))

	// 8 GiB container (~6.4 GiB Go memory limit) keeps the 1 GiB cap.
	total8GiB := uint64(8 << 30)
	require.Equal(t, int64(1<<30), pacerPauseBytes(int64(float64(total8GiB)*memoryLimitRatio)))

	// 1 GiB container (~819 MiB Go memory limit) scales down to 1/4 (~204 MiB).
	total1GiB := uint64(1 << 30)
	limit1GiB := int64(float64(total1GiB) * memoryLimitRatio)
	require.Equal(t, limit1GiB/4, pacerPauseBytes(limit1GiB))

	// Tiny container enforces the 64 MiB floor.
	require.Equal(t, int64(64<<20), pacerPauseBytes(128<<20))
}
