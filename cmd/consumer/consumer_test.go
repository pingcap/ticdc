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
		{
			name:       "pulsar always gated globally even with open protocol",
			sourceType: source.KindPulsar,
			partitions: 4,
			protocol:   config.ProtocolOpen,
			cfg:        defaultCfg,
			want:       conductor.WatermarkGateGlobal,
		},
		{
			name:       "pulsar single partition also gated globally",
			sourceType: source.KindPulsar,
			partitions: 1,
			protocol:   config.ProtocolSimple,
			cfg:        defaultCfg,
			want:       conductor.WatermarkGateGlobal,
		},
		{
			name:       "kafka canal-json default routing uses partition zero gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolCanalJSON,
			cfg:        defaultCfg,
			want:       conductor.WatermarkGatePartitionZero,
		},
		{
			name:       "kafka canal table routing uses partition zero gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolCanal,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "table"}),
			want:       conductor.WatermarkGatePartitionZero,
		},
		{
			name:       "kafka canal-json multi partition ts rule uses global gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolCanalJSON,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "ts"}),
			want:       conductor.WatermarkGateGlobal,
		},
		{
			name:       "kafka canal-json single partition with ts rule uses partition zero gate",
			sourceType: source.KindKafka,
			partitions: 1,
			protocol:   config.ProtocolCanalJSON,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "ts"}),
			want:       conductor.WatermarkGatePartitionZero,
		},
		{
			name:       "kafka open default rule unblocked across partitions",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolOpen,
			cfg:        defaultCfg,
			want:       conductor.WatermarkGateNone,
		},
		{
			name:       "kafka table and table-routing-only rules unblocked",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolSimple,
			cfg: withRules(
				&config.DispatchRule{Matcher: []string{"test.routed"}, TargetSchema: "out", TargetTable: "routed"},
				&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "table"},
			),
			want: conductor.WatermarkGateNone,
		},
		{
			name:       "kafka single partition with ts rule unblocked",
			sourceType: source.KindKafka,
			partitions: 1,
			protocol:   config.ProtocolOpen,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "ts"}),
			want:       conductor.WatermarkGateNone,
		},
		{
			name:       "kafka multi partition ts rule requires global gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolOpen,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "ts"}),
			want:       conductor.WatermarkGateGlobal,
		},
		{
			name:       "kafka multi partition legacy dispatcher ts requires global gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolAvro,
			cfg:        legacyCfg,
			want:       conductor.WatermarkGateGlobal,
		},
		{
			name:       "kafka multi partition columns rule requires global gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolSimple,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, Columns: []string{"v"}}),
			want:       conductor.WatermarkGateGlobal,
		},
		{
			name:       "kafka multi partition index-value without index name requires global gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolDebezium,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "index-value"}),
			want:       conductor.WatermarkGateGlobal,
		},
		{
			name:       "kafka multi partition index-value with index name requires global gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolOpen,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "index-value", IndexName: "uk_idx"}),
			want:       conductor.WatermarkGateGlobal,
		},
		{
			name:       "storage default single dispatcher unblocked",
			sourceType: source.KindStorage,
			partitions: 0,
			protocol:   config.ProtocolCsv,
			cfg:        withSplitStorage(false),
			want:       conductor.WatermarkGateNone,
		},
		{
			name:       "storage EnableTableAcrossNodes requires global gate",
			sourceType: source.KindStorage,
			partitions: 0,
			protocol:   config.ProtocolCanalJSON,
			cfg:        withSplitStorage(true),
			want:       conductor.WatermarkGateGlobal,
		},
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
