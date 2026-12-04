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
	"testing"

	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestShouldRequireWatermarkGate(t *testing.T) {
	defaultCfg := config.GetDefaultReplicaConfig()

	withRules := func(rules ...*config.DispatchRule) *config.ReplicaConfig {
		cfg := config.GetDefaultReplicaConfig()
		cfg.Sink.DispatchRules = rules
		return cfg
	}
	withSplitStorage := func(enabled bool) *config.ReplicaConfig {
		cfg := config.GetDefaultReplicaConfig()
		cfg.Scheduler.EnableTableAcrossNodes = util.AddressOf(enabled)
		return cfg
	}

	cases := []struct {
		name       string
		sourceType source.Kind
		partitions int32
		protocol   config.Protocol
		cfg        *config.ReplicaConfig
		want       bool
	}{
		{
			name:       "pulsar always gated even with open protocol",
			sourceType: source.KindPulsar,
			partitions: 4,
			protocol:   config.ProtocolOpen,
			cfg:        defaultCfg,
			want:       true,
		},
		{
			name:       "pulsar single partition also gated",
			sourceType: source.KindPulsar,
			partitions: 1,
			protocol:   config.ProtocolSimple,
			cfg:        defaultCfg,
			want:       true,
		},
		{
			name:       "kafka canal-json requires gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolCanalJSON,
			cfg:        defaultCfg,
			want:       true,
		},
		{
			name:       "kafka canal requires gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolCanal,
			cfg:        defaultCfg,
			want:       true,
		},
		{
			name:       "kafka open default rule unblocked across partitions",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolOpen,
			cfg:        defaultCfg,
			want:       false,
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
			want: false,
		},
		{
			name:       "kafka single partition with ts rule unblocked",
			sourceType: source.KindKafka,
			partitions: 1,
			protocol:   config.ProtocolOpen,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "ts"}),
			want:       false,
		},
		{
			name:       "kafka multi partition ts rule requires gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolOpen,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "ts"}),
			want:       true,
		},
		{
			name:       "kafka multi partition legacy dispatcher ts requires gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolAvro,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, DispatcherRule: "ts"}),
			want:       true,
		},
		{
			name:       "kafka multi partition columns rule requires gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolSimple,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, Columns: []string{"v"}}),
			want:       true,
		},
		{
			name:       "kafka multi partition index-value without index name requires gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolDebezium,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "index-value"}),
			want:       true,
		},
		{
			name:       "kafka multi partition index-value with index name requires gate",
			sourceType: source.KindKafka,
			partitions: 4,
			protocol:   config.ProtocolOpen,
			cfg:        withRules(&config.DispatchRule{Matcher: []string{"*.*"}, PartitionRule: "index-value", IndexName: "uk_idx"}),
			want:       true,
		},
		{
			name:       "storage default single dispatcher unblocked",
			sourceType: source.KindStorage,
			partitions: 0,
			protocol:   config.ProtocolCsv,
			cfg:        withSplitStorage(false),
			want:       false,
		},
		{
			name:       "storage EnableTableAcrossNodes requires gate",
			sourceType: source.KindStorage,
			partitions: 0,
			protocol:   config.ProtocolCanalJSON,
			cfg:        withSplitStorage(true),
			want:       true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, shouldRequireWatermarkGate(tc.sourceType, tc.partitions, tc.protocol, tc.cfg))
		})
	}
}
