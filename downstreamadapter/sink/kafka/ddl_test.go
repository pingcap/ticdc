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

package kafka

import (
	"testing"

	"github.com/pingcap/ticdc/downstreamadapter/sink/helper"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestResolveDDLDispatchRule(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name     string
		protocol config.Protocol
		rule     *string
		expected helper.DDLDispatchRule
	}{
		{
			name:     "canal-json default",
			protocol: config.ProtocolCanalJSON,
			expected: helper.PartitionZero,
		},
		{
			name:     "canal-json all",
			protocol: config.ProtocolCanalJSON,
			rule:     util.AddressOf(config.DDLDispatchRulePartitionAll),
			expected: helper.PartitionAll,
		},
		{
			name:     "canal-json zero",
			protocol: config.ProtocolCanalJSON,
			rule:     util.AddressOf(config.DDLDispatchRulePartitionZero),
			expected: helper.PartitionZero,
		},
		{
			name:     "canal all",
			protocol: config.ProtocolCanal,
			rule:     util.AddressOf(config.DDLDispatchRulePartitionAll),
			expected: helper.PartitionAll,
		},
		{
			name:     "open default",
			protocol: config.ProtocolOpen,
			expected: helper.PartitionAll,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sinkConfig := &config.SinkConfig{DDLDispatchRule: tc.rule}
			require.Equal(t, tc.expected, resolveDDLDispatchRule(tc.protocol, sinkConfig))
		})
	}
}
