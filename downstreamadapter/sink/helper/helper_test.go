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

package helper

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestGetDDLDispatchRule(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name       string
		protocol   config.Protocol
		configured *string
		expected   DDLDispatchRule
	}{
		{
			name:     "canal default",
			protocol: config.ProtocolCanal,
			expected: PartitionZero,
		},
		{
			name:     "canal-json default",
			protocol: config.ProtocolCanalJSON,
			expected: PartitionZero,
		},
		{
			name:     "open default",
			protocol: config.ProtocolOpen,
			expected: PartitionAll,
		},
		{
			name:       "canal configured all",
			protocol:   config.ProtocolCanal,
			configured: util.AddressOf(config.DDLDispatchRulePartitionAll),
			expected:   PartitionAll,
		},
		{
			name:       "canal-json configured all",
			protocol:   config.ProtocolCanalJSON,
			configured: util.AddressOf(config.DDLDispatchRulePartitionAll),
			expected:   PartitionAll,
		},
		{
			name:       "open configured zero",
			protocol:   config.ProtocolOpen,
			configured: util.AddressOf(config.DDLDispatchRulePartitionZero),
			expected:   PartitionZero,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.expected, GetDDLDispatchRule(tc.protocol, tc.configured))
		})
	}
}
