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

package metering

import (
	"testing"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/stretchr/testify/require"
)

func TestCounter(t *testing.T) {
	t.Parallel()

	var c Counter
	require.Zero(t, c.TotalBytes())
	require.False(t, c.HasUnsent())

	cfID := common.NewChangeFeedIDWithName("cf-counter", "default")
	req := &heartbeatpb.HeartBeatRequest{ChangefeedID: cfID.ToPB()}
	c.AttachToHeartbeat(1, req)
	require.Equal(t, uint64(1), req.DmEpoch)
	require.Zero(t, req.MeteringBytes)
	require.False(t, c.HasUnsent())

	c.Add(120)
	require.Equal(t, uint64(120), c.TotalBytes())
	require.True(t, c.HasUnsent())

	c.AttachToHeartbeat(2, req)
	require.Equal(t, uint64(2), req.DmEpoch)
	require.Equal(t, uint64(120), req.MeteringBytes)
	require.False(t, c.HasUnsent())

	// MarkSent must ignore stale smaller totals.
	c.MarkSent(80)
	require.False(t, c.HasUnsent())

	c.Add(45)
	require.True(t, c.HasUnsent())
	require.Equal(t, uint64(165), c.TotalBytes())
	c.AttachToHeartbeat(2, req)
	require.Equal(t, uint64(165), req.MeteringBytes)
	require.False(t, c.HasUnsent())
}
