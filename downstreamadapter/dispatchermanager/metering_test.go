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

package dispatchermanager

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDispatcherManagerMeteringCounter(t *testing.T) {
	t.Parallel()

	dm1 := createTestManager(t)
	dm2 := createTestManager(t)
	require.Greater(t, dm2.metering.dmEpoch, dm1.metering.dmEpoch)

	// Without traffic metering attached on SharedInfo, GetMeteringSnapshot and
	// heartbeats emit zeroes.
	dm1.metering.Add(120)
	epoch, bytes := dm1.GetMeteringSnapshot()
	require.Zero(t, epoch)
	require.Zero(t, bytes)
	req := dm1.aggregateDispatcherHeartbeats(false)
	require.Zero(t, req.DmEpoch)
	require.Zero(t, req.MeteringBytes)

	// Once attached, Snapshot and aggregateDispatcherHeartbeats emit monotonic cumulative totals.
	dm1.sharedInfo.SetTrafficMetering(nil, dm1.metering.Add)
	require.True(t, dm1.metering.HasUnsent())
	epoch, bytes = dm1.GetMeteringSnapshot()
	require.Equal(t, dm1.metering.dmEpoch, epoch)
	require.Equal(t, uint64(120), bytes)

	req = dm1.aggregateDispatcherHeartbeats(false)
	require.Equal(t, dm1.metering.dmEpoch, req.DmEpoch)
	require.Equal(t, uint64(120), req.MeteringBytes)
	require.False(t, dm1.metering.HasUnsent())

	dm1.metering.Add(45)
	require.True(t, dm1.metering.HasUnsent())
	req = dm1.aggregateDispatcherHeartbeats(false)
	require.Equal(t, dm1.metering.dmEpoch, req.DmEpoch)
	require.Equal(t, uint64(165), req.MeteringBytes)
	require.False(t, dm1.metering.HasUnsent())
}
