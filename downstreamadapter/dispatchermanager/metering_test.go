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

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/stretchr/testify/require"
)

func TestDispatcherManagerMeteringStateMachine(t *testing.T) {
	t.Parallel()

	dm := createTestManager(t)
	dm.meta.maintainerID = "maintainer-1"
	dm.meta.maintainerEpoch = 3

	dm.metering.Add(120)
	version, seq, bytes := dm.metering.Sealed()
	require.Zero(t, version)
	require.Zero(t, seq)
	require.Zero(t, bytes)

	// New coordinator version & seq seals current into sealedBytes and swaps current to 0.
	dm.metering.Seal(10, 1)
	version, seq, bytes = dm.metering.Sealed()
	require.Equal(t, int64(10), version)
	require.Equal(t, uint64(1), seq)
	require.Equal(t, uint64(120), bytes)

	// Receiving the same (version, seq) must be idempotent even if new bytes flushed.
	dm.metering.Add(45)
	dm.metering.Seal(10, 1)
	version, seq, bytes = dm.metering.Sealed()
	require.Equal(t, int64(10), version)
	require.Equal(t, uint64(1), seq)
	require.Equal(t, uint64(120), bytes)

	// Older coordinator version/seq must be ignored.
	dm.metering.Seal(9, 99)
	version, seq, bytes = dm.metering.Sealed()
	require.Equal(t, int64(10), version)
	require.Equal(t, uint64(1), seq)
	require.Equal(t, uint64(120), bytes)

	// Higher seq in same coordinator version seals only the newly flushed 45 bytes.
	dm.metering.Seal(10, 2)
	version, seq, bytes = dm.metering.Sealed()
	require.Equal(t, int64(10), version)
	require.Equal(t, uint64(2), seq)
	require.Equal(t, uint64(45), bytes)

	// Higher coordinator version (coordinator failover) resets seq cleanly and seals new bytes.
	dm.metering.Add(80)
	dm.metering.Seal(11, 1)
	version, seq, bytes = dm.metering.Sealed()
	require.Equal(t, int64(11), version)
	require.Equal(t, uint64(1), seq)
	require.Equal(t, uint64(80), bytes)

	// aggregateDispatcherHeartbeats carries the sealed tuple.
	dm.sharedInfo.SetTrafficMetering(nil, dm.metering.Add)
	req := dm.aggregateDispatcherHeartbeats(false)
	require.Equal(t, int64(11), req.CoordinatorVersion)
	require.Equal(t, uint64(1), req.MeteringSeq)
	require.Equal(t, uint64(80), req.MeteringBytes)

	// HeartBeatResponseHandler forwards fenced commands and drops stale maintainer_epoch.
	handler := &HeartBeatResponseHandler{}
	dm.metering.Add(15)
	handler.Handle(dm, NewHeartBeatResponse(node.ID("stale-maintainer"), &heartbeatpb.HeartBeatResponse{
		ChangefeedID:       dm.changefeedID.ToPB(),
		MaintainerEpoch:    2,
		CoordinatorVersion: 11,
		MeteringSeq:        2,
	}))
	_, seq, _ = dm.metering.Sealed()
	require.Equal(t, uint64(1), seq)

	handler.Handle(dm, NewHeartBeatResponse(node.ID("maintainer-1"), &heartbeatpb.HeartBeatResponse{
		ChangefeedID:       dm.changefeedID.ToPB(),
		MaintainerEpoch:    3,
		CoordinatorVersion: 11,
		MeteringSeq:        2,
	}))
	version, seq, bytes = dm.metering.Sealed()
	require.Equal(t, int64(11), version)
	require.Equal(t, uint64(2), seq)
	require.Equal(t, uint64(15), bytes)
}
