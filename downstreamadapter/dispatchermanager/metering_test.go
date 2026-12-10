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
	"context"
	"sync"
	"testing"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/stretchr/testify/require"
)

func TestDispatcherManagerMeteringCounter(t *testing.T) {
	t.Parallel()

	dm1 := createTestManager(t)

	// Without metered traffic, DmEpoch is still emitted while MeteringBytes and
	// HasUnsent remain zero.
	require.Equal(t, uint64(1), dm1.GetDmEpoch())
	require.Zero(t, dm1.GetMeteringBytes())
	require.False(t, dm1.metering.HasUnsent())
	req := dm1.aggregateDispatcherHeartbeats(false)
	require.Equal(t, uint64(1), req.DmEpoch)
	require.Zero(t, req.MeteringBytes)

	// Adding flushed bytes causes GetMeteringBytes and aggregateDispatcherHeartbeats
	// to emit monotonic cumulative totals together with DmEpoch.
	dm1.metering.Add(120)
	require.True(t, dm1.metering.HasUnsent())
	require.Equal(t, uint64(1), dm1.GetDmEpoch())
	require.Equal(t, uint64(120), dm1.GetMeteringBytes())

	req = dm1.aggregateDispatcherHeartbeats(false)
	require.Equal(t, uint64(1), req.DmEpoch)
	require.Equal(t, uint64(120), req.MeteringBytes)
	require.False(t, dm1.metering.HasUnsent())

	dm1.metering.Add(45)
	require.True(t, dm1.metering.HasUnsent())
	req = dm1.aggregateDispatcherHeartbeats(false)
	require.Equal(t, uint64(1), req.DmEpoch)
	require.Equal(t, uint64(165), req.MeteringBytes)
	require.False(t, dm1.metering.HasUnsent())
}

func TestDispatcherManagerStopWritePathFlushesUnsentMetering(t *testing.T) {
	dm := createTestManager(t)
	require.True(t, dm.TryUpdateMaintainer(node.ID("maintainer-1"), 1))
	dm.metering.Add(120)
	dm.aggregateDispatcherHeartbeats(false)
	dm.metering.Add(45)
	require.True(t, dm.metering.HasUnsent())

	dm.stopWritePath(false)
	dm.heartbeatRequestQueue.Close()

	req := dm.heartbeatRequestQueue.Dequeue(t.Context())
	require.NotNil(t, req)
	require.Equal(t, node.ID("maintainer-1"), req.TargetID)
	require.Equal(t, uint64(1), req.Request.DmEpoch)
	require.Equal(t, uint64(165), req.Request.MeteringBytes)
	require.False(t, dm.metering.HasUnsent())
	require.Nil(t, dm.heartbeatRequestQueue.Dequeue(t.Context()))

	// Without unsent metering bytes, stopWritePath(false) must not enqueue a redundant heartbeat.
	dm2 := createTestManager(t)
	dm2.metering.Add(100)
	dm2.aggregateDispatcherHeartbeats(false)
	require.False(t, dm2.metering.HasUnsent())

	dm2.stopWritePath(false)
	dm2.heartbeatRequestQueue.Close()
	require.Nil(t, dm2.heartbeatRequestQueue.Dequeue(t.Context()))

	// Canceled shutdown (cancelFirst = true) must not enqueue a final heartbeat even with unsent bytes.
	dm3 := createTestManager(t)
	require.True(t, dm3.TryUpdateMaintainer(node.ID("maintainer-1"), 1))
	dm3.metering.Add(75)
	dm3.stopWritePath(true)
	dm3.heartbeatRequestQueue.Close()
	require.Nil(t, dm3.heartbeatRequestQueue.Dequeue(t.Context()))
}

func TestDispatcherManagerAttachMetering(t *testing.T) {
	t.Parallel()

	dm := createTestManager(t)
	maintainer := node.ID("maintainer-1")
	require.True(t, dm.TryUpdateMaintainer(maintainer, 1))

	// Status-change collection attaches accumulated metering bytes onto enqueued heartbeats.
	dm.metering.Add(90)
	statusCtx, statusCancel := context.WithCancel(t.Context())
	var statusWG sync.WaitGroup
	statusWG.Go(func() { dm.collectComponentStatusWhenChanged(statusCtx) })

	dm.sharedInfo.GetStatusesChan() <- &heartbeatpb.TableSpanStatus{
		ComponentStatus: heartbeatpb.ComponentState_Working,
	}
	statusReq := dm.heartbeatRequestQueue.Dequeue(t.Context())
	require.NotNil(t, statusReq)
	require.Equal(t, maintainer, statusReq.TargetID)
	require.Len(t, statusReq.Request.Statuses, 1)
	require.Equal(t, uint64(1), statusReq.Request.DmEpoch)
	require.Equal(t, uint64(90), statusReq.Request.MeteringBytes)
	require.False(t, dm.metering.HasUnsent())
	statusCancel()
	statusWG.Wait()

	// Error collection attaches monotonic metering bytes onto enqueued error heartbeats.
	dm.metering.Add(30)
	errCtx, errCancel := context.WithCancel(t.Context())
	var errWG sync.WaitGroup
	errWG.Go(func() { dm.collectErrors(errCtx) })

	dm.sharedInfo.GetErrCh() <- errors.New("boom")
	errReq := dm.heartbeatRequestQueue.Dequeue(t.Context())
	require.NotNil(t, errReq)
	require.Equal(t, maintainer, errReq.TargetID)
	require.NotNil(t, errReq.Request.Err)
	require.Equal(t, "boom", errReq.Request.Err.Message)
	require.Equal(t, uint64(1), errReq.Request.DmEpoch)
	require.Equal(t, uint64(120), errReq.Request.MeteringBytes)
	require.False(t, dm.metering.HasUnsent())
	errCancel()
	errWG.Wait()
}
