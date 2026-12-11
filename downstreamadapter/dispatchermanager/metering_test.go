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

	require.Equal(t, uint64(1), dm1.GetDmEpoch())
	require.Zero(t, dm1.GetMeteringBytes())
	req := dm1.aggregateDispatcherHeartbeats(false)
	require.Equal(t, uint64(1), req.DmEpoch)
	require.Zero(t, req.MeteringBytes)

	dm1.meteringBytes.Add(120)
	require.Equal(t, uint64(1), dm1.GetDmEpoch())
	require.Equal(t, uint64(120), dm1.GetMeteringBytes())

	req = dm1.aggregateDispatcherHeartbeats(false)
	require.Equal(t, uint64(1), req.DmEpoch)
	require.Equal(t, uint64(120), req.MeteringBytes)

	dm1.meteringBytes.Add(45)
	req = dm1.aggregateDispatcherHeartbeats(false)
	require.Equal(t, uint64(1), req.DmEpoch)
	require.Equal(t, uint64(165), req.MeteringBytes)
}

func TestDispatcherManagerStopWritePathFlushesMetering(t *testing.T) {
	dm := createTestManager(t)
	require.True(t, dm.TryUpdateMaintainer(node.ID("maintainer-1"), 1))
	dm.meteringBytes.Add(120)
	dm.aggregateDispatcherHeartbeats(false)
	dm.meteringBytes.Add(45)

	dm.stopWritePath(false)
	dm.heartbeatRequestQueue.Close()

	req := dm.heartbeatRequestQueue.Dequeue(t.Context())
	require.NotNil(t, req)
	require.Equal(t, node.ID("maintainer-1"), req.TargetID)
	require.Equal(t, uint64(1), req.Request.DmEpoch)
	require.Equal(t, uint64(165), req.Request.MeteringBytes)
	require.Nil(t, dm.heartbeatRequestQueue.Dequeue(t.Context()))

	dm2 := createTestManager(t)
	dm2.aggregateDispatcherHeartbeats(false)
	dm2.stopWritePath(false)
	dm2.heartbeatRequestQueue.Close()
	require.Nil(t, dm2.heartbeatRequestQueue.Dequeue(t.Context()))

	dm3 := createTestManager(t)
	require.True(t, dm3.TryUpdateMaintainer(node.ID("maintainer-1"), 1))
	dm3.meteringBytes.Add(75)
	dm3.stopWritePath(true)
	dm3.heartbeatRequestQueue.Close()
	require.Nil(t, dm3.heartbeatRequestQueue.Dequeue(t.Context()))

	dm4 := createTestManager(t)
	dm4.heartbeatRequestQueue = &HeartbeatRequestQueue{queue: make(chan *HeartBeatRequestWithTargetID, 1)}
	dm4.heartbeatRequestQueue.Enqueue(&HeartBeatRequestWithTargetID{TargetID: node.ID("maintainer-1")})
	require.True(t, dm4.TryUpdateMaintainer(node.ID("maintainer-1"), 1))
	dm4.meteringBytes.Add(99)
	dm4.stopWritePath(false)
}

func TestDispatcherManagerAttachMetering(t *testing.T) {
	t.Parallel()

	dm := createTestManager(t)
	maintainer := node.ID("maintainer-1")
	require.True(t, dm.TryUpdateMaintainer(maintainer, 1))

	dm.meteringBytes.Add(90)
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
	statusCancel()
	statusWG.Wait()

	dm.meteringBytes.Add(30)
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
	errCancel()
	errWG.Wait()
}
