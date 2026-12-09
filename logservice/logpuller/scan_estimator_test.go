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

package logpuller

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/cdcpb"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestScanDensityAdmission(t *testing.T) {
	const mib = uint64(1024 * 1024)
	quota := newMemoryQuotaController(1024*mib, 8*mib)
	span := newTestQuotaSpan(1)
	quota.registerSpan(span)
	currentTs := setTestQuotaSpanLag(span, 24*time.Hour)
	region := newTestQuotaRegion(span)
	original, _, admitted := quota.AcquireScan(region, currentTs)
	require.True(t, admitted)
	require.InDelta(t, 20.63664, float64(original)/float64(mib), 0.00001)
	quota.ReleaseScan(original)

	// A partial empty scan cannot unlock cold admission.
	quota.observeScan(span, 0, false)
	scanBytes, _, admitted := quota.AcquireScan(region, currentTs)
	require.True(t, admitted)
	require.Equal(t, original, scanBytes)
	quota.ReleaseScan(scanBytes)

	quota.observeScan(span, 0, true)
	var leases []uint64
	for {
		bytes, _, ok := quota.AcquireScan(region, currentTs)
		if !ok {
			break
		}
		require.Equal(t, 4*mib, bytes)
		leases = append(leases, bytes)
	}
	require.Len(t, leases, 39)
	for _, bytes := range leases {
		quota.ReleaseScan(bytes)
	}

	// The same density produces larger reservations for older checkpoints.
	quota.observeScan(span, float64(8*mib)/(24*time.Hour).Seconds(), true)
	for _, tc := range []struct {
		lag      time.Duration
		expected uint64
	}{
		{12 * time.Hour, 8 * mib},
		{24 * time.Hour, 16 * mib},
	} {
		ts := setTestQuotaSpanLag(span, tc.lag)
		bytes, _, ok := quota.AcquireScan(newTestQuotaRegion(span), ts)
		require.True(t, ok)
		require.Equal(t, tc.expected, bytes)
		quota.ReleaseScan(bytes)
	}

	// A hot partial scan raises estimates immediately, without repricing leases.
	quota.observeScan(span, float64(original)/(24*time.Hour).Seconds(), false)
	var hotLeases []uint64
	for {
		bytes, _, ok := quota.AcquireScan(region, currentTs)
		if !ok {
			break
		}
		require.Equal(t, original, bytes)
		hotLeases = append(hotLeases, bytes)
	}
	require.Len(t, hotLeases, 8)
	for _, bytes := range hotLeases {
		quota.ReleaseScan(bytes)
	}
	quota.observeScan(span, 0, false)
	rate := span.scanDensity.density.bytesPerSecond
	quota.observeScan(span, 0, true)
	require.InDelta(t, rate*0.9, span.scanDensity.density.bytesPerSecond, 1e-9)

	// Actual event pressure still blocks cold scans.
	quota.observeScan(span, 0, true)
	require.True(t, quota.AcquireEvent(t.Context(), span, quota.pauseLowPriorityLimit))
	_, _, admitted = quota.AcquireScan(region, currentTs)
	require.False(t, admitted)
	quota.ReleaseEvent(quota.pauseLowPriorityLimit)
}

func TestScanDensityTableSharingAndFallback(t *testing.T) {
	quota := newMemoryQuotaController(1024*1024*1024, 8*1024*1024)
	first := &subscribedSpan{span: heartbeatpb.TableSpan{TableID: 1}}
	second := &subscribedSpan{span: heartbeatpb.TableSpan{TableID: 1}}
	other := &subscribedSpan{span: heartbeatpb.TableSpan{TableID: 2}}
	otherKeyspace := &subscribedSpan{span: heartbeatpb.TableSpan{TableID: 1, KeyspaceID: 2}}
	for _, span := range []*subscribedSpan{first, second, other, otherKeyspace} {
		quota.registerSpan(span)
	}
	require.Same(t, first.scanDensity, second.scanDensity)
	require.NotSame(t, first.scanDensity, otherKeyspace.scanDensity)
	quota.observeScan(first, 100, true)
	quota.observeScan(other, 0, true)
	require.Equal(t, float64(100), second.scanDensity.density.bytesPerSecond)
	require.Equal(t, float64(90), other.scanDensity.density.bytesPerSecond)
	require.False(t, otherKeyspace.scanDensity.density.observed)

	currentTs := setTestQuotaSpanLag(otherKeyspace, 24*time.Hour)
	region := newTestQuotaRegion(otherKeyspace)
	quota.scanMu.Lock()
	estimate := quota.estimateScanSizeLocked(region, currentTs)
	quota.scanMu.Unlock()
	require.Equal(t, uint64(2*90*24*3600), estimate)
	quota.unregisterSpan(first)
	require.Len(t, quota.tableDensity, 3)
	quota.unregisterSpan(second)
	quota.unregisterSpan(second)
	require.Len(t, quota.tableDensity, 2)
	quota.unregisterSpan(other)
	quota.unregisterSpan(otherKeyspace)
	require.Empty(t, quota.tableDensity)
	require.True(t, quota.scanDensity.observed)
}

func TestScanObservationLifecycle(t *testing.T) {
	for _, successful := range []bool{false, true} {
		t.Run(map[bool]string{false: "retry", true: "initialized"}[successful], func(t *testing.T) {
			controller := newTestRegionAdmissionController(10, 1)
			controller.pdClock.(*pdutil.Clock4Test).SetTS(oracle.GoTimeToTS(time.Now()))
			quota := controller.memoryQuota
			ds := newMockRegionEventSinkStream()
			worker := &regionRequestWorker{
				admission:      controller,
				upstream:       &upstreamHandle{},
				tracker:        newRegionTracker(),
				failureHandler: newRegionFailureHandler(nil, nil, nil, nil),
				eventSink:      &regionEventSink{ctx: t.Context(), ds: ds, memoryQuota: quota},
			}
			region := prepareRegionForSendTest(createTestRegionInfo(1, 1))
			region.lockedRangeState.ResolvedTs.Store(oracle.GoTimeToTS(time.Now().Add(-24 * time.Hour)))
			quota.registerSpan(region.subscribedSpan)
			request := admitRegionRequest(t, controller, region)
			require.NoError(t, worker.sendRegionRequest(&ConnAndClient{Client: &mockEventFeedV2Client{}}, request))
			state := worker.tracker.Get(1, 1)
			row := &cdcpb.Event_Row{Type: cdcpb.Event_PREWRITE, Key: []byte("key"), Value: []byte("value"), OldValue: []byte("old")}
			entries := &cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{
				row,
				{Type: cdcpb.Event_INITIALIZED},
				{Type: cdcpb.Event_COMMITTED, Value: make([]byte, 1024)},
			}}}
			worker.dispatchRegionChangeEvents([]*cdcpb.Event{{RegionId: 1, RequestId: 1, Event: entries}})
			pushed := <-ds.eventCh
			require.Equal(t, uint64(regionRowSize(row)), request.bytes)
			require.False(t, quota.scanDensity.observed)
			if successful {
				state.setInitialized()
			} else {
				state.abortScanIfNeeded()
			}
			require.Equal(t, successful, quota.scanDensity.observed)
			rate := float64(regionRowSize(row)) / request.lag.Seconds()
			require.Equal(t, rate, quota.scanDensity.bytesPerSecond)
			require.False(t, request.finish())
			require.False(t, request.abort())
			quota.ReleaseEvent(pushed.memoryBytes)
			require.Zero(t, getMemoryQuotaTestState(quota).scanUsed)
			require.Zero(t, controller.stats().inflight)
		})
	}
}

func TestScanObservationBeforeEventBackpressure(t *testing.T) {
	controller := newTestRegionAdmissionController(10, 1)
	quota := controller.memoryQuota
	ds := newMockRegionEventSinkStream()
	worker := &regionRequestWorker{
		tracker: newRegionTracker(),
		eventSink: &regionEventSink{
			ctx: context.Background(), ds: ds, memoryQuota: quota,
		},
	}
	region := prepareRegionForSendTest(createTestRegionInfo(1, 1))
	region.lockedRangeState.ResolvedTs.Store(oracle.GoTimeToTS(time.Now().Add(-time.Hour)))
	request := admitRegionRequest(t, controller, region)
	request.startObservation(oracle.GoTimeToTS(time.Now()))
	state := newRegionFeedState(region, 1, worker, request, nil)
	require.True(t, worker.tracker.Add(1, 1, state))
	quota.observeScan(region.subscribedSpan, 0, true)
	require.True(t, quota.AcquireEvent(t.Context(), region.subscribedSpan, quota.hardLimit))
	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.dispatchRegionChangeEvents([]*cdcpb.Event{{
			RegionId: 1, RequestId: 1,
			Event: &cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{
				{Type: cdcpb.Event_PREWRITE, Value: make([]byte, 1024)},
			}}},
		}})
	}()
	t.Cleanup(func() {
		quota.ReleaseEvent(quota.hardLimit)
		<-done
		quota.ReleaseEvent((<-ds.eventCh).memoryBytes)
	})
	require.Eventually(t, func() bool {
		quota.scanMu.Lock()
		defer quota.scanMu.Unlock()
		return quota.scanDensity.bytesPerSecond > 0 && quota.eventNotifier.waiters.Load() > 0
	}, time.Second, time.Millisecond)

	// Cleanup can race with a receiver holding the request pointer.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); state.abortScanIfNeeded() }()
	go func() { defer wg.Done(); request.observeEntries(&cdcpb.Event_Entries_{}) }()
	wg.Wait()
	require.Zero(t, getMemoryQuotaTestState(quota).scanUsed)
}
