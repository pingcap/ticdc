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

	quota.observeScan(span, 0)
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

	// After an empty scan, an 80 MiB sample raises the 24-hour estimate to
	// 8 MiB. The same density produces larger reservations for older checkpoints.
	hotRate := float64(80*mib) / (24 * time.Hour).Seconds()
	quota.observeScan(span, hotRate)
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

	// A second hot sample raises the estimate to 15.2 MiB per 24 hours.
	// Doubling it now exceeds the lag-based cap.
	quota.observeScan(span, hotRate)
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
	rate := span.scanDensity.Load().density.bytesPerSecond()
	quota.observeScan(span, 0)
	require.InDelta(t, rate*0.9, span.scanDensity.Load().density.bytesPerSecond(), 1e-9)

	// Actual event pressure still blocks cold scans.
	quota.observeScan(span, 0)
	require.True(t, quota.AcquireEvent(t.Context(), span, quota.pauseLowPriorityLimit))
	_, _, admitted = quota.AcquireScan(region, currentTs)
	require.False(t, admitted)
	quota.ReleaseEvent(quota.pauseLowPriorityLimit)
}

func TestScanDensitySmoothsHotRegion(t *testing.T) {
	quota := newMemoryQuotaController(1024*1024*1024, 8*1024*1024)
	span := newTestQuotaSpan(1)
	quota.registerSpan(span)
	table := &span.scanDensity.Load().density
	const mibPerHour = 1024 * 1024 / 3600.0
	quota.observeScan(span, 0)
	for _, tc := range []struct{ sample, expected float64 }{
		{100, 10},
		{0, 9},
		{100, 18.1},
	} {
		quota.observeScan(span, tc.sample*mibPerHour)
		require.InDelta(t, tc.expected, table.bytesPerSecond()/mibPerHour, 1e-9)
		require.InDelta(t, tc.expected, quota.scanDensity.bytesPerSecond()/mibPerHour, 1e-9)
	}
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
	require.Same(t, first.scanDensity.Load(), second.scanDensity.Load())
	require.NotSame(t, first.scanDensity.Load(), otherKeyspace.scanDensity.Load())
	quota.observeScan(first, 100)
	quota.observeScan(other, 0)
	require.Equal(t, float64(100), second.scanDensity.Load().density.bytesPerSecond())
	require.Equal(t, float64(90), other.scanDensity.Load().density.bytesPerSecond())
	require.False(t, otherKeyspace.scanDensity.Load().density.observed.Load())

	currentTs := setTestQuotaSpanLag(otherKeyspace, 24*time.Hour)
	region := newTestQuotaRegion(otherKeyspace)
	quota.scanMu.Lock()
	estimate := quota.estimateScanSizeLocked(region, currentTs)
	quota.scanMu.Unlock()
	require.Equal(t, uint64(2*90*24*3600), estimate)
	// A new table's first hot sample also uses the global estimate of 90.
	quota.observeScan(otherKeyspace, 190)
	require.Equal(t, float64(100), otherKeyspace.scanDensity.Load().density.bytesPerSecond())
	require.Equal(t, float64(100), quota.scanDensity.bytesPerSecond())
	quota.unregisterSpan(first)
	require.Len(t, quota.tableDensity, 3)
	quota.unregisterSpan(second)
	quota.unregisterSpan(second)
	require.Len(t, quota.tableDensity, 2)
	quota.unregisterSpan(other)
	quota.unregisterSpan(otherKeyspace)
	require.Empty(t, quota.tableDensity)
	require.True(t, quota.scanDensity.observed.Load())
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
			// Receiving INITIALIZED alone must not update either estimate.
			table := &region.subscribedSpan.scanDensity.Load().density
			for _, density := range []*scanWriteDensity{table, &quota.scanDensity} {
				require.False(t, density.observed.Load())
				require.Zero(t, density.bytesPerSecond())
			}
			var expected float64
			if successful {
				state.setInitialized()
				expected = float64(regionRowSize(row)) / request.lag.Seconds()
			} else {
				state.abortScanIfNeeded()
			}
			for _, density := range []*scanWriteDensity{table, &quota.scanDensity} {
				require.Equal(t, successful, density.observed.Load())
				require.Equal(t, expected, density.bytesPerSecond())
			}
			require.False(t, request.finish())
			require.False(t, request.abort())
			quota.ReleaseEvent(pushed.memoryBytes)
			require.Zero(t, getMemoryQuotaTestState(quota).scanUsed)
			require.Zero(t, controller.stats().inflight)
		})
	}
}

func TestScanDensityIgnoresFailedRetries(t *testing.T) {
	controller := newTestRegionAdmissionController(10, 1)
	quota := controller.memoryQuota
	region := prepareRegionForSendTest(createTestRegionInfo(1, 1))
	now := time.Now()
	currentTs := oracle.GoTimeToTS(now)
	region.lockedRangeState.ResolvedTs.Store(oracle.GoTimeToTS(now.Add(-time.Hour)))
	span := region.subscribedSpan
	quota.registerSpan(span)
	quota.observeScan(span, 100)
	table := &span.scanDensity.Load().density
	hot := &cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{
		{Type: cdcpb.Event_PREWRITE, Value: make([]byte, 1024*1024)},
	}}}
	for range 3 {
		request := admitRegionRequest(t, controller, region)
		request.startObservation(currentTs)
		request.observeEntries(hot)
		request.observeEntries(hot)
		require.True(t, request.abort())
		require.Equal(t, float64(100), table.bytesPerSecond())
		require.Equal(t, float64(100), quota.scanDensity.bytesPerSecond())
	}

	// Only the final empty scan counts. One successful sample lowers 100 to 90.
	request := admitRegionRequest(t, controller, region)
	request.startObservation(currentTs)
	request.observeEntries(&cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{
		{Type: cdcpb.Event_INITIALIZED},
	}}})
	require.True(t, request.finish())
	require.False(t, request.finish())
	require.Equal(t, float64(90), table.bytesPerSecond())
	require.Equal(t, float64(90), quota.scanDensity.bytesPerSecond())
}

func TestScanDensityUnchangedDuringEventBackpressure(t *testing.T) {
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
	quota.registerSpan(region.subscribedSpan)
	request := admitRegionRequest(t, controller, region)
	request.startObservation(oracle.GoTimeToTS(time.Now()))
	state := newRegionFeedState(region, 1, worker, request, nil)
	require.True(t, worker.tracker.Add(1, 1, state))
	quota.observeScan(region.subscribedSpan, 0)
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
		return quota.eventNotifier.waiters.Load() > 0
	}, time.Second, time.Millisecond)

	table := &region.subscribedSpan.scanDensity.Load().density
	require.Zero(t, table.bytesPerSecond())
	require.Zero(t, quota.scanDensity.bytesPerSecond())

	// Cleanup can race with a receiver holding the request pointer.
	var wg sync.WaitGroup
	wg.Go(func() { state.abortScanIfNeeded() })
	wg.Go(func() {
		request.observeEntries(&cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{
			{Type: cdcpb.Event_PREWRITE, Value: []byte("late row")},
		}}})
	})
	wg.Go(func() { quota.unregisterSpan(region.subscribedSpan) })
	wg.Wait()
	require.Zero(t, table.bytesPerSecond())
	require.Zero(t, quota.scanDensity.bytesPerSecond())
	require.Zero(t, getMemoryQuotaTestState(quota).scanUsed)
}

func TestScanObservationWithoutAdmissionLock(t *testing.T) {
	controller := newTestRegionAdmissionController(10, 1)
	quota := controller.memoryQuota
	region := prepareRegionForSendTest(createTestRegionInfo(1, 1))
	region.lockedRangeState.ResolvedTs.Store(oracle.GoTimeToTS(time.Now().Add(-time.Hour)))
	quota.registerSpan(region.subscribedSpan)
	request := admitRegionRequest(t, controller, region)
	request.startObservation(oracle.GoTimeToTS(time.Now()))
	t.Cleanup(func() { request.abort() })
	row := &cdcpb.Event_Row{Type: cdcpb.Event_PREWRITE, Value: []byte("value")}

	// Reception and successful observation must finish even while admission
	// owns scanMu. The timeout detects accidental reintroduction of this lock.
	quota.scanMu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		request.observeEntries(&cdcpb.Event_Entries_{Entries: &cdcpb.Event_Entries{Entries: []*cdcpb.Event_Row{
			row,
			{Type: cdcpb.Event_INITIALIZED},
			{Type: cdcpb.Event_COMMITTED, Value: make([]byte, 1024)},
		}}})
		request.completeObservation(true)
	}()
	completed := false
	select {
	case <-done:
		completed = true
	case <-time.After(5 * time.Second):
	}
	quota.scanMu.Unlock()
	<-done
	require.True(t, completed, "density observations waited for the admission lock")
	require.Equal(t, uint64(regionRowSize(row)), request.bytes)
	require.True(t, quota.scanDensity.observed.Load())
	require.Positive(t, quota.scanDensity.bytesPerSecond())
}

func TestScanDensityConcurrentObservations(t *testing.T) {
	const (
		workers = 8
		samples = 1000
		mib     = uint64(1024 * 1024)
	)
	quota := newMemoryQuotaController(1024*mib, 8*mib)
	first := newTestQuotaSpan(1)
	second := newTestQuotaSpan(2)
	first.span.TableID = 1
	second.span.TableID = 1
	quota.registerSpan(first)
	quota.registerSpan(second)
	require.Same(t, first.scanDensity.Load(), second.scanDensity.Load())
	currentTs := setTestQuotaSpanLag(second, 24*time.Hour)
	region := newTestQuotaRegion(second)
	original, _, ok := quota.AcquireScan(region, currentTs)
	require.True(t, ok)
	quota.ReleaseScan(original)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			<-start
			span := first
			if worker%2 == 0 {
				span = second
			}
			for sample := range samples {
				quota.observeScan(span, float64(sample+worker))
			}
		})
	}
	close(start)
	// Detaching a span may race with a scan completing for that table.
	quota.unregisterSpan(first)
	for range samples {
		bytes, _, admitted := quota.AcquireScan(region, currentTs)
		require.True(t, admitted)
		require.GreaterOrEqual(t, bytes, 4*mib)
		require.LessOrEqual(t, bytes, original)
		quota.ReleaseScan(bytes)
	}
	wg.Wait()
	require.True(t, quota.scanDensity.observed.Load())
	require.GreaterOrEqual(t, quota.scanDensity.bytesPerSecond(), float64(0))
	require.LessOrEqual(t, quota.scanDensity.bytesPerSecond(), float64(samples+workers))
	require.True(t, second.scanDensity.Load().density.observed.Load())
	quota.unregisterSpan(second)
	require.Empty(t, quota.tableDensity)
}

func BenchmarkScanDensityObservation(b *testing.B) {
	for _, parallel := range []bool{false, true} {
		name := "serial"
		if parallel {
			name = "parallel"
		}
		b.Run(name, func(b *testing.B) {
			quota := newMemoryQuotaController(1024*1024*1024, 8*1024*1024)
			span := newTestQuotaSpan(1)
			quota.registerSpan(span)
			quota.observeScan(span, 0)
			b.ReportAllocs()
			b.ResetTimer()
			if parallel {
				b.RunParallel(func(pb *testing.PB) {
					sample := 0
					for pb.Next() {
						sample++
						quota.observeScan(span, float64(sample))
					}
				})
			} else {
				for sample := range b.N {
					quota.observeScan(span, float64(sample))
				}
			}
		})
	}
}
