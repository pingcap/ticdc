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

package resource

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNodeStatsLifecycleAndSampling(t *testing.T) {
	stats, other := NewNodeStats(), NewNodeStats()
	counter := stats.NewCounter(Sink)
	first, second := counter.Recorder(), counter.Recorder()
	now := time.Now()
	baseline := stats.Snapshot(now)
	require.Zero(t, baseline.FlushedEventBytes)
	require.Zero(t, baseline.SampleSeq, "the first snapshot establishes a window baseline")
	first.Add(100)
	second.Add(200)
	require.Zero(t, stats.Snapshot(now.Add(SampleInterval-time.Nanosecond)).FlushedEventBytes)
	load := stats.Snapshot(now.Add(SampleInterval))
	require.Equal(t, uint64(300), load.FlushedEventBytes)
	require.Equal(t, uint64(1), load.SampleSeq)
	rates, valid := Rates(load)
	require.True(t, valid)
	require.Equal(t, float64(300), rates[Sink])
	load.FlushedEventBytes, load.Resources[0].TotalBytes = 999, 999
	load.SampleSeq, load.BytesPerSecond, load.Resources[0].BytesPerSecond = 999, 999, 999
	cached := stats.Snapshot(now.Add(SampleInterval))
	require.Equal(t, uint64(300), cached.FlushedEventBytes)
	require.Equal(t, uint64(1), cached.SampleSeq)
	require.Equal(t, float64(300), cached.BytesPerSecond)
	require.Equal(t, float64(300), cached.Resources[0].BytesPerSecond)
	require.Zero(t, other.Snapshot(now).FlushedEventBytes, "captures must be isolated")

	first.Add(50)
	counter.Close()
	counter.Close()
	require.Empty(t, stats.counters)
	require.Nil(t, counter.Recorder())
	require.Equal(t, uint64(300), stats.Snapshot(now.Add(SampleInterval)).FlushedEventBytes,
		"retirement must not force extra sampling")
	retired := stats.Snapshot(now.Add(2 * SampleInterval))
	require.Equal(t, uint64(350), retired.FlushedEventBytes)
	require.Equal(t, float64(50), retired.Resources[0].BytesPerSecond, "retirement must preserve the last window's bytes")
	replacement := stats.NewCounter(Sink)
	replacement.Recorder().Add(25)
	replaced := stats.Snapshot(now.Add(3 * SampleInterval))
	require.Equal(t, uint64(375), replaced.FlushedEventBytes)
	require.Equal(t, float64(25), replaced.Resources[0].BytesPerSecond)
	replacement.Recorder().Add(50)
	longer := stats.Snapshot(now.Add(5 * SampleInterval))
	require.Equal(t, uint64(425), longer.FlushedEventBytes)
	require.Equal(t, float64(25), longer.Resources[0].BytesPerSecond, "use the actual two-second local window")
	idle := stats.Snapshot(now.Add(6 * SampleInterval))
	require.Zero(t, idle.Resources[0].BytesPerSecond, "an idle window reports zero, not the previous window")

	replacement.Recorder().Add(100)
	stale := stats.Snapshot(now.Add(12 * SampleInterval))
	require.Equal(t, uint64(525), stale.FlushedEventBytes)
	require.Zero(t, stale.SampleSeq, "an overlong window restarts the baseline")
	require.Zero(t, stale.BytesPerSecond)
	replacement.Recorder().Add(10)
	recovered := stats.Snapshot(now.Add(13 * SampleInterval))
	require.Greater(t, recovered.SampleSeq, idle.SampleSeq)
	require.Equal(t, float64(10), recovered.BytesPerSecond)
}

func TestNodeStatsNewDimensionRestartsWindow(t *testing.T) {
	stats := NewNodeStats()
	sink := stats.NewCounter(Sink).Recorder()
	now := time.Now()
	stats.Snapshot(now)
	sink.Add(10)
	previous := stats.Snapshot(now.Add(SampleInterval))

	extra := stats.NewCounter(Type(100)).Recorder()
	extra.Add(50)
	sink.Add(5)
	baseline := stats.Snapshot(now.Add(SampleInterval + time.Millisecond))
	require.Zero(t, baseline.SampleSeq)
	for _, usage := range baseline.Resources {
		require.Zero(t, usage.BytesPerSecond)
	}

	sink.Add(7)
	extra.Add(11)
	load := stats.Snapshot(now.Add(2*SampleInterval + time.Millisecond))
	rates, valid := Rates(load)
	require.True(t, valid)
	require.Equal(t, float64(7), rates[Sink])
	require.Equal(t, float64(11), rates[Type(100)])
	require.Equal(t, previous.SampleSeq+1, load.SampleSeq)
}

func TestNodeStatsIntegerPrecision(t *testing.T) {
	stats := NewNodeStats()
	recorder := stats.NewCounter(Sink).Recorder()
	now := time.Now()
	recorder.Add(1 << 54)
	require.Equal(t, uint64(1<<54), stats.Snapshot(now).FlushedEventBytes)
	recorder.Add(1)
	load := stats.Snapshot(now.Add(SampleInterval))
	require.Equal(t, uint64(1<<54)+1, load.FlushedEventBytes)
	require.Equal(t, float64(1), load.Resources[0].BytesPerSecond)
}

func TestNodeStatsConcurrentCollection(t *testing.T) {
	stats := NewNodeStats()
	counter := stats.NewCounter(Sink)
	now := time.Now()
	stats.Snapshot(now)
	const writers, iterations = 32, 2000
	var wg sync.WaitGroup
	for range writers {
		recorder := counter.Recorder()
		wg.Go(func() {
			for range iterations {
				recorder.Add(7)
			}
		})
	}
	var reported float64
	for i := 1; i <= 100; i++ {
		load := stats.Snapshot(now.Add(time.Duration(i) * SampleInterval))
		reported += load.Resources[0].BytesPerSecond
	}
	wg.Wait()
	counter.Close()
	load := stats.Snapshot(now.Add(101 * SampleInterval))
	reported += load.Resources[0].BytesPerSecond
	require.Equal(t, uint64(writers*iterations*7), load.FlushedEventBytes)
	require.Equal(t, float64(writers*iterations*7), reported, "one-second window rates must account for every concurrent write once")
}

func BenchmarkResourceRecord(b *testing.B) {
	b.Run("sharedAtomic", func(b *testing.B) {
		var counter atomic.Uint64
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				counter.Add(100)
			}
		})
	})
	b.Run("componentShards", func(b *testing.B) {
		counter := NewNodeStats().NewCounter(Sink)
		b.RunParallel(func(pb *testing.PB) {
			recorder := counter.Recorder()
			for pb.Next() {
				recorder.Add(100)
			}
		})
	})
}

func BenchmarkNodeStatsSnapshot(b *testing.B) {
	stats := NewNodeStats()
	for range 1000 {
		stats.NewCounter(Sink).Recorder().Add(100)
	}
	now := time.Now()
	stats.Snapshot(now)
	b.Run("cached", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			stats.Snapshot(now)
		}
	})
	b.Run("collect1000Components", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			now = now.Add(SampleInterval)
			stats.Snapshot(now)
		}
	})
}
