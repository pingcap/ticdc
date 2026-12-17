// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/downstreamadapter/sink/mock"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/integrity"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/snapshot/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

func TestSnapshotBatchAcksBudgetAndFence(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	job := helper.DDL2Job("create table test.snap_batch (id int primary key, v varchar(50))")
	table := helper.GetTableInfo(job)
	raw := helper.DML2RawKv(table.TableName.TableID, table.GetUpdateTS(),
		"insert into test.snap_batch values(1,'first')", "insert into test.snap_batch values(2,'second')", "insert into test.snap_batch values(3,'third')")
	objects := store.Local{Root: t.TempDir()}
	schema, err := table.Marshal()
	require.NoError(t, err)
	schemaRef, err := objects.Put("schema.json", bootstrap.SchemaBundle{SnapshotTS: 42, Tables: []bootstrap.Schema{{TableID: table.TableName.TableID, Data: schema}}})
	require.NoError(t, err)
	spec := protocol.Spec{JobID: "j", SnapshotID: "s", SnapshotTS: 42, SchemaRef: schemaRef}
	plan := protocol.ObjectRef{Digest: "p"}
	span := protocol.Span{RangeID: "r", TableID: table.TableName.TableID, Start: raw[0].Key, End: append(bytes.Clone(raw[2].Key), 0)}
	header := protocol.Header{Version: 1, Compression: "none", JobID: "j", SnapshotID: "s", SnapshotTS: 42, PlanDigest: "p", RangeID: "r", AttemptID: "a", TableID: span.TableID}
	var file, block bytes.Buffer
	u32 := func(b *bytes.Buffer, n int) { require.NoError(t, binary.Write(b, binary.LittleEndian, uint32(n))) }
	metadata := func(v any) []byte { b, err := json.Marshal(v); require.NoError(t, err); return b }
	file.WriteString("SNAPKV01")
	h := metadata(header)
	u32(&file, len(h))
	file.Write(h)
	var size uint64
	for _, kv := range raw {
		u32(&block, len(kv.Key))
		u32(&block, len(kv.Value))
		block.Write(kv.Key)
		block.Write(kv.Value)
		size += uint64(len(kv.Key) + len(kv.Value))
	}
	u32(&file, block.Len())
	u32(&file, len(raw))
	file.Write(block.Bytes())
	footer := metadata(protocol.Footer{Blocks: 1, KVCount: 3, LogicalBytes: size, First: raw[0].Key, Last: raw[2].Key})
	u32(&file, 0)
	u32(&file, len(footer))
	file.Write(footer)
	file.WriteString("SNAPEND1")
	path := filepath.Join(objects.Root, "chunk")
	require.NoError(t, os.WriteFile(path, file.Bytes(), 0o600))
	object, err := protocol.Ref(path)
	require.NoError(t, err)
	ex := protocol.Export{Range: span, AttemptID: "a", KVCount: 3, Chunks: []protocol.Chunk{{ObjectRef: object, KVCount: 3, LogicalBytes: size, First: raw[0].Key, Last: raw[2].Key}}}
	sk := mock.NewMockSink(gomock.NewController(t))
	submitted := make(chan *commonEvent.DMLEvent, 4)
	sk.EXPECT().AddDMLEvent(gomock.Any()).Do(func(ev *commonEvent.DMLEvent) { submitted <- ev }).AnyTimes()
	metricFeed := fmt.Sprintf("snapshot-ack-%d", time.Now().UnixNano())
	statistics := metrics.NewSnapshotStatistics("test", metricFeed)
	manager := &Writer{statistics: statistics, epoch: 7, ctx: context.Background(), cancel: func() {}, idle: make(chan *applyWorker, 1), sinkStopped: make(chan struct{})}
	worker := &applyWorker{output: storageOutput{sk}, limit: 128 << 20, budget: semaphore.NewWeighted(128 << 20), mounter: commonEvent.NewMounter(time.UTC, &integrity.Config{})}
	manager.idle <- worker
	run := func(ctx context.Context) <-chan error {
		done := make(chan error, 1)
		go func() {
			n, err := manager.ApplySnapshot(ctx, common.ChangeFeedID{}, 7, spec, plan, ex)
			if err == nil && n != 3 {
				done <- protocol.Invalid("unexpected count")
				return
			}
			done <- err
		}()
		return done
	}
	done := run(context.Background())
	var ev *commonEvent.DMLEvent
	select {
	case ev = <-submitted:
	case <-time.After(10 * time.Second):
		t.Fatal("no batch")
	}
	require.EqualValues(t, 3, ev.Length)
	require.Equal(t, spec.SnapshotTS-1, ev.TableInfoVersion)
	require.Equal(t, spec.SnapshotTS, ev.CommitTs)
	require.Equal(t, 3, ev.Rows.NumRows())
	require.Equal(t, "first", ev.Rows.GetRow(0).GetString(1))
	require.Equal(t, "third", ev.Rows.GetRow(2).GetString(1))
	require.Equal(t, raw[0].Key, ev.RowKeys[0])
	require.Equal(t, raw[2].Key, ev.RowKeys[2])
	select {
	case <-done:
		t.Fatal("range completed before ACK")
	default:
	}
	// Metrics must count downstream confirmation, never enqueue.
	require.Equal(t, float64(0), snapshotMetricValue(t, "rows_total", metricFeed, "apply"))
	ev.PostFlush()
	ev.PostFlush() // duplicate callback must not release budget twice
	require.NoError(t, <-done)
	require.Equal(t, float64(3), snapshotMetricValue(t, "rows_total", metricFeed, "apply"))
	require.Equal(t, float64(size), snapshotMetricValue(t, "bytes_total", metricFeed, "apply"))
	runtime, err := manager.getSnapshotRuntime(spec)
	require.NoError(t, err)
	require.True(t, worker.budget.TryAcquire(worker.limit))
	worker.budget.Release(worker.limit)
	require.NoError(t, os.Remove(schemaRef.URI))
	cached, err := manager.getSnapshotRuntime(spec)
	require.NoError(t, err)
	require.Same(t, runtime, cached)
	changed := spec
	changed.SnapshotID = "other"
	_, err = manager.getSnapshotRuntime(changed)
	require.ErrorContains(t, err, "identity changed")

	// Backpressure can be canceled before submission, without leaking a waiter.
	require.NoError(t, worker.budget.Acquire(context.Background(), worker.limit))
	ctx, cancel := context.WithCancel(context.Background())
	done = run(ctx)
	cancel()
	require.Error(t, <-done)
	worker.budget.Release(worker.limit)
	select {
	case <-submitted:
		t.Fatal("submitted without budget")
	default:
	}

	// A quota smaller than a normal batch must still make progress. The
	// partially built batch is charged and submitted before it waits on itself.
	originalLimit, originalBudget := worker.limit, worker.budget
	worker.limit = 0
	for _, kv := range raw {
		worker.limit = max(worker.limit, int64(len(kv.Key)+len(kv.Value))+snapshotRowOverhead)
	}
	worker.limit += ev.Rows.MemoryUsage()
	worker.budget = semaphore.NewWeighted(worker.limit)
	done = run(context.Background())
	for range 3 {
		select {
		case ev = <-submitted:
			require.EqualValues(t, 1, ev.Length)
			require.False(t, worker.budget.TryAcquire(worker.limit))
			ev.PostFlush()
		case <-time.After(5 * time.Second):
			t.Fatal("partial batch deadlocked on its own quota")
		}
	}
	require.NoError(t, <-done)
	require.True(t, worker.budget.TryAcquire(worker.limit))
	worker.budget.Release(worker.limit)
	worker.limit, worker.budget = originalLimit, originalBudget

	done = run(context.Background())
	ev = <-submitted
	manager.writePathClosed.Store(true)
	ev.PostFlush()
	require.ErrorContains(t, <-done, "fenced")
	manager.writePathClosed.Store(false)
	done = run(context.Background())
	ev = <-submitted
	close(manager.sinkStopped)
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("sink failure stranded range ACK waiter")
	}
	// Sink failure releases the quota without an ACK. A late callback is safe.
	require.True(t, worker.budget.TryAcquire(worker.limit))
	worker.budget.Release(worker.limit)
	ev.PostFlush()
	require.True(t, worker.budget.TryAcquire(worker.limit))
	worker.budget.Release(worker.limit)
}

func TestSnapshotAcksCancellation(t *testing.T) {
	acks := newSnapshotAcks()
	released := 0
	first := acks.add(func() { released++ })
	second := acks.add(func() { released++ })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.Error(t, acks.wait(ctx))
	first()
	first()
	second()
	require.NoError(t, acks.wait(context.Background()))
	require.Equal(t, 2, released)
}

func TestWriterOwnsSinkLifetimeAndClosesOnce(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			sk := mock.NewMockSink(gomock.NewController(t))
			started := make(chan struct{})
			failure := protocol.Invalid("sink failed")
			sk.EXPECT().Run(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
				close(started)
				if fail {
					return failure
				}
				<-ctx.Done()
				return ctx.Err()
			})
			sk.EXPECT().Close().Times(1)
			w := NewWriter(context.Background(), sk, nil, 7)
			<-started
			if fail {
				<-w.sinkStopped
				require.ErrorIs(t, w.sinkErr, failure)
			} else {
				require.NoError(t, w.DrainSnapshot(context.Background(), common.ChangeFeedID{}, 7))
			}
			w.Close()
			w.Close()
			if !fail {
				require.NoError(t, w.sinkErr)
			}
		})
	}
}

func snapshotMetricValue(t *testing.T, name, changefeed, stage string) float64 {
	t.Helper()
	registry := prometheus.NewRegistry()
	metrics.RegisterMetrics(registry)
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "ticdc_snapshot_"+name {
			continue
		}
		for _, metric := range family.Metric {
			matchFeed, matchStage := false, false
			for _, label := range metric.Label {
				if label.GetName() == "changefeed" && label.GetValue() == changefeed {
					matchFeed = true
				}
				if label.GetName() == "stage" && label.GetValue() == stage {
					matchStage = true
				}
			}
			if matchFeed && matchStage {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestWriterWorkerBudgetsAreIndependentAndOutputsJoined(t *testing.T) {
	ctrl := gomock.NewController(t)
	first, second := NewMocksnapshotOutput(ctrl), NewMocksnapshotOutput(ctrl)
	runStarted := make(chan struct{}, 2)
	failure := protocol.Invalid("worker producer failed")
	fail := make(chan struct{})
	first.EXPECT().Run(gomock.Any()).DoAndReturn(func(ctx context.Context) error {
		runStarted <- struct{}{}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-fail:
			return failure
		}
	})
	second.EXPECT().Run(gomock.Any()).DoAndReturn(func(ctx context.Context) error { runStarted <- struct{}{}; <-ctx.Done(); return ctx.Err() })
	first.EXPECT().Close().Times(1)
	second.EXPECT().Close().Times(1)
	w := newWriter(t.Context(), []snapshotOutput{first, second}, &protocol.Config{ApplyWorkers: 2}, 7, nil)
	<-runStarted
	<-runStarted
	a, b := <-w.idle, <-w.idle
	require.NotSame(t, a.output, b.output)
	require.EqualValues(t, 128<<20, a.limit)
	require.NoError(t, a.budget.Acquire(t.Context(), a.limit))
	require.True(t, b.budget.TryAcquire(b.limit), "one saturated worker must not block another")
	b.budget.Release(b.limit)
	a.budget.Release(a.limit)
	w.idle <- a
	w.idle <- b
	require.Same(t, a, (<-w.idle))
	close(fail)
	select {
	case <-w.sinkStopped:
	case <-time.After(5 * time.Second):
		t.Fatal("failed output did not cancel and join its sibling")
	}
	require.ErrorIs(t, w.sinkErr, failure)
	w.Close()
	w.Close()
}
