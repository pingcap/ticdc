// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
)

func TestPublishedExportRecoveredAndCursorFinalTail(t *testing.T) {
	s := New(t.TempDir(), "must-not-run")
	s.Workers = 4
	spec := protocol.Spec{ProtocolVersion: 1, JobID: "job", SnapshotID: "s", SnapshotTS: 42, SelectedSpans: []protocol.Span{{TableID: 1, Start: []byte("a"), End: []byte("z")}}}
	plan := protocol.Plan{ProtocolVersion: 1, JobID: "job", SnapshotID: "s", SnapshotTS: 42, Ranges: []protocol.Span{{RangeID: "r0", TableID: 1, Start: []byte("a"), End: []byte("m")}, {RangeID: "r1", TableID: 1, Start: []byte("m"), End: []byte("z")}}}
	ref, e := s.Objects.Put("plan", plan)
	require.NoError(t, e)
	specRef, e := s.Objects.Put("spec", spec)
	require.NoError(t, e)
	_, e = s.Objects.Put(key("job"), Job{Spec: spec, SpecRef: specRef, Phase: "MATERIALIZING", PlanRef: ref})
	require.NoError(t, e)
	for _, r := range plan.Ranges {
		_, e = s.Objects.Put("br/job/range-exports/"+r.RangeID+".json", protocol.Export{ProtocolVersion: 1, JobID: "job", SnapshotID: "s", SnapshotTS: 42, PlanDigest: ref.Digest, Range: r, AttemptID: "a"})
		require.NoError(t, e)
	}
	_, err := s.Ensure(specRef)
	require.NoError(t, err)
	var recovered Job
	require.Eventually(t, func() bool {
		var err error
		recovered, err = s.Status("job")
		return err == nil && recovered.Phase == "SOURCE_COMPLETE"
	}, 3*time.Second, 10*time.Millisecond)
	page, err := s.List("job", "", 1)
	require.NoError(t, err)
	require.Len(t, page.Exports, 1)
	require.False(t, page.Complete)
	first := page.Cursor
	page, err = s.List("job", first, 1)
	require.NoError(t, err)
	require.True(t, page.Complete)
	require.Len(t, page.Exports, 1)
	page, err = s.List("job", first, 1)
	require.NoError(t, err)
	require.True(t, page.Complete)
	job, err := s.Ensure(specRef)
	require.NoError(t, err)
	require.Equal(t, "SOURCE_COMPLETE", job.Phase)
	spec.BackupDigest = "different"
	other, e := s.Objects.Put("other-spec", spec)
	require.NoError(t, e)
	_, err = s.Ensure(other)
	require.Error(t, err)
}

func TestEnsureAcceptsThousandTableSnapshot(t *testing.T) {
	s := New(t.TempDir(), "must-not-run")
	defer s.Close()
	spec := protocol.Spec{ProtocolVersion: 1, JobID: "large", SnapshotID: "s", SnapshotTS: 42}
	// 1,000 logical tables with partitions can select more physical spans.
	for i := range 1800 {
		spec.SelectedSpans = append(spec.SelectedSpans, protocol.Span{TableID: int64(i + 1), Start: []byte("a"), End: []byte("z")})
	}
	ref, err := s.Objects.Put("spec", spec)
	require.NoError(t, err)
	_, err = s.Objects.Put(key(spec.JobID), Job{Spec: spec, SpecRef: ref, Phase: "SOURCE_COMPLETE"})
	require.NoError(t, err)
	job, err := s.Ensure(ref)
	require.NoError(t, err)
	require.Equal(t, "SOURCE_COMPLETE", job.Phase)
	require.Equal(t, spec, job.Spec)
	spec.SnapshotTS = 0
	ref, err = s.Objects.Put("invalid-spec", spec)
	require.NoError(t, err)
	_, err = s.Ensure(ref)
	require.ErrorContains(t, err, "invalid snapshot export spec")
}

func TestEmbeddedCloseStopsExportWithoutFailingJob(t *testing.T) {
	root := t.TempDir()
	marker := filepath.Join(root, "started")
	t.Setenv("SNAPSHOT_TEST_MARKER", marker)
	binary := filepath.Join(root, "cse-ctl")
	require.NoError(t, os.WriteFile(binary, []byte("#!/bin/sh\nprintf started > \"$SNAPSHOT_TEST_MARKER\"\nexec sleep 30\n"), 0o700))
	s := New(root, binary)
	spec := protocol.Spec{ProtocolVersion: 1, JobID: "job", SnapshotID: "s", SnapshotTS: 42, SelectedSpans: []protocol.Span{{TableID: 1, Start: []byte("a"), End: []byte("z")}}}
	ref, err := s.Objects.Put("spec", spec)
	require.NoError(t, err)
	job, err := s.Ensure(ref)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := os.Stat(marker)
		return err == nil
	}, 20*time.Second, 10*time.Millisecond)
	s.Close()
	_, err = s.Objects.Read(key("job"), &job)
	require.NoError(t, err)
	require.Equal(t, "PLANNING", job.Phase)
}

func TestLocalExportPausesWhenArtifactDiskIsLow(t *testing.T) {
	s := New(t.TempDir(), "unused")
	s.MinFreeBytes = 1 << 62
	_, err := s.Objects.Put(key("job"), Job{Phase: "MATERIALIZING"})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	require.Error(t, s.waitForSpace(ctx, "job"))
	var job Job
	_, err = s.Objects.Read(key("job"), &job)
	require.NoError(t, err)
	require.Equal(t, "BLOCKED_SPACE", job.Phase)
}

func TestRetryBatchUsesFreshAttemptsAndStopsOnCancellation(t *testing.T) {
	attempts := 0
	want := protocol.ObjectRef{URI: "candidate.json"}
	got, err := retryBatch(context.Background(), func() (protocol.ObjectRef, error) {
		attempts++
		if attempts < 3 {
			return protocol.ObjectRef{}, protocol.Invalid("temporary CSE failure")
		}
		return want, nil
	})
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, 3, attempts)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	attempts = 0
	_, err = retryBatch(ctx, func() (protocol.ObjectRef, error) {
		attempts++
		return protocol.ObjectRef{}, nil
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, attempts)
}

func TestMaterializeRangesBoundedAndComplete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ranges := make([]protocol.Span, 20)
	for i := range ranges {
		ranges[i].TableID = int64(i)
	}
	var active, peak atomic.Int32
	var mu sync.Mutex
	seen := make(map[int64]int)
	started := make(chan struct{}, 20)
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- materializeRanges(ctx, 4, ranges, func(ctx context.Context, r protocol.Span) error {
			n := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); n > old; old = peak.Load() {
				if peak.CompareAndSwap(old, n) {
					break
				}
			}
			started <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			mu.Lock()
			seen[r.TableID]++
			mu.Unlock()
			return nil
		})
	}()
	for range 4 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("four workers did not start")
		}
	}
	require.EqualValues(t, 4, active.Load())
	close(release)
	require.NoError(t, <-done)
	require.EqualValues(t, 4, peak.Load())
	require.Zero(t, active.Load())
	require.Len(t, seen, len(ranges))
	for _, count := range seen {
		require.Equal(t, 1, count)
	}
}

func TestMaterializeRangesFailureCancelsAndJoins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ranges := make([]protocol.Span, 20)
	for i := range ranges {
		ranges[i].TableID = int64(i)
	}
	failure := protocol.Invalid("worker failed")
	started := make(chan struct{}, 4)
	fail := make(chan struct{})
	var active atomic.Int32
	done := make(chan error, 1)
	go func() {
		done <- materializeRanges(ctx, 4, ranges, func(ctx context.Context, r protocol.Span) error {
			active.Add(1)
			defer active.Add(-1)
			started <- struct{}{}
			if r.TableID == 0 {
				select {
				case <-fail:
					return failure
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	for range 4 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("four workers did not start")
		}
	}
	close(fail)
	require.ErrorIs(t, <-done, failure)
	require.Zero(t, active.Load())
}

func TestPrepareRejectsInvalidOutput(t *testing.T) {
	root := t.TempDir()
	binary := fakeCSE(t, root)
	r := New(root, binary)
	r.DiskQuota = 64 << 20
	for _, tc := range []struct{ name, failure string }{
		{"keyspace", "identity mismatch"},
		{"timestamp", "identity mismatch"},
		{"source", "identity mismatch"},
		{"manifest", "checksum mismatch"},
		{"capacity", "disk-quota"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := protocol.Spec{JobID: "job", SnapshotTS: 42, KeyspaceID: 7}
			require.ErrorContains(t, r.Prepare(t.Context(), &spec, tc.name), tc.failure)
			require.Empty(t, spec.PreparedDir)
		})
	}
}

func TestCancelNativePreparation(t *testing.T) {
	root := t.TempDir()
	binary := fakeCSE(t, root)
	r := New(root, binary)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	spec := protocol.Spec{JobID: "job"}
	done := make(chan error, 1)
	go func() { done <- r.Prepare(ctx, &spec, "tenant") }()
	partial := filepath.Join(root, "br", "job", "prepare", "*", "manifest.pb")
	require.Eventually(t, func() bool {
		files, err := filepath.Glob(partial)
		return err == nil && len(files) == 1
	}, 5*time.Second, 10*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not stop pack")
	}
	require.Empty(t, spec.PreparedDir)
	files, err := filepath.Glob(partial)
	require.NoError(t, err)
	require.Empty(t, files)
}

func fakeCSE(t *testing.T, root string) string {
	binary := filepath.Join(root, "cse")
	exe, err := os.Executable()
	require.NoError(t, err)
	require.NoError(t, os.Symlink(exe, binary))
	return binary
}

func TestMain(m *testing.M) {
	if len(os.Args) < 5 || os.Args[1] != "snapshot" {
		os.Exit(m.Run())
	}
	path := os.Args[4]
	dir := filepath.Dir(path)
	data, err := os.ReadFile(path)
	var task struct {
		Spec     protocol.Spec `json:"spec"`
		Keyspace string        `json:"keyspace_name"`
	}
	if err != nil || json.Unmarshal(data, &task) != nil {
		os.Exit(1)
	}
	write := func(name string, data []byte) {
		if os.WriteFile(filepath.Join(dir, name), data, 0o600) != nil {
			os.Exit(1)
		}
	}

	manifest := []byte("packed")
	result := map[string]any{"snapshot_ts": 42, "keyspace_id": 7, "source_digest": protocol.Digest(nil), "backup_digest": protocol.Digest(manifest)}
	switch task.Keyspace {
	case "keyspace":
		result["keyspace_id"] = 8
	case "source":
		result["source_digest"] = "bad"
	case "timestamp":
		result["snapshot_ts"] = 43
	case "manifest":
		manifest = []byte("corrupt")
	case "tenant":
		write("manifest.pb", []byte("partial"))
		time.Sleep(time.Minute)
		os.Exit(1)
	}
	write("manifest.pb", manifest)
	b, _ := json.Marshal(result)
	write("prepared.json", b)
}
