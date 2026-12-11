// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
)

func TestDiskQuotaCountsTemporaryAttemptsAndCancels(t *testing.T) {
	root := t.TempDir()
	s := New(root, "unused")
	s.DiskQuota = 1024
	require.NoError(t, os.MkdirAll(filepath.Join(root, "br", "job", "attempts", "partial"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "br", "job", "attempts", "partial", "chunk.skv"), make([]byte, 2048), 0o600))
	used, err := directoryUsage(root)
	require.NoError(t, err)
	require.EqualValues(t, 2048, used)
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	done := make(chan struct{})
	go func() { s.monitorDisk(ctx, cancel); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("quota violation did not stop exporter")
	}
	require.ErrorContains(t, context.Cause(ctx), "disk-quota exceeded")
}

func TestEnsureCanRecoverFailedJob(t *testing.T) {
	s := New(t.TempDir(), "unused")
	defer s.Close()
	spec := protocol.Spec{ProtocolVersion: 1, JobID: "retry", SnapshotID: "s", SnapshotTS: 42}
	ref, err := s.Objects.Put("spec", spec)
	require.NoError(t, err)
	planRef, err := s.Objects.Put("plan", protocol.Plan{ProtocolVersion: 1, JobID: "retry", SnapshotID: "s", SnapshotTS: 42})
	require.NoError(t, err)
	_, err = s.Objects.Put(key("retry"), Job{Spec: spec, SpecRef: ref, PlanRef: planRef, Phase: "FAILED", Error: "old attempt failed"})
	require.NoError(t, err)
	j, err := s.Ensure(ref)
	require.NoError(t, err)
	require.NotEqual(t, "FAILED", j.Phase)
	require.Empty(t, j.Error)
	require.Eventually(t, func() bool {
		var got Job
		_, err := s.Objects.Read(key("retry"), &got)
		return err == nil && got.Phase == "SOURCE_COMPLETE"
	}, 3*time.Second, 10*time.Millisecond)
}

func TestChildDiagnosticsMaskSecretsAndBoundOutput(t *testing.T) {
	t.Setenv("DFS_S3_SECRET_KEY", "test-only-env-secret")
	d := &diagnostics{backupURI: "s3://bucket/path?secret-key=test-only-uri-secret"}
	_, err := d.Write([]byte("failure test-only-env-secret s3://bucket/path?secret-key=test-only-uri-secret\n"))
	require.NoError(t, err)
	require.NotContains(t, string(d.safe()), "test-only-env-secret")
	require.NotContains(t, string(d.safe()), "test-only-uri-secret")
	_, err = d.Write(make([]byte, 128<<10))
	require.NoError(t, err)
	require.LessOrEqual(t, d.Len(), 64<<10)
}
