// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"bytes"
	"context"
	"io"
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
	require.NoError(t, os.MkdirAll(filepath.Join(root, "br", "job", "prepare", "partial"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "br", "job", "prepare", "partial", "manifest.pb"), make([]byte, 2048), 0o600))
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

func TestChildDiagnosticsMaskSecretsAndBoundOutput(t *testing.T) {
	t.Setenv("DFS_S3_SECRET_KEY", "test-only-env-secret")
	d := &diagnostics{backupURI: "s3://bucket/path?secret-key=test-only-uri-secret"}
	_, err := d.Write([]byte("failure test-only-env-secret s3://bucket/path?secret-key=test-only-uri-secret\n"))
	require.NoError(t, err)
	require.NotContains(t, string(d.safe()), "test-only-env-secret")
	require.NotContains(t, string(d.safe()), "test-only-uri-secret")
	_, err = d.Write(make([]byte, 128<<10))
	require.NoError(t, err)
	require.LessOrEqual(t, d.buf.Len(), 64<<10)
}

func TestDiagnosticsBoundedCopy(t *testing.T) {
	d := &diagnostics{backupURI: "s3://b?sig=abcdef&secret=abc&endpoint=https%3A%2F%2Fadmin%3Apwd%40example.com"}
	_, err := d.Write([]byte("failure abcdef pwd"))
	require.NoError(t, err)
	require.Equal(t, "failure [REDACTED] [REDACTED]", string(d.safe()))
	_, err = io.Copy(d, io.LimitReader(bytes.NewReader(make([]byte, 128<<10)), 128<<10))
	require.NoError(t, err)
	require.Equal(t, 64<<10, d.buf.Len())
	require.Empty(t, d.safe())
}

func TestSnapshotRepackCleansOnlyOrphanPreparation(t *testing.T) {
	root := t.TempDir()
	old := filepath.Join(root, "br", "c8961efc-6fd6-425b-97d8-d24f047bd583")
	require.NoError(t, os.MkdirAll(filepath.Join(old, "prepare"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(old, "other"), nil, 0o600))
	s := New(root, "unused")
	s.MinFreeBytes = 1 << 62
	require.ErrorContains(t, s.Prepare(t.Context(), &protocol.Spec{JobID: "new"}, "ks"), "minimum free space")
	require.NoDirExists(t, filepath.Join(old, "prepare"))
	require.FileExists(t, filepath.Join(old, "other"))
}
