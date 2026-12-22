// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
)

func TestRetryBatchUsesFreshAttemptsAndStopsOnCancellation(t *testing.T) {
	attempts := 0
	want := protocol.ObjectRef{URI: "prepared.json"}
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
			if tc.name == "capacity" {
				r.DiskQuota = 1
			}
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
