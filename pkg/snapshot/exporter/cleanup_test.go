// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
)

func TestCleanupPreservesUnjournaledWinnerAndAcceptedPlan(t *testing.T) {
	s := New(t.TempDir(), "unused")
	root := filepath.Join(s.Objects.Root, "br", "job", "attempts")
	for _, name := range []string{"plan", "published", "interrupted"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, name), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(root, name, "file"), []byte("data"), 0o600))
	}
	_, err := s.Objects.Put("br/job/range-exports/range.json", protocol.Export{Chunks: []protocol.Chunk{{ObjectRef: protocol.ObjectRef{URI: filepath.Join(root, "published", "file")}}}})
	require.NoError(t, err)
	// Simulate death after winner publication but before append to Job.Exports.
	require.NoError(t, s.cleanupAttempts("job", Job{PlanRef: protocol.ObjectRef{URI: filepath.Join(root, "plan", "file")}}))
	require.FileExists(t, filepath.Join(root, "published", "file"))
	require.FileExists(t, filepath.Join(root, "plan", "file"))
	require.NoDirExists(t, filepath.Join(root, "interrupted"))
}
