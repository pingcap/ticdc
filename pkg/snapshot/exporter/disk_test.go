// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSnapshotDiskQuota(t *testing.T) {
	root := t.TempDir()
	s := New(root, "unused")
	s.DiskQuota = 1024
	require.NoError(t, s.CheckSpace())
	require.NoError(t, os.WriteFile(filepath.Join(root, "plan.json"), make([]byte, 2048), 0o600))
	require.ErrorContains(t, s.CheckSpace(), "disk-quota exceeded")
}
