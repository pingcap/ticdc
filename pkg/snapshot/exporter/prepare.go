// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
)

// CleanupPrepared runs under the controller's writer lock, before a fresh
// preparation or after committing the entire snapshot.
func (s *Runner) CleanupPrepared(id string) error {
	if !validID(id) {
		return protocol.Invalid("invalid snapshot preparation job")
	}
	return protocol.Wrap(os.RemoveAll(filepath.Join(s.Objects.Root, "br", id, "prepare")))
}

// Prepare turns a native backup into a local packed manifest and new files.
// CSE still reads unchanged files through the original backup URI.
func (s *Runner) Prepare(ctx context.Context, spec *protocol.Spec, keyspace string) error {
	if err := ctx.Err(); err != nil {
		return protocol.Wrap(err)
	}
	if err := s.CleanupPrepared(spec.JobID); err != nil {
		return err
	}
	ref, err := retryBatch(ctx, func() (protocol.ObjectRef, error) {
		return s.batch(ctx, spec.JobID, "prepare", map[string]any{"spec": *spec, "keyspace_name": keyspace})
	}, func() { s.Statistics.Retry("prepare") })
	if err != nil {
		return err
	}
	// Malformed receipts and oversized output must never retain a pack.
	defer func() {
		if spec.PreparedDir == "" {
			_ = s.CleanupPrepared(spec.JobID)
		}
	}()
	var result struct {
		SnapshotTS   uint64  `json:"snapshot_ts"`
		KeyspaceID   *uint32 `json:"keyspace_id"`
		SourceDigest string  `json:"source_digest"`
		BackupDigest string  `json:"backup_digest"`
	}
	if err = protocol.Read(ref, &result); err != nil {
		return err
	}
	source, err := hex.DecodeString(result.SourceDigest)
	if err != nil || len(source) != 32 || result.SnapshotTS != spec.SnapshotTS ||
		result.KeyspaceID == nil || *result.KeyspaceID != spec.KeyspaceID {
		return protocol.Invalid("prepared backup identity mismatch")
	}
	dir, err := filepath.Abs(filepath.Dir(ref.URI))
	if err != nil {
		return protocol.Wrap(err)
	}
	manifest, err := protocol.Ref(filepath.Join(dir, "manifest.pb"))
	if err != nil {
		return err
	}
	if manifest.Size == 0 || result.BackupDigest != manifest.Digest {
		return protocol.Invalid("prepared manifest checksum mismatch")
	}
	// A pack stays resident until commit. Waiting for these bytes to be
	// released would deadlock the very first range.
	if s.DiskQuota > 0 {
		used, err := directoryUsage(s.Objects.Root)
		if err != nil {
			return err
		}
		if used+int64(max(1, s.Workers))*(64<<20) >= s.DiskQuota {
			return protocol.Invalid("snapshot disk-quota cannot fit packed backup and export workers")
		}
	}
	spec.PreparedDir = dir
	spec.SourceDigest = result.SourceDigest
	spec.BackupDigest = manifest.Digest
	return nil
}
