// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"bytes"
	"context"
	"encoding/hex"
	"os"
	"path/filepath"

	"github.com/google/uuid"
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
	if !validID(spec.JobID) {
		return protocol.Invalid("invalid snapshot preparation job")
	}
	// Prepare is called under the feed's writer lock only when there is no
	// accepted spec. A previous owner may have died midway through packing.
	entries, err := os.ReadDir(filepath.Join(s.Objects.Root, "br"))
	if err != nil && !os.IsNotExist(err) {
		return protocol.Wrap(err)
	}
	for _, entry := range entries {
		if entry.IsDir() && (entry.Name() == spec.JobID || uuid.Validate(entry.Name()) == nil) {
			if err := s.CleanupPrepared(entry.Name()); err != nil {
				return err
			}
		}
	}
	if err := s.CheckSpace(); err != nil {
		return err
	}
	ref, err := retryBatch(ctx, func() (protocol.ObjectRef, error) {
		return s.prepareAttempt(ctx, *spec, keyspace)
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
	spec.PreparedFileSet, err = PreparedFileSet(dir)
	if err != nil {
		return protocol.Wrap(err)
	}
	spec.PreparedDir = dir
	spec.SourceDigest = result.SourceDigest
	spec.BackupDigest = manifest.Digest
	return nil
}

// PreparedFileSet fingerprints sorted names, without rereading packed SSTs.
// The directory is immutable once Prepare has returned.
func PreparedFileSet(dir string) (string, error) {
	files, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	var names bytes.Buffer
	for _, f := range files {
		names.WriteString(f.Name())
		names.WriteByte(0)
	}
	return protocol.Digest(names.Bytes()), nil
}
