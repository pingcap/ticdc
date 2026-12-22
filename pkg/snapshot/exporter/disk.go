// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
)

func directoryUsage(root string) (int64, error) {
	var bytes int64
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		bytes += info.Size()
		return nil
	})
	return bytes, protocol.Wrap(err)
}

// CheckSpace enforces both the per-feed quota and the shared disk reserve.
func (s *Runner) CheckSpace() error {
	if s.MinFreeBytes > 0 {
		var stat syscall.Statfs_t
		if err := syscall.Statfs(s.Objects.Root, &stat); err != nil {
			return protocol.Wrap(err)
		}
		if stat.Bavail*uint64(stat.Bsize) < uint64(s.MinFreeBytes) {
			return protocol.Invalid("snapshot filesystem below minimum free space")
		}
	}
	if s.DiskQuota > 0 {
		used, err := directoryUsage(s.Objects.Root)
		if err != nil {
			return err
		}
		s.Statistics.Set("artifact_disk_bytes", float64(used))
		if used > s.DiskQuota {
			return protocol.Invalid("snapshot disk-quota exceeded")
		}
	}
	return nil
}

func (s *Runner) monitorDisk(ctx context.Context, cancel context.CancelCauseFunc) {
	if s.DiskQuota == 0 && s.MinFreeBytes == 0 {
		<-ctx.Done()
		return
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.CheckSpace(); err != nil {
				cancel(err)
				return
			}
		}
	}
}
