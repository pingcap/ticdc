// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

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
		if err := syscall.Statfs(s.root, &stat); err != nil {
			return protocol.Wrap(err)
		}
		if stat.Bavail*uint64(stat.Bsize) < uint64(s.MinFreeBytes) {
			return protocol.Invalid("snapshot filesystem below minimum free space")
		}
	}
	if s.DiskQuota > 0 {
		used, err := directoryUsage(s.root)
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
