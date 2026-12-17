// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
)

func directoryUsage(root string) (int64, error) {
	return usage(root, false)
}

func chunkUsage(root string) (int64, error) {
	return usage(root, true)
}

func usage(root string, chunksOnly bool) (int64, error) {
	var bytes int64
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.IsDir() || chunksOnly && filepath.Ext(d.Name()) != ".skv" {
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

// Check during export as a range can exceed the admission reservation. Stop
// and discard its partial attempt instead of exhausting the shared CDC disk.
func (s *Runner) monitorDisk(ctx context.Context, cancel context.CancelCauseFunc) {
	if s.DiskQuota == 0 {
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
			used, err := directoryUsage(s.Objects.Root)
			if err != nil {
				cancel(err)
				return
			}
			s.Statistics.Set("artifact_disk_bytes", float64(used))
			if used > s.DiskQuota {
				cancel(protocol.Invalid("snapshot disk-quota exceeded; increase it to fit an exported range"))
				return
			}
		}
	}
}
