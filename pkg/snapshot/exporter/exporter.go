// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
// Package exporter manages embedded CSE export subprocesses. It never decodes rows or
// opens a sink. The local Runner is confined to this package/process.
package exporter

import (
	"os"
	"runtime"
	"syscall"

	"github.com/pingcap/ticdc/pkg/metrics"
)

type Runner struct {
	Statistics *metrics.SnapshotStatistics
	root       string
	Binary     string
	// MinFreeBytes reserves space for other users of the artifact filesystem.
	MinFreeBytes    int64
	ReadMemoryQuota int64
	DiskQuota       int64
	Workers         int // concurrent streams in the shared dumper
}

func New(root, binary string) *Runner {
	return &Runner{root: root, Binary: binary}
}

func (s *Runner) recordProcess(state *os.ProcessState) {
	if state == nil {
		return
	}
	if usage, ok := state.SysUsage().(*syscall.Rusage); ok {
		peakRSS := usage.Maxrss
		if runtime.GOOS != "darwin" {
			peakRSS *= 1024
		}
		s.Statistics.Process(state.UserTime().Seconds()+state.SystemTime().Seconds(), peakRSS)
	}
}
