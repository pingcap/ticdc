// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
// Package exporter manages embedded CSE export subprocesses. It never decodes rows or
// opens a sink. The local Runner is confined to this package/process.
package exporter

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/snapshot/store"
)

type Runner struct {
	Statistics *metrics.SnapshotStatistics
	Objects    store.Local
	Binary     string
	// MinFreeBytes reserves space for other users of the artifact filesystem.
	MinFreeBytes    int64
	ReadMemoryQuota int64
	DiskQuota       int64
	Workers         int // concurrent streams in the shared dumper
}

func New(root, binary string) *Runner {
	return &Runner{Objects: store.Local{Root: root}, Binary: binary}
}

func validID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' {
			return false
		}
	}
	return true
}

func (s *Runner) prepareAttempt(ctx context.Context, spec protocol.Spec, keyspace string) (protocol.ObjectRef, error) {
	parent := filepath.Join(s.Objects.Root, "br", spec.JobID, "prepare")
	if e := os.MkdirAll(parent, 0o700); e != nil {
		return protocol.ObjectRef{}, protocol.Wrap(e)
	}
	dir, e := os.MkdirTemp(parent, "")
	if e != nil {
		return protocol.ObjectRef{}, protocol.Wrap(e)
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(dir)
		}
	}()
	b, e := json.Marshal(map[string]any{
		"spec": spec, "keyspace_name": keyspace, "protocol_version": 1,
		"output_dir": dir, "attempt_id": filepath.Base(dir),
	})
	if e != nil {
		return protocol.ObjectRef{}, protocol.Wrap(e)
	}
	if len(b) > 4<<20 {
		return protocol.ObjectRef{}, protocol.Invalid("CSE task spec exceeds 4 MiB")
	}
	taskFile := filepath.Join(dir, "task.json")
	if e = os.WriteFile(taskFile, b, 0o600); e != nil {
		return protocol.ObjectRef{}, protocol.Wrap(e)
	}
	output := &diagnostics{backupURI: spec.BackupURI}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	monitorDone := make(chan struct{})
	go func() { defer close(monitorDone); s.monitorDisk(ctx, cancel) }()
	// #nosec G204 -- The executable is trusted CDC server configuration; arguments never use a shell.
	cmd := exec.CommandContext(ctx, s.Binary, "snapshot", "prepare", "--task-spec", taskFile)
	configureProcess(cmd)
	cmd.Stdout = output
	cmd.Stderr = output
	started := time.Now()
	s.Statistics.Worker("export", 1)
	e = cmd.Run()
	s.Statistics.Worker("export", -1)
	s.Statistics.Observe("prepare", time.Since(started))
	if e != nil {
		s.Statistics.Error("prepare")
	}
	s.recordProcess(cmd.ProcessState)
	_ = os.WriteFile(filepath.Join(dir, "worker.log"), output.safe(), 0o600)
	cancel(nil)
	<-monitorDone
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		e = cause
	}

	if e != nil {
		return protocol.ObjectRef{}, protocol.Wrap(e)
	}
	ref, err := protocol.Ref(filepath.Join(dir, "prepared.json"))
	if err != nil {
		return protocol.ObjectRef{}, err
	}
	if err := s.CheckSpace(); err != nil {
		return protocol.ObjectRef{}, err
	}
	keep = true
	return ref, nil
}

func retryBatch(ctx context.Context, run func() (protocol.ObjectRef, error), onRetry ...func()) (protocol.ObjectRef, error) {
	var err error
	for attempt := range 3 {
		if e := ctx.Err(); e != nil {
			return protocol.ObjectRef{}, protocol.Wrap(e)
		}
		if attempt > 0 {
			for _, notify := range onRetry {
				notify()
			}
		}
		var ref protocol.ObjectRef
		ref, err = run()
		if err == nil {
			return ref, nil
		}
		if attempt == 2 {
			break
		}
		timer := time.NewTimer(time.Duration(attempt+1) * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return protocol.ObjectRef{}, protocol.Wrap(ctx.Err())
		case <-timer.C:
		}
	}
	return protocol.ObjectRef{}, err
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
