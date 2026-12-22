// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package bootstrap

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/snapshot/exporter"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/snapshot/store"
)

type Controller struct {
	Statistics        *metrics.SnapshotStatistics
	Executor          string
	DestinationDigest string
	ID                common.ChangeFeedID
	Epoch             uint64
	TS                uint64
	Keyspace          uint32
	Config            *protocol.Config
	ArtifactDir       string
	scan              protocol.Scan
	CSEBinary         string
	MinFreeBytes      int64
	Repository        Repository
	Capture           Capture
	Freeze            func() (SchemaBundle, []protocol.Span, error)
	PublishSchema     func(context.Context, []InitialDDL) error
	CheckTarget       func(context.Context, SchemaBundle) error
	PrepareTarget     func(context.Context, SchemaBundle, *protocol.State, func() error) error
}

func (c Controller) Run(ctx context.Context) (result error) {
	if err := c.Config.ValidateRuntime(); err != nil {
		return err
	}
	artifactDir, err := filepath.Abs(c.ArtifactDir)
	if err != nil {
		return protocol.Wrap(err)
	}
	c.ArtifactDir = artifactDir
	objects := store.Local{Root: artifactDir}
	dir := filepath.Join(objects.Root, "cdc", c.ID.ID().String())
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return protocol.Wrap(err)
	}
	lock, err := os.OpenFile(filepath.Join(dir, "writer.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return protocol.Wrap(err)
	}
	defer func() { _ = lock.Close() }()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return protocol.Invalid("previous snapshot writer has not drained")
	}
	defer func() { _ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN) }()
	// An aborted writer must stop actual sink mutation before a new owner can
	// acquire the lock. Process death releases flock; old process cannot retry.
	defer func() {
		if result != nil {
			c.Capture.AbortSnapshot(c.ID)
		}
	}()
	state, err := c.Repository.LoadSnapshot(ctx, c.ID, c.Epoch)
	if err != nil {
		return err
	}
	if c.Executor != "" && (state == nil || state.Executor != c.Executor) {
		return protocol.Invalid("snapshot executor fenced")
	}
	if state != nil && state.Phase == "SNAPSHOT_COMMITTED" {
		return nil
	}
	if state == nil {
		gen := uuid.NewString()
		state = &protocol.State{Generation: gen, SnapshotID: gen, SnapshotTS: c.TS, Phase: "PREPARING"}
		if err = c.Repository.SaveSnapshot(ctx, c.ID, c.Epoch, state); err != nil {
			return err
		}
	}
	save := func() error { return c.Repository.SaveSnapshot(ctx, c.ID, c.Epoch, state) }
	bundle, spans, err := c.Freeze()
	if err != nil {
		return err
	}
	if c.CSEBinary == "" {
		return protocol.Invalid("snapshot export requires a configured CSE binary")
	}
	local := exporter.New(artifactDir, c.CSEBinary)
	local.Statistics = c.Statistics
	local.Workers = c.Config.ExportConcurrency()
	local.MinFreeBytes = c.MinFreeBytes
	local.ReadMemoryQuota = c.Config.ReadLimit()
	local.DiskQuota = c.Config.DiskLimit()
	spec, err := localSpec(state)
	if err != nil {
		return err
	}
	if state.SpecRef.URI == "" {
		spec = protocol.Spec{
			ProtocolVersion: 1,
			JobID:           uuid.NewString(),
			SnapshotID:      state.SnapshotID,
			SnapshotTS:      c.TS,
			KeyspaceID:      c.Keyspace,
			BackupURI:       c.Config.BackupURI,
			BackupDigest:    c.Config.BackupDigest,
		}
		if spec.BackupDigest == "" {
			if err = local.Prepare(ctx, &spec, c.ID.Keyspace()); err != nil {
				return err
			}
		}
	}
	// Repacking on another executor may assign new file IDs. Pin the
	// original manifest instead of these executor-local artifacts.
	backupDigest := c.Config.BackupDigest
	if backupDigest == "" {
		if c.Config.SourceDigest != "" && spec.SourceDigest != c.Config.SourceDigest {
			return protocol.Invalid("native backup changed since creation")
		}
		backupDigest = "native:" + spec.SourceDigest
	}
	input, err := json.Marshal(struct {
		BackupURI, BackupDigest string
		DestinationDigest       string
		Keyspace                uint32
		Bundle                  SchemaBundle
		Spans                   []protocol.Span
	}{c.Config.BackupURI, backupDigest, c.DestinationDigest, c.Keyspace, bundle, spans})
	if err != nil {
		return protocol.Wrap(err)
	}
	digest := protocol.Digest(input)
	if state.InputDigest != "" && state.InputDigest != digest {
		return protocol.Invalid("frozen snapshot input changed")
	}
	state.InputDigest = digest
	// Direct packed inputs and retries bypass Prepare's disk monitor.
	if err = local.CheckSpace(); err != nil {
		return err
	}
	if state.SpecRef.URI == "" {
		schema, err := objects.Put("cdc/"+spec.JobID+"/schema.json", bundle)
		if err != nil {
			return err
		}
		spec.SchemaRef = schema
		spec.SelectedSpans = spans
		key := "cdc/" + spec.JobID + "/spec.json"
		state.SpecRef, err = objects.Put(key, spec)
		if err != nil {
			return err
		}
		state.Phase = "PLANNING"
		if err = save(); err != nil {
			return err
		}
	}
	// The verified plan is sufficient to scan any range, including after a
	// restart. No per-range publication journal or export cursor is needed.
	var dumper *exporter.Dumper
	start := func() error {
		var err error
		dumper, err = local.Serve(ctx, spec)
		return err
	}
	defer func() {
		if dumper != nil {
			dumper.Close()
		}
	}()
	var plan protocol.Plan
	planRef := state.PlanRef
	if planRef.URI == "" {
		if len(spec.SelectedSpans) > 0 {
			if err = start(); err != nil {
				return err
			}
		}
		started := time.Now()
		plan, err = dumper.Plan(ctx, spec)
		c.Statistics.Observe("plan", time.Since(started))
		if err != nil {
			return err
		}
		planRef, err = objects.Put("cdc/"+spec.JobID+"/plan.json", plan)
		if err != nil {
			return err
		}
	} else {
		if err = protocol.Read(planRef, &plan); err != nil {
			return err
		}
		if err = protocol.ValidatePlan(spec, plan); err != nil {
			return err
		}
	}
	tasks := store.Tasks{Objects: objects, Job: spec.JobID, Digest: planRef.Digest, Epoch: c.Epoch, Plan: plan}
	if err = tasks.Init(); err != nil {
		return err
	}
	// Account for the plan and task pages before mutating the destination.
	if err = local.CheckSpace(); err != nil {
		return err
	}
	if c.PrepareTarget != nil {
		c.Statistics.Start("schema")
		// Validate all selected names before any target mutation. The intent is
		// stored in changefeed status, so it survives losing the executor's disk.
		if !state.TargetPreparationStarted {
			if c.CheckTarget == nil {
				return protocol.Invalid("missing snapshot target preflight")
			}
			if err = c.CheckTarget(ctx, bundle); err != nil {
				return err
			}
			state.TargetPreparationStarted = true
			if err = save(); err != nil {
				return err
			}
		}
		if err = c.PrepareTarget(ctx, bundle, state, save); err != nil {
			c.Statistics.Error("schema")
			return err
		}
		c.Statistics.Finish("schema")
	}
	// Persist the accepted plan only after all initial DDLs are acknowledged.
	// A new executor without local receipts republishes the schema before replay.
	if c.PublishSchema != nil && state.PlanRef.URI == "" {
		c.Statistics.Start("schema")
		if err = c.PublishSchema(ctx, bundle.InitialDDL); err != nil {
			c.Statistics.Error("schema")
			return err
		}
		c.Statistics.Finish("schema")
	}
	state.PlanRef = planRef
	state.Total = len(plan.Ranges)
	c.Statistics.Set("total_ranges", float64(state.Total))
	c.Statistics.Set("committed_ranges", float64(state.Applied))
	state.Phase = "APPLYING"
	if err = save(); err != nil {
		return err
	}
	// After the last durable ACK a retry only needs to drain and commit.
	// Avoid reopening the backup in that case.
	all, err := tasks.List()
	if err != nil {
		return err
	}
	var pending atomic.Int64
	for _, task := range all {
		if task.State != "APPLIED" {
			pending.Add(1)
		}
	}
	if pending.Load() > 0 {
		if dumper == nil {
			if err = start(); err != nil {
				return err
			}
		}
		c.Statistics.Start("export")
		c.Statistics.Start("apply")
		// The last scan can finish before the last downstream ACK.
		c.scan = func(ctx context.Context, span protocol.Span, emit func([]byte, []byte) error) error {
			err := dumper.Scan(ctx, span, emit)
			if err == nil && pending.Add(-1) == 0 {
				c.Statistics.Finish("export")
			}
			return err
		}
	}
	err = c.applyRanges(ctx, tasks, all, spec, func(applied int) error {
		if state.Applied == applied {
			return nil
		}
		if applied%store.PageSize == 0 {
			if err := local.CheckSpace(); err != nil {
				return err
			}
		}
		state.Applied = applied
		return save()
	})
	if err != nil {
		return err
	}

	state.Phase = "DRAINING"
	if err = save(); err != nil {
		return err
	}
	if err = c.Capture.DrainSnapshot(ctx, c.ID, c.Epoch); err != nil {
		return err
	}
	if c.scan != nil {
		c.Statistics.Finish("apply")
	}
	all, err = tasks.List()
	if err != nil {
		return err
	}
	if len(all) != len(plan.Ranges) {
		return protocol.Invalid("incomplete snapshot plan")
	}
	for i, t := range all {
		if !protocol.SameSpan(t.Range, plan.Ranges[i]) || t.State != "APPLIED" {
			return protocol.Invalid("incomplete exact range receipts")
		}
	}
	state.Phase = "SNAPSHOT_COMMITTED"
	if err = save(); err != nil {
		return err
	}
	if spec.PreparedDir != "" {
		// Cleanup cannot turn a committed snapshot into a failure.
		_ = local.CleanupPrepared(spec.JobID)
	}
	return nil
}

// applyRanges feeds a fixed pool from the validated plan. Only this
// goroutine mutates task pages; receiving completions never waits for a full wave.
// All workers are joined before Run can abort outputs or release writer.lock.
func (c Controller) applyRanges(ctx context.Context, tasks store.Tasks, all []store.Task, spec protocol.Spec,
	progress func(int) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	type receipt struct {
		task store.Task
		rows uint64
		err  error
	}
	jobs := make(chan store.Task, c.Config.ApplyConcurrency())
	results := make(chan receipt, c.Config.ApplyConcurrency())
	for i := 0; i < c.Config.ApplyConcurrency(); i++ {
		workers.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return
				case task := <-jobs:
					result := receipt{task: task}
					result.rows, result.err = c.Capture.ApplySnapshot(ctx, c.ID, c.Epoch, spec, task.Range, c.scan)
					select {
					case results <- result:
					case <-ctx.Done():
						return
					}
					if result.err != nil {
						return
					}
				}
			}
		})
	}
	ready := all[:0]
	for _, task := range all {
		switch task.State {
		case "READY":
			ready = append(ready, task)
		case "APPLIED":
		default:
			return protocol.Invalid("invalid recovered task state")
		}
	}
	active := 0
	for {
		for len(ready) > 0 && active < cap(jobs) {
			assigned, err := tasks.Assign(ready[0].Range.RangeID)
			if err != nil {
				return err
			}
			jobs <- assigned
			active++
			ready = ready[1:]
		}
		applied := len(all) - len(ready) - active
		c.Statistics.Set("ready_ranges", float64(len(ready)))
		c.Statistics.Set("committed_ranges", float64(applied))
		if err := progress(applied); err != nil {
			return err
		}
		if active == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return protocol.Wrap(ctx.Err())
		case result := <-results:
			active--
			if result.err != nil {
				return result.err
			}
			if err := ctx.Err(); err != nil {
				return protocol.Wrap(err)
			}
			if err := tasks.Commit(result.task.Range.RangeID, result.task.Lease, result.rows); err != nil {
				return err
			}
		}
	}
}

// A replacement executor can inherit the same address with a partial disk.
// Rebuild lost files, but never silently accept a modified spec. The frozen
// input digest and target preparation intent survive local replay.
func localSpec(state *protocol.State) (protocol.Spec, error) {
	var spec protocol.Spec
	if state.SpecRef.URI == "" {
		return spec, nil
	}
	reset := func() (protocol.Spec, error) {
		state.SpecRef, state.PlanRef = protocol.ObjectRef{}, protocol.ObjectRef{}
		state.Cursor = ""
		state.Applied, state.Total = 0, 0
		return protocol.Spec{}, nil
	}
	if _, err := os.Stat(state.SpecRef.URI); os.IsNotExist(err) {
		return reset()
	}
	if err := protocol.Read(state.SpecRef, &spec); err != nil {
		return spec, err
	}
	paths := []string{state.PlanRef.URI}
	if state.PlanRef.URI == "" || state.Applied < state.Total {
		paths = append(paths, spec.SchemaRef.URI)
		if spec.PreparedDir != "" {
			digest, err := exporter.PreparedFileSet(spec.PreparedDir)
			if os.IsNotExist(err) || (err == nil && spec.PreparedFileSet != "" && digest != spec.PreparedFileSet) {
				return reset()
			}
			if err != nil {
				return spec, protocol.Wrap(err)
			}
			paths = append(paths, filepath.Join(spec.PreparedDir, "manifest.pb"))
		}
	}
	for _, path := range paths {
		if path == "" {
			continue
		}
		if _, err := os.Stat(path); os.IsNotExist(err) {
			return reset()
		} else if err != nil {
			return spec, protocol.Wrap(err)
		}
	}
	return spec, nil
}
