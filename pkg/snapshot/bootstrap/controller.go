// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package bootstrap

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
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
	recovery          *exporter.Runner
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
	defer local.Close()
	// A replacement capture may advertise the same address with an empty disk.
	// Preserve frozen inputs and DDL intent, but never reuse its predecessor's cursor.
	if state.SpecRef.URI != "" {
		if _, statErr := os.Stat(state.SpecRef.URI); os.IsNotExist(statErr) {
			state.SpecRef = protocol.ObjectRef{}
			state.PlanRef = protocol.ObjectRef{}
			state.Cursor = ""
			state.Applied = 0
			state.Total = 0
		} else if statErr != nil {
			return protocol.Wrap(statErr)
		}
	}
	var spec protocol.Spec
	if state.SpecRef.URI != "" {
		c.recovery = local
		if err = protocol.Read(state.SpecRef, &spec); err != nil {
			return err
		}
	} else {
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
	job, err := local.Ensure(state.SpecRef)
	if err != nil {
		return err
	}
	wait := func() error {
		select {
		case <-ctx.Done():
			return protocol.Wrap(ctx.Err())
		case <-time.After(200 * time.Millisecond):
			return nil
		}
	}
	for job.PlanRef.URI == "" {
		if job.Phase == "FAILED" || job.Phase == "CANCELED" {
			return protocol.Invalid("export failed: %s", job.Error)
		}
		if err = wait(); err != nil {
			return err
		}
		if job, err = local.Status(spec.JobID); err != nil {
			return err
		}
	}
	var plan protocol.Plan
	if err = protocol.Read(job.PlanRef, &plan); err != nil {
		return err
	}
	if err = protocol.ValidatePlan(spec, plan); err != nil {
		return err
	}
	if state.PlanRef.URI != "" && state.PlanRef != job.PlanRef {
		return protocol.Invalid("accepted plan changed")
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
	state.PlanRef = job.PlanRef
	state.Total = len(plan.Ranges)
	c.Statistics.Set("total_ranges", float64(state.Total))
	c.Statistics.Set("committed_ranges", float64(state.Applied))
	state.Phase = "APPLYING"
	if err = save(); err != nil {
		return err
	}
	tasks := store.Tasks{Objects: objects, Job: spec.JobID, Digest: job.PlanRef.Digest, Epoch: c.Epoch, Plan: plan}
	if err = tasks.Init(); err != nil {
		return err
	}
	{
		if err = cleanupAppliedChunks(artifactDir, spec.JobID, tasks); err != nil {
			return err
		}
	}
	err = c.applyRanges(ctx, tasks, spec, state.PlanRef, func() (bool, error) {
		page, err := local.List(spec.JobID, state.Cursor, 64)
		if err != nil {
			return false, err
		}
		for _, ref := range page.Exports {
			var ex protocol.Export
			if err = protocol.Read(ref, &ex); err != nil {
				return false, err
			}
			r, found := tasks.Span(ex.Range.RangeID)
			if !found {
				return false, protocol.Invalid("exporter returned unknown range")
			}
			if err = protocol.ValidateExport(spec, state.PlanRef, r, ex); err != nil {
				return false, err
			}
			if err = tasks.Ready(ex.Range.RangeID, ref); err != nil {
				return false, err
			}
		}
		// Task pages are durable before advancing the runtime cursor.
		if state.Cursor != page.Cursor {
			state.Cursor = page.Cursor
			if err = save(); err != nil {
				return false, err
			}
		}
		if job, err = local.Status(spec.JobID); err != nil {
			return false, err
		}
		if job.Phase == "FAILED" || job.Phase == "CANCELED" {
			return false, protocol.Invalid("source job failed: %s", job.Error)
		}
		return page.Complete, nil
	}, func(applied int) error {
		if state.Applied == applied {
			return nil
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
	local.Close() // Join export workers before closing the sink and committing.
	if err = c.Capture.DrainSnapshot(ctx, c.ID, c.Epoch); err != nil {
		return err
	}
	all, err := tasks.List()
	if err != nil {
		return err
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

// applyRanges continuously feeds a fixed pool as exports arrive. Only this
// goroutine mutates task pages; receiving completions never waits for a full wave.
// All workers are joined before Run can abort outputs or release writer.lock.
func (c Controller) applyRanges(ctx context.Context, tasks store.Tasks, spec protocol.Spec,
	ref protocol.ObjectRef, poll func() (bool, error), progress func(int) error,
) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	type receipt struct {
		task   store.Task
		export protocol.Export
		rows   uint64
		err    error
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
					if result.err = protocol.Read(task.Export, &result.export); result.err == nil {
						result.err = protocol.ValidateExport(spec, ref, task.Range, result.export)
					}
					// Only assigned, unacknowledged work enters this path. An APPLIED
					// task may legitimately have no chunks. Keep its journal entry immutable.
					if result.err == nil && c.recovery != nil && exporter.VerifyChunks(result.export) != nil {
						if result.err = removeExportChunks(c.ArtifactDir, spec.JobID, result.export); result.err == nil {
							expected := result.export.KVCount
							result.export, result.err = c.recovery.ExportRange(ctx, spec, ref, task.Range)
							if result.err == nil && result.export.KVCount != expected {
								result.err = protocol.Invalid("repaired snapshot range count changed")
							}
						}
					}
					if result.err == nil {
						result.rows, result.err = c.Capture.ApplySnapshot(ctx, c.ID, c.Epoch, spec, ref, result.export)
					}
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
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	complete, err := poll()
	if err != nil {
		return err
	}
	active := 0
	for {
		all, err := tasks.List()
		if err != nil {
			return err
		}
		applied, ready := 0, 0
		for _, task := range all {
			switch task.State {
			case "APPLIED":
				applied++
			case "READY":
				ready++
				if active < c.Config.ApplyConcurrency() {
					assigned, err := tasks.Assign(task.Range.RangeID)
					if err != nil {
						return err
					}
					jobs <- assigned // Capacity is at least the number of outstanding assignments.
					active++
					ready--
				}
			}
		}
		c.Statistics.Set("ready_ranges", float64(ready))
		c.Statistics.Set("committed_ranges", float64(applied))
		if err = progress(applied); err != nil {
			return err
		}
		if complete && applied == len(all) && active == 0 {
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
			if err = ctx.Err(); err != nil {
				return protocol.Wrap(err)
			}
			if err = tasks.Commit(result.task.Range.RangeID, result.task.Lease, result.rows); err != nil {
				return err
			}
			if err = removeExportChunks(c.artifactDir(), spec.JobID, result.export); err != nil {
				return err
			}
		case <-ticker.C:
			if !complete {
				complete, err = poll()
				if err != nil {
					return err
				}
			}
		}
	}
}

func (c Controller) artifactDir() string { return c.ArtifactDir }
