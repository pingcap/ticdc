// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package bootstrap

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/snapshot/store"
	"github.com/stretchr/testify/require"
)

func TestApplyReadyBoundedReceiptsAndCancellation(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure=%v", fail), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			objects := store.Local{Root: t.TempDir()}
			spec := protocol.Spec{ProtocolVersion: 1, JobID: "j", SnapshotID: "s", SnapshotTS: 42}
			plan := protocol.Plan{ProtocolVersion: 1, JobID: "j", SnapshotID: "s", SnapshotTS: 42}
			for i := range 6 {
				plan.Ranges = append(plan.Ranges, protocol.Span{RangeID: fmt.Sprint(i), TableID: int64(i + 1), Start: []byte("a"), End: []byte("z")})
			}
			ref, err := objects.Put("plan", plan)
			require.NoError(t, err)
			tasks := store.Tasks{Objects: objects, Job: "j", Digest: ref.Digest, Epoch: 1, Plan: plan}
			require.NoError(t, tasks.Init())
			capture := NewMockCapture(gomock.NewController(t))
			started := make(chan struct{}, 6)
			release := make(chan struct{})
			var active, peak atomic.Int32
			failure := protocol.Invalid("injected sink failure")
			capture.EXPECT().ApplySnapshot(gomock.Any(), gomock.Any(), uint64(1), spec, gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ common.ChangeFeedID, _ uint64, _ protocol.Spec, span protocol.Span, _ protocol.Scan) (uint64, error) {
				n := active.Add(1)
				defer active.Add(-1)
				for old := peak.Load(); n > old; old = peak.Load() {
					if peak.CompareAndSwap(old, n) {
						break
					}
				}
				started <- struct{}{}
				if fail && span.RangeID != "0" {
					<-ctx.Done()
					return 0, protocol.Wrap(ctx.Err())
				}
				select {
				case <-release:
				case <-ctx.Done():
					return 0, protocol.Wrap(ctx.Err())
				}
				if fail {
					return 0, failure
				}
				return 0, nil
			}).AnyTimes()
			c := Controller{Epoch: 1, Config: &protocol.Config{ApplyWorkers: 2}, Capture: capture}
			all, err := tasks.List()
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() {
				done <- c.applyRanges(ctx, tasks, all, spec, func(int) error { return nil })
			}()
			for range 2 {
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal("workers did not start")
				}
			}
			require.EqualValues(t, 2, active.Load())
			inProgress, err := tasks.List()
			require.NoError(t, err)
			for _, task := range inProgress {
				require.NotEqual(t, "APPLIED", task.State)
			}
			close(release)
			err = <-done
			if fail {
				require.ErrorIs(t, err, failure)
			} else {
				require.NoError(t, err)
			}
			require.Zero(t, active.Load())
			require.EqualValues(t, 2, peak.Load())
			final, err := tasks.List()
			require.NoError(t, err)
			for _, task := range final {
				if fail {
					require.NotEqual(t, "APPLIED", task.State)
				} else {
					require.Equal(t, "APPLIED", task.State)
				}
			}
		})
	}
}

func TestControllerRecoversCommitFailureWithoutReexport(t *testing.T) {
	root := t.TempDir()
	binary := filepath.Join(root, "cse")
	require.NoError(t, os.WriteFile(binary, nil, 0o600))
	ctrl := gomock.NewController(t)
	repo := NewMockRepository(ctrl)
	capture := NewMockCapture(ctrl)
	id := common.NewChangeFeedIDWithName("empty", "tenant")
	var saved *protocol.State
	repo.EXPECT().LoadSnapshot(gomock.Any(), id, uint64(1)).DoAndReturn(func(context.Context, common.ChangeFeedID, uint64) (*protocol.State, error) {
		if saved == nil {
			return nil, nil
		}
		s := *saved
		return &s, nil
	}).AnyTimes()
	failCommit := true
	drained := false
	repo.EXPECT().SaveSnapshot(gomock.Any(), id, uint64(1), gomock.Any()).DoAndReturn(func(_ context.Context, _ common.ChangeFeedID, _ uint64, s *protocol.State) error {
		if s.Phase == "SNAPSHOT_COMMITTED" {
			require.True(t, drained)
			drained = false
			require.Equal(t, s.Total, s.Applied)
			if failCommit {
				failCommit = false
				return protocol.Invalid("commit interrupted")
			}
		}
		copy := *s
		saved = &copy
		return nil
	}).AnyTimes()
	capture.EXPECT().DrainSnapshot(gomock.Any(), id, uint64(1)).DoAndReturn(func(context.Context, common.ChangeFeedID, uint64) error { drained = true; return nil }).Times(2)
	capture.EXPECT().AbortSnapshot(id).Times(2)
	c := Controller{ID: id, Epoch: 1, TS: 42, Config: &protocol.Config{BackupURI: "s3://bucket/a.packed.meta", BackupDigest: protocol.Digest(nil)}, ArtifactDir: root, CSEBinary: binary, Repository: repo, Capture: capture, Freeze: func() (SchemaBundle, []protocol.Span, error) { return SchemaBundle{SnapshotTS: 42}, nil, nil }}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	publications := 0
	c.PublishSchema = func(context.Context, []InitialDDL) error {
		publications++
		if publications == 1 {
			return protocol.Invalid("schema publish interrupted")
		}
		return nil
	}
	require.ErrorContains(t, c.Run(ctx), "schema publish interrupted")
	require.Empty(t, saved.PlanRef.URI)
	require.Equal(t, "PLANNING", saved.Phase)
	require.ErrorContains(t, c.Run(ctx), "commit interrupted")
	require.Equal(t, "DRAINING", saved.Phase)
	var spec protocol.Spec
	require.NoError(t, protocol.Read(saved.SpecRef, &spec))
	require.Equal(t, c.Config.BackupDigest, spec.BackupDigest)
	require.NoError(t, os.Remove(binary))
	require.NoError(t, c.Run(ctx))
	require.Equal(t, "SNAPSHOT_COMMITTED", saved.Phase)
	require.Equal(t, 2, publications, "accepted plan should not replay acknowledged DDLs")
	// A committed snapshot skips CSE, freeze and sink entirely.
	c.Freeze = func() (SchemaBundle, []protocol.Span, error) {
		t.Fatal("committed snapshot refrozen")
		return SchemaBundle{}, nil, nil
	}
	require.NoError(t, c.Run(ctx))
}

func TestApplyRangesDiscoversWorkWhileAnotherRangeWaitsForAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	objects := store.Local{Root: t.TempDir()}
	spec := protocol.Spec{ProtocolVersion: 1, JobID: "pipeline", SnapshotID: "s", SnapshotTS: 42}
	plan := protocol.Plan{ProtocolVersion: 1, JobID: spec.JobID, SnapshotID: "s", SnapshotTS: 42}
	for i := range 3 {
		plan.Ranges = append(plan.Ranges, protocol.Span{RangeID: fmt.Sprint(i), TableID: int64(i + 1), Start: []byte("a"), End: []byte("z")})
	}
	ref, err := objects.Put("plan", plan)
	require.NoError(t, err)
	tasks := store.Tasks{Objects: objects, Job: spec.JobID, Digest: ref.Digest, Epoch: 1, Plan: plan}
	require.NoError(t, tasks.Init())
	releaseSlow := make(chan struct{})
	lateStarted := make(chan struct{})
	capture := NewMockCapture(gomock.NewController(t))
	capture.EXPECT().ApplySnapshot(gomock.Any(), gomock.Any(), uint64(1), spec, gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ common.ChangeFeedID, _ uint64, _ protocol.Spec, span protocol.Span, _ protocol.Scan) (uint64, error) {
		switch span.RangeID {
		case "0":
			select {
			case <-releaseSlow:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		case "2":
			close(lateStarted)
		}
		return 0, nil
	}).Times(3)
	c := Controller{Epoch: 1, Config: &protocol.Config{ApplyWorkers: 2}, Capture: capture}
	c.scan = func(context.Context, protocol.Span, func([]byte, []byte) error) error { return nil }
	all, err := tasks.List()
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		done <- c.applyRanges(ctx, tasks, all, spec, func(int) error { return nil })
	}()
	select {
	case <-lateStarted:
	case <-ctx.Done():
		t.Fatal("new export was blocked behind the slow range")
	}
	require.Eventually(t, func() bool {
		all, err := tasks.List()
		if err != nil {
			return false
		}
		return all[0].State == "APPLYING" && all[2].State == "APPLIED"
	}, time.Second, time.Millisecond)
	close(releaseSlow)
	require.NoError(t, <-done)
}

func TestControllerPersistsTargetIntentBeforeDDLAndResumes(t *testing.T) {
	ctrl := gomock.NewController(t)
	repo, capture := NewMockRepository(ctrl), NewMockCapture(ctrl)
	id := common.NewChangeFeedIDWithName("sql", common.DefaultKeyspaceName)
	var saved *protocol.State
	repo.EXPECT().LoadSnapshot(gomock.Any(), id, uint64(1)).DoAndReturn(func(context.Context, common.ChangeFeedID, uint64) (*protocol.State, error) {
		if saved == nil {
			return nil, nil
		}
		copy := *saved
		return &copy, nil
	}).AnyTimes()
	repo.EXPECT().SaveSnapshot(gomock.Any(), id, uint64(1), gomock.Any()).DoAndReturn(func(_ context.Context, _ common.ChangeFeedID, _ uint64, state *protocol.State) error {
		copy := *state
		saved = &copy
		return nil
	}).AnyTimes()
	capture.EXPECT().AbortSnapshot(id).Times(3)
	checks, prepares := 0, 0
	c := Controller{
		ID: id, Epoch: 1, TS: 42, CSEBinary: "unused", ArtifactDir: t.TempDir(), Config: &protocol.Config{BackupDigest: protocol.Digest(nil)}, Repository: repo, Capture: capture,
		Freeze: func() (SchemaBundle, []protocol.Span, error) { return SchemaBundle{SnapshotTS: 42}, nil, nil },
		CheckTarget: func(context.Context, SchemaBundle) error {
			checks++
			return protocol.Invalid("target table already exists")
		},
		PrepareTarget: func(context.Context, SchemaBundle, *protocol.State, func() error) error {
			prepares++
			require.True(t, saved.TargetPreparationStarted)
			return protocol.Invalid("DDL interrupted")
		},
	}
	require.ErrorContains(t, c.Run(t.Context()), "already exists")
	require.False(t, saved.TargetPreparationStarted)
	require.Zero(t, prepares)
	c.CheckTarget = func(context.Context, SchemaBundle) error { checks++; return nil }
	require.ErrorContains(t, c.Run(t.Context()), "DDL interrupted")
	require.True(t, saved.TargetPreparationStarted)
	c.CheckTarget = func(context.Context, SchemaBundle) error { t.Fatal("resume rechecked empty target"); return nil }
	require.ErrorContains(t, c.Run(t.Context()), "DDL interrupted")
	require.Equal(t, 2, checks)
	require.Equal(t, 2, prepares)
}

func TestExecutorChangeChecksPackedIdentityBeforeDDL(t *testing.T) {
	root := t.TempDir()
	binary := filepath.Join(root, "unused")
	ctrl := gomock.NewController(t)
	repo := NewMockRepository(ctrl)
	capture := NewMockCapture(ctrl)
	id := common.NewChangeFeedIDWithName("move", "tenant")
	saved := protocol.State{Generation: "job", SnapshotID: "job", SnapshotTS: 42, Phase: "PREPARING"}
	repo.EXPECT().LoadSnapshot(gomock.Any(), id, uint64(1)).DoAndReturn(func(context.Context, common.ChangeFeedID, uint64) (*protocol.State, error) {
		copy := saved
		copy.SpecRef = protocol.ObjectRef{} // A new executor has no local spec.
		return &copy, nil
	}).Times(3)
	repo.EXPECT().SaveSnapshot(gomock.Any(), id, uint64(1), gomock.Any()).DoAndReturn(func(_ context.Context, _ common.ChangeFeedID, _ uint64, s *protocol.State) error {
		saved = *s
		return nil
	}).Times(2)
	capture.EXPECT().AbortSnapshot(id).Times(3)
	c := Controller{
		ID: id, Epoch: 1, TS: 42, Keyspace: 7, Config: &protocol.Config{BackupURI: "s3://bucket/a.packed.meta"}, CSEBinary: binary, Repository: repo, Capture: capture,
		Freeze:      func() (SchemaBundle, []protocol.Span, error) { return SchemaBundle{SnapshotTS: 42}, nil, nil },
		CheckTarget: func(context.Context, SchemaBundle) error { return protocol.Invalid("preflight reached") },
		PrepareTarget: func(context.Context, SchemaBundle, *protocol.State, func() error) error {
			t.Fatal("unexpected DDL")
			return nil
		},
	}
	for _, source := range []string{"original", "original", "changed"} {
		c.Config.BackupDigest = protocol.Digest([]byte(source))
		c.ArtifactDir = t.TempDir()
		if source == "changed" {
			require.ErrorContains(t, c.Run(t.Context()), "frozen snapshot input changed")
		} else {
			require.ErrorContains(t, c.Run(t.Context()), "preflight reached")
		}
	}
}

func TestSnapshotRetryOnlyUnappliedRanges(t *testing.T) {
	spec := protocol.Spec{JobID: "retry", SnapshotID: "s", SnapshotTS: 42}
	ref := protocol.ObjectRef{Digest: "plan"}
	tasks := store.Tasks{
		Objects: store.Local{Root: t.TempDir()}, Job: spec.JobID, Epoch: 1, Digest: ref.Digest,
		Plan: protocol.Plan{Ranges: []protocol.Span{{RangeID: "applied"}, {RangeID: "interrupted"}}},
	}
	require.NoError(t, tasks.Init())
	applied, err := tasks.Assign("applied")
	require.NoError(t, err)
	require.NoError(t, tasks.Commit("applied", applied.Lease, 10))
	_, err = tasks.Assign("interrupted")
	require.NoError(t, err)
	capture := NewMockCapture(gomock.NewController(t))
	capture.EXPECT().ApplySnapshot(gomock.Any(), gomock.Any(), uint64(2), spec, gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ common.ChangeFeedID, _ uint64, _ protocol.Spec, span protocol.Span, _ protocol.Scan) (uint64, error) {
		if span.RangeID != "interrupted" {
			return 0, protocol.Invalid("replayed acknowledged range")
		}
		return 1, nil
	}).Times(1)
	tasks.Epoch = 2
	c := Controller{Epoch: 2, Config: &protocol.Config{ApplyWorkers: 1}, Capture: capture}
	for range 2 {
		require.NoError(t, tasks.Init())
		all, err := tasks.List()
		require.NoError(t, err)
		require.NoError(t, c.applyRanges(t.Context(), tasks, all, spec, func(int) error { return nil }))
	}
	all, err := tasks.List()
	require.NoError(t, err)
	require.EqualValues(t, 10, all[0].Rows)
	require.EqualValues(t, 1, all[1].Rows)
}

func TestLocalSpecRecovery(t *testing.T) {
	for _, lost := range []string{"spec", "plan", "schema", "corrupt"} {
		t.Run(lost, func(t *testing.T) {
			objects := store.Local{Root: t.TempDir()}
			schema, err := objects.Put("schema", SchemaBundle{})
			require.NoError(t, err)
			plan, err := objects.Put("plan", protocol.Plan{})
			require.NoError(t, err)
			ref, err := objects.Put("spec", protocol.Spec{SchemaRef: schema})
			require.NoError(t, err)
			state := protocol.State{InputDigest: "frozen", TargetPreparationStarted: true, SpecRef: ref, PlanRef: plan, Applied: 1, Total: 2}
			if lost == "corrupt" {
				require.NoError(t, os.WriteFile(ref.URI, []byte("{}"), 0o600))
				_, err = localSpec(&state)
				require.Error(t, err)
				require.Equal(t, ref, state.SpecRef)
				return
			}
			require.NoError(t, os.Remove(filepath.Join(objects.Root, lost)))
			if lost == "schema" {
				done := state
				done.Applied = done.Total
				_, err = localSpec(&done)
				require.NoError(t, err)
				require.Equal(t, ref, done.SpecRef)
			}
			_, err = localSpec(&state)
			require.NoError(t, err)
			require.Empty(t, state.SpecRef)
			require.Empty(t, state.PlanRef)
			require.Zero(t, state.Applied)
			require.Zero(t, state.Total)
			require.True(t, state.TargetPreparationStarted)
			require.Equal(t, "frozen", state.InputDigest)
		})
	}
}
