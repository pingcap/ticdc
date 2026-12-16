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
			for _, r := range plan.Ranges {
				ex := protocol.Export{ProtocolVersion: 1, JobID: "j", SnapshotID: "s", SnapshotTS: 42, PlanDigest: ref.Digest, Range: r, AttemptID: "a"}
				export, err := objects.Put("export-"+r.RangeID, ex)
				require.NoError(t, err)
				require.NoError(t, tasks.Ready(r.RangeID, export))
			}
			capture := NewMockCapture(gomock.NewController(t))
			started := make(chan struct{}, 6)
			release := make(chan struct{})
			var active, peak atomic.Int32
			failure := protocol.Invalid("injected sink failure")
			capture.EXPECT().ApplySnapshot(gomock.Any(), gomock.Any(), uint64(1), spec, ref, gomock.Any()).DoAndReturn(func(ctx context.Context, _ common.ChangeFeedID, _ uint64, _ protocol.Spec, _ protocol.ObjectRef, ex protocol.Export) (uint64, error) {
				n := active.Add(1)
				defer active.Add(-1)
				for old := peak.Load(); n > old; old = peak.Load() {
					if peak.CompareAndSwap(old, n) {
						break
					}
				}
				started <- struct{}{}
				if fail && ex.Range.RangeID != "0" {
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
			done := make(chan error, 1)
			go func() {
				done <- c.applyRanges(ctx, tasks, spec, ref, func() (bool, error) { return true, nil }, func(int) error { return nil })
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
	for _, native := range []bool{true, false} {
		t.Run(fmt.Sprintf("native=%t", native), func(t *testing.T) {
			testControllerRecovery(t, native)
		})
	}
}

func testControllerRecovery(t *testing.T, native bool) {
	root := t.TempDir()
	binary := filepath.Join(root, "cse")
	script := `#!/usr/bin/env python3
import sys,json,pathlib
p=pathlib.Path(sys.argv[sys.argv.index('--task-spec')+1]);t=json.loads(p.read_text());s=t['spec']
if sys.argv[2]=='prepare':
    import hashlib
    assert s['backup_uri']=='s3://bucket/prefix/backup/20261201/120000.meta'
    assert s['keyspace_id']==7 and t['keyspace_name']=='tenant'
    assert '--file-memory-limit-mib' not in sys.argv
    pathlib.Path(sys.argv[0]+'.prepared').touch(exist_ok=False)
    (p.parent/'manifest.pb').write_bytes(b'packed')
    result=dict(snapshot_ts=42,keyspace_id=7,source_digest='a'*64,backup_digest=hashlib.sha256(b'packed').hexdigest())
    (p.parent/'prepared.json').write_text(json.dumps(result))
    sys.exit(0)
if 'prepared_dir' in s:
    assert (pathlib.Path(s['prepared_dir'])/'manifest.pb').read_bytes()==b'packed'
if sys.argv[2]!='plan': raise RuntimeError('must not materialize empty plan')
plan={k:s[k] for k in ('protocol_version','job_id','snapshot_id','snapshot_ts')};plan['ranges']=[]
(pathlib.Path(t['output_dir'])/'plan.json').write_text(json.dumps(plan))
`
	require.NoError(t, os.WriteFile(binary, []byte(script), 0o700))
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
	capture.EXPECT().AbortSnapshot(id).Times(1)
	c := Controller{ID: id, Epoch: 1, TS: 42, Config: &protocol.Config{BackupURI: "existing-backup", BackupDigest: protocol.Digest(nil)}, ArtifactDir: root, CSEBinary: binary, Repository: repo, Capture: capture, Freeze: func() (SchemaBundle, []protocol.Span, error) { return SchemaBundle{SnapshotTS: 42}, nil, nil }}
	if native {
		c.Keyspace = 7
		c.Config = &protocol.Config{BackupURI: "s3://bucket/prefix/backup/20261201/120000.meta"}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.ErrorContains(t, c.Run(ctx), "commit interrupted")
	require.Equal(t, "DRAINING", saved.Phase)
	var spec protocol.Spec
	require.NoError(t, protocol.Read(saved.SpecRef, &spec))
	if native {
		require.FileExists(t, filepath.Join(spec.PreparedDir, "manifest.pb"))
		require.Equal(t, protocol.Digest([]byte("packed")), spec.BackupDigest)
		require.Empty(t, c.Config.BackupDigest)
	} else {
		require.Empty(t, spec.PreparedDir)
		require.NoFileExists(t, binary+".prepared")
	}
	require.NoError(t, c.Run(ctx))
	require.Equal(t, "SNAPSHOT_COMMITTED", saved.Phase)
	if native {
		require.NoDirExists(t, spec.PreparedDir)
	}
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
	exports := make([]protocol.ObjectRef, 3)
	for i, span := range plan.Ranges {
		exports[i], err = objects.Put("export-"+span.RangeID, protocol.Export{ProtocolVersion: 1, JobID: spec.JobID, SnapshotID: "s", SnapshotTS: 42, PlanDigest: ref.Digest, Range: span, AttemptID: "a"})
		require.NoError(t, err)
		if i < 2 {
			require.NoError(t, tasks.Ready(span.RangeID, exports[i]))
		}
	}
	releaseSlow := make(chan struct{})
	fastDone, lateStarted := make(chan struct{}), make(chan struct{})
	capture := NewMockCapture(gomock.NewController(t))
	capture.EXPECT().ApplySnapshot(gomock.Any(), gomock.Any(), uint64(1), spec, ref, gomock.Any()).DoAndReturn(func(ctx context.Context, _ common.ChangeFeedID, _ uint64, _ protocol.Spec, _ protocol.ObjectRef, ex protocol.Export) (uint64, error) {
		switch ex.Range.RangeID {
		case "0":
			select {
			case <-releaseSlow:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		case "1":
			close(fastDone)
		case "2":
			close(lateStarted)
		}
		return 0, nil
	}).Times(3)
	c := Controller{Epoch: 1, Config: &protocol.Config{ApplyWorkers: 2}, Capture: capture}
	done := make(chan error, 1)
	go func() {
		done <- c.applyRanges(ctx, tasks, spec, ref, func() (bool, error) {
			select {
			case <-fastDone:
				return true, tasks.Ready("2", exports[2])
			default:
				return false, nil
			}
		}, func(int) error { return nil })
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
		PrepareTarget: func(context.Context, SchemaBundle) error {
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

func TestRepackChecksOriginalBackupBeforeDDL(t *testing.T) {
	root := t.TempDir()
	binary := filepath.Join(root, "cse")
	script := `#!/usr/bin/env python3
import hashlib,json,pathlib,sys
p = pathlib.Path(sys.argv[sys.argv.index('--task-spec')+1])
assert sys.argv[2]=='prepare'
b = p.parent.name.encode()
(p.parent/'manifest.pb').write_bytes(b)
result = dict(snapshot_ts=42,keyspace_id=7,source_digest=hashlib.sha256(pathlib.Path(sys.argv[0]+'.source').read_bytes()).hexdigest(),backup_digest=hashlib.sha256(b).hexdigest())
(p.parent/'prepared.json').write_text(json.dumps(result))
`
	require.NoError(t, os.WriteFile(binary, []byte(script), 0o700))
	ctrl := gomock.NewController(t)
	repo := NewMockRepository(ctrl)
	capture := NewMockCapture(ctrl)
	id := common.NewChangeFeedIDWithName("repack", "tenant")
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
		ID: id, Epoch: 1, TS: 42, Keyspace: 7, Config: &protocol.Config{BackupURI: "s3://bucket/prefix/backup/20261201/120000.meta"}, CSEBinary: binary, Repository: repo, Capture: capture,
		Freeze:        func() (SchemaBundle, []protocol.Span, error) { return SchemaBundle{SnapshotTS: 42}, nil, nil },
		CheckTarget:   func(context.Context, SchemaBundle) error { return protocol.Invalid("preflight reached") },
		PrepareTarget: func(context.Context, SchemaBundle) error { t.Fatal("unexpected DDL"); return nil },
	}
	for _, source := range []string{"original", "original", "changed"} {
		require.NoError(t, os.WriteFile(binary+".source", []byte(source), 0o600))
		c.ArtifactDir = t.TempDir()
		if source == "changed" {
			require.ErrorContains(t, c.Run(t.Context()), "frozen snapshot input changed")
		} else {
			require.ErrorContains(t, c.Run(t.Context()), "preflight reached")
		}
	}
}
