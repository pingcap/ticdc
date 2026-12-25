// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package store

import (
	"sync"
	"testing"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
)

func TestCASAndTaskRecovery(t *testing.T) {
	s := Local{Root: t.TempDir()}
	ok, e := s.CAS("counter", "", 0)
	require.NoError(t, e)
	require.True(t, ok)
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for {
				var n int
				v, e := s.Read("counter", &n)
				if e != nil {
					t.Error(e)
					return
				}
				ok, e := s.CAS("counter", v, n+1)
				if e != nil {
					t.Error(e)
					return
				}
				if ok {
					return
				}
			}
		})
	}
	wg.Wait()
	var n int
	_, e = s.Read("counter", &n)
	require.NoError(t, e)
	require.Equal(t, 16, n)
	plan := protocol.Plan{Ranges: []protocol.Span{{RangeID: "r0"}, {RangeID: "empty"}}}
	tasks := Tasks{Objects: s, Job: "job", Digest: "plan", Epoch: 1, Plan: plan}
	require.NoError(t, tasks.Init())
	first, e := tasks.Assign("r0")
	require.NoError(t, e)
	next := tasks
	next.Epoch = 2
	require.NoError(t, next.Init())
	require.Error(t, tasks.Commit("r0", first.Lease, 5))
	second, e := next.Assign("r0")
	require.NoError(t, e)
	require.Greater(t, second.Lease, first.Lease)
	require.Error(t, next.Commit("r0", first.Lease, 5))
	require.NoError(t, next.Commit("r0", second.Lease, 5))
	empty, e := next.Assign("empty")
	require.NoError(t, e)
	require.NoError(t, next.Commit("empty", empty.Lease, 0))
	require.NoError(t, next.Init())
	all, e := next.List()
	require.NoError(t, e)
	require.Equal(t, "APPLIED", all[0].State)
	require.Equal(t, "APPLIED", all[1].State)
}

func TestSnapshotRecoveryChecksPlanCoverage(t *testing.T) {
	for _, changed := range []string{"short", "long", "different"} {
		t.Run(changed, func(t *testing.T) {
			tasks := Tasks{
				Objects: Local{Root: t.TempDir()}, Job: "j", Digest: "p", Epoch: 1,
				Plan: protocol.Plan{Ranges: []protocol.Span{{RangeID: "a"}, {RangeID: "b"}}},
			}
			require.NoError(t, tasks.Init())
			var page Page
			version, err := tasks.Objects.Read(tasks.key(0), &page)
			require.NoError(t, err)
			require.Equal(t, "READY", page.Tasks[0].State)
			switch changed {
			case "short":
				page.Tasks = page.Tasks[:1]
			case "long":
				page.Tasks = append(page.Tasks, Task{})
			case "different":
				page.Tasks[0].Range.End = []byte("z")
			}
			ok, err := tasks.Objects.CAS(tasks.key(0), version, page)
			require.NoError(t, err)
			require.True(t, ok)
			_, err = tasks.List()
			require.Error(t, err)
			require.Error(t, tasks.Init())
		})
	}
}
