// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package dispatcher

import (
	"testing"

	"github.com/pingcap/failpoint"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/stretchr/testify/require"
)

func TestCheckpointTsDoesNotCombineOldProgressAndNewResolved(t *testing.T) {
	for _, name := range []string{"noPreviousDML", "previousDMLFlushed"} {
		t.Run(name, func(t *testing.T) {
			d := &BasicDispatcher{tableProgress: NewTableProgress()}
			d.resolvedTs.Store(100)
			if name == "previousDMLFlushed" {
				previous := &commonEvent.DMLEvent{StartTs: 80, CommitTs: 100}
				d.tableProgress.Add(previous)
				previous.PostFlush()
			}
			pending := &commonEvent.DMLEvent{StartTs: 90, CommitTs: 101}
			injected := false
			const point = "github.com/pingcap/ticdc/downstreamadapter/dispatcher/afterReadTableProgress"
			require.NoError(t, failpoint.EnableCall(point, func(observed *BasicDispatcher) {
				if observed != d {
					return
				}
				injected = true
				// Model an event handler enqueueing DML and then publishing resolved ts
				// after the checkpoint reader has observed an empty progress list.
				d.tableProgress.Add(pending)
				d.resolvedTs.Store(800)
			}))
			t.Cleanup(func() { require.NoError(t, failpoint.Disable(point)) })
			checkpoint := d.GetCheckpointTs()
			if !injected {
				t.Skip("requires failpoint instrumentation")
			}
			require.Equal(t, uint64(100), checkpoint)
			require.NoError(t, failpoint.Disable(point))
			pending.PostFlush()
			require.Equal(t, uint64(800), d.GetCheckpointTs())
		})
	}
}

func TestBasicDispatcherStartTsConcurrentAccess(t *testing.T) {
	d := &BasicDispatcher{}
	const finalStartTs uint64 = 1000
	done := make(chan struct{})

	// Merge tasks update startTs while the event collector reads it.
	go func() {
		defer close(done)
		for ts := uint64(1); ts <= finalStartTs; ts++ {
			d.SetStartTs(ts)
		}
	}()

	for range finalStartTs {
		require.LessOrEqual(t, d.GetStartTs(), finalStartTs)
	}
	<-done

	require.Equal(t, finalStartTs, d.GetStartTs())
	require.Equal(t, finalStartTs, d.GetResolvedTs())
}
