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
	"fmt"
	"testing"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

func TestDispatcherTargetTsDML(t *testing.T) {
	// Include a logical TSO component to test the full timestamp boundary.
	const targetTs uint64 = 100<<18 | 7
	for _, mode := range []string{"normal", "redo"} {
		for _, tc := range []struct {
			name   string
			target uint64
		}{{"unlimited", 0}, {"bounded", targetTs}} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				testSink := newDispatcherTestSink(t, common.MysqlSinkType)
				var d Dispatcher
				var basic *BasicDispatcher
				if mode == "normal" {
					normal := newDispatcherForTest(testSink.Sink(), getUncompleteTableSpan())
					d, basic = normal, normal.BasicDispatcher
				} else {
					redo := newRedoDispatcherForTest(testSink.Sink(), getUncompleteTableSpan(), 0, 0)
					d, basic = redo, redo.BasicDispatcher
				}
				t.Cleanup(d.Remove)
				t.Cleanup(basic.sharedInfo.Close)
				basic.sharedInfo.targetTs = tc.target
				dmls := []*commonEvent.DMLEvent{
					{StartTs: 1, CommitTs: targetTs - 1, Length: 1, TableInfo: &common.TableInfo{}},
					{StartTs: 2, CommitTs: targetTs, Length: 1, TableInfo: &common.TableInfo{}},
					{StartTs: 3, CommitTs: targetTs + 1, Length: 1, TableInfo: &common.TableInfo{}},
				}
				resolved := commonEvent.NewResolvedEvent(targetTs+10, d.GetId(), 1)
				input := []DispatcherEvent{{Event: dmls[0]}, {Event: dmls[1]}, {Event: dmls[2]}, {Event: resolved}}
				wakes := 0
				require.True(t, d.HandleEvents(input, func() { wakes++ }))
				expectedResolved := resolved.ResolvedTs
				expectedDMLs := dmls
				if tc.target != 0 {
					expectedResolved = tc.target
					expectedDMLs = dmls[:2]
				}
				require.Equal(t, expectedDMLs, testSink.GetDMLs())
				require.Equal(t, expectedResolved, d.GetResolvedTs())
				require.Equal(t, targetTs-2, d.GetCheckpointTs(), "unflushed writes must still block completion")
				require.Zero(t, wakes)
				// Filtering must not rewrite caller-owned timestamps or data events.
				require.Equal(t, resolved, input[3].Event)
				require.Equal(t, targetTs+1, dmls[2].CommitTs)
				testSink.FlushDMLs()
				require.Equal(t, 1, wakes)
				require.Equal(t, expectedResolved, d.GetCheckpointTs())
			})
		}
	}
}

func TestDispatcherTargetTsDropsBlockEvents(t *testing.T) {
	const targetTs uint64 = 100
	for _, mode := range []string{"normal", "redo"} {
		for _, tc := range []struct {
			name string
			span *heartbeatpb.TableSpan
		}{{"table", getUncompleteTableSpan()}, {"tableTrigger", common.KeyspaceDDLSpan(0)}} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				testSink := newDispatcherTestSink(t, common.MysqlSinkType)
				testSink.SetWriteBlockEventHook(func(commonEvent.BlockEvent) error {
					t.Error("an event beyond target-ts reached the sink")
					return nil
				})
				var d Dispatcher
				var basic *BasicDispatcher
				if mode == "normal" {
					normal := newDispatcherForTest(testSink.Sink(), tc.span)
					d, basic = normal, normal.BasicDispatcher
				} else {
					redo := newRedoDispatcherForTest(testSink.Sink(), tc.span, 0, 0)
					d, basic = redo, redo.BasicDispatcher
				}
				t.Cleanup(d.Remove)
				t.Cleanup(basic.sharedInfo.Close)
				basic.sharedInfo.targetTs = targetTs
				for _, event := range []commonEvent.Event{
					newAddTableDDL(targetTs+1, 2),
					&commonEvent.DDLEvent{Type: byte(model.ActionRenameTable), FinishedTs: targetTs + 1, Err: "beyond target"},
					commonEvent.NewSyncPointEvent(d.GetId(), targetTs+1, 1, 1),
				} {
					require.False(t, d.HandleEvents([]DispatcherEvent{{Event: event}}, func() {
						t.Error("discarding an event must not require an asynchronous wake")
					}))
				}
				require.Empty(t, basic.sharedInfo.errCh)
				require.True(t, basic.tableProgress.Empty())
				require.Nil(t, d.GetBlockEventStatus())
				require.Zero(t, basic.sharedInfo.blockStatusBuffer.Len())
				// A successful scan still confirms progress after the skipped DDLs.
				require.False(t, d.HandleEvents([]DispatcherEvent{{Event: commonEvent.NewResolvedEvent(targetTs+10, d.GetId(), 1)}}, func() {}))
				require.Equal(t, targetTs, d.GetCheckpointTs())
				// An error at T must still be handled, rather than silently skipped.
				require.True(t, d.HandleEvents([]DispatcherEvent{{Event: &commonEvent.DDLEvent{
					Type: byte(model.ActionRenameTable), FinishedTs: targetTs, Err: "at target",
				}}}, func() {}))
				require.Len(t, basic.sharedInfo.errCh, 1)
			})
		}
	}
}

func TestDispatcherTargetTsScanError(t *testing.T) {
	for _, mode := range []string{"normal", "normalWithRedo", "redo"} {
		for _, targetTs := range []uint64{0, 100} {
			t.Run(mode+"/target="+fmt.Sprint(targetTs), func(t *testing.T) {
				testSink := newDispatcherTestSink(t, common.MysqlSinkType)
				var d Dispatcher
				var basic *BasicDispatcher
				if mode == "redo" {
					redo := newRedoDispatcherForTest(testSink.Sink(), getUncompleteTableSpan(), 0, 0)
					d, basic = redo, redo.BasicDispatcher
				} else {
					normal := newDispatcherForTest(testSink.Sink(), getUncompleteTableSpan())
					normal.redoEnable = mode == "normalWithRedo"
					normal.redoGlobalTs.Store(80)
					d, basic = normal, normal.BasicDispatcher
				}
				t.Cleanup(d.Remove)
				t.Cleanup(basic.sharedInfo.Close)
				basic.sharedInfo.targetTs = targetTs
				basic.resolvedTs.Store(80)
				// The failing scan contains an invalid event at 90, but its
				// error envelope is stamped with the interval's upper bound 120.
				ddl := &commonEvent.DDLEvent{
					Version: commonEvent.DDLEventVersion1, FinishedTs: 120,
					Err: errors.WrapChangefeedUnretryableErr(errors.ErrInvalidReplicaConfig.GenWithStackByArgs("invalid DDL at 90")).Error(),
				}
				require.True(t, d.HandleEvents([]DispatcherEvent{{Event: ddl}}, func() { t.Error("unexpected wake") }))
				require.Len(t, basic.sharedInfo.errCh, 1)
				err := <-basic.sharedInfo.errCh
				require.ErrorContains(t, err, "invalid DDL at 90")
				require.True(t, errors.ShouldFailChangefeed(err))
				require.Equal(t, uint64(80), d.GetCheckpointTs(), "a scan failure cannot prove target progress")
				require.True(t, basic.tableProgress.Empty())
				require.Empty(t, testSink.GetDMLs())
				if normal, ok := d.(*EventDispatcher); ok {
					require.Empty(t, normal.cacheEvents.events)
					require.Zero(t, normal.cacheEvents.requiredTs.Load())
				}
			})
		}
	}
}

func TestDispatcherTargetTsRedoWait(t *testing.T) {
	const targetTs uint64 = 100
	testSink := newDispatcherTestSink(t, common.MysqlSinkType)
	d := newDispatcherForTest(testSink.Sink(), getUncompleteTableSpan())
	t.Cleanup(d.Remove)
	t.Cleanup(d.sharedInfo.Close)
	d.sharedInfo.targetTs = targetTs
	d.redoEnable = true
	d.redoGlobalTs.Store(targetTs - 1)
	dml := &commonEvent.DMLEvent{StartTs: 1, CommitTs: targetTs, Length: 1, TableInfo: &common.TableInfo{}}
	input := []DispatcherEvent{
		{Event: dml},
		{Event: &commonEvent.DMLEvent{CommitTs: targetTs + 1, Length: 1}},
		{Event: commonEvent.NewResolvedEvent(targetTs+10, d.id, 1)},
	}
	wakes := 0
	require.True(t, d.HandleEvents(input, func() { wakes++ }))
	require.Equal(t, targetTs, d.cacheEvents.requiredTs.Load())
	require.True(t, d.ShouldPauseScan())
	require.Empty(t, testSink.GetDMLs())
	d.redoGlobalTs.Store(targetTs)
	d.HandleCacheEvents()
	require.False(t, d.ShouldPauseScan())
	require.Empty(t, d.cacheEvents.events)
	require.Equal(t, []*commonEvent.DMLEvent{dml}, testSink.GetDMLs())
	require.Equal(t, targetTs-1, d.GetCheckpointTs())
	testSink.FlushDMLs()
	require.Equal(t, targetTs, d.GetCheckpointTs())
	require.Equal(t, 1, wakes)

	// An all-discarded batch must not block, even with redo progress far behind.
	d.redoGlobalTs.Store(0)
	require.False(t, d.HandleEvents(input[1:2], func() { t.Error("unexpected wake") }))
	require.False(t, d.ShouldPauseScan())
	require.Empty(t, d.cacheEvents.events)
	d.redoGlobalTs.Store(targetTs)
	for range 3 {
		require.False(t, d.HandleEvents(input[1:], func() { t.Error("unexpected wake") }))
		require.Equal(t, targetTs, d.GetCheckpointTs())
	}
}

func TestDispatcherTargetTsAtStart(t *testing.T) {
	testSink := newDispatcherTestSink(t, common.MysqlSinkType)
	d := newDispatcherForTest(testSink.Sink(), getUncompleteTableSpan())
	t.Cleanup(d.Remove)
	t.Cleanup(d.sharedInfo.Close)
	d.SetStartTs(100)
	d.sharedInfo.targetTs = 100
	require.False(t, d.HandleEvents([]DispatcherEvent{
		{Event: commonEvent.NewResolvedEvent(101, d.id, 1)},
	}, func() { t.Error("unexpected wake") }))
	require.Equal(t, uint64(100), d.GetCheckpointTs())
	require.Equal(t, heartbeatpb.ComponentState_Working, d.GetComponentStatus())
}
