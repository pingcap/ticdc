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

package eventcollector

import (
	"testing"

	"github.com/pingcap/ticdc/downstreamadapter/dispatcher"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	cdcfilter "github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/node"
	"github.com/pingcap/ticdc/pkg/routing"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestTargetTsBeforeTableRouting(t *testing.T) {
	for _, tc := range []struct {
		name     string
		targetTs uint64
		ddlTs    uint64
		wantErr  bool
	}{
		{name: "unbounded", ddlTs: 101, wantErr: true},
		{name: "before target", targetTs: 100, ddlTs: 99, wantErr: true},
		{name: "at target", targetTs: 100, ddlTs: 100, wantErr: true},
		{name: "after target", targetTs: 100, ddlTs: 101},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMockDispatcher(common.NewDispatcherID(), 80)
			mock.targetTs = tc.targetTs
			var err error
			mock.router, err = routing.NewRouter(mock.changefeedID, false, []*config.DispatchRule{
				{Matcher: []string{"test.*"}, TargetSchema: "destination"},
			})
			require.NoError(t, err)
			var routingErr error
			mock.handleError = func(err error) { routingErr = err }
			stat := newDispatcherStatForTest(mock, nil)
			stat.currentEpoch.Store(newDispatcherEpochState(10, 1, 80))
			markSessionReceiving(stat.session, node.ID("service1"))
			ddl := &commonEvent.DDLEvent{
				Type: byte(cdcfilter.ActionAddFullTextIndex), SchemaName: "test", TableName: "t",
				Epoch: 10, Seq: 2, FinishedTs: tc.ddlTs,
			}
			require.False(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{
				dispatcher.NewDispatcherEvent(createNodeID("service1"), ddl),
			}))
			if tc.wantErr {
				require.True(t, errors.ErrTableRoutingFailed.Equal(routingErr))
			} else {
				require.NoError(t, routingErr)
			}
			require.Equal(t, uint64(2), stat.loadCurrentEpochState().lastEventSeq.Load())
			require.Empty(t, mock.events)
		})
	}
}

func TestTargetTsRetainsSchemaAndResolved(t *testing.T) {
	mock := newMockDispatcher(common.NewDispatcherID(), 80)
	mock.targetTs = 100
	mock.tableSpan = &heartbeatpb.TableSpan{TableID: 1}
	mock.handleEvents = func([]dispatcher.DispatcherEvent, func()) bool { return false }
	stat := newDispatcherStatForTest(mock, nil)
	stat.currentEpoch.Store(newDispatcherEpochState(10, 1, 80))
	markSessionReceiving(stat.session, node.ID("service1"))
	before := &common.TableInfo{TableName: common.TableName{TableID: 1}}
	after := &common.TableInfo{TableName: common.TableName{TableID: 1}}
	stat.tableInfo.Store(before)
	stat.tableInfoVersion.Store(80)
	ddl := &commonEvent.DDLEvent{
		Type: byte(model.ActionAddColumn), Epoch: 10, Seq: 2, FinishedTs: 101, TableInfo: after,
		TableStateChange: &commonEvent.TableStateChange{PhysicalTableID: 1, Kind: commonEvent.TableStateUpdated},
	}
	from := createNodeID("service1")
	require.False(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(from, ddl)}))
	require.Same(t, before, stat.tableInfo.Load())
	require.Equal(t, uint64(80), stat.tableInfoVersion.Load())
	// No schema-dependent decoding is allowed for rows after the skipped DDL.
	batch := &commonEvent.BatchDMLEvent{DMLEvents: []*commonEvent.DMLEvent{
		{Epoch: 10, Seq: 3, CommitTs: 102}, {Epoch: 10, Seq: 4, CommitTs: 103},
	}}
	require.False(t, stat.handleBatchDataEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(from, batch)}))
	require.Nil(t, batch.Rows)
	require.False(t, stat.handleBatchDataEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(from,
		&commonEvent.DMLEvent{Epoch: 10, Seq: 5, CommitTs: 104})}))
	require.False(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(from,
		commonEvent.NewSyncPointEvent(mock.id, 105, 6, 10))}))
	require.Empty(t, mock.events)
	resolved := commonEvent.NewResolvedEvent(120, mock.id, 10)
	resolved.Seq = 6
	require.False(t, stat.handleBatchDataEvents([]dispatcher.DispatcherEvent{dispatcher.NewDispatcherEvent(from, resolved)}))
	require.Len(t, mock.events, 1)
	require.Equal(t, resolved, mock.events[0].Event)
	require.Equal(t, uint64(6), stat.loadCurrentEpochState().lastEventSeq.Load())
	require.Equal(t, uint64(80), stat.lastEventCommitTs.Load())
}

func TestTargetTsMixedDMLBatch(t *testing.T) {
	mock := newMockDispatcher(common.NewDispatcherID(), 80)
	mock.targetTs = 100
	mock.handleEvents = func([]dispatcher.DispatcherEvent, func()) bool { return false }
	stat := newDispatcherStatForTest(mock, nil)
	stat.currentEpoch.Store(newDispatcherEpochState(10, 1, 80))
	markSessionReceiving(stat.session, node.ID("service1"))
	stat.tableInfo.Store(&common.TableInfo{})
	batch := &commonEvent.BatchDMLEvent{Rows: chunk.NewEmptyChunk(nil), DMLEvents: []*commonEvent.DMLEvent{
		{Epoch: 10, Seq: 2, CommitTs: 99}, {Epoch: 10, Seq: 3, CommitTs: 100}, {Epoch: 10, Seq: 4, CommitTs: 101},
	}}
	resolved := commonEvent.NewResolvedEvent(120, mock.id, 10)
	resolved.Seq = 4
	from := createNodeID("service1")
	require.False(t, stat.handleBatchDataEvents([]dispatcher.DispatcherEvent{
		dispatcher.NewDispatcherEvent(from, batch), dispatcher.NewDispatcherEvent(from, resolved),
	}))
	require.Len(t, mock.events, 3)
	require.Same(t, batch.DMLEvents[0], mock.events[0].Event)
	require.Same(t, batch.DMLEvents[1], mock.events[1].Event)
	require.Equal(t, resolved, mock.events[2].Event)
	require.Equal(t, uint64(100), stat.lastEventCommitTs.Load())
	require.Equal(t, uint64(4), stat.loadCurrentEpochState().lastEventSeq.Load())
}

func TestTargetTsPreservesProtocolChecks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		epoch uint64
		seq   uint64
		reset bool
	}{
		{name: "stale epoch", epoch: 9, seq: 2},
		{name: "sequence gap", epoch: 10, seq: 3, reset: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMockDispatcher(common.NewDispatcherID(), 80)
			mock.targetTs = 100
			stat := newDispatcherStatForTest(mock, nil)
			stat.currentEpoch.Store(newDispatcherEpochState(10, 1, 80))
			markSessionReceiving(stat.session, node.ID("service1"))
			require.False(t, stat.handleSingleDataEvents([]dispatcher.DispatcherEvent{
				dispatcher.NewDispatcherEvent(createNodeID("service1"), &commonEvent.DDLEvent{
					Epoch: tc.epoch, Seq: tc.seq, FinishedTs: 120,
				}),
			}))
			state := stat.loadCurrentEpochState()
			if tc.reset {
				require.Equal(t, uint64(11), state.epoch)
				require.Zero(t, state.lastEventSeq.Load())
			} else {
				require.Equal(t, uint64(10), state.epoch)
				require.Equal(t, uint64(1), state.lastEventSeq.Load())
			}
			require.Empty(t, mock.events)
		})
	}
}
