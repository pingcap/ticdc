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

package dispatchermanager

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/downstreamadapter/sink/mysql"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	mysqlconfig "github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/stretchr/testify/require"
)

func TestDispatcherRecoveryTargetTs(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		start, ddl, target           int64
		finished, syncpoint, refused bool
	}{
		{name: "finished at target", start: 80, ddl: 100, target: 100, finished: true},
		{name: "finished beyond target", start: 80, ddl: 101, target: 100, finished: true, refused: true},
		{name: "unfinished at target", start: 80, ddl: 100, target: 100},
		{name: "unfinished beyond target", start: 80, ddl: 101, target: 100, refused: true},
		{name: "unfinished syncpoint at target", start: 80, ddl: 100, target: 100, syncpoint: true},
		{name: "unbounded", start: 80, ddl: 101, finished: true},
		{name: "candidate beyond target", start: 101, target: 100, refused: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := createTestManager(t)
			manager.config.TargetTS = uint64(tc.target)
			db, sqlMock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			cfg := mysqlconfig.New()
			cfg.EnableDDLTs = true
			cfg.WorkerCount = 1
			sink := mysql.NewMySQLSink(context.Background(), manager.changefeedID, cfg, db, false, false, time.Minute, 0)
			manager.sink = sink
			t.Cleanup(func() {
				sink.Close()
				require.NoError(t, sqlMock.ExpectationsWereMet())
			})
			rows := sqlmock.NewRows([]string{"table_id", "ddl_ts", "finished", "is_syncpoint"})
			if tc.ddl != 0 {
				rows.AddRow(1, tc.ddl, tc.finished, tc.syncpoint)
			}
			sqlMock.ExpectQuery("SELECT table_id, ddl_ts, finished, is_syncpoint FROM tidb_cdc.ddl_ts_v1 " +
				"WHERE (ticdc_cluster_id, changefeed, table_id) IN (('default', 'default/test', 1), " +
				"('default', 'default/test', -1))").WillReturnRows(rows)
			sqlMock.ExpectClose()
			if tc.refused {
				id := common.NewDispatcherID()
				err = manager.newEventDispatchers(map[common.DispatcherID]dispatcherCreateInfo{
					id: {ID: id, TableSpan: &heartbeatpb.TableSpan{TableID: 1}, StartTs: uint64(tc.start)},
				}, false)
				require.Error(t, err)
				require.True(t, errors.ErrTargetTsBeforeStartTs.Equal(errors.Cause(err)))
				_, created := manager.dispatcherMap.Get(id)
				require.False(t, created, "invalid recovery must not leave an Initializing dispatcher")
				require.Empty(t, manager.sharedInfo.GetStatusesChan())
			} else {
				start, _, skipDML, durable, err := manager.getTableRecoveryInfoFromMysqlSink([]int64{1}, []int64{tc.start}, false)
				require.NoError(t, err)
				expected := tc.ddl
				if !tc.finished && !tc.syncpoint {
					expected--
				}
				require.Equal(t, []int64{max(tc.start, expected)}, start)
				require.Equal(t, []int64{expected}, durable)
				require.Equal(t, []bool{!tc.finished && !tc.syncpoint}, skipDML)
			}
		})
	}
}

func TestDispatcherHeartbeatCarriesRecoveryDDLTs(t *testing.T) {
	manager := createTestManager(t)
	id := common.NewDispatcherID()
	d := createTestDispatcher(t, manager, id, 1, nil, nil)
	d.SetStartTs(100)
	d.SetRecoveryDDLTs(100)
	d.SetComponentStatus(heartbeatpb.ComponentState_Working)
	status, _, _ := getDispatcherStatus(id, d, true)
	require.Equal(t, uint64(100), status.CheckpointTs)
	require.Equal(t, uint64(100), status.RecoveryDdlTs)
}
