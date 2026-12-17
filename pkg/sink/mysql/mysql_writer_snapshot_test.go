// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package mysql

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestSnapshotPreparedSessionCache(t *testing.T) {
	w, db, mock := newTestMysqlWriter(t)
	defer db.Close()
	w.EnableSnapshotMode(nil)
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	dmls := &preparedDMLs{sqls: []string{"REPLACE INTO t VALUES (?)"}, values: [][]any{{int64(1)}}, rowTypes: []common.RowType{common.RowTypeInsert}}
	mock.ExpectExec("SET SESSION autocommit = 1").WillReturnResult(sqlmock.NewResult(0, 0))
	prep := mock.ExpectPrepare(dmls.sqls[0])
	prep.ExpectExec().WithArgs(int64(1)).WillReturnResult(sqlmock.NewResult(0, 1))
	prep.ExpectExec().WithArgs(int64(2)).WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, w.snapshotExecute(conn, dmls, time.Second))
	dmls.values[0][0] = int64(2)
	require.NoError(t, w.snapshotExecute(conn, dmls, time.Second))
	dmls.values[0][0] = int64(1)
	require.Len(t, w.snapshotSQL.statements, 1)
	require.NoError(t, conn.Close())
	// A new session cannot reuse a statement bound to the old sql.Conn.
	next, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer next.Close()
	mock.ExpectExec("SET SESSION autocommit = 1").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectPrepare(dmls.sqls[0]).ExpectExec().WithArgs(int64(1)).WillReturnResult(sqlmock.NewResult(0, 1))
	require.NoError(t, w.snapshotExecute(next, dmls, time.Second))
	for i := range snapshotStatementCacheSize + 2 {
		dmls.sqls[0] = fmt.Sprintf("REPLACE INTO t%d VALUES (?)", i)
		mock.ExpectPrepare(dmls.sqls[0]).ExpectExec().WithArgs(int64(1)).WillReturnResult(sqlmock.NewResult(0, 1))
		require.NoError(t, w.snapshotExecute(next, dmls, time.Second))
		require.LessOrEqual(t, len(w.snapshotSQL.statements), snapshotStatementCacheSize)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestSnapshotPreparedWideTableParameterLimit(t *testing.T) {
	w, db, _ := newTestMysqlWriter(t)
	defer db.Close()
	h := commonEvent.NewEventTestHelper(t)
	defer h.Close()
	fields := []string{"id bigint primary key"}
	for i := 1; i < 100; i++ {
		fields = append(fields, fmt.Sprintf("c%d bigint", i))
	}
	fields = append(fields, "g bigint as (id+1) virtual")
	job := h.DDL2Job("create table test.snapshot_wide(" + strings.Join(fields, ",") + ")")
	table := h.GetTableInfo(job)
	event := commonEvent.NewDMLEvent(common.NewDispatcherID(), table.TableName.TableID, 0, 42, table)
	event.Rows = chunk.NewChunkWithCapacity(table.GetFieldSlice(), 1024)
	for i := range 1024 {
		for j := range table.GetColumns() {
			event.Rows.AppendInt64(j, int64(i+j))
		}
		event.RowTypes = append(event.RowTypes, common.RowTypeInsert)
	}
	event.Length = 1024
	w.cfg.MaxTxnRow = 1024
	w.cfg.SafeMode = true
	w.EnableSnapshotMode(nil)
	dmls, err := w.prepareDMLs([]*commonEvent.DMLEvent{event})
	require.NoError(t, err)
	defer putPreparedDMLs(dmls)
	require.Len(t, dmls.sqls, 2)
	total := 0
	for i, args := range dmls.values {
		require.LessOrEqual(t, len(args), 60000)
		require.Equal(t, len(args), strings.Count(dmls.sqls[i], "?"))
		total += len(args)
	}
	require.Equal(t, 1024*100, total)
}
