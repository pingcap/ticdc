// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"fmt"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestMySQLTargetConflictAndRecovery(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	target := &mysqlTarget{db: db}
	bundle := bootstrap.SchemaBundle{SQL: &bootstrap.SQLSchema{
		Databases: []bootstrap.DatabaseSchema{{Name: "test", Query: "CREATE DATABASE IF NOT EXISTS `test`"}},
		Tables:    []bootstrap.TableSchema{{Schema: "test", Name: "a", Query: "CREATE TABLE `test`.`a` (id bigint primary key)"}, {Schema: "test", Name: "b", Query: "CREATE TABLE `test`.`b` (id bigint primary key)"}},
	}}
	exists := "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?)"
	mock.ExpectQuery(regexp.QuoteMeta(exists)).WithArgs("test", "a").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
	mock.ExpectQuery(regexp.QuoteMeta(exists)).WithArgs("test", "b").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
	require.ErrorContains(t, target.checkEmpty(context.Background(), bundle), "table already exists")
	// No CREATE happened before the conflict in the last selected table.
	require.NoError(t, mock.ExpectationsWereMet())
	mock.ExpectExec(regexp.QuoteMeta(bundle.SQL.Databases[0].Query)).WillReturnResult(sqlmock.NewResult(0, 0))
	for i, table := range bundle.SQL.Tables {
		// Simulate recovery after the first table was already created/written.
		mock.ExpectQuery(regexp.QuoteMeta(exists)).WithArgs("test", table.Name).WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(i == 0))
		if i != 0 {
			mock.ExpectExec(regexp.QuoteMeta(table.Query)).WillReturnResult(sqlmock.NewResult(0, 0))
		}
		mock.ExpectQuery(regexp.QuoteMeta("SHOW CREATE TABLE `test`.`" + table.Name + "`")).WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow(table.Name, table.Query))
	}
	require.NoError(t, target.prepare(context.Background(), bundle))
	require.NoError(t, mock.ExpectationsWereMet())
	mock.ExpectExec(regexp.QuoteMeta(bundle.SQL.Databases[0].Query)).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(regexp.QuoteMeta(exists)).WithArgs("test", "a").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(true))
	mock.ExpectQuery(regexp.QuoteMeta("SHOW CREATE TABLE `test`.`a`")).WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("a", "CREATE TABLE test.a (id int primary key)"))
	require.ErrorContains(t, target.prepare(context.Background(), bundle), "definition differs")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMySQLOutputAcknowledgesOnlyCommittedRows(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	job := h.DDL2Job("CREATE TABLE test.sql_ack(id int primary key, v varchar(20))")
	table := h.GetTableInfo(job)
	for _, failCommit := range []bool{false, true} {
		t.Run(fmt.Sprint(failCommit), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			cfg := mysql.New()
			cfg.IsTiDB, cfg.SafeMode = true, true
			cfg.MultiStmtEnable, cfg.CachePrepStmts = false, false
			cfg.DMLMaxRetry, cfg.MaxAllowedPacket = 1, 64<<20
			id := common.NewChangefeedID4Test("test", "sql_ack")
			stats := statistics.New(id, 0)
			defer stats.Close()
			writer := mysql.NewWriter(t.Context(), 0, db, cfg, id, stats, nil)
			defer writer.Close()
			output := &mysqlOutput{writer: writer}
			event := commonEvent.NewDMLEvent(common.NewDispatcherID(), table.TableName.TableID, 0, 42, table)
			event.Rows = chunk.NewChunkWithCapacity(table.GetFieldSlice(), 1)
			event.Rows.AppendInt64(0, 1)
			event.Rows.AppendString(1, "hello")
			event.Length, event.ApproximateSize = 1, 32
			event.RowTypes = []common.RowType{common.RowTypeInsert}
			acked := false
			event.AddPostFlushFunc(func() { acked = true })
			mock.ExpectBegin()
			mock.ExpectExec("REPLACE INTO").WithArgs(int64(1), "hello").WillReturnResult(sqlmock.NewResult(1, 1))
			if failCommit {
				mock.ExpectCommit().WillReturnError(fmt.Errorf("injected uncertain commit"))
			} else {
				mock.ExpectCommit()
			}
			err = output.Write(t.Context(), event)
			if failCommit {
				require.Error(t, err)
				require.False(t, acked)
			} else {
				require.NoError(t, err)
				require.True(t, acked)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
