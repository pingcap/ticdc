// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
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
	dbDDL := regexp.QuoteMeta(bundle.SQL.Databases[0].Query)
	identity := regexp.QuoteMeta("SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema = ? AND table_name = ?")
	state := &protocol.State{TargetPreparationStarted: true}
	save := func() error { return nil }
	mock.ExpectExec(dbDDL).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(regexp.QuoteMeta(bundle.SQL.Tables[0].Query)).WillReturnError(fmt.Errorf("concurrent creator"))
	require.ErrorContains(t, target.prepare(t.Context(), bundle, state, save), "DDL failed")
	require.Zero(t, state.PreparedTables)
	for _, resume := range []bool{false, true} {
		mock.ExpectExec(dbDDL).WillReturnResult(sqlmock.NewResult(0, 0))
		for i, table := range bundle.SQL.Tables {
			if !resume {
				mock.ExpectExec(regexp.QuoteMeta(table.Query)).WillReturnResult(sqlmock.NewResult(0, 0))
			}
			mock.ExpectQuery(identity).WithArgs("test", table.Name).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(i + 1))
			mock.ExpectQuery(regexp.QuoteMeta("SHOW CREATE TABLE `test`.`" + table.Name + "`")).WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow(table.Name, table.Query))
		}
		require.NoError(t, target.prepare(t.Context(), bundle, state, save))
		require.Equal(t, 2, state.PreparedTables)
	}
	mock.ExpectExec(dbDDL).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(identity).WithArgs("test", "a").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
	mock.ExpectQuery(regexp.QuoteMeta("SHOW CREATE TABLE `test`.`a`")).WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow("a", bundle.SQL.Tables[0].Query))
	mock.ExpectQuery(identity).WithArgs("test", "b").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(3))
	require.ErrorContains(t, target.prepare(t.Context(), bundle, state, save), "identity changed")
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestMySQLOutputPipeline(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	job := h.DDL2Job("CREATE TABLE test.sql_ack(id int primary key, v varchar(20))")
	table := h.GetTableInfo(job)
	for _, scenario := range []string{"merge", "no prepare", "multi statement success", "statement failure", "commit failure", "range boundary", "cancel executing"} {
		t.Run(scenario, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			cfg := mysql.New()
			cfg.CachePrepStmts = scenario != "no prepare"
			cfg.IsTiDB, cfg.SafeMode, cfg.BatchDMLEnable = true, true, true
			cfg.DMLMaxRetry, cfg.MaxAllowedPacket, cfg.MaxTxnRow = 1, 64<<20, 1024
			if scenario == "commit failure" || scenario == "statement failure" || scenario == "multi statement success" {
				cfg.MaxTxnRow = 1
			}
			id := common.NewChangefeedID4Test("test", "sql_ack")
			stats := statistics.New(id, 0)
			defer stats.Close()
			sqlCtx, sqlCancel := context.WithCancel(t.Context())
			writer := mysql.NewWriter(sqlCtx, 0, db, cfg, id, stats, nil)
			writer.EnableSnapshotMode(nil)
			output := &mysqlOutput{writer: writer, cancel: sqlCancel, queue: make(chan *commonEvent.DMLEvent, snapshotSQLQueueSize), done: make(chan struct{})}
			acked := make(chan struct{}, 16)
			dispatcher := common.NewDispatcherID()
			makeEvent := func(i int) *commonEvent.DMLEvent {
				ev := commonEvent.NewDMLEvent(dispatcher, table.TableName.TableID, 0, 42, table)
				ev.Rows = chunk.NewChunkWithCapacity(table.GetFieldSlice(), 1)
				ev.Rows.AppendInt64(0, int64(i))
				ev.Rows.AppendString(1, "hello")
				ev.Length, ev.ApproximateSize = 1, 32
				ev.RowTypes = []common.RowType{common.RowTypeInsert}
				ev.AddPostFlushFunc(func() { acked <- struct{}{} })
				return ev
			}
			first, second := makeEvent(1), makeEvent(2)
			if scenario == "range boundary" {
				second.DispatcherID = common.NewDispatcherID()
			}
			require.NoError(t, output.Write(t.Context(), first))
			if scenario != "cancel executing" {
				require.NoError(t, output.Write(t.Context(), second))
			}
			require.Empty(t, acked, "enqueue is not a successful commit")
			mock.ExpectExec("SET SESSION autocommit = 1").WillReturnResult(sqlmock.NewResult(0, 0))
			switch scenario {
			case "no prepare":
				mock.ExpectExec("REPLACE INTO").WithArgs(sqlmock.AnyArg(), "hello", sqlmock.AnyArg(), "hello").WillReturnResult(sqlmock.NewResult(0, 2))
			case "merge":
				mock.ExpectPrepare("REPLACE INTO").ExpectExec().WithArgs(sqlmock.AnyArg(), "hello", sqlmock.AnyArg(), "hello").WillReturnResult(sqlmock.NewResult(0, 2))
			case "commit failure", "statement failure", "multi statement success":
				mock.ExpectBegin()
				prep := mock.ExpectPrepare("REPLACE INTO")
				prep.ExpectExec().WithArgs(sqlmock.AnyArg(), "hello").WillReturnResult(sqlmock.NewResult(0, 1))
				if scenario == "statement failure" {
					prep.ExpectExec().WithArgs(sqlmock.AnyArg(), "hello").WillReturnError(fmt.Errorf("injected statement failure"))
					mock.ExpectRollback()
				} else {
					prep.ExpectExec().WithArgs(sqlmock.AnyArg(), "hello").WillReturnResult(sqlmock.NewResult(0, 1))
					if scenario == "commit failure" {
						mock.ExpectCommit().WillReturnError(fmt.Errorf("injected uncertain commit"))
					} else {
						mock.ExpectCommit()
					}
				}
			case "range boundary":
				prep := mock.ExpectPrepare("REPLACE INTO")
				prep.ExpectExec().WithArgs(int64(1), "hello").WillReturnResult(sqlmock.NewResult(0, 1))
				prep.ExpectExec().WithArgs(int64(2), "hello").WillReturnResult(sqlmock.NewResult(0, 1))
			case "cancel executing":
				mock.ExpectPrepare("REPLACE INTO").ExpectExec().WithArgs(int64(1), "hello").WillDelayFor(time.Hour).WillReturnResult(sqlmock.NewResult(0, 1))
			}
			runCtx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			stopped := make(chan struct{})
			go func() { defer close(stopped); done <- output.Run(runCtx) }()
			defer func() { cancel(); <-stopped; writer.Close() }()
			if scenario == "cancel executing" {
				require.Eventually(t, func() bool { return mock.ExpectationsWereMet() == nil }, 5*time.Second, time.Millisecond)
				// Fill the queue while SQL is blocked; a further producer must be woken on stop.
				for range snapshotSQLQueueSize {
					require.NoError(t, output.Write(t.Context(), makeEvent(3)))
				}
				blocked := make(chan error, 1)
				go func() { blocked <- output.Write(context.Background(), makeEvent(4)) }()
				select {
				case <-blocked:
					t.Fatal("queue did not apply backpressure")
				default:
				}
				cancel()
				select {
				case err := <-blocked:
					require.Error(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("blocked enqueue did not stop")
				}
			} else if scenario != "commit failure" && scenario != "statement failure" {
				for range 2 {
					select {
					case <-acked:
					case <-time.After(5 * time.Second):
						t.Fatal("missing committed ACK")
					}
				}
				cancel()
			}
			select {
			case err := <-done:
				require.Error(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("SQL output did not stop")
			}
			require.Empty(t, acked, "failure or cancellation must not acknowledge abandoned rows")
			require.Empty(t, output.queue)
			require.Error(t, output.Write(context.Background(), makeEvent(5)))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
