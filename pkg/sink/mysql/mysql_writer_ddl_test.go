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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

func newBatchCreateTablesEvent() (*commonEvent.DDLEvent, []string) {
	event := &commonEvent.DDLEvent{
		Type:       byte(model.ActionCreateTables),
		SchemaName: "test",
		StartTs:    1,
		FinishedTs: 2,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
	}
	queries := make([]string, 0, 3)
	for i := 1; i <= 3; i++ {
		tableName := fmt.Sprintf("t%d", i)
		queries = append(queries, fmt.Sprintf("CREATE TABLE `%s` (`id` INT);", tableName))
		event.MultipleTableInfos = append(event.MultipleTableInfos, &common.TableInfo{
			TableName: common.TableName{Schema: "test", Table: tableName, TableID: int64(i)},
		})
		event.NeedAddedTables = append(event.NeedAddedTables, commonEvent.Table{SchemaID: 1, TableID: int64(i)})
	}
	event.Query = strings.Join(queries, "")
	return event, queries
}

func TestFlushDDLEventCreateTables(t *testing.T) {
	tableExists := &mysql.MySQLError{Number: 1050, Message: "Table already exists"}
	accessDenied := &mysql.MySQLError{Number: 1045, Message: "Access denied"}
	for _, tc := range []struct {
		name          string
		queryErrors   [][]error
		expectedError error
		replayBatch   bool
	}{
		{name: "successful batch", queryErrors: [][]error{{nil}, {nil}, {nil}}},
		{name: "first table exists", queryErrors: [][]error{{tableExists}, {nil}, {nil}}},
		{name: "middle table exists", queryErrors: [][]error{{nil}, {tableExists}, {nil}}},
		{name: "retry after partial execution", queryErrors: [][]error{{nil}, {mysql.ErrInvalidConn, tableExists}, {nil}}},
		{name: "later create fails", queryErrors: [][]error{{tableExists}, {accessDenied}}, expectedError: accessDenied},
		{name: "replay whole batch after partial success", queryErrors: [][]error{{nil}, {accessDenied}}, expectedError: accessDenied, replayBatch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer, db, mock := newTestMysqlWriter(t)
			defer db.Close()
			writer.ddlTsTableInit = true
			event, queries := newBatchCreateTablesEvent()
			original := *event

			ddlTsQuery := "INSERT INTO tidb_cdc.ddl_ts_v1 (ticdc_cluster_id, changefeed, ddl_ts, table_id, finished, is_syncpoint) VALUES " +
				"('default', 'test/test', '2', 0, %d, 0), ('default', 'test/test', '2', 1, %d, 0), " +
				"('default', 'test/test', '2', 2, %d, 0), ('default', 'test/test', '2', 3, %d, 0) " +
				"ON DUPLICATE KEY UPDATE finished=VALUES(finished), ddl_ts=VALUES(ddl_ts), is_syncpoint=VALUES(is_syncpoint);"
			mock.ExpectBegin()
			mock.ExpectExec(fmt.Sprintf(ddlTsQuery, 0, 0, 0, 0)).WillReturnResult(sqlmock.NewResult(1, 4))
			mock.ExpectCommit()

			for i, queryErrors := range tc.queryErrors {
				for _, queryError := range queryErrors {
					mock.ExpectBegin()
					mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
					mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
					queryExpectation := mock.ExpectExec(queries[i])
					if queryError != nil {
						queryExpectation.WillReturnError(queryError)
						mock.ExpectRollback()
					} else {
						queryExpectation.WillReturnResult(sqlmock.NewResult(0, 0))
						mock.ExpectCommit()
					}
				}
			}
			if tc.expectedError == nil {
				// The original event's progress is completed only after every CREATE.
				mock.ExpectBegin()
				mock.ExpectExec(fmt.Sprintf(ddlTsQuery, 1, 1, 1, 1)).WillReturnResult(sqlmock.NewResult(1, 4))
				mock.ExpectCommit()
			}

			err := writer.FlushDDLEvent(event)
			if tc.expectedError != nil {
				require.ErrorIs(t, err, tc.expectedError)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, original, *event)
			require.NoError(t, mock.ExpectationsWereMet())
			if !tc.replayBatch {
				return
			}

			// Replaying the original batch must accept the table created by the
			// first attempt and complete the remaining CREATEs before finishing.
			mock.ExpectBegin()
			mock.ExpectExec(fmt.Sprintf(ddlTsQuery, 0, 0, 0, 0)).WillReturnResult(sqlmock.NewResult(1, 4))
			mock.ExpectCommit()
			for i, query := range queries {
				mock.ExpectBegin()
				mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
				if i == 0 {
					mock.ExpectExec(query).WillReturnError(tableExists)
					mock.ExpectRollback()
				} else {
					mock.ExpectExec(query).WillReturnResult(sqlmock.NewResult(0, 0))
					mock.ExpectCommit()
				}
			}
			mock.ExpectBegin()
			mock.ExpectExec(fmt.Sprintf(ddlTsQuery, 1, 1, 1, 1)).WillReturnResult(sqlmock.NewResult(1, 4))
			mock.ExpectCommit()

			require.NoError(t, writer.FlushDDLEvent(event))
			require.Equal(t, original, *event)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestFlushDDLEventCreateTablesWaitsForCurrentStatement(t *testing.T) {
	writer, db, mock := newTestMysqlWriterForTiDB(t)
	defer db.Close()
	writer.cfg.EnableDDLTs = false
	writer.ddlPollInterval = time.Millisecond
	event, queries := newBatchCreateTablesEvent()
	createTime := "2026-10-27 16:47:22.856000"

	for i, query := range queries {
		mock.ExpectQuery("BEGIN; SET @ticdc_ts := TIDB_PARSE_TSO(@@tidb_current_ts); ROLLBACK; SELECT @ticdc_ts; SET @ticdc_ts=NULL;").
			WillReturnRows(sqlmock.NewRows([]string{"@ticdc_ts"}).AddRow(createTime))
		mock.ExpectBegin()
		mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
		if i == 1 {
			mock.ExpectExec(query).WillReturnError(mysql.ErrInvalidConn)
			mock.ExpectRollback()
			mock.ExpectQuery(checkRunningSQL).WithArgs(createTime, query).
				WillReturnRows(sqlmock.NewRows([]string{"QUERY", "STATE", "JOB_ID", "JOB_TYPE", "SCHEMA_STATE"}).
					AddRow(query, "synced", "1", "create table", "public"))
		} else {
			mock.ExpectExec(query).WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectCommit()
		}
	}

	require.NoError(t, writer.FlushDDLEvent(event))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestFlushDDLEventPreservesRenameTables(t *testing.T) {
	writer, db, mock := newTestMysqlWriter(t)
	defer db.Close()
	writer.cfg.EnableDDLTs = false
	event := &commonEvent.DDLEvent{
		Type:       byte(model.ActionRenameTables),
		SchemaName: "test",
		Query:      "RENAME TABLE `t1` TO `t2`, `t3` TO `t4`;",
	}
	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("RENAME TABLE `t1` TO `t2`, `t3` TO `t4`").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()

	require.NoError(t, writer.FlushDDLEvent(event))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestExecDDLRebuildsRenameTablesAtomic(t *testing.T) {
	writer, db, mock := newTestMysqlWriter(t)
	defer db.Close()
	writer.cfg.EnableDDLTs = false

	event := &commonEvent.DDLEvent{
		Type:       byte(model.ActionRenameTables),
		SchemaName: "test",
		Query:      "RENAME TABLE `test`.`t1` TO `test`.`t2`;RENAME TABLE `test`.`t3` TO `test`.`t4`;",
	}

	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("RENAME TABLE `test`.`t1` TO `test`.`t2`, `test`.`t3` TO `test`.`t4`").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()

	require.NoError(t, writer.FlushDDLEvent(event))
	require.NoError(t, mock.ExpectationsWereMet())

	// The event.Query stay untouched.
	require.Equal(t, event.Query, "RENAME TABLE `test`.`t1` TO `test`.`t2`;RENAME TABLE `test`.`t3` TO `test`.`t4`;")
}

func TestFlushDDLEventSkipsBlankRenameTablesQuery(t *testing.T) {
	writer, db, mock := newTestMysqlWriter(t)
	defer db.Close()
	writer.cfg.EnableDDLTs = false
	event := &commonEvent.DDLEvent{
		Type:       byte(model.ActionRenameTables),
		SchemaName: "test",
		Query:      "",
	}

	// The event is skipped before opening a transaction, so no downstream SQL
	// or transaction lifecycle is expected.
	require.NoError(t, writer.FlushDDLEvent(event))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestWaitDDLDoneUsesExecutedRenameTablesQuery(t *testing.T) {
	writer, db, mock := newTestMysqlWriterForTiDB(t)
	defer db.Close()
	writer.ddlPollInterval = time.Millisecond

	event := &commonEvent.DDLEvent{
		Type:  byte(model.ActionRenameTables),
		Query: "RENAME TABLE `test`.`t1` TO `test`.`t2`;RENAME TABLE `test`.`t3` TO `test`.`t4`;",
	}
	executedQuery := "RENAME TABLE `test`.`t1` TO `test`.`t2`, `test`.`t3` TO `test`.`t4`"
	createTime := "2026-11-24 12:00:00.000000"
	mock.ExpectQuery(checkRunningSQL).
		WithArgs(createTime, executedQuery).
		WillReturnRows(sqlmock.NewRows([]string{"QUERY", "STATE", "JOB_ID", "JOB_TYPE", "SCHEMA_STATE"}).
			AddRow(executedQuery, "synced", "1", "rename tables", "public"))

	require.NoError(t, writer.waitDDLDone(context.Background(), event, createTime))
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestExecDDLWaitBlockingDDLDone(t *testing.T) {
	const (
		ddlQuery   = "ALTER TABLE `test`.`t` MODIFY COLUMN `col` DECIMAL(30,10);"
		createTime = "2026-10-27 16:47:22.856000"
	)

	newModifyColumnEvent := func() *commonEvent.DDLEvent {
		return &commonEvent.DDLEvent{
			Type:       byte(model.ActionModifyColumn),
			SchemaName: "test",
			Query:      ddlQuery,
		}
	}

	t.Run("waits until synced", func(t *testing.T) {
		writer, db, mock := newTestMysqlWriterForTiDB(t)
		defer db.Close()
		writer.cfg.EnableDDLTs = false
		writer.ddlPollInterval = time.Millisecond

		mock.ExpectQuery("BEGIN; SET @ticdc_ts := TIDB_PARSE_TSO(@@tidb_current_ts); ROLLBACK; SELECT @ticdc_ts; SET @ticdc_ts=NULL;").
			WillReturnRows(sqlmock.NewRows([]string{"@ticdc_ts"}).AddRow(createTime))
		mock.ExpectBegin()
		mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec(ddlQuery).WillReturnError(mysql.ErrInvalidConn)
		mock.ExpectRollback()

		for _, state := range []string{"queueing", "running", "synced"} {
			mock.ExpectQuery(checkRunningSQL).WithArgs(createTime, ddlQuery).
				WillReturnRows(sqlmock.NewRows([]string{"QUERY", "STATE", "JOB_ID", "JOB_TYPE", "SCHEMA_STATE"}).
					AddRow(ddlQuery, state, "1", "modify column", "write reorganization"))
		}

		require.NoError(t, writer.execDDLWithMaxRetries(newModifyColumnEvent()))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("fails when cancelled", func(t *testing.T) {
		writer, db, mock := newTestMysqlWriterForTiDB(t)
		defer db.Close()
		writer.cfg.EnableDDLTs = false
		writer.ddlPollInterval = time.Millisecond

		mock.ExpectQuery("BEGIN; SET @ticdc_ts := TIDB_PARSE_TSO(@@tidb_current_ts); ROLLBACK; SELECT @ticdc_ts; SET @ticdc_ts=NULL;").
			WillReturnRows(sqlmock.NewRows([]string{"@ticdc_ts"}).AddRow(createTime))
		mock.ExpectBegin()
		mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec(ddlQuery).WillReturnError(mysql.ErrInvalidConn)
		mock.ExpectRollback()
		mock.ExpectQuery(checkRunningSQL).WithArgs(createTime, ddlQuery).
			WillReturnRows(sqlmock.NewRows([]string{"QUERY", "STATE", "JOB_ID", "JOB_TYPE", "SCHEMA_STATE"}).
				AddRow(ddlQuery, "cancelled", "1", "modify column", "none"))

		err := writer.execDDLWithMaxRetries(newModifyColumnEvent())
		require.True(t, errors.ErrExecDDLFailed.Equal(err))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestSkipExecutedExchangePartitionDDL(t *testing.T) {
	const (
		ddlQuery   = "ALTER TABLE `t3` EXCHANGE PARTITION `p0` WITH TABLE `t4` WITHOUT VALIDATION"
		ddlTsQuery = "SELECT * FROM tidb_cdc.ddl_ts_v1 WHERE (ticdc_cluster_id, changefeed, table_id, ddl_ts, finished) IN (('default', 'test/test', 10, 200, 1))"
	)

	newExchangeEvent := func() *commonEvent.DDLEvent {
		return &commonEvent.DDLEvent{
			Type:       byte(model.ActionExchangeTablePartition),
			SchemaName: "test",
			FinishedTs: 200,
			Query:      ddlQuery,
			BlockedTables: &commonEvent.InfluencedTables{
				InfluenceType: commonEvent.InfluenceTypeNormal,
				TableIDs:      []int64{10},
			},
		}
	}

	t.Run("already executed", func(t *testing.T) {
		writer, db, mock := newTestMysqlWriter(t)
		defer db.Close()
		writer.cfg.EnableDDLTs = true

		mock.ExpectQuery(ddlTsQuery).
			WillReturnRows(sqlmock.NewRows([]string{"table_id"}).AddRow(10))

		require.NoError(t, writer.execDDL(newExchangeEvent()))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("not executed yet", func(t *testing.T) {
		writer, db, mock := newTestMysqlWriter(t)
		defer db.Close()
		writer.cfg.EnableDDLTs = true

		mock.ExpectQuery(ddlTsQuery).
			WillReturnRows(sqlmock.NewRows([]string{"table_id"}))
		mock.ExpectBegin()
		mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectExec(ddlQuery).WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectCommit()

		require.NoError(t, writer.execDDL(newExchangeEvent()))
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestFormatQuery(t *testing.T) {
	rewritten, err := formatQuery("CREATE TABLE t (id INT PRIMARY KEY, v VECTOR(3) COMMENT 'vec')")
	require.NoError(t, err)
	require.Contains(t, rewritten, "LONGTEXT")
	require.NotContains(t, rewritten, "VECTOR")

	_, err = formatQuery("CREATE TABLE (invalid")
	require.Error(t, err)
}

func TestKeylessRepairMultiAlterCompletion(t *testing.T) {
	for _, tc := range []struct {
		name   string
		code   uint16
		strict bool
		failed bool
		create string
		retry  bool
		routed bool
	}{
		{name: "missing drop", code: 1091, strict: true, failed: true, create: "create table a (v int)"},
		{name: "duplicate add wrong definition", code: 1061, strict: true, failed: true, create: "create table a (v int, id int, key idx_v(id))"},
		{name: "valid batch", strict: true},
		{name: "ordinary DDL compatibility", code: 1091},
		{name: "connection lost after apply", code: 1091, strict: true, retry: true, create: "create table a (v int, key idx_v(v))"},
		{name: "restart after apply", code: 1091, strict: true, create: "create table a (v int, key idx_v(v))"},
		{name: "routed replay", code: 1091, strict: true, routed: true, create: "create table renamed (v int, key idx_v(v))"},
		{name: "duplicate add already applied", code: 1061, strict: true, create: "create table a (v int, key idx_v(v))"},
		{name: "drop still unapplied", code: 1061, strict: true, failed: true, create: "create table a (v int, key idx_b(v), key idx_v(v))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer, db, mock := newTestMysqlWriter(t)
			defer db.Close()
			writer.cfg.EnableDDLTs = false
			event := &commonEvent.DDLEvent{
				Version: 1, Type: byte(model.ActionMultiSchemaChange), SchemaName: "test", TableName: "a",
				Query: "ALTER TABLE a DROP INDEX idx_b, ADD INDEX idx_v(v)",
			}
			if tc.strict {
				require.NoError(t, json.Unmarshal([]byte(`{"require_all_ddl_changes":true}`), event))
			}
			value, err := event.Marshal()
			require.NoError(t, err)
			var decoded commonEvent.DDLEvent
			require.NoError(t, decoded.Unmarshal(value))
			if tc.routed {
				decoded = *commonEvent.NewRoutedDDLEvent(&decoded, "ALTER TABLE target.renamed DROP INDEX idx_b, ADD INDEX idx_v(v)",
					"target", "renamed", "", "", nil, nil, nil)
			}
			if tc.retry {
				mock.ExpectBegin()
				mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(decoded.Query).WillReturnError(mysql.ErrInvalidConn)
				mock.ExpectRollback()
			}
			mock.ExpectBegin()
			mock.ExpectExec("USE " + common.QuoteName(decoded.GetTargetSchemaName()) + ";").WillReturnResult(sqlmock.NewResult(0, 0))
			mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
			exec := mock.ExpectExec(decoded.Query)
			if tc.code == 0 {
				exec.WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectCommit()
			} else {
				exec.WillReturnError(&mysql.MySQLError{Number: tc.code, Message: "dependency failure"})
				mock.ExpectRollback()
			}
			if tc.strict && tc.code != 0 {
				show := "SHOW CREATE TABLE " + common.QuoteName(decoded.GetTargetSchemaName()) + "." + common.QuoteName(decoded.GetTargetTableName())
				mock.ExpectQuery(show).WillReturnRows(sqlmock.NewRows([]string{"Table", "Create Table"}).AddRow(decoded.GetTargetTableName(), tc.create))
			}
			err = writer.FlushDDLEvent(&decoded)
			if tc.failed {
				require.Error(t, err)
				require.True(t, errors.Is(err, errors.ErrChangefeedUnretryable))
			} else {
				require.NoError(t, err)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
