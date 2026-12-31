// Copyright 2024 PingCAP, Inc.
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

package mysql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	dmysql "github.com/go-sql-driver/mysql"
	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/sink/mysql"
	mysqlmock "github.com/pingcap/ticdc/pkg/sink/mysql/mock"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/stretchr/testify/require"
)

func newTestMysqlResult(t *testing.T, rowsAffected ...int64) *mysqlmock.MockResult {
	t.Helper()
	result := mysqlmock.NewMockResult(gomock.NewController(t))
	result.EXPECT().AllRowsAffected().Return(rowsAffected)
	return result
}

func getMysqlSink() (context.Context, *Sink, sqlmock.Sqlmock) {
	db, mock, _ := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	ctx := context.Background()
	changefeedID := common.NewChangefeedID4Test("test", "test")
	cfg := mysql.New()
	cfg.WorkerCount = 1
	cfg.DMLMaxRetry = 1
	cfg.MaxAllowedPacket = int64(variable.DefMaxAllowedPacket)
	cfg.CachePrepStmts = false

	sink := NewMySQLSink(ctx, changefeedID, cfg, db, false, common.DefaultKeyspaceID)
	return ctx, sink, mock
}

// getMysqlSinkWithDDLTs creates a sink with DDL-ts feature enabled for testing GetTableRecoveryInfo
func getMysqlSinkWithDDLTs() (context.Context, *Sink, sqlmock.Sqlmock) {
	db, mock, _ := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	ctx := context.Background()
	changefeedID := common.NewChangefeedID4Test("test", "test")
	cfg := mysql.New()
	cfg.WorkerCount = 1
	cfg.DMLMaxRetry = 1
	cfg.MaxAllowedPacket = int64(variable.DefMaxAllowedPacket)
	cfg.CachePrepStmts = false
	cfg.EnableDDLTs = true // Enable DDL-ts feature for testing

	sink := NewMySQLSink(ctx, changefeedID, cfg, db, false, common.DefaultKeyspaceID)
	return ctx, sink, mock
}

func getMysqlSinkWithSeparateDBs(t *testing.T) (context.Context, *Sink, sqlmock.Sqlmock, sqlmock.Sqlmock) {
	t.Helper()

	dmlDB, dmlMock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	controlDB, controlMock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)

	ctx := context.Background()
	changefeedID := common.NewChangefeedID4Test("test", "test")
	cfg := mysql.New()
	cfg.WorkerCount = 1
	cfg.DMLMaxRetry = 1
	cfg.MaxAllowedPacket = int64(variable.DefMaxAllowedPacket)
	cfg.CachePrepStmts = false

	sink := newMySQLSinkWithControlDB(ctx, changefeedID, cfg, dmlDB, controlDB, false, common.DefaultKeyspaceID)
	return ctx, sink, dmlMock, controlMock
}

func TestMysqlSinkControlAsyncDBOnlyForTiDB(t *testing.T) {
	ctx := context.Background()
	changefeedID := common.NewChangefeedID4Test("test", "test")

	t.Run("mysql downstream has no control async db", func(t *testing.T) {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)

		cfg := mysql.New()
		cfg.WorkerCount = 1
		cfg.MaxAllowedPacket = int64(variable.DefMaxAllowedPacket)
		cfg.CachePrepStmts = false
		cfg.IsTiDB = false

		sink := NewMySQLSink(ctx, changefeedID, cfg, db, false, common.DefaultKeyspaceID)
		require.Nil(t, sink.controlAsyncDB)

		mock.ExpectClose()
		sink.Close()
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("tidb downstream has control async db", func(t *testing.T) {
		db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)

		cfg := mysql.New()
		cfg.WorkerCount = 1
		cfg.MaxAllowedPacket = int64(variable.DefMaxAllowedPacket)
		cfg.CachePrepStmts = false
		cfg.IsTiDB = true

		sink := NewMySQLSink(ctx, changefeedID, cfg, db, false, common.DefaultKeyspaceID)
		require.Same(t, db, sink.controlAsyncDB)

		mock.ExpectClose()
		sink.Close()
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestMysqlSinkUsesControlAsyncDBForTiDBAddIndex(t *testing.T) {
	dmlDB, dmlMock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	controlDB, controlMock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	controlAsyncDB, controlAsyncMock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)

	ctx := context.Background()
	changefeedID := common.NewChangefeedID4Test("test", "test")
	cfg := mysql.New()
	cfg.WorkerCount = 1
	cfg.MaxAllowedPacket = int64(variable.DefMaxAllowedPacket)
	cfg.CachePrepStmts = false
	cfg.EnableDDLTs = false
	cfg.IsTiDB = true

	sink := newMySQLSinkWithControlAsyncDB(ctx, changefeedID, cfg, dmlDB, controlDB, controlAsyncDB, false, common.DefaultKeyspaceID)

	ddl := &commonEvent.DDLEvent{
		Type:       byte(model.ActionAddIndex),
		Query:      "alter table t add index idx_name(name);",
		SchemaName: "test",
		TableName:  "t",
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{1},
		},
	}

	controlMock.ExpectQuery("BEGIN; SET @ticdc_ts := TIDB_PARSE_TSO(@@tidb_current_ts); ROLLBACK; SELECT @ticdc_ts; SET @ticdc_ts=NULL;").
		WillReturnRows(sqlmock.NewRows([]string{"@ticdc_ts"}).AddRow("2021-05-26 11:33:37.776000"))
	controlAsyncMock.ExpectBegin()
	controlAsyncMock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(1, 1))
	controlAsyncMock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(1, 1))
	controlAsyncMock.ExpectExec("alter table t add index idx_name(name);").WillReturnResult(sqlmock.NewResult(1, 1))
	controlAsyncMock.ExpectCommit()

	require.NoError(t, sink.WriteBlockEvent(ddl))

	dmlMock.ExpectClose()
	controlMock.ExpectClose()
	controlAsyncMock.ExpectClose()
	sink.Close()

	require.NoError(t, dmlMock.ExpectationsWereMet())
	require.NoError(t, controlMock.ExpectationsWereMet())
	require.NoError(t, controlAsyncMock.ExpectationsWereMet())
}

func MysqlSinkForTest() (*Sink, sqlmock.Sqlmock) {
	ctx, sink, mock := getMysqlSink()
	go sink.Run(ctx)

	return sink, mock
}

func MysqlSinkForTestWithMaxTxnRows(maxTxnRows int) (*Sink, sqlmock.Sqlmock) {
	ctx, sink, mock := getMysqlSink()
	sink.maxTxnRows = maxTxnRows
	go sink.Run(ctx)
	return sink, mock
}

<<<<<<< HEAD
func expectCreateTableDDLFlow(mock sqlmock.Sqlmock) {
	// Step 1: FlushDDLTsPre - Create ddl_ts table and insert pre-record (finished=0)
=======
func TestMysqlSinkBatchConfig(t *testing.T) {
	cfg := mysql.New()
	cfg.MaxTxnRow = 128
	cfg.MaxAllowedPacket = 4096

	sink := &Sink{
		cfg:        cfg,
		maxTxnRows: cfg.MaxTxnRow,
		dmlWriter:  make([]*mysql.Writer, 3),
	}

	require.Equal(t, 384, sink.BatchCount())
	require.Equal(t, 4096, sink.BatchBytes())
}

func expectCreateDDLTsTable(mock sqlmock.Sqlmock) {
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	mock.ExpectBegin()
	mock.ExpectExec("CREATE DATABASE IF NOT EXISTS tidb_cdc").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("USE tidb_cdc").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(`CREATE TABLE IF NOT EXISTS ddl_ts_v1
		(
			ticdc_cluster_id varchar (255),
			changefeed varchar(255),
			ddl_ts varchar(18),
			table_id bigint(21),
			finished bool,
			is_syncpoint bool,
			INDEX (ticdc_cluster_id, changefeed, table_id),
			PRIMARY KEY (ticdc_cluster_id, changefeed, table_id)
		);`).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
}

func expectCreateTableDDLFlow(mock sqlmock.Sqlmock) {
	expectCreateDDLTsTable(mock)
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO tidb_cdc.ddl_ts_v1 (ticdc_cluster_id, changefeed, ddl_ts, table_id, finished, is_syncpoint) VALUES ('default', 'test/test', '1', 0, 0, 0), ('default', 'test/test', '1', 1, 0, 0) ON DUPLICATE KEY UPDATE finished=VALUES(finished), ddl_ts=VALUES(ddl_ts), is_syncpoint=VALUES(is_syncpoint);").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	// Step 2: execDDLWithMaxRetries - Execute the actual DDL
	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("create table t (id int primary key, name varchar(32));").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	// Step 3: FlushDDLTs - Update ddl_ts record (finished=1)
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO tidb_cdc.ddl_ts_v1 (ticdc_cluster_id, changefeed, ddl_ts, table_id, finished, is_syncpoint) VALUES ('default', 'test/test', '1', 0, 1, 0), ('default', 'test/test', '1', 1, 1, 0) ON DUPLICATE KEY UPDATE finished=VALUES(finished), ddl_ts=VALUES(ddl_ts), is_syncpoint=VALUES(is_syncpoint);").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
}

func TestMysqlSinkBatchConfig(t *testing.T) {
	cfg := mysql.New()
	cfg.MaxTxnRow = 128
	cfg.MaxAllowedPacket = 4096

	sink := &Sink{
		cfg:        cfg,
		maxTxnRows: cfg.MaxTxnRow,
		dmlWriter:  make([]*mysql.Writer, 3),
	}

	require.Equal(t, 384, sink.BatchCount())
	require.Equal(t, 4096, sink.BatchBytes())
}

// Test callback and tableProgress works as expected after AddDMLEvent
func TestMysqlSinkFlushEvents(t *testing.T) {
	sink, mock := MysqlSinkForTest()

	var count atomic.Int64

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	ddlEvent := &commonEvent.DDLEvent{
		Query:      job.Query,
		SchemaName: job.SchemaName,
		TableName:  job.TableName,
		FinishedTs: 1,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{{TableID: 1, SchemaID: 1}},
		PostTxnFlushed: []func(){
			func() { count.Add(1) },
		},
	}

	ddlEvent2 := &commonEvent.DDLEvent{
		Query:      job.Query,
		SchemaName: job.SchemaName,
		TableName:  job.TableName,
		FinishedTs: 4,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{{TableID: 1, SchemaID: 1}},
		PostTxnFlushed: []func(){
			func() { count.Add(1) },
		},
	}

	dmlEvent := helper.DML2Event("test", "t", "insert into t values (1, 'test')", "insert into t values (2, 'test2');")
	dmlEvent.PostTxnFlushed = []func(){
		func() { count.Add(1) },
	}
	dmlEvent.CommitTs = 2

	expectCreateTableDDLFlow(mock)

	mock.ExpectExec("BEGIN;INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?);COMMIT;").
		WithArgs(1, "test", 2, "test2").
		WillReturnResult(newTestMysqlResult(t, 0, 2, 0))

	err := sink.WriteBlockEvent(ddlEvent)
	require.NoError(t, err)

	sink.AddDMLEvent(dmlEvent)
	require.Eventually(t, func() bool {
		return count.Load() == 2
	}, 5*time.Second, 10*time.Millisecond, "the DML event should be flushed")

	ddlEvent2.PostFlush()

	err = mock.ExpectationsWereMet()
	require.NoError(t, err)

	require.Equal(t, count.Load(), int64(3))
}

func TestMysqlSinkUsesSeparateDMLAndControlDBPools(t *testing.T) {
	ctx, sink, dmlMock, controlMock := getMysqlSinkWithSeparateDBs(t)
	go sink.Run(ctx)
	defer sink.Close()

	var count atomic.Int64

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	ddlEvent := &commonEvent.DDLEvent{
		Query:      job.Query,
		SchemaName: job.SchemaName,
		TableName:  job.TableName,
		FinishedTs: 1,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{{TableID: 1, SchemaID: 1}},
		PostTxnFlushed: []func(){
			func() { count.Add(1) },
		},
	}

	dmlEvent := helper.DML2Event("test", "t", "insert into t values (1, 'test')", "insert into t values (2, 'test2');")
	dmlEvent.PostTxnFlushed = []func(){
		func() { count.Add(1) },
	}
	dmlEvent.CommitTs = 2

	expectCreateTableDDLFlow(controlMock)

	dmlMock.ExpectExec("BEGIN;INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?);COMMIT;").
		WithArgs(1, "test", 2, "test2").
		WillReturnResult(newTestMysqlResult(t, 0, 2, 0))

	err := sink.WriteBlockEvent(ddlEvent)
	require.NoError(t, err)
	require.NoError(t, controlMock.ExpectationsWereMet())

	sink.AddDMLEvent(dmlEvent)
	require.Eventually(t, func() bool {
		return dmlMock.ExpectationsWereMet() == nil && count.Load() == 2
	}, time.Second, 10*time.Millisecond)
}

// test the situation meets error when executing DML
// whether the sink state is correct
func TestMysqlSinkMeetsDMLError(t *testing.T) {
	sink, mock := MysqlSinkForTest()
	var count atomic.Int64

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	dmlEvent := helper.DML2Event("test", "t", "insert into t values (1, 'test')", "insert into t values (2, 'test2');")
	dmlEvent.PostTxnFlushed = []func(){
		func() { count.Add(1) },
	}

	mock.ExpectExec("BEGIN;INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?);COMMIT;").
		WithArgs(1, "test", 2, "test2").
		WillReturnError(errors.New("connect: connection refused"))

	sink.AddDMLEvent(dmlEvent)

	require.Eventually(t, func() bool {
		return !sink.IsNormal()
	}, 5*time.Second, 10*time.Millisecond, "the sink should stop being normal after the error")

	err := mock.ExpectationsWereMet()
	require.NoError(t, err)

	require.Equal(t, count.Load(), int64(0))
	require.False(t, sink.IsNormal())
}

// test the situation meets error when executing DDL
// whether the sink state is correct
func TestMysqlSinkMeetsDDLError(t *testing.T) {
	sink, mock := MysqlSinkForTest()

	var count atomic.Int64

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	ddlEvent := &commonEvent.DDLEvent{
		Query:      job.Query,
		SchemaName: job.SchemaName,
		TableName:  job.TableName,
		FinishedTs: 2,
		BlockedTables: &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{0},
		},
		NeedAddedTables: []commonEvent.Table{{TableID: 1, SchemaID: 1}},
		PostTxnFlushed: []func(){
			func() { count.Add(1) },
		},
	}

	// Step 1: FlushDDLTsPre - Create ddl_ts table and insert pre-record (finished=0)
	mock.ExpectBegin()
	mock.ExpectExec("CREATE DATABASE IF NOT EXISTS tidb_cdc").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("USE tidb_cdc").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(`CREATE TABLE IF NOT EXISTS ddl_ts_v1
		(
			ticdc_cluster_id varchar (255),
			changefeed varchar(255),
			ddl_ts varchar(18),
			table_id bigint(21),
			finished bool,
			is_syncpoint bool,
			INDEX (ticdc_cluster_id, changefeed, table_id),
			PRIMARY KEY (ticdc_cluster_id, changefeed, table_id)
		);`).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO tidb_cdc.ddl_ts_v1 (ticdc_cluster_id, changefeed, ddl_ts, table_id, finished, is_syncpoint) VALUES ('default', 'test/test', '2', 0, 0, 0), ('default', 'test/test', '2', 1, 0, 0) ON DUPLICATE KEY UPDATE finished=VALUES(finished), ddl_ts=VALUES(ddl_ts), is_syncpoint=VALUES(is_syncpoint);").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	// Step 2: execDDLWithMaxRetries - Execute the actual DDL (will fail)
	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("create table t (id int primary key, name varchar(32));").WillReturnError(errors.New("connect: connection refused"))
	mock.ExpectRollback()

	err := sink.WriteBlockEvent(ddlEvent)
	require.Error(t, err)

	err = mock.ExpectationsWereMet()
	require.NoError(t, err)

	require.Equal(t, count.Load(), int64(0))

	require.Equal(t, sink.IsNormal(), false)
}

func TestMysqlSinkBatchCreateTablesAcknowledgement(t *testing.T) {
	for _, failLastCreate := range []bool{false, true} {
		name := "all creates accepted"
		if failLastCreate {
			name = "last create fails"
		}
		t.Run(name, func(t *testing.T) {
			_, sink, mock := getMysqlSink()
			defer sink.Close()
			sink.cfg.EnableDDLTs = false
			queries := []string{
				"CREATE TABLE `t1` (`id` INT);",
				"CREATE TABLE `t2` (`id` INT);",
			}
			event := &commonEvent.DDLEvent{
				Type:       byte(model.ActionCreateTables),
				SchemaName: "upstream",
				Query:      strings.Join(queries, ""),
				StartTs:    1,
				FinishedTs: 2,
			}
			for _, tableName := range []string{"t1", "t2"} {
				event.MultipleTableInfos = append(event.MultipleTableInfos, &common.TableInfo{
					TableName: common.TableName{
						Schema: "upstream", Table: tableName,
						TargetSchema: "test", TargetTable: tableName,
					},
				})
			}
			flushCount := 0
			event.AddPostFlushFunc(func() {
				require.NoError(t, mock.ExpectationsWereMet())
				flushCount++
			})

			for i, query := range queries {
				mock.ExpectQuery("BEGIN; SET @ticdc_ts := TIDB_PARSE_TSO(@@tidb_current_ts); ROLLBACK; SELECT @ticdc_ts; SET @ticdc_ts=NULL;").
					WillReturnRows(sqlmock.NewRows([]string{"@ticdc_ts"}))
				mock.ExpectBegin()
				mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
				switch {
				case i == 0:
					mock.ExpectExec(query).WillReturnError(&dmysql.MySQLError{Number: 1050, Message: "Table already exists"})
					mock.ExpectRollback()
				case failLastCreate:
					mock.ExpectExec(query).WillReturnError(&dmysql.MySQLError{Number: 1045, Message: "Access denied"})
					mock.ExpectRollback()
				default:
					mock.ExpectExec(query).WillReturnResult(sqlmock.NewResult(0, 0))
					mock.ExpectCommit()
				}
			}

			err := sink.WriteBlockEvent(event)
			if failLastCreate {
				require.Error(t, err)
				require.Zero(t, flushCount)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, flushCount)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestMysqlSinkFlushLargeBatchEvent(t *testing.T) {
	sink, mock := MysqlSinkForTestWithMaxTxnRows(4)

	var count atomic.Int64

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)

	// Generate 10 insert statements for the first event
	var insertStatements1 []string
	for i := 1; i <= 10; i++ {
		insertStatements1 = append(insertStatements1, fmt.Sprintf("insert into t values (%d, 'test%d')", i, i))
	}

	// Generate 10 insert statements for the second event
	var insertStatements2 []string
	for i := 11; i <= 20; i++ {
		insertStatements2 = append(insertStatements2, fmt.Sprintf("insert into t values (%d, 'test%d')", i, i))
	}

	// Create two DML events, each with 10 rows (exceeding MaxTxnRow=4)
	dmlEvent1 := helper.DML2Event("test", "t", insertStatements1...)
	dmlEvent1.PostTxnFlushed = []func(){
		func() { count.Add(1) },
	}
	dmlEvent1.CommitTs = 2

	dmlEvent2 := helper.DML2Event("test", "t", insertStatements2...)
	dmlEvent2.PostTxnFlushed = []func(){
		func() { count.Add(1) },
	}
	dmlEvent2.CommitTs = 3

	// Verify that each event has 10 rows
	require.Equal(t, int32(10), dmlEvent1.Length, "First event should contain 10 rows")
	require.Equal(t, int32(10), dmlEvent2.Length, "Second event should contain 10 rows")

	// Set up mock expectations for DDL
	mock.ExpectExec("BEGIN;INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?),(?,?),(?,?),(?,?),(?,?),(?,?),(?,?),(?,?),(?,?);COMMIT;").
		WithArgs(1, "test1", 2, "test2", 3, "test3", 4, "test4", 5, "test5", 6, "test6", 7, "test7", 8, "test8", 9, "test9", 10, "test10").
		WillReturnResult(newTestMysqlResult(t, 0, 10, 0))

	mock.ExpectExec("BEGIN;INSERT INTO `test`.`t` (`id`,`name`) VALUES (?,?),(?,?),(?,?),(?,?),(?,?),(?,?),(?,?),(?,?),(?,?),(?,?);COMMIT;").
		WithArgs(11, "test11", 12, "test12", 13, "test13", 14, "test14", 15, "test15", 16, "test16", 17, "test17", 18, "test18", 19, "test19", 20, "test20").
		WillReturnResult(newTestMysqlResult(t, 0, 10, 0))

	// Add DML events
	sink.AddDMLEvent(dmlEvent1)
	sink.AddDMLEvent(dmlEvent2)

	// Wait for processing
	require.Eventually(t, func() bool {
		return count.Load() == 2
	}, 5*time.Second, 10*time.Millisecond, "both DML events should be flushed")

	// Verify all expectations were met
	err := mock.ExpectationsWereMet()
	require.NoError(t, err)

	require.Equal(t, int64(2), count.Load(), "Should have executed 2 callbacks (2 DML events)")
}

// TestGetTableRecoveryInfo_StartTsGreaterThanDDLTs tests the critical scenario where
// input startTs is greater than ddlTs from the ddl_ts table.
// This happens when the table has already progressed beyond the crash point.
// In this case, all skip flags should be reset to false.
func TestGetTableRecoveryInfo_StartTsGreaterThanDDLTs(t *testing.T) {
	_, sink, mock := getMysqlSinkWithDDLTs()

	// Test scenario:
	// - Table 1: ddlTs=100, skipSyncpoint=true, skipDML=true, but input startTs=150
	//   Expected: Return startTs=150, reset both skip flags to false
	// - Table 2: ddlTs=200, skipSyncpoint=false, skipDML=false, input startTs=150
	//   Expected: Return startTs=200, keep skip flags as is
	// - Table 3: ddlTs=300, skipSyncpoint=true, skipDML=true, input startTs=300
	//   Expected: Return startTs=300, keep skip flags as is (equal case)

	tableIDs := []int64{1, 2, 3}
	inputStartTsList := []int64{150, 150, 300}

	// Mock the ddl_ts query
	expectedQuery := "SELECT table_id, ddl_ts, finished, is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE (ticdc_cluster_id, changefeed, table_id) IN (('default', 'test/test', 1), ('default', 'test/test', 2), ('default', 'test/test', 3), ('default', 'test/test', -1))"

	rows := sqlmock.NewRows([]string{"table_id", "ddl_ts", "finished", "is_syncpoint"}).
		AddRow(1, 100, false, false). // Unfinished DDL, skipDML should be true initially
		AddRow(2, 200, true, false).  // Finished DDL, skipSyncpoint=false
		AddRow(3, 250, false, false)  // Unfinished DDL, input startTs=300 > ddlTs=250

	mock.ExpectQuery(expectedQuery).WillReturnRows(rows)
	mock.ExpectClose() // Expect database close when sink.Close() is called

	// Call GetTableRecoveryInfo
	resultStartTsList, skipSyncpointList, skipDMLList, err := sink.GetTableRecoveryInfo(tableIDs, inputStartTsList, false)

	require.NoError(t, err)
	require.Len(t, resultStartTsList, 3)
	require.Len(t, skipSyncpointList, 3)
	require.Len(t, skipDMLList, 3)

	// Table 1: startTs > ddlTs, should reset all skip flags
	require.Equal(t, int64(150), resultStartTsList[0], "Table 1: Should use input startTs (150) instead of ddlTs (100)")
	require.False(t, skipSyncpointList[0], "Table 1: skipSyncpoint should be reset to false when startTs > ddlTs")
	require.False(t, skipDMLList[0], "Table 1: skipDML should be reset to false when startTs > ddlTs")

	// Table 2: startTs < ddlTs, should use ddlTs and keep original skip flags
	require.Equal(t, int64(200), resultStartTsList[1], "Table 2: Should use ddlTs (200) instead of input startTs (150)")
	require.False(t, skipSyncpointList[1], "Table 2: skipSyncpoint should be false (finished DDL)")
	require.False(t, skipDMLList[1], "Table 2: skipDML should be false (finished DDL)")

	// Table 3: startTs > ddlTs, should reset skip flags
	require.Equal(t, int64(300), resultStartTsList[2], "Table 3: Should use input startTs (300) instead of ddlTs (250)")
	require.False(t, skipSyncpointList[2], "Table 3: skipSyncpoint should be reset to false when startTs > ddlTs")
	require.False(t, skipDMLList[2], "Table 3: skipDML should be reset to false when startTs > ddlTs")

	// Clean up
	sink.Close()

	// Check all mock expectations were met (after closing)
	require.NoError(t, mock.ExpectationsWereMet())
}

// TestGetTableRecoveryInfo_RemoveDDLTs tests the scenario where removeDDLTs=true
// This happens when removing a changefeed, and we need to clean up ddl_ts records.
func TestGetTableRecoveryInfo_RemoveDDLTs(t *testing.T) {
	_, sink, mock := getMysqlSinkWithDDLTs()

	tableIDs := []int64{1, 2, 3}
	inputStartTsList := []int64{100, 200, 300}

	// Mock the DELETE query for removing ddl_ts records
	// Note: The actual SQL uses IN syntax
	expectedDeleteQuery := "DELETE FROM tidb_cdc.ddl_ts_v1 WHERE (ticdc_cluster_id, changefeed) IN (('default', 'test/test'))"
	mock.ExpectBegin()
	mock.ExpectExec(expectedDeleteQuery).WillReturnResult(sqlmock.NewResult(0, 3))
	mock.ExpectCommit()
	mock.ExpectClose() // Expect database close when sink.Close() is called

	gate := writelease.NewGate()
	gate.SetP2PRequired(true)
	require.True(t, gate.RenewEtcd(time.Now(), writelease.EtcdProofDuration))
	sink.SetWriteGate(gate)

	type recoveryResult struct {
		startTsList   []int64
		skipSyncpoint []bool
		skipDML       []bool
		err           error
	}
	resultCh := make(chan recoveryResult, 1)
	go func() {
		startTsList, skipSyncpoint, skipDML, err := sink.GetTableRecoveryInfo(tableIDs, inputStartTsList, true)
		resultCh <- recoveryResult{startTsList, skipSyncpoint, skipDML, err}
	}()

	select {
	case result := <-resultCh:
		t.Fatalf("DDL-ts cleanup passed through a closed capture write gate: %v", result.err)
	case <-time.After(50 * time.Millisecond):
	}

	require.True(t, gate.RenewP2P(time.Now(), writelease.P2PLeaseDuration))
	result := <-resultCh
	resultStartTsList := result.startTsList
	skipSyncpointList := result.skipSyncpoint
	skipDMLList := result.skipDML
	err := result.err

	require.NoError(t, err)
	require.Len(t, resultStartTsList, 3)
	require.Len(t, skipSyncpointList, 3)
	require.Len(t, skipDMLList, 3)

	// When removeDDLTs=true, should return input startTs with all skip flags = false
	for i := 0; i < 3; i++ {
		require.Equal(t, inputStartTsList[i], resultStartTsList[i], "Should return input startTs unchanged")
		require.False(t, skipSyncpointList[i], "All skip flags should be false when removeDDLTs=true")
		require.False(t, skipDMLList[i], "All skip flags should be false when removeDDLTs=true")
	}

	// Clean up
	sink.Close()

	// Check all mock expectations were met (after closing)
	require.NoError(t, mock.ExpectationsWereMet())
}
<<<<<<< HEAD
=======

func TestMySQLSinkAddCheckpointTsAsyncFlush(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	changefeedID := common.NewChangefeedID4Test("test", "test")
	cfg := mysql.New()
	cfg.WorkerCount = 1
	cfg.DMLMaxRetry = 1
	cfg.MaxAllowedPacket = int64(vardef.DefMaxAllowedPacket)
	cfg.CachePrepStmts = false

	sink := NewMySQLSink(ctx, changefeedID, cfg, db, false, true, time.Millisecond, common.DefaultKeyspaceID)
	schemaStore := commonEvent.NewTableSchemaStore([]*heartbeatpb.SchemaInfo{
		{
			SchemaID:   1,
			SchemaName: "db1",
			Tables: []*heartbeatpb.TableInfo{
				{
					TableID:   1,
					TableName: "t1",
				},
			},
		},
	}, common.MysqlSinkType, true)
	sink.SetTableSchemaStore(schemaStore)

	mock.ExpectExec("CREATE DATABASE IF NOT EXISTS").
		WillDelayFor(150 * time.Millisecond).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("CREATE TABLE IF NOT EXISTS").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("INSERT INTO").
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), "db1", "t1", uint64(12345)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	done := make(chan struct{})
	go func() {
		defer close(done)
		sink.runProgressTableWriter(ctx)
	}()

	start := time.Now()
	sink.AddCheckpointTs(12345)
	require.Less(t, time.Since(start), 50*time.Millisecond)

	require.Eventually(t, func() bool {
		return mock.ExpectationsWereMet() == nil
	}, 2*time.Second, 10*time.Millisecond)

	cancel()
	<-done

	mock.ExpectClose()
	sink.Close()
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestPitrRestoreAfterFilterChange(t *testing.T) {
	_, sink, mock := getMysqlSinkWithDDLTs()
	// db.a was filtered out at CREATE (95). The refresh renames it to
	// db.b, admitting ID 20. ID 21 only participates in the barrier.
	ddl := &commonEvent.DDLEvent{
		Type: byte(timodel.ActionRefreshMeta), NotSync: true, FinishedTs: 100,
		BlockedTables:   &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{0, 21}},
		NeedAddedTables: []commonEvent.Table{{TableID: 20, Restored: true}},
	}
	flushed := false
	ddl.AddPostFlushFunc(func() { flushed = true })
	expectCreateDDLTsTable(mock)
	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO tidb_cdc.ddl_ts_v1 (ticdc_cluster_id, changefeed, ddl_ts, table_id, finished, is_syncpoint) " +
		"VALUES ('default', 'test/test', '100', 0, 1, 0), ('default', 'test/test', '100', 20, 1, 0) " +
		"ON DUPLICATE KEY UPDATE finished=VALUES(finished), ddl_ts=VALUES(ddl_ts), is_syncpoint=VALUES(is_syncpoint);").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
	require.NoError(t, sink.WriteBlockEvent(ddl))
	require.True(t, flushed)

	// After widening to db.*, snapshot replay sees both names as eligible.
	// The maintainer requests checkpoint 90 for both missing spans.
	mock.ExpectQuery("SELECT table_id, ddl_ts, finished, is_syncpoint FROM tidb_cdc.ddl_ts_v1 WHERE (ticdc_cluster_id, changefeed, table_id) " +
		"IN (('default', 'test/test', 20), ('default', 'test/test', 21), ('default', 'test/test', -1))").
		WillReturnRows(sqlmock.NewRows([]string{"table_id", "ddl_ts", "finished", "is_syncpoint"}).AddRow(20, 100, true, false))
	starts, _, skipDML, err := sink.GetTableRecoveryInfo([]int64{20, 21}, []int64{90, 90}, false)
	require.NoError(t, err)
	require.Equal(t, []int64{100, 90}, starts)
	require.Equal(t, []bool{false, false}, skipDML)
	mock.ExpectClose()
	sink.Close()
	require.NoError(t, mock.ExpectationsWereMet())
}
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
