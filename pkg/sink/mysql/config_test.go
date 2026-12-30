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
	"bufio"
	"context"
	"database/sql"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	gmysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/failpoint"
	bf "github.com/pingcap/ticdc/pkg/binlog-filter"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
)

type preparedStmtQueryFailure struct {
	server.EmptyHandler
	cancel context.CancelFunc
}

// Flush the row and its EOF packet together. The driver's max_allowed_packet
// probe reads the value from a buffer that can be reused on the next read.
type bufferedResponse struct {
	net.Conn
	writer *bufio.Writer
}

func (c bufferedResponse) Write(data []byte) (int, error) {
	return c.writer.Write(data)
}

func (h preparedStmtQueryFailure) HandleQuery(query string) (*gmysql.Result, error) {
	var value string
	switch strings.ToLower(query) {
	case "select @@global.max_prepared_stmt_count;":
		return nil, gmysql.NewError(gmysql.ER_UNKNOWN_ERROR, "prepared statement limit unavailable")
	case "select @@max_allowed_packet":
		value = "67108864"
	case "select version()":
		// The DML pool is open, and the next query uses the caller's context.
		if h.cancel != nil {
			h.cancel()
		}
		value = "8.0.36"
	default:
		return nil, nil
	}
	rs, err := gmysql.BuildSimpleResultset([]string{"value"}, [][]any{{value}}, false)
	return gmysql.NewResult(rs), err
}

func (h preparedStmtQueryFailure) serve(listener net.Listener) error {
	s := server.NewServer("8.0.36", gmysql.DEFAULT_COLLATION_ID, gmysql.AUTH_NATIVE_PASSWORD, nil, nil)
	// GenerateDSN opens a probe connection before the DML pool is created.
	for range 2 {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
			return err
		}
		c, err := s.NewConn(conn, "root", "", h)
		if err != nil {
			return err
		}
		writer := bufio.NewWriter(conn)
		c.Conn.Conn = bufferedResponse{conn, writer}
		for !c.Closed() {
			if err := c.HandleCommand(); err != nil {
				return err
			}
			if err := writer.Flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestMysqlConfigClosesPoolOnQueryError(t *testing.T) {
	for _, name := range []string{"query error", "canceled context"} {
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer listener.Close() // Unblock Accept if the client exits early.
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			handler := preparedStmtQueryFailure{}
			if name == "canceled context" {
				handler.cancel = cancel
			}
			done := make(chan error, 1)
			go func() {
				defer listener.Close()
				done <- handler.serve(listener)
			}()
			uri := &url.URL{Scheme: "mysql", Host: listener.Addr().String()}
			cfg, db, err := NewMysqlConfigAndDB(ctx, common.NewChangefeedID4Test("default", "test"), uri,
				&config.ChangefeedConfig{TimeZone: "UTC", SinkConfig: &config.SinkConfig{}})
			if handler.cancel != nil {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorContains(t, err, "prepared statement limit unavailable")
			}
			require.Nil(t, cfg)
			require.Nil(t, db)
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("DML connection was not closed")
			}
		})
	}
}

func TestGenerateDSNByConfig(t *testing.T) {
	t.Parallel()
	testDefaultConfig := func() {
		db, err := MockTestDB(false)
		require.Nil(t, err)
		defer db.Close()

		dsn, err := dmysql.ParseDSN("root:123456@tcp(127.0.0.1:4000)/")
		require.Nil(t, err)
		cfg := New()
		dsnStr, err := generateDSNByConfig(dsn, cfg, db)
		require.Nil(t, err)
		expectedCfg := []string{
			"tidb_txn_mode=optimistic",
			"readTimeout=2m",
			"writeTimeout=2m",
			"allow_auto_random_explicit_insert=1",
			"transaction_isolation=%22READ-COMMITTED%22",
			"charset=utf8mb4",
			"tidb_placement_mode=%22ignore%22",
		}
		for _, param := range expectedCfg {
			require.Contains(t, dsnStr, param)
		}
		require.False(t, strings.Contains(dsnStr, "time_zone"))
	}

	testActiveActiveDefaultTiDBTxnMode := func() {
		dsn, err := dmysql.ParseDSN("root:123456@tcp(127.0.0.1:4000)/")
		require.Nil(t, err)

		checkTxnMode := func(cfg *Config, expectedTxnMode string) {
			db, mock, err := sqlmock.New()
			require.Nil(t, err)
			columns := []string{"Variable_name", "Value"}
			mock.ExpectQuery("show session variables like 'allow_auto_random_explicit_insert';").WillReturnRows(
				sqlmock.NewRows(columns).AddRow("allow_auto_random_explicit_insert", "0"),
			)
			mock.ExpectQuery("show session variables like 'tidb_txn_mode';").WillReturnRows(
				sqlmock.NewRows(columns).AddRow("tidb_txn_mode", expectedTxnMode),
			)
			mock.ExpectQuery("show session variables like 'transaction_isolation';").WillReturnRows(
				sqlmock.NewRows(columns).AddRow("transaction_isolation", "REPEATED-READ"),
			)
			mock.ExpectQuery("show session variables like 'tidb_placement_mode';").
				WillReturnRows(
					sqlmock.NewRows(columns).
						AddRow("tidb_placement_mode", "IGNORE"),
				)
			mock.ExpectQuery("show session variables like 'tidb_enable_external_ts_read';").
				WillReturnRows(
					sqlmock.NewRows(columns).
						AddRow("tidb_enable_external_ts_read", "OFF"),
				)
			mock.ExpectClose()

			dsnStr, err := generateDSNByConfig(dsn, cfg, db)
			require.Nil(t, err)
			require.Contains(t, dsnStr, "tidb_txn_mode="+expectedTxnMode)
			require.Nil(t, db.Close())
			require.Nil(t, mock.ExpectationsWereMet())
		}

		cfg := New()
		cfg.IsTiDB = true
		cfg.EnableActiveActive = true
		checkTxnMode(cfg, txnModePessimistic)

		cfg = New()
		cfg.IsTiDB = true
		cfg.EnableActiveActive = true
		cfg.tidbTxnModeSpecified = true
		checkTxnMode(cfg, txnModeOptimistic)
	}

	testTimezoneParam := func() {
		db, err := MockTestDB(false)
		require.Nil(t, err)
		defer db.Close()

		dsn, err := dmysql.ParseDSN("root:123456@tcp(127.0.0.1:4000)/")
		require.Nil(t, err)
		cfg := New()
		cfg.Timezone = `"UTC"`
		dsnStr, err := generateDSNByConfig(dsn, cfg, db)
		require.Nil(t, err)
		require.True(t, strings.Contains(dsnStr, "time_zone=%22UTC%22"))
	}

	testTimeoutConfig := func() {
		db, err := MockTestDB(false)
		require.Nil(t, err)
		defer db.Close()

		dsn, err := dmysql.ParseDSN("root:123456@tcp(127.0.0.1:4000)/")
		require.Nil(t, err)
		uri, err := url.Parse("mysql://127.0.0.1:3306/?read-timeout=4m&write-timeout=5m&timeout=3m")
		require.Nil(t, err)
		cfg := New()

		changefeedConfig := &config.ChangefeedConfig{
			TimeZone: "UTC",
			SinkConfig: &config.SinkConfig{
				TiDBSourceID: 1,
			},
		}
		err = cfg.Apply(uri, common.NewChangefeedID4Test("default", "changefeed-01"), changefeedConfig)
		require.Nil(t, err)
		dsnStr, err := generateDSNByConfig(dsn, cfg, db)
		require.Nil(t, err)
		expectedCfg := []string{
			"readTimeout=4m",
			"writeTimeout=5m",
			"timeout=3m",
		}
		for _, param := range expectedCfg {
			require.True(t, strings.Contains(dsnStr, param))
		}
	}

	testIsolationConfig := func() {
		db, mock, err := sqlmock.New()
		require.Nil(t, err)
		defer db.Close() // nolint:errcheck
		columns := []string{"Variable_name", "Value"}
		mock.ExpectQuery("show session variables like 'allow_auto_random_explicit_insert';").WillReturnRows(
			sqlmock.NewRows(columns).AddRow("allow_auto_random_explicit_insert", "0"),
		)
		mock.ExpectQuery("show session variables like 'tidb_txn_mode';").WillReturnRows(
			sqlmock.NewRows(columns).AddRow("tidb_txn_mode", "pessimistic"),
		)
		// simulate error
		dsn, err := dmysql.ParseDSN("root:123456@tcp(127.0.0.1:4000)/")
		require.Nil(t, err)
		cfg := New()
		var dsnStr string
		_, err = generateDSNByConfig(dsn, cfg, db)
		require.Error(t, err)

		// simulate no transaction_isolation
		mock.ExpectQuery("show session variables like 'allow_auto_random_explicit_insert';").WillReturnRows(
			sqlmock.NewRows(columns).AddRow("allow_auto_random_explicit_insert", "0"),
		)
		mock.ExpectQuery("show session variables like 'tidb_txn_mode';").WillReturnRows(
			sqlmock.NewRows(columns).AddRow("tidb_txn_mode", "pessimistic"),
		)
		mock.ExpectQuery("show session variables like 'transaction_isolation';").WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("show session variables like 'tidb_placement_mode';").
			WillReturnRows(
				sqlmock.NewRows(columns).
					AddRow("tidb_placement_mode", "IGNORE"),
			)
		mock.ExpectQuery("show session variables like 'tidb_enable_external_ts_read';").
			WillReturnRows(
				sqlmock.NewRows(columns).
					AddRow("tidb_enable_external_ts_read", "OFF"),
			)
		dsnStr, err = generateDSNByConfig(dsn, cfg, db)
		require.Nil(t, err)
		expectedCfg := []string{
			"tx_isolation=%22READ-COMMITTED%22",
		}
		for _, param := range expectedCfg {
			require.True(t, strings.Contains(dsnStr, param))
		}

		// simulate transaction_isolation
		mock.ExpectQuery("show session variables like 'allow_auto_random_explicit_insert';").WillReturnRows(
			sqlmock.NewRows(columns).AddRow("allow_auto_random_explicit_insert", "0"),
		)
		mock.ExpectQuery("show session variables like 'tidb_txn_mode';").WillReturnRows(
			sqlmock.NewRows(columns).AddRow("tidb_txn_mode", "pessimistic"),
		)
		mock.ExpectQuery("show session variables like 'transaction_isolation';").WillReturnRows(
			sqlmock.NewRows(columns).AddRow("transaction_isolation", "REPEATED-READ"),
		)
		mock.ExpectQuery("show session variables like 'tidb_placement_mode';").
			WillReturnRows(
				sqlmock.NewRows(columns).
					AddRow("tidb_placement_mode", "IGNORE"),
			)
		mock.ExpectQuery("show session variables like 'tidb_enable_external_ts_read';").
			WillReturnRows(
				sqlmock.NewRows(columns).
					AddRow("tidb_enable_external_ts_read", "OFF"),
			)
		dsnStr, err = generateDSNByConfig(dsn, cfg, db)
		require.Nil(t, err)
		expectedCfg = []string{
			"transaction_isolation=%22READ-COMMITTED%22",
		}
		for _, param := range expectedCfg {
			require.True(t, strings.Contains(dsnStr, param))
		}
	}

	testDefaultConfig()
	testActiveActiveDefaultTiDBTxnMode()
	testTimezoneParam()
	testTimeoutConfig()
	testIsolationConfig()
}

func TestSetDSNReadTimeout(t *testing.T) {
	t.Parallel()

	dsnStr, err := setDSNReadTimeout(
		"root:123456@tcp(127.0.0.1:4000)/?readTimeout=2m&writeTimeout=5m&timeout=3m",
		"10m",
	)
	require.NoError(t, err)

	dsn, err := dmysql.ParseDSN(dsnStr)
	require.NoError(t, err)
	require.Equal(t, 10*time.Minute, dsn.ReadTimeout)
	require.Equal(t, 5*time.Minute, dsn.WriteTimeout)
	require.Equal(t, 3*time.Minute, dsn.Timeout)
}

func TestConfigureControlDBConn(t *testing.T) {
	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	configureControlDBConn(db)

	require.Equal(t, defaultControlDBConns, db.Stats().MaxOpenConnections)

	require.NoError(t, failpoint.Enable("github.com/pingcap/ticdc/pkg/sink/mysql/MySQLSinkForceSingleConnection", "return(true)"))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/ticdc/pkg/sink/mysql/MySQLSinkForceSingleConnection"))
	})

	db, _, err = sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	configureControlDBConn(db)

	if db.Stats().MaxOpenConnections != 1 {
		t.Skip("failpoint rewriting is disabled")
	}
	require.Equal(t, 1, db.Stats().MaxOpenConnections)
}

func TestConfigureDMLDBConn(t *testing.T) {
	require.NoError(t, failpoint.Enable("github.com/pingcap/ticdc/pkg/sink/mysql/MySQLSinkForceSingleConnection", "return(true)"))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable("github.com/pingcap/ticdc/pkg/sink/mysql/MySQLSinkForceSingleConnection"))
	})

	db, _, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	cfg := New()
	cfg.WorkerCount = 3
	configureDMLDBConn(db, cfg)

	// The DDL timestamp failpoint is scoped to the control pool. DML writers must
	// keep their worker-based pool size so table-level DDLs are not blocked by
	// unflushed DML events.
	require.Equal(t, cfg.WorkerCount+dmlDBPrepareExtraConns, db.Stats().MaxOpenConnections)
	require.Equal(t, 4, db.Stats().MaxOpenConnections)
}

func TestApplySinkURIParamsToConfig(t *testing.T) {
	t.Parallel()

	expected := New()
	expected.workerCountSpecified = true
	expected.WorkerCount = 64
	expected.MaxTxnRow = 20
	expected.MaxMultiUpdateRowCount = 80
	expected.MaxMultiUpdateRowSize = 512
	// expected.BatchReplaceEnabled = true
	// expected.BatchReplaceSize = 50
	expected.SafeMode = false
	expected.Timezone = `"UTC"`
	expected.TidbTxnMode = "pessimistic"
	expected.tidbTxnModeSpecified = true
	// expected.EnableOldValue = true
	uriStr := "mysql://127.0.0.1:3306/?time-zone=UTC&worker-count=64&max-txn-row=20" +
		"&max-multi-update-row=80&max-multi-update-row-size=512" +
		"&batch-replace-enable=true&batch-replace-size=50&safe-mode=false" +
		"&tidb-txn-mode=pessimistic"
	uri, err := url.Parse(uriStr)
	require.Nil(t, err)
	cfg := New()
	changefeedConfig := &config.ChangefeedConfig{
		TimeZone: "UTC",
		SinkConfig: &config.SinkConfig{
			TiDBSourceID: 1,
		},
	}
	err = cfg.Apply(uri, common.NewChangefeedID4Test("default", "changefeed-01"), changefeedConfig)
	require.Nil(t, err)

	expected.sinkURI = uri
	require.Equal(t, expected, cfg)
}

func TestApplyDeleteFilter(t *testing.T) {
	t.Parallel()
	uri, err := url.Parse("mysql://127.0.0.1:3306/?batch-dml-enable=true")
	require.NoError(t, err)
	for _, tt := range []struct {
		name     string
		filter   *config.FilterConfig
		expected bool
	}{
		{name: "no filter"},
		{name: "table filter", filter: &config.FilterConfig{Rules: []string{"test.*"}}},
		{name: "delete event", filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"test.t"}, IgnoreEvent: []bf.EventType{bf.DeleteEvent}},
		}}, expected: true},
		{name: "delete expression", filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"test.t"}, IgnoreDeleteValueExpr: new("id > 0")},
		}}, expected: true},
		{name: "empty delete expression", filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"test.t"}, IgnoreDeleteValueExpr: new("")},
		}}},
		{name: "all dml", filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"test.t"}, IgnoreEvent: []bf.EventType{bf.AllDML}},
		}}, expected: true},
		{name: "all events", filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"test.t"}, IgnoreEvent: []bf.EventType{bf.AllEvent}},
		}}, expected: true},
		{name: "other event filters", filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"test.t"}, IgnoreEvent: []bf.EventType{bf.InsertEvent, bf.UpdateEvent}},
			{Matcher: []string{"test.t2"}, IgnoreUpdateNewValueExpr: new("id > 0")},
		}}},
		{name: "delete in a later rule", filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"test.t1"}, IgnoreEvent: []bf.EventType{bf.CreateTable}},
			{Matcher: []string{"test.t"}, IgnoreEvent: []bf.EventType{bf.DeleteEvent}},
		}}, expected: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := New()
			require.NoError(t, cfg.Apply(uri, common.NewChangefeedID4Test("test", "test"), &config.ChangefeedConfig{
				TimeZone: "UTC",
				Filter:   tt.filter,
				SinkConfig: &config.SinkConfig{
					TiDBSourceID: 1,
				},
			}))
			require.Equal(t, tt.expected, cfg.hasDeleteFilter("test", "t"))
			require.False(t, cfg.hasDeleteFilter("test", "unfiltered"))
			// Per-event batching remains enabled, including when the URI enables it.
			require.True(t, cfg.BatchDMLEnable)
		})
	}
}

func TestDeleteFilterTableMatching(t *testing.T) {
	t.Parallel()
	for _, caseSensitive := range []bool{false, true} {
		filters, err := buildDeleteEventFilters(&config.ChangefeedConfig{
			CaseSensitive: caseSensitive,
			Filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
				// Exclusion in one rule must not override a separate matching rule.
				{Matcher: []string{"test.reincluded"}, IgnoreEvent: []bf.EventType{bf.DeleteEvent}},
				{Matcher: []string{"test.*", "!test.unfiltered", "!test.reincluded"}, IgnoreEvent: []bf.EventType{bf.DeleteEvent}},
				{Matcher: []string{"other.t"}, IgnoreEvent: []bf.EventType{bf.DeleteEvent}},
				{Matcher: []string{"test.unfiltered"}, IgnoreEvent: []bf.EventType{bf.UpdateEvent}},
				{Matcher: []string{"expr.*", "!expr.skip"}, IgnoreDeleteValueExpr: new("id > 0")},
			}},
		})
		require.NoError(t, err)
		cfg := New()
		cfg.deleteEventFilters = filters
		for _, tt := range []struct {
			schema   string
			table    string
			expected bool
		}{
			{"test", "t", true},
			{"test", "unfiltered", false},
			{"test", "reincluded", true},
			{"other", "t", true},
			{"other", "unfiltered", false},
			{"TEST", "T", !caseSensitive},
			{"expr", "t", true},
			{"expr", "skip", false},
			{"EXPR", "T", false},
		} {
			require.Equal(t, tt.expected, cfg.hasDeleteFilter(tt.schema, tt.table),
				"caseSensitive=%t, table=%s.%s", caseSensitive, tt.schema, tt.table)
		}
	}

	_, err := buildDeleteEventFilters(&config.ChangefeedConfig{
		Filter: &config.FilterConfig{EventFilters: []*config.EventFilterRule{
			{Matcher: []string{"invalid"}, IgnoreEvent: []bf.EventType{bf.DeleteEvent}},
		}},
	})
	require.ErrorContains(t, err, "ErrFilterRuleInvalid")
}

func TestApplyAsyncDDLTimeout(t *testing.T) {
	t.Parallel()

	newChangefeedConfig := func(mysqlConfig *config.MySQLConfig) *config.ChangefeedConfig {
		return &config.ChangefeedConfig{
			TimeZone: "UTC",
			SinkConfig: &config.SinkConfig{
				TiDBSourceID: 1,
				MySQLConfig:  mysqlConfig,
			},
		}
	}

	cases := []struct {
		name                    string
		uri                     string
		mysqlConfig             *config.MySQLConfig
		expectedReadTimeout     string
		expectedAsyncDDLTimeout string
	}{
		{
			name:                    "default async ddl timeout",
			uri:                     "mysql://127.0.0.1:3306/?read-timeout=4m",
			expectedReadTimeout:     "4m",
			expectedAsyncDDLTimeout: defaultAsyncDDLTimeout,
		},
		{
			name:                    "sink uri async ddl timeout",
			uri:                     "mysql://127.0.0.1:3306/?read-timeout=4m&async-ddl-timeout=30m",
			expectedReadTimeout:     "4m",
			expectedAsyncDDLTimeout: "30m",
		},
		{
			name: "config async ddl timeout",
			uri:  "mysql://127.0.0.1:3306/?read-timeout=4m",
			mysqlConfig: &config.MySQLConfig{
				AsyncDDLTimeout: util.AddressOf("20m"),
			},
			expectedReadTimeout:     "4m",
			expectedAsyncDDLTimeout: "20m",
		},
		{
			name: "sink uri async ddl timeout overrides config",
			uri:  "mysql://127.0.0.1:3306/?read-timeout=4m&async-ddl-timeout=30m",
			mysqlConfig: &config.MySQLConfig{
				AsyncDDLTimeout: util.AddressOf("20m"),
			},
			expectedReadTimeout:     "4m",
			expectedAsyncDDLTimeout: "30m",
		},
		{
			name: "config read timeout does not change async ddl timeout",
			uri:  "mysql://127.0.0.1:3306/",
			mysqlConfig: &config.MySQLConfig{
				ReadTimeout: util.AddressOf("6m"),
			},
			expectedReadTimeout:     "6m",
			expectedAsyncDDLTimeout: defaultAsyncDDLTimeout,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			uri, err := url.Parse(tc.uri)
			require.NoError(t, err)
			cfg := New()
			err = cfg.Apply(uri, common.NewChangefeedID4Test("default", "changefeed-01"), newChangefeedConfig(tc.mysqlConfig))
			require.NoError(t, err)

			require.Equal(t, tc.expectedReadTimeout, cfg.ReadTimeout)
			require.Equal(t, tc.expectedAsyncDDLTimeout, cfg.AsyncDDLTimeout)
		})
	}
}

func TestApplyTxnOrderTables(t *testing.T) {
	uri, err := url.Parse("mysql://127.0.0.1:3306/")
	require.NoError(t, err)
	changefeedConfig := &config.ChangefeedConfig{
		TimeZone: "UTC", CaseSensitive: true,
		SinkConfig: &config.SinkConfig{MySQLConfig: &config.MySQLConfig{TxnOrderTables: []string{"APP.orders"}}},
	}
	cfg := New()
	require.NoError(t, cfg.Apply(uri, common.NewChangefeedID4Test("test", "ordered"), changefeedConfig))
	require.True(t, cfg.TxnOrderMatcher.Match("APP", "orders"))
	require.False(t, cfg.TxnOrderMatcher.Match("app", "orders"))
	changefeedConfig.SinkConfig.MySQLConfig.TxnOrderTables = []string{"invalid"}
	require.ErrorContains(t, New().Apply(uri, common.NewChangefeedID4Test("test", "invalid"), changefeedConfig), "txn-order-tables")
}

func TestDefaultWorkerCountByDownstream(t *testing.T) {
	t.Parallel()

	cfg := New()
	cfg.IsTiDB = true
	cfg.setWorkerCountByDownstream()
	require.Equal(t, DefaultTiDBWorkerCount, cfg.WorkerCount)

	cfg = New()
	cfg.IsTiDB = false
	cfg.setWorkerCountByDownstream()
	require.Equal(t, DefaultMySQLWorkerCount, cfg.WorkerCount)

	cfg = New()
	cfg.workerCountSpecified = true
	cfg.WorkerCount = 123
	cfg.IsTiDB = false
	cfg.setWorkerCountByDownstream()
	require.Equal(t, 123, cfg.WorkerCount)
}

func TestParseSinkURIOverride(t *testing.T) {
	t.Parallel()

	cases := []struct {
		uri     string
		checker func(*Config)
	}{{
		uri: "mysql://127.0.0.1:3306/",
		checker: func(sp *Config) {
			require.True(t, sp.MultiStmtEnable)
			require.True(t, sp.BatchDMLEnable)
			require.True(t, sp.CachePrepStmts)
			require.True(t, sp.EnableDDLTs)
			require.False(t, sp.HasVectorType)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?worker-count=2147483648", // int32 max
		checker: func(sp *Config) {
			require.EqualValues(t, sp.WorkerCount, maxWorkerCount)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?max-txn-row=2147483648", // int32 max
		checker: func(sp *Config) {
			require.EqualValues(t, sp.MaxTxnRow, maxMaxTxnRow)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?max-multi-update-row=2147483648", // int32 max
		checker: func(sp *Config) {
			require.EqualValues(t, sp.MaxMultiUpdateRowCount, maxMaxMultiUpdateRowCount)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?max-multi-update-row-size=2147483648", // int32 max
		checker: func(sp *Config) {
			require.EqualValues(t, sp.MaxMultiUpdateRowSize, maxMaxMultiUpdateRowSize)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?tidb-txn-mode=badmode",
		checker: func(sp *Config) {
			require.EqualValues(t, sp.TidbTxnMode, defaultTiDBTxnMode)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?multi-stmt-enable=false",
		checker: func(sp *Config) {
			require.False(t, sp.MultiStmtEnable)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?batch-dml-enable=false",
		checker: func(sp *Config) {
			require.False(t, sp.BatchDMLEnable)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?cache-prep-stmts=false",
		checker: func(sp *Config) {
			require.False(t, sp.CachePrepStmts)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?enable-ddl-ts=false",
		checker: func(sp *Config) {
			require.False(t, sp.EnableDDLTs)
		},
	}, {
		uri: "mysql://127.0.0.1:3306/?has-vector-type=true",
		checker: func(sp *Config) {
			require.True(t, sp.HasVectorType)
		},
	}}
	var uri *url.URL
	var err error
	for _, cs := range cases {
		if cs.uri != "" {
			uri, err = url.Parse(cs.uri)
			require.Nil(t, err)
		} else {
			uri = nil
		}
		cfg := New()
		changefeedConfig := &config.ChangefeedConfig{
			TimeZone: "UTC",
			SinkConfig: &config.SinkConfig{
				TiDBSourceID: 1,
			},
		}
		err = cfg.Apply(uri, common.NewChangefeedID4Test("default", "changefeed-01"), changefeedConfig)
		require.Nil(t, err)
		cs.checker(cfg)
	}
}

func TestParseSinkURIBadQueryString(t *testing.T) {
	t.Parallel()

	uris := []string{
		"",
		"postgre://127.0.0.1:3306",
		"mysql://127.0.0.1:3306/?worker-count=not-number",
		"mysql://127.0.0.1:3306/?worker-count=-1",
		"mysql://127.0.0.1:3306/?worker-count=0",
		"mysql://127.0.0.1:3306/?max-txn-row=not-number",
		"mysql://127.0.0.1:3306/?max-txn-row=-1",
		"mysql://127.0.0.1:3306/?max-txn-row=0",
		"mysql://127.0.0.1:3306/?ssl-ca=only-ca-exists",
		// "mysql://127.0.0.1:3306/?batch-replace-enable=not-bool",
		// "mysql://127.0.0.1:3306/?batch-replace-enable=true&batch-replace-size=not-number",
		"mysql://127.0.0.1:3306/?safe-mode=not-bool",
		"mysql://127.0.0.1:3306/?time-zone=badtz",
		"mysql://127.0.0.1:3306/?write-timeout=badduration",
		"mysql://127.0.0.1:3306/?read-timeout=badduration",
		"mysql://127.0.0.1:3306/?timeout=badduration",
		"mysql://127.0.0.1:3306/?async-ddl-timeout=badduration",
	}
	var uri *url.URL
	var err error
	for _, uriStr := range uris {
		if uriStr != "" {
			uri, err = url.Parse(uriStr)
			require.Nil(t, err)
		} else {
			uri = nil
		}
		cfg := New()
		canalJsonProtocol := "canal-json"
		changefeedConfig := &config.ChangefeedConfig{
			// SinkURI: "tidb://root:@127.0.0.1:4000?dry-run=true",
			SinkURI: "kafka://127.0.0.1:9094/hyy?protocol=canal-json&kafka-version=2.4.0&max-message-bytes=67108864&replication-factor=1",
			Filter:  &config.FilterConfig{},
			SinkConfig: &config.SinkConfig{
				Protocol:     &canalJsonProtocol,
				TiDBSourceID: 1,
			},
		}
		err = cfg.Apply(uri, common.NewChangefeedID4Test("default", "changefeed-01"), changefeedConfig)
		require.Error(t, err)
	}
}

func TestCheckTiDBVariable(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.Nil(t, err)
	defer db.Close() //nolint:errcheck
	columns := []string{"Variable_name", "Value"}

	mock.ExpectQuery("show session variables like 'allow_auto_random_explicit_insert';").WillReturnRows(
		sqlmock.NewRows(columns).AddRow("allow_auto_random_explicit_insert", "0"),
	)
	val, err := checkTiDBVariable(db, "allow_auto_random_explicit_insert", "1")
	require.Nil(t, err)
	require.Equal(t, "1", val)

	mock.ExpectQuery("show session variables like 'no_exist_variable';").WillReturnError(sql.ErrNoRows)
	val, err = checkTiDBVariable(db, "no_exist_variable", "0")
	require.Nil(t, err)
	require.Equal(t, "", val)

	mock.ExpectQuery("show session variables like 'version';").WillReturnError(sql.ErrConnDone)
	_, err = checkTiDBVariable(db, "version", "5.7.25-TiDB-v4.0.0")
	require.NotNil(t, err)
	require.Regexp(t, ".*"+sql.ErrConnDone.Error(), err.Error())
}

func TestApplyTimezone(t *testing.T) {
	t.Parallel()

	localTimezone, err := util.GetTimezone("Local")
	require.Nil(t, err)

	for _, test := range []struct {
		name                 string
		noChangefeedTimezone bool
		changefeedTimezone   string
		serverTimezone       *time.Location
		expected             string
		expectedHasErr       bool
		expectedErr          string
	}{
		{
			name:                 "no changefeed timezone",
			noChangefeedTimezone: true,
			serverTimezone:       time.UTC,
			expected:             "",
			expectedHasErr:       false,
		},
		{
			name:                 "empty changefeed timezone",
			noChangefeedTimezone: false,
			changefeedTimezone:   "",
			serverTimezone:       time.UTC,
			expected:             "",
			expectedHasErr:       false,
		},
		{
			name:                 "normal changefeed timezone",
			noChangefeedTimezone: false,
			changefeedTimezone:   "UTC",
			serverTimezone:       time.UTC,
			expected:             "\"UTC\"",
			expectedHasErr:       false,
		},
		{
			name:                 "local timezone",
			noChangefeedTimezone: false,
			changefeedTimezone:   "Local",
			serverTimezone:       localTimezone,
			expected:             "\"" + localTimezone.String() + "\"",
			expectedHasErr:       false,
		},
		{
			name:                 "sink-uri timezone different from server timezone",
			noChangefeedTimezone: false,
			changefeedTimezone:   "UTC",
			serverTimezone:       localTimezone,
			expectedHasErr:       true,
			expectedErr:          "Please make sure that the timezone of the TiCDC server",
		},
		{
			name:                 "unsupported timezone format",
			noChangefeedTimezone: false,
			changefeedTimezone:   "%2B08%3A00", // +08:00
			serverTimezone:       time.UTC,
			expectedHasErr:       true,
			expectedErr:          "unknown time zone +08:00",
		},
	} {
		tc := test
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cfg := New()
			sinkURI := "mysql://127.0.0.1:3306"
			if !tc.noChangefeedTimezone {
				sinkURI = sinkURI + "?time-zone=" + tc.changefeedTimezone
			}
			uri, err := url.Parse(sinkURI)
			require.Nil(t, err)
			changefeedConfig := &config.ChangefeedConfig{
				TimeZone: test.serverTimezone.String(),
				SinkConfig: &config.SinkConfig{
					TiDBSourceID: 1,
				},
			}
			err = cfg.Apply(uri, common.NewChangefeedID4Test("default", "changefeed-01"), changefeedConfig)
			if tc.expectedHasErr {
				require.NotNil(t, err)
				require.Contains(t, err.Error(), tc.expectedErr)
			} else {
				require.Nil(t, err)
				require.Equal(t, tc.expected, cfg.Timezone)
			}
		})
	}
}
