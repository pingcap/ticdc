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
	"database/sql/driver"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/stretchr/testify/require"
)

func TestSequenceExecuteRedactsArgs(t *testing.T) {
	originalMode := errors.RedactLogEnabled.Load()
	t.Cleanup(func() { errors.RedactLogEnabled.Store(originalMode) })

	const rowValue = "sensitive-row-value"
	for _, tt := range []struct {
		name        string
		mode        string
		containsRow bool
	}{
		{name: "redaction disabled", mode: errors.RedactLogDisable, containsRow: true},
		{name: "redaction enabled", mode: errors.RedactLogEnable, containsRow: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			errors.RedactLogEnabled.Store(tt.mode)
			db, mock := newTestMockDB(t)
			defer db.Close()

			mock.ExpectBegin()
			mock.ExpectExec("INSERT INTO t VALUES (?)").
				WithArgs(rowValue).
				WillReturnError(errors.New("exec failed"))
			mock.ExpectRollback()

			tx, err := db.Begin()
			require.NoError(t, err)
			cfg := New()
			cfg.CachePrepStmts = false
			writer := &Writer{ctx: context.Background(), cfg: cfg}
			dmls := &preparedDMLs{
				sqls:   []string{"INSERT INTO t VALUES (?)"},
				values: [][]any{{rowValue}},
			}

			err = writer.sequenceExecute(dmls, tx, time.Second)
			require.ErrorIs(t, err, errors.ErrMySQLTxnError)
			require.NotContains(t, err.Error(), rowValue)
			if tt.containsRow {
				require.Contains(t, dmls.String(), rowValue)
			} else {
				require.NotContains(t, dmls.String(), rowValue)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestMultiStmtExecuteRedactsArgs(t *testing.T) {
	originalMode := errors.RedactLogEnabled.Load()
	t.Cleanup(func() { errors.RedactLogEnabled.Store(originalMode) })

	const (
		rowValue = "sensitive-row-value"
		query    = "BEGIN;INSERT INTO t VALUES (?);COMMIT;"
	)
	for _, tt := range []struct {
		name        string
		mode        string
		containsRow bool
	}{
		{name: "redaction disabled", mode: errors.RedactLogDisable, containsRow: true},
		{name: "redaction enabled", mode: errors.RedactLogEnable, containsRow: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			errors.RedactLogEnabled.Store(tt.mode)
			db, mock := newTestMockDB(t)
			defer db.Close()

			mock.ExpectExec(query).
				WithArgs(rowValue).
				WillReturnError(errors.New("exec failed"))
			mock.ExpectExec("ROLLBACK").WillReturnResult(nil)

			conn, err := db.Conn(context.Background())
			require.NoError(t, err)
			defer conn.Close()
			writer := &Writer{ctx: context.Background()}
			dmls := &preparedDMLs{
				sqls:   []string{"INSERT INTO t VALUES (?)"},
				values: [][]any{{rowValue}},
			}

			err = writer.multiStmtExecute(conn, dmls, time.Second)
			require.ErrorIs(t, err, errors.ErrMySQLTxnError)
			require.NotContains(t, err.Error(), rowValue)
			if tt.containsRow {
				require.Contains(t, dmls.String(), rowValue)
			} else {
				require.NotContains(t, dmls.String(), rowValue)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestMultiStmtExecuteBufferReuseAndSinglePassSQL(t *testing.T) {
	db, mock := newTestMockDB(t)
	defer db.Close()

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()

	writer := &Writer{ctx: t.Context(), cfg: New()}
	sentinelErr := errors.New("sentinel exec stop")

	mock.ExpectExec("BEGIN;INSERT INTO t VALUES (?,?);UPDATE t SET v = ? WHERE id = ?;COMMIT;").
		WithArgs(int64(1), "a", "b", int64(1)).
		WillReturnError(sentinelErr)
	mock.ExpectExec("ROLLBACK").WillReturnResult(sqlmock.NewResult(0, 0))
	dmls1 := &preparedDMLs{
		sqls:   []string{"INSERT INTO t VALUES (?,?)", "UPDATE t SET v = ? WHERE id = ?"},
		values: [][]any{{int64(1), "a"}, {"b", int64(1)}},
	}
	err = writer.multiStmtExecute(conn, dmls1, time.Second)
	require.ErrorIs(t, err, errors.ErrMySQLTxnError)
	bufPtr := multiStmtArgsPool.Get().(*[]driver.NamedValue)
	require.Empty(t, *bufPtr)
	for _, nv := range (*bufPtr)[:cap(*bufPtr)] {
		require.Nil(t, nv.Value)
		require.Zero(t, nv.Ordinal)
	}
	multiStmtArgsPool.Put(bufPtr)

	mock.ExpectExec("BEGIN;DELETE FROM t WHERE id = ?;COMMIT;").
		WithArgs(int64(99)).
		WillReturnError(sentinelErr)
	mock.ExpectExec("ROLLBACK").WillReturnResult(sqlmock.NewResult(0, 0))
	dmls2 := &preparedDMLs{
		sqls:   []string{"DELETE FROM t WHERE id = ?"},
		values: [][]any{{int64(99)}},
	}
	err = writer.multiStmtExecute(conn, dmls2, time.Second)
	require.ErrorIs(t, err, errors.ErrMySQLTxnError)
	bufPtr = multiStmtArgsPool.Get().(*[]driver.NamedValue)
	require.Empty(t, *bufPtr)
	for _, nv := range (*bufPtr)[:cap(*bufPtr)] {
		require.Nil(t, nv.Value)
		require.Zero(t, nv.Ordinal)
	}
	multiStmtArgsPool.Put(bufPtr)
	require.NoError(t, mock.ExpectationsWereMet())
}
