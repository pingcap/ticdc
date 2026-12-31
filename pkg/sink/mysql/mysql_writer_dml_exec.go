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
	"database/sql"
	"database/sql/driver"
	"strings"
	"sync"
	"time"

	dmysql "github.com/go-sql-driver/mysql"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/retry"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"go.uber.org/zap"
)

// Cap pooled args at 16384 (~640 KiB at 40 B per driver.NamedValue) so oversized
// wide-table spikes are GC'd while sync.Pool shares common buffers across writers and frees them when idle.
const maxRetainedMultiStmtArgsCap = 16384

// execDMLWithMaxRetries executes prepared DMLs with retry/backoff handling.
func (w *Writer) execDMLWithMaxRetries(dmls *preparedDMLs) error {
	if len(dmls.sqls) != len(dmls.values) || len(dmls.sqls) != len(dmls.rowTypes) {
		return errors.ErrUnexpected.FastGen(
			"unexpected number of sqls and values or rowTypes, sqls is %s, values is %s, row types is %s",
			dmls.sqls, util.RedactAny(dmls.values), dmls.rowTypes,
		)
	}

	// approximateSize is multiplied by 2 because in extreme circustumas, every
	// byte in dmls can be escaped and adds one byte.
	fallbackToSeqWay := dmls.approximateSize*2 > w.cfg.MaxAllowedPacket

	writeTimeout, _ := time.ParseDuration(w.cfg.WriteTimeout)
	writeTimeout += networkDriftDuration

	tryExec := func() error {
		start := time.Now()
		for {
			var admissionStarted time.Time
			if w.snapshotSQL != nil {
				admissionStarted = time.Now()
			}
			if !w.grantWrite() {
				return errors.Trace(w.ctx.Err())
			}
			if w.snapshotSQL != nil {
				w.snapshotSQL.observe("sql_write_gate", admissionStarted)
			}
			admitted, err := w.dmlSession.withConn(w, writeTimeout, func() bool {
				return w.writeGate == nil || w.writeGate.IsWritable()
			}, func(conn *sql.Conn) error {
				if w.snapshotSQL != nil {
					return w.snapshotExecute(conn, dmls, writeTimeout)
				}
				if fallbackToSeqWay || !w.cfg.MultiStmtEnable {
					// use sequence way to execute the dmls
					tx, err := conn.BeginTx(w.ctx, nil)
					if err != nil {
						return errors.Trace(err)
					}

					err = w.sequenceExecute(dmls, tx, writeTimeout)
					if err != nil {
						return err
					}

					if err = tx.Commit(); err != nil {
						return err
					}

					return nil
				}

				// use multi stmt way to execute the dmls
				if err := w.multiStmtExecute(conn, dmls, writeTimeout); err != nil {
					log.Warn("multiStmtExecute failed, fallback to sequence way",
						zap.String("keyspace", w.ChangefeedID.Keyspace()),
						zap.String("changefeedID", w.ChangefeedID.Name()),
						zap.Int("writerID", w.id),
						zap.String("sql", dmls.LogWithoutValues()),
						zap.Error(err))
					fallbackToSeqWay = true
					return err
				}
				return nil
			})
			if err != nil {
				return err
			}
			if admitted {
				duration := time.Since(start)
				if duration > w.cfg.SlowQuery {
					log.Info("slow query",
						zap.String("keyspace", w.ChangefeedID.Keyspace()),
						zap.String("changefeedID", w.ChangefeedID.Name()),
						zap.Int("writerID", w.id),
						zap.Duration("duration", duration),
						zap.String("sql", dmls.LogWithoutValues()))
				}
				w.statistics.RecordDMLBatch(dmls.rowCount, dmls.approximateSize)
				return nil
			}
		}
	}
	attempt := 0
	err := retry.Do(w.ctx, func() error {
		attempt++
		failpoint.Inject("MySQLSinkTxnRandomError", func() {
			log.Warn("inject MySQLSinkTxnRandomError")
			err := errors.Trace(driver.ErrBadConn)
			err = w.logDMLTxnErr(err, time.Now(), w.ChangefeedID, dmls, attempt)
			failpoint.Return(err)
		})

		failpoint.Inject("MySQLSinkHangLongTime", func() {
			log.Warn("inject MySQLSinkHangLongTime")
			_ = util.Hang(w.ctx, time.Hour)
		})

		failpoint.Inject("MySQLDuplicateEntryError", func() {
			log.Warn("inject MySQLDuplicateEntryError")
			err := errors.WrapError(errors.ErrMySQLDuplicateEntry, &dmysql.MySQLError{
				Number:  uint16(mysql.ErrDupEntry),
				Message: "Duplicate entry",
			})
			err = w.logDMLTxnErr(err, time.Now(), w.ChangefeedID, dmls, attempt)
			failpoint.Return(err)
		})

		err := tryExec()
		if err != nil {
			return w.logDMLTxnErr(err, time.Now(), w.ChangefeedID, dmls, attempt)
		}
		return nil
	}, retry.WithBackoffBaseDelay(BackoffBaseDelay.Milliseconds()),
		retry.WithBackoffMaxDelay(BackoffMaxDelay.Milliseconds()),
		retry.WithMaxTries(w.cfg.DMLMaxRetry),
		retry.WithIsRetryableErr(isRetryableDMLError))
	if err != nil {
		w.statistics.RecordDMLError()
	}
	return err
}

// sequenceExecute runs each SQL sequentially inside a transaction.
func (w *Writer) sequenceExecute(
	dmls *preparedDMLs, tx *sql.Tx, writeTimeout time.Duration,
) error {
	for i, query := range dmls.sqls {
		args := dmls.values[i]
		ctx, cancelFunc := context.WithTimeout(w.ctx, writeTimeout)

		var prepStmt *sql.Stmt
		if w.cfg.CachePrepStmts {
			if stmt, ok := w.stmtCache.Get(query); ok {
				prepStmt = stmt.(*sql.Stmt)
			} else if stmt, err := w.db.Prepare(query); err == nil {
				prepStmt = stmt
				w.stmtCache.Add(query, stmt)
			} else {
				// Generally it means the downstream database doesn't allow
				// too many preapred statements. So clean some of them.
				w.stmtCache.RemoveOldest()
			}
		}

		var (
			res       sql.Result
			execError error
		)
		if prepStmt == nil {
			res, execError = tx.ExecContext(ctx, query, args...)
		} else {
			//nolint:sqlclosecheck
			res, execError = tx.Stmt(prepStmt).ExecContext(ctx, args...)
		}

		if execError != nil {
			if rbErr := tx.Rollback(); rbErr != nil {
				if !errors.Is(errors.Cause(rbErr), context.Canceled) {
					log.Warn("rollback txn failed",
						zap.String("keyspace", w.ChangefeedID.Keyspace()),
						zap.String("changefeedID", w.ChangefeedID.Name()),
						zap.Int("writerID", w.id),
						zap.Error(rbErr))
				}
			}
			cancelFunc()
			return errors.WrapError(errors.ErrMySQLTxnError, execError)
		}
		if rowsAffected, err := res.RowsAffected(); err != nil {
			log.Warn("get rows affected failed",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Int("writerID", w.id),
				zap.Error(err))
		} else {
			w.recordRowsAffected(rowsAffected, dmls.rowTypes[i])
		}
		cancelFunc()
	}
	return nil
}

var multiStmtArgsPool = sync.Pool{
	New: func() any {
		buf := make([]driver.NamedValue, 0, 256)
		return &buf
	},
}

func buildMultiStmtTxnSQL(sqls []string) string {
	sqlLen := len("BEGIN;") + len(";COMMIT;") + max(len(sqls)-1, 0)
	for _, sqlStr := range sqls {
		sqlLen += len(sqlStr)
	}
	var sqlBuilder strings.Builder
	sqlBuilder.Grow(sqlLen)
	sqlBuilder.WriteString("BEGIN;")
	for i, sqlStr := range sqls {
		if i > 0 {
			sqlBuilder.WriteByte(';')
		}
		sqlBuilder.WriteString(sqlStr)
	}
	sqlBuilder.WriteString(";COMMIT;")
	return sqlBuilder.String()
}

// multiStmtExecute runs SQLs using the multi-statements protocol with an implicit transaction.
func (w *Writer) multiStmtExecute(
	conn *sql.Conn,
	dmls *preparedDMLs, writeTimeout time.Duration,
) error {
	totalArgs := 0
	for _, values := range dmls.values {
		totalArgs += len(values)
	}
	argsBufPtr := multiStmtArgsPool.Get().(*[]driver.NamedValue)
	multiStmtArgs := (*argsBufPtr)[:0]
	if cap(multiStmtArgs) < totalArgs {
		multiStmtArgs = make([]driver.NamedValue, 0, totalArgs)
	}
	defer func() {
		clear(multiStmtArgs)
		if cap(multiStmtArgs) <= maxRetainedMultiStmtArgsCap {
			*argsBufPtr = multiStmtArgs[:0]
		}
		multiStmtArgsPool.Put(argsBufPtr)
	}()
	for _, values := range dmls.values {
		for _, value := range values {
			multiStmtArgs = append(multiStmtArgs, driver.NamedValue{Ordinal: len(multiStmtArgs) + 1, Value: value})
		}
	}

	multiStmtSQLWithTxn := buildMultiStmtTxnSQL(dmls.sqls)

	ctx, cancel := context.WithTimeout(w.ctx, writeTimeout)
	defer cancel()

	// We use conn.Raw to record the all affected rows.
	// See https://github.com/go-sql-driver/mysql/pull/1309
	return conn.Raw(func(raw any) error {
		// Raw bypasses database/sql's argument conversion, so use the driver's checker.
		checker := raw.(driver.NamedValueChecker)
		for i := range multiStmtArgs {
			if err := checker.CheckNamedValue(&multiStmtArgs[i]); err != nil {
				return err
			}
		}
		execer := raw.(driver.ExecerContext)
		// we use ExecContext to reduce the overhead of network latency.
		// conn.ExecContext only use one RTT, while db.Begin + tx.ExecContext + db.Commit need three RTTs.
		// When an error happens before COMMIT, the server session can be left with an open transaction.
		// Best-effort rollback is required to ensure the connection can be safely reused by the pool.
		res, err := execer.ExecContext(ctx, multiStmtSQLWithTxn, multiStmtArgs)
		if err != nil {
			// An error before COMMIT can leave an open transaction. Use the driver
			// directly because Raw already holds the underlying connection's lock.
			rbCtx, rbCancel := context.WithTimeout(w.ctx, writeTimeout)
			_, rbErr := execer.ExecContext(rbCtx, "ROLLBACK", nil)
			rbCancel()
			if rbErr != nil {
				log.Warn("rollback after multi statement exec error failed",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.Int("writerID", w.id),
					zap.Error(rbErr))
			}
			return errors.WrapError(errors.ErrMySQLTxnError, err)
		}
		var rowsAffected int64
		for _, affected := range res.(dmysql.Result).AllRowsAffected() {
			rowsAffected += affected
		}
		w.recordTotalRowsAffected(rowsAffected, int64(len(dmls.sqls)))
		return nil
	})
}

// logDMLTxnErr prints retryable/non-retryable DML execution errors with contextual information.
// sequenceExecute and multiStmtExecute intentionally omit raw SQL and arguments from returned errors
// so that DML SQL and redacted values appear only in this log.
func (w *Writer) logDMLTxnErr(
	err error, start time.Time, changefeed common.ChangeFeedID,
	dmls *preparedDMLs, attempt int,
) error {
	if isRetryableDMLError(err) {
		dmlSummary := dmls.LogWithoutValues()
		if attempt <= 1 || uint64(attempt) >= w.cfg.DMLMaxRetry {
			dmlSummary = dmls.String()
		}
		log.Warn("execute DMLs with error, retry later",
			zap.String("keyspace", changefeed.Keyspace()),
			zap.String("changefeedID", changefeed.Name()),
			zap.Int("attempt", attempt),
			zap.Duration("duration", time.Since(start)),
			zap.Int("count", dmls.rowCount),
			zap.String("dmls", dmlSummary),
			zap.Int("writerID", w.id),
			zap.Error(err))
	} else {
		if !w.checkIsDuplicateEntryError(err) {
			log.Error("execute DMLs with error, can not retry",
				zap.String("keyspace", changefeed.Keyspace()),
				zap.String("changefeedID", changefeed.Name()),
				zap.Int("attempt", attempt),
				zap.Duration("duration", time.Since(start)),
				zap.Int("count", dmls.rowCount),
				zap.String("dmls", dmls.String()),
				zap.Int("writerID", w.id),
				zap.Error(err))
		}
	}
	return err
}
