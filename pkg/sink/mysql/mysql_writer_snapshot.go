// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package mysql

import (
	"context"
	"database/sql"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
)

const snapshotStatementCacheSize = 32

// snapshotSQL belongs to one writer and its dedicated DML session. Statements
// must be invalidated when that session is replaced after an error/idle timeout.
type snapshotSQL struct {
	conn       *sql.Conn
	statements map[string]*sql.Stmt
}

func (s *snapshotSQL) close() {
	for query, stmt := range s.statements {
		_ = stmt.Close()
		delete(s.statements, query)
	}
}

// EnableSnapshotMode opts a snapshot-owned writer into connection-local prepared
// execution. Incremental writers retain their existing execution path.
func (w *Writer) EnableSnapshotMode() {
	w.snapshotSQL = &snapshotSQL{statements: make(map[string]*sql.Stmt)}
}

func (w *Writer) maxInsertRows(table *common.TableInfo) int {
	limit := w.cfg.MaxTxnRow
	if w.snapshotSQL == nil {
		return limit
	}
	// Count generated columns too: this is a conservative bound below the
	// MySQL protocol's 65,535 parameters, including very wide tables.
	limit = min(limit, 60000/max(1, len(table.GetColumns())))
	return max(1, limit)
}

func (w *Writer) snapshotExecute(conn *sql.Conn, dmls *preparedDMLs, timeout time.Duration) error {
	s := w.snapshotSQL
	ctx, cancel := context.WithTimeout(w.ctx, timeout)
	defer cancel()
	if s.conn != conn {
		s.close()
		// Do not depend on the server's global autocommit default. An ACK
		// must mean this statement was committed, not left in a session txn.
		if _, err := conn.ExecContext(ctx, "SET SESSION autocommit = 1"); err != nil {
			return errors.WrapError(errors.ErrMySQLTxnError, err)
		}
		s.conn = conn
	}
	var tx *sql.Tx
	// A single statement is already an atomic transaction in autocommit mode.
	// Preserve one explicit transaction when Flush produces multiple statements.
	if len(dmls.sqls) > 1 {
		var err error
		tx, err = conn.BeginTx(ctx, nil)
		if err != nil {
			return errors.WrapError(errors.ErrMySQLTxnError, err)
		}
		defer func() { _ = tx.Rollback() }() // No-op after a successful Commit.
	}
	for i, query := range dmls.sqls {
		stmt := s.statements[query]
		if stmt == nil {
			// Evict before PREPARE so the server-side count stays bounded, too.
			if len(s.statements) >= snapshotStatementCacheSize {
				for key, old := range s.statements {
					_ = old.Close()
					delete(s.statements, key)
					break
				}
			}
			var err error
			stmt, err = conn.PrepareContext(ctx, query)
			if err != nil {
				return errors.WrapError(errors.ErrMySQLTxnError, err)
			}
			s.statements[query] = stmt
		}
		// Statements and the transaction belong to this exact sql.Conn,
		// serialized by dmlSession. Execute directly in its active transaction;
		// Tx.StmtContext would re-prepare a connection-bound statement.
		res, err := stmt.ExecContext(ctx, dmls.values[i]...)
		if err != nil {
			return errors.WrapError(errors.ErrMySQLTxnError, err)
		}
		if n, err := res.RowsAffected(); err == nil {
			w.recordRowsAffected(n, dmls.rowTypes[i])
		}
	}
	if tx != nil {
		err := tx.Commit()
		if err != nil {
			return errors.WrapError(errors.ErrMySQLTxnError, err)
		}
	}
	return nil
}
