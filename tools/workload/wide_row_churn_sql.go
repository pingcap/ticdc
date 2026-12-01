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

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

const churnCreateTable = "CREATE TABLE IF NOT EXISTS node_2425 (" + `
  __node_id BIGINT(20) NOT NULL,
  __created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  __updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  is_active TINYINT(1) NOT NULL,
  aux_data VARBINARY(65535) DEFAULT NULL,
  created_at VARBINARY(1536) DEFAULT NULL,
  events VARBINARY(32767) DEFAULT NULL,
  hidden VARBINARY(1536) DEFAULT NULL,
  ` + "`key`" + ` VARBINARY(1536) DEFAULT NULL,
  news_type VARBINARY(1536) DEFAULT NULL,
  t VARBINARY(1536) DEFAULT NULL,
  user_id VARBINARY(1536) DEFAULT NULL,
  PRIMARY KEY (__node_id) /*T![clustered_index] CLUSTERED */,
  UNIQUE KEY idx_2425_0 (` + "`key`" + `)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`

const (
	churnUpdateEvents = "UPDATE node_2425 SET events=? WHERE __node_id=?"
	churnUpdateBoth   = "UPDATE node_2425 SET hidden=?, events=? WHERE __node_id=?"
	churnSelectIDs    = "SELECT __node_id FROM node_2425 WHERE __node_id >= ? AND __node_id <= ? ORDER BY __node_id LIMIT ?"

	churnCreatedAt        = "2026-01-01T00:00:00Z"
	churnNewsType         = "article"
	churnT                = "node"
	churnHiddenSize       = 16
	churnUserIDSize       = 16
	churnFixedPayloadSize = len(churnCreatedAt) + len(churnNewsType) + len(churnT) + churnHiddenSize + churnUserIDSize + 8
	churnMaxAuxSize       = 65535
	churnMaxEventsSize    = 32767
	churnMinRowSize       = churnFixedPayloadSize + 2
	churnMaxRowSize       = churnFixedPayloadSize + churnMaxAuxSize + churnMaxEventsSize

	churnInsertArgs     = 6
	churnMaxInsertBatch = 65535 / churnInsertArgs
	churnInsertValue    = "(?,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP,1,?,'" + churnCreatedAt + "',?,?,?,'" + churnNewsType + "','" + churnT + "',?)"
)

// Box shared payload slices once so workers can reuse them as statement parameters.
type churnPayload struct {
	aux, events, hidden, userID any
}

func newChurnPayloads(rowSize int) []churnPayload {
	variableSize := rowSize - churnFixedPayloadSize
	eventsSize := min(max(variableSize*2/3, variableSize-churnMaxAuxSize), churnMaxEventsSize)
	auxSize := variableSize - eventsSize
	rng := rand.NewChaCha8([32]byte{24, 25})
	payloads := make([]churnPayload, min(4096, (16<<20)/rowSize))
	buf := make([]byte, len(payloads)*(variableSize+churnHiddenSize+churnUserIDSize))
	_, _ = rng.Read(buf)
	take := func(size int) []byte {
		chunk := buf[:size:size]
		buf = buf[size:]
		return chunk
	}
	for i := range payloads {
		payloads[i] = churnPayload{aux: take(auxSize), events: take(eventsSize), hidden: take(churnHiddenSize), userID: take(churnUserIDSize)}
	}
	return payloads
}

func appendChurnInsertArgs(args []any, key []byte, id int64, p churnPayload) []any {
	// Big-endian encoding preserves the numeric distribution in the unique index.
	binary.BigEndian.PutUint64(key, uint64(id))
	return append(args, id, p.aux, p.events, p.hidden, key, p.userID)
}

func churnInsertSQL(batch int, prepare bool) string {
	query := "INSERT INTO node_2425 (__node_id,__created_at,__updated_at,is_active,aux_data,created_at,events,hidden,`key`,news_type,t,user_id) VALUES " +
		churnInsertValue + strings.Repeat(","+churnInsertValue, max(0, batch-1))
	if prepare {
		// Re-running prepare fills in missing rows and keeps existing values.
		query += " ON DUPLICATE KEY UPDATE __node_id=__node_id"
	}
	return query
}

func churnDeleteSQL(batch int) string {
	return "DELETE FROM node_2425 WHERE __node_id IN (?" + strings.Repeat(",?", batch-1) + ")"
}

func churnIndexSplitSQL(count int) string {
	var query strings.Builder
	query.WriteString("SPLIT TABLE node_2425 INDEX idx_2425_0 BY ")
	step := churnKeyspace / uint64(count)
	for i := 1; i < count; i++ {
		if i > 1 {
			query.WriteByte(',')
		}
		fmt.Fprintf(&query, "(X'%016x')", uint64(i)*step<<1)
	}
	return query.String()
}

type churnSession struct {
	db         *sql.DB
	conn       *sql.Conn
	metrics    *churnMetrics
	statements map[string]*sql.Stmt
}

func (s *churnSession) close() {
	for _, stmt := range s.statements {
		stmt.Close()
	}
	clear(s.statements)
	if s.conn != nil {
		s.conn.Close()
		s.conn = nil
	}
}

func (s *churnSession) statement(ctx context.Context, query string) (*sql.Stmt, error) {
	if stmt := s.statements[query]; stmt != nil {
		return stmt, nil
	}
	if s.conn == nil {
		conn, err := s.db.Conn(ctx)
		if err != nil {
			return nil, err
		}
		s.conn = conn
	}
	stmt, err := s.conn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	s.statements[query] = stmt
	return stmt, nil
}

func (s *churnSession) exec(ctx context.Context, query string, args []any) (uint64, error) {
	var affected int64
	err := s.retry(ctx, func() error {
		stmt, err := s.statement(ctx, query)
		if err != nil {
			return err
		}
		res, err := stmt.ExecContext(ctx, args...)
		if err != nil {
			return err
		}
		affected, err = res.RowsAffected()
		return err
	})
	return uint64(affected), err
}

func (s *churnSession) readIDs(ctx context.Context, ids []int64, lower, upper int64, limit int) ([]int64, error) {
	start := len(ids)
	err := s.retry(ctx, func() error {
		ids = ids[:start]
		stmt, err := s.statement(ctx, churnSelectIDs)
		if err != nil {
			return err
		}
		s.metrics.sampleQueries.Add(1)
		rows, err := stmt.QueryContext(ctx, lower, upper, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				return err
			}
			ids = append(ids, id)
		}
		return rows.Err()
	})
	return ids, err
}

func (s *churnSession) retry(ctx context.Context, attempt func() error) error {
	for remaining, backoff := 5, 10*time.Millisecond; ; remaining, backoff = remaining-1, backoff*2 {
		err := attempt()
		if err == nil || ctx.Err() != nil {
			return err
		}
		s.metrics.errors.Add(1)
		var networkError net.Error
		reconnect := errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) ||
			errors.Is(err, mysql.ErrInvalidConn) || errors.Is(err, io.EOF) || errors.As(err, &networkError)
		switch churnMySQLErrorNumber(err) {
		case 1205, 1213, 8022, 8028, 9007:
			// Lock timeout, deadlock, TiDB retryable KV/schema error, or write conflict.
		default:
			if !reconnect {
				return err
			}
		}
		if remaining == 0 {
			return err
		}
		if reconnect {
			s.close()
		}
		timer := time.NewTimer(backoff + rand.N(backoff))
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

func churnMySQLErrorNumber(err error) uint16 {
	var mysqlError *mysql.MySQLError
	if errors.As(err, &mysqlError) {
		return mysqlError.Number
	}
	return 0
}

func churnDatabaseError(operation string, err error) error {
	if number := churnMySQLErrorNumber(err); number != 0 {
		return fmt.Errorf("wide_row_churn %s failed (MySQL error %d)", operation, number)
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	// Driver and server errors may contain connection details or row values.
	return fmt.Errorf("wide_row_churn %s failed (%T)", operation, err)
}
