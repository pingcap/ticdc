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
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	plog "github.com/pingcap/log"
	"go.uber.org/zap"
)

const (
	churnDefaultRowSize     = 3600
	churnKeyspace           = uint64(1) << 62 // One logical slot per pair of signed, nonnegative BIGINTs.
	churnMaxDeleteBatch     = 100
	churnSamplesPerRange    = 128
	churnSampleRanges       = 4
	churnInsertKeysRandom   = "random"
	churnInsertKeysAdjacent = "adjacent"
)

func (c *WorkloadConfig) validateWideRowChurn() error {
	switch {
	case c.Action != "prepare" && c.Action != "write":
		return errors.New("wide_row_churn supports -action=prepare or -action=write")
	case c.DBPrefix != "" || c.DBNum != 1 || c.TableCount != 1 || (c.TableStartIndex != 0 && c.TableStartIndex != 2425):
		return errors.New("wide_row_churn uses one database and the table node_2425")
	case c.BatchInTxn || c.PercentageForUpdate != 0 || c.PercentageForDelete != 0 || c.DDLConfigPath != "":
		return errors.New("wide_row_churn uses a fixed autocommit write mix and requires no DDL config")
	case c.Thread < 1:
		return errors.New("wide_row_churn requires a positive -thread")
	case c.Action == "prepare" && (c.BatchSize < 1 || c.BatchSize > churnMaxInsertBatch):
		return fmt.Errorf("wide_row_churn prepare requires -batch-size between 1 and %d", churnMaxInsertBatch)
	case c.Action == "write" && (c.WriteInsertBatchSize < 1 || c.WriteInsertBatchSize > churnMaxInsertBatch):
		return errInvalidWriteInsertBatchSize.FastGenByArgs(c.WriteInsertBatchSize, churnMaxInsertBatch)
	case c.Action == "write" && c.WriteInsertKeyMode != churnInsertKeysRandom && c.WriteInsertKeyMode != churnInsertKeysAdjacent:
		return errInvalidWriteInsertKeyMode.FastGenByArgs(c.WriteInsertKeyMode)
	case c.Action == "write" && c.WriteInsertKeyMode == churnInsertKeysAdjacent && uint64(c.WriteInsertBatchSize) > churnKeyspace/uint64(c.Thread):
		return errWriteInsertRangeTooSmall.FastGenByArgs(c.WriteInsertBatchSize, c.Thread)
	case c.Action == "prepare" && c.TotalRowCount > churnKeyspace:
		return fmt.Errorf("wide_row_churn prepare supports at most %d rows", churnKeyspace)
	case c.RowSize < churnMinRowSize || c.RowSize > churnMaxRowSize:
		return fmt.Errorf("wide_row_churn requires -row-size between %d and %d", churnMinRowSize, churnMaxRowSize)
	case c.PreSplitRegions < 0 || c.PreSplitRegions == 1 || c.PreSplitRegions > 1000:
		return errors.New("wide_row_churn requires -pre-split-regions to be 0 or between 2 and 1000")
	case c.PreSplitRegions > 0 && (c.Action != "prepare" || c.SkipCreateTable):
		return errors.New("wide_row_churn Region splitting requires prepare with table creation enabled")
	}
	return nil
}

type churnMetrics struct {
	prepared         atomic.Uint64
	inserted         atomic.Uint64
	updated          atomic.Uint64
	deleted          atomic.Uint64
	deleteStatements atomic.Uint64
	sampleQueries    atomic.Uint64
	sampleMisses     atomic.Uint64
	errors           atomic.Uint64
}

func (m *churnMetrics) report(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	last := time.Now()
	var lastInserted, lastUpdated, lastDeleted uint64
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
		}
		now := time.Now()
		elapsed := now.Sub(last).Seconds()
		inserted, updated, deleted := m.inserted.Load(), m.updated.Load(), m.deleted.Load()
		plog.Info("wide row churn workload progress",
			zap.Uint64("preparedRows", m.prepared.Load()),
			zap.Uint64("insertedRows", inserted),
			zap.Uint64("updatedRows", updated),
			zap.Uint64("deletedRows", deleted),
			zap.Uint64("deleteStatements", m.deleteStatements.Load()),
			zap.Uint64("sampleQueries", m.sampleQueries.Load()),
			zap.Uint64("sampleMisses", m.sampleMisses.Load()),
			zap.Uint64("errors", m.errors.Load()),
			zap.Int("insertRowsPerSecond", int(float64(inserted-lastInserted)/elapsed)),
			zap.Int("updateRowsPerSecond", int(float64(updated-lastUpdated)/elapsed)),
			zap.Int("deleteRowsPerSecond", int(float64(deleted-lastDeleted)/elapsed)))
		last, lastInserted, lastUpdated, lastDeleted = now, inserted, updated, deleted
		if ctx.Err() != nil {
			return
		}
	}
}

func (app *WorkloadApp) runWideRowChurn() error {
	config := app.Config
	db := app.DBManager.GetDBs()[0].DB
	defer db.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if config.Action == "prepare" && !config.SkipCreateTable {
		if _, err := db.ExecContext(ctx, churnCreateTable); err != nil {
			return churnDatabaseError("create table", err)
		}
		if config.PreSplitRegions > 0 {
			if err := splitChurnTable(ctx, db, config.PreSplitRegions); err != nil {
				return err
			}
		}
	}
	fields := []zap.Field{
		zap.String("action", config.Action),
		zap.Int("workers", config.Thread), zap.Int("rowSize", config.RowSize),
	}
	if config.Action == "prepare" {
		fields = append(fields, zap.Uint64("prepareStartRow", config.PrepareStartRow), zap.Uint64("prepareEndRow", config.TotalRowCount))
	} else {
		fields = append(fields, zap.Int("writeInsertBatchSize", config.WriteInsertBatchSize), zap.String("writeInsertKeyMode", config.WriteInsertKeyMode))
	}
	plog.Info("starting wide row churn workload", fields...)

	metrics := &churnMetrics{}
	reportCtx, stopReporting := context.WithCancel(context.Background())
	reportDone := make(chan struct{})
	go metrics.report(reportCtx, reportDone)
	defer func() {
		stopReporting()
		<-reportDone
	}()

	payloads := newChurnPayloads(config.RowSize)
	if config.Action == "prepare" {
		return prepareChurnRows(ctx, db, config, payloads, metrics)
	}
	return writeChurnRows(ctx, db, config.Thread, config.WriteInsertBatchSize, config.WriteInsertKeyMode, payloads, metrics)
}

func runChurnWorkers(ctx context.Context, db *sql.DB, count int, metrics *churnMetrics, work func(context.Context, int, *churnSession) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var workers sync.WaitGroup
	for i := range count {
		workers.Go(func() {
			session := churnSession{db: db, metrics: metrics, statements: make(map[string]*sql.Stmt)}
			defer session.close()
			if err := work(ctx, i, &session); err != nil && ctx.Err() == nil {
				cancel(err)
			}
		})
	}
	workers.Wait()
	return context.Cause(ctx)
}

func prepareChurnRows(ctx context.Context, db *sql.DB, config *WorkloadConfig, payloads []churnPayload, metrics *churnMetrics) error {
	count, batch := config.TotalRowCount, uint64(config.BatchSize)
	remaining := count - config.PrepareStartRow
	insert := churnInsertSQL(config.BatchSize, true)
	lastInsert := churnInsertSQL(int(remaining%batch), true)
	// Use a fixed number of workers and assign batches on demand, including the final partial batch.
	var next atomic.Uint64
	next.Store(config.PrepareStartRow)
	workerCount := int(min(uint64(config.Thread), (remaining+batch-1)/batch))
	return runChurnWorkers(ctx, db, workerCount, metrics, func(ctx context.Context, _ int, session *churnSession) error {
		args := make([]any, 0, config.BatchSize*churnInsertArgs)
		keys := make([]byte, config.BatchSize*8)
		for ctx.Err() == nil {
			start := next.Add(batch) - batch
			if start >= count {
				return nil
			}
			end := min(start+batch, count)
			query := insert
			if end-start < batch {
				query = lastInsert
			}
			args = args[:0]
			for i := start; i < end; i++ {
				// An odd multiplier permutes the logical slots and spreads consecutive
				// batches across the full record and unique-index key ranges.
				id := int64((i * 0x9e3779b97f4a7c15 % churnKeyspace) << 1)
				keyOffset := (i - start) * 8
				args = appendChurnInsertArgs(args, keys[keyOffset:keyOffset+8], id, payloads[i%uint64(len(payloads))])
			}
			n, err := session.exec(ctx, query, args)
			if err != nil {
				return churnDatabaseError("prepare rows", err)
			}
			metrics.prepared.Add(end - start)
			metrics.inserted.Add(n)
		}
		return nil
	})
}

func writeChurnRows(stopCtx context.Context, db *sql.DB, workers, insertBatchSize int, insertKeyMode string, payloads []churnPayload, metrics *churnMetrics) error {
	// Stop between operations so their affected rows reach the final report.
	// Cancel in-flight SQL if a worker does not drain within five seconds.
	ctx, cancel := context.WithCancel(context.WithoutCancel(stopCtx))
	defer cancel()
	stopDrain := context.AfterFunc(stopCtx, func() {
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
			cancel()
		}
	})
	defer stopDrain()

	insert := churnInsertSQL(insertBatchSize, false)
	operationWeight := 260 + 45*insertBatchSize
	delete12, delete13, delete100 := churnDeleteSQL(12), churnDeleteSQL(13), churnDeleteSQL(100)
	err := runChurnWorkers(ctx, db, workers, metrics, func(ctx context.Context, worker int, session *churnSession) error {
		// Disjoint ranges let workers keep live candidates without sharing state or
		// contending on the same keys. Adjacent ranges cover the entire keyspace.
		width := churnKeyspace / uint64(workers)
		start, end := uint64(worker)*width, uint64(worker+1)*width
		if worker == workers-1 {
			end = churnKeyspace
		}
		rng := rand.New(rand.NewPCG(rand.Uint64(), uint64(worker)))
		ids := make([]int64, 0, churnSampleRanges*churnSamplesPerRange)
		args := make([]any, 0, max(churnMaxDeleteBatch, insertBatchSize*churnInsertArgs))
		keys := make([]byte, insertBatchSize*8)
		insertIDs := make([]int64, insertBatchSize)
		for ctx.Err() == nil && stopCtx.Err() == nil {
			op := churnWriteOperation(rng.IntN(operationWeight), insertBatchSize)
			if op == churnInsert {
				args = args[:0]
				fillChurnInsertIDs(rng, insertIDs, start, end, insertKeyMode)
				for i, id := range insertIDs {
					args = appendChurnInsertArgs(args, keys[i*8:(i+1)*8], id, payloads[rng.IntN(len(payloads))])
				}
				n, err := session.exec(ctx, insert, args)
				if churnMySQLErrorNumber(err) == 1062 {
					// A random key can collide with a prior write or an ambiguous retry.
					continue
				}
				if err != nil {
					return churnDatabaseError("insert row", err)
				}
				metrics.inserted.Add(n)
				continue
			}

			query, batch := churnUpdateEvents, 1
			if op == churnDelete {
				batch = churnDeleteBatch(rng.IntN(128))
				switch batch {
				case 12:
					query = delete12
				case 13:
					query = delete13
				default:
					query = delete100
				}
			}
			if len(ids) < batch {
				var err error
				ids, err = sampleChurnIDs(ctx, session, rng, ids[:0], start, end)
				if err != nil {
					return churnDatabaseError("sample primary keys", err)
				}
				if len(ids) == 0 {
					metrics.sampleMisses.Add(1)
					continue
				}
			}

			args = args[:0]
			if op == churnDelete {
				// In a sparsely populated range, pad the fixed statement with its
				// last ID. Duplicated IN terms do not affect the delete result.
				used := min(batch, len(ids))
				selected := ids[len(ids)-used:]
				for i := range batch {
					args = append(args, selected[min(i, used-1)])
				}
				n, err := session.exec(ctx, query, args)
				if err != nil {
					return churnDatabaseError("delete rows", err)
				}
				ids = ids[:len(ids)-used]
				metrics.deleted.Add(n)
				metrics.deleteStatements.Add(1)
				continue
			}

			p := payloads[rng.IntN(len(payloads))]
			if op == churnUpdateHiddenAndEvents {
				query = churnUpdateBoth
				args = append(args, p.hidden)
			}
			args = append(args, p.events, ids[rng.IntN(len(ids))])
			n, err := session.exec(ctx, query, args)
			if err != nil {
				return churnDatabaseError("update row", err)
			}
			metrics.updated.Add(n)
		}
		return nil
	})
	if stopCtx.Err() != nil && errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// fillChurnInsertIDs keeps write keys odd and within the worker's logical slot
// range. Adjacent batches use a fresh random starting slot on every INSERT.
func fillChurnInsertIDs(rng *rand.Rand, ids []int64, start, end uint64, mode string) {
	if mode == churnInsertKeysAdjacent {
		first := start + rng.Uint64N(end-start-uint64(len(ids))+1)
		for i := range ids {
			ids[i] = int64((first+uint64(i))<<1 | 1)
		}
		return
	}
	for i := range ids {
		ids[i] = int64((start+rng.Uint64N(end-start))<<1 | 1)
	}
}

type churnOperation int

const (
	churnInsert churnOperation = iota
	churnDelete
	churnUpdateEventOnly
	churnUpdateHiddenAndEvents
)

func churnWriteOperation(draw, insertBatchSize int) churnOperation {
	// Scale non-insert statement weights by the INSERT batch size to preserve
	// the row mix: 260 inserts, 247 deletes, and 13 of each point update.
	switch {
	case draw < 260:
		return churnInsert
	case draw < 260+19*insertBatchSize:
		return churnDelete
	case draw < 260+32*insertBatchSize:
		return churnUpdateEventOnly
	default:
		return churnUpdateHiddenAndEvents
	}
}

func churnDeleteBatch(draw int) int {
	// (87*12 + 40*13 + 100) / 128 = 13.
	switch {
	case draw < 87:
		return 12
	case draw < 127:
		return 13
	default:
		return churnMaxDeleteBatch
	}
}

func sampleChurnIDs(ctx context.Context, session *churnSession, rng *rand.Rand, ids []int64, start, end uint64) ([]int64, error) {
	width := (end - start) / churnSampleRanges
	for i := range uint64(churnSampleRanges) {
		lower, upper := start+i*width, start+(i+1)*width
		if i == churnSampleRanges-1 {
			upper = end
		}
		pivot := lower + rng.Uint64N(upper-lower)
		before := len(ids)
		var err error
		ids, err = session.readIDs(ctx, ids, int64(pivot<<1), int64(upper<<1-1), churnSamplesPerRange)
		if err != nil {
			return nil, err
		}
		if remaining := churnSamplesPerRange - (len(ids) - before); pivot > lower && remaining > 0 {
			ids, err = session.readIDs(ctx, ids, int64(lower<<1), int64(pivot<<1-1), remaining)
			if err != nil {
				return nil, err
			}
		}
	}
	rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	return ids, nil
}

func splitChurnTable(ctx context.Context, db *sql.DB, count int) error {
	if err := execChurnSplit(ctx, db, fmt.Sprintf("SPLIT TABLE node_2425 BETWEEN (0) AND (%d) REGIONS %d", int64(math.MaxInt64), count)); err != nil {
		return churnDatabaseError("split record Regions", err)
	}
	if err := execChurnSplit(ctx, db, churnIndexSplitSQL(count)); err != nil {
		return churnDatabaseError("split unique-index Regions", err)
	}
	return nil
}

func execChurnSplit(ctx context.Context, db *sql.DB, query string) error {
	var regions int
	var scattered float64
	if err := db.QueryRowContext(ctx, query).Scan(&regions, &scattered); err != nil {
		return err
	}
	plog.Info("split wide row churn workload Regions", zap.Int("splitRegions", regions), zap.Float64("scatterFinishRatio", scattered))
	return nil
}
