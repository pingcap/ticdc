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

	"github.com/hashicorp/golang-lru"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

const (
	defaultDDLMaxRetry uint64 = 20

	// networkDriftDuration is used to construct a context timeout for database operations.
	networkDriftDuration = 5 * time.Second

	defaultSupportVectorVersion = "8.4.0"

	defaultRunningAddIndexNewSQLVersion = "8.5.0"

	defaultErrorCausedSafeModeDuration = 5 * time.Second
	// defaultDDLPollInterval is how often a running downstream DDL is re-checked.
	defaultDDLPollInterval = 5 * time.Second

	dmlConnIdleTimeout = 5 * time.Minute
)

// Writer is responsible for writing various dml events, ddl events, syncpoint events to mysql downstream.
type Writer struct {
	id     int
	ctx    context.Context
	cancel context.CancelFunc
	db     *sql.DB
	// asyncDB is used only by the TiDB ADD INDEX execution path, whose
	// read timeout is intentionally independent from the regular DB.
	asyncDB      *sql.DB
	cfg          *Config
	ChangefeedID common.ChangeFeedID

	syncPointTableInit     bool
	lastCleanSyncPointTime time.Time

	ddlTsTableInit      bool
	ddlTsTableInitMutex sync.Mutex
	maxDDLTsBatch       int
	tableSchemaStore    *commonEvent.TableSchemaStore

	// implement stmtCache to improve performance, especially when the downstream is TiDB
	stmtCache *lru.Cache

	statistics           *statistics.Statistics
	rowsAffectedCounters sync.Map

	// activeActiveSyncStatsCollector accumulates conflict statistics from TiDB session
	// variable @@tidb_cdc_active_active_sync_stats. It is shared across all DML writers
	// in a sink.
	activeActiveSyncStatsCollector *ActiveActiveSyncStatsCollector
	activeActiveSyncStatsInterval  time.Duration

	// dmlSession is a writer-owned downstream session used for DML execution and querying
	// @@tidb_cdc_active_active_sync_stats.
	dmlSession dmlSession

	// When encountered an `Duplicate entry` error, we will set the `isInErrorCausedSafeMode` to true,
	// and set the `lastErrorCausedSafeModeTime` to the current time.
	// After the `errorCausedSafeModeDuration`, we will set the `isInErrorCausedSafeMode` to false.
	isInErrorCausedSafeMode     bool
	lastErrorCausedSafeModeTime time.Time
	errorCausedSafeModeDuration time.Duration

	// for dry-run mode
	blockerTicker *time.Ticker

	// ddlPollInterval is how often a running downstream DDL is re-checked.
	// Tests lower it to avoid paying the production poll interval.
	ddlPollInterval time.Duration

	writeGate *writelease.Gate

	// Single-goroutine scratch/cache fields reused across DML batches by this Writer.
	multiStmtArgsBuf     []driver.NamedValue
	safeModeEntries      []safeModeEntry
	safeModeKeyArena     []byte
	safeModeIndex        map[uint64]int
	insertRowBuf         []commonEvent.RowChange
	tableInsertMetaCache map[*common.TableInfo]*tableInsertMeta
	lastInsertTable      *common.TableInfo
	lastInsertMeta       *tableInsertMeta
}

func NewWriter(
	ctx context.Context,
	id int,
	db *sql.DB,
	cfg *Config,
	changefeedID common.ChangeFeedID,
	stats *statistics.Statistics,
	activeActiveSyncStatsCollector *ActiveActiveSyncStatsCollector,
) *Writer {
	writerCtx, cancel := context.WithCancel(ctx)
	res := &Writer{
		ctx:                            writerCtx,
		cancel:                         cancel,
		id:                             id,
		db:                             db,
		cfg:                            cfg,
		syncPointTableInit:             false,
		ChangefeedID:                   changefeedID,
		lastCleanSyncPointTime:         time.Now(),
		ddlTsTableInit:                 false,
		stmtCache:                      cfg.stmtCache,
		statistics:                     stats,
		maxDDLTsBatch:                  cfg.MaxTxnRow,
		dmlSession:                     *NewDMLSession(dmlConnIdleTimeout),
		isInErrorCausedSafeMode:        false,
		errorCausedSafeModeDuration:    defaultErrorCausedSafeModeDuration,
		activeActiveSyncStatsCollector: activeActiveSyncStatsCollector,
		activeActiveSyncStatsInterval:  cfg.ActiveActiveSyncStatsInterval,
		ddlPollInterval:                defaultDDLPollInterval,
	}

	if cfg.DryRun && cfg.DryRunBlockInterval > 0 {
		res.blockerTicker = time.NewTicker(cfg.DryRunBlockInterval)
	}

	// Only DML writers need a dedicated session and background maintenance loop.
	if id >= 0 && id < cfg.WorkerCount {
		go res.runDMLConnLoop()
	}

	return res
}

func (w *Writer) SetTableSchemaStore(tableSchemaStore *commonEvent.TableSchemaStore) {
	w.tableSchemaStore = tableSchemaStore
}

// SetWriteGate configures capture-wide DML write admission for this transport
// writer. A nil gate preserves the legacy behavior.
func (w *Writer) SetWriteGate(gate *writelease.Gate) {
	w.writeGate = gate
}

// grantWrite waits for a valid capture write lease. It returns false only when
// the writer is shutting down, so callers must not execute the downstream write.
func (w *Writer) grantWrite() bool {
	if w.writeGate == nil {
		captureLastWriteAdmissionTimestamp.SetToCurrentTime()
		return true
	}
	for {
		if err := w.writeGate.WaitUntilWritable(w.ctx); err != nil {
			return false
		}
		if w.writeGate.IsWritable() {
			captureLastWriteAdmissionTimestamp.SetToCurrentTime()
			return true
		}
	}
}

// SetControlAsyncDB sets the DB pool used to execute TiDB ADD INDEX DDLs.
func (w *Writer) SetControlAsyncDB(db *sql.DB) {
	w.asyncDB = db
}

func (w *Writer) FlushDDLEvent(event *commonEvent.DDLEvent) error {
	if w.cfg.IsTiDB {
		// first we check whether there is some async ddl executed now.
		w.waitAsyncDDLDone(event)
	}
	if w.cfg.IsTiDB || !event.TiDBOnly {
		// we write ddl ts before ddl first, and update the ddl ts item after ddl executed,
		// to ensure the atomic with ddl writing when server is restarted.
		err := w.FlushDDLTsPre(event)
		if err != nil {
			return err
		}

		err = w.execDDLWithMaxRetries(event)
		if err != nil {
			return err
		}
		// We need to record ddl' ts after each ddl for each table in the downstream when sink is mysql-compatible.
		// Only in this way, when the node restart, we can continue sync data from the last ddl ts at least.
		// Otherwise, after restarting, we may sync old data in new schema, which will leading to data loss.

		// We make Flush ddl ts before callback(), in order to make sure the ddl ts is flushed
		// before new checkpointTs will report to maintainer. Therefore, when the table checkpointTs is forward,
		// we can ensure the ddl and ddl ts are both flushed downstream successfully.
		err = w.FlushDDLTs(event)
		if err != nil {
			return err
		}
	}
	return nil
}

func (w *Writer) FlushSyncPointEvent(event *commonEvent.SyncPointEvent) error {
	if w.cfg.DryRun {
		log.Info("dry run mode, skip send syncpoint event",
			zap.String("keyspace", w.ChangefeedID.Keyspace()),
			zap.String("changefeedID", w.ChangefeedID.Name()),
			zap.Uint64("commitTs", event.GetCommitTs()))
		return nil
	}

	if !w.syncPointTableInit {
		// create sync point table if not exist
		err := w.createSyncTable()
		if err != nil {
			return errors.Trace(err)
		}
		w.syncPointTableInit = true
	}

	// we write ddl ts before ddl first, and update the ddl ts item after ddl executed,
	// to ensure the atomic with ddl writing when server is restarted.
	err := w.FlushDDLTsPre(event)
	if err != nil {
		return errors.Trace(err)
	}

	err = w.SendSyncPointEvent(event)
	if err != nil {
		return errors.Trace(err)
	}

	// We need to record ddl' ts after each ddl for each table in the downstream when sink is mysql-compatible.
	// Only in this way, when the node restart, we can continue sync data from the last ddl ts at least.
	// Otherwise, after restarting, we may sync old data in new schema, which will leading to data loss.

	// We make Flush ddl ts before callback(), in order to make sure the ddl ts is flushed
	// before new checkpointTs will report to maintainer. Therefore, when the table checkpointTs is forward,
	// we can ensure the ddl and ddl ts are both flushed downstream successfully.
	err = w.FlushDDLTs(event)

	return err
}

func (w *Writer) Flush(events []*commonEvent.DMLEvent) error {
	w.updateIsInErrorCausedSafeMode()

	dmls, err := w.prepareDMLs(events)
	defer func() {
		putPreparedDMLs(dmls) // Return dmls to pool after use
	}()
	if err != nil {
		return errors.Trace(err)
	}
	if dmls.rowCount == 0 {
		return nil
	}
	if len(dmls.sqls) == 0 {
		for _, event := range events {
			event.PostFlush()
		}
		return nil
	}

	if !w.cfg.DryRun {
		err = w.execDMLWithMaxRetries(dmls)
		// If the error is a duplicate entry error, we will retry the dmls.
		if w.checkIsDuplicateEntryError(err) {
			log.Info("meet duplicate entry error, retry the dmls in safemode",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Int("writerID", w.id),
				zap.Error(err))
			for _, event := range events {
				event.Rewind()
			}
			putPreparedDMLs(dmls)
			dmls = nil
			dmls, err = w.prepareDMLs(events)
			if err != nil {
				return errors.Trace(err)
			}
			err = w.execDMLWithMaxRetries(dmls)
		}
	} else {
		w.tryDryRunBlock()
		w.statistics.RecordDMLBatch(dmls.rowCount, dmls.approximateSize)
	}

	if err != nil {
		return errors.Trace(err)
	}

	for _, event := range events {
		event.PostFlush()
	}

	return nil
}

func (w *Writer) checkIsDuplicateEntryError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(errors.Cause(err), errors.ErrMySQLDuplicateEntry) ||
		strings.Contains(err.Error(), "Duplicate entry") {
		if !w.isInErrorCausedSafeMode {
			w.isInErrorCausedSafeMode = true
			w.lastErrorCausedSafeModeTime = time.Now()
		}
		return true
	}
	return false
}

func (w *Writer) updateIsInErrorCausedSafeMode() {
	if !w.isInErrorCausedSafeMode {
		return
	}
	if time.Since(w.lastErrorCausedSafeModeTime) > w.errorCausedSafeModeDuration {
		w.isInErrorCausedSafeMode = false
	}
}

func (w *Writer) tryDryRunBlock() {
	time.Sleep(w.cfg.DryRunDelay)
	if w.blockerTicker != nil {
		select {
		case <-w.blockerTicker.C:
			log.Info("dry run mode, blocker ticker triggered, block for a while",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Int("writerID", w.id),
				zap.Duration("duration", w.cfg.DryRunBlockInterval))
			time.Sleep(w.cfg.DryRunBlockInterval)
		default:
		}
	}
}

func (w *Writer) Close() {
	if w.stmtCache != nil {
		w.stmtCache.Purge()
	}
	if w.blockerTicker != nil {
		w.blockerTicker.Stop()
	}

	if w.cancel != nil {
		w.cancel()
	}
	w.dmlSession.close(w)
}

type rowsAffectedLabels struct {
	countType string
	rowType   string
}

func (w *Writer) recordTotalRowsAffected(actualRowsAffected, expectedRowsAffected int64) {
	w.getRowsAffectedCounter("actual", "total").Add(float64(actualRowsAffected))
	w.getRowsAffectedCounter("expected", "total").Add(float64(expectedRowsAffected))
}

func (w *Writer) recordRowsAffected(rowsAffected int64, rowType common.RowType) {
	w.getRowsAffectedCounter("actual", rowType.String()).Add(float64(rowsAffected))
	w.getRowsAffectedCounter("expected", rowType.String()).Add(1)
	w.recordTotalRowsAffected(rowsAffected, 1)
}

func (w *Writer) getRowsAffectedCounter(countType, rowType string) prometheus.Counter {
	labels := rowsAffectedLabels{countType: countType, rowType: rowType}
	counter, loaded := w.rowsAffectedCounters.Load(labels)
	if !loaded {
		counter := execDMLEventRowsAffectedCounter.WithLabelValues(
			w.ChangefeedID.Keyspace(), w.ChangefeedID.Name(), countType, rowType)
		w.rowsAffectedCounters.Store(labels, counter)
		return counter
	}
	return counter.(prometheus.Counter)
}
