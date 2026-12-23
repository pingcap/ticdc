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
	"net/url"
	"strconv"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/mysql/causality"
	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	defaultConflictDetectorSlots uint64 = 16 * 1024
)

// Sink is responsible for writing data to mysql downstream.
// Including DDL and DML.
type Sink struct {
	changefeedID common.ChangeFeedID

	dmlWriter []*mysql.Writer
	ddlWriter *mysql.Writer
	// progressTableWriter writes progress rows to the downstream progress table for
	// active-active replication (hard delete safety checks). It is nil when
	// enableActiveActive is false.
	progressTableWriter  *mysql.ProgressTableWriter
	latestCheckpointTs   atomic.Uint64
	checkpointTsNotifyCh chan struct{}

	// dmlDB, controlDB, and controlAsyncDB are the DB pools this sink is responsible for closing.
	// Compatibility callers built through NewMySQLSink use one shared pool.
	dmlDB          *sql.DB
	controlDB      *sql.DB
	controlAsyncDB *sql.DB
	statistics     *statistics.Statistics

	conflictDetector *causality.ConflictDetector

	// isNormal indicate whether the sink is in the normal state.
	isNormal   *atomic.Bool
	cfg        *mysql.Config
	writeGate  *writelease.Gate
	maxTxnRows int
	bdrMode    bool
	// enableActiveActive enables active-active replication behaviors in the MySQL-class sink.
	enableActiveActive bool

	// activeActiveSyncStatsCollector collects conflict statistics from TiDB session
	// variable @@tidb_cdc_active_active_sync_stats and is shared by all DML writers.
	// It is nil when disabled or unsupported by downstream.
	activeActiveSyncStatsCollector *mysql.ActiveActiveSyncStatsCollector
}

// Verify is used to verify the sink URI and config are valid.
// It creates the same DML and control DB pools as New so verification covers
// connection availability for both data and control-plane paths.
func Verify(
	ctx context.Context,
	uri *url.URL,
	config *config.ChangefeedConfig,
) error {
	testID := common.NewChangefeedID4Test("test", "mysql_create_sink_test")
	_, dmlDB, controlDB, controlAsyncDB, err := mysql.NewMysqlConfigAndDBs(ctx, testID, uri, config)
	if err != nil {
		return err
	}
	_ = dmlDB.Close()
	_ = controlDB.Close()
	if controlAsyncDB != nil {
		_ = controlAsyncDB.Close()
	}
	return nil
}

func New(
	ctx context.Context,
	changefeedID common.ChangeFeedID,
	config *config.ChangefeedConfig,
	sinkURI *url.URL,
	keyspaceID uint32,
) (*Sink, error) {
	cfg, dmlDB, controlDB, controlAsyncDB, err := mysql.NewMysqlConfigAndDBs(ctx, changefeedID, sinkURI, config)
	if err != nil {
		return nil, err
	}

	// Expose whether the MySQL-compatible downstream is confirmed to be TiDB, so
	// dashboards can display "tidb" for downstreams configured with MySQL URIs.
	// Otherwise, the label is derived from the sink URI scheme.
	keyspace := changefeedID.Keyspace()
	name := changefeedID.Name()
	if cfg.IsTiDB {
		changefeedDownstreamIsTiDBGauge.WithLabelValues(keyspace, name).Set(1)
	} else {
		changefeedDownstreamIsTiDBGauge.DeleteLabelValues(keyspace, name)
	}

	return newMySQLSinkWithControlAsyncDB(ctx, changefeedID, cfg, dmlDB, controlDB, controlAsyncDB, config.BDRMode, config.EnableActiveActive, config.ActiveActiveProgressInterval, keyspaceID), nil
}

// NewMySQLSink used for test
func NewMySQLSink(
	ctx context.Context,
	changefeedID common.ChangeFeedID,
	cfg *mysql.Config,
	db *sql.DB,
	bdrMode bool,
	enableActiveActive bool,
	progressInterval time.Duration,
	keyspaceID uint32,
) *Sink {
	var controlAsyncDB *sql.DB
	if cfg.IsTiDB {
		controlAsyncDB = db
	}
	return newMySQLSinkWithDBs(ctx, changefeedID, cfg, db, db, controlAsyncDB, bdrMode, enableActiveActive, progressInterval, keyspaceID)
}

// newMySQLSinkWithControlDB creates a MySQL sink with separate pools for DML and
// control-plane operations. The control pool is used by DDL, DDL-ts, syncpoint,
// and active-active progress metadata paths so they do not wait behind long-lived
// DML sessions.
func newMySQLSinkWithControlDB(
	ctx context.Context,
	changefeedID common.ChangeFeedID,
	cfg *mysql.Config,
	dmlDB *sql.DB,
	controlDB *sql.DB,
	bdrMode bool,
	enableActiveActive bool,
	progressInterval time.Duration,
	keyspaceID uint32,
) *Sink {
	var controlAsyncDB *sql.DB
	if cfg.IsTiDB {
		controlAsyncDB = controlDB
	}
	return newMySQLSinkWithDBs(ctx, changefeedID, cfg, dmlDB, controlDB, controlAsyncDB, bdrMode, enableActiveActive, progressInterval, keyspaceID)
}

func newMySQLSinkWithControlAsyncDB(
	ctx context.Context,
	changefeedID common.ChangeFeedID,
	cfg *mysql.Config,
	dmlDB *sql.DB,
	controlDB *sql.DB,
	controlAsyncDB *sql.DB,
	bdrMode bool,
	enableActiveActive bool,
	progressInterval time.Duration,
	keyspaceID uint32,
) *Sink {
	return newMySQLSinkWithDBs(ctx, changefeedID, cfg, dmlDB, controlDB, controlAsyncDB, bdrMode, enableActiveActive, progressInterval, keyspaceID)
}

func newMySQLSinkWithDBs(
	ctx context.Context,
	changefeedID common.ChangeFeedID,
	cfg *mysql.Config,
	dmlDB *sql.DB,
	controlDB *sql.DB,
	controlAsyncDB *sql.DB,
	bdrMode bool,
	enableActiveActive bool,
	progressInterval time.Duration,
	keyspaceID uint32,
) *Sink {
	if !cfg.IsTiDB {
		controlAsyncDB = nil
	} else if controlAsyncDB == nil {
		controlAsyncDB = controlDB
	}

	stats := statistics.New(changefeedID, keyspaceID)

	var activeActiveSyncStatsCollector *mysql.ActiveActiveSyncStatsCollector
	if enableActiveActive && cfg.IsTiDB && cfg.ActiveActiveSyncStatsInterval > 0 {
		supported, err := mysql.CheckActiveActiveSyncStatsSupported(ctx, dmlDB)
		if err != nil {
			log.Warn("check tidb_cdc_active_active_sync_stats support failed, disable metric collection",
				zap.String("keyspace", changefeedID.Keyspace()),
				zap.String("changefeedID", changefeedID.Name()),
				zap.Error(err))
		} else if supported {
			activeActiveSyncStatsCollector = mysql.NewActiveActiveSyncStatsCollector(changefeedID)
		} else {
			log.Info("downstream does not support tidb_cdc_active_active_sync_stats, disable metric collection",
				zap.String("keyspace", changefeedID.Keyspace()),
				zap.String("changefeedID", changefeedID.Name()))
		}
	}

	result := &Sink{
		changefeedID:   changefeedID,
		dmlDB:          dmlDB,
		controlDB:      controlDB,
		controlAsyncDB: controlAsyncDB,
		dmlWriter:      make([]*mysql.Writer, cfg.WorkerCount),
		statistics:     stats,
		conflictDetector: causality.New(defaultConflictDetectorSlots,
			causality.TxnCacheOption{
				Count:         cfg.WorkerCount,
				Size:          1024,
				BlockStrategy: causality.BlockStrategyWaitEmpty,
			},
			changefeedID, cfg.TxnOrderMatcher),
		isNormal:                       atomic.NewBool(true),
		cfg:                            cfg,
		maxTxnRows:                     cfg.MaxTxnRow,
		bdrMode:                        bdrMode,
		enableActiveActive:             enableActiveActive,
		activeActiveSyncStatsCollector: activeActiveSyncStatsCollector,
	}
	for i := 0; i < len(result.dmlWriter); i++ {
		result.dmlWriter[i] = mysql.NewWriter(ctx, i, dmlDB, cfg, changefeedID, stats, activeActiveSyncStatsCollector)
	}
	result.ddlWriter = mysql.NewWriter(ctx, len(result.dmlWriter), controlDB, cfg, changefeedID, stats, nil)
	result.ddlWriter.SetControlAsyncDB(controlAsyncDB)
	if enableActiveActive {
		result.progressTableWriter = mysql.NewProgressTableWriter(ctx, controlDB, changefeedID, cfg.MaxTxnRow, progressInterval)
		result.checkpointTsNotifyCh = make(chan struct{}, 1)
	}
	return result
}

func (s *Sink) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return s.conflictDetector.Run(ctx)
	})
	for idx := range s.dmlWriter {
		g.Go(func() error {
			defer s.conflictDetector.CloseNotifiedNodes()
			return s.runDMLWriter(ctx, idx)
		})
	}
	if s.enableActiveActive && s.progressTableWriter != nil {
		g.Go(func() error {
			s.runProgressTableWriter(ctx)
			return nil
		})
	}
	err := g.Wait()
	s.isNormal.Store(false)
	return err
}

func (s *Sink) runDMLWriter(ctx context.Context, idx int) error {
	keyspace := s.changefeedID.Keyspace()
	changefeed := s.changefeedID.Name()

	workerBatchFlushDuration := workerBatchFlushDurationHistogram.WithLabelValues(keyspace, changefeed, strconv.Itoa(idx))
	workerFlushDuration := workerFlushDurationHistogram.WithLabelValues(keyspace, changefeed, strconv.Itoa(idx))
	workerTotalDuration := workerTotalDurationHistogram.WithLabelValues(keyspace, changefeed, strconv.Itoa(idx))
	workerHandledRows := workerHandledRowsCounter.WithLabelValues(keyspace, changefeed, strconv.Itoa(idx))
	workerEventRowCount := workerEventRowCountHistogram.WithLabelValues(keyspace, changefeed, strconv.Itoa(idx))

	defer func() {
		workerFlushDurationHistogram.DeleteLabelValues(keyspace, changefeed, strconv.Itoa(idx))
		workerTotalDurationHistogram.DeleteLabelValues(keyspace, changefeed, strconv.Itoa(idx))
		workerHandledRowsCounter.DeleteLabelValues(keyspace, changefeed, strconv.Itoa(idx))
		workerBatchFlushDurationHistogram.DeleteLabelValues(keyspace, changefeed, strconv.Itoa(idx))
		workerEventRowCountHistogram.DeleteLabelValues(keyspace, changefeed, strconv.Itoa(idx))
	}()

	inputCh := s.conflictDetector.GetOutChByCacheID(idx)
	writer := s.dmlWriter[idx]

	totalStart := time.Now()
	buffer := make([]*commonEvent.DMLEvent, 0, s.maxTxnRows)
	for {
		select {
		case <-ctx.Done():
			return errors.Trace(ctx.Err())
		default:
			txnEvents, ok := inputCh.GetMultipleNoGroup(buffer)
			if !ok {
				return errors.Trace(ctx.Err())
			}

			if len(txnEvents) == 0 {
				buffer = buffer[:0]
				continue
			}
			start := time.Now()
			singleFlushStart := time.Now()

			flushEvent := func(beginIndex, endIndex int, rowCount int32) error {
				if beginIndex == endIndex {
					return nil
				}
				workerHandledRows.Add(float64(rowCount))
				err := writer.Flush(txnEvents[beginIndex:endIndex])
				if err != nil {
					return errors.Trace(err)
				}
				workerFlushDuration.Observe(time.Since(singleFlushStart).Seconds())
				singleFlushStart = time.Now()
				return nil
			}

			beginIndex, rowCount := 0, int32(0)
			for i, txnEvent := range txnEvents {
				eventRowCount := txnEvent.Len()
				workerEventRowCount.Observe(float64(eventRowCount))
				tableInfo := txnEvent.TableInfo
				if s.cfg.TxnOrderMatcher != nil && s.cfg.TxnOrderMatcher.Match(tableInfo.GetSchemaName(), tableInfo.GetTableName()) {
					if err := flushEvent(beginIndex, i, rowCount); err != nil {
						return errors.Trace(err)
					}
					if err := flushEvent(i, i+1, eventRowCount); err != nil {
						return errors.Trace(err)
					}
					beginIndex, rowCount = i+1, 0
					continue
				}
				if rowCount+eventRowCount > int32(s.maxTxnRows) {
					if err := flushEvent(beginIndex, i, rowCount); err != nil {
						return errors.Trace(err)
					}
					beginIndex, rowCount = i, 0
				}
				rowCount += eventRowCount
			}
			// flush last batch
			if err := flushEvent(beginIndex, len(txnEvents), rowCount); err != nil {
				return errors.Trace(err)
			}
			workerBatchFlushDuration.Observe(time.Since(start).Seconds())

			// we record total time to calculate the worker busy ratio.
			// so we record the total time after flushing, to unified statistics on
			// flush time and total time
			workerTotalDuration.Observe(time.Since(totalStart).Seconds())
			totalStart = time.Now()
			buffer = buffer[:0]
		}
	}
}

func (s *Sink) IsNormal() bool {
	return s.isNormal.Load()
}

func (s *Sink) SinkType() common.SinkType {
	return common.MysqlSinkType
}

func (s *Sink) SetTableSchemaStore(tableSchemaStore *commonEvent.TableSchemaStore) {
	s.ddlWriter.SetTableSchemaStore(tableSchemaStore)
	if s.progressTableWriter != nil {
		// ProgressTableWriter needs table name snapshots to build progress rows.
		s.progressTableWriter.SetTableSchemaStore(tableSchemaStore)
	}
}

// SetWriteGate delegates admission to the transport writers, where each
// downstream write is checked immediately before it is executed.
func (s *Sink) SetWriteGate(gate *writelease.Gate) {
	s.writeGate = gate
	for _, writer := range s.dmlWriter {
		writer.SetWriteGate(gate)
	}
	s.ddlWriter.SetWriteGate(gate)
}

func (s *Sink) AddDMLEvent(event *commonEvent.DMLEvent) {
	s.conflictDetector.Add(event)
}

func (s *Sink) FlushDMLBeforeBlock(_ commonEvent.BlockEvent) error {
	return nil
}

// IsTablePartitioned checks the current downstream schema before replaying legacy DDLs.
func (s *Sink) IsTablePartitioned(ctx context.Context, schema, table string) (bool, error) {
	const query = "SELECT EXISTS(SELECT 1 FROM information_schema.partitions WHERE table_schema = ? AND table_name = ? AND partition_name IS NOT NULL)"
	var partitioned bool
	if err := s.controlDB.QueryRowContext(ctx, query, schema, table).Scan(&partitioned); err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		// Downstream errors can contain arbitrary server text, including credentials.
		return false, errors.ErrMySQLQueryError.GenWithStack("partition metadata query failed (%T)", err)
	}
	return partitioned, nil
}

func (s *Sink) WriteBlockEvent(event commonEvent.BlockEvent) error {
	var err error
	switch event.GetType() {
	case commonEvent.TypeDDLEvent:
		ddl := event.(*commonEvent.DDLEvent)
		if ddl.NotSync {
			// Commit admissions with the trigger so a replay cannot overwrite
			// a newer table-only DDL. Leave other barrier participants alone.
			err = s.ddlWriter.FlushDDLTs(&commonEvent.DDLEvent{
				FinishedTs: ddl.FinishedTs,
				BlockedTables: &commonEvent.InfluencedTables{
					InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{common.DDLSpanTableID},
				},
				NeedAddedTables: ddl.NeedAddedTables,
			})
			break
		}
		// In enable-active-active mode, TiCDC maintains a downstream progress table for
		// hard delete safety checks. DDLs that drop/rename tables must also clean up the
		// corresponding progress rows by TiCDC. The cleanup is idempotent and must run before
		// flushing the DDL event (and regardless of the BDR role).
		if s.enableActiveActive {
			err = s.progressTableWriter.RemoveTables(ddl)
			if err != nil {
				break
			}
		}
		// a BDR mode cluster, TiCDC can receive DDLs from all roles of TiDB.
		// However, CDC only executes the DDLs from the TiDB that has BDRRolePrimary role.
		if s.bdrMode && ddl.BDRMode != string(ast.BDRRolePrimary) {
			break
		}
		err = s.ddlWriter.FlushDDLEvent(ddl)
	case commonEvent.TypeSyncPointEvent:
		err = s.ddlWriter.FlushSyncPointEvent(event.(*commonEvent.SyncPointEvent))
	default:
		log.Panic("mysql sink meet unknown event type",
			zap.String("keyspace", s.changefeedID.Keyspace()),
			zap.String("changefeedID", s.changefeedID.Name()),
			zap.String("eventType", commonEvent.TypeToString(event.GetType())))
	}
	if err != nil {
		s.isNormal.Store(false)
		return errors.Trace(err)
	}
	event.PostFlush()
	return nil
}

// AddCheckpointTs is invoked by dispatcher manager whenever Maintainer broadcasts a
// new changefeed-level checkpoint. It records the latest checkpoint non-blockingly so
// active-active progress table flushes run on the sink background loop.
func (s *Sink) AddCheckpointTs(ts uint64) {
	if s.progressTableWriter == nil {
		return
	}
	s.latestCheckpointTs.Store(ts)
	select {
	case s.checkpointTsNotifyCh <- struct{}{}:
	default:
	}
}

func (s *Sink) runProgressTableWriter(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.checkpointTsNotifyCh:
			ts := s.latestCheckpointTs.Load()
			if ts == 0 {
				continue
			}
			if s.writeGate != nil && !s.writeGate.IsWritable() {
				continue
			}
			if err := s.progressTableWriter.Flush(ctx, ts); err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Warn("update active active progress table failed",
					zap.String("keyspace", s.changefeedID.Keyspace()),
					zap.String("changefeedID", s.changefeedID.Name()),
					zap.Error(err))
			}
		}
	}
}

// GetTableRecoveryInfo queries DDL crash recovery information for the given tables.
//
// Returns:
//   - startTsList: The actual startTs to use for each table
//   - skipSyncpointAtStartTsList: Whether to skip syncpoint events at startTs
//   - skipDMLAsStartTsList: Whether to skip DML events at startTs+1
//
// Parameters:
//   - tableIds: List of table IDs to query
//   - startTsList: Input startTs list (used as fallback if larger than ddl_ts)
//   - removeDDLTs: If true, remove ddl_ts records and use input startTsList directly
//
// Logic:
//  1. If removeDDLTs is true: Remove ddl_ts records for this changefeed and return
//     input startTsList with all skip flags set to false (normal operation, no recovery needed).
//  2. If removeDDLTs is false: Query ddl_ts table to get recovery information:
//     - For each table, compare ddl_ts with input startTs
//     - If input startTs > ddl_ts: Use input startTs and reset all skip flags to false
//     (the table has advanced beyond the ddl_ts crash point, no recovery needed)
//     - Otherwise: Use ddl_ts and its associated skip flags from the ddl_ts table
func (s *Sink) GetTableRecoveryInfo(
	tableIds []int64,
	startTsList []int64,
	removeDDLTs bool,
) ([]int64, []bool, []bool, error) {
	if removeDDLTs {
		// Removing changefeed: clean up ddl_ts records and use input startTs directly.
		// All skip flags are false because we're starting fresh, no crash recovery needed.
		err := s.ddlWriter.RemoveDDLTsItem()
		if err != nil {
			s.isNormal.Store(false)
			return nil, nil, nil, err
		}
		skipSyncpointAtStartTsList := make([]bool, len(startTsList))
		skipDMLAsStartTsList := make([]bool, len(startTsList))
		return startTsList, skipSyncpointAtStartTsList, skipDMLAsStartTsList, nil
	}

	// Query ddl_ts table for crash recovery information
	ddlTsList, skipSyncpointAtStartTsList, skipDMLAsStartTsList, err := s.ddlWriter.GetTableRecoveryInfo(tableIds)
	if err != nil {
		s.isNormal.Store(false)
		return nil, nil, nil, err
	}

	// For each table, determine the actual startTs and skip flags
	newStartTsList := make([]int64, len(startTsList))
	for idx, ddlTs := range ddlTsList {
		if startTsList[idx] > ddlTs {
			// Input startTs is ahead of ddl_ts crash point.
			// This means the table has already progressed beyond the crash point,
			// so we use input startTs and disable all skip flags (no recovery needed).
			skipSyncpointAtStartTsList[idx] = false
			skipDMLAsStartTsList[idx] = false
		}
		// Use the maximum of ddl_ts and input startTs
		newStartTsList[idx] = max(ddlTs, startTsList[idx])
	}
	return newStartTsList, skipSyncpointAtStartTsList, skipDMLAsStartTsList, nil
}

func (s *Sink) Close() {
	s.conflictDetector.CloseNotifiedNodes()
	s.ddlWriter.Close()
	for _, w := range s.dmlWriter {
		w.Close()
	}

	s.closeDBPool("dml", s.dmlDB)
	if s.controlDB != s.dmlDB {
		s.closeDBPool("control", s.controlDB)
	}
	if s.controlAsyncDB != nil && s.controlAsyncDB != s.dmlDB && s.controlAsyncDB != s.controlDB {
		s.closeDBPool("control async", s.controlAsyncDB)
	}
	if s.activeActiveSyncStatsCollector != nil {
		s.activeActiveSyncStatsCollector.Close()
	}
	s.statistics.Close()
	mysql.DeleteDMLEventRowsAffectedMetrics(s.changefeedID)

	changefeedDownstreamIsTiDBGauge.DeleteLabelValues(s.changefeedID.Keyspace(), s.changefeedID.Name())
}

func (s *Sink) closeDBPool(role string, db *sql.DB) {
	if err := db.Close(); err != nil {
		log.Warn("close mysql sink db pool failed",
			zap.String("keyspace", s.changefeedID.Keyspace()),
			zap.String("changefeedID", s.changefeedID.Name()),
			zap.String("dbRole", role),
			zap.Error(err))
	}
}

// CleanupRemovedChangefeed removes ddl_ts state for a deleted changefeed.
// It uses a short-lived DB connection so the cleanup can still run after the
// normal sink close path has already closed the long-lived connection.
func (s *Sink) CleanupRemovedChangefeed() error {
	if !s.cfg.EnableDDLTs {
		return nil
	}

	// Remove-changefeed cleanup must stay available even if the sink has already
	// closed its long-lived DB connection in the normal close path.
	dsnStr, err := mysql.GenerateDSN(context.Background(), s.cfg)
	if err != nil {
		return err
	}
	db, err := mysql.CreateMysqlDBConn(dsnStr)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			log.Warn("close mysql cleanup db failed",
				zap.String("keyspace", s.changefeedID.Keyspace()),
				zap.String("changefeedID", s.changefeedID.Name()),
				zap.Error(closeErr))
		}
	}()

	cleanupWriter := mysql.NewWriter(context.Background(), -1, db, s.cfg, s.changefeedID, nil, nil)
	defer cleanupWriter.Close()
	cleanupWriter.SetWriteGate(s.writeGate)
	return cleanupWriter.RemoveDDLTsItem()
}

func (s *Sink) BatchCount() int {
	return s.maxTxnRows * len(s.dmlWriter)
}

func (s *Sink) BatchBytes() int {
	return int(s.cfg.MaxAllowedPacket)
}
