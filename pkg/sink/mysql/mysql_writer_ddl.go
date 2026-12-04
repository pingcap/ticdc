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
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/retry"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/dumpling/export"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"go.uber.org/zap"
)

const ddlRunningLogInterval = 10 * time.Minute

func (w *Writer) execDDL(event *commonEvent.DDLEvent) error {
	if w.cfg.DryRun {
		log.Info("dry run DDL",
			zap.String("keyspace", w.ChangefeedID.Keyspace()),
			zap.String("changefeedID", w.ChangefeedID.Name()),
			zap.String("ddlQuery", util.RedactValue(event.GetDDLQuery())))
		time.Sleep(w.cfg.DryRunDelay)
		return nil
	}

	// exchange partition is not Idempotent, so we need to check ddl_ts_table whether the ddl is executed before.
	if timodel.ActionType(event.Type) == timodel.ActionExchangeTablePartition && w.cfg.EnableDDLTs {
		tableID := event.BlockedTables.TableIDs[0]
		ddlTs := event.GetCommitTs()
		flag, err := w.isDDLExecuted(tableID, ddlTs)
		if err != nil {
			return err
		}
		if flag {
			log.Info("skip already executed DDL",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Int64("tableID", tableID),
				zap.Uint64("startTs", event.GetStartTs()),
				zap.Uint64("commitTs", ddlTs),
				zap.String("ddlQuery", util.RedactValue(event.GetDDLQuery())))
			return nil
		}
	}

	ctx := w.ctx
	shouldSwitchDB := needSwitchDB(event)

	switch event.GetDDLType() {
	case timodel.ActionMultiSchemaChange, timodel.ActionAddIndex:
		// TiDB may generate index names for anonymous ADD INDEX clauses. Rewrite
		// the DDL to use the upstream-generated names so downstream schema stays
		// deterministic across retries and CREATE TABLE LIKE replication.
		// event.IndexIDs is pre-filtered to contain only ADD INDEX IDs in clause
		// order, so restoreAnonymousIndexToNamedIndex can remap each anonymous
		// secondary index to the exact upstream-generated name.
		newQuery, changed, err := restoreAnonymousIndexToNamedIndex(event.Query, event.TableInfo, event.IndexIDs)
		if err != nil {
			log.Warn("restore anonymous index name failed",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.String("ddlQuery", util.RedactValue(event.Query)),
				zap.Error(err))
		} else if changed {
			log.Info("restore anonymous index to named index",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.String("ddlQuery", util.RedactValue(event.Query)),
				zap.String("newQuery", util.RedactValue(newQuery)))
			event.Query = newQuery
		}
	}
	// Convert vector type to string type for unsupport database
	if w.cfg.HasVectorType {
		newQuery, err := formatQuery(event.Query)
		if err != nil {
			return err
		}
		if newQuery != event.Query {
			log.Info("format DDL query",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.String("newQuery", util.RedactValue(newQuery)),
				zap.String("ddlQuery", util.RedactValue(event.Query)))
			event.Query = newQuery
		}
	}

	query := event.GetDDLQuery()
	if timodel.ActionType(event.Type) == timodel.ActionRenameTables {
		var skip bool
		var err error
		query, skip, err = commonEvent.BuildAtomicRenameTablesQuery(event)
		if err != nil {
			return err
		}
		if skip {
			log.Info("skip blank rename tables query",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Uint64("startTs", event.GetStartTs()),
				zap.Uint64("commitTs", event.GetCommitTs()))
			return nil
		}
	}

	failpoint.Inject("MySQLSinkExecDDLDelay", func(val failpoint.Value) {
		delay := time.Hour
		if seconds, ok := val.(string); ok && seconds != "" {
			if v, err := strconv.Atoi(strings.TrimSpace(seconds)); err == nil && v > 0 {
				delay = time.Duration(v) * time.Second
			}
		}
		select {
		case <-ctx.Done():
			failpoint.Return(ctx.Err())
		case <-time.After(delay):
		}
	})

	db := w.getDDLExecDB(event)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}

	if shouldSwitchDB {
		_, err = tx.ExecContext(ctx, "USE "+common.QuoteName(event.GetTargetSchemaName())+";")
		if err != nil {
			if rbErr := tx.Rollback(); rbErr != nil {
				log.Error("rollback DDL txn failed",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.String("ddlQuery", util.RedactValue(query)),
					zap.Error(rbErr))
			}
			return err
		}
	}

	// Reset session timestamp before DDL to avoid leaking from pooled connections.
	if err := resetSessionTimestamp(ctx, tx); err != nil {
		log.Error("reset session timestamp failed before DDL execution",
			zap.String("keyspace", w.ChangefeedID.Keyspace()),
			zap.String("changefeedID", w.ChangefeedID.Name()),
			zap.String("ddlQuery", util.RedactValue(query)),
			zap.Error(err))
		if rbErr := tx.Rollback(); rbErr != nil {
			log.Error("rollback DDL txn failed",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.String("ddlQuery", util.RedactValue(query)),
				zap.Error(rbErr))
		}
		return err
	}

	ddlTimestamp, useSessionTimestamp := ddlSessionTimestampFromOriginDefault(event, w.cfg.Timezone)
	skipSetTimestamp := false
	failpoint.Inject("MySQLSinkSkipSetSessionTimestamp", func(val failpoint.Value) {
		skipSetTimestamp = matchFailpointValue(val, event.GetDDLQuery())
	})
	skipResetAfterDDL := false
	failpoint.Inject("MySQLSinkSkipResetSessionTimestampAfterDDL", func(val failpoint.Value) {
		skipResetAfterDDL = matchFailpointValue(val, event.GetDDLQuery())
	})

	if useSessionTimestamp && skipSetTimestamp {
		log.Warn("skip setting session timestamp due to failpoint",
			zap.String("keyspace", w.ChangefeedID.Keyspace()),
			zap.String("changefeedID", w.ChangefeedID.Name()),
			zap.String("ddlQuery", util.RedactValue(query)))
	}
	if useSessionTimestamp && !skipSetTimestamp {
		// set the session timestamp to match upstream DDL execution time
		if err := setSessionTimestamp(ctx, tx, ddlTimestamp); err != nil {
			log.Error("set session timestamp for DDL failed",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Float64("timestamp", ddlTimestamp),
				zap.String("ddlQuery", util.RedactValue(query)),
				zap.Error(err))
			if rbErr := tx.Rollback(); rbErr != nil {
				log.Error("rollback DDL txn failed",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.String("ddlQuery", util.RedactValue(query)),
					zap.Error(rbErr))
			}
			return err
		}
	}

	_, err = tx.ExecContext(ctx, query)
	if err != nil {
		if useSessionTimestamp {
			if skipResetAfterDDL {
				log.Warn("skip resetting session timestamp after DDL execution failure due to failpoint",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.String("ddlQuery", util.RedactValue(query)))
			} else if tsErr := resetSessionTimestamp(ctx, tx); tsErr != nil {
				log.Warn("reset session timestamp failed after DDL execution failure",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.String("ddlQuery", util.RedactValue(query)),
					zap.Error(tsErr))
			}
		}
		if rbErr := tx.Rollback(); rbErr != nil {
			log.Error("rollback DDL txn failed",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.String("ddlQuery", util.RedactValue(query)),
				zap.Error(rbErr))
		}
		return err
	}

	if useSessionTimestamp {
		// reset session timestamp after DDL execution to avoid affecting subsequent operations
		if skipResetAfterDDL {
			log.Warn("skip resetting session timestamp after DDL execution due to failpoint",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.String("ddlQuery", util.RedactValue(query)))
		} else if err := resetSessionTimestamp(ctx, tx); err != nil {
			log.Error("reset session timestamp failed after DDL execution",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.String("ddlQuery", util.RedactValue(query)),
				zap.Error(err))
			if rbErr := tx.Rollback(); rbErr != nil {
				log.Error("rollback DDL txn failed",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.String("ddlQuery", util.RedactValue(query)),
					zap.Error(rbErr))
			}
			return errors.WrapError(errors.ErrMySQLTxnError, err)
		}
	}

	if err = tx.Commit(); err != nil {
		return errors.WrapError(errors.ErrMySQLTxnError, err)
	}

	logFields := []zap.Field{
		zap.String("keyspace", w.ChangefeedID.Keyspace()),
		zap.String("changefeedID", w.ChangefeedID.Name()),
		zap.Int64("tableID", event.GetTableID()),
		zap.Uint64("startTs", event.GetStartTs()),
		zap.Uint64("commitTs", event.GetCommitTs()),
		zap.String("ddlQuery", util.RedactValue(query)),
	}

	if useSessionTimestamp {
		logFields = append(logFields, zap.Float64("sessionTimestamp", ddlTimestamp))
	}

	log.Info("execute DDL succeeded", logFields...)

	return nil
}

// execDDLWithMaxRetries will retry executing DDL statements.
// When a DDL execution takes a long time and an invalid connection error occurs.
// If the downstream is TiDB, it will query the DDL and wait until it finishes.
// For 'add index' ddl, it will return immediately without waiting and will query it during the next DDL execution.
func (w *Writer) execDDLWithMaxRetries(event *commonEvent.DDLEvent) error {
	if event.GetDDLType() == timodel.ActionCreateTables {
		// Retry each CREATE separately so an ignorable error cannot skip the
		// remaining statements. DDL ts bookkeeping still uses the original event.
		for _, ddl := range event.GetEvents() {
			if err := w.execDDLWithMaxRetries(ddl); err != nil {
				return err
			}
		}
		return nil
	}

	ddlCreateTime := ""
	if w.cfg.IsTiDB && !w.cfg.DryRun {
		var err error
		ddlCreateTime, err = getDDLCreateTime(w.ctx, w.db)
		if err != nil {
			log.Warn("get DDL create time failed, async DDL wait disabled for this DDL",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Int64("tableID", event.GetTableID()),
				zap.Uint64("commitTs", event.GetCommitTs()),
				zap.String("ddlQuery", util.RedactValue(event.GetDDLQuery())),
				zap.Error(err))
		}
	}
	return retry.Do(w.ctx, func() error {
		err := w.statistics.RecordDDLExecution(event.GetDDLType().String(), func() error {
			return w.execDDL(event)
		})
		if err != nil {
			if errors.IsIgnorableMySQLDDLError(err) {
				log.Info("execute DDL failed, but error can be ignored",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.Int64("tableID", event.GetTableID()),
					zap.Uint64("startTs", event.GetStartTs()),
					zap.Uint64("commitTs", event.GetCommitTs()),
					zap.String("ddlQuery", util.RedactValue(event.Query)),
					zap.Error(err))
				// If the error is ignorable, we will ignore the error directly.
				return nil
			}
			if w.cfg.IsTiDB && ddlCreateTime != "" && errors.Is(errors.Cause(err), mysql.ErrInvalidConn) {
				log.Warn("wait asynchronous DDL to synchronize",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.Int64("tableID", event.GetTableID()),
					zap.Uint64("startTs", event.GetStartTs()),
					zap.Uint64("commitTs", event.GetCommitTs()),
					zap.String("ddlQuery", util.RedactValue(event.Query)),
					zap.String("ddlCreateTime", ddlCreateTime),
					zap.String("readTimeout", w.getDDLReadTimeout(event)),
					zap.Error(err))
				return w.waitDDLDone(w.ctx, event, ddlCreateTime)
			}
			err = errors.WrapError(errors.ErrExecDDLFailed, err, event.GetDDLQuery())
			if errors.IsRetryableDDLError(err) {
				log.Warn("execute DDL with error, retry later",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.Int64("tableID", event.GetTableID()),
					zap.Uint64("startTs", event.GetStartTs()),
					zap.Uint64("commitTs", event.GetCommitTs()),
					zap.String("ddlQuery", util.RedactValue(event.Query)),
					zap.String("ddlCreateTime", ddlCreateTime),
					zap.Error(err))
			} else {
				log.Error("execute DDL with error, can not retry",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.Int64("tableID", event.GetTableID()),
					zap.Uint64("startTs", event.GetStartTs()),
					zap.Uint64("commitTs", event.GetCommitTs()),
					zap.String("ddlQuery", util.RedactValue(event.Query)),
					zap.String("ddlCreateTime", ddlCreateTime),
					zap.Error(err))
			}
			return err
		}
		return nil
	}, retry.WithBackoffBaseDelay(BackoffBaseDelay.Milliseconds()),
		retry.WithBackoffMaxDelay(BackoffMaxDelay.Milliseconds()),
		retry.WithMaxTries(defaultDDLMaxRetry),
		retry.WithIsRetryableErr(errors.IsRetryableDDLError))
}

func (w *Writer) getDDLExecDB(event *commonEvent.DDLEvent) *sql.DB {
	if w.useAsyncDB(event) {
		return w.asyncDB
	}
	return w.db
}

func (w *Writer) getDDLReadTimeout(event *commonEvent.DDLEvent) string {
	if w.useAsyncDB(event) {
		return w.cfg.AsyncDDLTimeout
	}
	return w.cfg.ReadTimeout
}

func (w *Writer) useAsyncDB(event *commonEvent.DDLEvent) bool {
	return w.asyncDB != nil &&
		w.cfg.IsTiDB &&
		event.GetDDLType() == timodel.ActionAddIndex
}

// waitDDLDone wait current ddl
func (w *Writer) waitDDLDone(ctx context.Context, ddl *commonEvent.DDLEvent, ddlCreateTime string) error {
	query := ddl.GetDDLQuery()
	if timodel.ActionType(ddl.Type) == timodel.ActionRenameTables {
		executedQuery, skip, err := commonEvent.BuildAtomicRenameTablesQuery(ddl)
		if err != nil {
			return errors.Trace(err)
		}
		if skip {
			return nil
		}
		query = executedQuery
	}

	ticker := time.NewTicker(w.ddlPollInterval)
	ticker1 := time.NewTicker(ddlRunningLogInterval)
	defer ticker.Stop()
	defer ticker1.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case <-ticker1.C:
			log.Info("DDL is still running downstream, it blocks other DDL or DML events",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Int64("tableID", ddl.GetTableID()),
				zap.Uint64("startTs", ddl.GetStartTs()),
				zap.Uint64("commitTs", ddl.GetCommitTs()),
				zap.String("ddlQuery", util.RedactValue(query)),
				zap.String("ddlCreateTime", ddlCreateTime))
		}

		state, err := getDDLStateFromTiDB(ctx, w.db, query, ddlCreateTime)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errors.WrapError(errors.ErrDDLStateNotFound, err, "downstream")
		}
		switch state {
		case timodel.JobStateDone, timodel.JobStateSynced:
			log.Info("DDL replicate succeeded",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.Int64("tableID", ddl.GetTableID()),
				zap.Uint64("startTs", ddl.GetStartTs()),
				zap.Uint64("commitTs", ddl.GetCommitTs()),
				zap.String("ddlQuery", util.RedactValue(query)),
				zap.String("ddlCreateTime", ddlCreateTime))
			return nil
		case timodel.JobStateCancelled, timodel.JobStateRollingback, timodel.JobStateRollbackDone, timodel.JobStateCancelling:
			return errors.ErrExecDDLFailed.GenWithStackByArgs(query)
		case timodel.JobStateRunning, timodel.JobStateQueueing:
			switch ddl.GetDDLType() {
			// returned immediately if not block dml
			case timodel.ActionAddIndex:
				log.Info("DDL is running downstream",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.Int64("tableID", ddl.GetTableID()),
					zap.Uint64("startTs", ddl.GetStartTs()),
					zap.Uint64("commitTs", ddl.GetCommitTs()),
					zap.String("ddlQuery", util.RedactValue(query)),
					zap.String("ddlCreateTime", ddlCreateTime),
					zap.Any("ddlState", state))
				return nil
			}
		default:
			return errors.ErrDDLStateNotFound.GenWithStackByArgs(state)
		}
	}
}

// waitAsyncDDLDone wait previous ddl
func (w *Writer) waitAsyncDDLDone(event *commonEvent.DDLEvent) {
	switch event.GetBlockedTables().InfluenceType {
	// db-class, all-class ddl with not affect by async ddl, just return
	case commonEvent.InfluenceTypeDB, commonEvent.InfluenceTypeAll:
		return
	}

	for _, blockedTable := range event.GetBlockedTableNames() {
		// query the downstream,
		// if the ddl is still running, we should wait for it.
		err := w.checkAndWaitAsyncDDLDoneDownstream(blockedTable.SchemaName, blockedTable.TableName)
		if err != nil {
			log.Error("check previous asynchronous DDL failed, continue executing current DDL",
				zap.String("keyspace", w.ChangefeedID.Keyspace()),
				zap.String("changefeedID", w.ChangefeedID.Name()),
				zap.String("schemaName", blockedTable.SchemaName),
				zap.String("tableName", blockedTable.TableName),
				zap.String("ddlQuery", util.RedactValue(event.GetDDLQuery())),
				zap.Error(err))
		}
	}
}

// true means the async ddl is still running, false means the async ddl is done.
func (w *Writer) doQueryAsyncDDL(query, schemaName, tableName string, shouldLog bool) (bool, error) {
	rows, err := w.db.QueryContext(w.ctx, query, schemaName, tableName)
	if err != nil {
		return false, errors.WrapError(errors.ErrMySQLTxnError, err)
	}
	rets, err := export.GetSpecifiedColumnValuesAndClose(rows, "JOB_ID", "JOB_TYPE", "SCHEMA_STATE", "STATE", "QUERY")
	if err != nil {
		return false, errors.Trace(err)
	}

	if len(rets) == 0 {
		return false, nil
	}
	if shouldLog {
		ret := rets[0]
		jobID, jobType, schemaState, state, runningDDL := ret[0], ret[1], ret[2], ret[3], ret[4]
		log.Info("async DDL is still running",
			zap.String("keyspace", w.ChangefeedID.Keyspace()),
			zap.String("changefeedID", w.ChangefeedID.Name()),
			zap.String("schemaName", schemaName),
			zap.String("tableName", tableName),
			zap.String("jobID", jobID),
			zap.String("jobType", jobType),
			zap.String("schemaState", schemaState),
			zap.String("state", state),
			zap.String("ddlQuery", util.RedactValue(runningDDL)))
	}

	return true, nil
}

// query the ddl jobs to find the state of the async ddl
// if the ddl is still running, we should wait for it.
func (w *Writer) checkAndWaitAsyncDDLDoneDownstream(schemaName, tableName string) error {
	checkSQL := getCheckRunningAddIndexSQL(w.cfg)
	running, err := w.doQueryAsyncDDL(checkSQL, schemaName, tableName, true)
	if err != nil {
		return err
	}
	if !running {
		return nil
	}

	waitStart := time.Now()
	lastLogTime := waitStart
	ticker := time.NewTicker(w.ddlPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-w.ctx.Done():
			return nil
		case <-ticker.C:
			shouldLog := time.Since(lastLogTime) >= ddlRunningLogInterval
			running, err = w.doQueryAsyncDDL(checkSQL, schemaName, tableName, shouldLog)
			if err != nil {
				return err
			}
			if !running {
				log.Info("asynchronous DDL finished",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.String("schemaName", schemaName),
					zap.String("tableName", tableName),
					zap.Duration("duration", time.Since(waitStart)))
				return nil
			}
			if shouldLog {
				lastLogTime = time.Now()
			}
		}
	}
}
