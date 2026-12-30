// Copyright 2021 PingCAP, Inc.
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

package applier

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/phayes/freeport"
	dmysql "github.com/pingcap/ticdc/downstreamadapter/sink/mysql"
	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	"github.com/pingcap/ticdc/pkg/applier/message"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	misc "github.com/pingcap/ticdc/pkg/redo/common"
	"github.com/pingcap/ticdc/pkg/redo/reader"
	"github.com/pingcap/ticdc/pkg/redo/testutil"
	"github.com/pingcap/ticdc/pkg/redo/writer"
	pkgMysql "github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

var _ reader.RedoLogReader = &MockReader{}

// MockReader is a mock redo log reader that implements LogReader interface
type MockReader struct {
	checkpointTs uint64
	resolvedTs   uint64
	redoLogCh    chan *commonEvent.RedoDMLEvent
	ddlEventCh   chan *commonEvent.RedoDDLEvent
}

// NewMockReader creates a new MockReader
func NewMockReader(
	checkpointTs uint64,
	resolvedTs uint64,
	redoLogCh chan *commonEvent.RedoDMLEvent,
	ddlEventCh chan *commonEvent.RedoDDLEvent,
) *MockReader {
	return &MockReader{
		checkpointTs: checkpointTs,
		resolvedTs:   resolvedTs,
		redoLogCh:    redoLogCh,
		ddlEventCh:   ddlEventCh,
	}
}

// ResetReader implements LogReader.ReadLog
func (br *MockReader) Run(ctx context.Context) error {
	return nil
}

// ReadNextRow implements LogReader.ReadNextRow
func (br *MockReader) ReadNextRow(ctx context.Context) (row *commonEvent.RedoDMLEvent, err error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case row = <-br.redoLogCh:
	}
	return
}

// ReadNextDDL implements LogReader.ReadNextDDL
func (br *MockReader) ReadNextDDL(ctx context.Context) (ddl *commonEvent.RedoDDLEvent, err error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case ddl = <-br.ddlEventCh:
	}
	return
}

// ReadMeta implements LogReader.ReadMeta
func (br *MockReader) ReadMeta(ctx context.Context) (checkpointTs, resolvedTs uint64, version int, err error) {
	return br.checkpointTs, br.resolvedTs, misc.Version, nil
}

// GetChangefeedID implements LogReader.GetChangefeedID
func (br *MockReader) GetChangefeedID() common.ChangeFeedID {
	return common.ChangeFeedID{}
}

// GetVersion implements LogReader.GetVersion
func (br *MockReader) GetVersion() int {
	return misc.Version
}

func newFlag(flag uint) uint64 {
	var result common.ColumnFlagType
	if flag == pmysql.PriKeyFlag {
		result.SetIsHandleKey()
		result.SetIsPrimaryKey()
	}
	return uint64(result)
}

func TestSplitUpdatePreservesIndexPrefixLength(t *testing.T) {
	update := &commonEvent.RedoDMLEvent{
		Row: &commonEvent.DMLEventInRedoLog{
			Table:              &common.TableName{Schema: "test", Table: "t", TableID: 42},
			SourceTable:        &common.TableName{Schema: "app", Table: "t", TableID: 42},
			Columns:            []*commonEvent.RedoColumn{{Name: "id", Type: pmysql.TypeVarchar}},
			PreColumns:         []*commonEvent.RedoColumn{{Name: "id", Type: pmysql.TypeVarchar}},
			IndexColumns:       [][]int{{0}},
			IndexColumnLengths: [][]int{{4}},
		},
		Columns:    []commonEvent.RedoColumnValue{{Value: []byte("same-b"), Flag: newFlag(pmysql.PriKeyFlag)}},
		PreColumns: []commonEvent.RedoColumnValue{{Value: []byte("same-a"), Flag: newFlag(pmysql.PriKeyFlag)}},
	}
	deleted, inserted, err := splitUpdateEvent(update)
	require.NoError(t, err)
	for _, row := range []*commonEvent.RedoDMLEvent{deleted, inserted} {
		data, err := row.MarshalMsg(nil)
		require.NoError(t, err)
		var decoded commonEvent.RedoDMLEvent
		_, err = decoded.UnmarshalMsg(data)
		require.NoError(t, err)
		require.Equal(t, update.Row.SourceTable, decoded.Row.SourceTable)
		event := decoded.ToDMLEvent()
		require.Equal(t, 4, event.TableInfo.GetIndices()[0].Columns[0].Length)
		event.PostFlush()
	}
}

func TestApplyRowSpill(t *testing.T) {
	ap := NewRedoApplier(&RedoApplierConfig{})
	ap.needRecoveryInfo = false
	t.Cleanup(func() { require.NoError(t, ap.spillStore.Cleanup()) })
	newRow := func(startTs, commitTs uint64, value int64) *commonEvent.RedoDMLEvent {
		return &commonEvent.RedoDMLEvent{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs: startTs, CommitTs: commitTs,
				Table:        &common.TableName{Schema: "test", Table: "t", TableID: 42},
				Columns:      []*commonEvent.RedoColumn{{Name: "id", Type: pmysql.TypeLonglong}},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{{Value: value, Flag: newFlag(pmysql.PriKeyFlag)}},
		}
	}
	rows := []*commonEvent.RedoDMLEvent{
		newRow(105, 110, 1),
		newRow(115, 120, 2),
		newRow(115, 120, 3),
		newRow(125, 130, 4),
	}
	// Keep delete and update ordering within the second transaction.
	rows[1].Row.PreColumns, rows[1].Row.Columns = rows[1].Row.Columns, nil
	rows[1].PreColumns, rows[1].Columns = rows[1].Columns, nil
	rows[2].Row.PreColumns = rows[2].Row.Columns
	rows[2].PreColumns = []commonEvent.RedoColumnValue{{Value: int64(2), Flag: newFlag(pmysql.PriKeyFlag)}}
	for _, row := range rows {
		require.NoError(t, ap.applyRow(row, 100))
	}
	require.Equal(t, int64(len(rows)), ap.spillStore.Stats().PayloadWriteCount)
	require.Zero(t, ap.spillStore.Stats().PayloadDecodeCount, "enqueue must keep DML materialization lazy")
	// Mutating the input after enqueue must not affect disk-backed replay.
	rows[0].Columns[0].Value = int64(99)

	group := ap.eventsGroup[42]
	limit := message.ResolveLimit{MaxMessages: 1, MaxBytes: 1}
	batch, hasMore, err := group.PrepareResolve(120, limit)
	require.NoError(t, err)
	require.True(t, hasMore)
	require.Len(t, batch.Messages, 1)
	events := message.DMLMessagesToEvents(batch.Messages)
	require.Len(t, events, 1)
	row, ok := events[0].GetNextRow()
	require.True(t, ok)
	require.Equal(t, int64(1), row.Row.GetInt64(0))
	events[0].PostFlush()
	require.Zero(t, ap.spillStore.Stats().AppliedEventCount, "spill data must survive until acknowledgement")
	require.NoError(t, batch.Ack())

	batch, hasMore, err = group.PrepareResolve(120, limit)
	require.NoError(t, err)
	require.False(t, hasMore)
	require.Len(t, batch.Messages, 2, "one transaction must remain intact despite batch limits")
	events = message.DMLMessagesToEvents(batch.Messages)
	require.Len(t, events, 1)
	require.Equal(t, uint64(120), events[0].CommitTs)
	require.Equal(t, uint64(115), events[0].StartTs)
	require.Equal(t, []common.RowType{common.RowTypeDelete, common.RowTypeUpdate, common.RowTypeUpdate}, events[0].RowTypes)
	require.Equal(t, int32(2), events[0].Length)
	events[0].PostFlush()
	require.NoError(t, batch.Ack())

	batch, _, err = group.PrepareResolve(130, limit)
	require.NoError(t, err)
	require.Len(t, batch.Messages, 1, "rows after the DDL barrier must remain pending")
	require.NoError(t, batch.Ack())
	require.Equal(t, int64(len(rows)), ap.spillStore.Stats().AppliedEventCount)
	require.Zero(t, ap.spillStore.PendingBytes())
}

func TestApplySkippedDropCleansSpill(t *testing.T) {
	ap := NewRedoApplier(&RedoApplierConfig{})
	t.Cleanup(func() { require.NoError(t, ap.spillStore.Cleanup()) })
	ap.tableDDLTs[42] = ddlTs{ts: 100}
	ap.tableDDLTs[common.DDLSpanTableID] = ddlTs{ts: 120}
	require.NoError(t, ap.applyRow(&commonEvent.RedoDMLEvent{
		Row: &commonEvent.DMLEventInRedoLog{
			StartTs: 105, CommitTs: 110,
			Table: &common.TableName{Schema: "test", Table: "t", TableID: 42},
		},
	}, 100))
	require.Positive(t, ap.spillStore.PendingBytes())
	require.NoError(t, ap.applyDDL(t.Context(), &commonEvent.RedoDDLEvent{
		Type: byte(model.ActionDropTable),
		DDL: &commonEvent.DDLEventInRedoLog{
			CommitTs: 120, Query: "DROP TABLE test.t",
			NeedDroppedTables: &commonEvent.InfluencedTables{
				InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{42},
			},
		},
	}, 100))
	require.Empty(t, ap.eventsGroup)
	require.Zero(t, ap.spillStore.PendingBytes())
	require.Zero(t, ap.spillStore.Stats().PayloadDecodeCount, "discarded rows must not be materialized")
}

func TestConsumeLogsCleansSpillOnCancel(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	ap := NewRedoApplier(&RedoApplierConfig{Dir: dir})
	ap.needRecoveryInfo = false
	t.Cleanup(func() { require.NoError(t, ap.spillStore.Cleanup()) })
	require.NoError(t, ap.applyRow(&commonEvent.RedoDMLEvent{
		Row: &commonEvent.DMLEventInRedoLog{
			StartTs: 105, CommitTs: 110,
			Table: &common.TableName{Schema: "test", Table: "t", TableID: 42},
		},
	}, 100))
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, 1)
	ap.rd = NewMockReader(100, 130, nil, nil)
	ap.updateSplitter = newUpdateEventSplitter(ap.rd, dir)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, ap.consumeLogs(ctx), context.Canceled)
	files, err = os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files, "cancelled replay must remove spill payloads and the index")
}

func TestApplyReplicationKeyLossRecovery(t *testing.T) {
	for _, completed := range []bool{true, false} {
		t.Run(fmt.Sprintf("completed=%t", completed), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			defer db.Close()
			changefeedID := common.NewChangefeedID4Test("default", "test")
			mysqlCfg := pkgMysql.New()
			// Recovery queries remain enabled in the applier. Metadata writes are
			// exercised explicitly below; only reapplying the unfinished ALTER
			// omits their repetition, to keep that control case focused on replay.
			mysqlCfg.EnableDDLTs = completed
			mysqlCfg.IsTiDB = false
			stats := statistics.New(changefeedID, common.DefaultKeyspaceID)
			metadataWriter := pkgMysql.NewWriter(ctx, 0, db, mysqlCfg, changefeedID, stats, nil)
			defer metadataWriter.Close()
			ddl := &commonEvent.DDLEvent{
				Type: byte(model.ActionDropColumn), SchemaName: "test", TableName: "t",
				Query: "ALTER TABLE test.t DROP COLUMN id", FinishedTs: 120,
				BlockedTables: &commonEvent.InfluencedTables{
					InfluenceType: commonEvent.InfluenceTypeNormal,
					TableIDs:      []int64{42, common.DDLSpanTableID},
				},
				NeedDroppedTables: &commonEvent.InfluencedTables{
					InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: []int64{42},
				},
			}
			// Persist the actual key-loss payload: before execution both records
			// are unfinished, and after execution both must survive as finished.
			insertSQL := "INSERT INTO tidb_cdc.ddl_ts_v1 (ticdc_cluster_id, changefeed, ddl_ts, table_id, finished, is_syncpoint) VALUES " +
				"('default', 'default/test', '120', 42, %d, 0), ('default', 'default/test', '120', 0, %d, 0) " +
				"ON DUPLICATE KEY UPDATE finished=VALUES(finished), ddl_ts=VALUES(ddl_ts), is_syncpoint=VALUES(is_syncpoint);"
			mock.ExpectBegin()
			mock.ExpectExec(fmt.Sprintf(insertSQL, 0, 0)).WillReturnResult(sqlmock.NewResult(0, 2))
			mock.ExpectCommit()
			require.NoError(t, metadataWriter.SendDDLTsPre(ddl))
			if completed {
				mock.ExpectBegin()
				mock.ExpectExec(fmt.Sprintf(insertSQL, 1, 1)).WillReturnResult(sqlmock.NewResult(0, 2))
				// No DELETE is allowed: it would discard the table's recovery bound.
				mock.ExpectCommit()
				require.NoError(t, metadataWriter.SendDDLTs(ddl))
			}
			for _, tableID := range []int64{42, common.DDLSpanTableID} {
				query := fmt.Sprintf("SELECT table_id, ddl_ts, finished, is_syncpoint FROM tidb_cdc.ddl_ts_v1 "+
					"WHERE (ticdc_cluster_id, changefeed, table_id) IN (('default', 'default/test', %d), ('default', 'default/test', -1))", tableID)
				mock.ExpectQuery(query).WillReturnRows(sqlmock.NewRows([]string{"table_id", "ddl_ts", "finished", "is_syncpoint"}).
					AddRow(tableID, 120, completed, false))
			}
			if !completed {
				mock.ExpectBegin()
				mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectExec(ddl.Query).WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectCommit()
			}

			var keyFlag common.ColumnFlagType
			keyFlag.SetIsHandleKey()
			keyFlag.SetIsUniqueKey()
			rows := make(chan *commonEvent.RedoDMLEvent, 1)
			rows <- &commonEvent.RedoDMLEvent{
				Row: &commonEvent.DMLEventInRedoLog{
					StartTs: 105, CommitTs: 110,
					Table: &common.TableName{Schema: "test", Table: "t", TableID: 42},
					Columns: []*commonEvent.RedoColumn{
						{Name: "id", Type: pmysql.TypeLonglong}, {Name: "v", Type: pmysql.TypeLong},
					},
					IndexColumns: [][]int{{0}},
				},
				Columns: []commonEvent.RedoColumnValue{{Value: int64(1), Flag: uint64(keyFlag)}, {Value: int64(10)}},
			}
			close(rows)
			ddls := make(chan *commonEvent.RedoDDLEvent, 1)
			ddls <- &commonEvent.RedoDDLEvent{
				Type: ddl.Type, TableName: common.TableName{Schema: "test", Table: "t", TableID: 42},
				DDL: &commonEvent.DDLEventInRedoLog{
					CommitTs: ddl.FinishedTs, Query: ddl.Query,
					Columns:       []*commonEvent.ColumnInfo{{Name: "v", Type: pmysql.TypeLong}},
					BlockedTables: ddl.BlockedTables, NeedDroppedTables: ddl.NeedDroppedTables,
				},
			}
			close(ddls)
			ap := NewRedoApplier(&RedoApplierConfig{Dir: t.TempDir()})
			ap.rd = NewMockReader(100, 130, rows, ddls)
			ap.updateSplitter = newUpdateEventSplitter(ap.rd, ap.cfg.Dir)
			ap.mysqlSink = dmysql.NewMySQLSink(ctx, changefeedID, mysqlCfg, db, false, false, time.Second, common.DefaultKeyspaceID)
			defer ap.mysqlSink.Close()
			require.True(t, ap.needRecoveryInfo)
			require.ErrorIs(t, ap.consumeLogs(ctx), errApplyFinished)
			require.Zero(t, ap.appliedLogCount, "old-schema INSERT must not be replayed")
			if completed {
				require.Zero(t, ap.appliedDDLCount, "completed key-loss ALTER must not be replayed")
			} else {
				require.Equal(t, uint64(1), ap.appliedDDLCount, "unfinished ALTER must still be replayed")
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func newDDLTestApplier(t *testing.T) (*RedoApplier, sqlmock.Sqlmock) {
	t.Helper()
	ctx := t.Context()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	cfg := pkgMysql.New()
	cfg.WorkerCount = 1
	cfg.EnableDDLTs = false
	ap := NewRedoApplier(&RedoApplierConfig{})
	ap.tableDDLTs[common.DDLSpanTableID] = ddlTs{ts: 100}
	ap.mysqlSink = dmysql.NewMySQLSink(ctx, common.NewChangefeedID4Test("default", "test"),
		cfg, db, false, false, time.Second, common.DefaultKeyspaceID)
	t.Cleanup(func() {
		mock.ExpectClose()
		ap.mysqlSink.Close()
		require.NoError(t, mock.ExpectationsWereMet())
	})

	return ap, mock
}

func expectDDL(mock sqlmock.Sqlmock, query string) {
	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(query).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()
}

func TestApplyDuplicateNonIdempotentDDLs(t *testing.T) {
	ctx := t.Context()
	ap, mock := newDDLTestApplier(t)
	apply := func(ddlType model.ActionType, commitTs uint64, query string) error {
		return ap.applyDDL(ctx, &commonEvent.RedoDDLEvent{
			Type:      byte(ddlType),
			TableName: common.TableName{Schema: "test"},
			DDL:       &commonEvent.DDLEventInRedoLog{StartTs: commitTs - 1, CommitTs: commitTs, Query: query},
		}, 100)
	}

	const swap = "RENAME TABLE `a` TO `tmp`, `b` TO `a`, `tmp` TO `b`"
	const exchange = "ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE x"
	// A failed write must leave the swap eligible for retry.
	mock.ExpectBegin().WillReturnError(sql.ErrTxDone)
	require.ErrorIs(t, apply(model.ActionRenameTables, 120, swap), sql.ErrTxDone)
	require.Zero(t, ap.appliedDDLCount)

	// Copies of the two DDL types can be interleaved at the same commit ts.
	expectDDL(mock, swap)
	expectDDL(mock, exchange)
	for range 2 {
		require.NoError(t, apply(model.ActionRenameTables, 120, swap))
		require.NoError(t, apply(model.ActionExchangeTablePartition, 120, exchange))
	}
	require.Equal(t, uint64(2), ap.appliedDDLCount)

	// Legacy logs also need deduplication for exchanges at a later commit ts.
	ap.needRecoveryInfo = false
	expectDDL(mock, exchange)
	for range 2 {
		require.NoError(t, apply(model.ActionExchangeTablePartition, 130, exchange))
	}
	require.Equal(t, uint64(3), ap.appliedDDLCount)

	// Legacy multi-table renames are split into single-table events. Pass all
	// of them through to the sink, including copies from another redo file.
	const renameA = "RENAME TABLE a TO a1"
	const renameB = "RENAME TABLE b TO b1"
	for _, query := range []string{renameA, renameB, renameA, renameB} {
		expectDDL(mock, query)
		require.NoError(t, apply(model.ActionRenameTable, 140, query))
	}
	require.Equal(t, uint64(7), ap.appliedDDLCount)
}

func TestApplyInterleavedDuplicateDDLs(t *testing.T) {
	for _, tc := range []struct {
		ddlType model.ActionType
		queryA  string
		queryB  string
	}{
		{
			ddlType: model.ActionRenameTables,
			queryA:  "RENAME TABLE `a` TO `tmp`, `b` TO `a`, `tmp` TO `b`",
			queryB:  "RENAME TABLE `c` TO `tmp`, `d` TO `c`, `tmp` TO `d`",
		},
		{
			ddlType: model.ActionExchangeTablePartition,
			queryA:  "ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE x",
			queryB:  "ALTER TABLE pt EXCHANGE PARTITION p1 WITH TABLE y",
		},
	} {
		t.Run(tc.ddlType.String(), func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			storage := "file://" + dir
			meta := misc.NewMeta(100, 200)
			data, err := meta.MarshalMsg(nil)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "capture_default_test_meta_1.meta"), data, 0o600))

			cfg, err := writer.NewConfig(common.NewChangefeedID4Test("default", "test"), testutil.NewConsistentConfig(storage))
			require.NoError(t, err)
			var filename string
			w, err := writer.NewDDLWriter(ctx, cfg, writer.WithLogFileName(func() string { return filename }))
			require.NoError(t, err)
			defer func() { require.NoError(t, w.Close()) }()

			a := &commonEvent.DDLEvent{Type: byte(tc.ddlType), SchemaName: "test", FinishedTs: 120, Query: tc.queryA}
			b := &commonEvent.DDLEvent{Type: byte(tc.ddlType), SchemaName: "test", FinishedTs: 150, Query: tc.queryB}
			// Use a different capture after restart so even filename order is A, B, A, B.
			for capture := range 2 {
				for _, ddl := range []*commonEvent.DDLEvent{a, b} {
					filename = fmt.Sprintf("capture%d_test_ddl_%d_1.log", capture, ddl.FinishedTs)
					require.NoError(t, w.WriteDDLEvent(ctx, ddl))
				}
			}

			rd, err := createRedoReaderImpl(ctx, &RedoApplierConfig{Storage: storage, Dir: t.TempDir()})
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- rd.Run(ctx) }()

			ap, mock := newDDLTestApplier(t)
			expectDDL(mock, tc.queryA)
			expectDDL(mock, tc.queryB)
			// The applier retains only the last successful commit ts for this type.
			for _, want := range []*commonEvent.DDLEvent{a, a, b, b} {
				ddl, err := rd.ReadNextDDL(ctx)
				require.NoError(t, err)
				require.NotNil(t, ddl)
				require.Equal(t, want.Type, ddl.Type)
				require.Equal(t, want.FinishedTs, ddl.DDL.CommitTs)
				require.Equal(t, want.Query, ddl.DDL.Query)
				require.NoError(t, ap.applyDDL(ctx, ddl, meta.CheckpointTs))
			}
			require.NoError(t, <-done)
			ddl, err := rd.ReadNextDDL(ctx)
			require.NoError(t, err)
			require.Nil(t, ddl)
			require.Equal(t, uint64(2), ap.appliedDDLCount)
		})
	}
}

func TestApply(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	checkpointTs := uint64(1000)
	resolvedTs := uint64(2000)
	redoLogCh := make(chan *commonEvent.RedoDMLEvent, 1024)
	ddlEventCh := make(chan *commonEvent.RedoDDLEvent, 1024)
	createMockReader := func(ctx context.Context, cfg *RedoApplierConfig) (reader.RedoLogReader, error) {
		return NewMockReader(checkpointTs, resolvedTs, redoLogCh, ddlEventCh), nil
	}

	// DML sink and DDL sink share the same db
	db := getMockDB(t)

	createRedoReaderBak := createRedoReader
	createRedoReader = createMockReader
	defer func() {
		createRedoReader = createRedoReaderBak
	}()

	tableInfo := common.NewTableInfo4Decoder("test", &model.TableInfo{
		Name:  ast.NewCIStr("t1"),
		State: model.StatePublic,
	})
	dmls := []*commonEvent.RedoDMLEvent{
		{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1100,
				CommitTs: 1200,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(1),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("20"),
				},
			},
		},
		// update event which doesn't modify handle key
		// split into delete+insert when safe-mode is true
		{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1120,
				CommitTs: 1220,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				PreColumns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(1),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("3"),
				},
			},
			PreColumns: []commonEvent.RedoColumnValue{
				{
					Value: int64(1),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("20"),
				},
			},
		},
		{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1150,
				CommitTs: 1250,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(10),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("20"),
				},
			},
		},
		{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1150,
				CommitTs: 1250,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(100),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("200"),
				},
			},
		},
		{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1200,
				CommitTs: resolvedTs,
				Table:    &tableInfo.TableName,
				PreColumns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			PreColumns: []commonEvent.RedoColumnValue{
				{
					Value: int64(10),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("20"),
				},
			},
		},
		{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1200,
				CommitTs: resolvedTs,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				PreColumns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(2),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("3"),
				},
			},
			PreColumns: []commonEvent.RedoColumnValue{
				{
					Value: int64(1),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("3"),
				},
			},
		},
		{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1200,
				CommitTs: resolvedTs,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				PreColumns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(200),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("300"),
				},
			},
			PreColumns: []commonEvent.RedoColumnValue{
				{
					Value: int64(100),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte("200"),
				},
			},
		},
	}
	for _, dml := range dmls {
		redoLogCh <- dml
	}
	ddls := []*commonEvent.RedoDDLEvent{
		{
			DDL: &commonEvent.DDLEventInRedoLog{
				CommitTs: checkpointTs,
				Query:    "create table checkpoint(id int)",
			},
			TableName: common.TableName{
				Schema: "test", Table: "checkpoint",
			},
			Type: byte(model.ActionCreateTable),
		},
		{
			DDL: &commonEvent.DDLEventInRedoLog{
				CommitTs: resolvedTs,
				Query:    "create table resolved(id int not null unique key)",
			},
			TableName: common.TableName{
				Schema: "test", Table: "resolved",
			},
			Type: byte(model.ActionCreateTable),
		},
	}
	for _, ddl := range ddls {
		ddlEventCh <- ddl
	}
	close(redoLogCh)
	close(ddlEventCh)

	dir, err := os.Getwd()
	require.Nil(t, err)
	applyCfg := &RedoApplierConfig{
		SinkURI: "mysql://127.0.0.1:4000/?worker-count=1&max-txn-row=1" +
			"&tidb_placement_mode=ignore&safe-mode=false&cache-prep-stmts=false" +
			"&multi-stmt-enable=false&enable-ddl-ts=false&batch-dml-enable=false&enable-ddl-ts=false",
		Dir: dir,
	}
	ap := NewRedoApplier(applyCfg)
	// use mock db init sink
	cfg := &config.ChangefeedConfig{
		ChangefeedID: common.NewChangefeedID4Test(common.DefaultKeyspace.Name, "test"),
		SinkURI:      applyCfg.SinkURI,
		SinkConfig:   config.GetDefaultReplicaConfig().Sink,
	}
	mysqlCfg := pkgMysql.New()
	sinkURI, err := url.Parse(cfg.SinkURI)
	require.NoError(t, err)
	mysqlCfg.Apply(sinkURI, cfg.ChangefeedID, cfg)
	ap.mysqlSink = dmysql.NewMySQLSink(ctx, cfg.ChangefeedID, mysqlCfg, db, false, false, 1*time.Second, common.DefaultKeyspaceID)
	ap.needRecoveryInfo = false
	err = ap.Apply(ctx)
	require.Nil(t, err)
}

func TestApplyBigTxn(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	checkpointTs := uint64(1000)
	resolvedTs := uint64(2000)
	redoLogCh := make(chan *commonEvent.RedoDMLEvent, 1024)
	ddlEventCh := make(chan *commonEvent.RedoDDLEvent, 1024)
	createMockReader := func(ctx context.Context, cfg *RedoApplierConfig) (reader.RedoLogReader, error) {
		return NewMockReader(checkpointTs, resolvedTs, redoLogCh, ddlEventCh), nil
	}

	// DML sink and DDL sink share the same db
	db := getMockDBForBigTxn(t)

	createRedoReaderBak := createRedoReader
	createRedoReader = createMockReader
	defer func() {
		createRedoReader = createRedoReaderBak
	}()

	tableInfo := common.NewTableInfo4Decoder("test", &model.TableInfo{
		Name:  ast.NewCIStr("t1"),
		State: model.StatePublic,
	})

	dmls := make([]*commonEvent.RedoDMLEvent, 0)
	// insert some rows
	for i := 1; i <= 100; i++ {
		dml := &commonEvent.RedoDMLEvent{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1100,
				CommitTs: 1200,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(i),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte(fmt.Sprintf("%d", i+1)),
				},
			},
		}
		dmls = append(dmls, dml)
	}
	// update
	for i := 1; i <= 100; i++ {
		dml := &commonEvent.RedoDMLEvent{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1200,
				CommitTs: 1300,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				PreColumns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(i * 10),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte(fmt.Sprintf("%d", i*10+1)),
				},
			},
			PreColumns: []commonEvent.RedoColumnValue{
				{
					Value: int64(i),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte(fmt.Sprintf("%d", i+1)),
				},
			},
		}
		dmls = append(dmls, dml)
	}
	// delete and update
	for i := 1; i <= 50; i++ {
		dml := &commonEvent.RedoDMLEvent{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1300,
				CommitTs: resolvedTs,
				Table:    &tableInfo.TableName,
				PreColumns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			PreColumns: []commonEvent.RedoColumnValue{
				{
					Value: int64(i * 10),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte(fmt.Sprintf("%d", i*10+1)),
				},
			},
		}
		dmls = append(dmls, dml)
	}
	for i := 51; i <= 100; i++ {
		dml := &commonEvent.RedoDMLEvent{
			Row: &commonEvent.DMLEventInRedoLog{
				StartTs:  1300,
				CommitTs: resolvedTs,
				Table:    &tableInfo.TableName,
				Columns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				PreColumns: []*commonEvent.RedoColumn{
					{Name: "a", Type: pmysql.TypeLong},
					{Name: "b", Type: pmysql.TypeString},
				},
				IndexColumns: [][]int{{0}},
			},
			Columns: []commonEvent.RedoColumnValue{
				{
					Value: int64(i * 100),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte(fmt.Sprintf("%d", i*100+1)),
				},
			},
			PreColumns: []commonEvent.RedoColumnValue{
				{
					Value: int64(i * 10),
					Flag:  newFlag(pmysql.PriKeyFlag),
				},
				{
					Value: []byte(fmt.Sprintf("%d", i*10+1)),
				},
			},
		}
		dmls = append(dmls, dml)
	}
	for _, dml := range dmls {
		redoLogCh <- dml
	}
	ddls := []*commonEvent.RedoDDLEvent{
		{
			DDL: &commonEvent.DDLEventInRedoLog{
				CommitTs: checkpointTs,
				Query:    "create table checkpoint(id int)",
			},
			TableName: common.TableName{
				Schema: "test", Table: "checkpoint",
			},
			Type: byte(model.ActionCreateTable),
		},
		{
			DDL: &commonEvent.DDLEventInRedoLog{
				CommitTs: resolvedTs,
				Query:    "create table resolved(id int not null unique key)",
			},
			TableName: common.TableName{
				Schema: "test", Table: "resolved",
			},
			Type: byte(model.ActionCreateTable),
		},
	}
	for _, ddl := range ddls {
		ddlEventCh <- ddl
	}
	close(redoLogCh)
	close(ddlEventCh)

	dir, err := os.Getwd()
	require.Nil(t, err)
	applyCfg := &RedoApplierConfig{
		SinkURI: "mysql://127.0.0.1:4000/?worker-count=1&max-txn-row=1" +
			"&tidb_placement_mode=ignore&safe-mode=false&cache-prep-stmts=false" +
			"&multi-stmt-enable=false&enable-ddl-ts=false&batch-dml-enable=false&enable-ddl-ts=false",
		Dir: dir,
	}
	ap := NewRedoApplier(applyCfg)
	// use mock db init sink
	cfg := &config.ChangefeedConfig{
		ChangefeedID: common.NewChangefeedID4Test(common.DefaultKeyspace.Name, "test"),
		SinkURI:      applyCfg.SinkURI,
		SinkConfig:   config.GetDefaultReplicaConfig().Sink,
	}
	mysqlCfg := pkgMysql.New()
	sinkURI, err := url.Parse(cfg.SinkURI)
	require.NoError(t, err)
	mysqlCfg.Apply(sinkURI, cfg.ChangefeedID, cfg)
	ap.mysqlSink = dmysql.NewMySQLSink(ctx, cfg.ChangefeedID, mysqlCfg, db, false, false, 1*time.Second, common.DefaultKeyspaceID)
	ap.needRecoveryInfo = false
	err = ap.Apply(ctx)
	require.Nil(t, err)
}

func TestApplyMeetSinkError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	port, err := freeport.GetFreePort()
	require.Nil(t, err)
	cfg := &RedoApplierConfig{
		Storage: "blackhole://",
		SinkURI: fmt.Sprintf("mysql://127.0.0.1:%d/?read-timeout=1s&timeout=1s", port),
	}
	ap := NewRedoApplier(cfg)
	err = ap.Apply(ctx)
	require.Regexp(t, "CDC:ErrMySQLConnectionError", err)
}

func TestApplyWithSinkTimezone(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	port, err := freeport.GetFreePort()
	require.Nil(t, err)
	cfg := &RedoApplierConfig{
		Storage: "blackhole://",
		SinkURI: fmt.Sprintf(
			"mysql://127.0.0.1:%d/?time-zone=Asia%%2FShanghai&read-timeout=1s&timeout=1s",
			port,
		),
	}
	ap := NewRedoApplier(cfg)
	err = ap.Apply(ctx)
	require.Regexp(t, "CDC:ErrMySQLConnectionError", err)
	require.NotContains(t, err.Error(), "TiCDC server timezone")
}

func getMockDB(t *testing.T) *sql.DB {
	// normal db
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.Nil(t, err)

	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("create table checkpoint(id int)").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO `test`.`t1` (`a`,`b`) VALUES (?,?)").
		WithArgs(1, []byte([]byte("20"))).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	mock.ExpectBegin()
	mock.ExpectExec("UPDATE `test`.`t1` SET `a` = ?,`b` = ? WHERE `a` = ? LIMIT 1").
		WithArgs(1, []byte("3"), 1).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	mock.ExpectBegin()
	mock.ExpectExec("INSERT INTO `test`.`t1` (`a`,`b`) VALUES (?,?)").
		WithArgs(10, []byte([]byte("20"))).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("INSERT INTO `test`.`t1` (`a`,`b`) VALUES (?,?)").
		WithArgs(100, []byte("200")).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	// First, apply row which commitTs equal to resolvedTs
	mock.ExpectBegin()
	mock.ExpectExec("DELETE FROM `test`.`t1` WHERE `a` = ? LIMIT 1").
		WithArgs(10).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `test`.`t1` WHERE `a` = ? LIMIT 1").
		WithArgs(1).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("DELETE FROM `test`.`t1` WHERE `a` = ? LIMIT 1").
		WithArgs(100).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("INSERT INTO `test`.`t1` (`a`,`b`) VALUES (?,?)").
		WithArgs(2, []byte("3")).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("INSERT INTO `test`.`t1` (`a`,`b`) VALUES (?,?)").
		WithArgs(200, []byte("300")).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	// Then, apply ddl which commitTs equal to resolvedTs
	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("create table resolved(id int not null unique key)").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	mock.ExpectClose()
	return db
}

func getMockDBForBigTxn(t *testing.T) *sql.DB {
	// normal db
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.Nil(t, err)

	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("create table checkpoint(id int)").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	mock.ExpectBegin()
	for i := 1; i <= 100; i++ {
		mock.ExpectExec("INSERT INTO `test`.`t1` (`a`,`b`) VALUES (?,?)").
			WithArgs(i, []byte(fmt.Sprintf("%d", i+1))).
			WillReturnResult(sqlmock.NewResult(1, 1))
	}
	mock.ExpectCommit()

	mock.ExpectBegin()
	for i := 1; i <= 100; i++ {
		mock.ExpectExec("DELETE FROM `test`.`t1` WHERE `a` = ? LIMIT 1").
			WithArgs(i).
			WillReturnResult(sqlmock.NewResult(1, 1))
	}
	for i := 1; i <= 100; i++ {
		mock.ExpectExec("INSERT INTO `test`.`t1` (`a`,`b`) VALUES (?,?)").
			WithArgs(i*10, []byte(fmt.Sprintf("%d", i*10+1))).
			WillReturnResult(sqlmock.NewResult(1, 1))
	}
	mock.ExpectCommit()

	// First, apply row which commitTs equal to resolvedTs
	mock.ExpectBegin()
	for i := 1; i <= 100; i++ {
		mock.ExpectExec("DELETE FROM `test`.`t1` WHERE `a` = ? LIMIT 1").
			WithArgs(i * 10).
			WillReturnResult(sqlmock.NewResult(1, 1))
	}
	for i := 51; i <= 100; i++ {
		mock.ExpectExec("INSERT INTO `test`.`t1` (`a`,`b`) VALUES (?,?)").
			WithArgs(i*100, []byte(fmt.Sprintf("%d", i*100+1))).
			WillReturnResult(sqlmock.NewResult(1, 1))
	}
	mock.ExpectCommit()

	// Then, apply ddl which commitTs equal to resolvedTs
	mock.ExpectBegin()
	mock.ExpectExec("USE `test`;").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("SET TIMESTAMP = DEFAULT").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("create table resolved(id int not null unique key)").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	mock.ExpectClose()
	return db
}
