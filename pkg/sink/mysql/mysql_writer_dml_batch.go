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
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	cerror "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/sqlmodel"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

// mysql_writer DML flow exposes three batching levels:
//  1. Normal SQL: one row → one statement, no batching (`generateNormalSQL`/`generateNormalSQLs`).
//  2. Per-event batch: rows inside a single DMLEvent are grouped before execution
//     (`generateSQLForSingleEvent`/`generateBatchSQLsPerEvent`).
//  3. Cross-event batch: multiple events are merged first, then emitted as a limited set of SQLs
//     (`generateBatchSQL` plus the `buildRowChanges*` helpers).
// Sections below are separated with ===== comments to highlight these layers.

// rowChangeWithKeys keeps a row change with its row/previous-row keys to assist de-duplication.
type rowChangeWithKeys struct {
	rowChange  *commonEvent.RowChange
	rowKeys    []byte
	preRowKeys []byte
	commitTs   uint64
}

// ===== Normal SQL (one row -> one statement) =====

// generateNormalSQLs simply iterates each event and produces SQLs without batching.
func (w *Writer) generateNormalSQLs(events []*commonEvent.DMLEvent) ([]string, [][]interface{}, []common.RowType) {
	var (
		queries  []string
		args     [][]interface{}
		rowTypes []common.RowType
	)

	for _, event := range events {
		if event.Len() == 0 {
			continue
		}

		queryList, argsList, rowTypesList := w.generateNormalSQL(event)
		queries = append(queries, queryList...)
		args = append(args, argsList...)
		rowTypes = append(rowTypes, rowTypesList...)
	}
	return queries, args, rowTypes
}

// generateNormalSQL converts a single DMLEvent into SQL statements, respecting safe mode.
func (w *Writer) generateNormalSQL(event *commonEvent.DMLEvent) ([]string, [][]interface{}, []common.RowType) {
	// Only events committed strictly after ReplicatingTs can leave replay safe mode.
	inSafeMode := w.cfg.SafeMode || w.isInErrorCausedSafeMode || event.CommitTs <= event.ReplicatingTs

	var (
		queries      []string
		argsList     [][]interface{}
		rowTypesList []common.RowType
	)
	for {
		row, ok := event.GetNextRow()
		if !ok {
			event.Rewind()
			break
		}
		var (
			query   string
			args    []interface{}
			rowType common.RowType
		)
		switch row.RowType {
		case common.RowTypeUpdate:
			if inSafeMode {
				query, args = buildDelete(event.TableInfo, row)
				if query != "" {
					queries = append(queries, query)
					argsList = append(argsList, args)
					rowTypesList = append(rowTypesList, common.RowTypeDelete)
				}
				query, args = buildInsert(event.TableInfo, row, inSafeMode)
				rowType = common.RowTypeInsert
			} else {
				query, args = buildUpdate(event.TableInfo, row)
				rowType = common.RowTypeUpdate
			}
		case common.RowTypeDelete:
			query, args = buildDelete(event.TableInfo, row)
			rowType = common.RowTypeDelete
		case common.RowTypeInsert:
			query, args = buildInsert(event.TableInfo, row, inSafeMode)
			rowType = common.RowTypeInsert
		}

		if query != "" {
			queries = append(queries, query)
			argsList = append(argsList, args)
			rowTypesList = append(rowTypesList, rowType)
		}
	}
	return queries, argsList, rowTypesList
}

// ===== Per-event batch (single DMLEvent) =====

// generateSQLForSingleEvent batches all row changes of one DMLEvent using the given safe-mode flag.
func (w *Writer) generateSQLForSingleEvent(event *commonEvent.DMLEvent, inDataSafeMode bool) ([]string, [][]interface{}, []common.RowType) {
	tableInfo := event.TableInfo
	rowLists := make([]commonEvent.RowChange, 0, event.Len())
	for {
		row, ok := event.GetNextRow()
		if !ok {
			event.Rewind()
			break
		}
		rowLists = append(rowLists, row)
	}
	return w.batchSingleTxnRowChanges(rowLists, tableInfo, inDataSafeMode)
}

// generateSafeBatchSQLForSingleEvent rewrites updates as delete/replace pairs
// so safe mode can recover rows missing downstream without merging events.
func (w *Writer) generateSafeBatchSQLForSingleEvent(event *commonEvent.DMLEvent) ([]string, [][]any, []common.RowType) {
	rows := make([]commonEvent.RowChange, 0, event.Len()*2)
	for {
		row, ok := event.GetNextRow()
		if !ok {
			event.Rewind()
			break
		}
		if row.RowType == common.RowTypeUpdate {
			rows = append(rows,
				commonEvent.RowChange{RowType: common.RowTypeDelete, PreRow: row.PreRow},
				commonEvent.RowChange{RowType: common.RowTypeInsert, Row: row.Row})
		} else {
			rows = append(rows, row)
		}
	}
	return w.batchSingleTxnRowChanges(rows, event.TableInfo, true)
}

// generateBatchSQLsPerEvent falls back to per-event batching when cross-event merging is not possible.
func (w *Writer) generateBatchSQLsPerEvent(events []*commonEvent.DMLEvent) ([]string, [][]interface{}, []common.RowType) {
	var (
		queries      []string
		args         [][]interface{}
		rowTypesList []common.RowType
	)
	for _, event := range events {
		if event.Len() == 0 {
			continue
		}
		inSafeMode := w.cfg.SafeMode || w.isInErrorCausedSafeMode || event.CommitTs <= event.ReplicatingTs
		var (
			sqls     []string
			vals     [][]any
			rowTypes []common.RowType
		)
		if inSafeMode {
			sqls, vals, rowTypes = w.generateSafeBatchSQLForSingleEvent(event)
		} else {
			sqls, vals, rowTypes = w.generateSQLForSingleEvent(event, false)
		}
		queries = append(queries, sqls...)
		args = append(args, vals...)
		rowTypesList = append(rowTypesList, rowTypes...)
	}
	return queries, args, rowTypesList
}

// ========= Cross-event batch: multiple DMLEvents ========

// buildRowChangesForUnSafeBatch merges row changes within the same batch following the
// unsafe-mode algorithm that splits delete/update/insert combinations.
// It returns the merged rows which can be used to generate final SQLs.
// for generate batch sql for multi events, we first need to compare the rows with the same pk, to generate the final rows.
// because for the batch sqls, we will first execute delete sqls, then update sqls, and finally insert sqls.
// Here we mainly divide it into 2 cases:
//  1. if all the events are in unsafe mode, we need to split update into delete and insert. So we first split each update row into a delete and a insert one.
//     Then compare all delete and insert rows, to delete useless rows.
//     if the previous row is Insert A, and the next row is Delete A -- Romove the `Insert A` one.
//
// 2. if all the events are in safe mode:
// Consider we will split the event if PK is changed, so the Update will not change the PK
// for the rows comparation, there are six situations:
// 1. the previous row is Delete A, the next row is Insert A. --- we don't need to combine the rows.
// 2. the previous row is Delete A, the next row is Update xx where A . --- we don't need to combine the rows.
// 3. the previous row is Insert A, the next row is Delete A. --- remove the row of `Insert A`
// 4. the previous row is Insert A, the next row is Update xx where A --  remove the row of `Insert A`, change the row `Update A` to `Insert A`
// 5. the previous row is Update xx where A, the next row is Delete A. --- remove the row `Update xx where A`
// 6. the previous row is Update xx where A, the next row is Update xx where A. --- we need to remove the row, and change the second Update's preRows = first Update's preRows
//
// For these all changes to row, we will continue to compare from the beginnning to the end, until there is no change.
// Then we can generate the final sql of delete/update/insert.
//
// generateBatchSQL decides which batch algorithm (safe vs unsafe) should be used and
// returns the SQLs/args pairs accordingly.
// Considering the batch algorithm in safe mode is O(n^3), which n is the number of rows.
// So we need to limit the number of rows in one batch to avoid performance issues.
func (w *Writer) generateBatchSQL(events []*commonEvent.DMLEvent) ([]string, [][]interface{}, []common.RowType) {
	if len(events) == 0 {
		return []string{}, [][]interface{}{}, []common.RowType{}
	}

	inSafeMode := w.cfg.SafeMode || w.isInErrorCausedSafeMode || events[0].CommitTs <= events[0].ReplicatingTs

	if len(events) == 1 {
		// only one event, we don't need to do batch
		if inSafeMode {
			return w.generateSafeBatchSQLForSingleEvent(events[0])
		}
		return w.generateSQLForSingleEvent(events[0], false)
	}

	if inSafeMode {
		// Insert will translate to Replace
		return w.generateBatchSQLInSafeMode(events)
	}

	return w.generateBatchSQLInUnSafeMode(events)
}

func (w *Writer) buildRowChangesForUnSafeBatch(
	events []*commonEvent.DMLEvent,
	tableInfo *common.TableInfo,
) ([]*commonEvent.RowChange, []uint64, error) {
	// Step 1 extract all rows in these events to rowLists, and calcuate row key for each row(based on pk value)
	rowLists := make([]rowChangeWithKeys, 0)
	for _, event := range events {
		for {
			row, ok := event.GetNextRow()
			if !ok {
				event.Rewind()
				break
			}
			rowCopy := row
			rowChangeWithKeys := rowChangeWithKeys{
				rowChange: &rowCopy,
				commitTs:  event.CommitTs,
			}
			if !row.Row.IsEmpty() {
				_, keys := genKeyAndHash(&row.Row, tableInfo)
				rowChangeWithKeys.rowKeys = keys
			}
			if !row.PreRow.IsEmpty() {
				_, keys := genKeyAndHash(&row.PreRow, tableInfo)
				rowChangeWithKeys.preRowKeys = keys
			}
			rowLists = append(rowLists, rowChangeWithKeys)
		}
	}

	// Validate all updates before merging so a filtered duplicate cannot hide
	// an unexpected, unsplit primary-key change later in the batch.
	for _, row := range rowLists {
		if row.rowChange.RowType == common.RowTypeUpdate && !compareKeys(row.preRowKeys, row.rowKeys) {
			return nil, nil, cerror.ErrUnexpected.FastGenByArgs("update row key mismatch")
		}
	}

	// Step 2 combine the rows until there is no change
	// Consider we will split the event if PK is changed, so the Update will not change the PK
	// for the rows comparation, there are six situations:
	// 1. the previous row is Delete A, the next row is Insert A. --- we don't need to combine the rows.
	// 2. the previous row is Delete A, the next row is Update xx where A . --- we don't need to combine the rows.
	// 3. the previous row is Insert A, the next row is Delete A. --- remove the row of `Insert A`
	// 4. the previous row is Insert A, the next row is Update xx where A --  remove the row of `Insert A`, change the row `Update A` to `Insert A`
	// 5. the previous row is Update xx where A, the next row is Delete A. --- remove the row `Update xx where A`
	// 6. the previous row is Update xx where A, the next row is Update xx where A. --- we need to remove the row, and change the second Update's preRows = first Update's preRows
	for {
		// hasUpdate to determine whether we can break the combine logic
		hasUpdate := false
		// flagList used to store the exists or not for this row. True means exists.
		flagList := make([]bool, len(rowLists))
		for i := range flagList {
			flagList[i] = true
		}
		for i := 0; i < len(rowLists); i++ {
			if !flagList[i] {
				continue
			}
		innerLoop:
			for j := i + 1; j < len(rowLists); j++ {
				if !flagList[j] {
					continue
				}
				rowType := rowLists[i].rowChange.RowType
				nextRowType := rowLists[j].rowChange.RowType
				switch rowType {
				case common.RowTypeInsert:
					rowKey := rowLists[i].rowKeys
					if nextRowType == common.RowTypeInsert {
						if compareKeys(rowKey, rowLists[j].rowKeys) {
							return nil, nil, cerror.ErrUnexpected.FastGenByArgs("duplicate insert rows with same key")
						}
					} else if nextRowType == common.RowTypeDelete {
						if compareKeys(rowKey, rowLists[j].preRowKeys) {
							flagList[i] = false
							hasUpdate = true
							break innerLoop
						}
					} else if nextRowType == common.RowTypeUpdate {
						if compareKeys(rowKey, rowLists[j].preRowKeys) {
							flagList[i] = false
							preRowChange := rowLists[j].rowChange
							newRowChange := commonEvent.RowChange{
								Row:     preRowChange.Row,
								RowType: common.RowTypeInsert,
							}
							rowLists[j] = rowChangeWithKeys{
								rowChange: &newRowChange,
								rowKeys:   rowLists[j].rowKeys,
								commitTs:  rowLists[j].commitTs,
							}
							hasUpdate = true
							break innerLoop
						}
					}
				case common.RowTypeUpdate:
					rowKey := rowLists[i].rowKeys
					if nextRowType == common.RowTypeInsert {
						if compareKeys(rowKey, rowLists[j].rowKeys) {
							return nil, nil, cerror.ErrUnexpected.FastGenByArgs("duplicate rows for update and insert")
						}
					} else if nextRowType == common.RowTypeDelete {
						if compareKeys(rowKey, rowLists[j].preRowKeys) {
							flagList[j] = false
							preRowChange := rowLists[i].rowChange
							newRowChange := commonEvent.RowChange{
								PreRow:  preRowChange.PreRow,
								RowType: common.RowTypeDelete,
							}
							rowLists[i] = rowChangeWithKeys{
								rowChange:  &newRowChange,
								preRowKeys: rowKey,
								commitTs:   rowLists[j].commitTs, // use the delete's commitTs to make LWW correctly
							}
							hasUpdate = true
							break innerLoop
						}
					} else if nextRowType == common.RowTypeUpdate {
						if compareKeys(rowKey, rowLists[j].preRowKeys) {
							newRowChange := commonEvent.RowChange{
								PreRow:  rowLists[j].rowChange.PreRow,
								Row:     rowLists[j].rowChange.Row,
								RowType: common.RowTypeUpdate,
							}
							rowLists[j] = rowChangeWithKeys{
								rowChange:  &newRowChange,
								preRowKeys: rowKey,
								rowKeys:    rowKey,
								commitTs:   rowLists[j].commitTs,
							}
							flagList[i] = false
							hasUpdate = true
							break innerLoop
						}
					}
				}
			}
		}

		if !hasUpdate {
			// means no more changes for the rows, break and generate sqls.
			break
		}
		newRowLists := make([]rowChangeWithKeys, 0, len(rowLists))
		for i := 0; i < len(rowLists); i++ {
			if flagList[i] {
				newRowLists = append(newRowLists, rowLists[i])
			}
		}
		rowLists = newRowLists
	}

	finalRowLists := make([]*commonEvent.RowChange, 0, len(rowLists))
	finalCommitTs := make([]uint64, 0, len(rowLists))
	for i := 0; i < len(rowLists); i++ {
		finalRowLists = append(finalRowLists, rowLists[i].rowChange)
		finalCommitTs = append(finalCommitTs, rowLists[i].commitTs)
	}
	return finalRowLists, finalCommitTs, nil
}

// generateBatchSQLInUnSafeMode merges rows with the same keys and produces batch SQLs
// following the non-safe path (INSERT/UPDATE/DELETE without REPLACE semantics).
func (w *Writer) generateBatchSQLInUnSafeMode(events []*commonEvent.DMLEvent) ([]string, [][]interface{}, []common.RowType) {
	tableInfo := events[0].TableInfo
	finalRowLists, _, err := w.buildRowChangesForUnSafeBatch(events, tableInfo)
	if err != nil {
		sql, values, rowTypes := w.generateBatchSQLsPerEvent(events)
		log.Panic("invalid rows when generating batch SQL in unsafe mode",
			zap.String("keyspace", w.ChangefeedID.Keyspace()),
			zap.String("changefeedID", w.ChangefeedID.Name()),
			zap.Int64("tableID", tableInfo.TableName.TableID),
			zap.Int("writerID", w.id),
			zap.Any("normalSQL", sql),
			zap.String("normalValues", util.RedactAny(values)),
			zap.Any("normalRowTypes", rowTypes),
			zap.Error(err),
			zap.Any("events", events))
	}
	rowVals := make([]commonEvent.RowChange, 0, len(finalRowLists))
	for _, r := range finalRowLists {
		if r != nil {
			rowVals = append(rowVals, *r)
		}
	}
	return w.batchSingleTxnRowChanges(rowVals, tableInfo, false)
}

const (
	maxRetainedSafeModeEntries  = 4096
	maxRetainedSafeModeKeyArena = 256 << 10
	maxTableInsertMetaCacheSize = 512
)

type safeModeEntry struct {
	keyOff int
	keyLen int
	last   commonEvent.RowChange
}

type tableInsertMeta struct {
	insertPrefix  string
	replacePrefix string
	holder        string
	colOffsets    []int
}

// generateBatchSQLInSafeMode rewrites rows into delete/insert pairs to ensure REPLACE semantics.
func (w *Writer) generateBatchSQLInSafeMode(events []*commonEvent.DMLEvent) ([]string, [][]any, []common.RowType) {
	tableInfo := events[0].TableInfo

	if w.safeModeIndex == nil {
		w.safeModeIndex = make(map[uint64]int)
	}
	entries := w.safeModeEntries[:0]
	arena := w.safeModeKeyArena[:0]
	defer func() {
		oversized := len(entries) > maxRetainedSafeModeEntries
		clear(entries)
		if oversized {
			w.safeModeIndex = nil
		} else {
			clear(w.safeModeIndex)
		}
		if cap(entries) <= maxRetainedSafeModeEntries {
			w.safeModeEntries = entries[:0]
		} else {
			w.safeModeEntries = nil
		}
		if cap(arena) <= maxRetainedSafeModeKeyArena {
			w.safeModeKeyArena = arena[:0]
		} else {
			w.safeModeKeyArena = nil
		}
	}()

	var keyScratch [128]byte
	addRowToMap := func(rowVal commonEvent.RowChange, rowData *chunk.Row, event *commonEvent.DMLEvent) ([]string, [][]any, []common.RowType, bool) {
		keyValue, keyOK := appendKeyList(keyScratch[:0], rowData, tableInfo)
		if !keyOK || len(keyValue) == 0 {
			log.Panic("the table has no primary key or not-null unique key", zap.Any("tableInfo", tableInfo))
		}
		hashValue := fnv32aBytes(keyValue)
		if idx, exists := w.safeModeIndex[hashValue]; !exists {
			off := len(arena)
			arena = append(arena, keyValue...)
			w.safeModeIndex[hashValue] = len(entries)
			entries = append(entries, safeModeEntry{
				keyOff: off,
				keyLen: len(keyValue),
				last:   rowVal,
			})
		} else {
			entry := &entries[idx]
			entryKey := arena[entry.keyOff : entry.keyOff+entry.keyLen]
			if !compareKeys(entryKey, keyValue) {
				log.Warn("the key hash is equal, but the keys is not the same; so we don't use batch generate sql, but use the normal generated sql instead",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.Int("writerID", w.id),
					zap.Int64("tableID", tableInfo.TableName.TableID))
				event.Rewind() // reset event
				// fallback to per-event batch sql
				sql, args, rowTypes := w.generateBatchSQLsPerEvent(events)
				return sql, args, rowTypes, false
			}
			// should only happen the rows like 'insert / delete / insert / delete ...' or 'delete / insert /delete ...' ,
			// should not happen 'insert / insert' or 'delete / delete'
			// so only the last one can be the final row changes
			if entry.last.RowType == rowVal.RowType {
				sql, values, rowTypes := w.generateBatchSQLsPerEvent(events)
				log.Panic("invalid row changes",
					zap.String("keyspace", w.ChangefeedID.Keyspace()),
					zap.String("changefeedID", w.ChangefeedID.Name()),
					zap.Int64("tableID", tableInfo.TableName.TableID),
					zap.Int("writerID", w.id),
					zap.String("schemaName", tableInfo.GetSchemaName()),
					zap.Any("PKIndex", tableInfo.GetPKIndex()),
					zap.String("tableName", tableInfo.GetTableName()),
					zap.Any("normalSQL", sql),
					zap.String("normalValues", util.RedactAny(values)),
					zap.Any("normalRowTypes", rowTypes),
					zap.Any("prevType", entry.last.RowType),
					zap.Any("currentType", rowVal.RowType))
			}
			entry.last = rowVal
		}
		return nil, nil, nil, true
	}

	for _, event := range events {
		for {
			row, ok := event.GetNextRow()
			if !ok {
				event.Rewind()
				break
			}
			switch row.RowType {
			case common.RowTypeUpdate:
				deleteRow := commonEvent.RowChange{RowType: common.RowTypeDelete, PreRow: row.PreRow}
				if sql, args, rowTypes, ok := addRowToMap(deleteRow, &row.PreRow, event); !ok {
					return sql, args, rowTypes
				}
				insertRow := commonEvent.RowChange{RowType: common.RowTypeInsert, Row: row.Row}
				if sql, args, rowTypes, ok := addRowToMap(insertRow, &row.Row, event); !ok {
					return sql, args, rowTypes
				}
			case common.RowTypeDelete:
				if sql, args, rowTypes, ok := addRowToMap(row, &row.PreRow, event); !ok {
					return sql, args, rowTypes
				}
			case common.RowTypeInsert:
				if sql, args, rowTypes, ok := addRowToMap(row, &row.Row, event); !ok {
					return sql, args, rowTypes
				}
			}
		}
	}

	insertRows := w.insertRowBuf[:0]
	defer func() {
		w.releaseInsertRowBuf(insertRows)
	}()

	var (
		sqls        []string
		values      [][]any
		rowTypes    []common.RowType
		deleteChunk []*sqlmodel.RowChange
	)
	for i := range entries {
		row := &entries[i].last
		switch row.RowType {
		case common.RowTypeInsert:
			insertRows = append(insertRows, *row)
		case common.RowTypeDelete:
			deleteChunk = append(deleteChunk, newDeleteSQLRow(&row.PreRow, tableInfo))
			if len(deleteChunk) >= w.cfg.MaxTxnRow {
				sql, value := sqlmodel.GenDeleteSQL(w.cfg.whereClause, deleteChunk...)
				sqls = append(sqls, sql)
				values = append(values, value)
				rowTypes = append(rowTypes, common.RowTypeDelete)
				clear(deleteChunk)
				deleteChunk = deleteChunk[:0]
			}
		}
	}
	if len(deleteChunk) > 0 {
		sql, value := sqlmodel.GenDeleteSQL(w.cfg.whereClause, deleteChunk...)
		sqls = append(sqls, sql)
		values = append(values, value)
		rowTypes = append(rowTypes, common.RowTypeDelete)
	}
	return w.emitInsertRows(insertRows, tableInfo, true, sqls, values, rowTypes)
}

func (w *Writer) releaseInsertRowBuf(buf []commonEvent.RowChange) {
	clear(buf)
	if cap(buf) <= maxRetainedSafeModeEntries {
		w.insertRowBuf = buf[:0]
	} else {
		w.insertRowBuf = nil
	}
}

func newDeleteSQLRow(preRow *chunk.Row, tableInfo *common.TableInfo) *sqlmodel.RowChange {
	return sqlmodel.NewRowChange(
		&tableInfo.TableName,
		nil,
		getArgsWithGeneratedColumn(preRow, tableInfo),
		nil,
		tableInfo,
		nil, nil)
}

func (w *Writer) emitInsertRows(
	insertRows []commonEvent.RowChange,
	tableInfo *common.TableInfo,
	inSafeMode bool,
	sqls []string,
	values [][]any,
	rowTypes []common.RowType,
) ([]string, [][]any, []common.RowType) {
	if len(insertRows) == 0 {
		return sqls, values, rowTypes
	}
	step := max(w.cfg.MaxTxnRow, 1)
	for start := 0; start < len(insertRows); start += step {
		end := min(start+step, len(insertRows))
		sql, value := w.genInsertSQLFromRows(insertRows[start:end], tableInfo, inSafeMode)
		sqls = append(sqls, sql)
		values = append(values, value)
		rowTypes = append(rowTypes, common.RowTypeInsert)
	}
	return sqls, values, rowTypes
}

func valuesHolder(n int) string {
	if n <= 0 {
		return "()"
	}
	return "(" + strings.Repeat("?,", n-1) + "?)"
}

func (w *Writer) getTableInsertMeta(tableInfo *common.TableInfo) *tableInsertMeta {
	if tableInfo == w.lastInsertTable && w.lastInsertMeta != nil {
		return w.lastInsertMeta
	}
	if meta := w.tableInsertMetaCache[tableInfo]; meta != nil {
		w.lastInsertTable = tableInfo
		w.lastInsertMeta = meta
		return meta
	}

	cols := tableInfo.GetColumns()
	colOffsets := make([]int, 0, len(cols))
	var colList strings.Builder
	colList.Grow(len(cols)*16 + len(" () VALUES "))
	colList.WriteString(" (")
	for i, col := range cols {
		if col == nil || col.IsGenerated() {
			continue
		}
		if len(colOffsets) > 0 {
			colList.WriteByte(',')
		}
		colOffsets = append(colOffsets, i)
		colList.WriteString(common.QuoteName(col.Name.O))
	}
	colList.WriteString(") VALUES ")

	quotedTable := tableInfo.TableName.QuoteTargetString()
	colListStr := colList.String()
	meta := &tableInsertMeta{
		insertPrefix:  "INSERT INTO " + quotedTable + colListStr,
		replacePrefix: "REPLACE INTO " + quotedTable + colListStr,
		holder:        valuesHolder(len(colOffsets)),
		colOffsets:    colOffsets,
	}

	if w.tableInsertMetaCache == nil {
		w.tableInsertMetaCache = make(map[*common.TableInfo]*tableInsertMeta)
	} else if len(w.tableInsertMetaCache) >= maxTableInsertMetaCacheSize {
		clear(w.tableInsertMetaCache)
		w.lastInsertTable = nil
		w.lastInsertMeta = nil
	}
	w.tableInsertMetaCache[tableInfo] = meta
	w.lastInsertTable = tableInfo
	w.lastInsertMeta = meta
	return meta
}

// genInsertSQLFromRows builds the same INSERT/REPLACE SQL and args as sqlmodel.GenInsertSQL without per-row sqlmodel.RowChange allocations.
func (w *Writer) genInsertSQLFromRows(rows []commonEvent.RowChange, tableInfo *common.TableInfo, inSafeMode bool) (string, []any) {
	meta := w.getTableInsertMeta(tableInfo)
	prefix := meta.insertPrefix
	if inSafeMode {
		prefix = meta.replacePrefix
	}

	var buf strings.Builder
	bufLen := len(prefix) + len(rows)*len(meta.holder)
	if len(rows) > 1 {
		bufLen += len(rows) - 1
	}
	buf.Grow(bufLen)
	buf.WriteString(prefix)
	for i := range rows {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(meta.holder)
	}

	cols := tableInfo.GetColumns()
	args := make([]any, 0, len(rows)*len(meta.colOffsets))
	for i := range rows {
		for _, off := range meta.colOffsets {
			args = append(args, common.ExtractColVal(&rows[i].Row, cols[off], off))
		}
	}
	return buf.String(), args
}

func (w *Writer) batchSingleTxnRowChanges(
	rows []commonEvent.RowChange,
	tableInfo *common.TableInfo,
	inSafeMode bool,
) (sqls []string, values [][]any, rowTypes []common.RowType) {
	insertRows := w.insertRowBuf[:0]
	defer func() {
		w.releaseInsertRowBuf(insertRows)
	}()

	var (
		deleteChunks [][]*sqlmodel.RowChange
		deleteChunk  []*sqlmodel.RowChange
		updateChunks [][]*sqlmodel.RowChange
		updateChunk  []*sqlmodel.RowChange
	)

	for i := range rows {
		row := &rows[i]
		switch row.RowType {
		case common.RowTypeInsert:
			insertRows = append(insertRows, *row)
		case common.RowTypeUpdate:
			args := getArgsWithGeneratedColumn(&row.Row, tableInfo)
			preArgs := getArgsWithGeneratedColumn(&row.PreRow, tableInfo)
			newUpdateRow := sqlmodel.NewRowChange(
				&tableInfo.TableName,
				nil,
				preArgs,
				args,
				tableInfo,
				nil, nil)
			var approximateSize int64
			for j := range row.Row.Len() {
				approximateSize += int64(len(row.PreRow.GetRaw(j)) + len(row.Row.GetRaw(j)))
			}
			newUpdateRow.SetApproximateDataSize(approximateSize)
			updateChunk = append(updateChunk, newUpdateRow)
			if len(updateChunk) >= w.cfg.MaxMultiUpdateRowCount {
				updateChunks = append(updateChunks, updateChunk)
				updateChunk = nil
			}
		case common.RowTypeDelete:
			deleteChunk = append(deleteChunk, newDeleteSQLRow(&row.PreRow, tableInfo))
			if len(deleteChunk) >= w.cfg.MaxTxnRow {
				deleteChunks = append(deleteChunks, deleteChunk)
				deleteChunk = nil
			}
		}
	}
	if len(updateChunk) > 0 {
		updateChunks = append(updateChunks, updateChunk)
	}
	if len(deleteChunk) > 0 {
		deleteChunks = append(deleteChunks, deleteChunk)
	}

	// Emit deletes, updates, then inserts in the exact same order as legacy batchSingleTxnDmls.
	for _, chunkRows := range deleteChunks {
		sql, value := sqlmodel.GenDeleteSQL(w.cfg.whereClause, chunkRows...)
		sqls = append(sqls, sql)
		values = append(values, value)
		rowTypes = append(rowTypes, common.RowTypeDelete)
	}

	if len(updateChunks) > 0 {
		if w.cfg.IsTiDB {
			for _, chunkRows := range updateChunks {
				s, v, rowType := w.genUpdateSQL(chunkRows...)
				sqls = append(sqls, s...)
				values = append(values, v...)
				rowTypes = append(rowTypes, rowType...)
			}
			// The behavior of update statement differs between TiDB and MySQL.
			// So we don't use batch update statement when downstream is MySQL.
			// Ref:https://docs.pingcap.com/tidb/stable/sql-statement-update#mysql-compatibility
		} else {
			for _, chunkRows := range updateChunks {
				for _, row := range chunkRows {
					sql, value := row.GenSQL(sqlmodel.DMLUpdate)
					sqls = append(sqls, sql)
					values = append(values, value)
					rowTypes = append(rowTypes, common.RowTypeUpdate)
				}
			}
		}
	}

	return w.emitInsertRows(insertRows, tableInfo, inSafeMode, sqls, values, rowTypes)
}

// genUpdateSQL creates batched UPDATE statements when the payload size permits.
func (w *Writer) genUpdateSQL(rows ...*sqlmodel.RowChange) ([]string, [][]interface{}, []common.RowType) {
	size := 0
	for _, r := range rows {
		size += int(r.GetApproximateDataSize())
	}
	if size < w.cfg.MaxMultiUpdateRowSize*len(rows) {
		// use multi update in one SQL
		sql, value := sqlmodel.GenUpdateSQL(w.cfg.whereClause, rows...)
		return []string{sql}, [][]interface{}{value}, []common.RowType{common.RowTypeUpdate}
	}
	// each row has one independent update SQL.
	sqls := make([]string, 0, len(rows))
	values := make([][]interface{}, 0, len(rows))
	rowTypes := make([]common.RowType, 0, len(rows))
	for _, row := range rows {
		sql, value := row.GenSQL(sqlmodel.DMLUpdate)
		sqls = append(sqls, sql)
		values = append(values, value)
		rowTypes = append(rowTypes, common.RowTypeUpdate)
	}
	return sqls, values, rowTypes
}
