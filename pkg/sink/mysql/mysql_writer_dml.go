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
	"sort"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
)

func groupEventsByTable(events []*commonEvent.DMLEvent) map[int64][][]*commonEvent.DMLEvent {
	// group the events by table ID and updateTs
	eventsGroup := make(map[int64]map[uint64][]*commonEvent.DMLEvent) // tableID --> updateTs --> events
	for _, event := range events {
		tableID := event.GetTableID()
		updateTs := event.TableInfo.GetUpdateTS()

		if _, ok := eventsGroup[tableID]; !ok {
			eventsGroup[tableID] = make(map[uint64][]*commonEvent.DMLEvent)
		}
		eventsGroup[tableID][updateTs] = append(eventsGroup[tableID][updateTs], event)
	}

	// sorted by updateTs for each tableID
	eventsGroupSortedByUpdateTs := make(map[int64][][]*commonEvent.DMLEvent)

	for tableID, updateTsMap := range eventsGroup {
		// Collect all updateTs keys and sort them
		var updateTsKeys []uint64
		for updateTs := range updateTsMap {
			updateTsKeys = append(updateTsKeys, updateTs)
		}

		sort.Slice(updateTsKeys, func(i, j int) bool {
			return updateTsKeys[i] < updateTsKeys[j]
		})

		// Create sorted events array for this tableID
		var sortedEvents [][]*commonEvent.DMLEvent
		for _, updateTs := range updateTsKeys {
			sortedEvents = append(sortedEvents, updateTsMap[updateTs])
		}
		eventsGroupSortedByUpdateTs[tableID] = sortedEvents
	}
	return eventsGroupSortedByUpdateTs
}

// for multiple events, we try to batch the events of the same table into limited update / insert / delete query,
// to enhance the performance of the sink.
// While we only support to batch the events with pks, and all the events inSafeMode or all not in inSafeMode.
// the process is as follows:
//  1. we group the events by tableID, and hold the order for the events of the same table
//  2. For each group,
//     if the table does't have a handle key or have virtual column, we just generate the sqls for each event row.
//     Otherwise,
//     if there is only one rows of the whole group, we generate the sqls for the row.
//     Otherwise, we batch all the event rows for the same dispatcherID to limited delete / update/ insert query(in order)
func (w *Writer) prepareDMLs(events []*commonEvent.DMLEvent) (*preparedDMLs, error) {
	dmls := dmlsPool.Get().(*preparedDMLs)
	dmls.reset()

	// calculate metrics
	for _, event := range events {
		dmls.rowCount += int(event.Len())
		if len(dmls.tsPairs) == 0 || dmls.tsPairs[len(dmls.tsPairs)-1].startTs != event.StartTs {
			dmls.tsPairs = append(dmls.tsPairs, tsPair{startTs: event.StartTs, commitTs: event.CommitTs})
		}
		dmls.approximateSize += event.GetSize()
	}

	// Step 1 & 2: group the events by table ID and updateTs, then prepare DMLs.
	var (
		queryList    []string
		argsList     [][]interface{}
		rowTypesList []common.RowType
	)
	appendGroup := func(eventsInGroup []*commonEvent.DMLEvent) {
		tableInfo := eventsInGroup[0].TableInfo
		if w.cfg.EnableActiveActive {
			queryList, argsList, rowTypesList = w.genActiveActiveSQL(tableInfo, eventsInGroup)
		} else if w.cfg.hasDeleteFilter(tableInfo.GetSchemaName(), tableInfo.GetTableName()) {
			queryList, argsList, rowTypesList = w.generateSQLsWithDeleteFilter(eventsInGroup)
		} else if !w.shouldGenBatchSQL(tableInfo, eventsInGroup) {
			queryList, argsList, rowTypesList = w.generateNormalSQLs(eventsInGroup)
		} else {
			queryList, argsList, rowTypesList = w.generateBatchSQL(eventsInGroup)
		}
		dmls.sqls = append(dmls.sqls, queryList...)
		dmls.values = append(dmls.values, argsList...)
		dmls.rowTypes = append(dmls.rowTypes, rowTypesList...)
	}

	if len(events) > 0 {
		sameGroup := true
		firstTableID := events[0].GetTableID()
		firstUpdateTS := events[0].TableInfo.GetUpdateTS()
		for i := 1; i < len(events); i++ {
			if events[i].GetTableID() != firstTableID || events[i].TableInfo.GetUpdateTS() != firstUpdateTS {
				sameGroup = false
				break
			}
		}
		if sameGroup {
			appendGroup(events)
			return dmls, nil
		}
	}

	eventsGroupSortedByUpdateTs := groupEventsByTable(events)
	for _, sortedEventGroups := range eventsGroupSortedByUpdateTs {
		for _, eventsInGroup := range sortedEventGroups {
			appendGroup(eventsInGroup)
		}
	}
	return dmls, nil
}

// generateSQLsWithDeleteFilter preserves event order as the legacy MySQL sink
// does. Deletes removed by filtering must not cause rows from different events
// to be merged. Batching within each event still follows the configured limits.
func (w *Writer) generateSQLsWithDeleteFilter(events []*commonEvent.DMLEvent) ([]string, [][]any, []common.RowType) {
	if len(events) == 0 {
		return nil, nil, nil
	}
	// The caller groups events by table and schema version, so table eligibility
	// is shared. A single event cannot contain mixed recovery safe-mode states.
	canBatch := w.canBatchTable(events[0].TableInfo)
	queries := make([]string, 0, len(events))
	args := make([][]any, 0, len(events))
	rowTypes := make([]common.RowType, 0, len(events))
	for _, event := range events {
		if event.Len() == 0 {
			continue
		}
		var (
			sqls  []string
			vals  [][]any
			types []common.RowType
		)
		inSafeMode := w.cfg.SafeMode || w.isInErrorCausedSafeMode || event.CommitTs <= event.ReplicatingTs
		if canBatch && event.Len() > 1 {
			if inSafeMode {
				sqls, vals, types = w.generateSafeBatchSQLForSingleEvent(event)
			} else {
				sqls, vals, types = w.generateSQLForSingleEvent(event, false)
			}
		} else {
			sqls, vals, types = w.generateNormalSQL(event)
		}
		queries = append(queries, sqls...)
		args = append(args, vals...)
		rowTypes = append(rowTypes, types...)
	}
	return queries, args, rowTypes
}

func (w *Writer) genActiveActiveSQL(tableInfo *common.TableInfo, eventsInGroup []*commonEvent.DMLEvent) ([]string, [][]interface{}, []common.RowType) {
	if !w.shouldGenBatchSQL(tableInfo, eventsInGroup) {
		return w.generateActiveActiveNormalSQLs(eventsInGroup)
	}
	return w.generateActiveActiveBatchSQL(eventsInGroup)
}

// shouldGenBatchSQL determines whether batch SQL generation should be used based on table properties and events.
// Batch SQL generation is used when:
// 1. BatchDMLEnable = true, and rows > 1
// 2. The table has a pk or not null unique key
// 3. The handle key contains no virtual generated columns
// 4. There's more than one row in the group
// 5. All events have the same safe mode status
func (w *Writer) shouldGenBatchSQL(tableInfo *common.TableInfo, events []*commonEvent.DMLEvent) bool {
	if !w.canBatchTable(tableInfo) {
		return false
	}
	if len(events) == 1 && events[0].Len() == 1 {
		return false
	}

	return allRowInSameSafeMode(w.cfg.SafeMode, events)
}

// canBatchTable checks the configuration and table properties shared by all
// events with the same table ID and schema version.
func (w *Writer) canBatchTable(tableInfo *common.TableInfo) bool {
	if !w.cfg.BatchDMLEnable {
		return false
	}

	if !tableInfo.HasPKOrNotNullUK {
		return false
	}
	// if the table has pk or uk, but the handle key contains virtual generated columns,
	// we can't batch the events by pk or uk,
	// because the value of the virtual generated column is calculated by other column,
	// and we can't guarantee the value of the virtual generated column is the same for the same pk or uk.
	colIDs := tableInfo.GetOrderedHandleKeyColumnIDs()
	for _, colID := range colIDs {
		info, exist := tableInfo.GetColumnInfo(colID)
		if !exist {
			continue
		}
		if info.IsVirtualGenerated() {
			return false
		}
	}
	return true
}

// allRowInSameSafeMode determines whether all DMLEvents in a batch have the same safe mode status.
// Safe mode is either globally enabled via the safemode parameter, or determined per event
// by comparing CommitTs and ReplicatingTs.
//
// Parameters:
//   - safemode: If true, global safe mode is enabled and the function returns true immediately
//   - events: A slice of DMLEvents to check for consistent safe mode status
//
// Returns:
//
//	true if either:
//	- global safe mode is enabled (safemode=true), or
//	- all events have the same safe mode status (all events' CommitTs > ReplicatingTs, or all ≤)
//	false if events have inconsistent safe mode status
func allRowInSameSafeMode(safemode bool, events []*commonEvent.DMLEvent) bool {
	if safemode {
		return true
	}

	if len(events) == 0 {
		return false
	}

	firstSafeMode := events[0].CommitTs > events[0].ReplicatingTs
	for _, event := range events {
		currentSafeMode := event.CommitTs > event.ReplicatingTs
		if currentSafeMode != firstSafeMode {
			return false
		}
	}

	return true
}
