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

package schemastore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	cerror "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/sqlname"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"go.uber.org/zap"
)

const (
	WithoutTiDBOnly = false
	WithTiDBOnly    = true
	// InvalidTableID used in rename tables ddl to avoid duplicate table id
	InvalidTableID = -1
)

type buildPersistedDDLEventFuncArgs struct {
	job          *model.Job
	databaseMap  map[int64]*BasicDatabaseInfo
	tableMap     map[int64]*BasicTableInfo
	partitionMap map[int64]BasicPartitionInfo
}

type updateDDLHistoryFuncArgs struct {
	ddlEvent               *PersistedDDLEvent
	databaseMap            map[int64]*BasicDatabaseInfo
	tableMap               map[int64]*BasicTableInfo
	partitionMap           map[int64]BasicPartitionInfo
	tablesDDLHistory       map[int64][]uint64
	tableTriggerDDLHistory []uint64
}

func (args *updateDDLHistoryFuncArgs) appendTableTriggerDDLHistory(ts uint64) {
	args.tableTriggerDDLHistory = append(args.tableTriggerDDLHistory, ts)
}

func (args *updateDDLHistoryFuncArgs) appendTablesDDLHistory(ts uint64, tableIDs ...int64) {
	for _, tableID := range tableIDs {
		args.tablesDDLHistory[tableID] = append(args.tablesDDLHistory[tableID], ts)
	}
}

type updateSchemaMetadataFuncArgs struct {
	event        *PersistedDDLEvent
	databaseMap  map[int64]*BasicDatabaseInfo
	tableMap     map[int64]*BasicTableInfo
	partitionMap map[int64]BasicPartitionInfo
}

type iterateEventTablesFuncArgs struct {
	event        *PersistedDDLEvent
	databaseMap  map[int64]*BasicDatabaseInfo
	partitionMap map[int64]BasicPartitionInfo
	apply        func(tableIDs ...int64)
}

func (args *updateSchemaMetadataFuncArgs) addTableToDB(tableID int64, schemaID int64) {
	databaseInfo, ok := args.databaseMap[schemaID]
	if !ok {
		log.Panic("database not found.", zap.Int64("schemaID", schemaID), zap.Int64("tableID", tableID))
	}
	databaseInfo.Tables[tableID] = true
}

func (args *updateSchemaMetadataFuncArgs) removeTableFromDB(tableID int64, schemaID int64) {
	databaseInfo, ok := args.databaseMap[schemaID]
	if !ok {
		log.Panic("database not found.", zap.Int64("schemaID", schemaID), zap.Int64("tableID", tableID))
	}
	delete(databaseInfo.Tables, tableID)
}

type updateFullTableInfoFuncArgs struct {
	event       *PersistedDDLEvent
	databaseMap map[int64]*BasicDatabaseInfo
	// logical table id -> table info
	tableInfoMap map[int64]*model.TableInfo
}

type persistStorageDDLHandler struct {
	// prepareJobFunc prepares job arguments before building the persisted DDL event.
	prepareJobFunc func(storage *persistentStorage, job *model.Job) error
	// buildPersistedDDLEventFunc build a PersistedDDLEvent which will be write to disk from a ddl job
	buildPersistedDDLEventFunc func(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error)
	// enrichPersistedDDLEventFunc supplies the lookup to avoid an initialization cycle between
	// allDDLHandlers and getTableInfoAtTs, which also uses allDDLHandlers.
	enrichPersistedDDLEventFunc func(getTableInfo func(int64, uint64) (*common.TableInfo, error), event *PersistedDDLEvent) error
	// updateDDLHistoryFunc add the finished ts of ddl event to the history of table trigger and related tables
	updateDDLHistoryFunc func(args updateDDLHistoryFuncArgs) []uint64
	// updateFullTableInfoFunc update the full table info map according to the ddl event
	// Note: it must be called before updateSchemaMetadataFunc,
	// because it depends on some info which may be updated by updateSchemaMetadataFunc
	// TODO: add unit test
	updateFullTableInfoFunc func(args updateFullTableInfoFuncArgs)
	// updateSchemaMetadataFunc update database info, table info and partition info according to the ddl event
	updateSchemaMetadataFunc func(args updateSchemaMetadataFuncArgs)
	// iterateEventTablesFunc iterates through all physical table IDs affected by the DDL event
	// and calls the provided `apply` function with those IDs. For partition tables, it includes
	// all partition IDs.
	iterateEventTablesFunc func(args iterateEventTablesFuncArgs)
	// extractTableInfoFunc extract (table info, deleted) for the specified `tableID` from ddl event
	extractTableInfoFunc func(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool)
	// buildDDLEvent build a DDLEvent from a PersistedDDLEvent
	// NOTE: tableID identifies the dispatcher for exchange partition, rename tables,
	// and eligibility-changing DDLs. Table trigger callers use common.DDLSpanTableID.
	// The rename table and eligibility build functions consume it directly; exchange
	// partition uses it to attach the dispatcher's table state in buildTableDDLEvent.
	buildDDLEventFunc func(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error)
}

var allDDLHandlers = map[model.ActionType]*persistStorageDDLHandler{
	model.ActionCreateSchema: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForSchemaDDL,
		updateDDLHistoryFunc:       updateDDLHistoryForTableTriggerOnlyDDL,
		updateFullTableInfoFunc:    updateFullTableInfoIgnore,
		updateSchemaMetadataFunc:   updateSchemaMetadataForCreateSchema,
		iterateEventTablesFunc:     iterateEventTablesIgnore,
		extractTableInfoFunc:       extractTableInfoFuncIgnore,
		buildDDLEventFunc:          buildDDLEventForCreateSchema,
	},
	model.ActionDropSchema: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForSchemaDDL,
		updateDDLHistoryFunc:       updateDDLHistoryForSchemaDDL,
		updateFullTableInfoFunc:    updateFullTableInfoForDropSchema,
		updateSchemaMetadataFunc:   updateSchemaMetadataForDropSchema,
		iterateEventTablesFunc:     iterateEventTablesForDropSchema,
		extractTableInfoFunc:       extractTableInfoFuncForDropSchema,
		buildDDLEventFunc:          buildDDLEventForDropSchema,
	},
	model.ActionCreateTable: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForCreateTable,
		updateDDLHistoryFunc:       updateDDLHistoryForAddDropTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForNewTableDDL,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNewTableDDL,
	},
	model.ActionCreateMaterializedView: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForCreateMaterializedView,
		updateDDLHistoryFunc:       updateDDLHistoryForAddDropTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForNewTableDDL,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForCreateMaterializedView,
	},
	model.ActionCreateMaterializedViewShadow: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForCreateTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForNewTableDDL,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventIgnore,
	},
	model.ActionCreateMaterializedViewLog: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForCreateMaterializedViewLog,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForNewTableDDL,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventIgnore,
	},
	model.ActionDropTable: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForDropTable,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForDropMaterializedView,
		updateDDLHistoryFunc:        updateDDLHistoryForDropTable,
		updateFullTableInfoFunc:     updateFullTableInfoForDropTable,
		updateSchemaMetadataFunc:    updateSchemaMetadataForDropTable,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForDropTable,
		buildDDLEventFunc:           buildDDLEventForDropTable,
	},
	model.ActionDropMaterializedView: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForDropTable,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForDropMaterializedView,
		updateDDLHistoryFunc:        updateDDLHistoryForDropTable,
		updateFullTableInfoFunc:     updateFullTableInfoForDropTable,
		updateSchemaMetadataFunc:    updateSchemaMetadataForDropTable,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForDropTable,
		buildDDLEventFunc:           buildDDLEventForDropMaterializedView,
	},
	model.ActionDropMaterializedViewLog: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForDropTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForDropTable,
		updateSchemaMetadataFunc:   updateSchemaMetadataForDropTable,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForDropTable,
		buildDDLEventFunc:          buildDDLEventIgnore,
	},
	model.ActionDropMaterializedViewShadow: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForDropTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForDropTable,
		updateSchemaMetadataFunc:   updateSchemaMetadataForDropTable,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForDropTable,
		buildDDLEventFunc:          buildDDLEventIgnore,
	},
	model.ActionAddColumn: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionDropColumn: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForNormalDDLOnSingleTable,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForReplicationKey,
		updateDDLHistoryFunc:        updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:     updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:    updateSchemaMetadataIgnore,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:           buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionAddIndex: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForAddIndex,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForReplicationKey,
		updateDDLHistoryFunc:        updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:     updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:    updateSchemaMetadataIgnore,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:           buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionDropIndex: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForNormalDDLOnSingleTable,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForReplicationKey,
		updateDDLHistoryFunc:        updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:     updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:    updateSchemaMetadataIgnore,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:           buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionAddForeignKey: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionDropForeignKey: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionTruncateTable: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForTruncateTable,
		updateDDLHistoryFunc:       updateDDLHistoryForTruncateTable,
		updateFullTableInfoFunc:    updateFullTableInfoForTruncateTable,
		updateSchemaMetadataFunc:   updateSchemaMetadataForTruncateTable,
		iterateEventTablesFunc:     iterateEventTablesForTruncateTable,
		extractTableInfoFunc:       extractTableInfoFuncForTruncateTable,
		buildDDLEventFunc:          buildDDLEventForTruncateTable,
	},
	model.ActionModifyColumn: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForNormalDDLOnSingleTable,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForReplicationKey,
		updateDDLHistoryFunc:        updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:     updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:    updateSchemaMetadataIgnore,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:           buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionRebaseAutoID: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionRenameTable: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForRenameTable,
		updateDDLHistoryFunc:       updateDDLHistoryForAddDropTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForRenameTable,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForRenameTable,
	},
	model.ActionSetDefaultValue: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionShardRowID: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionModifyTableComment: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionRenameIndex: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionAddTablePartition: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalPartitionDDL,
		updateDDLHistoryFunc:       updateDDLHistoryForAddPartition,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForAddPartition,
		iterateEventTablesFunc:     iterateEventTablesForAddPartition,
		extractTableInfoFunc:       extractTableInfoFuncForAddPartition,
		buildDDLEventFunc:          buildDDLEventForAddPartition,
	},
	model.ActionDropTablePartition: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalPartitionDDL,
		updateDDLHistoryFunc:       updateDDLHistoryForDropPartition,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForDropPartition,
		iterateEventTablesFunc:     iterateEventTablesForDropPartition,
		extractTableInfoFunc:       extractTableInfoFuncForDropPartition,
		buildDDLEventFunc:          buildDDLEventForDropPartition,
	},
	model.ActionCreateView: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForCreateView,
		updateDDLHistoryFunc:       updateDDLHistoryForCreateView,
		updateFullTableInfoFunc:    updateFullTableInfoForCreateView,
		updateSchemaMetadataFunc:   updateSchemaMetadataForCreateView,
		iterateEventTablesFunc:     iterateEventTablesIgnore,
		extractTableInfoFunc:       extractTableInfoFuncIgnore,
		buildDDLEventFunc:          buildDDLEventForCreateView,
	},
	model.ActionModifyTableCharsetAndCollate: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionMViewRefreshOutOfPlaceCutover: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForMViewRefreshOutOfPlaceCutover,
		updateDDLHistoryFunc:       updateDDLHistoryForMViewRefreshOutOfPlaceCutover,
		updateFullTableInfoFunc:    updateFullTableInfoForMViewRefreshOutOfPlaceCutover,
		updateSchemaMetadataFunc:   updateSchemaMetadataForMViewRefreshOutOfPlaceCutover,
		iterateEventTablesFunc:     iterateEventTablesForMViewRefreshOutOfPlaceCutover,
		extractTableInfoFunc:       extractTableInfoFuncForMViewRefreshOutOfPlaceCutover,
		buildDDLEventFunc:          buildDDLEventForMViewRefreshOutOfPlaceCutover,
	},
	model.ActionTruncateTablePartition: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalPartitionDDL,
		updateDDLHistoryFunc:       updateDDLHistoryForTruncatePartition,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForTruncateTablePartition,
		iterateEventTablesFunc:     iterateEventTablesForTruncatePartition,
		extractTableInfoFunc:       extractTableInfoFuncForTruncateAndReorganizePartition,
		buildDDLEventFunc:          buildDDLEventForTruncateAndReorganizePartition,
	},
	model.ActionDropView: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForDropView,
		updateDDLHistoryFunc:       updateDDLHistoryForTableTriggerOnlyDDL,
		updateFullTableInfoFunc:    updateFullTableInfoForDropTable,
		updateSchemaMetadataFunc:   updateSchemaMetadataForDropTable,
		iterateEventTablesFunc:     iterateEventTablesIgnore,
		extractTableInfoFunc:       extractTableInfoFuncIgnore,
		buildDDLEventFunc:          buildDDLEventForDropView,
	},
	model.ActionRecoverTable: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForCreateTable,
		updateDDLHistoryFunc:       updateDDLHistoryForAddDropTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForNewTableDDL,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNewTableDDL,
	},
	model.ActionRecoverSchema: {
		prepareJobFunc:             prepareRecoverSchemaJob,
		buildPersistedDDLEventFunc: buildPersistedDDLEventForRecoverSchema,
		updateDDLHistoryFunc:       updateDDLHistoryForCreateTables,
		updateFullTableInfoFunc:    updateFullTableInfoForRecoverSchema,
		updateSchemaMetadataFunc:   updateSchemaMetadataForRecoverSchema,
		iterateEventTablesFunc:     iterateEventTablesForCreateTables,
		extractTableInfoFunc:       extractTableInfoFuncForCreateTables,
		buildDDLEventFunc:          buildDDLEventForRecoverSchema,
	},
	model.ActionModifySchemaCharsetAndCollate: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForSchemaDDL,
		updateDDLHistoryFunc:       updateDDLHistoryForSchemaDDL,
		updateFullTableInfoFunc:    updateFullTableInfoIgnore,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesIgnore,
		extractTableInfoFunc:       extractTableInfoFuncIgnore,
		buildDDLEventFunc:          buildDDLEventForModifySchemaCharsetAndCollate,
	},
	model.ActionAddPrimaryKey: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForNormalDDLOnSingleTable,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForReplicationKey,
		updateDDLHistoryFunc:        updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:     updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:    updateSchemaMetadataIgnore,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:           buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionDropPrimaryKey: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForNormalDDLOnSingleTable,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForReplicationKey,
		updateDDLHistoryFunc:        updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:     updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:    updateSchemaMetadataIgnore,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:           buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionAlterIndexVisibility: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionExchangeTablePartition: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForExchangePartition,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForExchangePartition,
		updateDDLHistoryFunc:        updateDDLHistoryForExchangeTablePartition,
		updateFullTableInfoFunc:     updateFullTableInfoForExchangeTablePartition,
		updateSchemaMetadataFunc:    updateSchemaMetadataForExchangeTablePartition,
		iterateEventTablesFunc:      iterateEventTablesForExchangeTablePartition,
		extractTableInfoFunc:        extractTableInfoFuncForExchangeTablePartition,
		buildDDLEventFunc:           buildDDLEventForExchangeTablePartition,
	},
	model.ActionRenameTables: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForRenameTables,
		updateDDLHistoryFunc:       updateDDLHistoryForRenameTables,
		updateFullTableInfoFunc:    updateFullTableInfoForMultiTablesDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForRenameTables,
		iterateEventTablesFunc:     iterateEventTablesForRenameTables,
		extractTableInfoFunc:       extractTableInfoFuncForRenameTables,
		buildDDLEventFunc:          buildDDLEventForRenameTables,
	},
	model.ActionCreateTables: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForCreateTables,
		updateDDLHistoryFunc:       updateDDLHistoryForCreateTables,
		updateFullTableInfoFunc:    updateFullTableInfoForMultiTablesDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForCreateTables,
		iterateEventTablesFunc:     iterateEventTablesForCreateTables,
		extractTableInfoFunc:       extractTableInfoFuncForCreateTables,
		buildDDLEventFunc:          buildDDLEventForCreateTables,
	},
	model.ActionMultiSchemaChange: {
		buildPersistedDDLEventFunc:  buildPersistedDDLEventForMultiSchemaChange,
		enrichPersistedDDLEventFunc: enrichPersistedDDLEventForReplicationKey,
		updateDDLHistoryFunc:        updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:     updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:    updateSchemaMetadataIgnore,
		iterateEventTablesFunc:      iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:        extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:           buildDDLEventForNormalDDLOnSingleTable,
	},
	model.ActionReorganizePartition: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalPartitionDDL,
		updateDDLHistoryFunc:       updateDDLHistoryForReorganizePartition,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForReorganizePartition,
		iterateEventTablesFunc:     iterateEventTablesForReorganizePartition,
		extractTableInfoFunc:       extractTableInfoFuncForTruncateAndReorganizePartition,
		buildDDLEventFunc:          buildDDLEventForTruncateAndReorganizePartition,
	},
	model.ActionAlterTTLInfo: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForAlterTableTTL,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTableForTiDB,
	},
	model.ActionAlterTTLRemove: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForAlterTableTTL,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTableForTiDB,
	},
	model.ActionAlterTablePartitioning: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForAlterTablePartitioning,
		updateDDLHistoryFunc:       updateDDLHistoryForAlterTablePartitioning,
		updateFullTableInfoFunc:    updateFullTableInfoForPartitioningDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForAlterTablePartitioning,
		iterateEventTablesFunc:     iterateEventTablesForAlterTablePartitioning,
		extractTableInfoFunc:       extractTableInfoFuncForAlterTablePartitioning,
		buildDDLEventFunc:          buildDDLEventForAlterTablePartitioning,
	},
	model.ActionRemovePartitioning: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForRemovePartitioning,
		updateDDLHistoryFunc:       updateDDLHistoryForRemovePartitioning,
		updateFullTableInfoFunc:    updateFullTableInfoForPartitioningDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataForRemovePartitioning,
		iterateEventTablesFunc:     iterateEventTablesForRemovePartitioning,
		extractTableInfoFunc:       extractTableInfoFuncForRemovePartitioning,
		buildDDLEventFunc:          buildDDLEventForRemovePartitioning,
	},
	filter.ActionAddFullTextIndex: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTableForTiDB,
	},
	filter.ActionCreateHybridIndex: {
		buildPersistedDDLEventFunc: buildPersistedDDLEventForNormalDDLOnSingleTable,
		updateDDLHistoryFunc:       updateDDLHistoryForNormalDDLOnSingleTable,
		updateFullTableInfoFunc:    updateFullTableInfoForSingleTableDDL,
		updateSchemaMetadataFunc:   updateSchemaMetadataIgnore,
		iterateEventTablesFunc:     iterateEventTablesForSingleTableDDL,
		extractTableInfoFunc:       extractTableInfoFuncForSingleTableDDL,
		buildDDLEventFunc:          buildDDLEventForNormalDDLOnSingleTableForTiDB,
	},
}

func isPartitionTable(tableInfo *model.TableInfo) bool {
	// tableInfo may only be nil in unit test
	return tableInfo != nil && tableInfo.Partition != nil
}

func getAllPartitionIDs(tableInfo *model.TableInfo) []int64 {
	physicalIDs := make([]int64, 0, len(tableInfo.Partition.Definitions))
	for _, partition := range tableInfo.Partition.Definitions {
		physicalIDs = append(physicalIDs, partition.ID)
	}
	return physicalIDs
}

func getSchemaName(databaseMap map[int64]*BasicDatabaseInfo, schemaID int64) string {
	databaseInfo, ok := databaseMap[schemaID]
	if !ok {
		log.Panic("database not found", zap.Int64("schemaID", schemaID))
	}
	return databaseInfo.Name
}

func getTableName(tableMap map[int64]*BasicTableInfo, tableID int64) string {
	tableInfo, ok := tableMap[tableID]
	if !ok {
		log.Panic("table not found", zap.Int64("tableID", tableID))
	}
	return tableInfo.Name
}

func getSchemaID(tableMap map[int64]*BasicTableInfo, tableID int64) int64 {
	tableInfo, ok := tableMap[tableID]
	if !ok {
		log.Panic("table not found", zap.Int64("tableID", tableID))
	}
	return tableInfo.SchemaID
}

// schemaName should be "Name.O"
func findSchemaIDByName(databaseMap map[int64]*BasicDatabaseInfo, schemaName string) (int64, bool) {
	for id, info := range databaseMap {
		if strings.EqualFold(info.Name, schemaName) {
			return id, true
		}
	}
	return 0, false
}

// tableName should be "Name.O"
func findTableIDByName(tableMap map[int64]*BasicTableInfo, schemaID int64, tableName string) (int64, bool) {
	for id, info := range tableMap {
		if info.SchemaID == schemaID && strings.EqualFold(info.Name, tableName) {
			return id, true
		}
	}
	return 0, false
}

func prepareRecoverSchemaJob(p *persistentStorage, job *model.Job) error {
	args, err := model.GetRecoverArgs(job)
	if err != nil {
		return cerror.WrapError(cerror.ErrDDLEventError, err)
	}
	if args.RecoverInfo == nil || args.RecoverInfo.DBInfo == nil {
		return cerror.ErrDDLEventError.GenWithStackByArgs()
	}

	// Current TiDB defers loading tables, while older versions put them in the
	// job directly. Let integration tests exercise the compatibility path.
	forceTableInfo := false
	failpoint.Inject("forceRecoverSchemaJobWithTableInfo", func() {
		forceTableInfo = true
	})
	failpoint.Inject("verifyRecoverSchemaJobWithSnapshotTS", func() {
		if args.RecoverInfo.LoadTablesOnExecute && len(args.RecoverInfo.RecoverTableInfos) == 0 {
			log.Info("verified recover schema job uses snapshot TS")
		}
	})
	if forceTableInfo && args.RecoverInfo.LoadTablesOnExecute && len(args.RecoverInfo.RecoverTableInfos) == 0 {
		args.RecoverInfo.LoadTablesOnExecute = false
		if err := loadRecoverSchemaTableInfos(p, job, args.RecoverInfo); err != nil {
			return err
		}
		log.Info("forced recover schema job to use embedded table infos")
	}
	if !args.RecoverInfo.LoadTablesOnExecute || len(args.RecoverInfo.RecoverTableInfos) > 0 {
		return nil
	}

	// TiDB may defer loading the recovered tables to the DDL owner to avoid
	// putting a large table list into the job arguments.
	return loadRecoverSchemaTableInfos(p, job, args.RecoverInfo)
}

func loadRecoverSchemaTableInfos(p *persistentStorage, job *model.Job, recoverInfo *model.RecoverSchemaInfo) error {
	snapshot := p.kvStorage.GetSnapshot(kv.NewVersion(recoverInfo.SnapshotTS))
	tables, err := meta.NewReader(snapshot).ListTables(p.ctx, recoverInfo.ID)
	if err != nil {
		return cerror.WrapError(cerror.ErrDDLEventError, err)
	}
	recoverInfo.RecoverTableInfos = make([]*model.RecoverTableInfo, 0, len(tables))
	for _, tableInfo := range tables {
		if tableInfo == nil {
			return cerror.ErrDDLEventError.GenWithStackByArgs()
		}
		recoverInfo.RecoverTableInfos = append(recoverInfo.RecoverTableInfos, &model.RecoverTableInfo{
			SchemaID:      recoverInfo.ID,
			TableInfo:     tableInfo,
			DropJobID:     recoverInfo.DropJobID,
			SnapshotTS:    recoverInfo.SnapshotTS,
			OldSchemaName: recoverInfo.OldSchemaName.O,
			OldTableName:  tableInfo.Name.O,
		})
	}
	// V1 arguments are decoded from RawArgs on each access, so persist the
	// recovered table list for subsequent GetRecoverArgs calls.
	if job.Version == model.JobVersion1 {
		if _, err := job.Encode(true); err != nil {
			return cerror.WrapError(cerror.ErrDDLEventError, err)
		}
	}
	return nil
}

// =======
// buildPersistedDDLEventFunc start
// =======
// buildPersistedDDLEventCommon captures job metadata and prepares SQL for the DDL handler.
func buildPersistedDDLEventCommon(args buildPersistedDDLEventFuncArgs) PersistedDDLEvent {
	var query string
	job := args.job
	// TODO: for ActionAddFullTextIndex and ActionCreateHybridIndex,
	// the parser cannot recogonize the query now, so we keep the original query in job.Query.
	// only in unit test job.Query may be empty
	// CREATE batches are normalized per statement by their handler.
	if job.Query != "" && job.Type != model.ActionCreateTables &&
		job.Type != filter.ActionAddFullTextIndex && job.Type != filter.ActionCreateHybridIndex {
		var err error
		query, err = transformDDLJobQuery(job)
		if err != nil {
			log.Error("transformDDLJobQuery failed", zap.String("query", job.Query), zap.Error(err))
			// send the original query to downstream if transform failed
			query = job.Query
		}
	} else {
		query = job.Query
	}

	// Note: if a ddl involve multiple tables, job.TableID is different with job.BinlogInfo.TableInfo.ID.
	// For some upstream DDLs like ActionCreateMaterializedView, BinlogInfo.TableInfo may even point to
	// a related base table, so callers must override TableInfo when needed.
	event := PersistedDDLEvent{
		ID:             job.ID,
		Type:           byte(job.Type),
		SchemaID:       job.SchemaID,
		TableID:        job.TableID,
		Query:          query,
		OriginalQuery:  job.Query,
		SchemaVersion:  job.BinlogInfo.SchemaVersion,
		DBInfo:         job.BinlogInfo.DBInfo,
		TableInfo:      job.BinlogInfo.TableInfo,
		FinishedTs:     job.BinlogInfo.FinishedTS,
		StartTs:        job.StartTS,
		BDRRole:        job.BDRRole,
		CDCWriteSource: job.CDCWriteSource,
	}
	return event
}

func buildPersistedDDLEventForSchemaDDL(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	log.Info("buildPersistedDDLEvent for create/drop schema",
		zap.Any("type", event.Type),
		zap.Int64("schemaID", event.SchemaID),
		zap.String("schemaName", event.DBInfo.Name.O))
	event.SchemaName = event.DBInfo.Name.O
	return event, nil
}

func buildPersistedDDLEventForRecoverSchema(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	recoverArgs, err := model.GetRecoverArgs(args.job)
	if err != nil {
		return PersistedDDLEvent{}, cerror.WrapError(cerror.ErrDDLEventError, err)
	}
	if recoverArgs == nil || recoverArgs.RecoverInfo == nil || recoverArgs.RecoverInfo.DBInfo == nil {
		return PersistedDDLEvent{}, cerror.ErrDDLEventError.GenWithStackByArgs()
	}
	event := buildPersistedDDLEventCommon(args)
	event.SchemaID = recoverArgs.RecoverInfo.ID
	event.SchemaName = recoverArgs.RecoverInfo.Name.O
	event.DBInfo = recoverArgs.RecoverInfo.DBInfo
	event.MultipleTableInfos = make([]*model.TableInfo, 0, len(recoverArgs.RecoverInfo.RecoverTableInfos))
	for _, recoverTableInfo := range recoverArgs.RecoverInfo.RecoverTableInfos {
		if recoverTableInfo == nil || recoverTableInfo.TableInfo == nil {
			return PersistedDDLEvent{}, cerror.ErrDDLEventError.GenWithStackByArgs()
		}
		event.MultipleTableInfos = append(event.MultipleTableInfos, recoverTableInfo.TableInfo)
	}
	return event, nil
}

func buildPersistedDDLEventForCreateView(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = args.job.TableName
	// CREATE OR REPLACE VIEW invalidates the old ID. Snapshot views may still
	// have catalog entries even though incremental views are not registered.
	if oldID, ok := findTableIDByName(args.tableMap, event.SchemaID, event.TableName); ok {
		event.ExtraTableID = oldID
	}
	return event, nil
}

func buildPersistedDDLEventForDropView(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	// Incremental views are absent from tableMap; the job carries their name.
	event.TableName = args.job.TableName
	// The query in job maybe "DROP VIEW test1.view1, test2.view2", we need rebuild it here.
	event.Query = fmt.Sprintf("DROP VIEW %s", common.QuoteSchema(event.SchemaName, event.TableName))
	return event, nil
}

// TiDB persists the normalized SELECT body of a view in
// event.TableInfo.View.SelectStmt when executing CREATE VIEW, so this field can
// carry fully resolved source-table references even if job.Query keeps the
// original session-level text.
// Field definition:
// https://github.com/pingcap/tidb/blob/8f2630e53d5d/pkg/meta/model/table.go#L762-L770
// Value assignment in CREATE VIEW:
// https://github.com/pingcap/tidb/blob/8f2630e53d5d/pkg/ddl/create_table.go#L1668-L1678
func normalizeCreateViewQueryWithStoredSelect(event *PersistedDDLEvent, resolve sqlname.Resolver) error {
	if event.TableInfo == nil || event.TableInfo.View == nil {
		return nil
	}
	query, err := commonEvent.NormalizeCreateViewQueryWithStoredSelect(
		event.Query, event.TableInfo.View.SelectStmt, event.SchemaName, resolve,
	)
	if err != nil {
		return err
	}
	event.Query = query
	return nil
}

func buildPersistedDDLEventForCreateTable(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = event.TableInfo.Name.O
	if event.Query == "" {
		return event, nil
	}
	stmt, err := parser.New().ParseOneStmt(event.Query, "", "")
	if err != nil {
		log.Error("parse create table ddl failed",
			zap.String("query", event.Query),
			zap.Error(err))
		return event, nil
	}
	createStmt, ok := stmt.(*ast.CreateTableStmt)
	if !ok || createStmt.ReferTable == nil {
		return event, nil
	}
	event.Query, event.ExtraTableID, err = resolveCreateTableLike(args, createStmt, event.TableInfo, event.Query)
	if err != nil {
		return PersistedDDLEvent{}, err
	}
	if event.ExtraTableID != 0 {
		for id := range args.partitionMap[event.ExtraTableID] {
			event.ReferTablePartitionIDs = append(event.ReferTablePartitionIDs, id)
		}
	}
	return event, nil
}

type createTableLikeReferSchemaInfo struct {
	schemaName string
	schemaID   int64
	// true when the source schema was inferred and should be written back to query.
	qualifyQuery bool
}

func resolveCreateTableLike(
	args buildPersistedDDLEventFuncArgs, createStmt *ast.CreateTableStmt, target *model.TableInfo, query string,
) (string, int64, error) {
	refTable := createStmt.ReferTable.Name.O
	// refSchema is the schema name of the table referenced by
	// CREATE TABLE ... LIKE. It can be absent in the original query.
	refSchemaInQuery := createStmt.ReferTable.Schema.O
	if args.job.Type == model.ActionCreateTables && refSchemaInQuery == "" && createStmt.Table.Schema.O != "" {
		// TiDB drops the shared source metadata when merging CREATE jobs.
		// In CREATE TABLE dst.t LIKE mv, the session database can differ
		// from dst. Use the target definition if any matching source is an MV.
		for _, source := range args.tableMap {
			if isMaterializedViewObject(source) && strings.EqualFold(source.Name, refTable) {
				standalone, err := restoreStandaloneCreateTable(createStmt, target)
				return standalone, 0, err
			}
		}
		return query, 0, nil
	}
	referSchemaInfo, ok := resolveCreateTableLikeReferSchema(args, refSchemaInQuery, refTable)
	if !ok {
		log.Warn("refer schema not found for create table like",
			zap.String("schema", referSchemaInfo.schemaName),
			zap.String("table", refTable))
		return query, 0, nil
	}
	if referSchemaInfo.qualifyQuery {
		createStmt.ReferTable.Schema = ast.NewCIStr(referSchemaInfo.schemaName)
		qualified, err := commonEvent.Restore(createStmt)
		if err != nil {
			log.Warn("restore create table like ddl failed",
				zap.String("schema", referSchemaInfo.schemaName),
				zap.Error(err))
			return query, 0, nil
		}
		query = qualified
	}
	refTableID, ok := findTableIDByName(args.tableMap, referSchemaInfo.schemaID, refTable)
	if !ok {
		log.Warn("refer table not found for create table like",
			zap.String("schema", referSchemaInfo.schemaName),
			zap.String("table", refTable))
		return query, 0, nil
	}
	if !isMaterializedViewObject(args.tableMap[refTableID]) {
		return query, refTableID, nil
	}
	standalone, err := restoreStandaloneCreateTable(createStmt, target)
	return standalone, 0, err
}

func isMaterializedViewObject(source *BasicTableInfo) bool {
	return source.IsMaterializedView || source.IsMaterializedViewLog || source.IsMaterializedViewShadow
}

// The LIKE target is an ordinary table. A changefeed may have neither
// a dispatcher nor a downstream table for the source. Persist a standalone
// CREATE from TiDB's target schema and omit the source from the DDL barrier.
func restoreStandaloneCreateTable(createStmt *ast.CreateTableStmt, target *model.TableInfo) (string, error) {
	if target == nil {
		return "", cerror.ErrTiDBUnexpectedJobMeta.GenWithStack("missing target schema for CREATE TABLE LIKE")
	}
	var buf bytes.Buffer
	if err := executor.ConstructResultOfShowCreateTable(util.NewSessionCtx(nil), target, autoid.Allocators{}, &buf); err != nil {
		return "", cerror.WrapError(cerror.ErrTiDBUnexpectedJobMeta, err)
	}
	stmt, err := parser.New().ParseOneStmt(buf.String(), "", "")
	if err != nil {
		return "", cerror.WrapError(cerror.ErrTiDBUnexpectedJobMeta, err)
	}
	standalone, ok := stmt.(*ast.CreateTableStmt)
	if !ok {
		return "", cerror.ErrTiDBUnexpectedJobMeta.GenWithStack("expected CREATE TABLE for LIKE target %s", target.Name.O)
	}
	standalone.Table = createStmt.Table
	standalone.IfNotExists = createStmt.IfNotExists
	query, err := commonEvent.Restore(standalone)
	if err != nil {
		return "", cerror.WrapError(cerror.ErrTiDBUnexpectedJobMeta, err)
	}
	return query, nil
}

func resolveCreateTableLikeReferSchema(
	args buildPersistedDDLEventFuncArgs,
	refSchemaInQuery string,
	refTable string,
) (createTableLikeReferSchemaInfo, bool) {
	if refSchemaInQuery != "" {
		schemaID, ok := findSchemaIDByName(args.databaseMap, refSchemaInQuery)
		return createTableLikeReferSchemaInfo{
			schemaName: refSchemaInQuery,
			schemaID:   schemaID,
		}, ok
	}

	for _, info := range args.job.InvolvingSchemaInfo {
		// TiDB records the LIKE source table as a shared involving table.
		// For CREATE TABLE db2.t LIKE db1.t, the target db2.t is also in
		// InvolvingSchemaInfo, but it is exclusive. Without this mode check,
		// the target table may be mistaken as the referenced table.
		// https://github.com/pingcap/tidb/blob/8f2630e53d5d/pkg/ddl/executor.go#L1009-L1023
		if info.Mode != model.SharedInvolving ||
			info.Database == "" ||
			!strings.EqualFold(info.Table, refTable) {
			continue
		}
		schemaID, ok := findSchemaIDByName(args.databaseMap, info.Database)
		if !ok {
			continue
		}
		refSchema := getSchemaName(args.databaseMap, schemaID)
		return createTableLikeReferSchemaInfo{
			schemaName:   refSchema,
			schemaID:     schemaID,
			qualifyQuery: !strings.EqualFold(refSchema, getSchemaName(args.databaseMap, args.job.SchemaID)),
		}, true
	}

	// If TiDB does not provide the referenced schema, fall back to the schema
	// that the CREATE TABLE event belongs to, matching MySQL/TiDB resolution.
	return createTableLikeReferSchemaInfo{
		schemaName: getSchemaName(args.databaseMap, args.job.SchemaID),
		schemaID:   args.job.SchemaID,
	}, true
}

func buildPersistedDDLEventForCreateMaterializedView(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	tableInfo, err := getCreateMaterializedViewTableInfo(args.job)
	if err != nil {
		return PersistedDDLEvent{}, err
	}
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableInfo = tableInfo
	event.TableID = event.TableInfo.ID
	event.TableName = event.TableInfo.Name.O
	return event, nil
}

func getCreateMaterializedViewTableInfo(job *model.Job) (*model.TableInfo, error) {
	// BinlogInfo.TableInfo may describe the base table. Using it for duplicate
	// detection would silently skip the MV when the base table already exists.
	args, err := model.GetCreateMaterializedViewArgs(job)
	if err != nil {
		return nil, cerror.WrapError(cerror.ErrInvalidDDLJob, err, job.ID)
	}
	if args == nil || !isMaterializedViewTable(args.TableInfo) {
		return nil, cerror.ErrInvalidDDLJob.GenWithStackByArgs(job.ID)
	}
	return args.TableInfo, nil
}

func buildPersistedDDLEventForCreateMaterializedViewLog(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableInfo = getCreateMaterializedViewLogTableInfo(args.job)
	event.TableID = event.TableInfo.ID
	event.TableName = event.TableInfo.Name.O
	return event, nil
}

func getCreateMaterializedViewLogTableInfo(job *model.Job) *model.TableInfo {
	args, err := model.GetCreateMaterializedViewLogArgs(job)
	if err == nil && args != nil && args.TableInfo != nil {
		return args.TableInfo
	}
	if job.BinlogInfo != nil && job.BinlogInfo.TableInfo != nil {
		log.Warn("fallback to binlog table info for create materialized view log",
			zap.Error(err),
			zap.Int64("jobID", job.ID),
			zap.Int64("tableID", job.TableID),
			zap.String("tableName", job.TableName))
		return job.BinlogInfo.TableInfo
	}
	log.Panic("table info not found for create materialized view log",
		zap.Error(err),
		zap.Int64("jobID", job.ID),
		zap.Int64("tableID", job.TableID),
		zap.String("tableName", job.TableName))
	return nil
}

func buildPersistedDDLEventForDropTable(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = getTableName(args.tableMap, event.TableID)
	basicTableInfo := args.tableMap[event.TableID]
	if isMaterializedViewLogBasicTable(basicTableInfo) {
		event.TableInfo = &model.TableInfo{
			ID:                  event.TableID,
			Name:                ast.NewCIStr(event.TableName),
			MaterializedViewLog: &model.MaterializedViewLogInfo{},
		}
	} else if basicTableInfo != nil && basicTableInfo.IsMaterializedViewShadow && event.TableInfo == nil {
		event.TableInfo = &model.TableInfo{
			ID:                     event.TableID,
			Name:                   ast.NewCIStr(event.TableName),
			MaterializedViewShadow: &model.MaterializedViewShadowInfo{},
		}
	} else if (args.job.Type == model.ActionDropMaterializedView ||
		isMaterializedViewBasicTable(basicTableInfo)) && !isMaterializedViewTable(event.TableInfo) {
		if event.TableInfo == nil {
			event.TableInfo = &model.TableInfo{
				ID:   event.TableID,
				Name: ast.NewCIStr(event.TableName),
			}
		} else {
			tableInfo := *event.TableInfo
			event.TableInfo = &tableInfo
		}
		event.TableInfo.MaterializedView = &model.MaterializedViewInfo{}
		if partitionIDs := args.partitionMap[event.TableID]; len(partitionIDs) > 0 && event.TableInfo.Partition == nil {
			event.TableInfo.Partition = &model.PartitionInfo{Enable: true}
			for id := range partitionIDs {
				event.TableInfo.Partition.Definitions = append(event.TableInfo.Partition.Definitions, model.PartitionDefinition{ID: id})
			}
		}
	}
	// The query in job maybe "DROP TABLE test1.table1, test2.table2", we need rebuild it here.
	event.Query = fmt.Sprintf("DROP TABLE %s", common.QuoteSchema(event.SchemaName, event.TableName))
	return event, nil
}

func buildPersistedDDLEventForNormalDDLOnSingleTable(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = getTableName(args.tableMap, event.TableID)
	return event, nil
}

func buildPersistedDDLEventForMultiSchemaChange(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event, err := buildPersistedDDLEventForNormalDDLOnSingleTable(args)
	if err != nil {
		return PersistedDDLEvent{}, err
	}
	event.IndexIDs = getIndexIDs(args.job)
	return event, nil
}

func buildPersistedDDLEventForAddIndex(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = getTableName(args.tableMap, event.TableID)
	event.IndexIDs = getIndexIDs(args.job)
	return event, nil
}

func buildPersistedDDLEventForTruncateTable(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	// only table id change after truncate
	event.ExtraTableID = event.TableInfo.ID
	// schema/table name remains the same, so it is ok to get them using old table/schema id
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = getTableName(args.tableMap, event.TableID)
	if isPartitionTable(event.TableInfo) {
		for id := range args.partitionMap[event.TableID] {
			event.PrevPartitions = append(event.PrevPartitions, id)
		}
	}
	return event, nil
}

func buildPersistedDDLEventForMViewRefreshOutOfPlaceCutover(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	cutoverArgs, err := model.GetRefreshMaterializedViewCompleteOutOfPlaceCutoverArgs(args.job)
	if err != nil {
		return PersistedDDLEvent{}, cerror.WrapError(cerror.ErrInvalidDDLJob, err, event.ID)
	}
	mlogIDs, err := decodeMViewCutoverMLogIDs(args.job)
	if err != nil {
		return PersistedDDLEvent{}, err
	}
	if event.TableInfo == nil {
		log.Panic("table info should not be nil for materialized view cutover",
			zap.Int64("jobID", event.ID),
			zap.String("query", event.Query))
	}
	if event.TableInfo.ID != cutoverArgs.ShadowTableID {
		log.Panic("shadow table id mismatch for materialized view cutover",
			zap.Int64("jobID", event.ID),
			zap.Int64("oldMViewID", cutoverArgs.OldMViewID),
			zap.Int64("shadowTableID", cutoverArgs.ShadowTableID),
			zap.Int64("tableInfoID", event.TableInfo.ID))
	}
	event.ExtraTableID = cutoverArgs.ShadowTableID
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = event.TableInfo.Name.O
	if (mlogIDs.OldMLogID == 0) != (mlogIDs.NewMLogID == 0) {
		log.Panic("old and new materialized view log ids must both be set or unset",
			zap.Int64("jobID", event.ID),
			zap.Int64("oldMLogID", mlogIDs.OldMLogID),
			zap.Int64("newMLogID", mlogIDs.NewMLogID))
	}
	if mlogIDs.OldMLogID != 0 {
		oldMLogInfo, ok := args.tableMap[mlogIDs.OldMLogID]
		if !ok || !isMaterializedViewLogBasicTable(oldMLogInfo) {
			log.Panic("old materialized view log not found for materialized view cutover",
				zap.Int64("jobID", event.ID),
				zap.Int64("oldMLogID", mlogIDs.OldMLogID))
		}
		event.OldMLogID = mlogIDs.OldMLogID
		event.NewMLogID = mlogIDs.NewMLogID
		event.MLogTableName = oldMLogInfo.Name
	}
	if isPartitionTable(event.TableInfo) {
		for id := range args.partitionMap[event.TableID] {
			event.PrevPartitions = append(event.PrevPartitions, id)
		}
	}
	return event, nil
}

type mviewCutoverMLogIDs struct {
	OldMLogID int64 `json:"old_mlog_id"`
	NewMLogID int64 `json:"new_mlog_id"`
}

// decodeMViewCutoverMLogIDs reads the output log IDs added by TiDB 8.5.8.
// The TiDB model pinned by TiCDC only decodes the original cutover arguments.
func decodeMViewCutoverMLogIDs(job *model.Job) (mviewCutoverMLogIDs, error) {
	var ids mviewCutoverMLogIDs
	if len(job.RawArgs) == 0 {
		return ids, nil
	}
	if job.Version == model.JobVersion2 {
		if err := json.Unmarshal(job.RawArgs, &ids); err != nil {
			return ids, cerror.WrapError(cerror.ErrInvalidDDLJob, err, job.ID)
		}
		return ids, nil
	}

	// V1 appends build sources and then the two output log IDs to the
	// original eight positional arguments. Older jobs omit these entries.
	var args []json.RawMessage
	if err := json.Unmarshal(job.RawArgs, &args); err != nil {
		return ids, cerror.WrapError(cerror.ErrInvalidDDLJob, err, job.ID)
	}
	const oldMLogIDIndex, newMLogIDIndex = 9, 10
	if len(args) > oldMLogIDIndex {
		if err := json.Unmarshal(args[oldMLogIDIndex], &ids.OldMLogID); err != nil {
			return ids, cerror.WrapError(cerror.ErrInvalidDDLJob, err, job.ID)
		}
	}
	if len(args) > newMLogIDIndex {
		if err := json.Unmarshal(args[newMLogIDIndex], &ids.NewMLogID); err != nil {
			return ids, cerror.WrapError(cerror.ErrInvalidDDLJob, err, job.ID)
		}
	}
	return ids, nil
}

func fillMLogReplacementFromLegacyMViewCutoverEvent(
	event *PersistedDDLEvent, tableMap map[int64]*BasicTableInfo,
) {
	if event.OldMLogID != 0 || event.NewMLogID != 0 || event.TableInfo == nil ||
		event.TableInfo.MaterializedViewBase == nil || event.TableInfo.MaterializedViewBase.MLogID == 0 {
		return
	}

	mlogName := model.MaterializedViewLogTableName(event.TableInfo.Name).O
	for tableID, tableInfo := range tableMap {
		if tableInfo.SchemaID != event.SchemaID || !isMaterializedViewLogBasicTable(tableInfo) ||
			!strings.EqualFold(tableInfo.Name, mlogName) {
			continue
		}
		if event.OldMLogID != 0 {
			log.Panic("multiple old materialized view logs found for legacy materialized view cutover",
				zap.Int64("firstMLogID", event.OldMLogID),
				zap.Int64("secondMLogID", tableID),
				zap.String("mlogName", mlogName))
		}
		event.OldMLogID = tableID
		event.NewMLogID = event.TableInfo.MaterializedViewBase.MLogID
		event.MLogTableName = tableInfo.Name
	}
	if event.OldMLogID == 0 {
		log.Panic("old materialized view log not found for legacy materialized view cutover",
			zap.Int64("oldMViewID", event.TableID),
			zap.Int64("newMLogID", event.TableInfo.MaterializedViewBase.MLogID),
			zap.String("mlogName", mlogName))
	}
}

func fillMLogReplacementFromLegacyMViewCutoverFullTableInfo(
	event *PersistedDDLEvent, tableInfoMap map[int64]*model.TableInfo,
) {
	if event.OldMLogID != 0 || event.NewMLogID != 0 || event.TableInfo == nil ||
		event.TableInfo.MaterializedViewBase == nil || event.TableInfo.MaterializedViewBase.MLogID == 0 {
		return
	}

	for tableID, tableInfo := range tableInfoMap {
		if !isMaterializedViewLogTable(tableInfo) || tableInfo.MaterializedViewLog.BaseTableID != event.TableID {
			continue
		}
		if event.OldMLogID != 0 {
			log.Panic("multiple old materialized view logs found for legacy materialized view cutover",
				zap.Int64("firstMLogID", event.OldMLogID),
				zap.Int64("secondMLogID", tableID))
		}
		event.OldMLogID = tableID
		event.NewMLogID = event.TableInfo.MaterializedViewBase.MLogID
		event.MLogTableName = tableInfo.Name.O
	}
	if event.OldMLogID == 0 {
		log.Panic("old materialized view log table info not found for legacy materialized view cutover",
			zap.Int64("oldMViewID", event.TableID),
			zap.Int64("newMLogID", event.TableInfo.MaterializedViewBase.MLogID))
	}
}

func getMLogReplacementFromMViewCutoverEvent(event *PersistedDDLEvent) (int64, string) {
	if event.NewMLogID != 0 {
		return event.NewMLogID, event.MLogTableName
	}
	if event.TableInfo == nil || event.TableInfo.MaterializedViewBase == nil ||
		event.TableInfo.MaterializedViewBase.MLogID == 0 {
		return 0, ""
	}
	return event.TableInfo.MaterializedViewBase.MLogID,
		model.MaterializedViewLogTableName(event.TableInfo.Name).O
}

func isMLogIDInMViewCutoverEvent(event *PersistedDDLEvent, tableID int64) bool {
	newMLogID, _ := getMLogReplacementFromMViewCutoverEvent(event)
	if newMLogID == 0 {
		return false
	}
	if event.OldMLogID != 0 {
		return tableID == event.OldMLogID || tableID == newMLogID
	}
	if tableID == newMLogID {
		return true
	}
	if isPartitionTable(event.TableInfo) {
		return !slices.Contains(event.PrevPartitions, tableID) &&
			!slices.Contains(getAllPartitionIDs(event.TableInfo), tableID)
	}
	return tableID != event.TableID && tableID != event.ExtraTableID
}

func buildPersistedDDLEventForRenameTable(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = event.TableInfo.Name.O

	// Why the old table identity must be recovered instead of being read directly from tableMap:
	// suppose `RENAME TABLE test.t1 TO test2.t2` commits at ts=100 and SchemaStore starts
	// from ts=99. SchemaStore first loads a TiDB metadata snapshot at ts=99, then replays
	// DDL jobs after that snapshot. Since https://github.com/pingcap/tidb/pull/43341, the
	// snapshot at ts=99 may already contain the post-rename table `test2.t2`. Therefore,
	// tableMap[event.TableID] is not guaranteed to describe the table before this DDL.
	// Using it directly would make ExtraSchemaID/ExtraSchemaName/ExtraTableName describe
	// the new table, although these fields are consumed as the old table identity by DDL
	// filtering, barrier construction, table-name changes, and cross-schema updates.
	//
	// Recover the old identity from independent fields in the DDL job:
	//  1. InvolvingSchemaInfo[0] contains the old schema/table names. TiDB deliberately
	//     stores these values in lower case (Schema.Name.L and Table.Name.L), so they are
	//     useful for lookup but do not preserve the original identifier capitalization.
	//  2. RenameTableArgs.OldSchemaID identifies the old schema. OldSchemaName preserves
	//     its original capitalization. TiDB has included both fields in rename-table job
	//     args since v5.3.0, so they are available in every supported TiDB version (v7.5.0+).
	//  3. TiDB always records the original rename SQL in job.Query. It always contains the
	//     old table name, but the old schema name is optional. Prefer names parsed from SQL
	//     because they preserve the identifier capitalization written by the user.
	//  4. Complete the old schema identity with databaseMap: look up the schema ID when only
	//     its name is known, or look up its name when only the ID is known. If the original
	//     SQL explicitly specifies the old schema name, preserve that spelling.
	//
	// Rename jobs from supported TiDB versions provide enough information to recover all three
	// old identity fields. tableMap is only a defensive fallback for a malformed or unsupported
	// job whose args cannot be decoded or whose SQL cannot be parsed. If this fallback is used
	// with a post-rename snapshot, the Extra fields may describe the new table and cause incorrect
	// filter or table-name-store behavior.
	oldSchemaID := int64(0)
	oldSchemaName := ""
	oldTableName := ""
	oldSchemaSource := "unknown"

	// Start with the lower-case old schema/table names recorded for DDL dependency checks.
	if len(args.job.InvolvingSchemaInfo) > 0 {
		oldSchemaName = args.job.InvolvingSchemaInfo[0].Database
		oldTableName = args.job.InvolvingSchemaInfo[0].Table
		if oldSchemaName != "" {
			oldSchemaSource = "involving_schema_info"
		}
	}

	// Recover the authoritative old schema ID and its case-preserving name from job args.
	if args.job.Version == model.JobVersion1 || args.job.Version == model.JobVersion2 {
		if renameArgs, err := model.GetRenameTableArgs(args.job); err == nil {
			oldSchemaID = renameArgs.OldSchemaID
			if renameArgs.OldSchemaName.O != "" {
				oldSchemaName = renameArgs.OldSchemaName.O
			}
			if oldSchemaID != 0 || renameArgs.OldSchemaName.O != "" {
				oldSchemaSource = "rename_table_args"
			}
		} else {
			log.Warn("failed to get rename table args from ddl job",
				zap.Int64("jobID", args.job.ID),
				zap.String("query", event.Query),
				zap.Error(err))
		}
	}

	// Recover the old table name from the normalized SQL, and prefer its schema spelling
	// when it identifies the same schema as the DDL job args. event.Query has already been
	// parsed with job.SQLMode and restored by buildPersistedDDLEventCommon.
	queryInfo, parsed := parseRenameTableQueryInfo(event.Query)
	if parsed {
		if queryInfo.oldTableName != "" {
			oldTableName = queryInfo.oldTableName
		}
		if queryInfo.oldSchemaName != "" {
			queryOldSchemaID, _ := findSchemaIDByName(args.databaseMap, queryInfo.oldSchemaName)
			if oldSchemaID != 0 && oldSchemaID != queryOldSchemaID && !filter.IsSysSchema(queryInfo.oldSchemaName) {
				log.Warn("rename table old schema is inconsistent between job args and query",
					zap.Int64("jobID", args.job.ID),
					zap.Int64("argsOldSchemaID", oldSchemaID),
					zap.Int64("queryOldSchemaID", queryOldSchemaID),
					zap.String("queryOldSchemaName", queryInfo.oldSchemaName),
					zap.String("query", event.Query))
				oldSchemaName = getSchemaName(args.databaseMap, oldSchemaID)
			} else {
				// System schemas are absent from databaseMap. Keep their ID from job args.
				if queryOldSchemaID != 0 {
					oldSchemaID = queryOldSchemaID
				}
				oldSchemaName = queryInfo.oldSchemaName
				oldSchemaSource = "query"
			}
		}
	}

	// Complete a missing old schema ID or name through databaseMap.
	if oldSchemaID == 0 && oldSchemaName != "" {
		oldSchemaID, _ = findSchemaIDByName(args.databaseMap, oldSchemaName)
	}
	if queryInfo.oldSchemaName == "" && !filter.IsSysSchema(oldSchemaName) {
		if oldSchemaID != 0 {
			// SQL does not provide the old schema spelling. Use databaseMap to replace
			// the lower-case InvolvingSchemaInfo name with its original capitalization.
			oldSchemaName = getSchemaName(args.databaseMap, oldSchemaID)
		}
	}

	// TiDB v7.5+ rename jobs provide the old schema through job args and the old table
	// through SQL. For malformed or unsupported jobs, fall back to the complete snapshot
	// identity instead of combining fields from different sources.
	if oldSchemaID == 0 || oldSchemaName == "" || oldTableName == "" {
		if event.TableInfo.IsView() && args.tableMap[event.TableID] == nil {
			return PersistedDDLEvent{}, cerror.ErrDDLEventError.GenWithStackByArgs()
		}
		oldSchemaID = getSchemaID(args.tableMap, event.TableID)
		oldSchemaName = getSchemaName(args.databaseMap, oldSchemaID)
		oldTableName = getTableName(args.tableMap, event.TableID)
		oldSchemaSource = "table_map_fallback"
	}

	// Persist the recovered old identity for downstream filtering and coordination.
	event.ExtraSchemaID = oldSchemaID
	event.ExtraSchemaName = oldSchemaName
	event.ExtraTableName = oldTableName

	// Keep the executable query consistent with the recovered structured metadata.
	if event.ExtraSchemaName != "" && event.ExtraTableName != "" {
		log.Info("rebuild rename table query",
			zap.Int64("jobID", event.ID),
			zap.String("query", event.Query),
			zap.Int64("schemaID", event.SchemaID),
			zap.String("schemaName", event.SchemaName),
			zap.String("tableName", event.TableName),
			zap.Int64("extraSchemaID", event.ExtraSchemaID),
			zap.String("extraSchemaName", event.ExtraSchemaName),
			zap.String("extraTableName", event.ExtraTableName),
			zap.String("oldSchemaSource", oldSchemaSource))
		event.Query = fmt.Sprintf("RENAME TABLE %s TO %s",
			common.QuoteSchema(event.ExtraSchemaName, event.ExtraTableName),
			common.QuoteSchema(event.SchemaName, event.TableName))
	}
	return event, nil
}

func buildPersistedDDLEventForNormalPartitionDDL(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event, err := buildPersistedDDLEventForNormalDDLOnSingleTable(args)
	if err != nil {
		return PersistedDDLEvent{}, err
	}
	for id := range args.partitionMap[event.TableID] {
		event.PrevPartitions = append(event.PrevPartitions, id)
	}
	return event, nil
}

// buildPersistedDDLEventForExchangePartition build a exchange partition ddl event
// the TableID belongs to the new table(nt)
// the TableInfo belongs to the previous table(pt)
func buildPersistedDDLEventForExchangePartition(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	// these are the info of the normal table before exchange
	event.TableName = getTableName(args.tableMap, event.TableID)
	event.SchemaID = getSchemaID(args.tableMap, event.TableID)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)

	// these are the info of the partition table after exchange
	event.ExtraTableID = event.TableInfo.ID
	event.ExtraTableName = getTableName(args.tableMap, event.ExtraTableID)
	event.ExtraSchemaID = getSchemaID(args.tableMap, event.ExtraTableID)
	event.ExtraSchemaName = getSchemaName(args.databaseMap, event.ExtraSchemaID)
	for id := range args.partitionMap[event.ExtraTableID] {
		event.PrevPartitions = append(event.PrevPartitions, id)
	}
	// Note: event.ExtraTableInfo is set somewhere else,
	// because it is hard to get the table info of the normal table in this func.
	if event.Query != "" {
		stmt, err := parser.New().ParseOneStmt(event.Query, "", "")
		if err != nil {
			return PersistedDDLEvent{}, cerror.WrapError(cerror.ErrDDLEventError, err)
		}
		alterTable, ok := stmt.(*ast.AlterTableStmt)
		if !ok {
			return PersistedDDLEvent{}, cerror.ErrDDLEventError.GenWithStackByArgs()
		}

		var exchangeSpec *ast.AlterTableSpec
		for _, spec := range alterTable.Specs {
			if spec.Tp == ast.AlterTableExchangePartition && len(spec.PartitionNames) == 1 {
				exchangeSpec = spec
				break
			}
		}
		if exchangeSpec == nil {
			return PersistedDDLEvent{}, cerror.ErrDDLEventError.GenWithStackByArgs()
		}

		event.Query = fmt.Sprintf("ALTER TABLE %s EXCHANGE PARTITION %s WITH TABLE %s",
			common.QuoteSchema(event.ExtraSchemaName, event.ExtraTableName),
			common.QuoteName(exchangeSpec.PartitionNames[0].O),
			common.QuoteSchema(event.SchemaName, event.TableName))

		if !exchangeSpec.WithValidation {
			event.Query += " WITHOUT VALIDATION"
		}
	} else {
		log.Warn("exchange partition query is empty, should only happen in unit tests",
			zap.Int64("jobID", event.ID))
	}
	return event, nil
}

type renameTableQueryInfo struct {
	oldSchemaName string
	oldTableName  string
	newSchemaName string
	newTableName  string
}

func parseRenameTableQueryInfo(query string) (renameTableQueryInfo, bool) {
	if query == "" {
		return renameTableQueryInfo{}, false
	}
	stmt, err := parser.New().ParseOneStmt(query, "", "")
	if err != nil {
		log.Warn("parse rename table query failed",
			zap.String("query", query),
			zap.Error(err))
		return renameTableQueryInfo{}, false
	}

	switch s := stmt.(type) {
	case *ast.AlterTableStmt:
		return renameTableQueryInfo{
			oldSchemaName: s.Table.Schema.O,
			oldTableName:  s.Table.Name.O,
		}, true
	case *ast.RenameTableStmt:
		if len(s.TableToTables) == 0 {
			return renameTableQueryInfo{}, false
		}
		return renameTableQueryInfo{
			oldSchemaName: s.TableToTables[0].OldTable.Schema.O,
			oldTableName:  s.TableToTables[0].OldTable.Name.O,
			newSchemaName: s.TableToTables[0].NewTable.Schema.O,
			newTableName:  s.TableToTables[0].NewTable.Name.O,
		}, true
	default:
		return renameTableQueryInfo{}, false
	}
}

func parseRenameTablesQueryInfos(query string) ([]renameTableQueryInfo, bool) {
	if query == "" {
		return nil, false
	}
	stmt, err := parser.New().ParseOneStmt(query, "", "")
	if err != nil {
		log.Warn("parse rename tables query failed",
			zap.String("query", query),
			zap.Error(err))
		return nil, false
	}
	renameStmt, ok := stmt.(*ast.RenameTableStmt)
	if !ok {
		return nil, false
	}

	queryInfos := make([]renameTableQueryInfo, 0, len(renameStmt.TableToTables))
	for _, tableToTable := range renameStmt.TableToTables {
		queryInfos = append(queryInfos, renameTableQueryInfo{
			oldSchemaName: tableToTable.OldTable.Schema.O,
			oldTableName:  tableToTable.OldTable.Name.O,
			newSchemaName: tableToTable.NewTable.Schema.O,
			newTableName:  tableToTable.NewTable.Name.O,
		})
	}
	return queryInfos, true
}

func buildPersistedDDLEventForRenameTables(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	// TODO: does rename tables has the same problem(finished ts is not the real commit ts) with rename table?
	event := buildPersistedDDLEventCommon(args)
	renameArgs, err := model.GetRenameTablesArgs(args.job)
	if err != nil {
		log.Panic("GetRenameTablesArgs failed",
			zap.String("query", args.job.Query),
			zap.Error(err))
	}
	renameTableInfos := renameArgs.RenameTableInfos
	multipleTableInfos := args.job.BinlogInfo.MultipleTableInfos
	if len(renameTableInfos) != len(multipleTableInfos) {
		log.Panic("should not happen",
			zap.Int("renameArgsLen", len(renameTableInfos)),
			zap.Int("multipleTableInfosLen", len(multipleTableInfos)),
			zap.String("query", args.job.Query))
	}

	// RenameTableInfos may store normalized lower-case names,
	// while the original query can keep user-provided identifier case.
	// Prefer names parsed from the original query whenever possible.
	// See https://github.com/pingcap/ticdc/pull/2218 for background.
	queryInfos, queryParsed := parseRenameTablesQueryInfos(args.job.Query)
	if queryParsed && len(queryInfos) != len(renameTableInfos) {
		log.Panic("rename tables query info length is inconsistent with args",
			zap.Int("queryInfosLen", len(queryInfos)),
			zap.Int("renameArgsLen", len(renameTableInfos)),
			zap.String("query", args.job.Query))
	}

	// TiDB <= v8.1 may emit empty old table names for RENAME TABLES args.
	// See https://github.com/pingcap/tidb/pull/64421 for the upstream fix.
	if !queryParsed && renameTableInfos[0].OldTableName.O == "" {
		// TODO: return error instead of falling back to args once builder supports error propagation.
		log.Warn("rename tables args miss old table name and query is unavailable, keep args as-is",
			zap.Int("tableCount", len(renameTableInfos)),
			zap.String("query", args.job.Query))
	}

	var querys []string
	for i, info := range renameTableInfos {
		oldSchemaID := info.OldSchemaID
		oldSchemaName := info.OldSchemaName.O
		oldTableName := info.OldTableName.O
		newSchemaName := getSchemaName(args.databaseMap, info.NewSchemaID)
		newTableName := info.NewTableName.O
		if queryParsed {
			queryInfo := queryInfos[i]
			if queryInfo.oldSchemaName != "" {
				oldSchemaName = queryInfo.oldSchemaName
			}
			if queryInfo.oldTableName != "" {
				oldTableName = queryInfo.oldTableName
			}
			if queryInfo.newSchemaName != "" {
				newSchemaName = queryInfo.newSchemaName
			}
			if queryInfo.newTableName != "" {
				newTableName = queryInfo.newTableName
			}
		}

		event.ExtraSchemaIDs = append(event.ExtraSchemaIDs, oldSchemaID)
		event.ExtraSchemaNames = append(event.ExtraSchemaNames, oldSchemaName)
		event.ExtraTableNames = append(event.ExtraTableNames, oldTableName)
		event.SchemaIDs = append(event.SchemaIDs, info.NewSchemaID)
		event.SchemaNames = append(event.SchemaNames, newSchemaName)
		querys = append(querys, fmt.Sprintf("RENAME TABLE %s TO %s;",
			common.QuoteSchema(oldSchemaName, oldTableName),
			common.QuoteSchema(newSchemaName, newTableName)))
	}

	event.Query = strings.Join(querys, "")
	event.MultipleTableInfos = multipleTableInfos
	// we have to reverse MultipleTableInfos to get correct schema name
	// see https://github.com/pingcap/tidb/issues/63710
	//
	// If renaming tables creates cycles, some tables may not be created, and their table IDs may coincide with the latest table.
	// For example: renaming table 'a' to 'common.c', 'b' to 'a', and 'common.c' to 'b' results in table 'c' not being created,
	// with its table ID equal to that of 'b'. This leads to incorrect table info in the function `extractTableInfoFuncForRenameTables`.
	// To avoid this situation, we must use the latest table info and disregard previous entries when encountering duplicate table info.
	// Therefore, we set the table ID of the previous table info to `InvalidTableID` to ensure that each table ID is unique.
	visitTableIDs := make(map[int64]struct{})
	for i := len(event.MultipleTableInfos) - 1; i >= 0; i-- {
		id := event.MultipleTableInfos[i].ID
		if _, ok := visitTableIDs[id]; ok {
			event.MultipleTableInfos[i].ID = InvalidTableID
		} else {
			visitTableIDs[id] = struct{}{}
		}
	}
	return event, nil
}

// buildPersistedDDLEventForCreateTables preserves each upstream CREATE for filtering after replay.
func buildPersistedDDLEventForCreateTables(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.MultipleTableInfos = args.job.BinlogInfo.MultipleTableInfos
	if args.job.Query != "" {
		stmts, err := parseCreateTableQueries(args.job)
		if err != nil {
			return PersistedDDLEvent{}, err
		}
		if len(stmts) != len(event.MultipleTableInfos) {
			return PersistedDDLEvent{}, cerror.ErrTiDBUnexpectedJobMeta.GenWithStack(
				"batch CREATE query count %d does not match table count %d", len(stmts), len(event.MultipleTableInfos))
		}
		event.OriginalQueries = make([]string, 0, len(stmts))
		queries := make([]string, 0, len(stmts))
		for i, stmt := range stmts {
			// TiDB adds separators when it batches independent CREATE jobs.
			query := strings.TrimSpace(stmt.OriginalText())
			event.OriginalQueries = append(event.OriginalQueries, strings.TrimSpace(strings.TrimSuffix(query, ";")))
			query, err = commonEvent.Restore(stmt)
			if err != nil {
				return PersistedDDLEvent{}, cerror.WrapError(cerror.ErrTiDBUnexpectedJobMeta, err)
			}
			if create, ok := stmt.(*ast.CreateTableStmt); ok && create.ReferTable != nil {
				query, _, err = resolveCreateTableLike(args, create, event.MultipleTableInfos[i], query)
				if err != nil {
					return PersistedDDLEvent{}, err
				}
			}
			queries = append(queries, query)
		}
		event.Query = strings.Join(queries, ";")
	}
	return event, nil
}

func buildPersistedDDLEventForAlterTablePartitioning(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.ExtraTableID = event.TableID
	event.TableID = event.TableInfo.ID
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = getTableName(args.tableMap, event.ExtraTableID)
	if event.TableName != event.TableInfo.Name.O {
		log.Panic("table name should not change",
			zap.String("ExtraTableName", event.TableName),
			zap.String("tableName", event.TableInfo.Name.O))
	}
	// prev table may be a normal table or a partition table
	if partitions, ok := args.partitionMap[event.ExtraTableID]; ok {
		for id := range partitions {
			event.PrevPartitions = append(event.PrevPartitions, id)
		}
	}
	return event, nil
}

func buildPersistedDDLEventForRemovePartitioning(args buildPersistedDDLEventFuncArgs) (PersistedDDLEvent, error) {
	event := buildPersistedDDLEventCommon(args)
	event.ExtraTableID = event.TableID
	event.TableID = event.TableInfo.ID
	event.SchemaName = getSchemaName(args.databaseMap, event.SchemaID)
	event.TableName = getTableName(args.tableMap, event.ExtraTableID)
	if event.TableName != event.TableInfo.Name.O {
		log.Panic("table name should not change",
			zap.String("ExtraTableName", event.TableName),
			zap.String("tableName", event.TableInfo.Name.O))
	}
	partitions, ok := args.partitionMap[event.ExtraTableID]
	if !ok {
		log.Panic("table is not a partition table", zap.Int64("tableID", event.ExtraTableID))
	}
	for id := range partitions {
		event.PrevPartitions = append(event.PrevPartitions, id)
	}
	return event, nil
}

// =======
// updateDDLHistoryFunc begin
// =======
func getCreatedIDs(oldIDs []int64, newIDs []int64) []int64 {
	oldIDsMap := make(map[int64]interface{}, len(oldIDs))
	for _, id := range oldIDs {
		oldIDsMap[id] = nil
	}
	createdIDs := make([]int64, 0)
	for _, id := range newIDs {
		if _, ok := oldIDsMap[id]; !ok {
			createdIDs = append(createdIDs, id)
		}
	}
	return createdIDs
}

func getDroppedIDs(oldIDs []int64, newIDs []int64) []int64 {
	return getCreatedIDs(newIDs, oldIDs)
}

func updateDDLHistoryForTableTriggerOnlyDDL(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForSchemaDDL(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	for tableID := range args.databaseMap[args.ddlEvent.SchemaID].Tables {
		if partitionInfo, ok := args.partitionMap[tableID]; ok {
			for partitionID := range partitionInfo {
				args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, partitionID)
			}
		} else {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, tableID)
		}
	}
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForAddDropTable(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	if args.ddlEvent.TableInfo != nil && args.ddlEvent.TableInfo.IsView() {
		return args.tableTriggerDDLHistory
	}
	// Note: for create table, this ddl event will not be sent to table dispatchers by default.
	// adding it to ddl history is just for building table info store.
	if isPartitionTable(args.ddlEvent.TableInfo) {
		// for partition table, we only care the ddl history of physical table ids.
		for _, partitionID := range getAllPartitionIDs(args.ddlEvent.TableInfo) {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, partitionID)
		}
	} else {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.TableID)
	}
	if args.ddlEvent.Type == byte(model.ActionCreateTable) && args.ddlEvent.ExtraTableID != 0 {
		if len(args.ddlEvent.ReferTablePartitionIDs) > 0 {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.ReferTablePartitionIDs...)
		} else {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.ExtraTableID)
		}
	}
	return args.tableTriggerDDLHistory
}

func enrichPersistedDDLEventForReplicationKey(getTableInfo func(int64, uint64) (*common.TableInfo, error), event *PersistedDDLEvent) error {
	if event.TableInfo == nil {
		return nil
	}
	hasKey := common.OriginalHasPKOrNotNullUK(event.TableInfo)
	switch model.ActionType(event.Type) {
	case model.ActionAddIndex:
		if !hasKey {
			return nil
		}
	case model.ActionDropPrimaryKey, model.ActionDropIndex, model.ActionDropColumn:
		if hasKey {
			return nil
		}
	}
	// Column and index DDLs preserve physical IDs. Any partition can supply the
	// pre-DDL schema, since history is indexed by physical rather than logical ID.
	physicalTableID := event.TableID
	if isPartitionTable(event.TableInfo) && len(event.TableInfo.Partition.Definitions) > 0 {
		physicalTableID = event.TableInfo.Partition.Definitions[0].ID
	}
	previous, err := getTableInfo(physicalTableID, event.FinishedTs-1)
	if err != nil {
		return err
	}
	event.TableAcquiredReplicationKey = !previous.HasPKOrNotNullUK && hasKey
	event.TableLostReplicationKey = previous.HasPKOrNotNullUK && !hasKey
	if event.TableLostReplicationKey {
		event.ExtraTableInfo = previous
	}
	return nil
}

func enrichPersistedDDLEventForExchangePartition(getTableInfo func(int64, uint64) (*common.TableInfo, error), event *PersistedDDLEvent) error {
	// ExtraTableInfo is the normal table schema immediately before exchange.
	var err error
	event.ExtraTableInfo, err = getTableInfo(event.TableID, event.FinishedTs-1)
	return err
}

func enrichPersistedDDLEventForDropMaterializedView(getTableInfo func(int64, uint64) (*common.TableInfo, error), event *PersistedDDLEvent) error {
	if !isMaterializedViewTable(event.TableInfo) || len(event.TableInfo.Columns) > 0 {
		return nil
	}

	// Some DROP jobs carry only the table ID. Recover the previous schema so
	// the drop uses the same eligibility rules as the create and the DML feed.
	physicalTableID := event.TableID
	if isPartitionTable(event.TableInfo) {
		physicalTableID = event.TableInfo.Partition.Definitions[0].ID
	}
	previous, err := getTableInfo(physicalTableID, event.FinishedTs-1)
	if err != nil {
		return err
	}
	tableInfo := previous.ToTiDBTableInfo()
	tableInfo.ID = event.TableID
	tableInfo.MaterializedView = event.TableInfo.MaterializedView
	tableInfo.Partition = event.TableInfo.Partition
	event.TableInfo = tableInfo
	return nil
}

func updateDDLHistoryForDropTable(args updateDDLHistoryFuncArgs) []uint64 {
	if isMaterializedViewInternalTable(args.ddlEvent.TableInfo) {
		return updateDDLHistoryForNormalDDLOnSingleTable(args)
	}
	return updateDDLHistoryForAddDropTable(args)
}

func updateDDLHistoryForNormalDDLOnSingleTable(args updateDDLHistoryFuncArgs) []uint64 {
	if args.ddlEvent.TableAcquiredReplicationKey || args.ddlEvent.TableLostReplicationKey {
		args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	}
	if isPartitionTable(args.ddlEvent.TableInfo) {
		for _, partitionID := range getAllPartitionIDs(args.ddlEvent.TableInfo) {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, partitionID)
		}
	} else {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.TableID)
	}
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForTruncateTable(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	if isPartitionTable(args.ddlEvent.TableInfo) {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, getAllPartitionIDs(args.ddlEvent.TableInfo)...)
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.PrevPartitions...)
	} else {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.TableID, args.ddlEvent.ExtraTableID)
	}
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForMViewRefreshOutOfPlaceCutover(args updateDDLHistoryFuncArgs) []uint64 {
	fillMLogReplacementFromLegacyMViewCutoverEvent(args.ddlEvent, args.tableMap)
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	if isPartitionTable(args.ddlEvent.TableInfo) {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, getAllPartitionIDs(args.ddlEvent.TableInfo)...)
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.PrevPartitions...)
	} else {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.TableID, args.ddlEvent.ExtraTableID)
	}
	if args.ddlEvent.OldMLogID != 0 {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.OldMLogID, args.ddlEvent.NewMLogID)
	}
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForAddPartition(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, getAllPartitionIDs(args.ddlEvent.TableInfo)...)
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForDropPartition(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.PrevPartitions...)
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForCreateView(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	for tableID := range args.tableMap {
		if partitionInfo, ok := args.partitionMap[tableID]; ok {
			for id := range partitionInfo {
				args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, id)
			}
		} else {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, tableID)
		}
	}
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForTruncatePartition(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.PrevPartitions...)
	newCreateIDs := getCreatedIDs(args.ddlEvent.PrevPartitions, getAllPartitionIDs(args.ddlEvent.TableInfo))
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, newCreateIDs...)
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForExchangeTablePartition(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	droppedIDs := getDroppedIDs(args.ddlEvent.PrevPartitions, getAllPartitionIDs(args.ddlEvent.TableInfo))
	if len(droppedIDs) != 1 {
		log.Panic("exchange table partition should only drop one partition", zap.Int64s("droppedIDs", droppedIDs))
	}
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, droppedIDs[0], args.ddlEvent.TableID)
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForRenameTables(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	// it won't be send to table dispatchers, just for build version store
	for _, info := range args.ddlEvent.MultipleTableInfos {
		if info.ID == InvalidTableID || info.IsView() {
			continue
		}
		if isPartitionTable(info) {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, getAllPartitionIDs(info)...)
		} else {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, info.ID)
		}
	}
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForCreateTables(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	// it won't be send to table dispatchers, just for build version store
	for _, info := range args.ddlEvent.MultipleTableInfos {
		if isPartitionTable(info) {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, getAllPartitionIDs(info)...)
		} else {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, info.ID)
		}
	}
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForReorganizePartition(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.PrevPartitions...)
	newCreateIDs := getCreatedIDs(args.ddlEvent.PrevPartitions, getAllPartitionIDs(args.ddlEvent.TableInfo))
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, newCreateIDs...)
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForAlterTablePartitioning(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	// TODO: is it possible that partition table does not have partition?
	if len(args.ddlEvent.PrevPartitions) > 0 {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.PrevPartitions...)
	} else {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.ExtraTableID)
	}
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, getAllPartitionIDs(args.ddlEvent.TableInfo)...)
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForRemovePartitioning(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.PrevPartitions...)
	args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.TableID)
	return args.tableTriggerDDLHistory
}

func updateDDLHistoryForAlterTableTTL(args updateDDLHistoryFuncArgs) []uint64 {
	if isPartitionTable(args.ddlEvent.TableInfo) {
		for _, partitionID := range getAllPartitionIDs(args.ddlEvent.TableInfo) {
			args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, partitionID)
		}
	} else {
		args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, args.ddlEvent.TableID)
	}
	return args.tableTriggerDDLHistory
}

func updateFullTableInfoIgnore(args updateFullTableInfoFuncArgs) {}

func updateFullTableInfoForCreateView(args updateFullTableInfoFuncArgs) {
	// View definitions are carried by DDL events. Remove the replaced snapshot entry.
	delete(args.tableInfoMap, args.event.ExtraTableID)
}

func updateFullTableInfoForDropSchema(args updateFullTableInfoFuncArgs) {
	for tableID := range args.databaseMap[args.event.SchemaID].Tables {
		delete(args.tableInfoMap, tableID)
	}
}

func updateFullTableInfoForSingleTableDDL(args updateFullTableInfoFuncArgs) {
	args.tableInfoMap[args.event.TableID] = args.event.TableInfo
}

func updateFullTableInfoForDropTable(args updateFullTableInfoFuncArgs) {
	delete(args.tableInfoMap, args.event.TableID)
}

func updateFullTableInfoForTruncateTable(args updateFullTableInfoFuncArgs) {
	delete(args.tableInfoMap, args.event.TableID)
	args.tableInfoMap[args.event.ExtraTableID] = args.event.TableInfo
}

func updateFullTableInfoForPartitioningDDL(args updateFullTableInfoFuncArgs) {
	delete(args.tableInfoMap, args.event.ExtraTableID)
	args.tableInfoMap[args.event.TableID] = args.event.TableInfo
}

func updateFullTableInfoForMViewRefreshOutOfPlaceCutover(args updateFullTableInfoFuncArgs) {
	fillMLogReplacementFromLegacyMViewCutoverFullTableInfo(args.event, args.tableInfoMap)
	updateFullTableInfoForTruncateTable(args)
	if args.event.OldMLogID == 0 {
		return
	}

	oldMLogInfo, ok := args.tableInfoMap[args.event.OldMLogID]
	if !ok || !isMaterializedViewLogTable(oldMLogInfo) {
		log.Panic("old materialized view log table info not found for materialized view cutover",
			zap.Int64("oldMLogID", args.event.OldMLogID),
			zap.Int64("newMLogID", args.event.NewMLogID))
	}
	newMLogInfo := oldMLogInfo.Clone()
	newMLogInfo.ID = args.event.NewMLogID
	newMLogInfo.Name = ast.NewCIStr(args.event.MLogTableName)
	newMLogInfo.MaterializedViewLog.BaseTableID = args.event.ExtraTableID
	delete(args.tableInfoMap, args.event.OldMLogID)
	args.tableInfoMap[args.event.NewMLogID] = newMLogInfo
}

func updateFullTableInfoForExchangeTablePartition(args updateFullTableInfoFuncArgs) {
	physicalIDs := getAllPartitionIDs(args.event.TableInfo)
	droppedIDs := getDroppedIDs(args.event.PrevPartitions, physicalIDs)
	if len(droppedIDs) != 1 {
		log.Panic("exchange table partition should only drop one partition",
			zap.Int64s("droppedIDs", droppedIDs))
	}
	// set new normal table info
	targetPartitionID := droppedIDs[0]
	normalTableID := args.event.TableID
	normalTableInfo := args.tableInfoMap[normalTableID]
	normalTableInfo.ID = targetPartitionID
	args.tableInfoMap[targetPartitionID] = normalTableInfo
	delete(args.tableInfoMap, normalTableID)
	// update partition table info
	partitionTableID := args.event.ExtraTableID
	args.tableInfoMap[partitionTableID] = args.event.TableInfo
}

func updateFullTableInfoForMultiTablesDDL(args updateFullTableInfoFuncArgs) {
	if args.event.MultipleTableInfos == nil {
		log.Panic("multiple table infos should not be nil")
	}
	for _, info := range args.event.MultipleTableInfos {
		args.tableInfoMap[info.ID] = info
	}
}

func updateFullTableInfoForRecoverSchema(args updateFullTableInfoFuncArgs) {
	if len(args.event.MultipleTableInfos) == 0 {
		return
	}
	updateFullTableInfoForMultiTablesDDL(args)
}

// =======
// updateDatabaseInfoAndTableInfoFunc begin
// =======
func updateSchemaMetadataForCreateSchema(args updateSchemaMetadataFuncArgs) {
	args.databaseMap[args.event.SchemaID] = &BasicDatabaseInfo{
		Name:   args.event.SchemaName,
		Tables: make(map[int64]bool),
	}
}

func updateSchemaMetadataForDropSchema(args updateSchemaMetadataFuncArgs) {
	schemaID := args.event.SchemaID
	for tableID := range args.databaseMap[schemaID].Tables {
		delete(args.tableMap, tableID)
		delete(args.partitionMap, tableID)
	}
	delete(args.databaseMap, schemaID)
}

func updateSchemaMetadataForNewTableDDL(args updateSchemaMetadataFuncArgs) {
	tableID := args.event.TableID
	schemaID := args.event.SchemaID
	args.addTableToDB(tableID, schemaID)
	args.tableMap[tableID] = &BasicTableInfo{
		SchemaID:                 schemaID,
		Name:                     args.event.TableInfo.Name.O,
		IsMaterializedView:       isMaterializedViewTable(args.event.TableInfo),
		IsMaterializedViewLog:    isMaterializedViewLogTable(args.event.TableInfo),
		IsMaterializedViewShadow: args.event.TableInfo.MaterializedViewShadow != nil,
	}
	if isPartitionTable(args.event.TableInfo) {
		partitionInfo := make(BasicPartitionInfo)
		partitionInfo.AddPartitionIDs(getAllPartitionIDs(args.event.TableInfo)...)
		args.partitionMap[tableID] = partitionInfo
	}
}

func updateSchemaMetadataForDropTable(args updateSchemaMetadataFuncArgs) {
	tableID := args.event.TableID
	schemaID := args.event.SchemaID
	args.removeTableFromDB(tableID, schemaID)
	delete(args.tableMap, tableID)
	if isPartitionTable(args.event.TableInfo) {
		delete(args.partitionMap, tableID)
	}
}

func updateSchemaMetadataIgnore(args updateSchemaMetadataFuncArgs) {}

func updateSchemaMetadataForCreateView(args updateSchemaMetadataFuncArgs) {
	if args.event.ExtraTableID != 0 {
		args.removeTableFromDB(args.event.ExtraTableID, args.event.SchemaID)
		delete(args.tableMap, args.event.ExtraTableID)
	}
}

func updateSchemaMetadataForTruncateTable(args updateSchemaMetadataFuncArgs) {
	oldTableID := args.event.TableID
	newTableID := args.event.ExtraTableID
	schemaID := args.event.SchemaID
	args.removeTableFromDB(oldTableID, schemaID)
	delete(args.tableMap, oldTableID)
	args.addTableToDB(newTableID, schemaID)
	args.tableMap[newTableID] = &BasicTableInfo{
		SchemaID:              schemaID,
		Name:                  args.event.TableInfo.Name.O,
		IsMaterializedView:    isMaterializedViewTable(args.event.TableInfo),
		IsMaterializedViewLog: isMaterializedViewLogTable(args.event.TableInfo),
	}
	if isPartitionTable(args.event.TableInfo) {
		delete(args.partitionMap, oldTableID)
		partitionInfo := make(BasicPartitionInfo)
		partitionInfo.AddPartitionIDs(getAllPartitionIDs(args.event.TableInfo)...)
		args.partitionMap[newTableID] = partitionInfo
	}
}

func updateSchemaMetadataForMViewRefreshOutOfPlaceCutover(args updateSchemaMetadataFuncArgs) {
	fillMLogReplacementFromLegacyMViewCutoverEvent(args.event, args.tableMap)
	updateSchemaMetadataForTruncateTable(args)
	if args.event.OldMLogID == 0 {
		return
	}

	oldMLogInfo, ok := args.tableMap[args.event.OldMLogID]
	if !ok || !isMaterializedViewLogBasicTable(oldMLogInfo) {
		log.Panic("old materialized view log metadata not found for materialized view cutover",
			zap.Int64("oldMLogID", args.event.OldMLogID),
			zap.Int64("newMLogID", args.event.NewMLogID))
	}
	args.removeTableFromDB(args.event.OldMLogID, args.event.SchemaID)
	delete(args.tableMap, args.event.OldMLogID)
	args.addTableToDB(args.event.NewMLogID, args.event.SchemaID)
	args.tableMap[args.event.NewMLogID] = &BasicTableInfo{
		SchemaID:              args.event.SchemaID,
		Name:                  args.event.MLogTableName,
		IsMaterializedViewLog: true,
	}
}

func updateSchemaMetadataForRenameTable(args updateSchemaMetadataFuncArgs) {
	// Incrementally created views are absent from tableMap. Views loaded from
	// a snapshot still need their existing metadata updated.
	if args.event.TableInfo != nil && args.event.TableInfo.IsView() && args.tableMap[args.event.TableID] == nil {
		return
	}
	if filter.IsSysSchema(args.event.ExtraSchemaName) {
		// The old table was filtered out. Register its metadata in the new schema.
		updateSchemaMetadataForNewTableDDL(args)
		return
	}
	tableID := args.event.TableID
	if args.event.ExtraSchemaID != args.event.SchemaID {
		args.tableMap[tableID].SchemaID = args.event.SchemaID
		args.removeTableFromDB(tableID, args.event.ExtraSchemaID)
		args.addTableToDB(tableID, args.event.SchemaID)
	}
	args.tableMap[tableID].Name = args.event.TableName
}

func updateSchemaMetadataForAddPartition(args updateSchemaMetadataFuncArgs) {
	newCreatedIDs := getCreatedIDs(args.event.PrevPartitions, getAllPartitionIDs(args.event.TableInfo))
	for _, id := range newCreatedIDs {
		args.partitionMap[args.event.TableID][id] = nil
	}
}

func updateSchemaMetadataForDropPartition(args updateSchemaMetadataFuncArgs) {
	droppedIDs := getDroppedIDs(args.event.PrevPartitions, getAllPartitionIDs(args.event.TableInfo))
	for _, id := range droppedIDs {
		delete(args.partitionMap[args.event.TableID], id)
	}
}

func updateSchemaMetadataForTruncateTablePartition(args updateSchemaMetadataFuncArgs) {
	tableID := args.event.TableID
	physicalIDs := getAllPartitionIDs(args.event.TableInfo)
	droppedIDs := getDroppedIDs(args.event.PrevPartitions, physicalIDs)
	for _, id := range droppedIDs {
		delete(args.partitionMap[tableID], id)
	}
	newCreatedIDs := getCreatedIDs(args.event.PrevPartitions, physicalIDs)
	for _, id := range newCreatedIDs {
		args.partitionMap[tableID][id] = nil
	}
}

func updateSchemaMetadataForExchangeTablePartition(args updateSchemaMetadataFuncArgs) {
	physicalIDs := getAllPartitionIDs(args.event.TableInfo)
	droppedIDs := getDroppedIDs(args.event.PrevPartitions, physicalIDs)
	if len(droppedIDs) != 1 {
		log.Panic("exchange table partition should only drop one partition",
			zap.Int64s("droppedIDs", droppedIDs))
	}
	normalTableID := args.event.TableID
	normalSchemaID := args.event.SchemaID
	normalTableName := getTableName(args.tableMap, normalTableID)
	partitionTableID := args.event.ExtraTableID
	targetPartitionID := droppedIDs[0]
	args.removeTableFromDB(normalTableID, normalSchemaID)
	delete(args.tableMap, normalTableID)
	args.addTableToDB(targetPartitionID, normalSchemaID)
	args.tableMap[targetPartitionID] = &BasicTableInfo{
		SchemaID: normalSchemaID,
		Name:     normalTableName,
	}
	delete(args.partitionMap[partitionTableID], targetPartitionID)
	args.partitionMap[partitionTableID][normalTableID] = nil
}

func updateSchemaMetadataForRenameTables(args updateSchemaMetadataFuncArgs) {
	if args.event.MultipleTableInfos == nil {
		log.Panic("multiple table infos should not be nil")
	}
	for i, info := range args.event.MultipleTableInfos {
		if info.ID == InvalidTableID {
			continue
		}
		if info.IsView() && args.tableMap[info.ID] == nil {
			continue
		}
		if filter.IsSysSchema(args.event.ExtraSchemaNames[i]) {
			newTableArgs := args
			newTableArgs.event = &PersistedDDLEvent{
				SchemaID:  args.event.SchemaIDs[i],
				TableID:   info.ID,
				TableInfo: info,
			}
			updateSchemaMetadataForNewTableDDL(newTableArgs)
			continue
		}
		if args.event.ExtraSchemaIDs[i] != args.event.SchemaIDs[i] {
			args.tableMap[info.ID].SchemaID = args.event.SchemaIDs[i]
			args.removeTableFromDB(info.ID, args.event.ExtraSchemaIDs[i])
			args.addTableToDB(info.ID, args.event.SchemaIDs[i])
		}
		args.tableMap[info.ID].Name = info.Name.O
	}
}

func updateSchemaMetadataForCreateTables(args updateSchemaMetadataFuncArgs) {
	if args.event.MultipleTableInfos == nil {
		log.Panic("multiple table infos should not be nil")
	}
	for _, info := range args.event.MultipleTableInfos {
		args.addTableToDB(info.ID, args.event.SchemaID)
		args.tableMap[info.ID] = &BasicTableInfo{
			SchemaID:                 args.event.SchemaID,
			Name:                     info.Name.O,
			IsMaterializedView:       isMaterializedViewTable(info),
			IsMaterializedViewLog:    isMaterializedViewLogTable(info),
			IsMaterializedViewShadow: info.MaterializedViewShadow != nil,
		}
		if isPartitionTable(info) {
			partitionInfo := make(BasicPartitionInfo)
			partitionInfo.AddPartitionIDs(getAllPartitionIDs(info)...)
			args.partitionMap[info.ID] = partitionInfo
		}
	}
}

func updateSchemaMetadataForRecoverSchema(args updateSchemaMetadataFuncArgs) {
	schemaID := args.event.SchemaID
	args.databaseMap[schemaID] = &BasicDatabaseInfo{
		Name:   args.event.SchemaName,
		Tables: make(map[int64]bool),
	}
	if len(args.event.MultipleTableInfos) == 0 {
		return
	}
	updateSchemaMetadataForCreateTables(args)
}

func updateSchemaMetadataForReorganizePartition(args updateSchemaMetadataFuncArgs) {
	tableID := args.event.TableID
	physicalIDs := getAllPartitionIDs(args.event.TableInfo)
	droppedIDs := getDroppedIDs(args.event.PrevPartitions, physicalIDs)
	args.partitionMap[tableID].RemovePartitionIDs(droppedIDs...)
	newCreatedIDs := getCreatedIDs(args.event.PrevPartitions, physicalIDs)
	args.partitionMap[tableID].AddPartitionIDs(newCreatedIDs...)
}

func updateSchemaMetadataForAlterTablePartitioning(args updateSchemaMetadataFuncArgs) {
	// drop old table and its partitions(if old table is a partition table)
	oldTableID := args.event.ExtraTableID
	schemaID := args.event.SchemaID
	args.removeTableFromDB(oldTableID, schemaID)
	delete(args.tableMap, oldTableID)
	delete(args.partitionMap, oldTableID)
	// add new normal table
	newTableID := args.event.TableID
	args.addTableToDB(newTableID, schemaID)
	args.tableMap[newTableID] = &BasicTableInfo{
		SchemaID: args.event.SchemaID,
		Name:     args.event.TableName,
	}
	args.partitionMap[newTableID] = make(BasicPartitionInfo)
	args.partitionMap[newTableID].AddPartitionIDs(getAllPartitionIDs(args.event.TableInfo)...)
}

func updateSchemaMetadataForRemovePartitioning(args updateSchemaMetadataFuncArgs) {
	// drop old partition table and its partitions
	oldTableID := args.event.ExtraTableID
	schemaID := args.event.SchemaID
	args.removeTableFromDB(oldTableID, schemaID)
	delete(args.tableMap, oldTableID)
	delete(args.partitionMap, oldTableID)
	// add new normal table
	newTableID := args.event.TableID
	args.addTableToDB(newTableID, schemaID)
	args.tableMap[newTableID] = &BasicTableInfo{
		SchemaID: args.event.SchemaID,
		Name:     args.event.TableName,
	}
}

// =======
// iterateEventTablesFunc begin
// =======

func iterateEventTablesIgnore(_ iterateEventTablesFuncArgs) {}

func iterateEventTablesForDropSchema(args iterateEventTablesFuncArgs) {
	for tableID := range args.databaseMap[args.event.SchemaID].Tables {
		if partitionInfo, ok := args.partitionMap[tableID]; ok {
			for partitionID := range partitionInfo {
				args.apply(partitionID)
			}
		} else {
			args.apply(tableID)
		}
	}
}

func iterateEventTablesForSingleTableDDL(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	if event.TableInfo != nil && event.TableInfo.IsView() {
		return
	}
	if isPartitionTable(event.TableInfo) {
		apply(getAllPartitionIDs(event.TableInfo)...)
	} else {
		apply(event.TableID)
	}
}

func iterateEventTablesForTruncateTable(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	if isPartitionTable(event.TableInfo) {
		apply(event.PrevPartitions...)
		apply(getAllPartitionIDs(event.TableInfo)...)
	} else {
		apply(event.ExtraTableID, event.TableID)
	}
}

func iterateEventTablesForMViewRefreshOutOfPlaceCutover(args iterateEventTablesFuncArgs) {
	iterateEventTablesForTruncateTable(args)
	event := args.event
	if event.OldMLogID != 0 {
		args.apply(event.OldMLogID, event.NewMLogID)
	}
}

func iterateEventTablesForAddPartition(args iterateEventTablesFuncArgs) {
	args.apply(getAllPartitionIDs(args.event.TableInfo)...)
}

func iterateEventTablesForDropPartition(args iterateEventTablesFuncArgs) {
	args.apply(args.event.PrevPartitions...)
}

func iterateEventTablesForTruncatePartition(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	physicalIDs := getAllPartitionIDs(event.TableInfo)
	apply(event.PrevPartitions...)
	newCreatedIDs := getCreatedIDs(event.PrevPartitions, physicalIDs)
	apply(newCreatedIDs...)
}

func iterateEventTablesForExchangeTablePartition(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	physicalIDs := getAllPartitionIDs(event.TableInfo)
	droppedIDs := getDroppedIDs(event.PrevPartitions, physicalIDs)
	if len(droppedIDs) != 1 {
		log.Panic("exchange table partition should only drop one partition",
			zap.Int64s("droppedIDs", droppedIDs))
	}
	targetPartitionID := droppedIDs[0]
	apply(targetPartitionID, event.TableID)
}

func iterateEventTablesForRenameTables(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	for _, info := range event.MultipleTableInfos {
		if info.ID == InvalidTableID || info.IsView() {
			continue
		}
		if isPartitionTable(info) {
			apply(getAllPartitionIDs(info)...)
		} else {
			apply(info.ID)
		}
	}
}

func iterateEventTablesForCreateTables(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	for _, info := range event.MultipleTableInfos {
		if info.IsView() {
			continue
		}
		if isPartitionTable(info) {
			apply(getAllPartitionIDs(info)...)
		} else {
			apply(info.ID)
		}
	}
}

func iterateEventTablesForReorganizePartition(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	physicalIDs := getAllPartitionIDs(event.TableInfo)
	apply(event.PrevPartitions...)
	newCreatedIDs := getCreatedIDs(event.PrevPartitions, physicalIDs)
	apply(newCreatedIDs...)
}

func iterateEventTablesForAlterTablePartitioning(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	if len(event.PrevPartitions) > 0 {
		apply(event.PrevPartitions...)
	} else {
		apply(event.ExtraTableID)
	}
	apply(getAllPartitionIDs(event.TableInfo)...)
}

func iterateEventTablesForRemovePartitioning(args iterateEventTablesFuncArgs) {
	event, apply := args.event, args.apply
	apply(event.PrevPartitions...)
	apply(event.TableID)
}

// =======
// extractTableInfoFunc begin
// =======

func extractTableInfoFuncForSingleTableDDL(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	if isPartitionTable(event.TableInfo) {
		for _, partitionID := range getAllPartitionIDs(event.TableInfo) {
			if tableID == partitionID {
				return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
			}
		}
	} else {
		if tableID == event.TableID {
			return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
		}
	}

	// The DDL "CREATE TABLE ... LIKE ..." may be added to the ddl history of the referenced table
	// (or its physical partition IDs) to ensure those tables are blocked while this DDL is executing.
	// It does not change the schema of the referenced table itself, so we should ignore it when
	// building the table info store for the referenced table.
	if event.Type == byte(model.ActionCreateTable) && event.ExtraTableID != 0 {
		if tableID == event.ExtraTableID {
			return nil, false
		}
		for _, id := range event.ReferTablePartitionIDs {
			if tableID == id {
				return nil, false
			}
		}
	}
	log.Panic("should not reach here",
		zap.Any("type", event.Type),
		zap.String("query", event.Query),
		zap.Int64("tableID", tableID))
	return nil, false
}

func extractTableInfoFuncForExchangeTablePartition(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	if tableID == event.TableID {
		// old normal table id, return the table info of the partition table
		return common.WrapTableInfo(event.ExtraSchemaName, event.TableInfo), false
	}
	physicalIDs := getAllPartitionIDs(event.TableInfo)
	droppedIDs := getDroppedIDs(event.PrevPartitions, physicalIDs)
	if len(droppedIDs) != 1 {
		log.Panic("exchange table partition should only drop one partition",
			zap.Int64s("droppedIDs", droppedIDs))
	}
	if tableID != droppedIDs[0] {
		log.Panic("should not reach here", zap.Int64("tableID", tableID), zap.Int64("expectedPartitionID", droppedIDs[0]))
	}
	if event.ExtraTableInfo == nil {
		log.Panic("cannot find extra table info", zap.Int64("tableID", tableID))
	}
	// old partition id, return the table info of the normal table
	columnSchema := event.ExtraTableInfo.ShadowCopyColumnSchema()
	tableInfo := common.NewTableInfo(
		event.SchemaName,
		ast.NewCIStr(event.TableName).O,
		tableID,
		false,
		columnSchema,
		event.TableInfo,
	)
	return tableInfo, false
}

func extractTableInfoFuncIgnore(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	return nil, false
}

func extractTableInfoFuncForDropSchema(_ *PersistedDDLEvent, _ int64) (*common.TableInfo, bool) {
	// Drop-schema events are only added to the DDL history of physical tables in
	// the dropped schema, so reaching this extractor means this table was deleted.
	return nil, true
}

func extractTableInfoFuncForDropTable(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	if isPartitionTable(event.TableInfo) {
		for _, partitionID := range getAllPartitionIDs(event.TableInfo) {
			if tableID == partitionID {
				return nil, true
			}
		}
	} else {
		if event.TableID == tableID {
			return nil, true
		}
	}
	log.Panic("should not reach here",
		zap.Bool("isPartitionTable", isPartitionTable(event.TableInfo)),
		zap.Int64("eventTableID", event.TableID),
		zap.Int64("tableID", tableID))
	return nil, false
}

func extractTableInfoFuncForTruncateTable(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	if isPartitionTable(event.TableInfo) {
		for _, partitionID := range getAllPartitionIDs(event.TableInfo) {
			if tableID == partitionID {
				return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
			}
		}
		return nil, true
	}
	if tableID == event.ExtraTableID {
		return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
	}
	if tableID == event.TableID {
		return nil, true
	}
	log.Panic("should not reach here", zap.Int64("tableID", tableID))
	return nil, false
}

func extractTableInfoFuncForMViewRefreshOutOfPlaceCutover(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	newMLogID, mlogTableName := getMLogReplacementFromMViewCutoverEvent(event)
	if isMLogIDInMViewCutoverEvent(event, tableID) {
		if tableID != newMLogID {
			return nil, true
		}
		return common.WrapTableInfo(event.SchemaName, &model.TableInfo{
			ID:   newMLogID,
			Name: ast.NewCIStr(mlogTableName),
			MaterializedViewLog: &model.MaterializedViewLogInfo{
				BaseTableID: event.ExtraTableID,
			},
		}), false
	}
	return extractTableInfoFuncForTruncateTable(event, tableID)
}

func extractTableInfoFuncForAddPartition(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	if slices.Contains(getAllPartitionIDs(event.TableInfo), tableID) {
		return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
	}
	return nil, false
}

func extractTableInfoFuncForDropPartition(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	physicalIDs := getAllPartitionIDs(event.TableInfo)
	droppedIDs := getDroppedIDs(event.PrevPartitions, physicalIDs)
	for _, partition := range droppedIDs {
		if tableID == partition {
			return nil, true
		}
	}
	if slices.Contains(physicalIDs, tableID) {
		return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
	}
	return nil, false
}

func extractTableInfoFuncForTruncateAndReorganizePartition(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	physicalIDs := getAllPartitionIDs(event.TableInfo)
	droppedIDs := getDroppedIDs(event.PrevPartitions, physicalIDs)
	for _, partition := range droppedIDs {
		if tableID == partition {
			return nil, true
		}
	}
	if slices.Contains(physicalIDs, tableID) {
		return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
	}
	return nil, false
}

func extractTableInfoFuncForRenameTables(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	for i, tableInfo := range event.MultipleTableInfos {
		if tableInfo.ID == InvalidTableID {
			continue
		}
		if isPartitionTable(tableInfo) {
			for _, partitionID := range getAllPartitionIDs(tableInfo) {
				if tableID == partitionID {
					return common.WrapTableInfo(event.SchemaNames[i], tableInfo), false
				}
			}
		} else {
			if tableID == tableInfo.ID {
				return common.WrapTableInfo(event.SchemaNames[i], tableInfo), false
			}
		}
	}
	log.Panic("should not reach here", zap.Int64("tableID", tableID))
	return nil, false
}

func extractTableInfoFuncForCreateTables(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	for _, tableInfo := range event.MultipleTableInfos {
		if isPartitionTable(tableInfo) {
			for _, partitionID := range getAllPartitionIDs(tableInfo) {
				if tableID == partitionID {
					return common.WrapTableInfo(event.SchemaName, tableInfo), false
				}
			}
		} else {
			if tableID == tableInfo.ID {
				return common.WrapTableInfo(event.SchemaName, tableInfo), false
			}
		}
	}
	log.Panic("should not reach here", zap.Int64("tableID", tableID))
	return nil, false
}

func extractTableInfoFuncForAlterTablePartitioning(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	if len(event.PrevPartitions) > 0 {
		for _, partitionID := range event.PrevPartitions {
			if tableID == partitionID {
				return nil, true
			}
		}
	} else {
		if tableID == event.ExtraTableID {
			return nil, true
		}
	}
	for _, partitionID := range getAllPartitionIDs(event.TableInfo) {
		if tableID == partitionID {
			return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
		}
	}
	log.Panic("should not reach here", zap.Int64("tableID", tableID))
	return nil, false
}

func extractTableInfoFuncForRemovePartitioning(event *PersistedDDLEvent, tableID int64) (*common.TableInfo, bool) {
	if event.TableID == tableID {
		return common.WrapTableInfo(event.SchemaName, event.TableInfo), false
	}
	for _, partitionID := range event.PrevPartitions {
		if tableID == partitionID {
			return nil, true
		}
	}
	log.Panic("should not reach here", zap.Int64("tableID", tableID))
	return nil, false
}

// =======
// buildDDLEvent begin
// =======

func buildDDLEventCommon(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tiDBOnly bool) (commonEvent.DDLEvent, bool, error) {
	tableID := int64(0)
	if rawEvent.TableInfo != nil {
		tableID = rawEvent.TableInfo.ID
	}
	return buildDDLEventCommonWithTableID(rawEvent, tableID, tableFilter, tiDBOnly)
}

func buildDDLEventCommonWithTableID(rawEvent *PersistedDDLEvent, tableID int64, tableFilter filter.Filter, tiDBOnly bool) (commonEvent.DDLEvent, bool, error) {
	var wrapTableInfo *common.TableInfo
	// Note: not all ddl types will respect the `filtered` result: create tables, rename tables, rename table, exchange table partition.
	filtered, notSync := false, false
	var err error
	if tableFilter != nil {
		filterTableInfo := rawEvent.TableInfo
		if rawEvent.TableLostReplicationKey {
			// Use the previously replicated schema to admit the removal event.
			// The resulting DDLEvent must still carry the post-DDL schema and SQL.
			filterTableInfo = rawEvent.ExtraTableInfo.ToTiDBTableInfo()
		}
		filtered, notSync, err = filterDDL(
			tableFilter,
			rawEvent.SchemaName,
			rawEvent.TableName,
			rawEvent.queryForFilter(),
			model.ActionType(rawEvent.Type),
			filterTableInfo,
			rawEvent.StartTs,
		)
		if err != nil {
			return commonEvent.DDLEvent{}, false, err
		}
		if rawEvent.ExtraSchemaName != "" && rawEvent.ExtraTableName != "" {
			filteredByExtraTable, notSyncByExtraTable := false, false
			filteredByExtraTable, notSyncByExtraTable, err = filterDDL(
				tableFilter,
				rawEvent.ExtraSchemaName,
				rawEvent.ExtraTableName,
				rawEvent.queryForFilter(),
				model.ActionType(rawEvent.Type),
				rawEvent.TableInfo,
				rawEvent.StartTs,
			)
			if err != nil {
				return commonEvent.DDLEvent{}, false, err
			}
			filtered = filtered && filteredByExtraTable
			notSync = notSync || notSyncByExtraTable
		}
	}

	if filtered {
		log.Info("discard DDL by filter(ShouldDiscardDDL)",
			zap.String("schema", rawEvent.SchemaName),
			zap.String("extraSchema", rawEvent.ExtraSchemaName),
			zap.String("table", rawEvent.TableName),
			zap.String("extraTable", rawEvent.ExtraTableName),
			zap.String("query", rawEvent.Query),
			zap.Any("ddlType", model.ActionType(rawEvent.Type)),
			zap.Uint64("startTs", rawEvent.StartTs),
		)
	}
	if notSync {
		log.Info("ignore DDL by event filter(ShouldIgnoreDDL), it will be skipped in dispatcher",
			zap.String("schema", rawEvent.SchemaName),
			zap.String("extraSchema", rawEvent.ExtraSchemaName),
			zap.String("table", rawEvent.TableName),
			zap.String("extraTable", rawEvent.ExtraTableName),
			zap.String("query", rawEvent.Query),
			zap.String("queryForFilter", rawEvent.queryForFilter()),
			zap.Any("ddlType", model.ActionType(rawEvent.Type)),
			zap.Uint64("startTs", rawEvent.StartTs),
		)
	}

	if rawEvent.TableInfo != nil {
		wrapTableInfo = common.WrapTableInfoWithTableID(rawEvent.SchemaName, rawEvent.TableInfo, tableID)
	}

	return commonEvent.DDLEvent{
		Version: commonEvent.DDLEventVersion1, // Must set version explicitly
		Type:    rawEvent.Type,
		// TODO: whether the following four fields are needed
		SchemaID:   rawEvent.SchemaID,
		SchemaName: rawEvent.SchemaName,
		TableName:  rawEvent.TableName,

		Query:      rawEvent.Query,
		TableInfo:  wrapTableInfo,
		StartTs:    rawEvent.StartTs,
		FinishedTs: rawEvent.FinishedTs,
		TiDBOnly:   tiDBOnly,
		BDRMode:    rawEvent.BDRRole,

		NotSync:  notSync,
		IndexIDs: rawEvent.IndexIDs,
	}, !filtered, nil
}

func buildDDLEventIgnore(*PersistedDDLEvent, filter.Filter, int64) (commonEvent.DDLEvent, bool, error) {
	return commonEvent.DDLEvent{}, false, nil
}

func isMaterializedViewLogTable(tableInfo *model.TableInfo) bool {
	return tableInfo != nil && tableInfo.MaterializedViewLog != nil
}

func isMaterializedViewInternalTable(tableInfo *model.TableInfo) bool {
	return tableInfo != nil && (tableInfo.MaterializedViewLog != nil || tableInfo.MaterializedViewShadow != nil)
}

func isMaterializedViewTable(tableInfo *model.TableInfo) bool {
	return tableInfo != nil && tableInfo.MaterializedView != nil
}

func isMaterializedViewBasicTable(tableInfo *BasicTableInfo) bool {
	return tableInfo != nil && tableInfo.IsMaterializedView
}

func isMaterializedViewLogBasicTable(tableInfo *BasicTableInfo) bool {
	return tableInfo != nil && tableInfo.IsMaterializedViewLog
}

// filterDDL returns whether to discard a table's DDL or skip its SQL downstream.
func filterDDL(tableFilter filter.Filter, schema, table, query string, ddlType model.ActionType, tableInfo *model.TableInfo, startTs uint64) (bool, bool, error) {
	filtered, notSync := false, false
	if tableFilter != nil {
		filtered = tableFilter.ShouldDiscardDDL(schema, table, ddlType, common.WrapTableInfo(schema, tableInfo))
	}
	if !filtered {
		// If the DDL is not filtered, we need to check whether the DDL should be synced to downstream.
		// For example, if a `TRUNCATE TABLE` DDL is filtered by event filter,
		// and we don't need to sync it to downstream, but the DML events of the new truncated table
		// should be sent to downstream.
		// So we should send the `TRUNCATE TABLE` DDL event to table trigger,
		// to ensure the new truncated table can be handled correctly.
		if tableFilter != nil {
			var err error
			// The core of whether `NotSync` is set to true is whether the DML events should be sent to downstream.
			// If the table is filtered, we don't need to send the DML events to downstream.
			// So we can just ignore the `TRUNCATE TABLE` DDL in here.
			// Thus, we set `NotSync` to true.
			// If the table is not filtered, we should send the DML events to downstream.
			// So we set `NotSync` to false, and this corresponding DDL can be applied to log service.
			notSync, err = tableFilter.ShouldIgnoreDDL(schema, table, query, ddlType, startTs)
			if err != nil {
				return false, false, err
			}
		}
	}
	return filtered, notSync, nil
}

func buildDDLEventForCreateSchema(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      []int64{common.DDLSpanTableID},
	}
	return ddlEvent, true, err
}

func buildDDLEventForRecoverSchema(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, _ int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}

	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      []int64{common.DDLSpanTableID},
	}
	ddlEvent.NeedAddedTables = make([]commonEvent.Table, 0)
	ddlEvent.MultipleTableInfos = make([]*common.TableInfo, 0, len(rawEvent.MultipleTableInfos))
	ddlEvent.TableNameChange = &commonEvent.TableNameChange{}
	for _, tableInfo := range rawEvent.MultipleTableInfos {
		if isMaterializedViewInternalTable(tableInfo) {
			continue
		}
		filtered, notSync, err := filterDDL(
			tableFilter, rawEvent.SchemaName, tableInfo.Name.O, rawEvent.queryForFilter(),
			model.ActionType(rawEvent.Type), tableInfo, rawEvent.StartTs)
		if err != nil {
			return commonEvent.DDLEvent{}, false, err
		}
		if filtered {
			continue
		}
		if tableInfo.IsView() {
			if !notSync {
				ddlEvent.MultipleTableInfos = append(ddlEvent.MultipleTableInfos, common.WrapTableInfo(rawEvent.SchemaName, tableInfo))
			}
			continue
		}
		if isPartitionTable(tableInfo) {
			for _, partitionID := range getAllPartitionIDs(tableInfo) {
				ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
					SchemaID:  rawEvent.SchemaID,
					TableID:   partitionID,
					Splitable: isSplitable(tableInfo),
				})
			}
		} else {
			ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
				SchemaID:  rawEvent.SchemaID,
				TableID:   tableInfo.ID,
				Splitable: isSplitable(tableInfo),
			})
		}
		ddlEvent.TableNameChange.AddName = append(ddlEvent.TableNameChange.AddName, commonEvent.SchemaTableName{
			SchemaName: rawEvent.SchemaName,
			TableName:  tableInfo.Name.O,
		})
		if !notSync {
			ddlEvent.MultipleTableInfos = append(ddlEvent.MultipleTableInfos, common.WrapTableInfo(rawEvent.SchemaName, tableInfo))
		}
	}
	return ddlEvent, true, nil
}

func buildDDLEventForDropSchema(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeDB,
		SchemaID:      rawEvent.SchemaID,
	}
	ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeDB,
		SchemaID:      rawEvent.SchemaID,
	}
	ddlEvent.TableNameChange = &commonEvent.TableNameChange{
		DropDatabaseName: rawEvent.SchemaName,
	}
	return ddlEvent, true, err
}

func buildDDLEventForModifySchemaCharsetAndCollate(
	rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64,
) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeDB,
		SchemaID:      rawEvent.SchemaID,
	}
	return ddlEvent, true, err
}

func ignoreParseErrorForActiveActiveSyntax(err error, query string) bool {
	// ignore the syntax error caused by `ACTIVE ACTIVE or SOFTDELETE` Related syntax
	if errors.Is(err, parser.ErrSyntax) && (strings.Contains(strings.ToUpper(query), "ACTIVE_ACTIVE") || strings.Contains(strings.ToUpper(query), "SOFTDELETE")) {
		return true
	}
	return false
}

func buildDDLEventForNewTableDDL(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      []int64{common.DDLSpanTableID},
	}
	if shouldBlockCreateTableLikeReferTable(rawEvent, tableFilter) {
		if len(rawEvent.ReferTablePartitionIDs) > 0 {
			ddlEvent.BlockedTables.TableIDs = append(ddlEvent.BlockedTables.TableIDs, rawEvent.ReferTablePartitionIDs...)
		} else {
			ddlEvent.BlockedTables.TableIDs = append(ddlEvent.BlockedTables.TableIDs, rawEvent.ExtraTableID)
		}
	}
	if isPartitionTable(rawEvent.TableInfo) {
		physicalIDs := getAllPartitionIDs(rawEvent.TableInfo)
		ddlEvent.NeedAddedTables = make([]commonEvent.Table, 0, len(physicalIDs))
		splitable := isSplitable(rawEvent.TableInfo)
		for _, id := range physicalIDs {
			ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
				SchemaID:  rawEvent.SchemaID,
				TableID:   id,
				Splitable: splitable,
			})
		}
	} else {
		ddlEvent.NeedAddedTables = []commonEvent.Table{
			{
				SchemaID:  rawEvent.SchemaID,
				TableID:   rawEvent.TableID,
				Splitable: isSplitable(rawEvent.TableInfo),
			},
		}
	}
	ddlEvent.TableNameChange = &commonEvent.TableNameChange{
		AddName: []commonEvent.SchemaTableName{
			{
				SchemaName: rawEvent.SchemaName,
				TableName:  rawEvent.TableName,
			},
		},
	}
	// The materialized view handler generates CREATE TABLE SQL from metadata.
	// Only other create-table events need the original SQL to resolve LIKE.
	if rawEvent.Query != "" && rawEvent.Type != byte(model.ActionCreateMaterializedView) {
		stmt, err := parser.New().ParseOneStmt(rawEvent.Query, "", "")
		if err != nil {
			log.Error("parse create table ddl failed",
				zap.String("query", rawEvent.Query),
				zap.Error(err))

			if ignoreParseErrorForActiveActiveSyntax(err, rawEvent.Query) {
				return ddlEvent, true, nil
			} else {
				return ddlEvent, false, err
			}
		}

		if createStmt, ok := stmt.(*ast.CreateTableStmt); ok && createStmt.ReferTable != nil {
			refTable := createStmt.ReferTable.Name.O
			refSchema := createStmt.ReferTable.Schema.O
			if refSchema == "" {
				refSchema = rawEvent.SchemaName
			}
			ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{
				{
					SchemaName: refSchema,
					TableName:  refTable,
				},
			}
		}

	}
	return ddlEvent, true, err
}

func shouldBlockCreateTableLikeReferTable(rawEvent *PersistedDDLEvent, tableFilter filter.Filter) bool {
	if rawEvent.ExtraTableID == 0 {
		return false
	}
	if tableFilter == nil || rawEvent.Query == "" {
		return true
	}

	stmt, err := parser.New().ParseOneStmt(rawEvent.Query, "", "")
	if err != nil {
		log.Warn("parse create table ddl failed when checking create table like reference filter",
			zap.String("query", rawEvent.Query),
			zap.Error(err))
		return true
	}
	createStmt, ok := stmt.(*ast.CreateTableStmt)
	if !ok || createStmt.ReferTable == nil {
		return true
	}

	referSchema := createStmt.ReferTable.Schema.O
	if referSchema == "" {
		referSchema = rawEvent.SchemaName
	}
	referTable := createStmt.ReferTable.Name.O
	if referTable == "" {
		return true
	}
	return !tableFilter.ShouldIgnoreTable(referSchema, referTable)
}

func buildDDLEventForCreateMaterializedView(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventForNewTableDDL(rawEvent, tableFilter, tableID)
	if err != nil || !ok {
		return ddlEvent, ok, err
	}
	ddlEvent.Type = byte(model.ActionCreateTable)
	ddlEvent.Query = buildCreateTableQueryForMaterializedView(rawEvent)
	return ddlEvent, true, nil
}

func buildCreateTableQueryForMaterializedView(rawEvent *PersistedDDLEvent) string {
	tableName := common.QuoteSchema(rawEvent.SchemaName, rawEvent.TableName)
	if rawEvent.TableInfo == nil {
		return fmt.Sprintf("CREATE TABLE %s ()", tableName)
	}

	definitions := make([]string, 0, len(rawEvent.TableInfo.Columns)+len(rawEvent.TableInfo.Indices))
	for _, col := range rawEvent.TableInfo.Columns {
		if col.Hidden {
			continue
		}
		typeDesc := col.GetTypeDesc()
		hasCharset := types.HasCharset(&col.FieldType)
		if !hasCharset && col.GetCharset() != charset.CharsetBin {
			tp := col.GetType()
			hasCharset = types.IsTypeChar(tp) || types.IsTypeBlob(tp) || tp == mysql.TypeVarString
		}
		if hasCharset {
			if charsetName := col.GetCharset(); charsetName != "" {
				typeDesc += " CHARACTER SET " + charsetName
			}
			if collation := col.GetCollate(); collation != "" {
				typeDesc += " COLLATE " + collation
			}
		}
		definition := fmt.Sprintf("%s %s", common.QuoteName(col.Name.O), typeDesc)
		if mysql.HasNotNullFlag(col.GetFlag()) || mysql.HasPriKeyFlag(col.GetFlag()) {
			definition += " NOT NULL"
		}
		definitions = append(definitions, definition)
	}
	if pkColumns := getPrimaryKeyColumnNames(rawEvent.TableInfo); len(pkColumns) > 0 {
		definitions = append(definitions, fmt.Sprintf("PRIMARY KEY (%s)", strings.Join(pkColumns, ", ")))
	}
	for _, index := range rawEvent.TableInfo.Indices {
		if index == nil || index.Primary || !index.Unique {
			continue
		}
		indexColumns, ok := getIndexColumnDefinitions(rawEvent.TableInfo, index)
		if !ok {
			continue
		}
		definitions = append(definitions, fmt.Sprintf("UNIQUE KEY %s (%s)",
			common.QuoteName(index.Name.O), strings.Join(indexColumns, ", ")))
	}
	return fmt.Sprintf("CREATE TABLE %s (%s)", tableName, strings.Join(definitions, ", "))
}

func getIndexColumnDefinitions(tableInfo *model.TableInfo, index *model.IndexInfo) ([]string, bool) {
	if len(index.Columns) == 0 {
		return nil, false
	}

	definitions := make([]string, 0, len(index.Columns))
	for _, indexColumn := range index.Columns {
		if indexColumn == nil || indexColumn.Offset < 0 || indexColumn.Offset >= len(tableInfo.Columns) ||
			tableInfo.Columns[indexColumn.Offset].Hidden {
			return nil, false
		}
		definition := common.QuoteName(indexColumn.Name.O)
		if indexColumn.Length > 0 {
			definition += fmt.Sprintf("(%d)", indexColumn.Length)
		}
		definitions = append(definitions, definition)
	}
	return definitions, true
}

func getPrimaryKeyColumnNames(tableInfo *model.TableInfo) []string {
	for _, index := range tableInfo.Indices {
		if index == nil || !index.Primary {
			continue
		}
		columnNames, ok := getIndexColumnDefinitions(tableInfo, index)
		if !ok {
			return nil
		}
		return columnNames
	}

	for _, col := range tableInfo.Columns {
		if mysql.HasPriKeyFlag(col.GetFlag()) {
			return []string{common.QuoteName(col.Name.O)}
		}
	}
	return nil
}

func buildDDLEventForDropTable(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	if isMaterializedViewInternalTable(rawEvent.TableInfo) {
		return buildDDLEventIgnore(rawEvent, tableFilter, tableID)
	}
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	if isPartitionTable(rawEvent.TableInfo) {
		allPhysicalTableIDs := getAllPartitionIDs(rawEvent.TableInfo)
		allPhysicalTableIDsAndDDLSpanID := make([]int64, 0, len(rawEvent.TableInfo.Partition.Definitions)+1)
		allPhysicalTableIDsAndDDLSpanID = append(allPhysicalTableIDsAndDDLSpanID, allPhysicalTableIDs...)
		allPhysicalTableIDsAndDDLSpanID = append(allPhysicalTableIDsAndDDLSpanID, common.DDLSpanTableID)
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      allPhysicalTableIDsAndDDLSpanID,
		}
		ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      allPhysicalTableIDs,
		}
	} else {
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID, common.DDLSpanTableID},
		}
		ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID},
		}
	}
	ddlEvent.TableNameChange = &commonEvent.TableNameChange{
		DropName: []commonEvent.SchemaTableName{
			{
				SchemaName: rawEvent.SchemaName,
				TableName:  rawEvent.TableName,
			},
		},
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}

func buildDDLEventForDropMaterializedView(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventForDropTable(rawEvent, tableFilter, tableID)
	if err != nil || !ok {
		return ddlEvent, ok, err
	}
	ddlEvent.Type = byte(model.ActionDropTable)
	return ddlEvent, true, nil
}

func buildDDLEventForNormalDDLOnSingleTable(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	if rawEvent.TableAcquiredReplicationKey {
		if tableFilter != nil && !tableFilter.IsForceReplicateEnabled() {
			// A dispatcher may survive a previous loss of the replication key.
			// Only the table trigger may execute this DDL and add the table.
			if tableID != common.DDLSpanTableID {
				return commonEvent.DDLEvent{}, false, nil
			}
			return buildDDLEventForNewTableDDL(rawEvent, tableFilter, tableID)
		}
		// A nil filter means no eligibility restriction, not the default config.
		// Force replication (or no filter) already includes the table. Only its
		// existing dispatchers should receive the DDL, avoiding duplicate execution.
		if tableID == common.DDLSpanTableID {
			return commonEvent.DDLEvent{}, false, nil
		}
	}
	if rawEvent.TableLostReplicationKey {
		if tableFilter != nil && !tableFilter.IsForceReplicateEnabled() {
			// Reuse the drop barrier to flush and remove all physical dispatchers.
			// The event still carries the original ALTER, not a DROP TABLE query.
			return buildDDLEventForDropTable(rawEvent, tableFilter, tableID)
		}
		if tableID == common.DDLSpanTableID {
			return commonEvent.DDLEvent{}, false, nil
		}
	}
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	// means it is filtered
	if !ok {
		return ddlEvent, false, err
	}

	// the event is related to the partition table
	if rawEvent.TableInfo.Partition != nil {
		partitionTableIDs := make([]int64, 0)
		for _, partition := range rawEvent.TableInfo.Partition.Definitions {
			partitionTableIDs = append(partitionTableIDs, partition.ID)
		}

		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      partitionTableIDs,
		}
	} else {
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID},
		}
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}

func buildDDLEventForMViewRefreshOutOfPlaceCutover(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	if tableID == common.DDLSpanTableID {
		tableID = rawEvent.ExtraTableID
	} else if isMLogIDInMViewCutoverEvent(rawEvent, tableID) {
		return commonEvent.DDLEvent{}, false, nil
	}
	ddlEvent, ok, err := buildDDLEventForTableReplacement(rawEvent, tableFilter, tableID)
	if ok {
		ddlEvent.NotSync = true
	}
	return ddlEvent, ok, err
}

func buildDDLEventForNormalDDLOnSingleTableForTiDB(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	// the event is related to the partition table
	if rawEvent.TableInfo.Partition != nil {
		partitionTableIDs := make([]int64, 0)
		for _, partition := range rawEvent.TableInfo.Partition.Definitions {
			partitionTableIDs = append(partitionTableIDs, partition.ID)
		}

		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      partitionTableIDs,
		}
	} else {
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID},
		}
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}

func buildDDLEventForTruncateTable(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	return buildDDLEventForTableReplacement(rawEvent, tableFilter, rawEvent.ExtraTableID)
}

func buildDDLEventForTableReplacement(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommonWithTableID(rawEvent, tableID, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	if isPartitionTable(rawEvent.TableInfo) {
		prevPartitionsAndDDLSpanID := make([]int64, 0, len(rawEvent.PrevPartitions)+1)
		prevPartitionsAndDDLSpanID = append(prevPartitionsAndDDLSpanID, rawEvent.PrevPartitions...)
		prevPartitionsAndDDLSpanID = append(prevPartitionsAndDDLSpanID, common.DDLSpanTableID)
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      prevPartitionsAndDDLSpanID,
		}
		// Note: for truncate table, prev partitions must all be dropped.
		ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      rawEvent.PrevPartitions,
		}
		physicalIDs := getAllPartitionIDs(rawEvent.TableInfo)
		ddlEvent.NeedAddedTables = make([]commonEvent.Table, 0, len(physicalIDs))
		splitable := isSplitable(rawEvent.TableInfo)
		for _, id := range physicalIDs {
			ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
				SchemaID:  rawEvent.SchemaID,
				TableID:   id,
				Splitable: splitable,
			})
		}
	} else {
		ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID},
		}
		ddlEvent.NeedAddedTables = []commonEvent.Table{
			{
				SchemaID:  rawEvent.SchemaID,
				TableID:   rawEvent.ExtraTableID,
				Splitable: isSplitable(rawEvent.TableInfo),
			},
		}
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID, common.DDLSpanTableID},
		}
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}

func buildDDLEventForRenameTable(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.ExtraSchemaName = rawEvent.ExtraSchemaName
	ddlEvent.ExtraTableName = rawEvent.ExtraTableName
	ignorePrevTable, ignoreCurrentTable := false, false
	notSyncPrevTable := false
	if tableFilter != nil {
		ignorePrevTable, notSyncPrevTable, err = filterDDL(
			tableFilter,
			rawEvent.ExtraSchemaName,
			rawEvent.ExtraTableName,
			rawEvent.queryForFilter(),
			model.ActionRenameTable,
			rawEvent.TableInfo,
			rawEvent.StartTs,
		)
		if err != nil {
			return commonEvent.DDLEvent{}, false, err
		}
		ignoreCurrentTable, _, err = filterDDL(
			tableFilter,
			rawEvent.SchemaName,
			rawEvent.TableName,
			rawEvent.queryForFilter(),
			model.ActionRenameTable,
			rawEvent.TableInfo,
			rawEvent.StartTs,
		)
		if err != nil {
			return commonEvent.DDLEvent{}, false, err
		}
	}
	if rawEvent.TableInfo != nil && rawEvent.TableInfo.IsView() {
		// Views have no physical dispatcher. Only the table trigger participates
		// in the barrier, as it does for DROP VIEW.
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{common.DDLSpanTableID},
		}
		if ignorePrevTable {
			ddlEvent.Err = cerror.ErrSyncRenameTableFailed.GenWithStackByArgs(rawEvent.TableID, rawEvent.Query).Error()
		}
		ddlEvent.NotSync = notSyncPrevTable
		return ddlEvent, true, nil
	}
	if isPartitionTable(rawEvent.TableInfo) {
		allPhysicalIDs := getAllPartitionIDs(rawEvent.TableInfo)
		if !ignorePrevTable {
			allPhysicalIDsAndDDLSpanID := make([]int64, 0, len(allPhysicalIDs)+1)
			allPhysicalIDsAndDDLSpanID = append(allPhysicalIDsAndDDLSpanID, allPhysicalIDs...)
			allPhysicalIDsAndDDLSpanID = append(allPhysicalIDsAndDDLSpanID, common.DDLSpanTableID)
			ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
				InfluenceType: commonEvent.InfluenceTypeNormal,
				TableIDs:      allPhysicalIDsAndDDLSpanID,
			}
			ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.ExtraSchemaName, TableName: rawEvent.ExtraTableName}}
			if !ignoreCurrentTable {
				// check whether schema change
				if rawEvent.ExtraSchemaID != rawEvent.SchemaID {
					ddlEvent.UpdatedSchemas = make([]commonEvent.SchemaIDChange, 0, len(allPhysicalIDs))
					for _, id := range allPhysicalIDs {
						ddlEvent.UpdatedSchemas = append(ddlEvent.UpdatedSchemas, commonEvent.SchemaIDChange{
							TableID:     id,
							OldSchemaID: rawEvent.ExtraSchemaID,
							NewSchemaID: rawEvent.SchemaID,
						})
					}
				}
				ddlEvent.TableNameChange = &commonEvent.TableNameChange{
					AddName: []commonEvent.SchemaTableName{
						{
							SchemaName: rawEvent.SchemaName,
							TableName:  rawEvent.TableName,
						},
					},
					DropName: []commonEvent.SchemaTableName{
						{
							SchemaName: rawEvent.ExtraSchemaName,
							TableName:  rawEvent.ExtraTableName,
						},
					},
				}
			} else {
				// the table is filtered out after rename table, we need drop the table
				ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
					InfluenceType: commonEvent.InfluenceTypeNormal,
					TableIDs:      allPhysicalIDs,
				}
				ddlEvent.TableNameChange = &commonEvent.TableNameChange{
					DropName: []commonEvent.SchemaTableName{
						{
							SchemaName: rawEvent.ExtraSchemaName,
							TableName:  rawEvent.ExtraTableName,
						},
					},
				}
			}
		} else if !ignoreCurrentTable {
			// ignorePrevTable & !ignoreCurrentTable is not allowed as in: https://docs.pingcap.com/tidb/dev/ticdc-ddl
			ddlEvent.Err = cerror.ErrSyncRenameTableFailed.GenWithStackByArgs(rawEvent.TableID, rawEvent.Query).Error()
		} else {
			// if the table is both filtered out before and after rename table, the ddl should not be fetched
			log.Panic("should not build a ignored rename table ddl",
				zap.String("DDL", rawEvent.Query),
				zap.Int64("jobID", rawEvent.ID),
				zap.Int64("schemaID", rawEvent.SchemaID),
				zap.Int64("tableID", rawEvent.TableID))
		}
	} else {
		if !ignorePrevTable {
			ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
				InfluenceType: commonEvent.InfluenceTypeNormal,
				TableIDs:      []int64{rawEvent.TableID, common.DDLSpanTableID},
			}
			// Set the old schema and table names for rename table.
			ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.ExtraSchemaName, TableName: rawEvent.ExtraTableName}}
			if !ignoreCurrentTable {
				if rawEvent.ExtraSchemaID != rawEvent.SchemaID {
					ddlEvent.UpdatedSchemas = []commonEvent.SchemaIDChange{
						{
							TableID:     rawEvent.TableID,
							OldSchemaID: rawEvent.ExtraSchemaID,
							NewSchemaID: rawEvent.SchemaID,
						},
					}
				}
				ddlEvent.TableNameChange = &commonEvent.TableNameChange{
					AddName: []commonEvent.SchemaTableName{
						{
							SchemaName: rawEvent.SchemaName,
							TableName:  rawEvent.TableName,
						},
					},
					DropName: []commonEvent.SchemaTableName{
						{
							SchemaName: rawEvent.ExtraSchemaName,
							TableName:  rawEvent.ExtraTableName,
						},
					},
				}
			} else {
				// the table is filtered out after rename table, we need drop the table
				ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
					InfluenceType: commonEvent.InfluenceTypeNormal,
					TableIDs:      []int64{rawEvent.TableID},
				}
				ddlEvent.TableNameChange = &commonEvent.TableNameChange{
					DropName: []commonEvent.SchemaTableName{
						{
							SchemaName: rawEvent.ExtraSchemaName,
							TableName:  rawEvent.ExtraTableName,
						},
					},
				}
			}
		} else if !ignoreCurrentTable {
			// ignorePrevTable & !ignoreCurrentTable is not allowed as in: https://docs.pingcap.com/tidb/dev/ticdc-ddl
			ddlEvent.Err = cerror.ErrSyncRenameTableFailed.GenWithStackByArgs(rawEvent.TableID, rawEvent.Query).Error()
		} else {
			// if the table is both filtered out before and after rename table, the ddl should not be fetched
			log.Panic("should not build a ignored rename table ddl",
				zap.String("DDL", rawEvent.Query),
				zap.Int64("jobID", rawEvent.ID),
				zap.Int64("schemaID", rawEvent.SchemaID),
				zap.Int64("tableID", rawEvent.TableID))
		}
	}
	// For rename table, we only set NotSync to true when the previous table is filtered.
	ddlEvent.NotSync = notSyncPrevTable
	return ddlEvent, true, err
}

func buildDDLEventForAddPartition(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	prevPartitionsAndDDLSpanID := make([]int64, 0, len(rawEvent.PrevPartitions)+1)
	prevPartitionsAndDDLSpanID = append(prevPartitionsAndDDLSpanID, rawEvent.PrevPartitions...)
	prevPartitionsAndDDLSpanID = append(prevPartitionsAndDDLSpanID, common.DDLSpanTableID)
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      prevPartitionsAndDDLSpanID,
	}
	physicalIDs := getAllPartitionIDs(rawEvent.TableInfo)
	newCreatedIDs := getCreatedIDs(rawEvent.PrevPartitions, physicalIDs)
	ddlEvent.NeedAddedTables = make([]commonEvent.Table, 0, len(newCreatedIDs))
	splitable := isSplitable(rawEvent.TableInfo)
	for _, id := range newCreatedIDs {
		ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
			SchemaID:  rawEvent.SchemaID,
			TableID:   id,
			Splitable: splitable,
		})
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}

func buildDDLEventForDropPartition(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	prevPartitionsAndDDLSpanID := make([]int64, 0, len(rawEvent.PrevPartitions)+1)
	prevPartitionsAndDDLSpanID = append(prevPartitionsAndDDLSpanID, rawEvent.PrevPartitions...)
	prevPartitionsAndDDLSpanID = append(prevPartitionsAndDDLSpanID, common.DDLSpanTableID)
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      prevPartitionsAndDDLSpanID,
	}
	physicalIDs := getAllPartitionIDs(rawEvent.TableInfo)
	droppedIDs := getDroppedIDs(rawEvent.PrevPartitions, physicalIDs)
	ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      droppedIDs,
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}

func buildDDLEventForCreateView(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeAll,
	}
	return ddlEvent, true, err
}

func buildDDLEventForDropView(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      []int64{common.DDLSpanTableID},
	}
	return ddlEvent, true, err
}

func buildDDLEventForTruncateAndReorganizePartition(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	prevPartitionsAndDDLSpanID := make([]int64, 0, len(rawEvent.PrevPartitions)+1)
	prevPartitionsAndDDLSpanID = append(prevPartitionsAndDDLSpanID, rawEvent.PrevPartitions...)
	prevPartitionsAndDDLSpanID = append(prevPartitionsAndDDLSpanID, common.DDLSpanTableID)
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      prevPartitionsAndDDLSpanID,
	}
	physicalIDs := getAllPartitionIDs(rawEvent.TableInfo)
	newCreatedIDs := getCreatedIDs(rawEvent.PrevPartitions, physicalIDs)
	splitable := isSplitable(rawEvent.TableInfo)
	for _, id := range newCreatedIDs {
		ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
			SchemaID:  rawEvent.SchemaID,
			TableID:   id,
			Splitable: splitable,
		})
	}
	droppedIDs := getDroppedIDs(rawEvent.PrevPartitions, physicalIDs)
	ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      droppedIDs,
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}

// NOTE: the third parameter is the physical table id of the fetching
// dispatcher. This function ignores it because the post-DDL table info of that
// table is attached in buildTableDDLEvent.
func buildDDLEventForExchangeTablePartition(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, _ int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.ExtraSchemaName = rawEvent.ExtraSchemaName
	ddlEvent.ExtraTableName = rawEvent.ExtraTableName
	// TODO: rawEvent.TableInfo is not correct for ignoreNormalTable
	// ignoreNormalTable and ignorePartitionTable are the table info before exchange
	ignoreNormalTable, ignorePartitionTable := false, false
	notSyncPartitionTable := false
	if tableFilter != nil {
		ignoreNormalTable, _, err = filterDDL(
			tableFilter,
			rawEvent.SchemaName,
			rawEvent.TableName,
			rawEvent.queryForFilter(),
			model.ActionExchangeTablePartition,
			// rawEvent.ExtraTableInfo is the normal table info before exchange.
			rawEvent.ExtraTableInfo.ToTiDBTableInfo(),
			rawEvent.StartTs,
		)
		if err != nil {
			return commonEvent.DDLEvent{}, false, err
		}
		ignorePartitionTable, notSyncPartitionTable, err = filterDDL(
			tableFilter,
			rawEvent.ExtraSchemaName,
			rawEvent.ExtraTableName,
			rawEvent.queryForFilter(),
			model.ActionExchangeTablePartition,
			// rawEvent.TableInfo is the partition table info after exchange,
			// typically, we should use the table info before exchange to do filtering,
			// but we don't have the table info before exchange here,
			// so we use the partition table info after exchange instead,
			// because the difference between this two table info is just one partition table id changed.
			rawEvent.TableInfo,
			rawEvent.StartTs,
		)
		if err != nil {
			return commonEvent.DDLEvent{}, false, err
		}
	}
	physicalIDs := getAllPartitionIDs(rawEvent.TableInfo)
	droppedIDs := getDroppedIDs(rawEvent.PrevPartitions, physicalIDs)
	if len(droppedIDs) != 1 {
		log.Panic("exchange table partition should only drop one partition",
			zap.Int64s("droppedIDs", droppedIDs))
	}
	targetPartitionID := droppedIDs[0]
	if !ignoreNormalTable && !ignorePartitionTable {
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID, targetPartitionID, common.DDLSpanTableID},
		}
		if rawEvent.SchemaID != rawEvent.ExtraSchemaID {
			ddlEvent.UpdatedSchemas = []commonEvent.SchemaIDChange{
				{
					TableID:     targetPartitionID,
					OldSchemaID: rawEvent.ExtraSchemaID,
					NewSchemaID: rawEvent.SchemaID,
				},
				{
					TableID:     rawEvent.TableID,
					OldSchemaID: rawEvent.SchemaID,
					NewSchemaID: rawEvent.ExtraSchemaID,
				},
			}
		}
		ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{
			{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName},
			{SchemaName: rawEvent.ExtraSchemaName, TableName: rawEvent.ExtraTableName},
		}
	} else if !ignoreNormalTable {
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID, common.DDLSpanTableID},
		}
		ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.TableID},
		}
		ddlEvent.NeedAddedTables = []commonEvent.Table{
			{
				SchemaID:  rawEvent.SchemaID,
				TableID:   targetPartitionID,
				Splitable: isSplitable(rawEvent.TableInfo),
			},
		}
		ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{
			{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName},
		}
	} else if !ignorePartitionTable {
		ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{targetPartitionID, common.DDLSpanTableID},
		}
		ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{targetPartitionID},
		}
		ddlEvent.NeedAddedTables = []commonEvent.Table{
			{
				SchemaID:  rawEvent.ExtraSchemaID,
				TableID:   rawEvent.TableID,
				Splitable: isSplitable(rawEvent.TableInfo),
			},
		}
		ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{
			{SchemaName: rawEvent.ExtraSchemaName, TableName: rawEvent.ExtraTableName},
		}
	} else {
		log.Fatal("should not happen")
	}
	// For exchange table partition, we only set NotSync to true when the partition table is filtered.
	ddlEvent.NotSync = notSyncPartitionTable
	// The default event (including the DDL trigger) describes the partition table.
	// Keep the old normal table info for storage sinks to emit its column schema.
	// A table dispatcher fetch replaces TableInfo with the post-DDL info of its
	// own physical table in buildTableDDLEvent.
	ddlEvent.TableInfo = common.WrapTableInfo(rawEvent.ExtraSchemaName, rawEvent.TableInfo)
	ddlEvent.MultipleTableInfos = []*common.TableInfo{
		ddlEvent.TableInfo,
		rawEvent.ExtraTableInfo,
	}
	return ddlEvent, true, err
}

func buildDDLEventForRenameTables(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, _, err := buildDDLEventCommon(rawEvent, nil, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      []int64{common.DDLSpanTableID},
	}
	querys, err := commonEvent.SplitQueries(rawEvent.Query)
	if err != nil {
		log.Panic("split queries failed", zap.Error(err))
	}
	var addNames, dropNames, notSyncDropNames []commonEvent.SchemaTableName
	allFiltered := true
	resultQuerys := make([]string, 0)
	tableInfos := make([]*common.TableInfo, 0)
	blockedTableNames := make([]commonEvent.SchemaTableName, 0)
	if len(querys) != len(rawEvent.MultipleTableInfos) {
		log.Panic("rename tables length is not equal table infos", zap.Any("querys", querys), zap.Any("tableInfos", rawEvent.MultipleTableInfos))
	}
	for i, tableInfo := range rawEvent.MultipleTableInfos {
		ignorePrevTable, ignoreCurrentTable := false, false
		notSyncPrevTable := false
		if tableInfo != nil {
			ignorePrevTable, notSyncPrevTable, err = filterDDL(
				tableFilter, rawEvent.ExtraSchemaNames[i], rawEvent.ExtraTableNames[i], strings.TrimSuffix(querys[i], ";"),
				model.ActionType(rawEvent.Type), tableInfo, rawEvent.StartTs)
			if err != nil {
				return commonEvent.DDLEvent{}, false, err
			}
			ignoreCurrentTable, _, err = filterDDL(
				tableFilter, rawEvent.SchemaNames[i], tableInfo.Name.O, strings.TrimSuffix(querys[i], ";"),
				model.ActionType(rawEvent.Type), tableInfo, rawEvent.StartTs)
			if err != nil {
				return commonEvent.DDLEvent{}, false, err
			}
		}
		if ignorePrevTable && ignoreCurrentTable {
			continue
		}
		allFiltered = false
		if tableInfo != nil && tableInfo.IsView() {
			if ignorePrevTable {
				ddlEvent.Err = cerror.ErrSyncRenameTableFailed.GenWithStackByArgs(tableInfo.ID, rawEvent.Query).Error()
			} else if !notSyncPrevTable {
				resultQuerys = append(resultQuerys, querys[i])
				tableInfos = append(tableInfos, common.WrapTableInfo(rawEvent.SchemaNames[i], tableInfo))
				// GetEvents uses DropName to recover the source identity of each
				// emitted rename. Do not add the view to the physical table names.
				dropNames = append(dropNames, commonEvent.SchemaTableName{
					SchemaName: rawEvent.ExtraSchemaNames[i],
					TableName:  rawEvent.ExtraTableNames[i],
				})
			}
			continue
		}
		if isPartitionTable(tableInfo) {
			allPhysicalIDs := getAllPartitionIDs(tableInfo)
			if !ignorePrevTable {
				if !notSyncPrevTable {
					// only when the previous table is not filtered and not NotSync, we add the query and table info
					// to the DDLEvent. otherwise, we just skip it.
					resultQuerys = append(resultQuerys, querys[i])
					tableInfos = append(tableInfos, common.WrapTableInfo(rawEvent.SchemaNames[i], tableInfo))
				}
				blockedTableNames = append(blockedTableNames, commonEvent.SchemaTableName{
					SchemaName: rawEvent.ExtraSchemaNames[i],
					TableName:  rawEvent.ExtraTableNames[i],
				})
				if tableInfo.ID != InvalidTableID {
					ddlEvent.BlockedTables.TableIDs = append(ddlEvent.BlockedTables.TableIDs, allPhysicalIDs...)
				}
				if !ignoreCurrentTable {
					// check whether schema change
					if rawEvent.ExtraSchemaIDs[i] != rawEvent.SchemaIDs[i] && tableInfo.ID != InvalidTableID {
						for _, id := range allPhysicalIDs {
							ddlEvent.UpdatedSchemas = append(ddlEvent.UpdatedSchemas, commonEvent.SchemaIDChange{
								TableID:     id,
								OldSchemaID: rawEvent.ExtraSchemaIDs[i],
								NewSchemaID: rawEvent.SchemaIDs[i],
							})
						}
					}
					addNames = append(addNames, commonEvent.SchemaTableName{
						SchemaName: rawEvent.SchemaNames[i],
						TableName:  tableInfo.Name.O,
					})
					dropNames = append(dropNames, commonEvent.SchemaTableName{
						SchemaName: rawEvent.ExtraSchemaNames[i],
						TableName:  rawEvent.ExtraTableNames[i],
					})
				} else {
					// the table is filtered out after rename table, we need drop the table
					if ddlEvent.NeedDroppedTables == nil {
						ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
							InfluenceType: commonEvent.InfluenceTypeNormal,
						}
					}
					if tableInfo.ID != InvalidTableID {
						ddlEvent.NeedDroppedTables.TableIDs = append(ddlEvent.NeedDroppedTables.TableIDs, allPhysicalIDs...)
					}
					dropNames = append(dropNames, commonEvent.SchemaTableName{
						SchemaName: rawEvent.ExtraSchemaNames[i],
						TableName:  rawEvent.ExtraTableNames[i],
					})
				}
			} else if !ignoreCurrentTable {
				// ignorePrevTable & !ignoreCurrentTable is not allowed as in: https://docs.pingcap.com/tidb/dev/ticdc-ddl
				ddlEvent.Err = cerror.ErrSyncRenameTableFailed.GenWithStackByArgs(rawEvent.TableID, rawEvent.Query).Error()
			} else {
				// if the table is both filtered out before and after rename table, ignore
			}
			if tableID != 0 {
				// This ddl event is for the dispatcher corresponding to tableID,
				// so we should set the table info in DDLEvent to the table info of tableID.
				// Otherwise, the table info in DDLEvent is always the first table info in rename tables.
				// And dispatcher only checks TableInfo instead of MultipleTableInfos for now, even it's a multi-table DDL.
				// tableID will be a physical table ID if the table is a partition table.
				// So here we need to check whether tableID is in allPhysicalIDs.
				// If we find it, we set the TableInfo in DDLEvent to the table info of tableID.
				for _, id := range allPhysicalIDs {
					if id == tableID {
						ddlEvent.TableInfo = common.WrapTableInfo(rawEvent.SchemaNames[i], tableInfo)
						break
					}
				}
			}
		} else {
			if !ignorePrevTable {
				if !notSyncPrevTable {
					// only when the previous table is not filtered and not NotSync, we add the query and table info
					// to the DDLEvent. otherwise, we just skip it.
					resultQuerys = append(resultQuerys, querys[i])
					tableInfos = append(tableInfos, common.WrapTableInfo(rawEvent.SchemaNames[i], tableInfo))
				}
				blockedTableNames = append(blockedTableNames, commonEvent.SchemaTableName{
					SchemaName: rawEvent.ExtraSchemaNames[i],
					TableName:  rawEvent.ExtraTableNames[i],
				})
				if tableInfo.ID != InvalidTableID {
					ddlEvent.BlockedTables.TableIDs = append(ddlEvent.BlockedTables.TableIDs, tableInfo.ID)
				}
				if !ignoreCurrentTable {
					if rawEvent.ExtraSchemaIDs[i] != rawEvent.SchemaIDs[i] && tableInfo.ID != InvalidTableID {
						ddlEvent.UpdatedSchemas = append(ddlEvent.UpdatedSchemas, commonEvent.SchemaIDChange{
							TableID:     tableInfo.ID,
							OldSchemaID: rawEvent.ExtraSchemaIDs[i],
							NewSchemaID: rawEvent.SchemaIDs[i],
						})
					}
					addNames = append(addNames, commonEvent.SchemaTableName{
						SchemaName: rawEvent.SchemaNames[i],
						TableName:  tableInfo.Name.O,
					})
					dropNames = append(dropNames, commonEvent.SchemaTableName{
						SchemaName: rawEvent.ExtraSchemaNames[i],
						TableName:  rawEvent.ExtraTableNames[i],
					})
				} else {
					// the table is filtered out after rename table, we need drop the table
					if ddlEvent.NeedDroppedTables == nil {
						ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
							InfluenceType: commonEvent.InfluenceTypeNormal,
						}
					}
					if tableInfo.ID != InvalidTableID {
						ddlEvent.NeedDroppedTables.TableIDs = append(ddlEvent.NeedDroppedTables.TableIDs, tableInfo.ID)
					}
					dropNames = append(dropNames, commonEvent.SchemaTableName{
						SchemaName: rawEvent.ExtraSchemaNames[i],
						TableName:  rawEvent.ExtraTableNames[i],
					})
				}
			} else if !ignoreCurrentTable {
				// ignorePrevTable & !ignoreCurrentTable is not allowed as in: https://docs.pingcap.com/tidb/dev/ticdc-ddl
				ddlEvent.Err = cerror.ErrSyncRenameTableFailed.GenWithStackByArgs(rawEvent.TableID, rawEvent.Query).Error()
			} else {
				// ignore
			}
			if tableID != 0 {
				// Here we set TableInfo to the table info of tableID.
				// tableID is a normal table ID if the table is not a partition table.
				if tableInfo.ID == tableID {
					ddlEvent.TableInfo = common.WrapTableInfo(rawEvent.SchemaNames[i], tableInfo)
				}
			}
		}
		if !ignorePrevTable && notSyncPrevTable {
			// Keep the first DropName entries aligned with the emitted queries.
			// Ignored SQL still carries the table's name lifecycle change.
			notSyncDropNames = append(notSyncDropNames, dropNames[len(dropNames)-1])
			dropNames = dropNames[:len(dropNames)-1]
		}
	}
	if allFiltered {
		return commonEvent.DDLEvent{}, false, err
	}
	dropNames = append(dropNames, notSyncDropNames...)
	if addNames != nil || dropNames != nil {
		ddlEvent.TableNameChange = &commonEvent.TableNameChange{
			AddName:  addNames,
			DropName: dropNames,
		}
	}
	ddlEvent.Query = strings.Join(resultQuerys, "")
	ddlEvent.BlockedTableNames = blockedTableNames
	ddlEvent.MultipleTableInfos = tableInfos
	// For rename tables, we don't set NotSync, because we have already filter out the querys and multiple table infos which are NotSync.
	// So here we just set NotSync to false.
	ddlEvent.NotSync = false
	return ddlEvent, true, err
}

// buildDDLEventForCreateTables filters each CREATE while preserving table lifecycle changes.
func buildDDLEventForCreateTables(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	// Each independent CREATE is filtered below with its own upstream SQL.
	ddlEvent, _, err := buildDDLEventCommon(rawEvent, nil, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      []int64{common.DDLSpanTableID},
	}
	physicalTableCount := 0
	logicalTableCount := 0
	allFiltered := true
	for _, info := range rawEvent.MultipleTableInfos {
		if tableFilter != nil && tableFilter.ShouldDiscardDDL(
			rawEvent.SchemaName, info.Name.O, model.ActionType(rawEvent.Type), common.WrapTableInfo(rawEvent.SchemaName, info)) {
			continue
		}
		allFiltered = false
		logicalTableCount += 1
		if isPartitionTable(info) {
			physicalTableCount += len(info.Partition.Definitions)
		} else {
			physicalTableCount += 1
		}
	}
	if allFiltered {
		return commonEvent.DDLEvent{}, false, err
	}
	querys, err := commonEvent.SplitQueries(rawEvent.Query)
	if err != nil {
		log.Panic("split queries failed", zap.Error(err))
	}
	if len(querys) != len(rawEvent.MultipleTableInfos) {
		log.Panic("query count not match table count",
			zap.Int("queryCount", len(querys)),
			zap.Int("tableCount", len(rawEvent.MultipleTableInfos)),
			zap.String("query", rawEvent.Query))
	}
	if len(rawEvent.OriginalQueries) > 0 && len(rawEvent.OriginalQueries) != len(querys) {
		return commonEvent.DDLEvent{}, false, cerror.ErrTiDBUnexpectedJobMeta.GenWithStack(
			"batch CREATE original query count %d does not match query count %d", len(rawEvent.OriginalQueries), len(querys))
	}
	ddlEvent.NeedAddedTables = make([]commonEvent.Table, 0, physicalTableCount)
	addName := make([]commonEvent.SchemaTableName, 0, logicalTableCount)
	resultQuerys := make([]string, 0, logicalTableCount)
	tableInfos := make([]*common.TableInfo, 0, logicalTableCount)
	for i, info := range rawEvent.MultipleTableInfos {
		filtered, notSync := false, false
		if tableFilter != nil {
			query := rawEvent.queryForFilter()
			if len(rawEvent.OriginalQueries) > 0 {
				query = rawEvent.OriginalQueries[i]
			}
			filtered, notSync, err = filterDDL(
				tableFilter, rawEvent.SchemaName, info.Name.O, query,
				model.ActionType(rawEvent.Type), info, rawEvent.StartTs)
			if err != nil {
				return commonEvent.DDLEvent{}, false, err
			}
			if filtered {
				log.Info("discard DDL by filter in create tables", zap.String("schemaName", rawEvent.SchemaName), zap.String("tableName", info.Name.O))
				continue
			}
		}
		if isPartitionTable(info) {
			splitable := isSplitable(info)
			for _, partitionID := range getAllPartitionIDs(info) {
				ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
					SchemaID:  rawEvent.SchemaID,
					TableID:   partitionID,
					Splitable: splitable,
				})
			}
		} else {
			ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
				SchemaID:  rawEvent.SchemaID,
				TableID:   info.ID,
				Splitable: isSplitable(info),
			})
		}
		addName = append(addName, commonEvent.SchemaTableName{
			SchemaName: rawEvent.SchemaName,
			TableName:  info.Name.O,
		})
		if !notSync {
			// only when the table is not NotSync, we add the query and table info
			// to the DDLEvent. otherwise, we just skip it.
			resultQuerys = append(resultQuerys, querys[i])
			tableInfos = append(tableInfos, common.WrapTableInfo(rawEvent.SchemaName, info))
		}
	}
	ddlEvent.TableNameChange = &commonEvent.TableNameChange{
		AddName: addName,
	}
	ddlEvent.Query = strings.Join(resultQuerys, "")
	ddlEvent.MultipleTableInfos = tableInfos
	// For create tables, we don't set NotSync, because we have already filter out the querys and multiple table infos which are NotSync.
	// So here we just set NotSync to false.
	ddlEvent.NotSync = false
	if len(ddlEvent.NeedAddedTables) == 0 {
		log.Fatal("should not happen")
	}
	return ddlEvent, true, err
}

func buildDDLEventForAlterTablePartitioning(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      []int64{common.DDLSpanTableID},
	}
	if len(rawEvent.PrevPartitions) > 0 {
		ddlEvent.BlockedTables.TableIDs = append(ddlEvent.BlockedTables.TableIDs, rawEvent.PrevPartitions...)
		ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      rawEvent.PrevPartitions,
		}
	} else {
		ddlEvent.BlockedTables.TableIDs = append(ddlEvent.BlockedTables.TableIDs, rawEvent.ExtraTableID)
		ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{rawEvent.ExtraTableID},
		}
	}
	splitable := isSplitable(rawEvent.TableInfo)
	for _, id := range getAllPartitionIDs(rawEvent.TableInfo) {
		ddlEvent.NeedAddedTables = append(ddlEvent.NeedAddedTables, commonEvent.Table{
			SchemaID:  rawEvent.SchemaID,
			TableID:   id,
			Splitable: splitable,
		})
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}

func buildDDLEventForRemovePartitioning(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEventCommon(rawEvent, tableFilter, WithoutTiDBOnly)
	if err != nil {
		return commonEvent.DDLEvent{}, false, err
	}
	if !ok {
		return ddlEvent, false, err
	}
	ddlEvent.BlockedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      []int64{common.DDLSpanTableID},
	}
	ddlEvent.BlockedTables.TableIDs = append(ddlEvent.BlockedTables.TableIDs, rawEvent.PrevPartitions...)
	ddlEvent.NeedDroppedTables = &commonEvent.InfluencedTables{
		InfluenceType: commonEvent.InfluenceTypeNormal,
		TableIDs:      rawEvent.PrevPartitions,
	}
	ddlEvent.NeedAddedTables = []commonEvent.Table{
		{
			SchemaID:  rawEvent.SchemaID,
			TableID:   rawEvent.TableID,
			Splitable: isSplitable(rawEvent.TableInfo),
		},
	}
	ddlEvent.BlockedTableNames = []commonEvent.SchemaTableName{{SchemaName: rawEvent.SchemaName, TableName: rawEvent.TableName}}
	return ddlEvent, true, err
}
