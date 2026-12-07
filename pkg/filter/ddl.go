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

package filter

import (
	bf "github.com/pingcap/ticdc/pkg/binlog-filter"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
)

// TODO: clean this file

// ActionAddFullTextIndex represents a CDC-local action for:
// ALTER TABLE t2 ADD FULLTEXT INDEX (b) WITH PARSER standard.
// TODO: remove this after ADD FULLTEXT INDEX has a dedicated action type in tidb repo.
// When this DDL is officially supported by TiDB parser, table routing support
// must be added at the same time.
const ActionAddFullTextIndex = timodel.ActionType(230)

// ActionCreateHybridIndex represents a CDC-local action for:
// CREATE HYBRID INDEX i_idx ON t(b, c, d, e, g) PARAMETER ...
// TODO: remove this after CREATE HYBRID INDEX has a dedicated action type in tidb repo.
// When this DDL is officially supported by TiDB parser, table routing support
// must be added at the same time.
const ActionCreateHybridIndex = timodel.ActionType(231)

// ddlWhiteListMap is a map of all DDL types that can be applied to cdc's schema storage.
var ddlWhiteListMap = map[timodel.ActionType]bf.EventType{
	// schema related DDLs
	timodel.ActionCreateSchema:                  bf.CreateDatabase,
	timodel.ActionDropSchema:                    bf.DropDatabase,
	timodel.ActionModifySchemaCharsetAndCollate: bf.ModifySchemaCharsetAndCollate,
	timodel.ActionRecoverSchema:                 bf.RecoverDatabase,

	// table related DDLs
	timodel.ActionCreateTable:                  bf.CreateTable,
	timodel.ActionCreateTables:                 bf.CreateTable,
	timodel.ActionCreateMaterializedView:       bf.CreateTable,
	timodel.ActionDropTable:                    bf.DropTable,
	timodel.ActionDropMaterializedView:         bf.DropTable,
	timodel.ActionTruncateTable:                bf.TruncateTable,
	timodel.ActionRenameTable:                  bf.RenameTable,
	timodel.ActionRenameTables:                 bf.RenameTable,
	timodel.ActionRecoverTable:                 bf.RecoverTable,
	timodel.ActionModifyTableComment:           bf.ModifyTableComment,
	timodel.ActionModifyTableCharsetAndCollate: bf.ModifyTableCharsetAndCollate,

	// view related DDLs
	timodel.ActionCreateView: bf.CreateView,
	timodel.ActionDropView:   bf.DropView,

	// materialized view related DDLs
	timodel.ActionMViewRefreshOutOfPlaceCutover: bf.MViewRefreshOutOfPlaceCutover,

	// partition related DDLs
	timodel.ActionAddTablePartition:      bf.AddTablePartition,
	timodel.ActionDropTablePartition:     bf.DropTablePartition,
	timodel.ActionTruncateTablePartition: bf.TruncateTablePartition,
	timodel.ActionExchangeTablePartition: bf.ExchangePartition,
	timodel.ActionReorganizePartition:    bf.ReorganizePartition,
	timodel.ActionAlterTablePartitioning: bf.AlterTablePartitioning,
	timodel.ActionRemovePartitioning:     bf.RemovePartitioning,

	// column related DDLs
	timodel.ActionAddColumn:       bf.AddColumn,
	timodel.ActionDropColumn:      bf.DropColumn,
	timodel.ActionModifyColumn:    bf.ModifyColumn,
	timodel.ActionSetDefaultValue: bf.SetDefaultValue,

	// index related DDLs
	timodel.ActionRebaseAutoID:         bf.RebaseAutoID,
	timodel.ActionAddPrimaryKey:        bf.AddPrimaryKey,
	timodel.ActionDropPrimaryKey:       bf.DropPrimaryKey,
	timodel.ActionAddIndex:             bf.CreateIndex,
	timodel.ActionDropIndex:            bf.DropIndex,
	timodel.ActionRenameIndex:          bf.RenameIndex,
	timodel.ActionAlterIndexVisibility: bf.AlterIndexVisibility,

	// TTL related DDLs
	timodel.ActionAlterTTLInfo:   bf.AlterTTLInfo,
	timodel.ActionAlterTTLRemove: bf.AlterTTLRemove,

	// difficult to classify DDLs
	timodel.ActionMultiSchemaChange: bf.MultiSchemaChange,

	timodel.ActionAddForeignKey:  bf.AddForeignKey,
	timodel.ActionDropForeignKey: bf.DropForeignKey,

	// deprecated DDLs,see https://github.com/pingcap/tidb/pull/35862.
	// DDL types below are deprecated in TiDB v6.2.0, but we still keep them here
	// In case that some users will use TiCDC to replicate data from TiDB v6.1.x.
	timodel.ActionAddColumns:  bf.AddColumn,
	timodel.ActionDropColumns: bf.DropColumn,

	ActionAddFullTextIndex:  bf.AddFullTextIndex,
	ActionCreateHybridIndex: bf.CreateHybridIndex,
}
