// Copyright 2025 PingCAP, Inc.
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
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/tidb/pkg/meta/model"
)

//go:generate msgp

// TODO: use msgp.Raw to do version management
type PersistedDDLEvent struct {
	ID   int64 `msg:"id"`
	Type byte  `msg:"type"`

	// SchemaID is from upstream Job.SchemaID, it corresponds to TableID
	// it is the DB id of the table after the ddl
	SchemaID int64 `msg:"schema_id"`
	// TableID is from upstream Job.TableID
	// - for most ddl types which just involve a single table id, it is the table id of the table
	// - for ExchangeTablePartition, it is the table id of the normal table before exchange
	//   and it is one of of the partition ids after exchange
	// - for TruncateTable, it the table ID of the old table
	TableID int64 `msg:"table_id"`
	// SchemaName corresponds to SchemaID
	SchemaName string `msg:"schema_name"`
	// TableName corresponds to TableID
	TableName string `msg:"table_name"`

	// ExtraSchemaID corresponds to ExtraTableID
	ExtraSchemaID int64 `msg:"extra_schema_id"`
	// - for ExchangeTablePartition, it is the table id of the partition table
	// - for TruncateTable, it the table ID of the new table
	ExtraTableID int64 `msg:"extra_table_id"`
	// ExtraSchemaName corresponds to ExtraSchemaID
	// - for RenameTable, it is the schema name of the old table
	ExtraSchemaName string `msg:"extra_schema_name"`
	// ExtraTableName corresponds to ExtraTableID
	// - for RenameTable, it is the table name of the old table
	ExtraTableName string `msg:"extra_table_name"`

	// the following fields are only used for RenameTables
	SchemaIDs        []int64  `msg:"schema_ids"`
	SchemaNames      []string `msg:"schema_names"`
	ExtraSchemaIDs   []int64  `msg:"extra_schema_ids"`
	ExtraSchemaNames []string `msg:"extra_schema_names"`
	ExtraTableNames  []string `msg:"extra_table_names"`

	// the following fields are only set when the ddl job involves a partition table
	// it is the partition info of the table before this ddl
	PrevPartitions []int64 `msg:"prev_partitions"`
	// ReferTablePartitionIDs is only set for CREATE TABLE ... LIKE ... when the referenced table is partitioned.
	// It records the physical partition IDs of the referenced table.
	ReferTablePartitionIDs []int64 `msg:"refer_table_partitions"`

	// Query is normalized for downstream execution. OriginalQuery preserves the
	// DDL job query for ignore-sql matching before normalization.
	Query         string `msg:"query"`
	OriginalQuery string `msg:"original_query"`
	// OriginalQueries holds the upstream CREATE statements without batch separators,
	// in MultipleTableInfos order. Older records fall back to the job query.
	OriginalQueries []string `msg:"original_queries"`
	SchemaVersion   int64    `msg:"schema_version"`
	FinishedTs      uint64   `msg:"finished_ts"`
	StartTs         uint64   `msg:"start_ts"`

	DBInfo *model.DBInfo `msg:"-"`
	// it is from upstream job.TableInfo
	// - for most ddl types which just involve a single table id, it is the table info of the table after the ddl
	// - for ExchangeTablePartition, it is the table info of the partition table after exchange
	//   note: ExtraTableID is the partition table id. (it is a little tricky)
	TableInfo      *model.TableInfo `msg:"-"`
	TableInfoValue []byte           `msg:"table_info_value"`
	// - for ExchangeTablePartition, it is the the info of the normal table before exchange
	//   and we derive the normal table info after exchange from this field(by clone it with a different table id)
	// - for TableLostReplicationKey, it is the table info before losing the key
	// - for keyless index/FK repair, it is the last eligible schema used only for DDL filtering
	ExtraTableInfo      *common.TableInfo `msg:"-"`
	ExtraTableInfoValue []byte            `msg:"extra_table_info_value"`
	// the following fields are just used for CreateTables and RenameTables
	MultipleTableInfos      []*model.TableInfo `msg:"-"`
	MultipleTableInfosValue [][]byte           `msg:"multi_table_info_value"`

	// TODO: do we need the following two fields?
	BDRRole        string `msg:"bdr_role"`
	CDCWriteSource uint64 `msg:"cdc_write_source"`

	// IndexIDs store the add index ids in SQL order for add index and multi schema change DDLs.
	// MySQL sink uses them to recover anonymous index names.
	IndexIDs []int64 `msg:"index_ids"`

	// TableAcquiredReplicationKey records acquisition of a primary key or non-null
	// unique key, independently of changefeed filters and force replication.
	// Keep the existing message key so previously persisted events remain readable.
	TableAcquiredReplicationKey bool `msg:"table_became_eligible"`
	// TableLostReplicationKey records loss of the last usable replication key.
	// ExtraTableInfo holds the pre-DDL schema for filtering the removal event.
	TableLostReplicationKey bool `msg:"table_lost_replication_key"`

	// Catalog is an internal metadata refresh, never downstream SQL. All databases
	// from one refresh transaction share a record because DDL keys are commit-ts.
	Catalog []SchemaCatalog `msg:"catalog"`
	// CatalogBefore retains the prior membership of the refreshed scope. It
	// drives ordered dispatcher removal without discarding pre-refresh history.
	CatalogBefore         []SchemaCatalog `msg:"catalog_before"`
	CatalogDroppedSchemas []int64         `msg:"catalog_dropped_schemas"`
	// Historical metadata repair must not admit tables at a guessed timestamp.
	CatalogAdmission bool `msg:"catalog_admission"`
	// The downstream already contains the final PiTR baseline. Replaying an
	// intermediate snapshot CREATE can resurrect objects deleted in its logs.
	RestoreSnapshotDDL bool `msg:"restore_snapshot_ddl"`

	// RepairBase preserves the loss DDL before/after schemas independently of
	// eligibility filtering. The stored payload is JSON encoded TiDB metadata.
	RepairBase      *keylessRepairBase `msg:"-"`
	RepairBaseValue []byte             `msg:"repair_base"`
}

type SchemaCatalog struct {
	SchemaID    int64              `msg:"schema_id"`
	SchemaName  string             `msg:"schema_name"`
	Tables      []*model.TableInfo `msg:"-"`
	TableValues [][]byte           `msg:"tables"`
	// NewTableIDs is fixed before publishing the event, so replay and duplicate
	// delivery make the same admission decision as the original application.
	NewTableIDs []int64 `msg:"new_table_ids"`
}

// queryForFilter keeps classic filtering semantics for rewritten special DDLs
// and uses upstream SQL for other DDLs, with a fallback for older records.
func (e *PersistedDDLEvent) queryForFilter() string {
	switch model.ActionType(e.Type) {
	case model.ActionDropTable, model.ActionDropView, model.ActionExchangeTablePartition:
		return e.Query
	}
	if e.OriginalQuery != "" {
		return e.OriginalQuery
	}
	// Events persisted before OriginalQuery was added only have Query.
	return e.Query
}

// TODO: use msgp.Raw to do version management
type PersistedTableInfoEntry struct {
	SchemaID       int64  `msg:"schema_id"`
	SchemaName     string `msg:"schema_name"`
	TableInfoValue []byte `msg:"table_info_value"`
}

type UpperBoundMeta struct {
	FinishedDDLTs uint64 `msg:"finished_ddl_ts"`
	SchemaVersion int64  `msg:"schema_version"`
	ResolvedTs    uint64 `msg:"resolved_ts"`
}

//msgp:ignore BasicDatabaseInfo
type BasicDatabaseInfo struct {
	Name   string
	Tables map[int64]bool
}

//msgp:ignore BasicTableInfo
type BasicTableInfo struct {
	SchemaID int64
	Name     string
}

type BasicPartitionInfo map[int64]interface{}

func (info BasicPartitionInfo) AddPartitionIDs(ids ...int64) {
	for _, id := range ids {
		info[id] = nil
	}
}

func (info BasicPartitionInfo) RemovePartitionIDs(ids ...int64) {
	for _, id := range ids {
		delete(info, id)
	}
}

//msgp:ignore DDLJobWithCommitTs
type DDLJobWithCommitTs struct {
	Err error
	Job *model.Job
	// the commitTs of the rawKVEntry which contains the DDL job, which euqals to Job.BinlogInfo.FinishedTS
	CommitTs uint64
}
