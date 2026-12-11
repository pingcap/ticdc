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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package conductor

import (
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/meta/model"
)

type ddlScope uint8

const (
	ddlScopeTables ddlScope = iota
	ddlScopeDB
	ddlScopeAll
)

type ddlBarrier struct {
	// event is the underlying DDL event represented by this barrier.
	event *event.DDLEvent
	// commitTs stores the DDL CommitTs boundary enforced before/after affected tables.
	commitTs uint64
	// scope identifies the granularity of this barrier (tables, schema, or global).
	scope ddlScope
	// schema names the target database when scope is ddlScopeDB.
	schema string
	// tableIDs lists physical table IDs blocked when scope is ddlScopeTables.
	tableIDs []int64
	// tables lists logical schema.table names blocked when scope is ddlScopeTables.
	tables []event.SchemaTableName
}

func (b *ddlBarrier) setDBOrAllScope(schema string) {
	b.scope = ddlScopeAll
	if schema != "" {
		b.scope = ddlScopeDB
		b.schema = schema
	}
}

func newDDLBarrier(ddl *event.DDLEvent) ddlBarrier {
	barrier := ddlBarrier{
		event:    ddl,
		commitTs: ddl.GetCommitTs(),
	}
	action := model.ActionType(ddl.Type)
	if (ddl.BlockedTables != nil && ddl.BlockedTables.InfluenceType == event.InfluenceTypeAll) ||
		action == model.ActionCreateView {
		barrier.scope = ddlScopeAll
		return barrier
	}

	if (ddl.BlockedTables != nil && ddl.BlockedTables.InfluenceType == event.InfluenceTypeDB) ||
		action == model.ActionCreateSchema ||
		action == model.ActionDropSchema ||
		action == model.ActionModifySchemaCharsetAndCollate ||
		action == model.ActionRecoverSchema {
		barrier.setDBOrAllScope(ddl.SchemaName)
		return barrier
	}

	var tableIDs []int64
	addID := func(id int64) {
		if id != 0 && !slices.Contains(tableIDs, id) {
			tableIDs = append(tableIDs, id)
		}
	}
	if ddl.BlockedTables != nil {
		for _, id := range ddl.BlockedTables.TableIDs {
			addID(id)
		}
	}
	if ddl.TableInfo != nil {
		addID(ddl.TableInfo.TableName.TableID)
	}
	for _, info := range ddl.MultipleTableInfos {
		if info != nil {
			addID(info.TableName.TableID)
		}
	}

	var tables []event.SchemaTableName
	addTable := func(schema, table string) {
		if table == "" {
			return
		}
		target := event.SchemaTableName{SchemaName: schema, TableName: table}
		if !slices.Contains(tables, target) {
			tables = append(tables, target)
		}
	}
	addTable(ddl.SchemaName, ddl.TableName)
	addTable(ddl.ExtraSchemaName, ddl.ExtraTableName)
	for _, name := range ddl.BlockedTableNames {
		addTable(name.SchemaName, name.TableName)
	}
	if ddl.TableInfo != nil {
		addTable(ddl.TableInfo.GetSchemaName(), ddl.TableInfo.GetTableName())
	}
	for _, info := range ddl.MultipleTableInfos {
		if info != nil {
			addTable(info.GetSchemaName(), info.GetTableName())
		}
	}

	if len(tableIDs) == 0 && len(tables) == 0 {
		barrier.setDBOrAllScope(ddl.SchemaName)
		return barrier
	}

	barrier.scope = ddlScopeTables
	barrier.tableIDs = tableIDs
	barrier.tables = tables
	return barrier
}

func (b ddlBarrier) blocks(tableID int64, info *common.TableInfo) bool {
	return b.blocksTable(tableID, info.GetSchemaName(), info.GetTableName())
}

func (b ddlBarrier) blocksTable(tableID int64, schemaName, tableName string) bool {
	switch b.scope {
	case ddlScopeAll:
		return true
	case ddlScopeDB:
		return strings.EqualFold(schemaName, b.schema)
	case ddlScopeTables:
		if slices.Contains(b.tableIDs, tableID) {
			return true
		}
		for _, target := range b.tables {
			if (target.SchemaName == "" || strings.EqualFold(schemaName, target.SchemaName)) &&
				strings.EqualFold(tableName, target.TableName) {
				return true
			}
		}
		return false
	default:
		return true
	}
}

func isIndependentCreateDDL(ddl *event.DDLEvent) bool {
	switch model.ActionType(ddl.Type) {
	case model.ActionCreateSchema:
		return true
	case model.ActionCreateTable:
		return len(ddl.BlockedTableNames) == 0
	default:
		return false
	}
}

func ddlMatchesSchema(b ddlBarrier, schema string) bool {
	if b.event.SchemaName != "" && strings.EqualFold(b.event.SchemaName, schema) {
		return true
	}
	return slices.ContainsFunc(b.tables, func(t event.SchemaTableName) bool {
		return t.SchemaName == "" || strings.EqualFold(t.SchemaName, schema)
	})
}

func ddlBarriersConflict(earlier, later ddlBarrier) bool {
	if earlier.scope == ddlScopeAll || later.scope == ddlScopeAll {
		return true
	}
	if later.scope == ddlScopeDB {
		if earlier.scope == ddlScopeDB {
			return strings.EqualFold(earlier.schema, later.schema)
		}
		return ddlMatchesSchema(earlier, later.schema)
	}
	if earlier.scope == ddlScopeDB {
		return ddlMatchesSchema(later, earlier.schema)
	}
	if slices.ContainsFunc(later.tableIDs, func(id int64) bool {
		return slices.Contains(earlier.tableIDs, id)
	}) {
		return true
	}
	return slices.ContainsFunc(earlier.tables, func(ta event.SchemaTableName) bool {
		return slices.ContainsFunc(later.tables, func(tb event.SchemaTableName) bool {
			return (ta.SchemaName == "" || tb.SchemaName == "" || strings.EqualFold(ta.SchemaName, tb.SchemaName)) &&
				strings.EqualFold(ta.TableName, tb.TableName)
		})
	})
}

func ddlProcessedTables(ddlEvent *event.DDLEvent) []event.SchemaTableName {
	var tables []event.SchemaTableName
	add := func(schema, table string) {
		if schema == "" && table == "" {
			return
		}

		entry := event.SchemaTableName{SchemaName: schema, TableName: table}
		if !slices.Contains(tables, entry) {
			tables = append(tables, entry)
		}
	}
	add(ddlEvent.SchemaName, ddlEvent.TableName)
	add(ddlEvent.ExtraSchemaName, ddlEvent.ExtraTableName)

	// CREATE TABLE ... LIKE ... only fences the referenced table at the DDL
	// barrier; it does not bump the source table's Storage TableVersion.
	if model.ActionType(ddlEvent.Type) != model.ActionCreateTable {
		for _, name := range ddlEvent.BlockedTableNames {
			add(name.SchemaName, name.TableName)
		}
	}

	for _, info := range ddlEvent.MultipleTableInfos {
		if info != nil {
			add(info.GetSchemaName(), info.GetTableName())
		}
	}

	return tables
}

// ddlKey identifies one DDL independently of the partition that delivered it.
// Split DDLs can share a timestamp and table, so Query is part of the identity.
type ddlKey struct {
	commitTs uint64
	schema   string
	table    string
	query    string
}

func ddlKeyOf(ddl *event.DDLEvent) ddlKey {
	return ddlKey{
		commitTs: ddl.GetCommitTs(),
		schema:   ddl.SchemaName,
		table:    ddl.TableName,
		query:    ddl.Query,
	}
}

func (b ddlBarrier) matchesTable(tableID int64, name event.SchemaTableName) bool {
	if slices.Contains(b.tableIDs, tableID) {
		return true
	}
	return slices.ContainsFunc(b.tables, func(target event.SchemaTableName) bool {
		return (target.SchemaName == "" || strings.EqualFold(name.SchemaName, target.SchemaName)) &&
			strings.EqualFold(name.TableName, target.TableName)
	})
}
