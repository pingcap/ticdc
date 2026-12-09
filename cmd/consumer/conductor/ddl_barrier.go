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
	"cmp"
	"slices"
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"go.uber.org/zap"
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
	var schemaName, tableName string
	if info != nil {
		schemaName = info.GetSchemaName()
		tableName = info.GetTableName()
	}
	return b.blocksTable(tableID, schemaName, tableName)
}

func (b ddlBarrier) blocksTable(tableID int64, schemaName, tableName string) bool {
	switch b.scope {
	case ddlScopeAll:
		return true
	case ddlScopeDB:
		if schemaName == "" {
			return true
		}
		return strings.EqualFold(schemaName, b.schema)
	case ddlScopeTables:
		if tableID != 0 && slices.Contains(b.tableIDs, tableID) {
			return true
		}
		if tableName == "" {
			return len(b.tableIDs) == 0
		}
		for _, target := range b.tables {
			if (target.SchemaName == "" || schemaName == "" || strings.EqualFold(schemaName, target.SchemaName)) &&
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

func setDDLTableNames(ddl *event.DDLEvent) {
	// Decoder table IDs describe metadata already observed, not the complete
	// scope of rename, exchange, or CREATE TABLE LIKE. Extract their logical names.
	switch model.ActionType(ddl.Type) {
	case model.ActionRenameTable, model.ActionRenameTables, model.ActionExchangeTablePartition, model.ActionCreateTable, model.ActionDropTable:
		stmt, err := parser.New().ParseOneStmt(ddl.Query, "", "")
		if err != nil {
			log.Panic("consumer DDL query parsing failed", zap.String("query", ddl.Query), zap.Error(err))
		}

		switch stmt := stmt.(type) {
		case *ast.CreateTableStmt:
			// CREATE fences its new table and, for LIKE or FOREIGN KEY, the referenced tables.
			ddl.BlockedTables = &event.InfluencedTables{InfluenceType: event.InfluenceTypeNormal}
			var refs []*ast.TableName
			if stmt.ReferTable != nil {
				refs = append(refs, stmt.ReferTable)
			}
			for _, constraint := range stmt.Constraints {
				if constraint.Tp == ast.ConstraintForeignKey && constraint.Refer != nil && constraint.Refer.Table != nil {
					refs = append(refs, constraint.Refer.Table)
				}
			}
			for _, col := range stmt.Cols {
				for _, opt := range col.Options {
					if opt.Tp == ast.ColumnOptionReference && opt.Refer != nil && opt.Refer.Table != nil {
						refs = append(refs, opt.Refer.Table)
					}
				}
			}
			if len(refs) != 0 {
				ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, stmt.Table)
				ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, refs...)
			}
		case *ast.DropTableStmt:
			ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, stmt.Tables...)
		case *ast.RenameTableStmt:
			for _, pair := range stmt.TableToTables {
				ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, pair.OldTable, pair.NewTable)
			}
		case *ast.AlterTableStmt:
			ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, stmt.Table)
			for _, spec := range stmt.Specs {
				if spec.Tp == ast.AlterTableExchangePartition || spec.Tp == ast.AlterTableRenameTable {
					ddl.BlockedTableNames = appendDDLTableNames(ddl.BlockedTableNames, ddl.SchemaName, spec.NewTable)
				}
			}
		}
	}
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

func appendDDLTableNames(names []event.SchemaTableName, defaultSchema string, tables ...*ast.TableName) []event.SchemaTableName {
	for _, table := range tables {
		if table == nil {
			continue
		}

		names = append(names, event.SchemaTableName{
			SchemaName: cmp.Or(table.Schema.O, defaultSchema),
			TableName:  table.Name.O,
		})
	}

	return names
}
