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

package schemastore

import (
	"strings"

	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
)

func hasBRCreateMarker(query string) bool {
	const marker = "/*from(br)*/"
	query = strings.TrimSpace(query)
	return len(query) >= len(marker) && strings.EqualFold(query[:len(marker)], marker)
}

// BR generates the entire batch in one session. OnExistIgnore preserves
// the SQL but omits existing tables from the job. Match new tables in order
// without guessing a separate SQL mode for each missing entry.
func parseBRCreateBatch(job *model.Job) ([]ast.StmtNode, bool) {
	if job.SchemaName == "" || !hasBRCreateMarker(job.Query) {
		return nil, false
	}
	p := parser.New()
	p.SetSQLMode(job.SQLMode)
	stmts, _, err := p.Parse(job.Query, job.Charset, job.Collate)
	if err != nil {
		return nil, false
	}
	tables := job.BinlogInfo.MultipleTableInfos
	n := 0
	for _, stmt := range stmts {
		if !hasBRCreateMarker(stmt.OriginalText()) {
			return nil, false
		}
		switch create := stmt.(type) {
		case *ast.CreateTableStmt:
			if n < len(tables) && tables[n].Name.L == create.Table.Name.L {
				stmts[n] = stmt
				n++
			}
		case *ast.CreateSequenceStmt, *ast.CreateViewStmt:
			// No physical table to schedule.
		default:
			return nil, false
		}
	}
	return stmts[:n], true
}

// isBRMetadataOnlyDDL recognizes internal DDL against a prepared downstream
// baseline. Keep the job for schema history, barriers and eligibility changes.
// Batched CREATEs are classified by parseBRCreateBatch.
func isBRMetadataOnlyDDL(job *model.Job) bool {
	switch job.Type {
	case model.ActionAddIndex, filter.ActionAddFullTextIndex, model.ActionDropIndex, model.ActionAddPrimaryKey,
		model.ActionDropPrimaryKey, model.ActionAddForeignKey, model.ActionDropForeignKey:
		return strings.HasPrefix(strings.TrimSpace(job.Query), "/*br:repair-index*/")
	case model.ActionCreateSchema, model.ActionCreateTable, model.ActionCreateView:
		// BR creates individual views through the table entry point.
		// shouldSkipDDL already filters out CREATE SEQUENCE.
	default:
		return false
	}
	info := job.BinlogInfo
	if info == nil || !hasBRCreateMarker(job.Query) {
		return false
	}
	if job.Type != model.ActionCreateSchema && info.TableInfo == nil {
		return false
	}
	return job.SchemaName != "" || info.DBInfo != nil && info.DBInfo.Name.O != ""
}
