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

	"github.com/pingcap/tidb/pkg/meta/model"
)

// isRestoreSnapshotDDL recognizes BR snapshot CREATE statements. The sink must
// already contain the restored baseline; only metadata is replayed here. Index
// and foreign-key repair statements keep their ordinary replication policy.
func (s *keyspaceSchemaStore) isRestoreSnapshotDDL(job *model.Job) bool {
	switch job.Type {
	case model.ActionCreateSchema, model.ActionCreateTable, model.ActionCreateTables:
	default:
		return false
	}
	query := strings.ToLower(strings.TrimSpace(job.Query))
	const marker = "/*from(br)*/"
	if !strings.HasPrefix(query, marker) || job.BinlogInfo == nil {
		return false
	}
	schema := job.SchemaName
	if schema == "" && job.BinlogInfo.DBInfo != nil {
		schema = job.BinlogInfo.DBInfo.Name.O
	}
	var tables []string
	if job.Type == model.ActionCreateTables {
		for _, info := range job.BinlogInfo.MultipleTableInfos {
			tables = append(tables, info.Name.O)
		}
	} else if job.Type == model.ActionCreateTable && job.BinlogInfo.TableInfo != nil {
		tables = append(tables, job.BinlogInfo.TableInfo.Name.O)
	}
	if schema == "" || (job.Type != model.ActionCreateSchema && len(tables) == 0) {
		return false
	}
	if job.Type == model.ActionCreateTables {
		statements, err := parseCreateTableQueries(job)
		if err != nil || len(statements) != len(tables) {
			return false
		}
		for _, statement := range statements {
			if !strings.HasPrefix(strings.ToLower(strings.TrimSpace(statement.Text())), marker) {
				return false
			}
		}
	}
	return true
}
