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
)

// isBRMetadataOnlyDDL recognizes internal DDL against a prepared downstream
// baseline. Keep the job for schema history, barriers and eligibility changes.
// For batched CREATE, use the original statements saved by the DDL handler.
// SQL rewriting can strip markers and a batch may mix BR and user statements.
func isBRMetadataOnlyDDL(job *model.Job, originalQueries []string) bool {
	switch job.Type {
	case model.ActionAddIndex, filter.ActionAddFullTextIndex, model.ActionDropIndex, model.ActionAddPrimaryKey,
		model.ActionDropPrimaryKey, model.ActionAddForeignKey, model.ActionDropForeignKey:
		return strings.HasPrefix(strings.TrimSpace(job.Query), "/*br:repair-index*/")
	case model.ActionCreateSchema, model.ActionCreateTable, model.ActionCreateTables:
	default:
		return false
	}
	marked := func(query string) bool {
		const marker = "/*from(br)*/"
		query = strings.TrimSpace(query)
		return len(query) >= len(marker) && strings.EqualFold(query[:len(marker)], marker)
	}
	info := job.BinlogInfo
	if !marked(job.Query) || info == nil {
		return false
	}
	if job.SchemaName == "" && (info.DBInfo == nil || info.DBInfo.Name.O == "") {
		return false
	}
	if job.Type == model.ActionCreateTable {
		return info.TableInfo != nil
	}
	if job.Type == model.ActionCreateTables {
		if len(originalQueries) == 0 || len(originalQueries) != len(info.MultipleTableInfos) {
			return false
		}
		for _, query := range originalQueries {
			if !marked(query) {
				return false
			}
		}
	}
	return true
}
