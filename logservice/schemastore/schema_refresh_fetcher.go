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
	"bytes"
	"encoding/json"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/structure"
)

// TiDB stores schema diffs under Diff:<decimal version>. Encode both bounds
// because encoding the prefix alone adds padding that versioned keys lack.
var (
	schemaDiffStart = structure.NewStructure(nil, nil, []byte("m")).EncodeStringDataKey([]byte("Diff:"))
	schemaDiffEnd   = structure.NewStructure(nil, nil, []byte("m")).EncodeStringDataKey([]byte("Diff;"))
)

func (p *ddlJobFetcher) schemaRefreshEntry(entry *common.RawKVEntry) bool {
	key := commonEvent.RemoveKeyspacePrefix(entry.Key)
	if bytes.Compare(key, schemaDiffStart) < 0 || bytes.Compare(key, schemaDiffEnd) >= 0 {
		return false
	}
	if entry.OpType != common.OpTypePut {
		return true
	}
	var diff model.SchemaDiff
	if err := json.Unmarshal(entry.Value, &diff); err != nil {
		// An undecodable diff could be a refresh marker. Queue the error
		// in commit order so resolved can advance only up to its boundary.
		p.cacheDDLEvent(DDLJobWithCommitTs{
			Job:      &model.Job{BinlogInfo: &model.HistoryInfo{FinishedTS: entry.CRTs}},
			CommitTs: entry.CRTs, Err: errors.WrapError(errors.ErrUnmarshalFailed, err),
		})
		return true
	}
	// Ordinary DDLs also write schema diffs. Only explicit global or scoped
	// refresh markers require a catalog read.
	globalRefresh := diff.Type == model.ActionNone && diff.RegenerateSchemaMap &&
		diff.SchemaID == -1 && diff.TableID == -1
	if !globalRefresh && diff.Type != model.ActionRefreshMeta {
		return true
	}
	schemaID, tableID := diff.SchemaID, diff.TableID
	if globalRefresh {
		schemaID, tableID = 0, 0
	}
	p.cacheDDLEvent(DDLJobWithCommitTs{Job: &model.Job{
		Type: model.ActionRefreshMeta, SchemaID: schemaID, TableID: tableID,
		BinlogInfo: &model.HistoryInfo{SchemaVersion: diff.Version, FinishedTS: entry.CRTs},
	}, CommitTs: entry.CRTs})
	return true
}
