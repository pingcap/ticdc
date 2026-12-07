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

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/structure"
	"github.com/pingcap/tidb/pkg/tablecodec"
)

func schemaVersionKey() []byte {
	return structure.NewStructure(nil, nil, []byte("m")).EncodeStringDataKey([]byte("SchemaVersionKey"))
}

func schemaDiffPrefix() []byte {
	// Diff versions are decimal keys in TiDB's string-data namespace. Use an
	// encoded interval, not a byte prefix of a mem-comparable encoded string.
	return structure.NewStructure(nil, nil, []byte("m")).EncodeStringDataKey([]byte("Diff:"))
}

func schemaRefreshSpans(keyspaceID uint32) ([]heartbeatpb.TableSpan, error) {
	start, _, err := common.GetKeyspaceTableRange(keyspaceID, common.JobTableID)
	if err != nil {
		return nil, err
	}
	prefix := start[:len(start)-len(tablecodec.GenTableRecordPrefix(common.JobTableID))]
	withPrefix := func(key []byte) []byte { return append(append([]byte(nil), prefix...), key...) }
	key := withPrefix(schemaVersionKey())
	end := append(append([]byte(nil), key...), 0)
	diffEnd := structure.NewStructure(nil, nil, []byte("m")).EncodeStringDataKey([]byte("Diff;"))
	return []heartbeatpb.TableSpan{
		{KeyspaceID: keyspaceID, TableID: common.JobTableID, StartKey: common.ToComparableKey(key), EndKey: common.ToComparableKey(end)},
		{
			KeyspaceID: keyspaceID, TableID: common.JobTableID,
			StartKey: common.ToComparableKey(withPrefix(schemaDiffPrefix())), EndKey: common.ToComparableKey(withPrefix(diffEnd)),
		},
	}, nil
}

func (p *ddlJobFetcher) schemaRefreshEntry(entry *common.RawKVEntry) bool {
	key := commonEvent.RemoveKeyspacePrefix(entry.Key)
	if bytes.Equal(key, schemaVersionKey()) {
		// The counter can be allocated before its diff transaction. The diff
		// subscription is the authoritative refresh boundary in both paths.
		return true
	}
	diffEnd := structure.NewStructure(nil, nil, []byte("m")).EncodeStringDataKey([]byte("Diff;"))
	if bytes.Compare(key, schemaDiffPrefix()) < 0 || bytes.Compare(key, diffEnd) >= 0 {
		return false
	}
	if entry.OpType != common.OpTypePut {
		return true
	}
	var diff model.SchemaDiff
	if err := json.Unmarshal(entry.Value, &diff); err != nil {
		// Do not allow a malformed metadata control entry to advance resolved.
		p.cacheDDLEvent(DDLJobWithCommitTs{
			Job:      &model.Job{BinlogInfo: &model.HistoryInfo{FinishedTS: entry.CRTs}},
			CommitTs: entry.CRTs, Err: errors.WrapError(errors.ErrUnmarshalFailed, err),
		})
		return true
	}
	// TiDB/BR 8.5+ uses these global and scoped refresh protocols. Ordinary
	// DDLs also update SchemaVersionKey; a counter change is not a restore.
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
