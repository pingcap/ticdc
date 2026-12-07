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
// See the License for the specific language governing permissions and
// limitations under the License.

package schemastore

import (
	"slices"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/tidb/pkg/meta/model"
)

func isKeylessRepairType(kind model.ActionType) bool {
	switch kind {
	case model.ActionAddIndex, model.ActionDropIndex, model.ActionAddForeignKey, model.ActionDropForeignKey:
		return true
	case model.ActionMultiSchemaChange:
		// Adding a foreign key can also create its supporting index.
		return true
	}
	return false
}

// A table that lost its last replication key still exists downstream. Preserve
// index/FK repair SQL while its DML dispatchers are absent. ExtraTableInfo keeps
// the last eligible schema, using the existing durable representation also used
// by the key-loss event; no new table or start timestamp is manufactured.
func (e *PersistedDDLEvent) isKeylessRepairDDL() bool {
	return isKeylessRepairType(model.ActionType(e.Type)) && !e.TableLostReplicationKey &&
		e.TableInfo != nil && !common.OriginalHasPKOrNotNullUK(e.TableInfo) &&
		e.ExtraTableInfo != nil && e.ExtraTableInfo.HasPKOrNotNullUK
}

func (p *persistentStorage) enrichKeylessRepairDDL(event *PersistedDDLEvent) {
	if !isKeylessRepairType(model.ActionType(event.Type)) || event.TableInfo == nil ||
		common.OriginalHasPKOrNotNullUK(event.TableInfo) || event.TableLostReplicationKey {
		return
	}
	id := event.TableID
	if isPartitionTable(event.TableInfo) && len(event.TableInfo.Partition.Definitions) > 0 {
		id = event.TableInfo.Partition.Definitions[0].ID
	}
	p.mu.RLock()
	history := slices.Clone(p.tablesDDLHistory[id])
	snap := p.db.NewSnapshot()
	p.mu.RUnlock()
	defer func() { _ = snap.Close() }()
	for _, ts := range slices.Backward(history) {
		previous := readPersistedDDLEventWithEncryption(snap, ts, p.encryptionManager, p.keyspaceID)
		if previous.TableLostReplicationKey || previous.isKeylessRepairDDL() {
			event.ExtraTableInfo = previous.ExtraTableInfo
			return
		}
		switch model.ActionType(previous.Type) {
		case model.ActionCreateTable, model.ActionDropTable, model.ActionTruncateTable:
			return
		}
		if previous.TableAcquiredReplicationKey {
			return
		}
	}
}
