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
	"encoding/binary"
	"slices"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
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
	return e.hasOnlyKeylessRepairOperations() && !e.TableLostReplicationKey &&
		e.TableInfo != nil && !common.OriginalHasPKOrNotNullUK(e.TableInfo) &&
		e.ExtraTableInfo != nil && e.ExtraTableInfo.HasPKOrNotNullUK
}

func (p *persistentStorage) enrichKeylessRepairDDL(event *PersistedDDLEvent) error {
	if !isKeylessRepairType(model.ActionType(event.Type)) || event.TableInfo == nil ||
		common.OriginalHasPKOrNotNullUK(event.TableInfo) || event.TableLostReplicationKey {
		return nil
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
	eventKey, err := ddlJobKey(event.FinishedTs)
	if err != nil {
		return errors.WrapError(errors.ErrMarshalFailed, err)
	}
	// A later persisted DDL may already have cleared/replaced the current
	// provenance before a crash. Reuse this event's durable decision on replay.
	// New DDLs use the logical-table record that survives partition changes/GC.
	for _, plainKey := range [][]byte{eventKey, keylessRepairKey(event.TableID)} {
		value, closer, key, err := getValueWithMaskKey(snap, plainKey)
		if err == nil {
			value, err = decryptValueIfNeeded(key, value, p.encryptionManager, p.keyspaceID)
			if err != nil {
				_ = closer.Close()
				return errors.WrapError(errors.ErrUnmarshalFailed, err)
			}
			previous := unmarshalPersistedDDLEvent(value)
			_ = closer.Close()
			if previous.TableID == event.TableID && previous.FinishedTs <= event.FinishedTs && previous.ExtraTableInfo != nil {
				event.ExtraTableInfo = previous.ExtraTableInfo
				return nil
			}
		} else if !errors.Is(err, pebble.ErrNotFound) {
			return errors.WrapError(errors.ErrMetaOpFailed, err)
		}
	}
	for _, ts := range slices.Backward(history) {
		previous := readPersistedDDLEventWithEncryption(snap, ts, p.encryptionManager, p.keyspaceID)
		if previous.TableLostReplicationKey || previous.isKeylessRepairDDL() {
			event.ExtraTableInfo = previous.ExtraTableInfo
			return nil
		}
		switch model.ActionType(previous.Type) {
		case model.ActionCreateTable, model.ActionDropTable, model.ActionTruncateTable:
			return nil
		}
		if previous.TableAcquiredReplicationKey {
			return nil
		}
	}
	return nil
}

// Mixed ALTERs are filtered while keyless: column clauses may refer to changes
// that were never replicated. Repair-only index/FK batches remain deliverable.
func (e *PersistedDDLEvent) hasOnlyKeylessRepairOperations() bool {
	if model.ActionType(e.Type) != model.ActionMultiSchemaChange {
		return isKeylessRepairType(model.ActionType(e.Type))
	}
	stmt, err := parser.New().ParseOneStmt(e.Query, "", "")
	if err != nil {
		return false
	}
	alter, ok := stmt.(*ast.AlterTableStmt)
	if !ok || len(alter.Specs) == 0 {
		return false
	}
	for _, spec := range alter.Specs {
		switch spec.Tp {
		case ast.AlterTableDropIndex, ast.AlterTableDropForeignKey, ast.AlterTableDropPrimaryKey:
		case ast.AlterTableAddConstraint:
			if spec.Constraint == nil {
				return false
			}
			switch spec.Constraint.Tp {
			case ast.ConstraintPrimaryKey, ast.ConstraintKey, ast.ConstraintIndex,
				ast.ConstraintUniq, ast.ConstraintUniqKey, ast.ConstraintUniqIndex, ast.ConstraintForeignKey:
			default:
				return false
			}
		default:
			return false
		}
	}
	return true
}

const keylessRepairKeyPrefix = "kr_"

func keylessRepairKey(tableID int64) []byte {
	key := make([]byte, len(keylessRepairKeyPrefix)+8)
	copy(key, keylessRepairKeyPrefix)
	binary.BigEndian.PutUint64(key[len(keylessRepairKeyPrefix):], uint64(tableID))
	return key
}
