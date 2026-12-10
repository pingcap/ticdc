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

// BR repairs each ingested index in its own concurrent task. DROP and ADD
// are separate DDLs, so repairs of one table can interleave:
//
//   Primary-key repair A          Secondary-index repair B
//   DROP INDEX PRIMARY
//                                 DROP INDEX idx_v
//                                 ADD INDEX idx_v(v)
//   ADD PRIMARY KEY(id)
//
// While the last replication key is absent, downstream still needs repair
// DDLs for a previously replicated table. A never-eligible table must remain
// excluded. Retain key-loss provenance locally; if a fresh capture lacks it,
// recover historical proof only after applying the changefeed's table filter.
// Missing proof must not block shared schema ingestion or unrelated feeds.

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"slices"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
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
		e.ExtraTableInfo != nil && e.ExtraTableInfo.HasPKOrNotNullUK && e.repairColumnsAvailable()
}

func (e *PersistedDDLEvent) isKeylessRepairCandidate() bool {
	return isKeylessRepairType(model.ActionType(e.Type)) && e.TableInfo != nil &&
		!common.OriginalHasPKOrNotNullUK(e.TableInfo) && !e.TableLostReplicationKey
}

func (p *persistentStorage) enrichKeylessRepairDDL(event *PersistedDDLEvent) error {
	_, err := p.loadKeylessRepairBase(event)
	return err
}

// loadKeylessRepairBase uses only local, timestamped proof. Ingestion must
// accept unknown candidates without depending on upstream historical reads.
func (p *persistentStorage) loadKeylessRepairBase(event *PersistedDDLEvent) (bool, error) {
	if !event.isKeylessRepairCandidate() {
		return true, nil
	}
	failpoint.Inject("forceKeylessHistoryRecovery", func() {
		failpoint.Return(false, nil)
	})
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
		return false, errors.WrapError(errors.ErrMarshalFailed, err)
	}
	// Keep an already persisted repair decision stable during DDL replay.
	value, closer, key, err := getValueWithMaskKey(snap, eventKey)
	if err == nil {
		value, err = decryptValueIfNeeded(key, value, p.encryptionManager, p.keyspaceID)
		if err != nil {
			_ = closer.Close()
			return false, errors.WrapError(errors.ErrUnmarshalFailed, err)
		}
		previous := unmarshalPersistedDDLEvent(value)
		_ = closer.Close()
		if previous.TableID == event.TableID && previous.ExtraTableInfo != nil {
			event.ExtraTableInfo = previous.ExtraTableInfo
			event.RepairBase = previous.RepairBase
			if event.RepairBase != nil {
				return true, nil
			}
		}
	} else if !errors.Is(err, pebble.ErrNotFound) {
		return false, errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	if found, err := p.loadKeylessRepairState(snap, event); found || err != nil {
		return found, err
	}
	for _, ts := range slices.Backward(history) {
		if ts >= event.FinishedTs {
			continue
		}
		previous := readPersistedDDLEventWithEncryption(snap, ts, p.encryptionManager, p.keyspaceID)
		if previous.TableLostReplicationKey || previous.isKeylessRepairDDL() {
			setKeylessRepairBase(event, &previous)
			return true, nil
		}
		switch model.ActionType(previous.Type) {
		case model.ActionCreateTable, model.ActionDropTable, model.ActionTruncateTable:
			return true, nil
		}
		if previous.TableAcquiredReplicationKey {
			return true, nil
		}
	}
	return false, nil
}

// resolveKeylessRepairDDL runs only for a selected table-trigger candidate.
// Successful proofs (including never-eligible tables) are cached per DDL, so
// late discovery cannot overwrite another table lifetime's persisted state.
func (p *persistentStorage) resolveKeylessRepairDDL(event *PersistedDDLEvent, f filter.Filter) error {
	if f == nil || f.IsForceReplicateEnabled() ||
		f.ShouldIgnoreTable(event.SchemaName, event.TableName) ||
		!event.isKeylessRepairCandidate() || !event.hasOnlyKeylessRepairOperations() {
		return nil
	}
	if proof, ok := p.keylessRepairProofs.Load(event.FinishedTs); ok {
		cached := proof.(*PersistedDDLEvent)
		event.ExtraTableInfo, event.RepairBase = cached.ExtraTableInfo, cached.RepairBase
		return nil
	}
	known, err := p.loadKeylessRepairBase(event)
	if err != nil || known || p.kvStorage == nil {
		return err
	}
	if err := p.recoverKeylessRepairBase(event); err != nil {
		return err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if event.FinishedTs > p.gcTs {
		p.keylessRepairProofs.Store(event.FinishedTs, &PersistedDDLEvent{
			ExtraTableInfo: event.ExtraTableInfo, RepairBase: event.RepairBase,
		})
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

// Only reference columns proven to exist downstream. Keyless column DDLs are
// filtered, so current upstream metadata alone cannot prove a repair is safe.
func (e *PersistedDDLEvent) repairColumnsAvailable() bool {
	if e.RepairBase != nil {
		return e.repairColumnsAvailableIn(e.RepairBase.Before) || e.repairColumnsAvailableIn(e.RepairBase.After)
	}
	return e.repairColumnsAvailableIn(e.ExtraTableInfo.ToTiDBTableInfo())
}

func (e *PersistedDDLEvent) repairColumnsAvailableForFilter(f filter.Filter) (bool, error) {
	if e.RepairBase == nil {
		return e.repairColumnsAvailable(), nil
	}
	base := e.RepairBase
	if f == nil {
		return e.repairColumnsAvailableIn(base.After), nil
	}
	ignored, notSync, err := filterDDL(f, base.SchemaName, base.TableName, base.Query,
		model.ActionType(base.Type), base.Before, base.StartTs)
	if err != nil {
		return false, err
	}
	if ignored || notSync {
		return e.repairColumnsAvailableIn(base.Before), nil
	}
	return e.repairColumnsAvailableIn(base.After), nil
}

func (e *PersistedDDLEvent) repairColumnsAvailableIn(schema *model.TableInfo) bool {
	switch model.ActionType(e.Type) {
	case model.ActionAddIndex, model.ActionAddForeignKey, model.ActionMultiSchemaChange:
	default:
		return true
	}
	stmt, err := parser.New().ParseOneStmt(e.Query, "", "")
	if err != nil {
		return false
	}
	check := func(parts []*ast.IndexPartSpecification) bool {
		visitor := &repairColumnVisitor{event: e, schema: schema, available: true}
		for _, part := range parts {
			if _, ok := part.Accept(visitor); !ok {
				return false
			}
		}
		return visitor.available
	}
	switch stmt := stmt.(type) {
	case *ast.CreateIndexStmt:
		return check(stmt.IndexPartSpecifications)
	case *ast.AlterTableStmt:
		for _, spec := range stmt.Specs {
			if spec.Constraint != nil && !check(spec.Constraint.Keys) {
				return false
			}
		}
		return true
	}
	return false
}

type repairColumnVisitor struct {
	event     *PersistedDDLEvent
	schema    *model.TableInfo
	available bool
}

func (v *repairColumnVisitor) Enter(node ast.Node) (ast.Node, bool) {
	if name, ok := node.(*ast.ColumnName); ok {
		previous := model.FindColumnInfo(v.schema.Columns, name.Name.L)
		current := model.FindColumnInfo(v.event.TableInfo.Columns, name.Name.L)
		v.available = v.available && previous != nil && current != nil && previous.ID == current.ID &&
			previous.FieldType.Equal(&current.FieldType) && previous.GeneratedExprString == current.GeneratedExprString
	}
	return node, !v.available
}

func (v *repairColumnVisitor) Leave(node ast.Node) (ast.Node, bool) { return node, v.available }

// A versioned state is needed because a later persisted acquisition/retirement
// must not erase the proof at an earlier production initialization snapshot.
func keylessRepairVersionKey(tableID int64, ts uint64) []byte {
	key := keylessRepairKey(tableID)
	return binary.BigEndian.AppendUint64(key, ts)
}

func (p *persistentStorage) loadKeylessRepairState(snap *pebble.Snapshot, event *PersistedDDLEvent) (bool, error) {
	prefix := keylessRepairKey(event.TableID)
	iter, err := snap.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: keylessRepairKey(event.TableID + 1)})
	if err != nil {
		return false, errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	defer func() { _ = iter.Close() }()
	seek := keyWithMask(keylessRepairVersionKey(event.TableID, event.FinishedTs), math.MaxUint64)
	for valid := iter.SeekLT(seek); valid; valid = iter.Prev() {
		value, err := decryptValueIfNeeded(iter.Key(), iter.Value(), p.encryptionManager, p.keyspaceID)
		if err != nil {
			return false, errors.WrapError(errors.ErrUnmarshalFailed, err)
		}
		previous := unmarshalPersistedDDLEvent(value)
		if previous.FinishedTs > event.FinishedTs {
			continue // Legacy unversioned records sort before versioned records.
		}
		if previous.TableLostReplicationKey {
			setKeylessRepairBase(event, &previous)
		} else {
			event.ExtraTableInfo, event.RepairBase = nil, nil
		}
		return true, nil // A non-loss record ends the previous keyless lifetime.
	}
	return false, errors.WrapError(errors.ErrMetaOpFailed, iter.Error())
}

// Keep the last state at GC and all later transitions, independently of DDL GC.
func gcKeylessRepairHistory(db *pebble.DB, batch *pebble.Batch, gcTs uint64) error {
	iter, err := db.NewIter(&pebble.IterOptions{LowerBound: []byte(keylessRepairKeyPrefix), UpperBound: []byte("ks")})
	if err != nil {
		return errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	defer func() { _ = iter.Close() }()
	var owner, anchor []byte
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != len(keylessRepairKeyPrefix)+16+schemaStoreKeyMaskLen {
			continue // Preserve legacy records until a versioned state supersedes them.
		}
		prefix := key[:len(keylessRepairKeyPrefix)+8]
		if !bytes.Equal(owner, prefix) {
			owner, anchor = bytes.Clone(prefix), nil
		}
		if binary.BigEndian.Uint64(key[len(prefix):]) <= gcTs {
			if anchor != nil {
				if err := batch.Delete(anchor, pebble.NoSync); err != nil {
					return errors.WrapError(errors.ErrMetaOpFailed, err)
				}
			}
			anchor = bytes.Clone(key)
		}
	}
	return errors.WrapError(errors.ErrMetaOpFailed, iter.Error())
}

// keylessRepairBase separates the eligibility witness from schemas before/after
// the loss DDL. Event filtering decides which of those schemas was delivered.
type keylessRepairBase struct {
	Before, After                *model.TableInfo
	SchemaName, TableName, Query string
	Type                         byte
	StartTs, FinishedTs          uint64
}

func setKeylessRepairBase(event, previous *PersistedDDLEvent) {
	event.ExtraTableInfo = previous.ExtraTableInfo
	if previous.RepairBase != nil {
		event.RepairBase = previous.RepairBase
	} else if previous.TableLostReplicationKey && previous.ExtraTableInfo != nil && previous.TableInfo != nil {
		event.RepairBase = &keylessRepairBase{
			Before: previous.ExtraTableInfo.ToTiDBTableInfo(), After: previous.TableInfo,
			SchemaName: previous.SchemaName, TableName: previous.TableName,
			Query: previous.queryForFilter(), Type: previous.Type,
			StartTs: previous.StartTs, FinishedTs: previous.FinishedTs,
		}
	}
}

func marshalKeylessRepairBase(base *keylessRepairBase) ([]byte, error) {
	value, err := json.Marshal(base)
	return value, errors.WrapError(errors.ErrMarshalFailed, err)
}
