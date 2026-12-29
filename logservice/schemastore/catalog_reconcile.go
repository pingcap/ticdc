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
	"maps"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta/model"
)

func catalogPhysicalIDs(info *model.TableInfo) []int64 {
	if !info.IsBaseTable() {
		return nil
	}
	if isPartitionTable(info) {
		return getAllPartitionIDs(info)
	}
	return []int64{info.ID}
}

// Both reverse lookups require p.mu. Build once on demand and keep them
// current through the same DDL handlers that update the forward maps.
func (p *persistentStorage) previousNameOwner(schemaID int64, name string) int64 {
	db := p.databaseMap[schemaID]
	if db == nil {
		return 0
	}
	if db.tableIDsByName == nil {
		db.tableIDsByName = make(map[string]int64, len(db.Tables))
		for id := range db.Tables {
			db.tableIDsByName[strings.ToLower(p.tableMap[id].Name)] = id
		}
	}
	return db.tableIDsByName[name]
}

func (p *persistentStorage) ensurePartitionOwners() {
	if p.partitionOwners != nil {
		return
	}
	p.partitionOwners = make(map[int64]int64, len(p.partitionMap))
	for owner, parts := range p.partitionMap {
		for part := range parts {
			p.partitionOwners[part] = owner
		}
	}
}

// Refresh only the notified scope. BR refreshes the destination before it
// permits writes. A source-first removal drains the old dispatcher at its
// barrier. The destination admits the ID at refresh or unlock.
// A destination-first refresh must also retire any prior local owner.
func (p *persistentStorage) captureCatalogBefore(raw *PersistedDDLEvent, schemaID, tableID int64) error {
	if tableID > 0 {
		p.mu.Lock()
		defer p.mu.Unlock()
	} else {
		p.mu.RLock()
		defer p.mu.RUnlock()
	}

	selected := make(map[int64]bool)
	if tableID > 0 {
		if old := p.tableMap[tableID]; old != nil && old.SchemaID == schemaID {
			selected[tableID] = true
		}
	} else if schemaID <= 0 || len(raw.Catalog) == 0 {
		// Only a global refresh or a dropped database covers every old table.
		live := make(map[int64]bool, len(raw.Catalog))
		for _, db := range raw.Catalog {
			live[db.SchemaID] = true
		}
		for id, db := range p.databaseMap {
			if schemaID > 0 && schemaID != id {
				continue
			}
			maps.Copy(selected, db.Tables)
			if !live[id] {
				raw.CatalogDroppedSchemas = append(raw.CatalogDroppedSchemas, id)
			}
		}
		slices.Sort(raw.CatalogDroppedSchemas)
	}

	physical := make(map[int64]bool)
	for _, db := range raw.Catalog {
		for _, info := range db.Tables {
			old := p.tableMap[info.ID]
			if old != nil {
				selected[info.ID] = true
			}
			// A table marker may replace the old binding under the same name.
			if tableID > 0 && (old == nil || old.SchemaID != db.SchemaID || strings.ToLower(old.Name) != info.Name.L) {
				if id := p.previousNameOwner(db.SchemaID, info.Name.L); id != 0 {
					selected[id] = true
				}
			}
			for _, id := range catalogPhysicalIDs(info) {
				if physical[id] {
					return errors.ErrMetaOpFailed.GenWithStack("ambiguous catalog owner for %d at %d", id, raw.FinishedTs)
				}
				physical[id] = true
				if p.tableMap[id] != nil {
					selected[id] = true
				} else if _, own := p.partitionMap[info.ID][id]; !own && tableID > 0 {
					p.ensurePartitionOwners()
					if owner := p.partitionOwners[id]; owner != 0 {
						selected[owner] = true
					}
				}
			}
		}
	}

	raw.CatalogBefore = make([]previousTable, 0, len(selected))
	for _, id := range slices.Sorted(maps.Keys(selected)) {
		old := p.tableMap[id]
		db := p.databaseMap[old.SchemaID]
		if db == nil {
			return errors.ErrSnapshotSchemaNotFound.GenWithStackByArgs(old.SchemaID)
		}
		table := previousTable{BasicTableInfo: *old, SchemaName: db.Name, TableID: id}
		if partitions, ok := p.partitionMap[id]; ok {
			if len(partitions) == 0 {
				return errors.ErrChangefeedUnretryable.GenWithStack(
					"table %d has no physical partitions before catalog refresh at %d", id, raw.FinishedTs)
			}
			table.PhysicalIDs = slices.Sorted(maps.Keys(partitions))
		} else if !old.NonPhysical {
			table.PhysicalIDs = []int64{id}
		}
		raw.CatalogBefore = append(raw.CatalogBefore, table)
	}
	return nil
}

// The trigger and each physical dispatcher must agree on barrier membership.
func (t BasicTableInfo) includedInCatalog(schemaName string, f filter.Filter) bool {
	return t.eligible(f) && (f == nil || !f.ShouldIgnoreTable(schemaName, t.Name))
}

func (old *previousTable) movedOrRenamed(db *SchemaCatalog, info *model.TableInfo) bool {
	return old.SchemaID != db.SchemaID || old.SchemaName != db.SchemaName || old.Name != info.Name.O
}

// applyCatalogScheduling blocks retiring, moving and renamed spans until the
// table trigger has submitted the source name changes for route validation.
// New spans join at refresh or unlock through the usual add-table ACK.
func applyCatalogScheduling(raw *PersistedDDLEvent, f filter.Filter, ddl *commonEvent.DDLEvent) {
	before := make(map[int64]*previousTable)
	beforeNames := make(map[commonEvent.SchemaTableName]bool)
	for i := range raw.CatalogBefore {
		old := &raw.CatalogBefore[i]
		if !old.includedInCatalog(old.SchemaName, f) {
			continue
		}
		beforeNames[commonEvent.SchemaTableName{SchemaName: old.SchemaName, TableName: old.Name}] = true
		for _, id := range old.PhysicalIDs {
			before[id] = old
		}
	}

	var names commonEvent.TableNameChange
	var blocked []int64
	for _, db := range raw.Catalog {
		for _, info := range db.Tables {
			table := basicTableInfo(db.SchemaID, info)
			if !table.includedInCatalog(db.SchemaName, f) {
				continue
			}
			name := commonEvent.SchemaTableName{SchemaName: db.SchemaName, TableName: table.Name}
			if !beforeNames[name] {
				names.AddName = append(names.AddName, name)
			}
			delete(beforeNames, name)
			for _, id := range catalogPhysicalIDs(info) {
				old := before[id]
				if old == nil {
					ddl.NeedAddedTables = append(ddl.NeedAddedTables, commonEvent.Table{
						SchemaID: db.SchemaID, TableID: id, Splitable: table.Splitable, Restored: true,
					})
					continue
				}
				delete(before, id)
				if old.SchemaID != db.SchemaID {
					ddl.UpdatedSchemas = append(ddl.UpdatedSchemas, commonEvent.SchemaIDChange{
						TableID: id, OldSchemaID: old.SchemaID, NewSchemaID: db.SchemaID,
					})
				}
				if old.movedOrRenamed(&db, info) {
					blocked = append(blocked, id)
				}
			}
		}
	}
	// Emit removals in catalog order.
	for _, old := range raw.CatalogBefore {
		name := commonEvent.SchemaTableName{SchemaName: old.SchemaName, TableName: old.Name}
		if beforeNames[name] {
			names.DropName = append(names.DropName, name)
		}
	}
	if len(names.AddName)+len(names.DropName) > 0 {
		ddl.TableNameChange = &names
	}
	if len(before) > 0 {
		dropped := slices.Sorted(maps.Keys(before))
		blocked = append(blocked, dropped...)
		ddl.NeedDroppedTables = &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: dropped}
	}
	if len(blocked) > 0 {
		blocked = append(blocked, common.DDLSpanTableID)
		slices.Sort(blocked)
		ddl.BlockedTables = &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: blocked}
	}
}
