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
	"github.com/pingcap/tidb/pkg/parser/ast"
)

func catalogPhysicalIDs(info *model.TableInfo) []int64 {
	if info.IsView() || info.IsSequence() {
		return nil
	}
	if isPartitionTable(info) {
		return getAllPartitionIDs(info)
	}
	return []int64{info.ID}
}

// Refresh only the notified scope. BR refreshes the destination before it
// permits writes. A source-first removal drains the old dispatcher at its
// barrier. The destination admits the ID at refresh or unlock.
// A destination-first refresh must also retire any prior local owner.
func (p *persistentStorage) selectCatalogTables(raw *PersistedDDLEvent, schemaID, tableID int64) (map[int64]bool, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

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
	var checkPartitions bool
	for _, db := range raw.Catalog {
		for _, info := range db.Tables {
			old := p.tableMap[info.ID]
			if old != nil {
				selected[info.ID] = true
			}
			// A table marker may replace the old binding under the same name.
			if tableID > 0 && (old == nil || old.SchemaID != db.SchemaID || !strings.EqualFold(old.Name, info.Name.O)) {
				if prev := p.databaseMap[db.SchemaID]; prev != nil {
					for id := range prev.Tables {
						if t := p.tableMap[id]; t != nil && strings.EqualFold(t.Name, info.Name.O) {
							selected[id] = true
							break
						}
					}
				}
			}
			for _, id := range catalogPhysicalIDs(info) {
				if physical[id] {
					return nil, errors.ErrMetaOpFailed.GenWithStack("ambiguous catalog owner for %d at %d", id, raw.FinishedTs)
				}
				physical[id] = true
				if p.tableMap[id] != nil {
					selected[id] = true
				} else if _, own := p.partitionMap[info.ID][id]; !own {
					checkPartitions = true
				}
			}
		}
	}
	if schemaID > 0 && checkPartitions {
		for id, partitions := range p.partitionMap {
			if selected[id] {
				continue
			}
			for pid := range partitions {
				if physical[pid] {
					selected[id] = true
					break
				}
			}
		}
	}
	return selected, nil
}

func (p *persistentStorage) captureCatalogBefore(raw *PersistedDDLEvent, schemaID, tableID int64) error {
	selected, err := p.selectCatalogTables(raw, schemaID, tableID)
	if err != nil {
		return err
	}
	byDB := make(map[int64]int)
	for _, id := range slices.Sorted(maps.Keys(selected)) {
		p.mu.RLock()
		old := p.tableMap[id]
		schema := old.SchemaID
		db := p.databaseMap[schema]
		partitions, partitioned := p.partitionMap[id]
		physicalIDs := slices.Sorted(maps.Keys(partitions))
		p.mu.RUnlock()
		if db == nil {
			return errors.ErrSnapshotSchemaNotFound.GenWithStackByArgs(schema)
		}
		physicalID := id
		if partitioned {
			if len(physicalIDs) == 0 {
				return errors.ErrChangefeedUnretryable.GenWithStack(
					"table %d has no physical partitions before catalog refresh at %d", id, raw.FinishedTs)
			}
			physicalID = physicalIDs[0]
		}
		// No changefeed can own a table still in Restore mode. Its IDs
		// suffice for removing the old mapping, including on replay.
		modelInfo := &model.TableInfo{ID: id, Name: ast.NewCIStr(old.Name), Mode: model.TableModeRestore}
		if !old.Restoring {
			info, err := p.getTableInfoAtTs(physicalID, raw.FinishedTs-1)
			if err != nil {
				return err
			}
			modelInfo = info.ToTiDBTableInfo()
			modelInfo.ID = id
		}
		if partitioned {
			modelInfo.Partition = &model.PartitionInfo{Enable: true}
			for _, pid := range physicalIDs {
				modelInfo.Partition.Definitions = append(modelInfo.Partition.Definitions, model.PartitionDefinition{ID: pid})
			}
		}
		index, ok := byDB[schema]
		if !ok {
			index = len(raw.CatalogBefore)
			byDB[schema] = index
			raw.CatalogBefore = append(raw.CatalogBefore, SchemaCatalog{SchemaID: schema, SchemaName: db.Name})
		}
		raw.CatalogBefore[index].Tables = append(raw.CatalogBefore[index].Tables, modelInfo)
	}
	return nil
}

func catalogEligible(f filter.Filter, db SchemaCatalog, info *model.TableInfo) bool {
	return info.Mode != model.TableModeRestore && !info.IsView() && !info.IsSequence() && (f == nil ||
		(!f.ShouldIgnoreTable(db.SchemaName, info.Name.O) && f.IsEligibleTable(common.WrapTableInfo(db.SchemaName, info))))
}

// applyCatalogScheduling blocks retiring, moving and renamed spans until the
// table trigger has submitted the source name changes for route validation.
// New spans join at refresh or unlock through the usual add-table ACK.
func applyCatalogScheduling(raw *PersistedDDLEvent, f filter.Filter, ddl *commonEvent.DDLEvent) {
	type owner struct {
		schemaID int64
		name     commonEvent.SchemaTableName
	}
	after := make(map[int64]owner)
	afterNames := make(map[commonEvent.SchemaTableName]bool)
	before := make(map[int64]bool)
	beforeNames := make(map[commonEvent.SchemaTableName]bool)
	for _, db := range raw.CatalogBefore {
		for _, info := range db.Tables {
			if !catalogEligible(f, db, info) {
				continue
			}
			beforeNames[commonEvent.SchemaTableName{SchemaName: db.SchemaName, TableName: info.Name.O}] = true
			for _, id := range catalogPhysicalIDs(info) {
				before[id] = true
			}
		}
	}
	var names commonEvent.TableNameChange
	for _, db := range raw.Catalog {
		for _, info := range db.Tables {
			if !catalogEligible(f, db, info) {
				continue
			}
			name := commonEvent.SchemaTableName{SchemaName: db.SchemaName, TableName: info.Name.O}
			afterNames[name] = true
			if !beforeNames[name] {
				names.AddName = append(names.AddName, name)
			}
			for _, id := range catalogPhysicalIDs(info) {
				after[id] = owner{db.SchemaID, name}
				if before[id] {
					continue
				}
				ddl.NeedAddedTables = append(ddl.NeedAddedTables, commonEvent.Table{
					SchemaID: db.SchemaID, TableID: id, Splitable: isSplitable(info), Restored: true,
				})
			}
		}
	}
	var dropped, blocked []int64
	for _, db := range raw.CatalogBefore {
		for _, info := range db.Tables {
			name := commonEvent.SchemaTableName{SchemaName: db.SchemaName, TableName: info.Name.O}
			if !beforeNames[name] {
				continue
			}
			if !afterNames[name] {
				names.DropName = append(names.DropName, name)
			}
			for _, id := range catalogPhysicalIDs(info) {
				current, exists := after[id]
				if !exists {
					dropped = append(dropped, id)
				} else if current.schemaID != db.SchemaID {
					ddl.UpdatedSchemas = append(ddl.UpdatedSchemas, commonEvent.SchemaIDChange{
						TableID: id, OldSchemaID: db.SchemaID, NewSchemaID: current.schemaID,
					})
				}
				if !exists || current.schemaID != db.SchemaID || current.name != name {
					blocked = append(blocked, id)
				}
			}
		}
	}
	if len(names.AddName)+len(names.DropName) > 0 {
		ddl.TableNameChange = &names
	}
	if len(dropped) > 0 {
		slices.Sort(dropped)
		ddl.NeedDroppedTables = &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: dropped}
	}
	if len(blocked) > 0 {
		blocked = append(blocked, common.DDLSpanTableID)
		slices.Sort(blocked)
		ddl.BlockedTables = &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: blocked}
	}
}
