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
	"slices"
	"sort"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta/model"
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

// captureCatalogBefore records the previous scope before publishing any change.
// Nothing is removed from historical indexes; retirement becomes a version at R.
func (p *persistentStorage) captureCatalogBefore(raw *PersistedDDLEvent, schemaID, tableID int64) error {
	currentIDs := make(map[int64]bool)
	currentDBs := make(map[int64]bool)
	currentNames := make(map[int64]map[string]bool)
	for _, db := range raw.Catalog {
		currentDBs[db.SchemaID] = true
		currentNames[db.SchemaID] = make(map[string]bool)
		for _, info := range db.Tables {
			currentIDs[info.ID] = true
			currentNames[db.SchemaID][info.Name.L] = true
		}
	}
	type previousTable struct {
		id, schemaID int64
		name         string
		physicalIDs  []int64
		partitioned  bool
	}
	var previous []previousTable
	p.mu.RLock()
	for id, info := range p.tableMap {
		inScope := (schemaID <= 0 || info.SchemaID == schemaID) &&
			(tableID <= 0 || id == tableID || currentNames[info.SchemaID][strings.ToLower(info.Name)])
		// A stable ID may have moved into the refreshed database.
		if !inScope && !currentIDs[id] {
			continue
		}
		db := p.databaseMap[info.SchemaID]
		if db == nil {
			p.mu.RUnlock()
			return errors.ErrSnapshotSchemaNotFound.GenWithStackByArgs(info.SchemaID)
		}
		prior := previousTable{id: id, schemaID: info.SchemaID, name: db.Name, physicalIDs: []int64{id}}
		if partitions, ok := p.partitionMap[id]; ok {
			prior.partitioned = true
			prior.physicalIDs = nil
			for physicalID := range partitions {
				prior.physicalIDs = append(prior.physicalIDs, physicalID)
			}
			slices.Sort(prior.physicalIDs)
		}
		previous = append(previous, prior)
	}
	if tableID <= 0 {
		for id := range p.databaseMap {
			if (schemaID <= 0 || id == schemaID) && !currentDBs[id] {
				raw.CatalogDroppedSchemas = append(raw.CatalogDroppedSchemas, id)
			}
		}
	}
	p.mu.RUnlock()
	slices.Sort(raw.CatalogDroppedSchemas)
	sort.Slice(previous, func(i, j int) bool { return previous[i].id < previous[j].id })
	byDB := make(map[int64]int)
	for _, prior := range previous {
		if len(prior.physicalIDs) == 0 {
			return errors.ErrChangefeedUnretryable.GenWithStack(
				"table %d has no physical partitions before catalog refresh at %d", prior.id, raw.FinishedTs)
		}
		info, err := p.getTableInfoAtTs(prior.physicalIDs[0], raw.FinishedTs-1)
		if err != nil {
			return err
		}
		modelInfo := info.ToTiDBTableInfo()
		modelInfo.ID = prior.id
		if prior.partitioned {
			modelInfo.Partition = &model.PartitionInfo{Enable: true}
			for _, id := range prior.physicalIDs {
				modelInfo.Partition.Definitions = append(modelInfo.Partition.Definitions, model.PartitionDefinition{ID: id})
			}
		}
		index, ok := byDB[prior.schemaID]
		if !ok {
			index = len(raw.CatalogBefore)
			byDB[prior.schemaID] = index
			raw.CatalogBefore = append(raw.CatalogBefore, SchemaCatalog{SchemaID: prior.schemaID, SchemaName: prior.name})
		}
		raw.CatalogBefore[index].Tables = append(raw.CatalogBefore[index].Tables, modelInfo)
	}
	return nil
}

func catalogEligible(f filter.Filter, db SchemaCatalog, info *model.TableInfo) bool {
	return !info.IsView() && !info.IsSequence() && (f == nil ||
		(!f.ShouldIgnoreTable(db.SchemaName, info.Name.O) && f.IsEligibleTable(common.WrapTableInfo(db.SchemaName, info))))
}

// applyCatalogScheduling uses the existing DDL barrier for retiring or moving spans.
// New spans join at R through the usual add-table ACK/checkpoint protection.
func applyCatalogScheduling(raw *PersistedDDLEvent, f filter.Filter, ddl *commonEvent.DDLEvent) {
	after := make(map[int64]int64)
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
				after[id] = db.SchemaID
				if before[id] {
					continue
				}
				ddl.NeedAddedTables = append(ddl.NeedAddedTables, commonEvent.Table{
					SchemaID: db.SchemaID, TableID: id, Splitable: isSplitable(info), Restored: true,
				})
			}
		}
	}
	var dropped []int64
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
				} else if current != db.SchemaID {
					ddl.UpdatedSchemas = append(ddl.UpdatedSchemas, commonEvent.SchemaIDChange{
						TableID: id, OldSchemaID: db.SchemaID, NewSchemaID: current,
					})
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
	blocked := slices.Clone(dropped)
	for _, change := range ddl.UpdatedSchemas {
		blocked = append(blocked, change.TableID)
	}
	if len(blocked) > 0 {
		slices.Sort(blocked)
		blocked = append(blocked, common.DDLSpanTableID)
		ddl.BlockedTables = &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: blocked}
	}
}
