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
	"context"
	"maps"
	"slices"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta"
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

// A scoped marker describes one location. A missing key here can still be a
// live table or partition elsewhere. Resolve ownership at the very same R.
// TiDB's InfoSchema loader returns IDs for ordinary tables and full metadata
// for partitioned ones. Fetch full table definitions only for matched owners.
type catalogOwner struct {
	db      *model.DBInfo
	tableID int64
}

func snapshotOwners(ctx context.Context, reader meta.Reader) (map[int64]catalogOwner, error) {
	dbs, err := reader.ListDatabases()
	if err != nil {
		return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	owners := make(map[int64]catalogOwner)
	// A concurrent rewrite can expose two claimants. Do not guess between
	// them or let an unrelated ID prevent this refresh from completing.
	record := func(id int64, owner catalogOwner) {
		if _, exists := owners[id]; exists {
			owner = catalogOwner{}
		}
		owners[id] = owner
	}
	for _, db := range dbs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if filter.IsSysSchema(db.Name.O) {
			continue
		}
		ids, tables, err := reader.GetAllNameToIDAndTheMustLoadedTableInfo(db.ID)
		if err != nil {
			return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
		}
		for _, id := range ids {
			record(id, catalogOwner{db, id})
		}
		for _, info := range tables {
			if isPartitionTable(info) {
				for _, pid := range getAllPartitionIDs(info) {
					record(pid, catalogOwner{db, info.ID})
				}
			}
		}
	}
	return owners, nil
}

// Include both owners of every affected physical ID. Starting at the
// marker, follow IDs in both directions until no displaced ID is left.
// A reused name displaces its old binding but never proves an ID was dropped.
func (p *persistentStorage) selectCatalogTables(
	ctx context.Context, reader meta.Reader, raw *PersistedDDLEvent, schemaID, tableID int64,
) (map[int64]bool, error) {
	selected := make(map[int64]bool)
	covered := make(map[int64]bool)
	var pending []int64
	include := func(id int64) {
		if selected[id] || p.tableMap[id] == nil {
			return
		}
		selected[id] = true
		if schemaID <= 0 {
			return
		}
		pending = append(pending, id)
		for pid := range p.partitionMap[id] {
			pending = append(pending, pid)
		}
	}
	// Schema ingestion serializes updates. Release the read lock before
	// looking up a displaced owner in TiKV.
	p.mu.RLock()
	if tableID > 0 {
		if old := p.tableMap[tableID]; old != nil && old.SchemaID == schemaID {
			include(tableID)
		}
	} else {
		live := make(map[int64]bool, len(raw.Catalog))
		for _, db := range raw.Catalog {
			live[db.SchemaID] = true
		}
		for id, db := range p.databaseMap {
			if schemaID > 0 && schemaID != id {
				continue
			}
			for tid := range db.Tables {
				include(tid)
			}
			if !live[id] {
				raw.CatalogDroppedSchemas = append(raw.CatalogDroppedSchemas, id)
			}
		}
		slices.Sort(raw.CatalogDroppedSchemas)
	}
	if schemaID <= 0 {
		p.mu.RUnlock()
		return selected, nil // Both global snapshots are already complete.
	}
	parts := make(map[int64]int64)
	for id, partitions := range p.partitionMap {
		for pid := range partitions {
			parts[pid] = id
		}
	}
	names := make(map[int64]map[string]int64)
	visit := func(dbID int64, info *model.TableInfo) {
		covered[info.ID] = true
		include(info.ID)
		for _, id := range catalogPhysicalIDs(info) {
			covered[id] = true
			include(id)
			include(parts[id])
		}
		db := p.databaseMap[dbID]
		if db == nil || (schemaID == dbID && tableID == 0) {
			return
		}
		if old := p.tableMap[info.ID]; old != nil && old.SchemaID == dbID && strings.EqualFold(old.Name, info.Name.O) {
			return
		}
		if names[dbID] == nil {
			names[dbID] = make(map[string]int64, len(db.Tables))
			for id := range db.Tables {
				if old := p.tableMap[id]; old != nil {
					names[dbID][strings.ToLower(old.Name)] = id
				}
			}
		}
		include(names[dbID][info.Name.L])
	}
	for _, db := range raw.Catalog {
		for _, info := range db.Tables {
			visit(db.SchemaID, info)
		}
	}
	p.mu.RUnlock()

	// Most markers need only the original point read. Build the reverse
	// index at most once, only if a previous ID is absent from this scope.
	var owners map[int64]catalogOwner
	for i := 0; i < len(pending); i++ {
		id := pending[i]
		if covered[id] {
			continue
		}
		if owners == nil {
			var err error
			owners, err = snapshotOwners(ctx, reader)
			if err != nil {
				return nil, err
			}
		}
		owner, ok := owners[id]
		if !ok || covered[owner.tableID] {
			continue
		}
		if owner.db == nil {
			return nil, errors.ErrMetaOpFailed.GenWithStack("ambiguous catalog owner for %d at %d", id, raw.FinishedTs)
		}
		info, err := reader.GetTable(owner.db.ID, owner.tableID)
		if err != nil {
			return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
		}
		if info == nil || (info.ID != id && !slices.Contains(catalogPhysicalIDs(info), id)) {
			return nil, errors.ErrMetaOpFailed.GenWithStack("inconsistent catalog owner for %d at %d", id, raw.FinishedTs)
		}
		if info.IsSequence() || info.IsView() {
			continue
		}
		raw.Catalog = append(raw.Catalog, SchemaCatalog{
			SchemaID: owner.db.ID, SchemaName: owner.db.Name.O, Tables: []*model.TableInfo{info},
		})
		p.mu.RLock()
		visit(owner.db.ID, info)
		p.mu.RUnlock()
	}
	return selected, nil
}

func (p *persistentStorage) captureCatalogBefore(
	ctx context.Context, reader meta.Reader, raw *PersistedDDLEvent, schemaID, tableID int64,
) error {
	selected, err := p.selectCatalogTables(ctx, reader, raw, schemaID, tableID)
	if err != nil {
		return err
	}
	byDB := make(map[int64]int)
	for _, id := range slices.Sorted(maps.Keys(selected)) {
		p.mu.RLock()
		schema := p.tableMap[id].SchemaID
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
		info, err := p.getTableInfoAtTs(physicalID, raw.FinishedTs-1)
		if err != nil {
			return err
		}
		modelInfo := info.ToTiDBTableInfo()
		modelInfo.ID = id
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
	return !info.IsView() && !info.IsSequence() && (f == nil ||
		(!f.ShouldIgnoreTable(db.SchemaName, info.Name.O) && f.IsEligibleTable(common.WrapTableInfo(db.SchemaName, info))))
}

// applyCatalogScheduling blocks retiring, moving and renamed spans until the
// table trigger has submitted the source name changes for route validation.
// New spans join at R through the usual add-table ACK/checkpoint protection.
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
		slices.Sort(blocked)
		blocked = append(blocked, common.DDLSpanTableID)
		ddl.BlockedTables = &commonEvent.InfluencedTables{InfluenceType: commonEvent.InfluenceTypeNormal, TableIDs: blocked}
	}
}
