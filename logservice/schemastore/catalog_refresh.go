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
	"crypto/sha256"
	"encoding/json"
	"maps"
	"slices"

	"github.com/cockroachdb/pebble"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"go.uber.org/zap"
)

// reloadCatalog reads exactly the metadata at the refresh transaction's commit.
// It reconciles the requested scope; it never replaces another database's catalog
// or manufactures CREATE statements for a downstream already prepared by BR.
func (p *persistentStorage) reloadCatalog(ctx context.Context, ts uint64, version, schemaID, tableID int64) (*PersistedDDLEvent, error) {
	return p.reloadCatalogWithAdmission(ctx, ts, version, schemaID, tableID, true)
}

func (p *persistentStorage) reloadCatalogWithAdmission(
	ctx context.Context, ts uint64, version, schemaID, tableID int64, admit bool,
) (*PersistedDDLEvent, error) {
	// Every DDL shares this key, including DDLs absent from trigger history.
	key, err := ddlJobKey(ts)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMarshalFailed, err)
	}
	snap := p.db.NewSnapshot()
	_, closer, _, err := getValueWithMaskKey(snap, key)
	if err == nil {
		_ = closer.Close()
		raw := readPersistedDDLEventWithEncryption(snap, ts, p.encryptionManager, p.keyspaceID)
		_ = snap.Close()
		if model.ActionType(raw.Type) != model.ActionRefreshMeta {
			return nil, errors.ErrChangefeedUnretryable.GenWithStack("catalog refresh collides with DDL at %d", ts)
		}
		return &raw, nil
	}
	_ = snap.Close()
	if !errors.Is(err, pebble.ErrNotFound) {
		return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
	}
	failpoint.Inject("failCatalogSnapshotRead", func() {
		failpoint.Return(nil, errors.ErrMetaOpFailed.GenWithStack("injected catalog snapshot read failure"))
	})
	reader := getSnapshotMeta(p.kvStorage, ts)
	catalogs, foundSchema, foundTable, err := readCatalogScope(ctx, reader, schemaID, tableID)
	if err != nil {
		return nil, err
	}
	raw := &PersistedDDLEvent{
		CatalogAdmission: admit, Type: byte(model.ActionRefreshMeta), FinishedTs: ts, StartTs: ts, SchemaVersion: version,
	}
	raw.Catalog = catalogs
	if !foundSchema {
		if !admit {
			return nil, errors.ErrSnapshotSchemaNotFound.GenWithStackByArgs(schemaID)
		}
	}
	if !foundTable {
		if !admit {
			return nil, errors.ErrSchemaStorageTableMiss.GenWithStackByArgs(tableID)
		}
	}
	// RefreshMeta also represents deletion. A preceding database refresh may
	// already have removed this ID; repeated explicit deletions are harmless.
	fingerprints := make(map[int64][32]byte)
	if admit {
		for _, db := range raw.Catalog {
			for _, info := range db.Tables {
				value, err := json.Marshal(struct {
					SchemaID   int64
					SchemaName string
					Table      *model.TableInfo
				}{db.SchemaID, db.SchemaName, info})
				if err != nil {
					return nil, errors.WrapError(errors.ErrMarshalFailed, err)
				}
				fingerprints[info.ID] = sha256.Sum256(value)
			}
		}
		if tableID > 0 && len(fingerprints) == 1 {
			p.mu.RLock()
			previous, covered := p.catalogFingerprints[tableID]
			current := p.tableMap[tableID]
			unchanged := covered && current != nil && current.SchemaID == schemaID && previous == fingerprints[tableID]
			p.mu.RUnlock()
			if unchanged {
				// The preceding catalog event already owns admission and history.
				// Do not emit another add-table event or change its start boundary.
				return nil, nil
			}
		}
	}
	if admit {
		if err := p.captureCatalogBefore(raw, schemaID, tableID); err != nil {
			return nil, err
		}
	}
	p.mu.RLock()
	for i := range raw.Catalog {
		for _, info := range raw.Catalog[i].Tables {
			if _, exists := p.tableMap[info.ID]; !exists {
				if !admit {
					// A missing catalog entry is repairable for an already
					// tracked table, but is not evidence of its replay start.
					ids := []int64{info.ID}
					if isPartitionTable(info) {
						ids = getAllPartitionIDs(info)
					}
					for _, id := range ids {
						if len(p.tablesDDLHistory[id]) == 0 && p.tableInfoStoreMap[id] == nil {
							p.mu.RUnlock()
							return nil, errors.ErrChangefeedUnretryable.GenWithStack(
								"table %d metadata exists at %d but no recorded table history proves a safe replay boundary", id, ts)
						}
					}
					continue
				}
				raw.Catalog[i].NewTableIDs = append(raw.Catalog[i].NewTableIDs, info.ID)
			}
		}
	}
	p.mu.RUnlock()
	// One atomic record for every database at this boundary avoids overwriting
	// another database's event under the same commit-ts key.
	if err := writePersistedDDLEventWithEncryption(p.db, raw, p.encryptionManager, p.keyspaceID); err != nil {
		return nil, errors.WrapError(errors.ErrMarshalFailed, err)
	}
	failpoint.Inject("pauseAfterPersistingCatalog", func(v failpoint.Value) {
		// TestInfra uses return(0) to observe earlier records before crashing
		// on the database refresh. The integration test uses return(true).
		if v != 0 {
			log.Info("catalog refresh paused after persistence", zap.Uint64("commitTs", ts))
			select {} // The crash test kills this process before in-memory application.
		}
	})
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tableTriggerDDLHistory = updateDDLHistoryForCatalog(updateDDLHistoryFuncArgs{
		ddlEvent:         raw,
		tablesDDLHistory: p.tablesDDLHistory, tableTriggerDDLHistory: p.tableTriggerDDLHistory,
	})
	// Narrow each version-store update once, rather than scanning the catalog
	// again for every registered physical table while holding p.mu.
	index := newCatalogIndex(raw)
	p.catalogIndexes.Store(ts, index)
	for id, entry := range index.before {
		if _, kept := index.after[id]; !kept {
			if store := p.tableInfoStoreMap[id]; store != nil {
				event := index.single(entry, true)
				store.applyDDL(&event)
			}
		}
	}
	for id, entry := range index.after {
		if store := p.tableInfoStoreMap[id]; store != nil {
			event := index.single(entry, false)
			store.applyDDL(&event)
		}
	}
	updateSchemaMetadataForCatalog(updateSchemaMetadataFuncArgs{
		event:       raw,
		databaseMap: p.databaseMap, tableMap: p.tableMap, partitionMap: p.partitionMap,
	})
	if !admit {
		clear(p.catalogFingerprints)
	} else {
		if p.catalogFingerprints == nil {
			p.catalogFingerprints = make(map[int64][32]byte)
		}
		for _, db := range raw.CatalogBefore {
			for _, info := range db.Tables {
				delete(p.catalogFingerprints, info.ID)
			}
		}
		maps.Copy(p.catalogFingerprints, fingerprints)
	}
	return raw, nil
}

// readCatalogScope performs point reads when the refresh names an object.
func readCatalogScope(ctx context.Context, reader meta.Reader, schemaID, tableID int64) ([]SchemaCatalog, bool, bool, error) {
	var dbs []*model.DBInfo
	if schemaID > 0 {
		db, err := reader.GetDatabase(schemaID)
		if err != nil {
			return nil, false, false, errors.WrapError(errors.ErrMetaOpFailed, err)
		}
		if db != nil {
			dbs = append(dbs, db)
		}
	} else {
		var err error
		dbs, err = reader.ListDatabases()
		if err != nil {
			return nil, false, false, errors.WrapError(errors.ErrMetaOpFailed, err)
		}
	}
	foundSchema, foundTable := schemaID <= 0, tableID <= 0
	var catalogs []SchemaCatalog
	for _, db := range dbs {
		if filter.IsSysSchema(db.Name.O) {
			continue
		}
		foundSchema = true
		var tables []*model.TableInfo
		if tableID > 0 {
			info, err := reader.GetTable(db.ID, tableID)
			if err != nil {
				return nil, false, false, errors.WrapError(errors.ErrMetaOpFailed, err)
			}
			if info != nil {
				tables = append(tables, info)
			}
		} else {
			var err error
			tables, err = reader.ListTables(ctx, db.ID)
			if err != nil {
				return nil, false, false, errors.WrapError(errors.ErrMetaOpFailed, err)
			}
		}
		catalog := SchemaCatalog{SchemaID: db.ID, SchemaName: db.Name.O}
		for _, info := range tables {
			foundTable = true
			if !info.IsSequence() {
				catalog.Tables = append(catalog.Tables, info)
			}
		}
		catalogs = append(catalogs, catalog)
	}
	return catalogs, foundSchema, foundTable, nil
}

func updateDDLHistoryForCatalog(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	iterateEventTablesForCatalog(iterateEventTablesFuncArgs{
		event: args.ddlEvent,
		apply: func(ids ...int64) { args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, ids...) },
	})
	return args.tableTriggerDDLHistory
}

func updateFullTableInfoForCatalog(args updateFullTableInfoFuncArgs) {
	for _, db := range args.event.CatalogBefore {
		for _, info := range db.Tables {
			delete(args.tableInfoMap, info.ID)
		}
	}
	for _, db := range args.event.Catalog {
		for _, info := range db.Tables {
			args.tableInfoMap[info.ID] = info
		}
	}
}

func updateSchemaMetadataForCatalog(args updateSchemaMetadataFuncArgs) {
	for _, db := range args.event.CatalogBefore {
		for _, info := range db.Tables {
			if prior := args.databaseMap[db.SchemaID]; prior != nil {
				delete(prior.Tables, info.ID)
			}
			delete(args.tableMap, info.ID)
			delete(args.partitionMap, info.ID)
		}
	}
	for _, id := range args.event.CatalogDroppedSchemas {
		delete(args.databaseMap, id)
	}
	for _, db := range args.event.Catalog {
		if args.databaseMap[db.SchemaID] == nil {
			args.databaseMap[db.SchemaID] = &BasicDatabaseInfo{Tables: make(map[int64]bool)}
		}
		args.databaseMap[db.SchemaID].Name = db.SchemaName
		for _, info := range db.Tables {
			if info.IsView() {
				continue
			}
			args.databaseMap[db.SchemaID].Tables[info.ID] = true
			args.tableMap[info.ID] = &BasicTableInfo{SchemaID: db.SchemaID, Name: info.Name.O}
			delete(args.partitionMap, info.ID)
			if isPartitionTable(info) {
				partitions := make(BasicPartitionInfo)
				partitions.AddPartitionIDs(getAllPartitionIDs(info)...)
				args.partitionMap[info.ID] = partitions
			}
		}
	}
}

func iterateEventTablesForCatalog(args iterateEventTablesFuncArgs) {
	seen := make(map[int64]bool)
	for _, catalogs := range [][]SchemaCatalog{args.event.CatalogBefore, args.event.Catalog} {
		for _, db := range catalogs {
			for _, info := range db.Tables {
				if info.IsView() {
					continue
				}
				for _, id := range catalogPhysicalIDs(info) {
					if !seen[id] {
						seen[id] = true
						args.apply(id)
					}
				}
			}
		}
	}
}

func extractTableInfoForCatalog(event *PersistedDDLEvent, id int64) (*common.TableInfo, bool) {
	for _, db := range event.Catalog {
		for _, info := range db.Tables {
			if slices.Contains(catalogPhysicalIDs(info), id) {
				return common.WrapTableInfo(db.SchemaName, info), false
			}
		}
	}
	for _, db := range event.CatalogBefore {
		for _, info := range db.Tables {
			if slices.Contains(catalogPhysicalIDs(info), id) {
				return nil, true
			}
		}
	}
	return nil, false
}

func buildDDLEventForCatalog(raw *PersistedDDLEvent, f filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddl := commonEvent.DDLEvent{
		Version: commonEvent.DDLEventVersion1, Type: raw.Type,
		StartTs: raw.StartTs, FinishedTs: raw.FinishedTs, NotSync: true,
	}
	if raw.CatalogAdmission && (tableID == common.DDLSpanTableID || len(raw.CatalogBefore) > 0) {
		applyCatalogScheduling(raw, f, &ddl)
	}
	if tableID != common.DDLSpanTableID {
		if ddl.BlockedTables != nil && slices.Contains(ddl.BlockedTables.TableIDs, tableID) {
			return ddl, true, nil
		}
		// Other existing tables receive metadata without participating in a
		// removal barrier or repeating table-trigger scheduling instructions.
		ddl.BlockedTables, ddl.NeedDroppedTables, ddl.NeedAddedTables = nil, nil, nil
		ddl.UpdatedSchemas, ddl.TableNameChange = nil, nil
		// Existing dispatchers need an ordered metadata event too: updating
		// the version store alone does not refresh a remote collector's cache.
		for _, db := range raw.Catalog {
			for _, info := range db.Tables {
				if info.IsView() {
					continue
				}
				if info.ID == tableID || (isPartitionTable(info) && slices.Contains(getAllPartitionIDs(info), tableID)) {
					if slices.Contains(db.NewTableIDs, info.ID) {
						return commonEvent.DDLEvent{}, false, nil
					}
					ddl.SchemaID, ddl.SchemaName, ddl.TableName = db.SchemaID, db.SchemaName, info.Name.O
					return ddl, true, nil
				}
			}
		}
		return commonEvent.DDLEvent{}, false, nil
	}
	return ddl, true, nil
}

// recoverMissingDDLMetadata is a bounded historical fallback. It uses the
// pre-DDL snapshot so the pending DDL can still be applied exactly once.
// It cannot replace the earlier restore signal or invent a new start boundary.
func (s *keyspaceSchemaStore) recoverMissingDDLMetadata(job *model.Job) error {
	if job.Type == model.ActionCreateSchema || job.Type == model.ActionRecoverSchema || job.Type == model.ActionRefreshMeta ||
		job.SchemaID <= 0 || allDDLHandlers[job.Type] == nil {
		// Ignored control DDLs can reuse SchemaID for a resource group or
		// another object. Only handled catalog DDLs need historical repair.
		return nil
	}
	p := s.dataStorage
	p.mu.RLock()
	missingDB := p.databaseMap[job.SchemaID] == nil
	needTable := job.TableID > 0
	switch job.Type {
	case model.ActionCreateTable, model.ActionCreateTables, model.ActionCreateView,
		model.ActionRecoverTable, model.ActionDropView, model.ActionRenameTable, model.ActionRenameTables:
		// These handlers carry their own table metadata. Renames can also
		// introduce tables whose system-schema creation was filtered out.
		needTable = false
	}
	if job.BinlogInfo.TableInfo != nil && job.BinlogInfo.TableInfo.IsView() {
		needTable = false
	}
	missingTable := needTable && p.tableMap[job.TableID] == nil
	p.mu.RUnlock()
	if !missingDB && !missingTable {
		return nil
	}
	ts := job.BinlogInfo.FinishedTS - 1
	if p.kvStorage == nil || ts <= s.resolvedTs.Load() {
		return errors.ErrChangefeedUnretryable.GenWithStack(
			"cannot recover missing historical catalog for schema %d table %d at %d after resolvedTs %d",
			job.SchemaID, job.TableID, ts, s.resolvedTs.Load())
	}
	schemaID, tableID := job.SchemaID, int64(0)
	if missingTable {
		tableID = job.TableID
	}
	if _, err := p.reloadCatalogWithAdmission(s.ctx, ts, s.schemaVersion, schemaID, tableID, false); err != nil {
		return err
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.databaseMap[job.SchemaID] == nil {
		return errors.ErrSnapshotSchemaNotFound.GenWithStackByArgs(job.SchemaID)
	}
	if missingTable && p.tableMap[job.TableID] == nil {
		return errors.ErrSchemaStorageTableMiss.GenWithStackByArgs(job.TableID)
	}
	return nil
}

// isCatalogAdmissionAt identifies the restored start boundary without adding a
// PD round trip to ordinary table registration or relying on latest metadata.
func (p *persistentStorage) isCatalogAdmissionAt(tableID int64, ts uint64) bool {
	p.mu.RLock()
	if !slices.Contains(p.tablesDDLHistory[tableID], ts) {
		p.mu.RUnlock()
		return false
	}
	if idx, ok := p.catalogIndexes.Load(ts); ok {
		p.mu.RUnlock()
		return idx.(*catalogIndex).raw.CatalogAdmission
	}
	snap := p.db.NewSnapshot()
	p.mu.RUnlock()
	defer func() { _ = snap.Close() }()
	raw := readPersistedDDLEventWithEncryption(snap, ts, p.encryptionManager, p.keyspaceID)
	return model.ActionType(raw.Type) == model.ActionRefreshMeta && raw.CatalogAdmission
}

// catalogIndex shares immutable metadata across table scans at one refresh.
// Retiring and moving spans still need the full, filter-specific barrier.
type catalogIndex struct {
	raw    *PersistedDDLEvent
	after  map[int64]catalogEntry
	before map[int64]catalogEntry
}
type catalogEntry struct {
	db    *SchemaCatalog
	info  *model.TableInfo
	added bool
}

func newCatalogIndex(raw *PersistedDDLEvent) *catalogIndex {
	index := func(dbs []SchemaCatalog) map[int64]catalogEntry {
		result := make(map[int64]catalogEntry)
		for i := range dbs {
			db := &dbs[i]
			// The serialized copy has already been committed to Pebble.
			db.TableValues = nil
			added := make(map[int64]bool, len(db.NewTableIDs))
			for _, id := range db.NewTableIDs {
				added[id] = true
			}
			for _, info := range db.Tables {
				for _, id := range catalogPhysicalIDs(info) {
					result[id] = catalogEntry{db, info, added[info.ID]}
				}
			}
		}
		return result
	}
	return &catalogIndex{raw: raw, after: index(raw.Catalog), before: index(raw.CatalogBefore)}
}

// forReplay reconstructs one physical table without building scheduling
// barriers. A table present on both sides keeps its new schema after a move.
func (idx *catalogIndex) forReplay(id int64) (PersistedDDLEvent, bool) {
	if entry, ok := idx.after[id]; ok {
		return idx.single(entry, false), true
	}
	if entry, ok := idx.before[id]; ok {
		return idx.single(entry, true), true
	}
	return PersistedDDLEvent{}, false
}

func (idx *catalogIndex) forTable(id int64, f filter.Filter) PersistedDDLEvent {
	after, ok := idx.after[id]
	if !ok {
		return *idx.raw
	}
	if before, exists := idx.before[id]; exists && (before.db.SchemaID != after.db.SchemaID ||
		(catalogEligible(f, *before.db, before.info) && !catalogEligible(f, *after.db, after.info))) {
		return *idx.raw
	}
	return idx.single(after, false)
}

func (idx *catalogIndex) single(entry catalogEntry, deleted bool) PersistedDDLEvent {
	raw := *idx.raw
	db := SchemaCatalog{SchemaID: entry.db.SchemaID, SchemaName: entry.db.SchemaName, Tables: []*model.TableInfo{entry.info}}
	if entry.added {
		db.NewTableIDs = []int64{entry.info.ID}
	}
	raw.Catalog, raw.CatalogBefore = nil, nil
	if deleted {
		raw.CatalogBefore = []SchemaCatalog{db}
	} else {
		raw.Catalog = []SchemaCatalog{db}
	}
	return raw
}
