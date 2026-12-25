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
	"slices"
	"sync"
	"sync/atomic"
	"time"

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

type catalogRefresh struct {
	event     *PersistedDDLEvent
	persisted bool
}

// TiDB publishes the final TableInfo when BR unlocks each table. A late
// reader of the earlier refresh may have seen incomplete metadata during
// checkpoint retry. IMPORT INTO also switches to Normal on an existing table.
func (p *persistentStorage) isRestoreUnlock(job *model.Job) bool {
	if job.Type != model.ActionAlterTableMode || job.TableID <= 0 || job.SchemaID <= 0 ||
		job.BinlogInfo == nil || job.BinlogInfo.TableInfo == nil || job.BinlogInfo.TableInfo.Mode != model.TableModeNormal ||
		filter.IsSysSchema(job.SchemaName) {
		return false
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	old := p.tableMap[job.TableID]
	return old == nil || old.Restoring
}

// Reuse a persisted refresh on retry so the original before/after transition
// is preserved. On first delivery, read the TiKV snapshot at the diff commit.
// Both global and scoped BR markers use this path.
func (p *persistentStorage) prepareCatalog(ctx context.Context, ts uint64, job *model.Job) (*catalogRefresh, error) {
	schemaID, tableID := job.SchemaID, job.TableID
	snap := p.db.NewSnapshot()
	persisted, err := lookupPersistedDDLEvent(snap, ts, p.encryptionManager, p.keyspaceID)
	_ = snap.Close()
	if err != nil {
		return nil, err
	}
	if persisted != nil {
		// FinishedTS dedup normally skips duplicates. Protect the shared
		// Pebble key even if a different DDL has already been persisted.
		if model.ActionType(persisted.Type) != model.ActionRefreshMeta {
			return nil, errors.ErrChangefeedUnretryable.GenWithStack("catalog refresh collides with DDL at %d", ts)
		}
		return &catalogRefresh{event: persisted, persisted: true}, nil
	}
	var catalogs []SchemaCatalog
	if job.Type == model.ActionAlterTableMode {
		// The job stores a lower-case database name. Preserve the original case.
		name := job.SchemaName
		p.mu.RLock()
		if db := p.databaseMap[schemaID]; db != nil {
			name = db.Name
		}
		p.mu.RUnlock()
		catalogs = []SchemaCatalog{{SchemaID: schemaID, SchemaName: name, Tables: []*model.TableInfo{job.BinlogInfo.TableInfo}}}
	} else {
		failpoint.Inject("failCatalogSnapshotRead", func() {
			failpoint.Return(nil, errors.ErrMetaOpFailed.GenWithStack("injected catalog snapshot read failure"))
		})
		catalogs, err = readCatalogScope(ctx, getSnapshotMeta(p.kvStorage, ts), schemaID, tableID)
		if err != nil {
			return nil, err
		}
	}
	raw := &PersistedDDLEvent{
		Type: byte(model.ActionRefreshMeta), FinishedTs: ts, StartTs: ts, SchemaVersion: job.BinlogInfo.SchemaVersion,
		Catalog: catalogs,
	}
	if err := p.captureCatalogBefore(raw, schemaID, tableID); err != nil {
		return nil, err
	}
	return &catalogRefresh{event: raw}, nil
}

func (p *persistentStorage) applyCatalog(refresh *catalogRefresh) error {
	raw := refresh.event
	ts := raw.FinishedTs
	if refresh.persisted {
		// The record may have reached Pebble just before a crash, ahead of
		// the durable upper bound. Only skip it if replay reached it too.
		p.mu.RLock()
		_, applied := slices.BinarySearch(p.tableTriggerDDLHistory, ts)
		p.mu.RUnlock()
		if applied {
			return nil
		}
	} else if err := writePersistedDDLEventWithEncryption(p.db, raw, p.encryptionManager, p.keyspaceID); err != nil {
		return errors.WrapError(errors.ErrMarshalFailed, err)
	}
	failpoint.Inject("pauseAfterPersistingCatalog", func(v failpoint.Value) {
		// TestInfra uses return(0) to observe earlier records before crashing
		// on the database refresh. The integration test uses return(true).
		if v != 0 {
			log.Info("catalog refresh paused after persistence", zap.Uint64("commitTs", ts))
			select {} // The crash test kills this process before in-memory application.
		}
	})
	p.applyPersistedDDL(raw)
	return nil
}

// A database marker publishes DBInfo only. BR publishes table changes
// separately. Only the global marker requires a full table listing.
func readCatalogScope(ctx context.Context, reader meta.Reader, schemaID, tableID int64) ([]SchemaCatalog, error) {
	var dbs []*model.DBInfo
	if schemaID > 0 {
		db, err := reader.GetDatabase(schemaID)
		if err != nil {
			return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
		}
		if db != nil {
			dbs = append(dbs, db)
		}
	} else {
		var err error
		dbs, err = reader.ListDatabases()
		if err != nil {
			return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
		}
	}
	var catalogs []SchemaCatalog
	for _, db := range dbs {
		if filter.IsSysSchema(db.Name.O) {
			continue
		}
		var tables []*model.TableInfo
		if tableID > 0 {
			info, err := reader.GetTable(db.ID, tableID)
			if err != nil {
				return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
			}
			if info != nil {
				tables = append(tables, info)
			}
		} else if schemaID <= 0 {
			var err error
			tables, err = reader.ListTables(ctx, db.ID)
			if err != nil {
				return nil, errors.WrapError(errors.ErrMetaOpFailed, err)
			}
		}
		catalog := SchemaCatalog{SchemaID: db.ID, SchemaName: db.Name.O}
		for _, info := range tables {
			if !info.IsSequence() {
				catalog.Tables = append(catalog.Tables, info)
			}
		}
		catalogs = append(catalogs, catalog)
	}
	return catalogs, nil
}

func updateDDLHistoryForCatalog(args updateDDLHistoryFuncArgs) []uint64 {
	args.appendTableTriggerDDLHistory(args.ddlEvent.FinishedTs)
	iterateEventTablesForCatalog(iterateEventTablesFuncArgs{
		event: args.ddlEvent,
		apply: func(ids ...int64) { args.appendTablesDDLHistory(args.ddlEvent.FinishedTs, ids...) },
	})
	return args.tableTriggerDDLHistory
}

func updateSchemaMetadataForCatalog(args updateSchemaMetadataFuncArgs) {
	for _, old := range args.event.CatalogBefore {
		args.dropTable(old.SchemaID, old.TableID)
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
			args.addTable(db.SchemaID, info)
		}
	}
}

// A present ID with no definition is a deletion. Install the new owners
// last so a move or exchange contributes exactly one history entry per ID.
func (raw *PersistedDDLEvent) catalogEntries() map[int64]catalogEntry {
	if raw.catalogIndex != nil {
		return raw.catalogIndex.entries
	}
	entries := make(map[int64]catalogEntry, len(raw.CatalogBefore))
	for _, old := range raw.CatalogBefore {
		for _, id := range old.PhysicalIDs {
			entries[id] = catalogEntry{}
		}
	}
	for i := range raw.Catalog {
		db := &raw.Catalog[i]
		for _, info := range db.Tables {
			for _, id := range catalogPhysicalIDs(info) {
				entries[id] = catalogEntry{db, info}
			}
		}
	}
	return entries
}

func iterateEventTablesForCatalog(args iterateEventTablesFuncArgs) {
	for id := range args.event.catalogEntries() {
		args.apply(id)
	}
}

func extractTableInfoForCatalog(event *PersistedDDLEvent, id int64) (*common.TableInfo, bool) {
	entry, affected := event.catalogEntries()[id]
	if entry.info == nil {
		return nil, affected
	}
	return common.WrapTableInfo(entry.db.SchemaName, entry.info), false
}

func buildDDLEventForCatalog(raw *PersistedDDLEvent, f filter.Filter, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddl := commonEvent.DDLEvent{
		Version: commonEvent.DDLEventVersion1, Type: raw.Type,
		StartTs: raw.StartTs, FinishedTs: raw.FinishedTs, NotSync: true,
	}
	if tableID == common.DDLSpanTableID {
		applyCatalogScheduling(raw, f, &ddl)
		return ddl, ddl.BlockedTables != nil || len(ddl.NeedAddedTables) > 0 || ddl.TableNameChange != nil, nil
	}
	if len(raw.CatalogBefore) > 0 {
		if idx := raw.catalogIndex; idx != nil {
			if idx.copyBarrier(f, tableID, &ddl) {
				return ddl, true, nil
			}
		} else {
			barrier := ddl
			applyCatalogScheduling(raw, f, &barrier)
			if barrier.BlockedTables != nil && slices.Contains(barrier.BlockedTables.TableIDs, tableID) {
				return barrier, true, nil
			}
		}
	}
	entry := raw.catalogEntries()[tableID]
	if entry.info == nil {
		return commonEvent.DDLEvent{}, false, nil
	}
	ddl.SchemaID, ddl.SchemaName, ddl.TableName = entry.db.SchemaID, entry.db.SchemaName, entry.info.Name.O
	return ddl, true, nil
}

// isCatalogRefreshAt identifies the restored start boundary without adding a
// PD round trip to ordinary table registration or relying on latest metadata.
func (p *persistentStorage) isCatalogRefreshAt(tableID int64, ts uint64) bool {
	p.mu.RLock()
	if !slices.Contains(p.tablesDDLHistory[tableID], ts) {
		p.mu.RUnlock()
		return false
	}
	if p.cachedCatalogIndex(ts) != nil {
		p.mu.RUnlock()
		return true
	}
	snap := p.db.NewSnapshot()
	p.mu.RUnlock()
	defer func() { _ = snap.Close() }()
	raw := p.readTableDDL(snap, ts)
	return model.ActionType(raw.Type) == model.ActionRefreshMeta
}

// Single-table refreshes are already cheap to decode. Only share a
// dispatcher index when a refresh spans multiple tables or partitions.
func (raw *PersistedDDLEvent) needsCatalogIndex() bool {
	if model.ActionType(raw.Type) != model.ActionRefreshMeta {
		return false
	}
	if len(raw.CatalogBefore) > 1 || len(raw.CatalogBefore) == 1 && len(raw.CatalogBefore[0].PhysicalIDs) > 1 {
		return true
	}
	if len(raw.Catalog) != 1 {
		return len(raw.Catalog) > 1
	}
	tables := raw.Catalog[0].Tables
	return len(tables) > 1 || len(tables) == 1 && isPartitionTable(tables[0])
}

// Keep an index across bursts of dispatcher registrations. Idle entries
// can be rebuilt from Pebble even when schema history GC is disabled.
const catalogIndexIdleTTL = 15 * time.Minute

func (p *persistentStorage) cachedCatalogIndex(ts uint64) *catalogIndex {
	value, ok := p.catalogIndexes.Load(ts)
	if !ok {
		return nil
	}
	idx := value.(*catalogIndex)
	idx.lastUsed.Store(time.Now().UnixNano())
	return idx
}

func (p *persistentStorage) evictIdleCatalogIndexes(now time.Time) {
	cutoff := now.Add(-catalogIndexIdleTTL).UnixNano()
	p.catalogIndexes.Range(func(key, value any) bool {
		if value.(*catalogIndex).lastUsed.Load() <= cutoff {
			p.catalogIndexes.CompareAndDelete(key, value)
		}
		return true
	})
}

// catalogIndex shares immutable metadata across table scans at one refresh.
// Retiring, moving and renamed spans still need the full, filter-specific barrier.
type catalogIndex struct {
	lastUsed atomic.Int64
	raw      *PersistedDDLEvent
	entries  map[int64]catalogEntry
	// Bound memory to one filter per refresh. Dispatchers of a changefeed share its filter.
	mu      sync.Mutex
	filter  filter.Filter
	barrier *commonEvent.DDLEvent
}
type catalogEntry struct {
	db   *SchemaCatalog
	info *model.TableInfo
}

func newCatalogIndex(raw *PersistedDDLEvent) *catalogIndex {
	idx := &catalogIndex{raw: raw, entries: raw.catalogEntries()}
	idx.lastUsed.Store(time.Now().UnixNano())
	return idx
}

func (idx *catalogIndex) indexedEvent() PersistedDDLEvent {
	raw := *idx.raw
	raw.catalogIndex = idx
	return raw
}

// Dispatchers in the same barrier need identical routing and scheduling
// decisions. Cache the computation but give each caller its own mutable slices.
func (idx *catalogIndex) copyBarrier(f filter.Filter, id int64, ddl *commonEvent.DDLEvent) bool {
	idx.mu.Lock()
	if idx.barrier == nil || idx.filter != f {
		idx.filter = f
		idx.barrier = &commonEvent.DDLEvent{}
		applyCatalogScheduling(idx.raw, f, idx.barrier)
	}
	barrier := idx.barrier
	idx.mu.Unlock()
	if barrier.BlockedTables == nil {
		return false
	}
	if _, blocked := slices.BinarySearch(barrier.BlockedTables.TableIDs, id); !blocked {
		return false
	}
	cloneTables := func(src *commonEvent.InfluencedTables) *commonEvent.InfluencedTables {
		if src == nil {
			return nil
		}
		dst := *src
		dst.TableIDs = slices.Clone(src.TableIDs)
		return &dst
	}
	ddl.BlockedTables = cloneTables(barrier.BlockedTables)
	ddl.NeedDroppedTables = cloneTables(barrier.NeedDroppedTables)
	ddl.NeedAddedTables = slices.Clone(barrier.NeedAddedTables)
	ddl.UpdatedSchemas = slices.Clone(barrier.UpdatedSchemas)
	if names := barrier.TableNameChange; names != nil {
		change := *names
		change.AddName = slices.Clone(names.AddName)
		change.DropName = slices.Clone(names.DropName)
		ddl.TableNameChange = &change
	}
	return true
}
