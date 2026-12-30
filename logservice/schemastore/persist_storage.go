// Copyright 2024 PingCAP, Inc.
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
	"context"
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/encryption"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
	"golang.org/x/sync/singleflight"
)

// The parent folder to store schema data
const (
	dataDir                       = "schema_store"
	defaultSchemaStoreGcServiceID = "cdc_schema_store"
	defaultGcServiceTTL           = 60 * 60 * 2 // 2 hours
)

// persistentStorage stores the following kinds of data on disk:
//  1. table info and database info from upstream snapshot
//  2. incremental ddl jobs
//  3. metadata which describes the valid data range on disk
type persistentStorage struct {
	rootDir string

	keyspaceID uint32

	pdCli pd.Client

	kvStorage kv.Storage

	db *pebble.DB
	wg sync.WaitGroup

	ctx    context.Context
	cancel context.CancelFunc

	mu sync.RWMutex

	BDRMode bool
	// the current gcTs on disk
	gcTs uint64

	upperBound UpperBoundMeta

	upperBoundChanged bool

	tableMap map[int64]*BasicTableInfo

	partitionMap map[int64]BasicPartitionInfo
	// Built lazily for physical IDs that can change owners during restore.
	partitionOwners map[int64]int64

	// schemaID -> database info
	// it contains all databases and deleted databases
	// will only be removed when its delete version is smaller than gc ts
	databaseMap map[int64]*BasicDatabaseInfo

	// table id -> a sorted list of finished ts for the table's ddl events
	tablesDDLHistory map[int64][]uint64

	// it has two use cases:
	// 1. store the ddl events need to send to a table dispatcher
	//    Note: some ddl events in the history may never be send,
	//          for example the create table ddl, truncate table ddl(usually the first event)
	// 2. build table info store for a table
	tableTriggerDDLHistory []uint64

	catalogIndexes sync.Map // refresh timestamp -> *catalogIndex
	catalogLoads   singleflight.Group

	// tableID -> versioned store
	// it just contains tables which is used by dispatchers
	tableInfoStoreMap map[int64]*versionedTableInfoStore

	// tableID -> total registered count
	tableRegisteredCount map[int64]int

	// encryptionManager for encrypting/decrypting data (optional)
	encryptionManager encryption.EncryptionManager
}

func exists(path string) bool {
	_, err := os.Stat(path)
	if err == nil {
		return true
	}
	if os.IsNotExist(err) {
		return false
	}
	log.Fatal("check path failed", zap.Error(err))
	return true
}

func openDB(dbPath string) *pebble.DB {
	opts := &pebble.Options{
		DisableWAL:   true,
		MemTableSize: 8 << 20,
	}
	opts.Levels = make([]pebble.LevelOptions, 7)
	for i := 0; i < len(opts.Levels); i++ {
		l := &opts.Levels[i]
		l.BlockSize = 64 << 10       // 64 KB
		l.IndexBlockSize = 256 << 10 // 256 KB
		l.FilterPolicy = bloom.FilterPolicy(10)
		l.FilterType = pebble.TableFilter
		l.TargetFileSize = 8 << 20 // 8 MB
		l.Compression = pebble.SnappyCompression
		l.EnsureDefaults()
	}
	db, err := pebble.Open(dbPath, opts)
	if err != nil {
		log.Fatal("open db failed", zap.Error(err))
	}
	return db
}

func newPersistentStorage(
	keyspaceCtx context.Context,
	root string,
	keyspaceID uint32,
	pdCli pd.Client,
	storage kv.Storage,
) *persistentStorage {
	// Try to get encryption manager from appcontext (optional)
	encMgr, _ := appcontext.TryGetService[encryption.EncryptionManager](appcontext.EncryptionManager)

	dataStorage := &persistentStorage{
		rootDir:                root,
		keyspaceID:             keyspaceID,
		pdCli:                  pdCli,
		kvStorage:              storage,
		tableMap:               make(map[int64]*BasicTableInfo),
		partitionMap:           make(map[int64]BasicPartitionInfo),
		databaseMap:            make(map[int64]*BasicDatabaseInfo),
		tablesDDLHistory:       make(map[int64][]uint64),
		tableTriggerDDLHistory: make([]uint64, 0),
		tableInfoStoreMap:      make(map[int64]*versionedTableInfoStore),
		tableRegisteredCount:   make(map[int64]int),
		encryptionManager:      encMgr,
	}
	dataStorage.ctx, dataStorage.cancel = context.WithCancel(keyspaceCtx)
	return dataStorage
}

func (p *persistentStorage) getGcSafePoint(ctx context.Context) (uint64, error) {
	return gc.UnifyGetServiceGCSafepoint(ctx, p.pdCli, p.keyspaceID, defaultSchemaStoreGcServiceID)
}

// A service safepoint may be ahead of actual GC. On legacy PD a zero
// update reads the monotonic GC safepoint without advancing it.
func (p *persistentStorage) restoreSafePoint(ctx context.Context) (uint64, error) {
	client := p.pdCli
	if kerneltype.IsNextGen() {
		if !config.GetGlobalServerConfig().EnableLegacySafePoint {
			state, err := client.GetGCStatesClient(p.keyspaceID).GetGCState(ctx)
			return state.TxnSafePoint, errors.WrapError(errors.ErrPDEtcdAPIError, err)
		}
		// Only the TiKV store's PD client is bound to the target keyspace.
		store, ok := p.kvStorage.(kv.StorageWithPD)
		if !ok {
			return 0, errors.ErrAPIGetPDClientFailed.GenWithStackByArgs()
		}
		client = store.GetPDClient()
	}
	ts, err := client.UpdateGCSafePoint(ctx, 0) //nolint:staticcheck // TiDB 8.5 and legacy keyspace GC.
	return ts, errors.WrapError(errors.ErrPDEtcdAPIError, err)
}

func (p *persistentStorage) initialize(ctx context.Context, gcSafePoint uint64) error {
	dbPath := fmt.Sprintf("%s/%s/%d", p.rootDir, dataDir, p.keyspaceID)

	// FIXME: currently we don't try to reuse data at restart, when we need, just remove the following line
	if err := os.RemoveAll(dbPath); err != nil {
		log.Panic("fail to remove path", zap.String("dbPath", dbPath), zap.Error(err))
	}

	isDataReusable := false
	if exists(dbPath) {
		isDataReusable = true
		db := openDB(dbPath)
		// check whether the data on disk is reusable
		gcTs, err := readGcTs(db)
		if err != nil {
			isDataReusable = false
		}
		if gcSafePoint < gcTs {
			_ = db.Close()
			return errors.New(fmt.Sprintf("gc safe point %d is smaller than gcTs %d on disk", gcSafePoint, gcTs))
		}
		upperBound, err := readUpperBoundMeta(db)
		if err != nil {
			isDataReusable = false
		}
		if gcSafePoint >= upperBound.ResolvedTs {
			isDataReusable = false
		}

		if isDataReusable {
			p.db = db
			p.gcTs = gcTs
			p.upperBound = upperBound
			p.initializeFromDisk()
		} else {
			_ = db.Close()
		}
	}
	if !isDataReusable {
		return p.initializeFromKVStorage(ctx, dbPath, gcSafePoint)
	}
	return nil
}

func (p *persistentStorage) initializeFromKVStorage(ctx context.Context, dbPath string, gcTs uint64) error {
	now := time.Now()
	if err := os.RemoveAll(dbPath); err != nil {
		log.Fatal("fail to remove path in initializeFromKVStorage")
	}
	p.db = openDB(dbPath)

	log.Info("schema store initialize from kv storage begin",
		zap.Uint64("snapTs", gcTs))

	var err error
	if p.databaseMap, p.tableMap, p.partitionMap, err = persistSchemaSnapshotWithEncryption(
		ctx, p.db, p.kvStorage, gcTs, true, p.encryptionManager, p.keyspaceID); err != nil {
		closeErr := p.db.Close()
		p.db = nil
		if closeErr != nil {
			log.Warn("close schema store database after initialization failed",
				zap.Uint32("keyspaceID", p.keyspaceID), zap.Error(closeErr))
		}
		return err
	}

	p.partitionOwners = nil
	p.gcTs = gcTs
	p.upperBound = UpperBoundMeta{
		FinishedDDLTs: 0,
		ResolvedTs:    gcTs,
	}
	writeUpperBoundMeta(p.db, p.upperBound)
	log.Info("schema store initialize from kv storage done",
		zap.Uint64("gcTs", gcTs),
		zap.Int("databaseMapLen", len(p.databaseMap)),
		zap.Int("tableMapLen", len(p.tableMap)),
		zap.Any("duration(s)", time.Since(now).Seconds()))
	return nil
}

func (p *persistentStorage) initializeFromDisk() {
	p.partitionOwners = nil
	cleanObsoleteData(p.db, 0, p.gcTs)

	storageSnap := p.db.NewSnapshot()
	defer storageSnap.Close()

	var err error
	if p.databaseMap, err = loadDatabasesInKVSnapWithEncryption(
		storageSnap, p.gcTs, p.encryptionManager, p.keyspaceID); err != nil {
		log.Fatal("load database info from disk failed")
	}

	if p.tableMap, p.partitionMap, err = loadTablesInKVSnapWithEncryption(
		storageSnap, p.gcTs, p.databaseMap, p.encryptionManager, p.keyspaceID); err != nil {
		log.Fatal("load tables in kv snapshot failed")
	}

	if p.tablesDDLHistory, p.tableTriggerDDLHistory, err = loadAndApplyDDLHistory(
		storageSnap,
		p.gcTs,
		p.upperBound.FinishedDDLTs,
		p.databaseMap,
		p.tableMap,
		p.partitionMap,
		p.encryptionManager,
		p.keyspaceID); err != nil {
		log.Fatal("fail to initialize from disk")
	}
}

func (p *persistentStorage) run() error {
	p.wg.Add(2)
	go p.gc(p.ctx)
	go p.persistUpperBoundPeriodically(p.ctx)
	return nil
}

func (p *persistentStorage) close() error {
	p.cancel()
	p.wg.Wait()
	return p.db.Close()
}

// getAllPhysicalTables returns all physical tables in the snapshot
// caller must ensure current resolve ts is larger than snapTs
func (p *persistentStorage) getAllPhysicalTables(snapTs uint64, tableFilter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher) ([]commonEvent.Table, error) {
	storageSnap := p.db.NewSnapshot()
	defer storageSnap.Close()

	p.mu.Lock()
	failpoint.Inject("getAllPhysicalTablesGCFastFail", func() {
		snapTs = 0
	})
	if snapTs < p.gcTs {
		p.mu.Unlock()
		return nil, errors.ErrSnapshotLostByGC.GenWithStackByArgs(snapTs, p.gcTs)
	}

	gcTs := p.gcTs
	p.mu.Unlock()

	start := time.Now()
	defer func() {
		log.Debug("getAllPhysicalTables finish",
			zap.Any("duration(s)", time.Since(start).Seconds()))
	}()
	return loadAllPhysicalTablesAtTs(storageSnap, gcTs, snapTs, tableFilter, txnOrderMatcher, p.encryptionManager, p.keyspaceID)
}

// only return when table info is initialized
func (p *persistentStorage) registerTable(tableID int64, startTs uint64) error {
	p.mu.Lock()
	if startTs < p.gcTs {
		gcTs := p.gcTs
		p.mu.Unlock()
		return errors.ErrSnapshotLostByGC.GenWithStackByArgs(startTs, gcTs)
	}
	p.tableRegisteredCount[tableID] += 1
	store, ok := p.tableInfoStoreMap[tableID]
	if !ok {
		store = newEmptyVersionedTableInfoStore(tableID)
		p.tableInfoStoreMap[tableID] = store
	}
	p.mu.Unlock()

	if !ok {
		return p.buildVersionedTableInfoStore(store)
	}

	store.waitTableInfoInitialized()

	// Note: no need to check startTs < gcTs here again because if it is true, getTableInfo will failed later.

	return nil
}

func (p *persistentStorage) unregisterTable(tableID int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tableRegisteredCount[tableID] -= 1
	if p.tableRegisteredCount[tableID] <= 0 {
		if _, ok := p.tableInfoStoreMap[tableID]; !ok {
			return fmt.Errorf("table %d not found", tableID)
		}
		delete(p.tableInfoStoreMap, tableID)
		log.Info("unregister table",
			zap.Int64("tableID", tableID))
	}
	return nil
}

func (p *persistentStorage) getTableInfo(tableID int64, ts uint64) (*common.TableInfo, error) {
	p.mu.RLock()
	store, ok := p.tableInfoStoreMap[tableID]
	if !ok {
		p.mu.RUnlock()
		return nil, fmt.Errorf("table %d not found", tableID)
	}
	p.mu.RUnlock()
	return store.getTableInfo(ts)
}

func (p *persistentStorage) readTableDDL(snap *pebble.Snapshot, ts uint64) PersistedDDLEvent {
	if idx := p.cachedCatalogIndex(ts); idx != nil {
		return idx.indexedEvent()
	}
	// A single refresh may be read by thousands of dispatchers after idle
	// eviction. Share the decode and let each caller apply its own filter.
	result, _, _ := p.catalogLoads.Do(strconv.FormatUint(ts, 10), func() (any, error) {
		if idx := p.cachedCatalogIndex(ts); idx != nil {
			return idx, nil
		}
		raw := readPersistedDDLEventWithEncryption(snap, ts, p.encryptionManager, p.keyspaceID)
		if !raw.needsCatalogIndex() {
			return &raw, nil
		}
		idx := newCatalogIndex(&raw)
		p.mu.RLock()
		if ts > p.gcTs {
			p.catalogIndexes.Store(ts, idx)
		}
		p.mu.RUnlock()
		return idx, nil
	})
	if idx, ok := result.(*catalogIndex); ok {
		return idx.indexedEvent()
	}
	return *result.(*PersistedDDLEvent)
}

// getTableInfoAtTs reads the table schema at ts without
// reconstructing every retained version for tables without local dispatchers.
func (p *persistentStorage) getTableInfoAtTs(tableID int64, ts uint64) (*common.TableInfo, error) {
	p.mu.RLock()
	if store, ok := p.tableInfoStoreMap[tableID]; ok {
		p.mu.RUnlock()
		store.waitTableInfoInitialized()
		return store.getTableInfo(ts)
	}
	gcTs := p.gcTs
	if ts < gcTs {
		p.mu.RUnlock()
		return nil, errors.ErrSnapshotLostByGC.GenWithStackByArgs(ts, gcTs)
	}
	// Capture the disk snapshot, GC timestamp and history together. History entries
	// are append-only and GC only reslices them, so reading this prefix does not
	// require copying the entire history while concurrent appends or GC proceed.
	storageSnap := p.db.NewSnapshot()
	history := p.tablesDDLHistory[tableID]
	end := sort.Search(len(history), func(i int) bool { return history[i] > ts })
	history = history[:end]
	p.mu.RUnlock()
	defer func() {
		_ = storageSnap.Close()
	}()

	for _, version := range slices.Backward(history) {
		event := p.readTableDDL(storageSnap, version)
		handler := allDDLHandlers[model.ActionType(event.Type)]
		tableInfo, deleted := handler.extractTableInfoFunc(&event, tableID)
		if tableInfo != nil {
			return tableInfo, nil
		}
		if deleted {
			return nil, &TableDeletedError{}
		}
		// For example, CREATE TABLE LIKE is recorded for the referenced table,
		// but does not change that table's schema.
	}
	if tableInfo := readTableInfoInKVSnapWithEncryption(storageSnap, tableID, gcTs, p.encryptionManager, p.keyspaceID); tableInfo != nil {
		return tableInfo, nil
	}
	return nil, errors.ErrSchemaStorageTableMiss.GenWithStackByArgs(tableID)
}

// TODO: this may consider some shouldn't be send ddl, like create table, does it matter?
func (p *persistentStorage) getMaxEventCommitTs(tableID int64, ts uint64) uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if len(p.tablesDDLHistory[tableID]) == 0 {
		return 0
	}
	index := sort.Search(len(p.tablesDDLHistory[tableID]), func(i int) bool {
		return p.tablesDDLHistory[tableID][i] > ts
	})
	if index == 0 {
		return 0
	}
	return p.tablesDDLHistory[tableID][index-1]
}

// TODO: not all ddl in p.tablesDDLHistory should be sent to the dispatcher, verify dispatcher will set the right range
// fetch table ddl events in the range (start, end]
func (p *persistentStorage) fetchTableDDLEvents(dispatcherID common.DispatcherID, tableID int64, tableFilter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher, start, end uint64) ([]commonEvent.DDLEvent, error) {
	// TODO: check a dispatcher won't fetch the ddl events that create it(create table/rename table)
	p.mu.RLock()
	// fast check
	history := p.tablesDDLHistory[tableID]
	if len(history) == 0 || start >= history[len(history)-1] {
		p.mu.RUnlock()
		return nil, nil
	}
	index := sort.Search(len(history), func(i int) bool {
		return history[i] > start
	})
	if index == len(history) {
		log.Panic("should not happen")
	}
	// copy all target ts to a new slice
	allTargetTs := make([]uint64, 0)
	for i := index; i < len(history); i++ {
		if history[i] <= end {
			allTargetTs = append(allTargetTs, history[i])
		}
	}
	p.mu.RUnlock()

	storageSnap := p.db.NewSnapshot()
	defer storageSnap.Close()

	p.mu.RLock()
	if start < p.gcTs {
		p.mu.RUnlock()
		return nil, fmt.Errorf("startTs %d is smaller than gcTs %d", start, p.gcTs)
	}
	p.mu.RUnlock()

	// TODO: if the first event is a create table ddl, return error?
	events := make([]commonEvent.DDLEvent, 0, len(allTargetTs))
	for _, ts := range allTargetTs {
		rawEvent := p.readTableDDL(storageSnap, ts)
		ddlEvent, ok, err := buildTableDDLEvent(&rawEvent, tableFilter, txnOrderMatcher, tableID)
		if err != nil {
			return nil, errors.Trace(err)
		}
		if ok {
			events = append(events, ddlEvent)
		} else {
			log.Info("skip fetch ddl event",
				zap.Stringer("dispatcherID", dispatcherID),
				zap.Int64("tableID", tableID),
				zap.Uint64("ts", ts),
				zap.String("type", model.ActionType(rawEvent.Type).String()),
				zap.String("query", rawEvent.Query))
		}
	}
	log.Debug("fetchTableDDLEvents",
		zap.Stringer("dispatcherID", dispatcherID),
		zap.Int64("tableID", tableID),
		zap.Uint64("start", start),
		zap.Uint64("end", end),
		zap.Int("eventsLen", len(events)),
		zap.Uint64s("allTargetTs", allTargetTs))

	return events, nil
}

func (p *persistentStorage) fetchTableTriggerDDLEvents(
	tableFilter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher, start, end uint64, limit int,
) ([]commonEvent.DDLEvent, error) {
	// fast check
	p.mu.RLock()
	if len(p.tableTriggerDDLHistory) == 0 || start >= p.tableTriggerDDLHistory[len(p.tableTriggerDDLHistory)-1] {
		p.mu.RUnlock()
		return nil, nil
	}
	p.mu.RUnlock()

	events := make([]commonEvent.DDLEvent, 0)
	nextStartTs := start
	for {
		allTargetTs := make([]uint64, 0, limit)
		p.mu.RLock()
		index := sort.Search(len(p.tableTriggerDDLHistory), func(i int) bool {
			return p.tableTriggerDDLHistory[i] > nextStartTs
		})
		// no more events to read
		if index == len(p.tableTriggerDDLHistory) {
			p.mu.RUnlock()
			return events, nil
		}
		for i := index; i < len(p.tableTriggerDDLHistory); i++ {
			if end != 0 && p.tableTriggerDDLHistory[i] > end {
				break
			}
			allTargetTs = append(allTargetTs, p.tableTriggerDDLHistory[i])
			if len(allTargetTs) >= limit-len(events) {
				break
			}
		}
		p.mu.RUnlock()

		if len(allTargetTs) == 0 {
			return events, nil
		}

		// ensure the order: get target ts -> get storage snap -> check gc ts
		storageSnap := p.db.NewSnapshot()
		p.mu.RLock()
		if allTargetTs[0] < p.gcTs {
			p.mu.RUnlock()
			_ = storageSnap.Close()
			return nil, fmt.Errorf("startTs %d is smaller than gcTs %d", allTargetTs[0], p.gcTs)
		}
		p.mu.RUnlock()
		for _, ts := range allTargetTs {
			rawEvent := readPersistedDDLEventWithEncryption(storageSnap, ts, p.encryptionManager, p.keyspaceID)
			ddlEvent, ok, err := buildDDLEvent(&rawEvent, tableFilter, txnOrderMatcher, common.DDLSpanTableID)
			if err != nil {
				_ = storageSnap.Close()
				return nil, errors.Trace(err)
			}
			if ok {
				events = append(events, ddlEvent)
			}
		}
		storageSnap.Close()
		if len(events) >= limit {
			return events, nil
		}
		nextStartTs = allTargetTs[len(allTargetTs)-1]
	}
}

func (p *persistentStorage) buildVersionedTableInfoStore(store *versionedTableInfoStore) error {
	tableID := store.getTableID()
	p.mu.RLock()
	// Create the disk snapshot and copy the DDL history in the same critical
	// section, so they describe a consistent view. A DDL persisted before this
	// view but not yet added to history will be applied through the online path.
	storageSnap := p.db.NewSnapshot()
	failpoint.Inject("afterCreatingVersionStoreSnapshot", func() {
		failpoint.Call("github.com/pingcap/ticdc/logservice/schemastore/afterCreatingVersionStoreSnapshot", p)
	})
	kvSnapVersion := p.gcTs
	var allDDLFinishedTs []uint64
	allDDLFinishedTs = append(allDDLFinishedTs, p.tablesDDLHistory[tableID]...)
	p.mu.RUnlock()
	defer func() {
		_ = storageSnap.Close()
	}()

	if err := addTableInfoFromKVSnap(
		store, kvSnapVersion, storageSnap, p.encryptionManager, p.keyspaceID,
	); err != nil {
		return err
	}

	for _, version := range allDDLFinishedTs {
		ddlEvent := p.readTableDDL(storageSnap, version)
		store.applyDDLFromPersistStorage(&ddlEvent)
	}
	store.setTableInfoInitialized()
	return nil
}

func addTableInfoFromKVSnap(
	store *versionedTableInfoStore,
	kvSnapVersion uint64,
	snap *pebble.Snapshot,
	encMgr encryption.EncryptionManager,
	keyspaceID uint32,
) error {
	tableInfo := readTableInfoInKVSnapWithEncryption(
		snap, store.getTableID(), kvSnapVersion, encMgr, keyspaceID,
	)
	if tableInfo != nil {
		store.addInitialTableInfo(tableInfo, kvSnapVersion)
	}
	return nil
}

func (p *persistentStorage) gc(ctx context.Context) {
	defer p.wg.Done()
	ticker := time.NewTicker(5 * time.Minute)
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			p.evictIdleCatalogIndexes(now)
			gcSafePoint, err := p.getGcSafePoint(ctx)
			if err != nil {
				log.Warn("get ts failed", zap.Error(err))
				continue
			}
			p.doGc(ctx, gcSafePoint)
		}
	}
}

func (p *persistentStorage) doGc(ctx context.Context, gcTs uint64) {
	p.mu.Lock()
	if gcTs > p.upperBound.ResolvedTs {
		// It might happen when all changefeed is removed in the maintainer side,
		// the gc safe point thus advanced.
		log.Warn("gc safe point is larger than resolvedTs, ignore it",
			zap.Uint64("gcTs", gcTs),
			zap.Uint64("resolvedTs", p.upperBound.ResolvedTs))
	}
	if gcTs <= p.gcTs {
		p.mu.Unlock()
		return
	}
	oldGcTs := p.gcTs
	p.mu.Unlock()

	serverConfig := config.GetGlobalServerConfig()
	if !serverConfig.Debug.SchemaStore.EnableGC {
		log.Info("gc is disabled", zap.Uint64("gcTs", gcTs))
		return
	}

	start := time.Now()
	_, _, _, err := persistSchemaSnapshotWithEncryption(
		ctx, p.db, p.kvStorage, gcTs, false, p.encryptionManager, p.keyspaceID)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		log.Warn("fail to write kv snapshot during gc",
			zap.Uint64("gcTs", gcTs), zap.Error(err))
		// TODO: return err and retry?
		return
	}
	log.Info("gc finish write schema snapshot",
		zap.Uint64("gcTs", gcTs), zap.Any("duration", time.Since(start)))

	// clean data in memory before clean data on disk
	p.cleanObsoleteDataInMemory(gcTs)
	log.Info("gc finish clean in memory data",
		zap.Uint64("gcTs", gcTs), zap.Any("duration", time.Since(start)))

	cleanObsoleteData(p.db, oldGcTs, gcTs)
	log.Info("gc finish", zap.Uint64("gcTs", gcTs), zap.Any("duration", time.Since(start)))
}

func (p *persistentStorage) cleanObsoleteDataInMemory(gcTs uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gcTs = gcTs
	p.catalogIndexes.Range(func(key, _ any) bool {
		if key.(uint64) <= gcTs {
			p.catalogIndexes.Delete(key)
		}
		return true
	})

	// clean tablesDDLHistory
	tablesToRemove := make(map[int64]interface{})
	for tableID := range p.tablesDDLHistory {
		i := sort.Search(len(p.tablesDDLHistory[tableID]), func(i int) bool {
			return p.tablesDDLHistory[tableID][i] > gcTs
		})
		if i == len(p.tablesDDLHistory[tableID]) {
			tablesToRemove[tableID] = nil
			continue
		}
		p.tablesDDLHistory[tableID] = p.tablesDDLHistory[tableID][i:]
	}
	for tableID := range tablesToRemove {
		delete(p.tablesDDLHistory, tableID)
	}

	// clean tableTriggerDDLHistory
	i := sort.Search(len(p.tableTriggerDDLHistory), func(i int) bool {
		return p.tableTriggerDDLHistory[i] > gcTs
	})
	p.tableTriggerDDLHistory = p.tableTriggerDDLHistory[i:]

	// clean tableInfoStoreMap
	// Note: tableInfoStoreMap need to keep one version before gcTs,
	//  so it has different gc logic with tablesDDLHistory
	tablesToRemove = make(map[int64]interface{})
	for tableID, store := range p.tableInfoStoreMap {
		if needRemove := store.gc(gcTs); needRemove {
			tablesToRemove[tableID] = nil
		}
	}
	for tableID := range tablesToRemove {
		delete(p.tableInfoStoreMap, tableID)
	}
}

func (p *persistentStorage) updateUpperBound(upperBound UpperBoundMeta) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.upperBound = upperBound
	p.upperBoundChanged = true
}

func (p *persistentStorage) getUpperBound() UpperBoundMeta {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.upperBound
}

func (p *persistentStorage) persistUpperBoundPeriodically(ctx context.Context) {
	defer p.wg.Done()
	ticker := time.NewTicker(10 * time.Second)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.mu.Lock()
			if !p.upperBoundChanged {
				log.Warn("schema store upper bound not changed")
				p.mu.Unlock()
				continue
			}
			upperBound := p.upperBound
			p.upperBoundChanged = false
			p.mu.Unlock()

			writeUpperBoundMeta(p.db, upperBound)
		}
	}
}

func isAddFullTextIndexDDL(job *model.Job) bool {
	if !strings.Contains(strings.ToUpper(job.Query), "FULLTEXT") {
		return false
	}

	p := parser.New()
	p.SetSQLMode(job.SQLMode)
	stmt, err := p.ParseOneStmt(job.Query, job.Charset, job.Collate)
	if err != nil {
		return false
	}

	alterTable, ok := stmt.(*ast.AlterTableStmt)
	if !ok {
		return false
	}
	for _, spec := range alterTable.Specs {
		if spec.Tp == ast.AlterTableAddConstraint &&
			spec.Constraint != nil &&
			spec.Constraint.Tp == ast.ConstraintFulltext {
			return true
		}
	}
	return false
}

func (p *persistentStorage) handleDDLJob(job *model.Job) error {
	if job.Type == model.ActionCreateTables {
		// BR can batch views and writable sequences with protected tables.
		// Only base tables participate in the physical table lifecycle.
		nonPhysical := func(info *model.TableInfo) bool { return !info.IsBaseTable() }
		infos := job.BinlogInfo.MultipleTableInfos
		if slices.ContainsFunc(infos, nonPhysical) {
			job.BinlogInfo.MultipleTableInfos = slices.DeleteFunc(slices.Clone(infos), nonPhysical)
		}
		if len(job.BinlogInfo.MultipleTableInfos) == 0 {
			return nil
		}
	}
	p.mu.Lock()

	if shouldSkipDDL(job, p.tableMap) {
		p.mu.Unlock()
		return nil
	}

	// ALTER TABLE t2 ADD FULLTEXT INDEX (b) WITH PARSER standard;
	// TODO: remove this after ADD FULLTEXT INDEX has a dedicated action type in tidb repo
	if job.Type != model.ActionCreateTables && isAddFullTextIndexDDL(job) {
		job.Type = filter.ActionAddFullTextIndex
	}
	// CREATE HYBRID INDEX i_idx ON t(b, c, d, e, g) PARAMETER
	// TODO: remove this after CREATE HYBRID INDEX has a dedicated action type in tidb repo
	if strings.HasPrefix(strings.TrimSpace(strings.ToUpper(job.Query)), "CREATE HYBRID INDEX") {
		job.Type = filter.ActionCreateHybridIndex
	}

	handler, ok := allDDLHandlers[job.Type]
	if !ok {
		log.Warn("unknown ddl type, ignore it", zap.Any("ddlType", job.Type), zap.String("query", job.Query))
		p.mu.Unlock()
		return nil
	}
	if err := p.checkDDLMetadata(job); err != nil {
		p.mu.Unlock()
		return err
	}
	p.mu.Unlock()

	if handler.prepareJobFunc != nil {
		if err := handler.prepareJobFunc(p, job); err != nil {
			return err
		}
	}

	p.mu.Lock()

	ddlEvent, err := handler.buildPersistedDDLEventFunc(buildPersistedDDLEventFuncArgs{
		job:          job,
		databaseMap:  p.databaseMap,
		tableMap:     p.tableMap,
		partitionMap: p.partitionMap,
	})
	if err == nil && job.Type == model.ActionRenameTables && len(ddlEvent.MultipleTableInfos) == 0 {
		// All pairs belong to system schemas or sequences.
		p.mu.Unlock()
		return nil
	}
	if err == nil && (job.Type == model.ActionRenameTable || job.Type == model.ActionRenameTables) {
		err = p.checkRenameSources(&ddlEvent)
	}
	p.mu.Unlock()
	if err != nil {
		return err
	}

	// Bind view dependencies to the catalog at this DDL's commit, before storing
	// the SQL. Current in-memory metadata omits newly created views, and replay
	// must not depend on the latest catalog or on a changefeed's route rules.
	if job.Type == model.ActionCreateView && ddlEvent.TableInfo != nil && ddlEvent.TableInfo.View != nil {
		resolve := newViewTableResolver(getSnapshotMeta(p.kvStorage, ddlEvent.FinishedTs))
		if err := normalizeCreateViewQueryWithStoredSelect(&ddlEvent, resolve); err != nil {
			return err
		}
	}

	if handler.enrichPersistedDDLEventFunc != nil {
		if err := handler.enrichPersistedDDLEventFunc(p.getTableInfoAtTs, &ddlEvent); err != nil {
			return err
		}
	}
	failpoint.Inject("beforePersistingDDL", func() {
		failpoint.Call("github.com/pingcap/ticdc/logservice/schemastore/beforePersistingDDL")
	})

	// Note: need write ddl event to disk before update ddl history,
	// because other goroutines may read ddl events from disk according to ddl history
	err = writePersistedDDLEventWithEncryption(p.db, &ddlEvent, p.encryptionManager, p.keyspaceID)
	if err != nil {
		return errors.Trace(err)
	}
	failpoint.Inject("afterPersistingDDL", func() {
		failpoint.Call("github.com/pingcap/ticdc/logservice/schemastore/afterPersistingDDL")
	})

	p.applyPersistedDDL(&ddlEvent)
	return nil
}

// Refreshes and regular DDLs publish the same history, registered table
// versions and current metadata, in that order, after the Pebble write.
func (p *persistentStorage) applyPersistedDDL(ddlEvent *PersistedDDLEvent) {
	handler := getDDLHandler(ddlEvent)
	p.mu.Lock()
	defer p.mu.Unlock()
	if ddlEvent.needsCatalogIndex() {
		ddlEvent.catalogIndex = newCatalogIndex(ddlEvent)
		p.catalogIndexes.Store(ddlEvent.FinishedTs, ddlEvent.catalogIndex)
	}
	// Note: `updateDDLHistory` must be before `updateDatabaseInfoAndTableInfo`,
	// because `updateDDLHistory` will refer to the info in databaseMap and tableMap,
	// and `updateDatabaseInfoAndTableInfo` may delete some info from databaseMap and tableMap
	p.tableTriggerDDLHistory = handler.updateDDLHistoryFunc(updateDDLHistoryFuncArgs{
		ddlEvent:               ddlEvent,
		databaseMap:            p.databaseMap,
		tableMap:               p.tableMap,
		partitionMap:           p.partitionMap,
		tablesDDLHistory:       p.tablesDDLHistory,
		tableTriggerDDLHistory: p.tableTriggerDDLHistory,
	})

	// Iterate before updating schema metadata because some DDLs, such as drop
	// schema, need the old metadata to determine their affected physical tables.
	handler.iterateEventTablesFunc(iterateEventTablesFuncArgs{
		event:        ddlEvent,
		databaseMap:  p.databaseMap,
		partitionMap: p.partitionMap,
		apply: func(tableIDs ...int64) {
			for _, tableID := range tableIDs {
				if store, ok := p.tableInfoStoreMap[tableID]; ok {
					switch model.ActionType(ddlEvent.Type) {
					case model.ActionCreateTable, model.ActionCreateTables:
						log.Warn("table was registered before create DDL was handled",
							zap.Int64("tableID", tableID),
							zap.Uint64("finishedTs", ddlEvent.FinishedTs))
					default:
					}
					store.applyDDL(ddlEvent)
				}
			}
		},
	})

	handler.updateSchemaMetadataFunc(updateSchemaMetadataFuncArgs{
		event:           ddlEvent,
		databaseMap:     p.databaseMap,
		tableMap:        p.tableMap,
		partitionMap:    p.partitionMap,
		partitionOwners: p.partitionOwners,
	})
}

// Check decoded source names after cyclic rename IDs have been resolved,
// before persisting any part of a rename. Requires p.mu.
func (p *persistentStorage) checkRenameSources(event *PersistedDDLEvent) error {
	check := func(info *model.TableInfo, source string) error {
		if info.ID != InvalidTableID && !info.IsView() && !filter.IsSysSchema(source) && p.tableMap[info.ID] == nil {
			return errors.ErrSchemaStorageTableMiss.GenWithStackByArgs(info.ID)
		}
		return nil
	}
	if model.ActionType(event.Type) == model.ActionRenameTable {
		return check(event.TableInfo, event.ExtraSchemaName)
	}
	for i, info := range event.MultipleTableInfos {
		if err := check(info, event.ExtraSchemaNames[i]); err != nil {
			return err
		}
	}
	return nil
}

// checkDDLMetadata requires p.mu. Only a refresh marker can establish the
// replication start of an object restored outside the DDL stream.
func (p *persistentStorage) checkDDLMetadata(job *model.Job) error {
	if job.SchemaID <= 0 || job.Type == model.ActionCreateSchema || job.Type == model.ActionRecoverSchema {
		return nil
	}
	// A multi-rename validates each retained pair. A single rename
	// into a system database only needs its source in the catalog.
	if job.Type == model.ActionRenameTables || (job.Type == model.ActionRenameTable && filter.IsSysSchema(job.SchemaName)) {
		return nil
	}
	if p.databaseMap[job.SchemaID] == nil {
		return errors.ErrSnapshotSchemaNotFound.GenWithStackByArgs(job.SchemaID)
	}
	if job.TableID <= 0 || p.tableMap[job.TableID] != nil {
		return nil
	}
	switch job.Type {
	case model.ActionCreateTable, model.ActionCreateTables, model.ActionRecoverTable,
		model.ActionCreateView, model.ActionDropView, model.ActionRenameTable:
		// These jobs carry their own metadata. A rename can introduce a
		// table whose creation in a system schema was filtered out.
		return nil
	}
	if info := job.BinlogInfo.TableInfo; info != nil && info.IsView() {
		return nil
	}
	return errors.ErrSchemaStorageTableMiss.GenWithStackByArgs(job.TableID)
}

func shouldSkipDDL(job *model.Job, tableMap map[int64]*BasicTableInfo) bool {
	switch job.Type {
	// Skipping ActionCreateTable and ActionCreateTables when the table already exists:
	// 1. It is possible to receive ActionCreateTable and ActionCreateTables multiple times,
	//    and filtering duplicates in a generic way is challenging.
	//    (SchemaVersion checks are unreliable because versions might not be strictly ordered in some cases.)
	// 2. ActionCreateTable and ActionCreateTables for the same table may have different commit ts.
	//    One of these actions could be garbage collected, leaving the table present in the snapshot.
	//    Therefore, the only reliable way to determine if a later DDL operation is redundant
	//    is by verifying whether the table already exists.
	case model.ActionCreateTable:
		// Note: partition table's logical table id is also in tableMap
		if _, ok := tableMap[job.BinlogInfo.TableInfo.ID]; ok {
			log.Debug("table already exists. ignore DDL",
				zap.Int64("schemaID", job.SchemaID),
				zap.String("schemaName", job.SchemaName),
				zap.Int64("tableID", job.TableID),
				zap.String("tableName", job.TableName),
				zap.String("DDL", job.Query),
				zap.Int64("schemaVersion", job.BinlogInfo.SchemaVersion),
				zap.Uint64("finishedTs", job.BinlogInfo.FinishedTS))
			return true
		}
	case model.ActionCreateTables:
		// For duplicate create tables ddl job, the tables in the job should be same, check the first table is enough
		if _, ok := tableMap[job.BinlogInfo.MultipleTableInfos[0].ID]; ok {
			log.Debug("table already exists. ignore DDL",
				zap.Int64("schemaID", job.SchemaID),
				zap.String("schemaName", job.SchemaName),
				zap.Int64("tableID", job.TableID),
				zap.String("tableName", job.TableName),
				zap.String("DDL", job.Query),
				zap.Int64("schemaVersion", job.BinlogInfo.SchemaVersion),
				zap.Uint64("finishedTs", job.BinlogInfo.FinishedTS))
			return true
		}
	// Sequences are omitted from snapshots and their other DDLs are ignored.
	case model.ActionRenameTable:
		return (job.BinlogInfo.TableInfo != nil && job.BinlogInfo.TableInfo.IsSequence()) ||
			(filter.IsSysSchema(job.SchemaName) && tableMap[job.TableID] == nil)
	case model.ActionRenameTables:
		for _, info := range job.BinlogInfo.MultipleTableInfos {
			if !info.IsSequence() {
				return false
			}
		}
		return true
	// DDLs ignored
	case model.ActionLockTable,
		model.ActionUnlockTable,
		// BR changes the upstream table's write mode during restore. It does
		// not change the row schema or the downstream table's write mode.
		model.ActionAlterTableMode,
		model.ActionRepairTable,
		model.ActionSetTiFlashReplica,
		model.ActionUpdateTiFlashReplicaStatus,
		model.ActionCreateSequence,
		model.ActionAlterSequence,
		model.ActionDropSequence,
		model.ActionModifyTableAutoIDCache,
		model.ActionRebaseAutoRandomBase,
		model.ActionAddCheckConstraint,
		model.ActionDropCheckConstraint,
		model.ActionAlterCheckConstraint,
		model.ActionAlterTableAttributes,
		model.ActionAlterTablePartitionAttributes,
		model.ActionCreatePlacementPolicy,
		model.ActionAlterPlacementPolicy,
		model.ActionDropPlacementPolicy,
		model.ActionAlterTablePartitionPlacement,
		model.ActionModifySchemaDefaultPlacement,
		model.ActionAlterTablePlacement,
		model.ActionAlterCacheTable,
		model.ActionAlterNoCacheTable,
		model.ActionFlashbackCluster,
		model.ActionCreateResourceGroup,
		model.ActionAlterResourceGroup,
		model.ActionDropResourceGroup:
		log.Info("ignore ddl",
			zap.String("DDL", job.Query),
			zap.Int64("jobID", job.ID),
			zap.Uint64("finishedTs", job.BinlogInfo.FinishedTS),
			zap.Any("type", job.Type))
		return true
	}
	return false
}

func getDDLHandler(rawEvent *PersistedDDLEvent) *persistStorageDDLHandler {
	handler, ok := allDDLHandlers[model.ActionType(rawEvent.Type)]
	if !ok {
		log.Panic("unknown ddl type", zap.Any("ddlType", rawEvent.Type), zap.String("query", rawEvent.Query))
	}
	return handler
}

// NOTE: tableID identifies the dispatcher for exchange partition, rename tables,
// and eligibility-changing DDLs. Table trigger callers use common.DDLSpanTableID.
func buildDDLEvent(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher, tableID int64) (commonEvent.DDLEvent, bool, error) {
	// Restore mode determines admission independently of SQL markers.
	// The unlock job publishes the final schema for scheduling.
	if rawEvent.TableInfo != nil && rawEvent.TableInfo.Mode == model.TableModeRestore {
		return commonEvent.DDLEvent{}, false, nil
	}
	ddl, ok, err := getDDLHandler(rawEvent).buildDDLEventFunc(rawEvent, tableFilter, tableID)
	if rawEvent.BRMetadataOnly {
		ddl.NotSync = true
		// Rebuilding the last replication key can re-admit a retired table.
		for i := range ddl.NeedAddedTables {
			ddl.NeedAddedTables[i].Restored = true
		}
	}
	if err == nil && ok && txnOrderMatcher != nil {
		// The trigger validates the full refresh. A physical dispatcher
		// only validates its own surviving table.
		if rawEvent.catalogIndex != nil && tableID != common.DDLSpanTableID {
			entry := rawEvent.catalogIndex.entries[tableID]
			if entry.info == nil || ddl.NeedDroppedTables != nil {
				return ddl, ok, nil
			}
			rawEvent = &PersistedDDLEvent{Type: rawEvent.Type, SchemaName: entry.db.SchemaName, TableInfo: entry.info}
		}
		if validationErr := applyTxnOrderDDLPolicy(rawEvent, tableFilter, txnOrderMatcher, ddl.NeedAddedTables); validationErr != nil {
			// Deliver permanent validation failures through the dispatcher error path.
			ddl.Err = errors.WrapChangefeedUnretryableErr(validationErr).Error()
		}
	}
	return ddl, ok, err
}

// applyTxnOrderDDLPolicy validates post-DDL schemas and keeps ordered additions unsplit.
func applyTxnOrderDDLPolicy(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher, addedTables []commonEvent.Table) error {
	if txnOrderMatcher == nil {
		return nil
	}
	exchangePartition := model.ActionType(rawEvent.Type) == model.ActionExchangeTablePartition
	var orderedIDs map[int64]struct{}
	if len(addedTables) != 0 && !exchangePartition {
		orderedIDs = make(map[int64]struct{}, len(addedTables))
	}
	verify := func(schema string, info *model.TableInfo) error {
		if info == nil || info.Mode == model.TableModeRestore || !txnOrderMatcher.Match(schema, info.Name.O) {
			return nil
		}
		if info.GetPartitionInfo() == nil {
			if orderedIDs != nil {
				orderedIDs[info.ID] = struct{}{}
			}
			return nil
		}
		tableInfo := common.WrapTableInfo(schema, info)
		if tableFilter != nil && (tableFilter.ShouldIgnoreTable(schema, info.Name.O) || !tableFilter.IsEligibleTable(tableInfo)) {
			return nil
		}
		return verifyTxnOrderTable(txnOrderMatcher, tableInfo)
	}
	schema := rawEvent.SchemaName
	if exchangePartition {
		schema = rawEvent.ExtraSchemaName
	}
	if err := verify(schema, rawEvent.TableInfo); err != nil {
		return err
	}
	for i, info := range rawEvent.MultipleTableInfos {
		// Intermediate rename steps do not describe a table in the final schema.
		if info != nil && info.ID == InvalidTableID {
			continue
		}
		schema := rawEvent.SchemaName
		if len(rawEvent.SchemaNames) > i {
			schema = rawEvent.SchemaNames[i]
		}
		if err := verify(schema, info); err != nil {
			return err
		}
	}
	for _, catalog := range rawEvent.Catalog {
		for _, info := range catalog.Tables {
			if err := verify(catalog.SchemaName, info); err != nil {
				return err
			}
		}
	}
	for i := range addedTables {
		added := &addedTables[i]
		if exchangePartition {
			// EXCHANGE PARTITION can assign the normal table a former partition ID.
			info, _ := extractTableInfoFuncForExchangeTablePartition(rawEvent, added.TableID)
			if info != nil && txnOrderMatcher.Match(info.GetSchemaName(), info.GetTableName()) {
				added.Splitable = false
			}
		} else if _, ordered := orderedIDs[added.TableID]; ordered {
			added.Splitable = false
		}
	}
	return nil
}

func verifyTxnOrderTable(matcher *ordering.TxnOrderMatcher, tableInfo *common.TableInfo) error {
	if tableInfo.IsPartitionTable() && matcher.Match(tableInfo.GetSchemaName(), tableInfo.GetTableName()) {
		return errors.ErrInvalidReplicaConfig.GenWithStackByArgs(
			"sink.mysql-config.txn-order-tables does not support partitioned table " + tableInfo.TableName.String())
	}
	return nil
}

// buildTableDDLEvent builds the DDL event fetched for one physical table
// dispatcher and attaches the state of that table after the DDL.
//
// extractTableInfoFunc is the single source of truth for how a DDL changes a
// physical table: it drives both the versioned table info store and the table
// state carried by the event. When it returns a table info, the event carries
// that info as DDLEvent.TableInfo, so the event collector can replace the
// dispatcher's cached table info with the event's own table info without
// knowing the DDL type.
func buildTableDDLEvent(rawEvent *PersistedDDLEvent, tableFilter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher, tableID int64) (commonEvent.DDLEvent, bool, error) {
	ddlEvent, ok, err := buildDDLEvent(rawEvent, tableFilter, txnOrderMatcher, tableID)
	if err != nil || !ok {
		return ddlEvent, ok, err
	}
	tableInfo, _ := getDDLHandler(rawEvent).extractTableInfoFunc(rawEvent, tableID)
	change := &commonEvent.TableStateChange{
		PhysicalTableID: tableID,
		Kind:            commonEvent.TableStateUnchanged,
	}
	if tableInfo != nil {
		change.Kind = commonEvent.TableStateUpdated
		ddlEvent.TableInfo = tableInfo
	}
	ddlEvent.TableStateChange = change
	return ddlEvent, true, nil
}
