// Copyright 2025 PingCAP, Inc.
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
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/logservice/logpuller"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/keyspace"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/tikv/client-go/v2/oracle"
	pd "github.com/tikv/pd/client"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"golang.org/x/time/rate"
)

type SchemaStore interface {
	common.SubModule

	GetAllPhysicalTables(ctx context.Context, keyspaceMeta common.KeyspaceMeta, snapTs uint64, filter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher) ([]commonEvent.Table, error)

	RegisterTable(ctx context.Context, keyspaceMeta common.KeyspaceMeta, tableID int64, startTs uint64) error

	UnregisterTable(keyspaceMeta common.KeyspaceMeta, tableID int64) error

	// GetTableInfo returns full table schema with the largest version <= ts.
	// It is for already admitted table dispatchers: the table must have been
	// registered through RegisterTable so schema store keeps its versioned table
	// info cache.
	GetTableInfo(ctx context.Context, keyspaceMeta common.KeyspaceMeta, tableID int64, ts uint64) (*common.TableInfo, error)

	// TODO: how to respect tableFilter
	GetTableDDLEventState(keyspaceMeta common.KeyspaceMeta, tableID int64) (DDLEventState, error)

	// FetchTableDDLEvents returns the next ddl events which finishedTs are within the range (start, end]
	// The caller must ensure end <= current resolvedTs
	// TODO: add a parameter limit
	FetchTableDDLEvents(keyspaceMeta common.KeyspaceMeta, dispatcherID common.DispatcherID, tableID int64, tableFilter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher, start, end uint64) ([]commonEvent.DDLEvent, error)

	// FetchTableTriggerDDLEvents returns at most limit events in (start, end].
	// An end of zero means unbounded. The returned watermark covers only this page.
	FetchTableTriggerDDLEvents(
		keyspaceMeta common.KeyspaceMeta, dispatcherID common.DispatcherID, tableFilter filter.Filter,
		txnOrderMatcher *ordering.TxnOrderMatcher, start, end uint64, limit int,
	) ([]commonEvent.DDLEvent, uint64, error)

	// AcquireKeyspace registers the keyspace and prevents idle retirement
	// until the caller invokes the returned release function.
	AcquireKeyspace(ctx context.Context, keyspaceMeta common.KeyspaceMeta) (release func(), err error)

	// RegisterKeyspace register a keyspace to fetch table ddl
	RegisterKeyspace(ctx context.Context, keyspaceMeta common.KeyspaceMeta) error
}

type DDLEventState struct {
	ResolvedTs       uint64
	MaxEventCommitTs uint64
}

type keyspaceSchemaStore struct {
	ctx           context.Context
	cancel        context.CancelFunc
	ddlJobFetcher *ddlJobFetcher
	gcKeeper      *schemaStoreGCKeeper
	pdClock       pdutil.Clock

	// lifecycleMu prevents the persistent storage from being closed while a
	// schema store API call is still using it. Canceling ctx prevents new users
	// from acquiring the store once teardown starts.
	lifecycleMu sync.RWMutex
	closeOnce   sync.Once
	closeErr    error
	runWg       sync.WaitGroup
	// retirementDone is guarded by the schema store's keyspaceLocker.
	retirementDone chan struct{}

	// store unresolved ddl event in memory, it is thread safe
	unsortedCache *ddlCache

	// store ddl event and other metadata on disk, it is thread safe
	dataStorage *persistentStorage

	notifyCh chan any

	// pendingResolvedTs is the largest resolvedTs the pending ddl events
	pendingResolvedTs atomic.Uint64
	// resolvedTs is the largest resolvedTs of all applied ddl events
	// Invariant: resolvedTs >= pendingResolvedTs
	resolvedTs atomic.Uint64

	// the following two fields are used to filter out duplicate ddl events
	// they will just be updated and read by a single goroutine, so no lock is needed

	// max finishedTs of all applied ddl events
	finishedDDLTs uint64
	// max schemaVersion of all applied ddl events
	schemaVersion int64
}

func (s *keyspaceSchemaStore) acquire() bool {
	if s.ctx != nil {
		select {
		case <-s.ctx.Done():
			return false
		default:
		}
	}
	s.lifecycleMu.RLock()
	if s.ctx != nil {
		select {
		case <-s.ctx.Done():
			s.lifecycleMu.RUnlock()
			return false
		default:
		}
	}
	return true
}

func (s *keyspaceSchemaStore) release() {
	s.lifecycleMu.RUnlock()
}

// inUse checks for active callers and table dispatchers. Retirement must
// recheck under keyspaceLocker to prevent new callers from acquiring the store.
func (s *keyspaceSchemaStore) inUse() bool {
	if !s.lifecycleMu.TryLock() {
		return true
	}
	defer s.lifecycleMu.Unlock()
	if s.dataStorage == nil {
		return false
	}
	if !s.dataStorage.mu.TryRLock() {
		return true
	}
	defer s.dataStorage.mu.RUnlock()
	return len(s.dataStorage.tableInfoStoreMap) != 0
}

func (s *keyspaceSchemaStore) close() error {
	s.closeOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}

		s.lifecycleMu.Lock()
		defer s.lifecycleMu.Unlock()

		if s.ddlJobFetcher != nil {
			s.ddlJobFetcher.close()
		}
		s.runWg.Wait()
		if s.dataStorage != nil {
			s.closeErr = s.dataStorage.close()
		}
	})
	return s.closeErr
}

const (
	schemaStoreGCDeleteTimeout       = 10 * time.Second
	schemaStoreIdleCheckInterval     = 10 * time.Second
	schemaStoreIdleCheckBatchSize    = 64
	schemaStoreChangefeedReadTimeout = 2 * time.Second
)

func (s *keyspaceSchemaStore) tryUpdateResolvedTs() {
	pendingTs := s.pendingResolvedTs.Load()
	resolvedTs := s.resolvedTs.Load()
	defer func() {
		pdPhyTs := oracle.GetPhysical(s.pdClock.CurrentTime())
		resolvedPhyTs := oracle.ExtractPhysical(pendingTs)
		resolvedLag := float64(pdPhyTs-resolvedPhyTs) / 1e3
		schemaStoreResolvedTsLagGauge.Set(resolvedLag)
	}()

	if pendingTs <= resolvedTs {
		return
	}
	resolvedEvents := s.unsortedCache.fetchSortedDDLEventBeforeTS(pendingTs)
	for idx, event := range resolvedEvents {
		if event.Job.BinlogInfo.SchemaVersion == 0 /* means the ddl is ignored in upstream */ {
			log.Info("skip ddl job with empty SchemaVersion",
				zap.Any("type", event.Job.Type),
				zap.String("job", event.Job.Query),
				zap.Int64("jobSchemaVersion", event.Job.BinlogInfo.SchemaVersion),
				zap.Uint64("jobFinishTs", event.Job.BinlogInfo.FinishedTS),
				zap.Uint64("jobCommitTs", event.CommitTs),
				zap.Any("storeSchemaVersion", s.schemaVersion),
				zap.Uint64("storeFinishedDDLTS", s.finishedDDLTs))
			continue
		}
		if event.Job.BinlogInfo.FinishedTS <= s.finishedDDLTs {
			log.Info("skip already applied ddl job",
				zap.Any("type", event.Job.Type),
				zap.String("job", event.Job.Query),
				zap.Int64("jobSchemaVersion", event.Job.BinlogInfo.SchemaVersion),
				zap.Uint64("jobFinishTs", event.Job.BinlogInfo.FinishedTS),
				zap.Uint64("jobCommitTs", event.CommitTs),
				zap.Any("storeSchemaVersion", s.schemaVersion),
				zap.Uint64("storeFinishedDDLTS", s.finishedDDLTs))
			continue
		}
		log.Info("handle a ddl job",
			zap.Int64("schemaID", event.Job.SchemaID),
			zap.String("schemaName", event.Job.SchemaName),
			zap.Int64("tableID", event.Job.TableID),
			zap.String("tableName", event.Job.TableName),
			zap.Any("type", event.Job.Type),
			zap.String("DDL", event.Job.Query),
			zap.Int64("schemaVersion", event.Job.BinlogInfo.SchemaVersion),
			zap.Uint64("jobFinishTs", event.Job.BinlogInfo.FinishedTS),
			zap.Any("storeSchemaVersion", s.schemaVersion),
			zap.Uint64("storeFinishedDDLTS", s.finishedDDLTs))

		err := s.dataStorage.handleDDLJob(event.Job)
		if err != nil {
			// Keep failed and later events for retry. They are removed from cache when fetched.
			for _, pendingEvent := range resolvedEvents[idx:] {
				s.unsortedCache.addDDLEvent(pendingEvent)
			}
			pendingTs = resolvedTs
			// A resolved ts cannot split events with the same commit ts.
			lastHandledEventIdx := idx - 1
			for lastHandledEventIdx >= 0 &&
				resolvedEvents[lastHandledEventIdx].CommitTs == event.CommitTs {
				lastHandledEventIdx--
			}
			if lastHandledEventIdx >= 0 && resolvedEvents[lastHandledEventIdx].CommitTs > pendingTs {
				pendingTs = resolvedEvents[lastHandledEventIdx].CommitTs
			}
			log.Error("handle ddl job failed, retry later",
				zap.Int64("schemaID", event.Job.SchemaID),
				zap.String("schemaName", event.Job.SchemaName),
				zap.Int64("tableID", event.Job.TableID),
				zap.String("tableName", event.Job.TableName),
				zap.Any("type", event.Job.Type),
				zap.String("DDL", event.Job.Query),
				zap.Int64("jobSchemaVersion", event.Job.BinlogInfo.SchemaVersion),
				zap.Uint64("jobFinishTs", event.Job.BinlogInfo.FinishedTS),
				zap.Uint64("jobCommitTs", event.CommitTs),
				zap.Any("storeSchemaVersion", s.schemaVersion),
				zap.Uint64("storeFinishedDDLTS", s.finishedDDLTs),
				zap.Error(err))
			break
		}

		// Update dedup watermark only after DDL is persisted successfully.
		s.schemaVersion = event.Job.BinlogInfo.SchemaVersion
		s.finishedDDLTs = event.Job.BinlogInfo.FinishedTS
	}

	// When register a new table, it will load all ddl jobs from disk for the table,
	// so we can only update resolved ts after all ddl jobs are written to disk
	// Can we optimize it to update resolved ts more eagerly?
	s.resolvedTs.Store(pendingTs)
	s.dataStorage.updateUpperBound(UpperBoundMeta{
		FinishedDDLTs: s.finishedDDLTs,
		SchemaVersion: s.schemaVersion,
		ResolvedTs:    pendingTs,
	})
}

// TODO tenfyzhong 2025-09-13 13:40:26 use a chan to decoupling
func (s *keyspaceSchemaStore) writeDDLEvent(ddlEvent DDLJobWithCommitTs) {
	log.Debug("write ddl event",
		zap.Int64("schemaID", ddlEvent.Job.SchemaID),
		zap.Int64("tableID", ddlEvent.Job.TableID),
		zap.Uint64("finishedTs", ddlEvent.Job.BinlogInfo.FinishedTS),
		zap.String("query", ddlEvent.Job.Query))

	serverConfig := config.GetGlobalServerConfig()
	for _, ts := range serverConfig.Debug.SchemaStore.IgnoreDDLCommitTs {
		if ts == ddlEvent.CommitTs {
			log.Info("ignore ddl job by commit ts",
				zap.Uint64("commitTs", ts),
				zap.String("query", ddlEvent.Job.Query))
			return
		}
	}

	if !filter.IsSysSchema(ddlEvent.Job.SchemaName) {
		s.unsortedCache.addDDLEvent(ddlEvent)
	}
}

// TODO tenfyzhong 2025-09-13 13:40:26 use a chan to decoupling
// advancePendingResolvedTs will be call by ddlJobFetcher when it fetched a new ddl event
// it will update the pendingResolvedTs and notify the updateResolvedTs goroutine to apply the ddl event
func (s *keyspaceSchemaStore) advancePendingResolvedTs(resolvedTs uint64) {
	for {
		currentTs := s.pendingResolvedTs.Load()
		if resolvedTs <= currentTs {
			return
		}
		if s.pendingResolvedTs.CompareAndSwap(currentTs, resolvedTs) {
			select {
			case s.notifyCh <- struct{}{}:
			default:
			}
			return
		}
	}
}

// TODO: use notify instead of sleep
// waitResolvedTs will wait until the schemaStore resolved ts is greater than or equal to ts.
func (s *keyspaceSchemaStore) waitResolvedTs(ctx context.Context, tableID int64, ts uint64, logInterval time.Duration) error {
	start := time.Now()
	lastLogTime := time.Now()
	var done <-chan struct{}
	if s.ctx != nil {
		done = s.ctx.Done()
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	defer func() {
		schemaStoreWaitResolvedTsDurationHist.Observe(time.Since(start).Seconds())
	}()
	for {
		if s.resolvedTs.Load() >= ts {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			return errors.ErrKeyspaceNotFound.FastGenByArgs(s.dataStorage.keyspaceID)
		case <-ticker.C:
		}
		if time.Since(lastLogTime) > logInterval {
			log.Info("wait resolved ts slow",
				zap.Int64("tableID", tableID),
				zap.Any("ts", ts),
				zap.Uint64("resolvedTS", s.resolvedTs.Load()),
				zap.Any("time", time.Since(start)))
			lastLogTime = time.Now()
		}
	}
}

type schemaStore struct {
	pdClock pdutil.Clock
	pdCli   pd.Client
	etcdCli etcd.CDCEtcdClient
	root    string
	ctx     context.Context
	cancel  context.CancelFunc

	// keyspaceSchemaStoreMap is a map to store *keyspaceSchemaStore for every keyspace.
	// The key is keyspaceID
	keyspaceSchemaStoreMap map[uint32]*keyspaceSchemaStore
	keyspaceLocker         sync.RWMutex
	// Only the idle check loop consumes this snapshot. Keep IDs so a sweep
	// cannot retain closed stores or starve older entries as new ones arrive.
	idleCheckQueue []uint32
	// The idle loop drains this FIFO after retiring local stores. A canceled
	// placeholder in keyspaceSchemaStoreMap serializes deletion with registration.
	pendingKeeperDeletes []*keyspaceSchemaStore
	// A tombstone keyspace cannot become enabled again and its ID cannot be
	// reused. Remember it after teardown so a later API call cannot recreate the
	// schema store and its background tasks.
	tombstoneKeyspaces map[uint32]struct{}
}

func New(root string, pdCli pd.Client, etcdCli etcd.CDCEtcdClient) SchemaStore {
	ctx, cancel := context.WithCancel(context.Background())
	s := &schemaStore{
		pdClock:                appcontext.GetService[pdutil.Clock](appcontext.DefaultPDClock),
		pdCli:                  pdCli,
		etcdCli:                etcdCli,
		root:                   root,
		ctx:                    ctx,
		cancel:                 cancel,
		keyspaceSchemaStoreMap: make(map[uint32]*keyspaceSchemaStore),
		tombstoneKeyspaces:     make(map[uint32]struct{}),
	}
	return s
}

func (s *schemaStore) Name() string {
	return appcontext.SchemaStore
}

// acquireKeyspaceSchemaStore returns a store with its lifecycle read lock held.
// The caller must call store.release when it no longer accesses the store.
func (s *schemaStore) acquireKeyspaceSchemaStore(ctx context.Context, keyspaceMeta common.KeyspaceMeta) (*keyspaceSchemaStore, error) {
	for {
		s.keyspaceLocker.RLock()
		store := s.keyspaceSchemaStoreMap[keyspaceMeta.ID]
		if store != nil && store.retirementDone == nil && store.acquire() {
			s.keyspaceLocker.RUnlock()
			return store, nil
		}
		s.keyspaceLocker.RUnlock()

		// Registration waits if this keyspace is being checked for retirement.
		if err := s.RegisterKeyspace(ctx, keyspaceMeta); err != nil {
			return nil, err
		}
	}
}

func (s *schemaStore) AcquireKeyspace(ctx context.Context, keyspaceMeta common.KeyspaceMeta) (func(), error) {
	store, err := s.acquireKeyspaceSchemaStore(ctx, keyspaceMeta)
	if err != nil {
		return nil, err
	}
	return store.release, nil
}

func (s *schemaStore) Run(ctx context.Context) error {
	log.Info("schema store begin to run")
	// we should register the default keyspace when starting the server in classic mode
	if kerneltype.IsClassic() {
		times := 0
		for true {
			err := s.RegisterKeyspace(ctx, common.DefaultKeyspace)
			if err == nil {
				break
			}
			times++
			log.Warn("RegisterKeyspace failed", zap.Int("times", times), zap.Error(err))

			select {
			case <-ctx.Done():
				log.Warn("RegisterKeyspace context canceled", zap.Error(ctx.Err()))
				return ctx.Err()
			case <-time.After(2 * time.Second):
			}
		}
		return nil
	}
	checkCtx, cancel := s.newInitializationContext(ctx)
	defer cancel()
	ticker := time.NewTicker(schemaStoreIdleCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-checkCtx.Done():
			return nil
		case <-ticker.C:
			s.pruneIdleKeyspaces(checkCtx)
		}
	}
}

func (s *schemaStore) Close(ctx context.Context) error {
	// Cancel in-progress keyspace registration before waiting for the keyspace
	// lock. Registration can hold the lock while loading the initial snapshot.
	s.cancel()

	s.keyspaceLocker.RLock()
	stores := maps.Clone(s.keyspaceSchemaStoreMap)
	s.keyspaceLocker.RUnlock()

	keyspaceIDs := make([]uint32, 0, len(stores))
	for keyspaceID, store := range stores {
		s.keyspaceLocker.RLock()
		done := store.retirementDone
		s.keyspaceLocker.RUnlock()
		if done != nil {
			<-done
		}
		s.keyspaceLocker.RLock()
		stillRegistered := s.keyspaceSchemaStoreMap[keyspaceID] == store
		s.keyspaceLocker.RUnlock()
		if !stillRegistered {
			continue
		}
		keyspaceIDs = append(keyspaceIDs, keyspaceID)
		if err := store.close(); err != nil {
			log.Warn("schema store close failed", zap.Uint32("keyspaceID", keyspaceID), zap.Error(err))
		}
		if store.gcKeeper != nil {
			_ = closeSchemaStoreGCKeeper(keyspaceID, store.gcKeeper)
		}
	}
	log.Info("schema store closed", zap.Uint32s("keyspaceIDs", keyspaceIDs))
	return nil
}

// closeSchemaStoreGCKeeper uses a fresh bounded context so GC cleanup still
// runs during shutdown even if the caller's context has already been canceled.
func closeSchemaStoreGCKeeper(keyspaceID uint32, gcKeeper *schemaStoreGCKeeper) error {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), schemaStoreGCDeleteTimeout)
	defer cancel()
	err := gcKeeper.close(cleanupCtx)
	if err != nil {
		log.Warn("close schema store gc keeper failed",
			zap.Uint32("keyspaceID", keyspaceID),
			zap.String("serviceID", gcKeeper.serviceID()),
			zap.Error(err))
	}
	return err
}

func (s *schemaStore) GetAllPhysicalTables(ctx context.Context, keyspaceMeta common.KeyspaceMeta, snapTs uint64, filter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher) ([]commonEvent.Table, error) {
	store, err := s.acquireKeyspaceSchemaStore(ctx, keyspaceMeta)
	if err != nil {
		return nil, err
	}
	defer store.release()

	if err := store.waitResolvedTs(ctx, 0, snapTs, 10*time.Second); err != nil {
		return nil, err
	}
	return store.dataStorage.getAllPhysicalTables(snapTs, filter, txnOrderMatcher)
}

func (s *schemaStore) RegisterTable(ctx context.Context, keyspaceMeta common.KeyspaceMeta, tableID int64, startTs uint64) error {
	store, err := s.acquireKeyspaceSchemaStore(ctx, keyspaceMeta)
	if err != nil {
		return err
	}
	defer store.release()

	if err := store.waitResolvedTs(ctx, tableID, startTs, 5*time.Second); err != nil {
		return err
	}
	schemaStoreResolvedRegisterTableGauge.Inc()
	log.Info("register table",
		zap.Any("keyspace", keyspaceMeta),
		zap.Int64("tableID", tableID),
		zap.Uint64("startTs", startTs),
		zap.Uint64("resolvedTs", store.resolvedTs.Load()))
	return store.dataStorage.registerTable(tableID, startTs)
}

func (s *schemaStore) UnregisterTable(keyspaceMeta common.KeyspaceMeta, tableID int64) error {
	s.keyspaceLocker.RLock()
	store := s.keyspaceSchemaStoreMap[keyspaceMeta.ID]
	if store == nil || !store.acquire() {
		s.keyspaceLocker.RUnlock()
		return nil
	}
	s.keyspaceLocker.RUnlock()
	defer store.release()
	schemaStoreResolvedRegisterTableGauge.Dec()
	return store.dataStorage.unregisterTable(tableID)
}

func (s *schemaStore) GetTableInfo(ctx context.Context, keyspaceMeta common.KeyspaceMeta, tableID int64, ts uint64) (*common.TableInfo, error) {
	store, err := s.acquireKeyspaceSchemaStore(ctx, keyspaceMeta)
	if err != nil {
		return nil, err
	}
	defer store.release()

	schemaStoreGetTableInfoCounter.Inc()
	start := time.Now()
	defer func() {
		schemaStoreGetTableInfoLagHist.Observe(time.Since(start).Seconds())
	}()
	if err := store.waitResolvedTs(ctx, tableID, ts, 2*time.Second); err != nil {
		return nil, err
	}
	return store.dataStorage.getTableInfo(tableID, ts)
}

func (s *schemaStore) GetTableDDLEventState(keyspaceMeta common.KeyspaceMeta, tableID int64) (DDLEventState, error) {
	store, err := s.acquireKeyspaceSchemaStore(context.Background(), keyspaceMeta)
	if err != nil {
		return DDLEventState{}, err
	}
	defer store.release()

	resolvedTs := store.resolvedTs.Load()
	maxEventCommitTs := store.dataStorage.getMaxEventCommitTs(tableID, resolvedTs)
	return DDLEventState{
		ResolvedTs:       resolvedTs,
		MaxEventCommitTs: maxEventCommitTs,
	}, nil
}

// FetchTableDDLEvents returns the ddl events which finishedTs are within the range (start, end]
func (s *schemaStore) FetchTableDDLEvents(
	keyspaceMeta common.KeyspaceMeta, dispatcherID common.DispatcherID, tableID int64, tableFilter filter.Filter, txnOrderMatcher *ordering.TxnOrderMatcher, start, end uint64,
) ([]commonEvent.DDLEvent, error) {
	store, err := s.acquireKeyspaceSchemaStore(context.Background(), keyspaceMeta)
	if err != nil {
		return nil, err
	}
	defer store.release()

	currentResolvedTs := store.resolvedTs.Load()
	if end > currentResolvedTs {
		log.Warn("end should not be greater than current resolved ts",
			zap.Any("keyspace", keyspaceMeta),
			zap.Stringer("dispatcherID", dispatcherID),
			zap.Int64("tableID", tableID),
			zap.Uint64("start", start),
			zap.Uint64("end", end),
			zap.Uint64("currentResolvedTs", currentResolvedTs))
		return nil, errors.New(fmt.Sprintf("end %d should not be greater than current resolved ts %d", end, currentResolvedTs))
	}
	events, err := store.dataStorage.fetchTableDDLEvents(dispatcherID, tableID, tableFilter, txnOrderMatcher, start, end)
	if err != nil {
		return nil, err
	}
	return events, nil
}

// FetchTableTriggerDDLEvents returns the next ddl events which finishedTs are within the range (start, end]
func (s *schemaStore) FetchTableTriggerDDLEvents(
	keyspaceMeta common.KeyspaceMeta, _ common.DispatcherID, tableFilter filter.Filter,
	txnOrderMatcher *ordering.TxnOrderMatcher, start, end uint64, limit int,
) ([]commonEvent.DDLEvent, uint64, error) {
	store, err := s.acquireKeyspaceSchemaStore(context.Background(), keyspaceMeta)
	if err != nil {
		return nil, 0, err
	}
	defer store.release()

	// must get resolved ts first
	currentResolvedTs := store.resolvedTs.Load()
	if currentResolvedTs <= start {
		if end != 0 {
			currentResolvedTs = min(currentResolvedTs, end)
		}
		return nil, currentResolvedTs, nil
	}

	events, err := store.dataStorage.fetchTableTriggerDDLEvents(tableFilter, txnOrderMatcher, start, end, limit)
	if err != nil {
		return nil, 0, err
	}

	if len(events) == limit {
		return events, events[limit-1].FinishedTs, nil
	}
	resolvedTs := currentResolvedTs
	// after we get currentResolvedTs, there may be new ddl events with FinishedTs > currentResolvedTs
	// so we need to extend the end to include these new ddl events
	if len(events) > 0 && events[len(events)-1].FinishedTs > currentResolvedTs {
		resolvedTs = events[len(events)-1].FinishedTs
	}
	if end != 0 {
		resolvedTs = min(resolvedTs, end)
	}
	return events, resolvedTs, nil
}

// RegisterKeyspace register a keyspace to fetch table ddl
// Should be called after changefeed creates
// For classic mode, the keyspace is nil
func (s *schemaStore) RegisterKeyspace(
	ctx context.Context,
	keyspaceMeta common.KeyspaceMeta,
) error {
	for {
		s.keyspaceLocker.Lock()
		store := s.keyspaceSchemaStoreMap[keyspaceMeta.ID]
		if store == nil || store.retirementDone == nil {
			err := s.registerKeyspaceLocked(ctx, keyspaceMeta)
			s.keyspaceLocker.Unlock()
			return err
		}
		done := store.retirementDone
		s.keyspaceLocker.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-done:
		}
	}
}

func (s *schemaStore) registerKeyspaceLocked(ctx context.Context, keyspaceMeta common.KeyspaceMeta) error {
	// Close cancels the schema store context before acquiring keyspaceLocker.
	// Check it synchronously so registration cannot restart after Close releases
	// the lock. This must precede the existing-keyspace check because Close does
	// not remove closed keyspaces from the map.
	if err := s.ctx.Err(); err != nil {
		return err
	}
	// If the keyspace has already been registered
	// No need to register again
	if store := s.keyspaceSchemaStoreMap[keyspaceMeta.ID]; store != nil && store.ctx.Err() == nil {
		return nil
	}
	if _, tombstone := s.tombstoneKeyspaces[keyspaceMeta.ID]; tombstone {
		return errors.ErrKeyspaceNotFound.FastGenByArgs(keyspaceMeta.ID)
	}
	initializationCtx, cancelInitialization := s.newInitializationContext(ctx)
	defer cancelInitialization()
	if err := initializationCtx.Err(); err != nil {
		return err
	}
	keyspaceManager := appcontext.GetService[keyspace.Manager](appcontext.KeyspaceManager)

	kvStorage, err := keyspaceManager.GetStorage(initializationCtx, keyspaceMeta.Name)
	if err != nil {
		return err
	}

	// The schema store initialization needs two guarantees:
	// 1. the snapshot at gcSafePoint is still readable;
	// 2. the DDL history after that snapshot is not GC'ed before the local
	//    resolvedTs catches up.
	// The keeper is created before the initial snapshot and stays alive for the
	// whole schema store lifetime so both guarantees share the same GC barrier.
	gcKeeper := newSchemaStoreGCKeeper(s.pdCli, keyspaceMeta)
	gcSafePoint, err := s.acquireInitialGCSafePoint(initializationCtx, keyspaceMeta, gcKeeper)
	if err != nil {
		return err
	}

	keyspaceCtx, cancelKeyspace := context.WithCancel(s.ctx)
	storage := newPersistentStorage(keyspaceCtx, s.root, keyspaceMeta.ID, s.pdCli, kvStorage)
	if err := storage.initialize(initializationCtx, gcSafePoint); err != nil {
		cancelKeyspace()
		_ = closeSchemaStoreGCKeeper(keyspaceMeta.ID, gcKeeper)
		return err
	}
	store := &keyspaceSchemaStore{
		ctx:           keyspaceCtx,
		cancel:        cancelKeyspace,
		gcKeeper:      gcKeeper,
		pdClock:       s.pdClock,
		unsortedCache: newDDLCache(),
		dataStorage:   storage,
		notifyCh:      make(chan any, 4),
	}

	upperBound := store.dataStorage.getUpperBound()
	store.finishedDDLTs = upperBound.FinishedDDLTs
	store.schemaVersion = upperBound.SchemaVersion
	store.pendingResolvedTs.Store(upperBound.ResolvedTs)
	store.resolvedTs.Store(upperBound.ResolvedTs)
	log.Info("schema store initialized",
		zap.Any("keyspace", keyspaceMeta),
		zap.Uint64("resolvedTs", store.resolvedTs.Load()),
		zap.Uint64("finishedDDLTS", store.finishedDDLTs),
		zap.Int64("schemaVersion", store.schemaVersion))

	subClient := appcontext.GetService[logpuller.SubscriptionClient](appcontext.SubscriptionClient)
	fetcher := newDDLJobFetcher(
		keyspaceCtx,
		subClient,
		kvStorage,
		keyspaceMeta.ID,
		store.writeDDLEvent,
		store.advancePendingResolvedTs,
	)
	store.ddlJobFetcher = fetcher

	err = fetcher.run(upperBound.ResolvedTs)
	if err == nil {
		err = initializationCtx.Err()
	}
	if err != nil {
		if closeErr := store.close(); closeErr != nil {
			log.Warn("cleanup schema store failed after fetcher init error",
				zap.Any("keyspace", keyspaceMeta), zap.Error(closeErr))
		}
		_ = closeSchemaStoreGCKeeper(keyspaceMeta.ID, gcKeeper)
		return err
	}
	store.dataStorage.run()
	store.runWg.Add(1)
	go func(ctx context.Context, schemaStore *keyspaceSchemaStore) {
		defer schemaStore.runWg.Done()
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				schemaStore.tryUpdateResolvedTs()
			case <-schemaStore.notifyCh:
				schemaStore.tryUpdateResolvedTs()
			}
		}
	}(keyspaceCtx, store)

	// After initialization, keep advancing the GC barrier with the schema store's
	// durable resolvedTs so the retained DDL history always covers local reads.
	store.runWg.Add(1)
	go func() {
		tombstone := gcKeeper.run(keyspaceCtx, store.resolvedTs.Load)
		store.runWg.Done()
		if tombstone {
			s.removeTombstoneKeyspace(keyspaceMeta, store)
		}
	}()

	s.keyspaceSchemaStoreMap[keyspaceMeta.ID] = store

	return nil
}

func (s *schemaStore) pruneIdleKeyspaces(ctx context.Context) {
	// Retry even if metadata reads fail or there are no new candidates.
	defer s.deleteIdleKeepers(ctx)
	if len(s.idleCheckQueue) == 0 {
		s.keyspaceLocker.RLock()
		s.idleCheckQueue = slices.Collect(maps.Keys(s.keyspaceSchemaStoreMap))
		s.keyspaceLocker.RUnlock()
	}

	// One count-only transaction per tick is enough for paused and finished
	// feeds. A stale read can only delay cleanup or trigger a linearizable
	// recheck in retireIdleKeyspace.
	var candidates []*keyspaceSchemaStore
	var ops []clientv3.Op
	for len(s.idleCheckQueue) > 0 && len(ops) < schemaStoreIdleCheckBatchSize {
		if ctx.Err() != nil {
			return
		}
		id := s.idleCheckQueue[0]
		s.idleCheckQueue = s.idleCheckQueue[1:]
		s.keyspaceLocker.RLock()
		store := s.keyspaceSchemaStoreMap[id]
		s.keyspaceLocker.RUnlock()
		if store == nil || store.ctx.Err() != nil || store.inUse() {
			continue
		}
		meta := store.gcKeeper.keyspaceMeta
		prefix := etcd.GetEtcdKeyChangeFeedList(s.etcdCli.GetClusterID(), meta.Name) + "/"
		candidates = append(candidates, store)
		ops = append(ops, clientv3.OpGet(prefix, clientv3.WithPrefix(), clientv3.WithCountOnly(), clientv3.WithSerializable()))
	}
	if len(ops) == 0 {
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, schemaStoreChangefeedReadTimeout)
	resp, err := s.etcdCli.GetEtcdClient().Txn(readCtx, nil, ops, nil)
	cancel()
	if err != nil {
		log.Warn("check changefeeds for schema store cleanup failed", zap.Int("keyspaceCount", len(ops)), zap.Error(err))
		return
	}
	if resp == nil || !resp.Succeeded || len(resp.Responses) != len(ops) {
		return
	}

	// Spread the final, serialized metadata rechecks over the tick when
	// many keyspaces become empty together. Wait before reserving a store.
	rechecks := rate.NewLimiter(rate.Every(schemaStoreIdleCheckInterval/schemaStoreIdleCheckBatchSize), 1)
	for i, result := range resp.Responses {
		if r := result.GetResponseRange(); r == nil || r.Count != 0 {
			continue
		}
		if rechecks.Wait(ctx) != nil {
			return
		}
		s.retireIdleKeyspace(ctx, candidates[i])
	}
}

func (s *schemaStore) keyspaceHasNoChangefeeds(ctx context.Context, meta common.KeyspaceMeta) bool {
	readCtx, cancel := context.WithTimeout(ctx, schemaStoreChangefeedReadTimeout)
	defer cancel()
	prefix := etcd.GetEtcdKeyChangeFeedList(s.etcdCli.GetClusterID(), meta.Name) + "/"
	resp, err := s.etcdCli.GetEtcdClient().Get(readCtx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil {
		log.Warn("check changefeeds for schema store cleanup failed", zap.Any("keyspace", meta), zap.Error(err))
		return false
	}
	return resp.Count == 0
}

func (s *schemaStore) retireIdleKeyspace(ctx context.Context, store *keyspaceSchemaStore) {
	meta := store.gcKeeper.keyspaceMeta
	s.keyspaceLocker.Lock()
	if ctx.Err() != nil || s.ctx.Err() != nil || s.keyspaceSchemaStoreMap[meta.ID] != store || store.retirementDone != nil {
		s.keyspaceLocker.Unlock()
		return
	}
	if store.ctx.Err() != nil || store.inUse() {
		s.keyspaceLocker.Unlock()
		return
	}
	// Reserve this keyspace while rechecking metadata. Readers and table
	// registration for other keyspaces remain free to acquire their stores.
	done := make(chan struct{})
	store.retirementDone = done
	s.keyspaceLocker.Unlock()
	closed := false
	defer func() {
		s.keyspaceLocker.Lock()
		defer s.keyspaceLocker.Unlock()
		if closed && s.ctx.Err() == nil && s.keyspaceSchemaStoreMap[meta.ID] == store {
			// Keep only the canceled context and keeper. The closed store can
			// retain large schema maps and DDL history while PD is unavailable.
			pending := &keyspaceSchemaStore{ctx: store.ctx, gcKeeper: store.gcKeeper}
			s.keyspaceSchemaStoreMap[meta.ID] = pending
			s.pendingKeeperDeletes = append(s.pendingKeeperDeletes, pending)
		}
		store.retirementDone = nil
		close(done)
	}()

	if !s.keyspaceHasNoChangefeeds(ctx, meta) {
		return
	}

	s.keyspaceLocker.Lock()
	if ctx.Err() != nil || s.ctx.Err() != nil || s.keyspaceSchemaStoreMap[meta.ID] != store {
		s.keyspaceLocker.Unlock()
		return
	}
	store.cancel()
	s.keyspaceLocker.Unlock()

	if err := store.close(); err != nil {
		log.Warn("close idle schema store failed", zap.Any("keyspace", meta), zap.Error(err))
	}
	closed = true
}

func (s *schemaStore) deleteIdleKeepers(ctx context.Context) {
	if len(s.pendingKeeperDeletes) == 0 {
		return
	}
	// Share a single timeout across the batch. Failed attempts go to the
	// back and cannot be retried again in the same pass.
	deleteCtx, cancel := context.WithTimeout(ctx, schemaStoreGCDeleteTimeout)
	defer cancel()
	for range min(len(s.pendingKeeperDeletes), schemaStoreIdleCheckBatchSize) {
		if deleteCtx.Err() != nil {
			return
		}
		pending := s.pendingKeeperDeletes[0]
		s.pendingKeeperDeletes[0] = nil
		s.pendingKeeperDeletes = s.pendingKeeperDeletes[1:]
		id := pending.gcKeeper.keyspaceMeta.ID

		s.keyspaceLocker.Lock()
		// A new registration clears the stale keeper before installing its
		// own barrier under the same service ID. Never delete that new barrier.
		if s.ctx.Err() != nil || s.keyspaceSchemaStoreMap[id] != pending {
			s.keyspaceLocker.Unlock()
			continue
		}
		pending.retirementDone = make(chan struct{})
		s.keyspaceLocker.Unlock()

		err := pending.gcKeeper.close(deleteCtx)
		s.keyspaceLocker.Lock()
		if err == nil {
			delete(s.keyspaceSchemaStoreMap, id)
		} else {
			s.pendingKeeperDeletes = append(s.pendingKeeperDeletes, pending)
		}
		close(pending.retirementDone)
		pending.retirementDone = nil
		s.keyspaceLocker.Unlock()
	}
}

func (s *schemaStore) newInitializationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	initializationCtx, cancel := context.WithCancel(ctx)
	// Stop initialization when the schema store closes. If initialization
	// finishes first, the returned cleanup unregisters this callback.
	stopCancelOnSchemaStoreClose := context.AfterFunc(s.ctx, cancel)
	return initializationCtx, func() {
		stopCancelOnSchemaStoreClose()
		cancel()
	}
}

func (s *schemaStore) removeTombstoneKeyspace(
	keyspaceMeta common.KeyspaceMeta,
	expectedStore *keyspaceSchemaStore,
) {
	s.keyspaceLocker.Lock()
	store, ok := s.keyspaceSchemaStoreMap[keyspaceMeta.ID]
	if !ok || store != expectedStore {
		s.keyspaceLocker.Unlock()
		return
	}
	delete(s.keyspaceSchemaStoreMap, keyspaceMeta.ID)
	if s.tombstoneKeyspaces == nil {
		s.tombstoneKeyspaces = make(map[uint32]struct{})
	}
	s.tombstoneKeyspaces[keyspaceMeta.ID] = struct{}{}
	s.keyspaceLocker.Unlock()

	err := expectedStore.close()
	fields := []zap.Field{
		zap.Any("keyspace", keyspaceMeta),
	}
	if expectedStore.gcKeeper != nil {
		fields = append(fields, zap.String("serviceID", expectedStore.gcKeeper.serviceID()))
	}
	if err != nil {
		fields = append(fields, zap.Error(err))
		log.Warn("remove tombstone keyspace schema store failed", fields...)
		return
	}
	log.Info("removed tombstone keyspace schema store", fields...)
}

func (s *schemaStore) acquireInitialGCSafePoint(
	ctx context.Context,
	keyspaceMeta common.KeyspaceMeta,
	gcKeeper *schemaStoreGCKeeper,
) (uint64, error) {
	for {
		// A previous CDC process with the same advertise address can leave its
		// schema-store GC service behind after a crash or kill. Remove it before
		// reading the lower bound, otherwise initialization can keep advancing its
		// own stale service by one ts and fail the start-ts safety check forever.
		if err := gcKeeper.close(ctx); err != nil {
			log.Warn("cleanup stale schema store gc keeper failed, will retry in 1s",
				zap.Any("keyspace", keyspaceMeta), zap.Error(err))
			select {
			case <-ctx.Done():
				return 0, errors.Trace(err)
			case <-time.After(time.Second):
			}
			continue
		}

		// Read the current lower bound first, then install a dedicated GC barrier
		// for this schema store instance before any snapshot or incremental pull starts.
		gcSafePoint, err := gc.UnifyGetServiceGCSafepoint(ctx, s.pdCli, keyspaceMeta.ID, defaultSchemaStoreGcServiceID)
		if err == nil {
			log.Info("get gc safepoint success",
				zap.Uint32("keyspaceID", keyspaceMeta.ID),
				zap.Uint64("gcSafePoint", gcSafePoint),
				zap.String("serviceID", gcKeeper.serviceID()))
			err = gcKeeper.initialize(ctx, gcSafePoint)
			if err == nil {
				return gcSafePoint, nil
			}
		}

		log.Warn("prepare schema store gc safepoint failed, will retry in 1s",
			zap.Any("keyspace", keyspaceMeta), zap.Error(err))
		select {
		case <-ctx.Done():
			return 0, errors.Trace(err)
		case <-time.After(time.Second):
		}
	}
}
