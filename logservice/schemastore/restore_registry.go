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
	"bytes"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	tfilter "github.com/pingcap/tidb/pkg/util/table-filter"
	"go.uber.org/zap"
)

// RestoreProgressProvider is kept separate from SchemaStore: consumers that do
// not publish a committed changefeed checkpoint need no restore control API.
type RestoreProgressProvider interface {
	RestoreCheckpoint(keyspace common.KeyspaceMeta, rules []string, caseSensitive bool) (limit, restoreStart uint64, err error)
}

type restoreRegistryEvent struct {
	ID       int64
	Rules    []string
	Status   string
	Deleted  bool
	CommitTs uint64
}

type restoreTask struct {
	restoreRegistryEvent
	StartTs   uint64
	EndTs     uint64
	Refreshed bool
	Err       error
}

type restoreScopeError struct {
	Rules []string
	Ts    uint64
	Err   error
}

// initRestoreRegistry scans the same snapshot used for schema initialization.
// A resumed changefeed must not wait for another INSERT from an active restore.
func (p *ddlJobFetcher) initRestoreRegistry(startTs uint64) (*heartbeatpb.TableSpan, error) {
	if p.kvStorage == nil {
		return nil, nil
	} // unit-test fetchers without KV
	// Registry is a built-in system table. Its ID/layout must be discovered
	// from a current snapshot, even when schemaStore starts replay at ts=0.
	current, err := p.kvStorage.CurrentVersion(kv.GlobalTxnScope)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMetaListDatabases, err)
	}
	reader := getSnapshotMeta(p.kvStorage, current.Ver)
	dbs, err := reader.ListDatabases()
	if err != nil {
		return nil, errors.WrapError(errors.ErrMetaListDatabases, err)
	}
	for _, db := range dbs {
		if db.Name.L != "mysql" {
			continue
		}
		tables, err := reader.ListTables(p.ctx, db.ID)
		if err != nil {
			return nil, errors.WrapError(errors.ErrMetaListDatabases, err)
		}
		for _, info := range tables {
			if info.Name.L != "tidb_restore_registry" {
				continue
			}
			p.restoreRegistry = info
			log.Info("restore registry subscription initialized",
				zap.Int64("tableID", info.ID), zap.Uint64("snapshotTs", current.Ver), zap.Uint64("startTs", startTs))
			start, end := tablecodec.GenTableRecordPrefix(info.ID), kv.Key(tablecodec.GenTableRecordPrefix(info.ID)).PrefixNext()
			snap := p.kvStorage.GetSnapshot(kv.NewVersion(startTs))
			iter, err := snap.Iter(start, end)
			if err != nil {
				return nil, errors.WrapError(errors.ErrSnapshotSchemaNotFound, err, db.ID)
			}
			for iter.Valid() {
				entry := common.RawKVEntry{
					Key: append([]byte(nil), iter.Key()...), Value: append([]byte(nil), iter.Value()...),
					OpType: common.OpTypePut, CRTs: startTs,
				}
				p.restoreRegistryEntry(&entry)
				if err := iter.Next(); err != nil {
					iter.Close()
					return nil, errors.WrapError(errors.ErrSnapshotSchemaNotFound, err, db.ID)
				}
			}
			iter.Close()
			span := common.TableIDToComparableSpan(p.keyspaceID, info.ID)
			return &span, nil
		}
	}
	// Older TiDB without registration is not silently treated as a supported
	// early checkpoint protocol. Metadata refresh discovery still operates.
	return nil, nil
}

func (p *ddlJobFetcher) restoreRegistryEntry(entry *common.RawKVEntry) bool {
	key := commonEvent.RemoveKeyspacePrefix(entry.Key)
	if p.restoreRegistry == nil || !bytes.HasPrefix(key, tablecodec.GenTableRecordPrefix(p.restoreRegistry.ID)) {
		return false
	}
	event := &restoreRegistryEvent{CommitTs: entry.CRTs, Deleted: entry.OpType == common.OpTypeDelete}
	handle, err := tablecodec.DecodeRowKey(key)
	if err == nil {
		event.ID = handle.IntValue()
	}
	if err == nil && !event.Deleted {
		cols := make(map[int64]*types.FieldType)
		for _, col := range p.restoreRegistry.Columns {
			cols[col.ID] = &col.FieldType
		}
		var row map[int64]types.Datum
		row, err = tablecodec.DecodeRowToDatumMap(entry.Value, cols, time.UTC)
		if err == nil {
			cmd := ""
			for _, col := range p.restoreRegistry.Columns {
				datum := row[col.ID]
				switch col.Name.L {
				case "filter_strings":
					event.Rules = strings.Split(datum.GetString(), "\x1f")
				case "status":
					event.Status = datum.GetString()
				case "cmd":
					cmd = datum.GetString()
				}
			}
			if cmd != "Point Restore" {
				return true
			}
		}
	}
	p.cacheDDLEvent(DDLJobWithCommitTs{
		Job:      &model.Job{ID: event.ID, BinlogInfo: &model.HistoryInfo{FinishedTS: entry.CRTs}},
		CommitTs: entry.CRTs, Registry: event, Err: errors.WrapError(errors.ErrDecodeRowToDatum, err),
	})
	return true
}

func (s *keyspaceSchemaStore) applyRestoreRegistry(event *restoreRegistryEvent) {
	s.restoreMu.Lock()
	defer s.restoreMu.Unlock()
	if s.restoreTasks == nil {
		s.restoreTasks = make(map[int64]*restoreTask)
	}
	task := s.restoreTasks[event.ID]
	if task != nil && event.CommitTs <= task.CommitTs {
		return
	}
	if event.Deleted {
		if task == nil {
			return
		}
		task.EndTs = event.CommitTs
		task.CommitTs = event.CommitTs
		log.Info("restore task registration removed",
			zap.Int64("restoreID", event.ID), zap.Uint64("commitTs", event.CommitTs),
			zap.Bool("schemaRefreshed", task.Refreshed), zap.String("status", task.Status))
		// With BR's default checkpoint, failure retains a paused task. The
		// successful path enters resetting only after the data-restore phase
		// is complete. A delete alone (including abort) is not completion.
		if !task.Refreshed || task.Status != "resetting" {
			task.Err = errors.ErrChangefeedUnretryable.GenWithStack(
				"restore registration %d removed without a completed schema refresh", event.ID)
		}
		return
	}
	if task == nil {
		task = &restoreTask{StartTs: event.CommitTs}
		log.Info("restore checkpoint protection started",
			zap.Int64("restoreID", event.ID), zap.Uint64("startTs", event.CommitTs), zap.Strings("rules", event.Rules))
		s.restoreTasks[event.ID] = task
	}
	task.restoreRegistryEvent = *event
}

// restoreScopesMayOverlap proves disjointness for finite database/table rules.
// Complex patterns are conservatively protected, including newly created names
// that do not occur in today's schema snapshot.
func restoreScopesMayOverlap(a, b []string, caseSensitive bool) bool {
	if len(a) == 0 || len(b) == 0 {
		return true
	}
	fa, ea := tfilter.Parse(a)
	fb, eb := tfilter.Parse(b)
	if ea != nil || eb != nil {
		return true
	}
	if !caseSensitive {
		fa, fb = tfilter.CaseInsensitive(fa), tfilter.CaseInsensitive(fb)
	}
	disjoint := func(rules []string, other tfilter.Filter) bool {
		for _, rule := range rules {
			rule = strings.TrimSpace(rule)
			if strings.HasPrefix(rule, "!") || strings.HasPrefix(rule, "#") || rule == "" {
				continue
			}
			parts := strings.Split(rule, ".")
			if len(parts) != 2 || strings.ContainsAny(parts[0], "*?[]~`\\/@\"") {
				return false
			}
			if strings.ContainsAny(parts[1], "*?[]~`\\/@\"") {
				if other.MatchSchema(parts[0]) {
					return false
				}
			} else if other.MatchTable(parts[0], parts[1]) {
				return false
			}
		}
		return true
	}
	return !disjoint(a, fb) && !disjoint(b, fa)
}

func (s *keyspaceSchemaStore) markRestoreRefreshed(raw *PersistedDDLEvent) {
	s.restoreMu.Lock()
	defer s.restoreMu.Unlock()
	var scopes []string
	for _, db := range raw.Catalog {
		scopes = append(scopes, db.SchemaName+".*")
	}
	for _, db := range raw.CatalogBefore {
		scopes = append(scopes, db.SchemaName+".*")
	}
	registered := false
	for _, task := range s.restoreTasks {
		if task.EndTs == 0 && restoreScopesMayOverlap(task.Rules, scopes, false) {
			task.Refreshed = true
			registered = true
		}
	}
	if !registered {
		s.restoreScopeErrors = append(s.restoreScopeErrors, restoreScopeError{
			Rules: scopes, Ts: raw.FinishedTs,
			Err: errors.ErrChangefeedUnretryable.GenWithStack(
				"restore schema refresh at %d has no preceding mysql.tidb_restore_registry registration; "+
					"automatic checkpoint protection is unavailable", raw.FinishedTs),
		})
	}
}

// Registration failures otherwise only reach the event-service log. Preserve
// a terminal restore error for the affected changefeeds' checkpoint polling.
func (s *keyspaceSchemaStore) failRestoreForTable(tableID int64, err error) {
	p := s.dataStorage
	p.mu.RLock()
	info := p.tableMap[tableID]
	if info == nil {
		for logicalID, partitions := range p.partitionMap {
			if _, ok := partitions[tableID]; ok {
				info = p.tableMap[logicalID]
				break
			}
		}
	}
	var schemaName, tableName string
	if info != nil {
		if db := p.databaseMap[info.SchemaID]; db != nil {
			schemaName, tableName = db.Name, info.Name
		}
	}
	p.mu.RUnlock()
	s.restoreMu.Lock()
	defer s.restoreMu.Unlock()
	for _, task := range s.restoreTasks {
		if schemaName != "" && len(task.Rules) > 0 {
			f, parseErr := tfilter.Parse(task.Rules)
			if parseErr == nil && !tfilter.CaseInsensitive(f).MatchTable(schemaName, tableName) {
				continue
			}
		}
		task.Err = err
	}
}

func (s *schemaStore) RestoreCheckpoint(keyspace common.KeyspaceMeta, rules []string, caseSensitive bool) (uint64, uint64, error) {
	s.keyspaceLocker.RLock()
	store := s.keyspaceSchemaStoreMap[keyspace.ID]
	s.keyspaceLocker.RUnlock()
	if store == nil {
		return 0, 0, nil
	}
	// Read resolved first. A newly applied Begin can only be published before
	// resolved reaches its commit; an older resolved value is always safe.
	limit := store.resolvedTs.Load()
	var start uint64
	store.restoreMu.RLock()
	defer store.restoreMu.RUnlock()
	if store.restoreControlErr != nil {
		return limit, 0, store.restoreControlErr
	}
	for _, failure := range store.restoreScopeErrors {
		if restoreScopesMayOverlap(failure.Rules, rules, caseSensitive) {
			return min(limit, failure.Ts), failure.Ts, failure.Err
		}
	}
	for _, task := range store.restoreTasks {
		if !restoreScopesMayOverlap(task.Rules, rules, caseSensitive) {
			continue
		}
		// Once ordered metadata and the BR completion transition are applied,
		// the table-trigger watermark/add-table blocker and scheduler own R.
		// Reapplying S to a resumed maintainer would incorrectly rewind it.
		if task.EndTs != 0 && task.Err == nil {
			continue
		}
		if task.Err != nil {
			return limit, task.StartTs, task.Err
		}
		limit = min(limit, task.StartTs)
		if start == 0 || task.StartTs < start {
			start = task.StartTs
		}
	}
	return limit, start, nil
}

// isRestoreSnapshotDDL recognizes BR's existing CREATE marker only while its
// Point Restore registration covers every object in the job. It does not
// suppress business DDL or index/foreign-key repair statements.
func (s *keyspaceSchemaStore) isRestoreSnapshotDDL(job *model.Job) bool {
	switch job.Type {
	case model.ActionCreateSchema, model.ActionCreateTable, model.ActionCreateTables:
	default:
		return false
	}
	query := strings.ToLower(strings.TrimSpace(job.Query))
	const marker = "/*from(br)*/"
	if !strings.HasPrefix(query, marker) || job.BinlogInfo == nil {
		return false
	}
	schema := job.SchemaName
	if schema == "" && job.BinlogInfo.DBInfo != nil {
		schema = job.BinlogInfo.DBInfo.Name.O
	}
	var tables []string
	if job.Type == model.ActionCreateTables {
		for _, info := range job.BinlogInfo.MultipleTableInfos {
			tables = append(tables, info.Name.O)
		}
	} else if job.Type == model.ActionCreateTable && job.BinlogInfo.TableInfo != nil {
		tables = append(tables, job.BinlogInfo.TableInfo.Name.O)
	}
	if schema == "" || (job.Type != model.ActionCreateSchema && len(tables) == 0) {
		return false
	}
	if strings.Count(query, marker) < max(1, len(tables)) {
		return false
	}
	s.restoreMu.RLock()
	defer s.restoreMu.RUnlock()
	for _, task := range s.restoreTasks {
		if task.EndTs != 0 {
			continue
		}
		f, err := tfilter.Parse(task.Rules)
		if err != nil {
			continue
		}
		f = tfilter.CaseInsensitive(f)
		if len(tables) == 0 {
			if f.MatchSchema(schema) {
				return true
			}
			continue
		}
		covered := true
		for _, table := range tables {
			covered = covered && f.MatchTable(schema, table)
		}
		if covered {
			return true
		}
	}
	return false
}
