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
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta/model"
)

// A terminal ingestion error fences the affected metadata until the store
// is rebuilt from a fresh upstream snapshot. Registration errors are private.
type schemaStoreError struct {
	Ts         uint64
	SchemaID   int64
	SchemaName string
	Err        error
}

func (s *keyspaceSchemaStore) recordSchemaError(ts uint64, schemaID int64, err error) schemaStoreError {
	// A failed refresh may have changed the table name. Only a known
	// database can safely narrow the failure to part of the keyspace.
	failure := schemaStoreError{Ts: ts, Err: errors.WrapChangefeedUnretryableErr(err)}
	if p := s.dataStorage; schemaID > 0 && p != nil {
		p.mu.RLock()
		if db := p.databaseMap[schemaID]; db != nil && db.Name != "" {
			failure.SchemaID, failure.SchemaName = schemaID, db.Name
		}
		p.mu.RUnlock()
	}
	s.schemaErrorMu.Lock()
	defer s.schemaErrorMu.Unlock()
	for _, previous := range s.schemaErrors {
		if previous.Ts == ts && previous.SchemaID == failure.SchemaID {
			return previous
		}
	}
	s.schemaErrors = append(s.schemaErrors, failure)
	return failure
}

func (s *keyspaceSchemaStore) schemaErrorForFilter(f filter.Filter) *schemaStoreError {
	s.schemaErrorMu.RLock()
	defer s.schemaErrorMu.RUnlock()
	for _, failure := range s.schemaErrors {
		if failure.SchemaID != 0 && f != nil && f.ShouldIgnoreSchema(failure.SchemaName) {
			continue
		}
		return &failure
	}
	return nil
}

func (s *keyspaceSchemaStore) schemaErrorForTable(tableID int64, ts uint64) *schemaStoreError {
	s.schemaErrorMu.RLock()
	defer s.schemaErrorMu.RUnlock()
	if len(s.schemaErrors) == 0 {
		return nil
	}
	var schemaID int64
	if p := s.dataStorage; p != nil {
		p.mu.RLock()
		if info := p.tableMap[p.logicalTableID(tableID)]; info != nil {
			schemaID = info.SchemaID
		}
		p.mu.RUnlock()
	}
	for _, failure := range s.schemaErrors {
		if failure.Ts <= ts && (failure.SchemaID == 0 || failure.SchemaID == schemaID) {
			return &failure
		}
	}
	return nil
}

// logicalTableID requires p.mu and resolves partitions to their owner.
func (p *persistentStorage) logicalTableID(tableID int64) int64 {
	if tableID > 0 && p.tableMap[tableID] == nil {
		for logicalID, partitions := range p.partitionMap {
			if _, ok := partitions[tableID]; ok {
				return logicalID
			}
		}
	}
	return tableID
}

// Do not apply subsequent jobs against stale metadata. Jobs wholly inside a
// failed scope are already fenced. A cross-scope operation cannot be split.
func (s *keyspaceSchemaStore) failedDependency(job *model.Job) (skip bool, err error) {
	s.schemaErrorMu.RLock()
	defer s.schemaErrorMu.RUnlock()
	for _, failure := range s.schemaErrors {
		sameDB := job.SchemaID == failure.SchemaID
		touches := sameDB
		if job.Type == model.ActionRefreshMeta && job.SchemaID <= 0 {
			return false, failure.Err
		}
		for _, ref := range job.InvolvingSchemaInfo {
			if ref.Database == model.InvolvingAll || strings.EqualFold(ref.Database, failure.SchemaName) {
				touches = true
			}
		}
		switch job.Type {
		case model.ActionRenameTable, model.ActionRenameTables, model.ActionExchangeTablePartition:
			if touches || len(job.InvolvingSchemaInfo) == 0 {
				return false, failure.Err
			}
		}
		if !touches {
			continue
		}
		if sameDB {
			return true, nil
		}
		return false, failure.Err
	}
	return false, nil
}

func (s *keyspaceSchemaStore) failedCatalogDependency(event *PersistedDDLEvent) error {
	s.schemaErrorMu.RLock()
	defer s.schemaErrorMu.RUnlock()
	for _, failure := range s.schemaErrors {
		for _, old := range event.CatalogBefore {
			if old.SchemaID == failure.SchemaID {
				return failure.Err
			}
		}
		for _, db := range event.Catalog {
			if db.SchemaID == failure.SchemaID {
				return failure.Err
			}
		}
	}
	return nil
}
