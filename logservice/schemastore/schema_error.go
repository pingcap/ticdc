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
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
)

// schemaStoreError is delivered through the table trigger's ordinary DDL error
// path. It does not freeze checkpoint or require an external restore task.
type schemaStoreError struct {
	Ts                    uint64
	SchemaID, TableID     int64
	SchemaName, TableName string
	Err                   error
}

func (s *keyspaceSchemaStore) recordSchemaError(ts uint64, schemaID, tableID int64, err error) {
	failure := schemaStoreError{Ts: ts, SchemaID: schemaID, TableID: tableID, Err: errors.WrapChangefeedUnretryableErr(err)}
	if p := s.dataStorage; p != nil {
		p.mu.RLock()
		if table := p.logicalTableInfo(tableID); table != nil {
			failure.SchemaID = table.SchemaID
			failure.TableName = table.Name
		}
		if db := p.databaseMap[failure.SchemaID]; db != nil {
			failure.SchemaName = db.Name
		}
		p.mu.RUnlock()
	}
	s.schemaErrorMu.Lock()
	defer s.schemaErrorMu.Unlock()
	for _, previous := range s.schemaErrors {
		if previous.Ts == ts && previous.SchemaID == failure.SchemaID && previous.TableID == tableID {
			return
		}
	}
	s.schemaErrors = append(s.schemaErrors, failure)
}

func (s *keyspaceSchemaStore) schemaErrorForFilter(f filter.Filter) *schemaStoreError {
	s.schemaErrorMu.RLock()
	defer s.schemaErrorMu.RUnlock()
	for _, failure := range s.schemaErrors {
		if f != nil && failure.SchemaName != "" {
			if failure.TableName != "" && f.ShouldIgnoreTable(failure.SchemaName, failure.TableName) {
				continue
			}
			if failure.TableName == "" && f.ShouldIgnoreSchema(failure.SchemaName) {
				continue
			}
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
		if info := p.logicalTableInfo(tableID); info != nil {
			schemaID = info.SchemaID
		}
		p.mu.RUnlock()
	}
	for _, failure := range s.schemaErrors {
		if failure.Ts > ts {
			continue
		}
		if failure.TableID == tableID || (failure.TableID == 0 && (failure.SchemaID <= 0 || failure.SchemaID == schemaID)) {
			return &failure
		}
	}
	return nil
}

// logicalTableInfo requires p.mu and resolves partition metadata to its owner.
func (p *persistentStorage) logicalTableInfo(tableID int64) *BasicTableInfo {
	if info := p.tableMap[tableID]; info != nil {
		return info
	}
	for logicalID, partitions := range p.partitionMap {
		if _, ok := partitions[tableID]; ok {
			return p.tableMap[logicalID]
		}
	}
	return nil
}
