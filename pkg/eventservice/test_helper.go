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

package eventservice

import (
	"context"
	"math"
	"sort"

	"github.com/pingcap/ticdc/logservice/schemastore"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/ordering"
	"github.com/pingcap/tidb/pkg/kv"
)

type mockVersionTableInfo struct {
	tableInfos    []*common.TableInfo
	deleteVersion uint64
}

type mockSchemaStore struct {
	DDLEvents map[common.TableID][]commonEvent.DDLEvent
	TableInfo map[common.TableID]*mockVersionTableInfo
	Tables    []commonEvent.Table

	resolvedTs     uint64
	maxDDLCommitTs uint64
	// Keep table-trigger scans idle unless a test explicitly advances their history.
	tableTriggerResolvedTs uint64

<<<<<<< HEAD
	registerTableError error
	getTableInfoError  error
=======
	registerTableHook   func()
	unregisterTableHook func()
	getTableInfoError   error
	ddlStateError       error
	registerTableError  error
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))

	onGetTableDDLEventState func()
	onFetchTableTrigger     func()
	tableTriggerFetchError  error
}

func NewMockSchemaStore() *mockSchemaStore {
	return &mockSchemaStore{
		DDLEvents:      make(map[common.TableID][]commonEvent.DDLEvent),
		TableInfo:      make(map[common.TableID]*mockVersionTableInfo),
		resolvedTs:     math.MaxUint64,
		maxDDLCommitTs: math.MaxUint64,
	}
}

func (m *mockSchemaStore) Name() string {
	return "mockSchemaStore"
}

func (m *mockSchemaStore) Run(ctx context.Context) error {
	return nil
}

func (m *mockSchemaStore) Close(ctx context.Context) error {
	return nil
}

func (m *mockSchemaStore) DeleteTable(id common.TableID, ts common.Ts) {
	if info, ok := m.TableInfo[id]; ok {
		info.deleteVersion = uint64(ts)
	} else {
		m.TableInfo[id] = &mockVersionTableInfo{
			tableInfos:    make([]*common.TableInfo, 0),
			deleteVersion: uint64(ts),
		}
	}
}

func (m *mockSchemaStore) AppendDDLEvent(id common.TableID, ddls ...commonEvent.DDLEvent) {
	for _, ddl := range ddls {
		m.DDLEvents[id] = append(m.DDLEvents[id], ddl)
		if _, ok := m.TableInfo[id]; !ok {
			m.TableInfo[id] = &mockVersionTableInfo{
				tableInfos:    make([]*common.TableInfo, 0),
				deleteVersion: math.MaxUint64,
			}
		}
		m.TableInfo[id].tableInfos = append(m.TableInfo[id].tableInfos, ddl.TableInfo)
	}
}

func (m *mockSchemaStore) SetTables(tables []commonEvent.Table) {
	m.Tables = tables
}

func (m *mockSchemaStore) SetResolvedTs(ts uint64) {
	m.resolvedTs = ts
	m.tableTriggerResolvedTs = ts
}

func (m *mockSchemaStore) GetTableInfo(_ context.Context, _ common.KeyspaceMeta, tableID common.TableID, ts common.Ts) (*common.TableInfo, error) {
	if m.getTableInfoError != nil {
		return nil, m.getTableInfoError
	}
	if info, ok := m.TableInfo[tableID]; ok {
		if info.deleteVersion <= uint64(ts) {
			return nil, &schemastore.TableDeletedError{}
		}
		infos := m.TableInfo[tableID].tableInfos
		idx := sort.Search(len(infos), func(i int) bool {
			return infos[i].GetUpdateTS() > uint64(ts)
		})
		if idx == 0 {
			return nil, nil
		}
		return infos[idx-1], nil
	}
	return nil, nil
}

func (m *mockSchemaStore) GetTableInfoAtTs(_ context.Context, _ common.KeyspaceMeta, tableID int64, ts uint64) (*common.TableInfo, error) {
	if m.getTableInfoError != nil {
		return nil, m.getTableInfoError
	}
	if info, ok := m.TableInfo[tableID]; ok && info.deleteVersion <= ts {
		return nil, &schemastore.TableDeletedError{}
	}
	ddls := m.DDLEvents[tableID]
	end := sort.Search(len(ddls), func(i int) bool {
		return ddls[i].FinishedTs > ts
	})
	for i := end - 1; i >= 0; i-- {
		if info := ddls[i].TableInfo; info != nil {
			return info, nil
		}
	}
	return nil, errors.ErrSchemaStorageTableMiss.GenWithStackByArgs(tableID)
}

func (m *mockSchemaStore) GetAllPhysicalTables(_ context.Context, _ common.KeyspaceMeta, _ uint64, _ filter.Filter, _ *ordering.TxnOrderMatcher) ([]commonEvent.Table, error) {
	return m.Tables, nil
}

<<<<<<< HEAD
func (m *mockSchemaStore) GetTableDDLEventState(keyspaceMeta common.KeyspaceMeta, tableID int64) (schemastore.DDLEventState, error) {
=======
func (m *mockSchemaStore) GetTableDDLEventState(_ common.KeyspaceMeta, _ int64, _ uint64) (schemastore.DDLEventState, error) {
>>>>>>> 8297c29ef (schemastore,maintainer: support PiTR schema recovery (#7036))
	if m.onGetTableDDLEventState != nil {
		m.onGetTableDDLEventState()
	}
	return schemastore.DDLEventState{
		ResolvedTs:       m.resolvedTs,
		MaxEventCommitTs: m.maxDDLCommitTs,
	}, m.ddlStateError
}

func (m *mockSchemaStore) RegisterTable(
	_ context.Context,
	keyspaceMeta common.KeyspaceMeta,
	tableID int64,
	startTS common.Ts,
) error {
	return m.registerTableError
}

func (m *mockSchemaStore) UnregisterTable(_ common.KeyspaceMeta, _ int64) error {
	return nil
}

// GetNextDDLEvents returns the next ddl event which finishedTs is within the range (start, end]
func (m *mockSchemaStore) FetchTableDDLEvents(_ common.KeyspaceMeta, _ common.DispatcherID, tableID int64, _ filter.Filter, _ *ordering.TxnOrderMatcher, start, end uint64) ([]commonEvent.DDLEvent, error) {
	events := m.DDLEvents[tableID]
	if len(events) == 0 {
		return nil, nil
	}
	l := sort.Search(len(events), func(i int) bool {
		return events[i].FinishedTs > start
	})
	if l == len(events) {
		return nil, nil
	}
	r := sort.Search(len(events), func(i int) bool {
		return events[i].FinishedTs > end
	})
	return events[l:r], nil
}

func (m *mockSchemaStore) FetchTableTriggerDDLEvents(
	keyspaceMeta common.KeyspaceMeta, dispatcherID common.DispatcherID, tableFilter filter.Filter,
	txnOrderMatcher *ordering.TxnOrderMatcher, start, end uint64, limit int,
) ([]commonEvent.DDLEvent, uint64, error) {
	if m.onFetchTableTrigger != nil {
		m.onFetchTableTrigger()
	}
	if m.tableTriggerFetchError != nil {
		return nil, 0, m.tableTriggerFetchError
	}
	resolvedTs := m.tableTriggerResolvedTs
	if end != 0 {
		resolvedTs = min(resolvedTs, end)
	}
	if resolvedTs <= start {
		return nil, resolvedTs, nil
	}
	events, err := m.FetchTableDDLEvents(keyspaceMeta, dispatcherID, common.DDLSpanTableID, tableFilter, txnOrderMatcher, start, resolvedTs)
	if err != nil {
		return nil, 0, err
	}
	if len(events) >= limit {
		return events[:limit], events[limit-1].FinishedTs, nil
	}
	return events, resolvedTs, nil
}

func (m *mockSchemaStore) RegisterKeyspace(ctx context.Context, keyspaceMeta common.KeyspaceMeta) error {
	return nil
}

func (m *mockSchemaStore) GetKVStorage(keyspaceID uint32) (kv.Storage, error) {
	return nil, nil
}
