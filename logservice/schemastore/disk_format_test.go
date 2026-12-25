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
// See the License for the specific language governing permissions and
// limitations under the License.

package schemastore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

type countingEncryptionManagerForTest struct {
	encryptCalls int
	decryptCalls int
}

type blockingEncryptionManagerForTest struct {
	blockOnCall int
	calls       int
	started     chan struct{}
}

func (m *blockingEncryptionManagerForTest) EncryptData(
	ctx context.Context, keyspaceID uint32, data []byte,
) ([]byte, error) {
	m.calls++
	if m.calls != m.blockOnCall {
		return data, nil
	}
	close(m.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func (m *blockingEncryptionManagerForTest) DecryptData(
	ctx context.Context, keyspaceID uint32, data []byte,
) ([]byte, error) {
	return data, nil
}

func (m *countingEncryptionManagerForTest) EncryptData(
	ctx context.Context, keyspaceID uint32, data []byte,
) ([]byte, error) {
	m.encryptCalls++
	return data, nil
}

func (m *countingEncryptionManagerForTest) DecryptData(
	ctx context.Context, keyspaceID uint32, data []byte,
) ([]byte, error) {
	m.decryptCalls++
	return data, nil
}

func TestPersistSchemaSnapshotReturnsWhenListDatabasesSnapshotLost(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer db.Close()

	snapshotLostErr := snapshotLostByGCError{}
	_, _, _, err = persistSchemaSnapshot(context.Background(), db, &snapshotLostStorage{err: snapshotLostErr}, 100, true)
	require.ErrorIs(t, err, snapshotLostErr)
}

func TestPersistSchemaSnapshotStopsRetryingWhenCanceled(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	attempted := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, _, err := persistSchemaSnapshot(ctx, db, &snapshotLostStorage{
			err:       errors.New("retryable snapshot error"),
			attempted: attempted,
		}, 100, true)
		done <- err
	}()

	select {
	case <-attempted:
	case <-time.After(time.Second):
		require.FailNow(t, "schema snapshot initialization did not start")
	}
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		require.FailNow(t, "schema snapshot initialization did not stop")
	}
}

func TestPersistSchemaSnapshotStopsEncryptionWhenCanceled(t *testing.T) {
	tikvStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { require.NoError(t, tikvStore.Close()) }()

	dbInfo := &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}
	tableInfo := newEligibleTableInfoForTest(200, "t1")
	txn, err := tikvStore.Begin()
	require.NoError(t, err)
	metaMutator := meta.NewMutator(txn)
	require.NoError(t, metaMutator.CreateDatabase(dbInfo))
	require.NoError(t, metaMutator.CreateTableOrView(dbInfo.ID, tableInfo))
	require.NoError(t, txn.Commit(context.Background()))

	version, err := tikvStore.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	for _, tc := range []struct {
		name        string
		blockOnCall int
	}{
		{name: "schema encryption", blockOnCall: 1},
		{name: "table encryption", blockOnCall: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := pebble.Open(t.TempDir(), &pebble.Options{})
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close()) }()

			ctx, cancel := context.WithCancel(context.Background())
			manager := &blockingEncryptionManagerForTest{
				blockOnCall: tc.blockOnCall,
				started:     make(chan struct{}),
			}
			done := make(chan error, 1)
			go func() {
				_, _, _, err := persistSchemaSnapshotWithEncryption(
					ctx, db, tikvStore, version.Ver, true, manager, 42,
				)
				done <- err
			}()

			select {
			case <-manager.started:
			case <-time.After(time.Second):
				cancel()
				require.FailNow(t, "schema snapshot encryption did not start")
			}
			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				require.FailNow(t, "schema snapshot encryption did not stop")
			}
		})
	}
}

func TestSchemaStoreDoesNotDecryptLegacyValuesWhenManagerIsConfigured(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	const snapshotTs = uint64(100)
	dbInfo := &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}
	tableInfo := newEligibleTableInfoForTest(200, "t1")
	tableInfoValue, err := json.Marshal(tableInfo)
	require.NoError(t, err)
	schemaValue, err := json.Marshal(dbInfo)
	require.NoError(t, err)
	schemaKey, err := schemaInfoKey(snapshotTs, dbInfo.ID)
	require.NoError(t, err)
	tableEntryValue, err := (&PersistedTableInfoEntry{
		SchemaID:       dbInfo.ID,
		SchemaName:     dbInfo.Name.O,
		TableInfoValue: tableInfoValue,
	}).MarshalMsg(nil)
	require.NoError(t, err)
	tableKey, err := tableInfoKey(snapshotTs, tableInfo.ID)
	require.NoError(t, err)

	batch := db.NewBatch()
	require.NoError(t, batch.Set(schemaKey, schemaValue, pebble.NoSync))
	require.NoError(t, batch.Set(tableKey, tableEntryValue, pebble.NoSync))
	require.NoError(t, batch.Commit(pebble.NoSync))

	manager := &countingEncryptionManagerForTest{}
	snapshot := db.NewSnapshot()
	defer snapshot.Close()

	databaseMap, err := loadDatabasesInKVSnapWithEncryption(snapshot, snapshotTs, manager, 42)
	require.NoError(t, err)
	_, _, err = loadTablesInKVSnapWithEncryption(snapshot, snapshotTs, databaseMap, manager, 42)
	require.NoError(t, err)
	require.Zero(t, manager.decryptCalls)
}

func TestSchemaStoreDoesNotDecryptLegacyDDLWhenManagerIsConfigured(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	ddlEvent := &PersistedDDLEvent{
		FinishedTs: 100,
		TableInfo:  newEligibleTableInfoForTest(200, "t1"),
	}
	require.NoError(t, writePersistedDDLEvent(db, ddlEvent))
	plainKey, err := ddlJobKey(ddlEvent.FinishedTs)
	require.NoError(t, err)
	maskedKey := keyWithMask(plainKey, 0)
	value, closer, err := db.Get(maskedKey)
	require.NoError(t, err)
	legacyValue := append([]byte(nil), value...)
	require.NoError(t, closer.Close())
	batch := db.NewBatch()
	require.NoError(t, batch.Delete(maskedKey, pebble.NoSync))
	require.NoError(t, batch.Set(plainKey, legacyValue, pebble.NoSync))
	require.NoError(t, batch.Commit(pebble.NoSync))

	manager := &countingEncryptionManagerForTest{}
	snapshot := db.NewSnapshot()
	defer snapshot.Close()
	readPersistedDDLEventWithEncryption(snapshot, ddlEvent.FinishedTs, manager, 42)
	require.Zero(t, manager.decryptCalls)
}

func TestEncryptionLayerKeyUsesEightByteMask(t *testing.T) {
	plainKey, err := ddlJobKey(100)
	require.NoError(t, err)

	unencryptedKey := keyWithMask(plainKey, 0)
	require.Len(t, unencryptedKey, len(plainKey)+8)
	require.Zero(t, binary.BigEndian.Uint64(unencryptedKey[len(plainKey):]))
	require.False(t, keyUsesEncryptionLayer(unencryptedKey))

	encryptionLayerKey := keyWithEncryptionLayer(plainKey)
	require.Len(t, encryptionLayerKey, len(plainKey)+8)
	require.Equal(t, uint64(1), binary.BigEndian.Uint64(encryptionLayerKey[len(plainKey):]))
	require.True(t, keyUsesEncryptionLayer(encryptionLayerKey))

	binary.BigEndian.PutUint64(encryptionLayerKey[len(plainKey):], uint64(1)<<1)
	require.False(t, keyUsesEncryptionLayer(encryptionLayerKey))
	binary.BigEndian.PutUint64(encryptionLayerKey[len(plainKey):], uint64(1)|(uint64(1)<<1))
	require.True(t, keyUsesEncryptionLayer(encryptionLayerKey))
}

func TestPersistedDDLEventUsesZeroMaskWithoutEncryption(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	ddlEvent := &PersistedDDLEvent{
		FinishedTs: 100,
		TableInfo:  newEligibleTableInfoForTest(200, "t1"),
	}
	require.NoError(t, writePersistedDDLEvent(db, ddlEvent))

	plainKey, err := ddlJobKey(ddlEvent.FinishedTs)
	require.NoError(t, err)
	value, closer, err := db.Get(keyWithMask(plainKey, 0))
	require.NoError(t, err)
	require.NotEmpty(t, value)
	require.NoError(t, closer.Close())
	_, plainCloser, err := db.Get(plainKey)
	require.ErrorIs(t, err, pebble.ErrNotFound)
	require.Nil(t, plainCloser)
}

func TestPersistedDDLEventUsesEncryptionLayerKey(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	ddlEvent := &PersistedDDLEvent{
		FinishedTs: 100,
		TableInfo:  newEligibleTableInfoForTest(200, "t1"),
	}
	manager := &prefixEncryptionManagerForTest{}
	require.NoError(t, writePersistedDDLEventWithEncryption(db, ddlEvent, manager, 42))

	plainKey, err := ddlJobKey(ddlEvent.FinishedTs)
	require.NoError(t, err)
	_, plainCloser, err := db.Get(plainKey)
	require.ErrorIs(t, err, pebble.ErrNotFound)
	require.Nil(t, plainCloser)

	encryptionLayerKey := keyWithEncryptionLayer(plainKey)
	require.True(t, keyUsesEncryptionLayer(encryptionLayerKey))
	value, closer, err := db.Get(encryptionLayerKey)
	require.NoError(t, err)
	require.True(t, bytes.HasPrefix(value, encryptedPrefixForTest))
	require.NoError(t, closer.Close())

	snapshot := db.NewSnapshot()
	defer snapshot.Close()
	readEvent := readPersistedDDLEventWithEncryption(snapshot, ddlEvent.FinishedTs, manager, 42)
	require.Equal(t, ddlEvent.FinishedTs, readEvent.FinishedTs)
}

func TestPersistSchemaSnapshotEncryptionRoundTrip(t *testing.T) {
	tikvStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() {
		require.NoError(t, tikvStore.Close())
	}()

	dbInfo := &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}
	tableInfo := newEligibleTableInfoForTest(200, "t1")
	txn, err := tikvStore.Begin()
	require.NoError(t, err)
	metaMutator := meta.NewMutator(txn)
	require.NoError(t, metaMutator.CreateDatabase(dbInfo))
	require.NoError(t, metaMutator.CreateTableOrView(dbInfo.ID, tableInfo))
	require.NoError(t, txn.Commit(context.Background()))

	version, err := tikvStore.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	encMgr := &prefixEncryptionManagerForTest{}
	storage := &persistentStorage{
		keyspaceID:        42,
		kvStorage:         tikvStore,
		encryptionManager: encMgr,
		ctx:               context.Background(),
	}
	require.NoError(t, storage.initializeFromKVStorage(
		context.Background(), filepath.Join(t.TempDir(), "schema-store"), version.Ver,
	))
	defer func() {
		require.NoError(t, storage.db.Close())
	}()

	schemaKey, err := schemaInfoKey(version.Ver, dbInfo.ID)
	require.NoError(t, err)
	schemaKey = keyWithEncryptionLayer(schemaKey)
	require.True(t, keyUsesEncryptionLayer(schemaKey))
	schemaValue, schemaCloser, err := storage.db.Get(schemaKey)
	require.NoError(t, err)
	schemaEncrypted := bytes.HasPrefix(schemaValue, encryptedPrefixForTest)
	require.NoError(t, schemaCloser.Close())
	require.True(t, schemaEncrypted)

	tableKey, err := tableInfoKey(version.Ver, tableInfo.ID)
	require.NoError(t, err)
	tableKey = keyWithEncryptionLayer(tableKey)
	require.True(t, keyUsesEncryptionLayer(tableKey))
	tableValue, tableCloser, err := storage.db.Get(tableKey)
	require.NoError(t, err)
	tableEncrypted := bytes.HasPrefix(tableValue, encryptedPrefixForTest)
	require.NoError(t, tableCloser.Close())
	require.True(t, tableEncrypted)

	storage.databaseMap = make(map[int64]*BasicDatabaseInfo)
	storage.tableMap = make(map[int64]*BasicTableInfo)
	storage.partitionMap = make(map[int64]BasicPartitionInfo)
	storage.tablesDDLHistory = make(map[int64][]uint64)
	storage.tableTriggerDDLHistory = nil
	storage.initializeFromDisk()
	require.Contains(t, storage.databaseMap, dbInfo.ID)
	require.Contains(t, storage.tableMap, tableInfo.ID)
	storageSnapshot := storage.db.NewSnapshot()
	storedTableInfo := readTableInfoInKVSnapWithEncryption(
		storageSnapshot, tableInfo.ID, version.Ver, encMgr, storage.keyspaceID,
	)
	require.NoError(t, storageSnapshot.Close())
	require.NotNil(t, storedTableInfo)
	require.Equal(t, tableInfo.ID, storedTableInfo.TableName.TableID)

	tables, err := storage.getAllPhysicalTables(version.Ver, nil, nil)
	require.NoError(t, err)
	require.Len(t, tables, 1)
	require.Equal(t, int64(200), tables[0].TableID)
	require.Equal(t, "test", tables[0].SchemaName)
	require.Equal(t, "t1", tables[0].TableName)
}

func TestSchemaSnapshotSkipsUnfinishedMaterializedViews(t *testing.T) {
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	dbInfo := &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}
	base := newEligibleTableInfoForTest(200, "base")
	baseIDs := []int64{base.ID}
	const query = "SELECT a, COUNT(*) FROM base GROUP BY a"
	ready := newEligibleMaterializedViewTableInfoForTest(201, "mv_ready", baseIDs, query)
	building := newEligibleMaterializedViewTableInfoForTest(202, "mv_building", baseIDs, query)
	building.MaterializedView.InitBuildState = model.MViewInitBuildBuilding
	unfinished := building.Clone()
	unfinished.ID = 203
	unfinished.Name = ast.NewCIStr("mv_unfinished")

	txn, err := store.Begin()
	require.NoError(t, err)
	m := meta.NewMutator(txn)
	require.NoError(t, m.CreateDatabase(dbInfo))
	for _, table := range []*model.TableInfo{base, ready, building, unfinished} {
		table.State = model.StatePublic
		require.NoError(t, m.CreateTableOrView(dbInfo.ID, table))
	}
	require.NoError(t, txn.Commit(t.Context()))

	version, err := store.CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	storage := newPersistentStorage(t.Context(), t.TempDir(), 0, nil, store)
	require.NoError(t, storage.initialize(t.Context(), version.Ver))
	t.Cleanup(func() { require.NoError(t, storage.close()) })
	assertPhysicalTableIDs(t, storage, version.Ver, []int64{base.ID, ready.ID})
	require.NotContains(t, storage.tableMap, building.ID)
	require.NotContains(t, storage.databaseMap[dbInfo.ID].Tables, building.ID)

	// Only one build finishes. Replaying its CREATE must add it exactly once.
	doneTs := version.Ver + 1
	job := buildCreateMaterializedViewJobForTest(dbInfo.ID, building.ID, building.Name.O, baseIDs, query, doneTs)
	// The original job arguments can still describe the build in progress.
	job.FillArgs(&model.CreateMaterializedViewArgs{TableInfo: building})
	require.NoError(t, storage.handleDDLJob(job))
	job.BinlogInfo.FinishedTS++
	require.NoError(t, storage.handleDDLJob(job))

	events, err := storage.fetchTableTriggerDDLEvents(nil, nil, version.Ver, 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, byte(model.ActionCreateTable), events[0].Type)
	require.Equal(t, building.ID, events[0].GetTableID())
	require.Equal(t, doneTs, events[0].FinishedTs)
	assertPhysicalTableIDs(t, storage, doneTs+1, []int64{base.ID, ready.ID, building.ID})
	require.NotContains(t, storage.tableMap, unfinished.ID)
	require.NotContains(t, storage.databaseMap[dbInfo.ID].Tables, unfinished.ID)
}

func TestGetAllPhysicalTablesSkipsViews(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	const snapshotTs = uint64(100)
	dbInfo := &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}
	tableInfo := newEligibleTableInfoForTest(200, "t1")
	viewInfo := &model.TableInfo{
		ID:   201,
		Name: ast.NewCIStr("v1"),
		View: &model.ViewInfo{},
	}
	batch := db.NewBatch()
	defer func() {
		require.NoError(t, batch.Close())
	}()
	require.NoError(t, addSchemaInfoToBatchWithEncryption(
		context.Background(), batch, snapshotTs, dbInfo, nil, 0,
	))
	for _, info := range []*model.TableInfo{tableInfo, viewInfo} {
		_, _, _, _, err := addTableInfoToBatchWithEncryption(
			context.Background(), batch, snapshotTs, dbInfo, info, nil, 0, nil)
		require.NoError(t, err)
	}
	require.NoError(t, batch.Commit(pebble.NoSync))

	snapshot := db.NewSnapshot()
	defer func() {
		require.NoError(t, snapshot.Close())
	}()

	tables, err := loadAllPhysicalTablesAtTs(snapshot, snapshotTs, snapshotTs, nil, nil, nil, 0)
	require.NoError(t, err)
	require.Equal(t, []commonEvent.Table{
		{
			SchemaID:  100,
			TableID:   200,
			Splitable: true,
			SchemaTableName: &commonEvent.SchemaTableName{
				SchemaName: "test",
				TableName:  "t1",
			},
		},
	}, tables)
}

func TestPhysicalTableTraitsFromTiDBTableInfo(t *testing.T) {
	noKeyTable := &model.TableInfo{
		ID:   201,
		Name: ast.NewCIStr("t_no_key"),
	}
	view := &model.TableInfo{
		ID:   202,
		Name: ast.NewCIStr("v1"),
		View: &model.ViewInfo{},
	}
	sequence := &model.TableInfo{
		ID:       203,
		Name:     ast.NewCIStr("s1"),
		Sequence: &model.SequenceInfo{},
	}

	testCases := []struct {
		name           string
		tableInfo      *model.TableInfo
		forceReplicate bool
		want           physicalTableTraits
	}{
		{
			name:      "table with primary key",
			tableInfo: newEligibleTableInfoForTest(200, "t1"),
			want: physicalTableTraits{
				eligible:  true,
				splitable: true,
			},
		},
		{
			name:      "table without key",
			tableInfo: noKeyTable,
			want: physicalTableTraits{
				eligible: false,
			},
		},
		{
			name:           "table without key with force replicate",
			tableInfo:      noKeyTable,
			forceReplicate: true,
			want: physicalTableTraits{
				eligible: true,
			},
		},
		{
			name:      "view",
			tableInfo: view,
			want: physicalTableTraits{
				isView:   true,
				eligible: true,
			},
		},
		{
			name:           "sequence with force replicate",
			tableInfo:      sequence,
			forceReplicate: true,
			want: physicalTableTraits{
				eligible: false,
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			tableFilter, err := filter.NewFilter(
				config.NewDefaultFilterConfig(), "", false, testCase.forceReplicate)
			require.NoError(t, err)

			traits := physicalTableTraitsFromTiDBTableInfo(testCase.tableInfo, tableFilter)
			require.Equal(t, testCase.want, traits)
		})
	}
}

func TestAddTableInfoToBatchReusesMarshalBuffer(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	const snapshotTs = uint64(100)
	dbInfo := &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}
	tableInfo := newEligibleTableInfoForTest(200, "t1")
	batch := db.NewBatch()
	defer func() {
		require.NoError(t, batch.Close())
	}()

	_, _, _, marshalBuf, err := addTableInfoToBatchWithEncryption(
		context.Background(), batch, snapshotTs, dbInfo, tableInfo, nil, 0, nil)
	require.NoError(t, err)
	require.NotEmpty(t, marshalBuf)
	firstByte := &marshalBuf[0]

	_, _, _, marshalBuf, err = addTableInfoToBatchWithEncryption(
		context.Background(), batch, snapshotTs, dbInfo, tableInfo, nil, 0, marshalBuf)
	require.NoError(t, err)
	require.NotEmpty(t, marshalBuf)
	require.Same(t, firstByte, &marshalBuf[0])
}

type snapshotLostByGCError struct{}

func (snapshotLostByGCError) Error() string {
	return "GC life time is shorter than transaction duration"
}

type snapshotLostStorage struct {
	kv.Storage
	err       error
	attempted chan struct{}
}

func (s *snapshotLostStorage) GetSnapshot(kv.Version) kv.Snapshot {
	return &snapshotLostSnapshot{err: s.err, attempted: s.attempted}
}

type snapshotLostSnapshot struct {
	err       error
	attempted chan struct{}
}

func (s *snapshotLostSnapshot) Get(context.Context, kv.Key, ...kv.GetOption) (kv.ValueEntry, error) {
	return kv.ValueEntry{}, s.err
}

func (s *snapshotLostSnapshot) Iter(kv.Key, kv.Key) (kv.Iterator, error) {
	if s.attempted != nil {
		select {
		case s.attempted <- struct{}{}:
		default:
		}
	}
	return nil, s.err
}

func (s *snapshotLostSnapshot) IterReverse(kv.Key, kv.Key) (kv.Iterator, error) {
	return nil, s.err
}

func (s *snapshotLostSnapshot) BatchGet(context.Context, []kv.Key, ...kv.BatchGetOption) (map[string]kv.ValueEntry, error) {
	return nil, s.err
}

func (s *snapshotLostSnapshot) SetOption(int, any) {}
