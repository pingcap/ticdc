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

package eventstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/klauspost/compress/zstd"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/logservice/logpuller"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/encryption"
	cerrors "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/messaging"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type mockSubscriptionStat struct {
	span            heartbeatpb.TableSpan
	startTs         uint64
	advanceInterval int64
	bdrMode         bool
}

type mockSubscriptionClient struct {
	nextID        atomic.Uint64
	mu            sync.Mutex
	subscriptions map[logpuller.SubscriptionID]*mockSubscriptionStat
}

type spyEncryptionManager struct {
	beforeEncrypt     func(uint32) error
	encryptKeyspaceID uint32
	decryptKeyspaceID uint32
	encryptCalls      int
	decryptCalls      int
}

type unencryptedMetaManager struct{}

func (m *unencryptedMetaManager) IsEncryptionEnabled(ctx context.Context, keyspaceID uint32) bool {
	return false
}

func (m *unencryptedMetaManager) GetCurrentDataKey(ctx context.Context, keyspaceID uint32) ([]byte, string, byte, error) {
	return nil, "", 0, nil
}

func (m *unencryptedMetaManager) GetDataKey(ctx context.Context, keyspaceID uint32, dataKeyID string) ([]byte, error) {
	return nil, cerrors.ErrDataKeyNotFound.GenWithStackByArgs("data key not found")
}

func (m *unencryptedMetaManager) Start(ctx context.Context) error { return nil }

func (m *unencryptedMetaManager) Stop() {}

func (m *spyEncryptionManager) EncryptData(ctx context.Context, keyspaceID uint32, data []byte) ([]byte, error) {
	m.encryptKeyspaceID = keyspaceID
	m.encryptCalls++
	if m.beforeEncrypt != nil {
		if err := m.beforeEncrypt(keyspaceID); err != nil {
			return nil, err
		}
	}
	encrypted := make([]byte, encryption.EncryptionHeaderSize+len(data))
	encrypted[0] = 0x01
	encrypted[3] = 0x01
	copy(encrypted[encryption.EncryptionHeaderSize:], data)
	return encrypted, nil
}

func (m *spyEncryptionManager) DecryptData(ctx context.Context, keyspaceID uint32, encryptedData []byte) ([]byte, error) {
	m.decryptKeyspaceID = keyspaceID
	m.decryptCalls++
	if len(encryptedData) < encryption.EncryptionHeaderSize {
		return nil, errors.New("encrypted data too short")
	}
	return encryptedData[encryption.EncryptionHeaderSize:], nil
}

func NewMockSubscriptionClient() logpuller.SubscriptionClient {
	return &mockSubscriptionClient{
		subscriptions: make(map[logpuller.SubscriptionID]*mockSubscriptionStat),
	}
}

func (s *mockSubscriptionClient) Name() string {
	return "mockSubscriptionClient"
}

func (s *mockSubscriptionClient) Run(ctx context.Context) error {
	return nil
}

func (s *mockSubscriptionClient) Close(ctx context.Context) error {
	return nil
}

func (s *mockSubscriptionClient) AllocSubscriptionID() logpuller.SubscriptionID {
	nextID := s.nextID.Add(1)
	return logpuller.SubscriptionID(nextID)
}

func (s *mockSubscriptionClient) Subscribe(
	subID logpuller.SubscriptionID,
	span heartbeatpb.TableSpan,
	startTs uint64,
	consumeKVEvents func(raw []common.RawKVEntry, wakeCallback func()) bool,
	advanceResolvedTs func(ts uint64),
	advanceInterval int64,
	bdrMode bool,
	scanPriority logpuller.ScanPriorityLevel,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscriptions[subID] = &mockSubscriptionStat{
		span:            span,
		startTs:         startTs,
		advanceInterval: advanceInterval,
		bdrMode:         bdrMode,
	}
}

func (s *mockSubscriptionClient) Unsubscribe(subID logpuller.SubscriptionID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.subscriptions, subID)
}

func newEventStoreForTest(path string) (logpuller.SubscriptionClient, EventStore) {
	mockPDClock := pdutil.NewClock4Test()
	appcontext.SetService(appcontext.DefaultPDClock, mockPDClock)
	mc := messaging.NewMockMessageCenter()
	appcontext.SetService(appcontext.MessageCenter, mc)
	subClient := NewMockSubscriptionClient()
	store := New(path, subClient)
	return subClient, store
}

func requireEventIterator(
	t testing.TB, store EventStore, dispatcherID common.DispatcherID, dataRange common.DataRange,
) EventIterator {
	t.Helper()
	iter, err := store.GetIterator(dispatcherID, ScanRequest{Range: dataRange})
	require.NoError(t, err)
	return iter
}

func setDataSharingForTest(t *testing.T, enable bool) func() {
	t.Helper()
	originalCfg := config.GetGlobalServerConfig().Clone()
	updatedCfg := originalCfg.Clone()
	updatedCfg.Debug.EventStore.EnableDataSharing = enable
	config.StoreGlobalServerConfig(updatedCfg)
	return func() {
		config.StoreGlobalServerConfig(originalCfg)
	}
}

func setZstdCompressionForTest(t *testing.T, enable bool) func() {
	t.Helper()
	originalCfg := config.GetGlobalServerConfig().Clone()
	updatedCfg := originalCfg.Clone()
	updatedCfg.Debug.EventStore.EnableZstdCompression = enable
	config.StoreGlobalServerConfig(updatedCfg)
	return func() {
		config.StoreGlobalServerConfig(originalCfg)
	}
}

func getTableStatsForTest(es *eventStore, keyspaceID uint32, tableID int64) subscriptionStats {
	return es.dispatcherMeta.tableStats[tableStatsKey{
		keyspaceID: keyspaceID,
		tableID:    tableID,
	}]
}

func TestEventStoreInteractionWithSubClient(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	subClient, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))
	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	dispatcherID3 := common.NewDispatcherID()
	cfID := common.NewChangefeedID4Test("default", "test-cf")

	{
		span := &heartbeatpb.TableSpan{
			TableID:  1,
			StartKey: []byte("a"),
			EndKey:   []byte("e"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID1, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// add a dispatcher with the same span
	{
		span := &heartbeatpb.TableSpan{
			TableID:  1,
			StartKey: []byte("a"),
			EndKey:   []byte("e"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID2, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// check there is only one subscription in subClient
	{
		mockSubClient := subClient.(*mockSubscriptionClient)
		mockSubClient.mu.Lock()
		require.Equal(t, 1, len(mockSubClient.subscriptions))
		mockSubClient.mu.Unlock()
	}
	// add a dispatcher with a containing span
	{
		span := &heartbeatpb.TableSpan{
			TableID:  1,
			StartKey: []byte("a"),
			EndKey:   []byte("b"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID3, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// check a new subscription is created in subClient
	{
		mockSubClient := subClient.(*mockSubscriptionClient)
		mockSubClient.mu.Lock()
		require.Equal(t, 2, len(mockSubClient.subscriptions))
		mockSubClient.mu.Unlock()
	}
}

func TestEventStoreSeparatesSubscriptionsByPerformanceMode(t *testing.T) {
	for _, firstLowLatency := range []bool{false, true} {
		name := "throughput-first"
		if firstLowLatency {
			name = "low-latency-first"
		}
		t.Run(name, func(t *testing.T) {
			restoreCfg := setDataSharingForTest(t, true)
			defer restoreCfg()

			subClient, store := newEventStoreForTest(t.TempDir())
			defer store.Close(context.Background())

			span := &heartbeatpb.TableSpan{TableID: 1, StartKey: []byte("a"), EndKey: []byte("z")}
			firstChangefeed := common.NewChangefeedID4Test("default", "first")
			secondChangefeed := common.NewChangefeedID4Test("default", "second")
			register := func(changefeedID common.ChangeFeedID, onlyReuse, lowLatency bool) bool {
				return store.RegisterDispatcher(
					changefeedID,
					common.NewDispatcherID(),
					span,
					100,
					func(uint64, uint64) {},
					onlyReuse,
					false,
					lowLatency,
				)
			}

			require.True(t, register(firstChangefeed, false, firstLowLatency))
			require.True(t, register(firstChangefeed, false, firstLowLatency))
			require.False(t, register(secondChangefeed, true, !firstLowLatency))
			require.True(t, register(secondChangefeed, false, !firstLowLatency))
			require.True(t, register(secondChangefeed, false, !firstLowLatency))

			mockSubClient := subClient.(*mockSubscriptionClient)
			mockSubClient.mu.Lock()
			defer mockSubClient.mu.Unlock()
			require.Len(t, mockSubClient.subscriptions, 2)
			intervals := make(map[int64]int)
			for _, subscription := range mockSubClient.subscriptions {
				intervals[subscription.advanceInterval]++
			}
			require.Equal(t, map[int64]int{0: 1, 100: 1}, intervals)
		})
	}
}

func TestEventStoreSeparatesSubscriptionsByBDRMode(t *testing.T) {
	for _, firstBDRMode := range []bool{false, true} {
		name := "non-bdr-first"
		if firstBDRMode {
			name = "bdr-first"
		}
		t.Run(name, func(t *testing.T) {
			restoreCfg := setDataSharingForTest(t, true)
			defer restoreCfg()

			subClient, store := newEventStoreForTest(t.TempDir())
			defer store.Close(context.Background())

			const tableID int64 = 1
			span := &heartbeatpb.TableSpan{TableID: tableID, StartKey: []byte("a"), EndKey: []byte("z")}
			firstChangefeed := common.NewChangefeedID4Test("default", "first")
			secondChangefeed := common.NewChangefeedID4Test("default", "second")
			register := func(changefeedID common.ChangeFeedID, onlyReuse, bdrMode bool) bool {
				return store.RegisterDispatcher(
					changefeedID,
					common.NewDispatcherID(),
					span,
					100,
					func(uint64, uint64) {},
					onlyReuse,
					bdrMode,
					false,
				)
			}

			require.True(t, register(firstChangefeed, false, firstBDRMode))
			markSubStatsInitializedForTest(store, tableID)
			require.True(t, register(firstChangefeed, true, firstBDRMode))
			require.False(t, register(secondChangefeed, true, !firstBDRMode))
			require.True(t, register(secondChangefeed, false, !firstBDRMode))
			require.True(t, register(secondChangefeed, false, !firstBDRMode))

			mockSubClient := subClient.(*mockSubscriptionClient)
			mockSubClient.mu.Lock()
			defer mockSubClient.mu.Unlock()
			require.Len(t, mockSubClient.subscriptions, 2)
			modes := make(map[bool]int)
			for _, subscription := range mockSubClient.subscriptions {
				modes[subscription.bdrMode]++
			}
			require.Equal(t, map[bool]int{false: 1, true: 1}, modes)
		})
	}
}

func TestEventStoreUsesKeyspaceIDForEncryption(t *testing.T) {
	subClient, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))
	es := store.(*eventStore)
	defer es.Close(context.Background())

	spy := &spyEncryptionManager{}
	es.encryptionManager = spy

	dispatcherID := common.NewDispatcherID()
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	span := &heartbeatpb.TableSpan{
		TableID:    1,
		StartKey:   []byte("a"),
		EndKey:     []byte("z"),
		KeyspaceID: 42,
	}
	ok := store.RegisterDispatcher(cfID, dispatcherID, span, 0, func(uint64, uint64) {}, false, false, false)
	require.True(t, ok)

	es.dispatcherMeta.RLock()
	stat := es.dispatcherMeta.dispatcherStats[dispatcherID]
	subStat := stat.subStat
	if subStat == nil {
		subStat = stat.pendingSubStat
	}
	es.dispatcherMeta.RUnlock()
	require.NotNil(t, subStat)

	smallKV := common.RawKVEntry{
		OpType:  common.OpTypePut,
		CRTs:    10,
		StartTs: 5,
		Key:     []byte("k-small"),
		Value:   []byte("v"),
	}
	largeKV := common.RawKVEntry{
		OpType:  common.OpTypePut,
		CRTs:    11,
		StartTs: 6,
		Key:     []byte("k-large"),
		Value:   bytes.Repeat([]byte("v"), es.compressionThreshold+1),
	}
	var encoder batchEncoder
	defer encoder.close()

	events := []eventWithCallback{
		{
			subID:             subStat.subID,
			tableID:           subStat.tableSpan.TableID,
			keyspaceID:        subStat.tableSpan.KeyspaceID,
			kvs:               []common.RawKVEntry{smallKV, largeKV},
			currentResolvedTs: 0,
			callback:          func() {},
		},
	}
	err := es.writeEvents(es.dbs[subStat.dbIndex], events, &encoder)
	require.NoError(t, err)
	require.Equal(t, uint32(42), spy.encryptKeyspaceID)
	require.Equal(t, 2, spy.encryptCalls)

	subStat.resolvedTs.Store(largeKV.CRTs)
	dataRange := common.DataRange{
		Span:          span,
		CommitTsStart: 0,
		CommitTsEnd:   largeKV.CRTs,
	}
	iter, err := es.GetIterator(dispatcherID, ScanRequest{Range: dataRange})
	require.NoError(t, err)
	require.NotNil(t, iter)

	readValues := make(map[string][]byte)
	for {
		entry, ok := iter.Next()
		if !ok {
			break
		}
		readValues[string(entry.Key)] = entry.Value
	}
	require.Len(t, readValues, 2)
	require.Equal(t, smallKV.Value, readValues[string(smallKV.Key)])
	require.Equal(t, largeKV.Value, readValues[string(largeKV.Key)])
	require.Equal(t, uint32(42), spy.decryptKeyspaceID)
	require.Equal(t, 2, spy.decryptCalls)

	_, err = iter.Close()
	require.NoError(t, err)
	subClient.(*mockSubscriptionClient).Unsubscribe(subStat.subID)
}

func TestEventStoreHandlesUnencryptedValuesFromEncryptionLayer(t *testing.T) {
	restoreCompression := setZstdCompressionForTest(t, true)
	defer restoreCompression()

	subClient, store := newEventStoreForTest(t.TempDir())
	es := store.(*eventStore)
	defer es.Close(context.Background())

	es.encryptionManager = encryption.NewEncryptionManager(&unencryptedMetaManager{})

	dispatcherID := common.NewDispatcherID()
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	span := &heartbeatpb.TableSpan{
		TableID:    1,
		StartKey:   []byte("a"),
		EndKey:     []byte("z"),
		KeyspaceID: 42,
	}
	ok := store.RegisterDispatcher(cfID, dispatcherID, span, 0, func(uint64, uint64) {}, false, false, false)
	require.True(t, ok)

	es.dispatcherMeta.RLock()
	stat := es.dispatcherMeta.dispatcherStats[dispatcherID]
	subStat := stat.subStat
	if subStat == nil {
		subStat = stat.pendingSubStat
	}
	es.dispatcherMeta.RUnlock()
	require.NotNil(t, subStat)

	smallKV := common.RawKVEntry{
		OpType:  common.OpTypePut,
		CRTs:    10,
		StartTs: 5,
		Key:     []byte("k-small"),
		Value:   []byte("v"),
	}
	largeKV := common.RawKVEntry{
		OpType:  common.OpTypePut,
		CRTs:    11,
		StartTs: 6,
		Key:     []byte("k-large"),
		Value:   bytes.Repeat([]byte("v"), es.compressionThreshold+1),
	}
	var encoder batchEncoder
	defer encoder.close()

	events := []eventWithCallback{
		{
			subID:             subStat.subID,
			tableID:           subStat.tableSpan.TableID,
			keyspaceID:        subStat.tableSpan.KeyspaceID,
			kvs:               []common.RawKVEntry{smallKV, largeKV},
			currentResolvedTs: 0,
			callback:          func() {},
		},
	}
	err := es.writeEvents(es.dbs[subStat.dbIndex], events, &encoder)
	require.NoError(t, err)

	subStat.resolvedTs.Store(largeKV.CRTs)
	iter, err := es.GetIterator(dispatcherID, ScanRequest{
		Range: common.DataRange{
			Span:          span,
			CommitTsStart: 0,
			CommitTsEnd:   largeKV.CRTs,
		},
	})
	require.NoError(t, err)
	require.NotNil(t, iter)

	readValues := make(map[string][]byte)
	for {
		entry, ok := iter.Next()
		if !ok {
			break
		}
		readValues[string(entry.Key)] = entry.Value
	}
	require.Len(t, readValues, 2)
	require.Equal(t, smallKV.Value, readValues[string(smallKV.Key)])
	require.Equal(t, largeKV.Value, readValues[string(largeKV.Key)])

	_, err = iter.Close()
	require.NoError(t, err)
	subClient.(*mockSubscriptionClient).Unsubscribe(subStat.subID)
}

func markSubStatsInitializedForTest(store EventStore, tableID int64) {
	es := store.(*eventStore)
	subStats := getTableStatsForTest(es, 0, tableID)
	for _, subStat := range subStats {
		subStat.initialized.Store(true)
	}
}

func TestEventStoreTableStatsAreKeyspaceAware(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	subClient, store := newEventStoreForTest(t.TempDir())
	es := store.(*eventStore)

	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")

	span1 := &heartbeatpb.TableSpan{
		TableID:    tableID,
		StartKey:   []byte("a"),
		EndKey:     []byte("z"),
		KeyspaceID: 1,
	}
	span2 := &heartbeatpb.TableSpan{
		TableID:    tableID,
		StartKey:   []byte("a"),
		EndKey:     []byte("z"),
		KeyspaceID: 2,
	}

	require.True(t, store.RegisterDispatcher(cfID, dispatcherID1, span1, 100, func(uint64, uint64) {}, false, false, false))
	require.True(t, store.RegisterDispatcher(cfID, dispatcherID2, span2, 100, func(uint64, uint64) {}, false, false, false))

	mockSubClient := subClient.(*mockSubscriptionClient)
	mockSubClient.mu.Lock()
	require.Len(t, mockSubClient.subscriptions, 2)
	mockSubClient.mu.Unlock()

	es.dispatcherMeta.RLock()
	subStats1 := getTableStatsForTest(es, span1.KeyspaceID, tableID)
	subStats2 := getTableStatsForTest(es, span2.KeyspaceID, tableID)
	require.Len(t, subStats1, 1)
	require.Len(t, subStats2, 1)

	dispatcherStat1 := es.dispatcherMeta.dispatcherStats[dispatcherID1]
	dispatcherStat2 := es.dispatcherMeta.dispatcherStats[dispatcherID2]
	require.NotNil(t, dispatcherStat1.subStat)
	require.NotNil(t, dispatcherStat2.subStat)
	require.Nil(t, dispatcherStat1.pendingSubStat)
	require.Nil(t, dispatcherStat2.pendingSubStat)
	require.Equal(t, span1.KeyspaceID, dispatcherStat1.subStat.tableSpan.KeyspaceID)
	require.Equal(t, span2.KeyspaceID, dispatcherStat2.subStat.tableSpan.KeyspaceID)
	require.NotEqual(t, dispatcherStat1.subStat.subID, dispatcherStat2.subStat.subID)
	es.dispatcherMeta.RUnlock()
}

func TestEventStoreOnlyReuseDispatcher(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	_, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))

	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	dispatcherID3 := common.NewDispatcherID()
	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	// add a dispatcher to create a subscription
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("a"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID1, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// add a dispatcher(onlyReuse=true) with a non-containing span which should fail
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("b"),
			EndKey:   []byte("i"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID2, span, 100, func(watermark uint64, latestCommitTs uint64) {}, true, false, false)
		require.False(t, ok)
	}
	// when the existing subscription is not initialized, add a dispatcher(onlyReuse=true) should fail
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("b"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID3, span, 100, func(watermark uint64, latestCommitTs uint64) {}, true, false, false)
		require.False(t, ok)
	}
	// mark existing subscription as initialized
	markSubStatsInitializedForTest(store, tableID)
	// add a dispatcher(onlyReuse=true) with a containing span which should success
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("b"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID3, span, 100, func(watermark uint64, latestCommitTs uint64) {}, true, false, false)
		require.True(t, ok)
	}
	{
		store.UnregisterDispatcher(cfID, dispatcherID1)
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		require.Equal(t, 1, len(subStats))
		// because there is only one subStat, we know its subID is 1
		subStat := subStats[logpuller.SubscriptionID(1)]
		require.NotNil(t, subStat)
		subData := subStat.subscribers.Load()
		require.NotNil(t, subData)
		require.Equal(t, 1, len(subData.subscribers))
		require.Equal(t, int64(0), subData.idleTime)
		store.UnregisterDispatcher(cfID, dispatcherID3)
		subData = subStat.subscribers.Load()
		require.NotNil(t, subData)
		require.Equal(t, 0, len(subData.subscribers))
		require.NotEqual(t, int64(0), subData.idleTime)
	}
}

func TestEventStoreOnlyReuseDispatcherSuccess(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	_, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))
	es := store.(*eventStore)

	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	dispatcherID3 := common.NewDispatcherID()
	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")

	// 1. Register a dispatcher to create a large subscription.
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("a"),
			EndKey:   []byte("z"),
		}
		ok := es.RegisterDispatcher(cfID, dispatcherID1, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	markSubStatsInitializedForTest(store, tableID)

	// 2. Register a second dispatcher with onlyReuse=true, whose span is contained
	//    by the first subscription. This registration should succeed.
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("b"),
			EndKey:   []byte("y"),
		}
		ok := es.RegisterDispatcher(cfID, dispatcherID2, span, 100, func(watermark uint64, latestCommitTs uint64) {}, true, false, false)
		require.True(t, ok)
	}

	// 3. Register a third dispatcher with onlyReuse=true, whose span is an exact match
	//    to the first subscription. This registration should also succeed.
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("a"),
			EndKey:   []byte("z"),
		}
		ok := es.RegisterDispatcher(cfID, dispatcherID3, span, 100, func(watermark uint64, latestCommitTs uint64) {}, true, false, false)
		require.True(t, ok)
	}
}

func TestEventStoreNonOnlyReuseDispatcher(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	_, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))

	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	dispatcherID3 := common.NewDispatcherID()
	dispatcherID4 := common.NewDispatcherID()
	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	// add a subscription to create a subscription
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("a"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID1, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// add a dispatcher(onlyReuse=false) with a non-containing span
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("c"),
			EndKey:   []byte("i"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID2, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// do some check
	{
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		// 2 = 1 dispatcher for dispatcherID1 + 1 dispatcher for dispatcherID2
		require.Equal(t, 2, len(subStats))
	}
	// add a dispatcher(onlyReuse=false) with a containing span
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("b"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID3, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// do some check
	{
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		// 3 = 1 dispatcher for dispatcherID1 + 1 dispatcher for dispatcherID2 + 1 dispatcher for dispatcherID3
		require.Equal(t, 3, len(subStats))
		// subStat with subID 1 should have two dispatchers
		subStat := subStats[logpuller.SubscriptionID(1)]
		require.NotNil(t, subStat)
		subData := subStat.subscribers.Load()
		require.NotNil(t, subData)
		require.Equal(t, 2, len(subData.subscribers))
	}
	// add a dispatcher(onlyReuse=false) with the same span
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("a"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID4, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		require.Equal(t, 3, len(subStats))
		// subStat with subID 1 should have three dispatchers
		subStat := subStats[logpuller.SubscriptionID(1)]
		require.NotNil(t, subStat)
		subData := subStat.subscribers.Load()
		require.NotNil(t, subData)
		require.Equal(t, 3, len(subData.subscribers))
	}
	// test unregister dispatcherID3 can remove its dependency on two subscriptions
	{
		store.UnregisterDispatcher(cfID, dispatcherID3)
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		require.Equal(t, 3, len(subStats))
		{
			subStat := subStats[logpuller.SubscriptionID(1)]
			require.NotNil(t, subStat)
			subData := subStat.subscribers.Load()
			require.NotNil(t, subData)
			require.Equal(t, 2, len(subData.subscribers))
		}
		{
			subStat := subStats[logpuller.SubscriptionID(3)]
			require.NotNil(t, subStat)
			subData := subStat.subscribers.Load()
			require.NotNil(t, subData)
			require.Equal(t, 0, len(subData.subscribers))
		}
	}
}

func TestEventStoreRegisterDispatcherWithoutDataSharing(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, false)
	defer restoreCfg()

	subClient, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))
	es := store.(*eventStore)

	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	dispatcherID3 := common.NewDispatcherID()
	dispatcherID4 := common.NewDispatcherID()

	spanFull := &heartbeatpb.TableSpan{
		TableID:  tableID,
		StartKey: []byte("a"),
		EndKey:   []byte("h"),
	}
	require.True(t, store.RegisterDispatcher(cfID, dispatcherID1, spanFull, 100, func(uint64, uint64) {}, false, false, false))

	require.True(t, store.RegisterDispatcher(cfID, dispatcherID2, spanFull, 100, func(uint64, uint64) {}, false, false, false))

	spanSubset := &heartbeatpb.TableSpan{
		TableID:  tableID,
		StartKey: []byte("b"),
		EndKey:   []byte("g"),
	}
	require.True(t, store.RegisterDispatcher(cfID, dispatcherID3, spanSubset, 100, func(uint64, uint64) {}, false, false, false))

	mockSubClient := subClient.(*mockSubscriptionClient)
	mockSubClient.mu.Lock()
	require.Equal(t, 3, len(mockSubClient.subscriptions))
	mockSubClient.mu.Unlock()

	es.dispatcherMeta.RLock()
	subStats := getTableStatsForTest(es, 0, tableID)
	require.Equal(t, 3, len(subStats))
	require.Nil(t, es.dispatcherMeta.dispatcherStats[dispatcherID2].pendingSubStat)
	require.Nil(t, es.dispatcherMeta.dispatcherStats[dispatcherID3].pendingSubStat)
	es.dispatcherMeta.RUnlock()

	ok := store.RegisterDispatcher(cfID, dispatcherID4, spanFull, 100, func(uint64, uint64) {}, true, false, false)
	require.False(t, ok)

	es.dispatcherMeta.RLock()
	_, exists := es.dispatcherMeta.dispatcherStats[dispatcherID4]
	require.False(t, exists)
	es.dispatcherMeta.RUnlock()

	mockSubClient.mu.Lock()
	require.Equal(t, 3, len(mockSubClient.subscriptions))
	mockSubClient.mu.Unlock()
}

func TestGetIteratorPanicWhenStartLessThanCheckpoint(t *testing.T) {
	dir := t.TempDir()
	_, storeInterface := newEventStoreForTest(dir)
	store := storeInterface.(*eventStore)
	defer func() {
		require.NoError(t, store.Close(context.Background()))
	}()

	cfID := common.NewChangefeedID4Test("default", "test")
	dispatcherID := common.NewDispatcherID()
	span := &heartbeatpb.TableSpan{
		TableID:  1,
		StartKey: []byte("a"),
		EndKey:   []byte("z"),
	}

	require.True(t, store.RegisterDispatcher(cfID, dispatcherID, span, 100, func(uint64, uint64) {}, false, false, false))

	stat := store.dispatcherMeta.dispatcherStats[dispatcherID]
	require.NotNil(t, stat)
	require.NotNil(t, stat.subStat)
	stat.subStat.resolvedTs.Store(200)

	store.UpdateDispatcherCheckpointTs(dispatcherID, 120)

	require.Panics(t, func() {
		_, _ = store.GetIterator(dispatcherID, ScanRequest{
			Range: common.DataRange{
				Span:          span,
				CommitTsStart: 110,
				CommitTsEnd:   150,
			},
		})
	})
}

func TestEventStoreUnregisterDispatcherWithoutDataSharingRemovesSubscription(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, false)
	defer restoreCfg()

	subClient, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))
	es := store.(*eventStore)

	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	dispatcherID := common.NewDispatcherID()
	span := &heartbeatpb.TableSpan{
		TableID:  tableID,
		StartKey: []byte("a"),
		EndKey:   []byte("h"),
	}
	require.True(t, store.RegisterDispatcher(cfID, dispatcherID, span, 100, func(uint64, uint64) {}, false, false, false))

	mockSubClient := subClient.(*mockSubscriptionClient)
	mockSubClient.mu.Lock()
	require.Equal(t, 1, len(mockSubClient.subscriptions))
	mockSubClient.mu.Unlock()

	store.UnregisterDispatcher(cfID, dispatcherID)

	mockSubClient.mu.Lock()
	require.Equal(t, 1, len(mockSubClient.subscriptions))
	mockSubClient.mu.Unlock()

	es.cleanObsoleteSubscriptionsOnce(0)

	mockSubClient.mu.Lock()
	require.Equal(t, 0, len(mockSubClient.subscriptions))
	mockSubClient.mu.Unlock()

	es.dispatcherMeta.RLock()
	_, ok := es.dispatcherMeta.dispatcherStats[dispatcherID]
	require.False(t, ok)
	_, ok = es.dispatcherMeta.tableStats[tableStatsKey{tableID: tableID}]
	require.False(t, ok)
	es.dispatcherMeta.RUnlock()
}

func TestEventStoreUnregisterDispatcherWithDataSharingKeepsSubscriptionForTTL(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	subClient, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))
	es := store.(*eventStore)

	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	dispatcherID := common.NewDispatcherID()
	span := &heartbeatpb.TableSpan{
		TableID:  tableID,
		StartKey: []byte("a"),
		EndKey:   []byte("h"),
	}
	require.True(t, store.RegisterDispatcher(cfID, dispatcherID, span, 100, func(uint64, uint64) {}, false, false, false))

	store.UnregisterDispatcher(cfID, dispatcherID)

	mockSubClient := subClient.(*mockSubscriptionClient)
	mockSubClient.mu.Lock()
	require.Equal(t, 1, len(mockSubClient.subscriptions))
	mockSubClient.mu.Unlock()

	es.cleanObsoleteSubscriptionsOnce(0)

	mockSubClient.mu.Lock()
	require.Equal(t, 1, len(mockSubClient.subscriptions))
	mockSubClient.mu.Unlock()

	es.dispatcherMeta.RLock()
	subStats, ok := es.dispatcherMeta.tableStats[tableStatsKey{tableID: tableID}]
	require.True(t, ok)
	require.Equal(t, 1, len(subStats))
	var subStat *subscriptionStat
	for _, s := range subStats {
		subStat = s
		break
	}
	require.NotNil(t, subStat)
	require.Equal(t, int64(subscriptionIdleTTL/time.Millisecond), subStat.remainingLifetimeMs.Load())
	es.dispatcherMeta.RUnlock()
}

func TestEventStoreUpdateCheckpointTs(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	_, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))

	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	// add first dispatcher
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("a"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID1, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// add a dispatcher(onlyReuse=false) with a containing span
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("b"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID2, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// check subStat checkpointTs cannot advance when their resolved ts is not advanced
	{
		store.UpdateDispatcherCheckpointTs(dispatcherID1, 110)
		store.UpdateDispatcherCheckpointTs(dispatcherID2, 120)
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		{
			subStat := subStats[logpuller.SubscriptionID(1)]
			require.NotNil(t, subStat)
			require.Equal(t, uint64(100), subStat.checkpointTs.Load())
		}
		{
			subStat := subStats[logpuller.SubscriptionID(2)]
			require.NotNil(t, subStat)
			require.Equal(t, uint64(100), subStat.checkpointTs.Load())
		}
	}
	// update subStat resolvedTs
	{
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		{
			subStat := subStats[logpuller.SubscriptionID(1)]
			require.NotNil(t, subStat)
			subStat.resolvedTs.Store(200)
		}
		{
			subStat := subStats[logpuller.SubscriptionID(2)]
			require.NotNil(t, subStat)
			subStat.resolvedTs.Store(300)
		}
	}
	// check subStat checkpointTs can advance normally
	{
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		store.UpdateDispatcherCheckpointTs(dispatcherID1, 130)
		{
			subStat := subStats[logpuller.SubscriptionID(1)]
			require.NotNil(t, subStat)
			require.Equal(t, uint64(120), subStat.checkpointTs.Load())
		}
		store.UpdateDispatcherCheckpointTs(dispatcherID2, 140)
		{
			subStat := subStats[logpuller.SubscriptionID(1)]
			require.NotNil(t, subStat)
			require.Equal(t, uint64(130), subStat.checkpointTs.Load())
		}
		{
			subStat := subStats[logpuller.SubscriptionID(2)]
			require.NotNil(t, subStat)
			require.Equal(t, uint64(140), subStat.checkpointTs.Load())
		}
	}
}

func TestEventStoreUpdateCheckpointTsConcurrentStaleUpdates(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	_, store := newEventStoreForTest(t.TempDir())
	es := store.(*eventStore)
	defer func() {
		require.NoError(t, es.Close(context.Background()))
	}()

	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	span := &heartbeatpb.TableSpan{
		TableID:  tableID,
		StartKey: []byte("a"),
		EndKey:   []byte("h"),
	}

	require.True(t, store.RegisterDispatcher(cfID, dispatcherID1, span, 100, func(uint64, uint64) {}, false, false, false))
	require.True(t, store.RegisterDispatcher(cfID, dispatcherID2, span, 100, func(uint64, uint64) {}, false, false, false))

	es.dispatcherMeta.RLock()
	stat1 := es.dispatcherMeta.dispatcherStats[dispatcherID1]
	stat2 := es.dispatcherMeta.dispatcherStats[dispatcherID2]
	require.NotNil(t, stat1)
	require.NotNil(t, stat2)
	subStat := stat1.subStat
	require.NotNil(t, subStat)
	require.True(t, subStat == stat2.subStat)
	es.dispatcherMeta.RUnlock()

	store.UpdateDispatcherCheckpointTs(dispatcherID1, 900)
	store.UpdateDispatcherCheckpointTs(dispatcherID2, 900)
	require.Equal(t, uint64(100), subStat.checkpointTs.Load())

	const staleUpdateCount = 64
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(staleUpdateCount)
	for i := range staleUpdateCount {
		staleCheckpointTs := uint64(150 + i)
		go func(checkpointTs uint64) {
			defer wg.Done()
			<-startCh
			store.UpdateDispatcherCheckpointTs(dispatcherID1, checkpointTs)
		}(staleCheckpointTs)
	}
	close(startCh)
	wg.Wait()

	require.Equal(t, uint64(900), stat1.checkpointTs.Load())

	subStat.resolvedTs.Store(900)
	store.UpdateDispatcherCheckpointTs(dispatcherID2, 900)
	require.Equal(t, uint64(900), subStat.checkpointTs.Load())
}

func TestEventStoreSwitchSubStat(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	_, store := newEventStoreForTest(fmt.Sprintf("/tmp/%s", t.Name()))

	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	tableID := int64(1)
	cfID := common.NewChangefeedID4Test("default", "test-cf")

	updateSubStatResolvedTs := func(subID logpuller.SubscriptionID, ts uint64) {
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		subStat := subStats[subID]
		require.NotNil(t, subStat)
		subStat.resolvedTs.Store(ts)
	}
	getIterator := func() {
		iter, err := store.GetIterator(dispatcherID2, ScanRequest{
			Range: common.DataRange{
				Span: &heartbeatpb.TableSpan{
					TableID:  tableID,
					StartKey: []byte("b"),
					EndKey:   []byte("h"),
				},
				CommitTsStart: 100,
				CommitTsEnd:   150,
			},
		})
		require.NoError(t, err)
		if iter != nil {
			_, err = iter.Close()
			require.NoError(t, err)
		}
	}
	// ============ prepare two subscriptions ============
	// add a dispatcher to create an subscription
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("a"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID1, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}
	// add a dispatcher(onlyReuse=false) with a containing span
	// it will reuse the first subscription and create a new one
	{
		span := &heartbeatpb.TableSpan{
			TableID:  tableID,
			StartKey: []byte("b"),
			EndKey:   []byte("h"),
		}
		ok := store.RegisterDispatcher(cfID, dispatcherID2, span, 100, func(watermark uint64, latestCommitTs uint64) {}, false, false, false)
		require.True(t, ok)
	}

	// =========== check two subscriptions are created ============
	{
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		require.Equal(t, 2, len(subStats))
	}

	// case 1: dispatcher 2 use data from subStat 1
	updateSubStatResolvedTs(1, 200)
	{
		getIterator()
		dispatcherStat := store.(*eventStore).dispatcherMeta.dispatcherStats[dispatcherID2]
		require.NotNil(t, dispatcherStat)
		require.Equal(t, logpuller.SubscriptionID(1), dispatcherStat.subStat.subID)
		require.Equal(t, logpuller.SubscriptionID(2), dispatcherStat.pendingSubStat.subID)
		require.Nil(t, dispatcherStat.removingSubStat)
	}

	// case 2: subStat 2 is ready, dispatcher 2 read data from subStat 2 and stop listen subStat 1
	updateSubStatResolvedTs(2, 200)
	{
		getIterator()
		dispatcherStat := store.(*eventStore).dispatcherMeta.dispatcherStats[dispatcherID2]
		require.NotNil(t, dispatcherStat)
		require.Equal(t, logpuller.SubscriptionID(2), dispatcherStat.subStat.subID)
		require.Nil(t, dispatcherStat.pendingSubStat)
		require.Equal(t, logpuller.SubscriptionID(1), dispatcherStat.removingSubStat.subID)
	}
	// check dispatcher 2 is no longer receive event from subStat 1
	{
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		{
			subStat := subStats[logpuller.SubscriptionID(1)]
			require.NotNil(t, subStat)
			subData := subStat.subscribers.Load()
			require.NotNil(t, subData)
			require.Equal(t, 2, len(subData.subscribers))
			require.Equal(t, true, subData.subscribers[dispatcherID2].isStopped)
		}
	}

	// case 3: subStat 1 advance quicker than subStat 2, dispatcher 2 can still read data from subStat 1
	updateSubStatResolvedTs(1, 220)
	{
		iter, err := store.GetIterator(dispatcherID2, ScanRequest{
			Range: common.DataRange{
				Span: &heartbeatpb.TableSpan{
					TableID:  tableID,
					StartKey: []byte("b"),
					EndKey:   []byte("h"),
				},
				CommitTsStart: 100,
				CommitTsEnd:   220,
			},
		})
		require.NoError(t, err)
		if iter != nil {
			_, err = iter.Close()
			require.NoError(t, err)
		}
	}
	{
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		{
			subStat := subStats[logpuller.SubscriptionID(1)]
			require.NotNil(t, subStat)
			subData := subStat.subscribers.Load()
			require.NotNil(t, subData)
			require.Equal(t, 2, len(subData.subscribers))
			require.Equal(t, true, subData.subscribers[dispatcherID2].isStopped)
		}
	}
	{
		dispatcherStat := store.(*eventStore).dispatcherMeta.dispatcherStats[dispatcherID2]
		require.NotNil(t, dispatcherStat)
		require.Equal(t, logpuller.SubscriptionID(2), dispatcherStat.subStat.subID)
		require.Equal(t, logpuller.SubscriptionID(1), dispatcherStat.removingSubStat.subID)
	}

	// case 4: subStat 2 advance quicker or the same as subStat 1,
	// dispatcher 2 read data from subStat 2 and totally remove itself from the subsriber list of subStat 1
	updateSubStatResolvedTs(2, 220)
	{
		iter, err := store.GetIterator(dispatcherID2, ScanRequest{
			Range: common.DataRange{
				Span: &heartbeatpb.TableSpan{
					TableID:  tableID,
					StartKey: []byte("b"),
					EndKey:   []byte("h"),
				},
				CommitTsStart: 100,
				CommitTsEnd:   220,
			},
		})
		require.NoError(t, err)
		if iter != nil {
			_, err = iter.Close()
			require.NoError(t, err)
		}
	}
	{
		subStats := getTableStatsForTest(store.(*eventStore), 0, tableID)
		{
			subStat := subStats[logpuller.SubscriptionID(1)]
			require.NotNil(t, subStat)
			subData := subStat.subscribers.Load()
			require.NotNil(t, subData)
			require.Equal(t, 1, len(subData.subscribers))
		}
	}
	{
		dispatcherStat := store.(*eventStore).dispatcherMeta.dispatcherStats[dispatcherID2]
		require.NotNil(t, dispatcherStat)
		require.Equal(t, logpuller.SubscriptionID(2), dispatcherStat.subStat.subID)
		require.Nil(t, dispatcherStat.removingSubStat)
	}
}

func TestEventStoreRowLevelScanPositionSurvivesSubStatSwitch(t *testing.T) {
	restoreCfg := setDataSharingForTest(t, true)
	defer restoreCfg()

	ctx := context.Background()
	_, storeInt := newEventStoreForTest(t.TempDir())
	store := storeInt.(*eventStore)
	defer store.Close(ctx)

	const (
		tableID      int64  = 1
		txnStartTs   uint64 = 120
		txnCommitTs  uint64 = 200
		nextStartTs  uint64 = 130
		nextCommitTs uint64 = 201
	)

	dispatcherID1 := common.NewDispatcherID()
	dispatcherID2 := common.NewDispatcherID()
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	fullSpan := &heartbeatpb.TableSpan{TableID: tableID, StartKey: []byte("a"), EndKey: []byte("z")}
	dispatcherSpan := &heartbeatpb.TableSpan{TableID: tableID, StartKey: []byte("b"), EndKey: []byte("h")}

	require.True(t, store.RegisterDispatcher(cfID, dispatcherID1, fullSpan, 100, func(uint64, uint64) {}, false, false, false))
	require.True(t, store.RegisterDispatcher(cfID, dispatcherID2, dispatcherSpan, 100, func(uint64, uint64) {}, false, false, false))

	dispatcherStat := store.dispatcherMeta.dispatcherStats[dispatcherID2]
	require.NotNil(t, dispatcherStat)
	oldSubStat := dispatcherStat.subStat
	newSubStat := dispatcherStat.pendingSubStat
	require.NotNil(t, oldSubStat)
	require.NotNil(t, newSubStat)
	require.NotEqual(t, oldSubStat.subID, newSubStat.subID)

	rows := []common.RawKVEntry{
		{OpType: common.OpTypePut, StartTs: txnStartTs, CRTs: txnCommitTs, Key: []byte("c-row-1"), Value: []byte("value-1")},
		{OpType: common.OpTypePut, StartTs: txnStartTs, CRTs: txnCommitTs, Key: []byte("c-row-2"), Value: []byte("value-2")},
		{OpType: common.OpTypePut, StartTs: nextStartTs, CRTs: nextCommitTs, Key: []byte("c-next-row"), Value: []byte("value-3")},
	}
	var encoder batchEncoder
	defer encoder.close()
	writeRows := func(subStat *subscriptionStat) {
		err := store.writeEvents(store.dbs[subStat.dbIndex], []eventWithCallback{{
			subID:    subStat.subID,
			tableID:  tableID,
			kvs:      rows,
			callback: func() {},
		}}, &encoder)
		require.NoError(t, err)
	}
	writeRows(oldSubStat)
	writeRows(newSubStat)

	type scannedEvent struct {
		key      string
		position ScanPosition
	}
	collectEvents := func(request ScanRequest) []scannedEvent {
		iter, err := store.GetIterator(dispatcherID2, request)
		require.NoError(t, err)
		require.NotNil(t, iter)
		positionIter, ok := iter.(EventIteratorWithScanPosition)
		require.True(t, ok)

		events := make([]scannedEvent, 0)
		for {
			rawKV, position, _ := positionIter.NextWithScanPosition()
			if rawKV == nil {
				break
			}
			require.NotEmpty(t, position)
			events = append(events, scannedEvent{
				key:      string(rawKV.Key),
				position: position,
			})
		}
		rowCount, err := iter.Close()
		require.NoError(t, err)
		require.Equal(t, int64(len(events)), rowCount)
		return events
	}

	oldSubStat.resolvedTs.Store(nextCommitTs)
	firstScanEvents := collectEvents(ScanRequest{
		Range: common.DataRange{
			Span:          dispatcherSpan,
			CommitTsStart: txnCommitTs - 1,
			CommitTsEnd:   nextCommitTs,
		},
	})
	require.Len(t, firstScanEvents, 3)
	require.Equal(t, []string{"c-row-1", "c-row-2", "c-next-row"}, []string{
		firstScanEvents[0].key,
		firstScanEvents[1].key,
		firstScanEvents[2].key,
	})
	require.Equal(t, oldSubStat.subID, dispatcherStat.subStat.subID)
	require.Equal(t, newSubStat.subID, dispatcherStat.pendingSubStat.subID)

	newSubStat.resolvedTs.Store(nextCommitTs)
	resumedEvents := collectEvents(ScanRequest{
		Range: common.DataRange{
			Span:          dispatcherSpan,
			CommitTsStart: txnCommitTs,
			CommitTsEnd:   nextCommitTs,
		},
		Cursor: ScanCursor{Position: firstScanEvents[0].position},
	})
	require.Len(t, resumedEvents, 2)
	require.Equal(t, []string{"c-row-2", "c-next-row"}, []string{
		resumedEvents[0].key,
		resumedEvents[1].key,
	})
	require.Equal(t, newSubStat.subID, dispatcherStat.subStat.subID)
	require.Nil(t, dispatcherStat.pendingSubStat)
	require.Equal(t, oldSubStat.subID, dispatcherStat.removingSubStat.subID)
}

func TestWriteToEventStore(t *testing.T) {
	dir := t.TempDir()
	_, storeInt := newEventStoreForTest(dir)
	store := storeInt.(*eventStore)
	defer store.Close(context.Background())

	smallEntryKey := []byte("small-key")
	smallEntryValue := []byte("small-value")
	// A value smaller than the threshold.
	smallEntry := &common.RawKVEntry{
		OpType:   common.OpTypePut,
		StartTs:  200,
		CRTs:     210,
		KeyLen:   uint32(len(smallEntryKey)),
		ValueLen: uint32(len(smallEntryValue)),
		Key:      smallEntryKey,
		Value:    smallEntryValue,
		OldValue: nil,
	}

	largeEntryKey := []byte("large-key")
	largeEntryValue := []byte("large-value")
	// A value larger than the threshold.
	largeEntry := &common.RawKVEntry{
		OpType:   common.OpTypePut,
		StartTs:  200,
		CRTs:     211, // Note: must be different from smallEntry's CRTs to avoid key collision if key is same
		KeyLen:   uint32(len(largeEntryKey)),
		ValueLen: uint32(len(largeEntryValue)) * uint32(store.compressionThreshold/10),
		Key:      []byte(largeEntryKey),
		Value:    bytes.Repeat(largeEntryValue, store.compressionThreshold/10),
		OldValue: nil,
	}
	events := []eventWithCallback{
		{
			subID:   1,
			tableID: 1,
			kvs:     []common.RawKVEntry{*smallEntry, *largeEntry},
			callback: func() {
			},
		},
	}
	var encoder batchEncoder
	defer encoder.close()

	err := store.writeEvents(store.dbs[0], events, &encoder)
	require.NoError(t, err)

	// Read events back and verify.
	iter, err := store.dbs[0].NewIter(&pebble.IterOptions{})
	require.NoError(t, err)
	defer iter.Close()

	var readEntries []*common.RawKVEntry
	decoder, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer decoder.Close()

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		value := iter.Value()

		_, compressionType := DecodeKeyAttributes(key)

		var decodedValue []byte
		if compressionType == CompressionZSTD {
			decodedValue, err = decoder.DecodeAll(value, nil)
			require.NoError(t, err)
		} else {
			require.Equal(t, CompressionNone, compressionType)
			decodedValue = value
		}

		entry := &common.RawKVEntry{}
		err = entry.Decode(decodedValue)
		require.NoError(t, err)
		readEntries = append(readEntries, entry)
	}

	require.Len(t, readEntries, 2)

	// The order of keys might be "large-key" then "small-key" due to lexicographical sorting.
	var foundSmall, foundLarge bool
	for _, entry := range readEntries {
		if bytes.Equal(entry.Key, smallEntry.Key) {
			require.Equal(t, smallEntry, entry)
			foundSmall = true
		} else if bytes.Equal(entry.Key, largeEntry.Key) {
			require.Equal(t, largeEntry, entry)
			foundLarge = true
		}
	}
	require.True(t, foundSmall, "small value entry not found")
	require.True(t, foundLarge, "large value entry not found")
}

func TestWriteToEventStoreZstdCompressionDisabled(t *testing.T) {
	restoreCfg := setZstdCompressionForTest(t, false)
	defer restoreCfg()

	dir := t.TempDir()
	_, storeInt := newEventStoreForTest(dir)
	store := storeInt.(*eventStore)
	defer store.Close(context.Background())

	key := []byte("large-key")
	value := bytes.Repeat([]byte("a"), store.compressionThreshold+1)
	entry := common.RawKVEntry{
		OpType:  common.OpTypePut,
		StartTs: 200,
		CRTs:    210,
		Key:     key,
		Value:   value,
	}
	events := []eventWithCallback{{
		subID:    1,
		tableID:  1,
		kvs:      []common.RawKVEntry{entry},
		callback: func() {},
	}}

	var encoder batchEncoder
	defer encoder.close()

	err := store.writeEvents(store.dbs[0], events, &encoder)
	require.NoError(t, err)

	iter, err := store.dbs[0].NewIter(&pebble.IterOptions{})
	require.NoError(t, err)
	defer iter.Close()

	count := 0
	for iter.First(); iter.Valid(); iter.Next() {
		_, compressionType := DecodeKeyAttributes(iter.Key())
		require.Equal(t, CompressionNone, compressionType)

		readEntry := &common.RawKVEntry{}
		err = readEntry.Decode(iter.Value())
		require.NoError(t, err)
		require.Equal(t, value, readEntry.Value)
		count++
	}
	require.Equal(t, 1, count)
}

func TestValueEncoder(t *testing.T) {
	entry := &common.RawKVEntry{
		OpType: common.OpTypePut, StartTs: 100, CRTs: 200,
		Key: []byte("encode-key"), Value: bytes.Repeat([]byte("value"), 32),
	}
	var encoder valueEncoder
	defer encoder.close()
	expected := entry.Encode()
	require.Equal(t, expected, encoder.encode(entry, false))
	require.Nil(t, encoder.encoder)
	require.Nil(t, encoder.dst)
	raw := &encoder.raw[0]
	compressed := encoder.encode(entry, true)
	require.Same(t, raw, &encoder.raw[0])
	decoder, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer decoder.Close()
	decoded, err := decoder.DecodeAll(compressed, nil)
	require.NoError(t, err)
	require.Equal(t, expected, decoded)
	require.Same(t, &compressed[0], &encoder.encode(entry, true)[0])
}

func wideUpdate(key string, value byte) common.RawKVEntry {
	return common.RawKVEntry{
		OpType: common.OpTypePut, StartTs: 10, CRTs: 20, Key: []byte(key),
		Value: bytes.Repeat([]byte{value}, 144<<10), OldValue: bytes.Repeat([]byte{'o'}, 144<<10),
	}
}

func TestBatchEncoderOrder(t *testing.T) {
	const threshold = 16 << 10
	store := &eventStore{enableZstdCompression: true, compressionThreshold: threshold}
	shared := []common.RawKVEntry{wideUpdate("shared", 's')}
	events := []eventWithCallback{
		{subID: 1, tableID: 2, kvs: []common.RawKVEntry{wideUpdate("dup", 'a'), makeBenchmarkWriteRawKVEntries(threshold)[0]}},
		{subID: 1, tableID: 2, currentResolvedTs: 20, kvs: []common.RawKVEntry{wideUpdate("expired", 'b')}},
		{},
		{subID: 1, tableID: 2, kvs: []common.RawKVEntry{makeBenchmarkWriteRawKVEntries(threshold + 1)[0], wideUpdate("dup", 'c')}},
		{subID: 3, tableID: 4, kvs: shared},
		{subID: 5, tableID: 6, kvs: shared},
	}
	var serial, parallel batchEncoder
	defer serial.close()
	defer parallel.close()
	var want, got pebble.Batch
	// Feed the same batch one row at a time to force the serial path.
	for _, event := range events {
		for i := range event.kvs {
			one := event
			one.kvs = event.kvs[i : i+1]
			require.NoError(t, store.prepareEvents(&want, []eventWithCallback{one}, &serial))
		}
	}
	require.Nil(t, serial.jobs)
	before := testutil.ToFloat64(eventStoreCompressedRowsCount)
	require.NoError(t, store.prepareEvents(&got, events, &parallel))
	require.NotNil(t, parallel.jobs)
	require.Equal(t, before+5, testutil.ToFloat64(eventStoreCompressedRowsCount))
	require.Equal(t, uint32(6), got.Count())
	require.Equal(t, want.Repr(), got.Repr())
	reader := got.Reader()
	for _, expected := range []CompressionType{CompressionZSTD, CompressionNone, CompressionZSTD, CompressionZSTD, CompressionZSTD, CompressionZSTD} {
		_, key, _, ok, err := reader.Next()
		require.NoError(t, err)
		require.True(t, ok)
		_, compression := DecodeKeyAttributes(key)
		require.Equal(t, expected, compression)
		require.False(t, KeyUsesEncryptionLayer(key))
	}
}

func TestBatchEncoderSerialPaths(t *testing.T) {
	store := &eventStore{compressionThreshold: 16 << 10}
	var encoder batchEncoder
	defer encoder.close()
	var batch pebble.Batch
	rows := []common.RawKVEntry{wideUpdate("one", 'a'), wideUpdate("two", 'b')}
	events := []eventWithCallback{{kvs: rows}}
	require.NoError(t, store.prepareEvents(&batch, events, &encoder))
	require.Nil(t, encoder.local.encoder)
	store.enableZstdCompression = true
	events[0].kvs = rows[:1]
	require.NoError(t, store.prepareEvents(&batch, events, &encoder))
	require.NotNil(t, encoder.local.encoder)

	rows[1].Value = bytes.Repeat([]byte{'b'}, 2*maxParallelKVSize)
	events[0].kvs = rows
	require.NoError(t, store.prepareEvents(&batch, events, &encoder))
	require.Nil(t, encoder.jobs)
	require.Nil(t, encoder.local.raw)
	require.Nil(t, encoder.local.dst)
}

func TestBatchEncoderEncryptionOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var encoder batchEncoder
		defer encoder.close()
		var batch pebble.Batch
		var keyspaces []uint32
		spy := &spyEncryptionManager{beforeEncrypt: func(id uint32) error {
			if len(keyspaces) == 0 {
				// The second row must be ready before the first is added.
				synctest.Wait()
				require.Len(t, encoder.results, 1)
				require.Zero(t, batch.Count())
			}
			keyspaces = append(keyspaces, id)
			return nil
		}}
		store := &eventStore{enableZstdCompression: true, compressionThreshold: 16 << 10, encryptionManager: spy}
		events := []eventWithCallback{
			{keyspaceID: 42, kvs: []common.RawKVEntry{wideUpdate("a", 'a')}},
			{keyspaceID: 73, kvs: []common.RawKVEntry{wideUpdate("b", 'b')}},
		}
		require.NoError(t, store.prepareEvents(&batch, events, &encoder))
		require.Equal(t, []uint32{42, 73}, keyspaces)
		decoder, err := zstd.NewReader(nil)
		require.NoError(t, err)
		defer decoder.Close()
		reader := batch.Reader()
		for _, event := range events {
			_, key, value, ok, err := reader.Next()
			require.NoError(t, err)
			require.True(t, ok)
			require.True(t, KeyUsesEncryptionLayer(key))
			_, compression := DecodeKeyAttributes(key)
			require.Equal(t, CompressionZSTD, compression)
			compressed, err := spy.DecryptData(context.Background(), event.keyspaceID, value)
			require.NoError(t, err)
			decoded, err := decoder.DecodeAll(compressed, nil)
			require.NoError(t, err)
			require.Equal(t, event.kvs[0].Encode(), decoded)
		}
	})
}

func TestBatchEncoderFailure(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	require.NoError(t, err)
	defer db.Close()
	var encoder batchEncoder
	defer encoder.close()
	failure := cerrors.ErrDataKeyNotFound.GenWithStackByArgs("unavailable")
	spy := &spyEncryptionManager{beforeEncrypt: func(id uint32) error {
		if id == 2 {
			require.NotNil(t, encoder.pending)
			return failure
		}
		return nil
	}}
	store := &eventStore{enableZstdCompression: true, compressionThreshold: 16 << 10, encryptionManager: spy}
	events := []eventWithCallback{
		{keyspaceID: 1, kvs: []common.RawKVEntry{makeBenchmarkRawKVEntry(0, 20)}},
		{keyspaceID: 2, kvs: []common.RawKVEntry{wideUpdate("a", 'a'), wideUpdate("b", 'b')}},
	}
	require.ErrorIs(t, store.writeEvents(db, events, &encoder), failure)
	require.Nil(t, encoder.pending)
	require.Empty(t, encoder.results)
	iter, err := db.NewIter(nil)
	require.NoError(t, err)
	require.False(t, iter.First())
	require.NoError(t, iter.Close())
	spy.beforeEncrypt = nil
	require.NoError(t, store.writeEvents(db, events, &encoder))
	require.Equal(t, 5, spy.encryptCalls)
}

func TestWriteWorkerCommitAndShutdown(t *testing.T) {
	_, s := newEventStoreForTest(t.TempDir())
	store := s.(*eventStore)
	defer store.Close(context.Background())
	store.enableZstdCompression = true
	rows := []common.RawKVEntry{wideUpdate("dup", 'a'), wideUpdate("dup", 'b')}
	key := EncodeKey(1, 2, &rows[0], CompressionZSTD)
	var order []int
	var values [][]byte
	done := make(chan struct{}, 2)
	for i := range rows {
		store.chs[0].Push(eventWithCallback{
			subID: 1, tableID: 2, kvs: rows[i : i+1],
			callback: func() {
				order = append(order, i)
				if v, closer, err := store.dbs[0].Get(key); err == nil {
					values = append(values, bytes.Clone(v))
					closer.Close()
				}
				done <- struct{}{}
			},
		})
	}
	before := testutil.ToFloat64(eventStoreWriteRequestsCount)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- store.Run(ctx) }()
	for range rows {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("missing callback")
		}
	}
	cancel()
	select {
	case err := <-stopped:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("idle write workers did not stop")
	}
	require.Equal(t, before+1, testutil.ToFloat64(eventStoreWriteRequestsCount))
	require.Equal(t, []int{0, 1}, order)
	require.Len(t, values, 2)
	decoder, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer decoder.Close()
	for _, v := range values {
		decoded, err := decoder.DecodeAll(v, nil)
		require.NoError(t, err)
		require.Equal(t, rows[1].Encode(), decoded)
	}
}

func TestEventStoreCompressionAndIterDecodeBufferReuse(t *testing.T) {
	restoreCfg := setZstdCompressionForTest(t, true)
	defer restoreCfg()

	dir := t.TempDir()
	_, storeInt := newEventStoreForTest(dir)
	store := storeInt.(*eventStore)
	defer store.Close(context.Background())

	const kvCount = 7
	kvs := make([]common.RawKVEntry, 0, kvCount)
	expectedValues := make(map[string][]byte, kvCount)
	for i := 0; i < kvCount; i++ {
		key := fmt.Sprintf("compression-key-%d", i)
		value := bytes.Repeat([]byte{byte('a' + i)}, store.compressionThreshold+16)
		entry := common.RawKVEntry{
			OpType:  common.OpTypePut,
			StartTs: 100 + uint64(i),
			CRTs:    200 + uint64(i),
			Key:     []byte(key),
			Value:   value,
		}
		kvs = append(kvs, entry)
		expectedValues[key] = append([]byte(nil), value...)
	}
	events := []eventWithCallback{{
		subID:    1,
		tableID:  1,
		kvs:      kvs,
		callback: func() {},
	}}

	beforeMetric := testutil.ToFloat64(eventStoreCompressedRowsCount)

	var encoder batchEncoder
	defer encoder.close()
	err := store.writeEvents(store.dbs[0], events, &encoder)
	require.NoError(t, err)
	afterMetric := testutil.ToFloat64(eventStoreCompressedRowsCount)
	require.InDelta(t, float64(len(expectedValues)), afterMetric-beforeMetric, 1e-9)

	innerIter, err := store.dbs[0].NewIter(&pebble.IterOptions{})
	require.NoError(t, err)
	decoder := store.decoderPool.Get().(*zstd.Decoder)
	iter := &eventStoreIter{
		tableSpan: &heartbeatpb.TableSpan{
			TableID:  1,
			StartKey: []byte{},
			EndKey:   []byte{0xFF},
		},
		needCheckSpan: false,
		innerIter:     innerIter,
		decoder:       decoder,
		decoderPool:   store.decoderPool,
	}
	require.True(t, iter.innerIter.First())

	type readRecord struct {
		entry    *common.RawKVEntry
		expected []byte
	}
	records := make(map[string]readRecord)
	for {
		raw, ok := iter.Next()
		if !ok {
			break
		}
		for key, rec := range records {
			require.Equal(t, rec.expected, rec.entry.Value, "value mutated for %s", key)
		}
		keyStr := string(raw.Key)
		expectedVal, ok := expectedValues[keyStr]
		require.True(t, ok, "unexpected key %s", keyStr)
		require.Equal(t, expectedVal, raw.Value)
		records[keyStr] = readRecord{
			entry:    raw,
			expected: append([]byte(nil), raw.Value...),
		}
	}
	require.Len(t, records, len(expectedValues))
	rowCount, err := iter.Close()
	require.NoError(t, err)
	require.Equal(t, int64(len(expectedValues)), rowCount)
}

func TestEventStoreKVEntryCount(t *testing.T) {
	dir := t.TempDir()
	_, storeInt := newEventStoreForTest(dir)
	store := storeInt.(*eventStore)
	defer store.Close(context.Background())

	events := []eventWithCallback{{
		subID:   1,
		tableID: 1,
		kvs: []common.RawKVEntry{
			{OpType: common.OpTypePut, StartTs: 1, CRTs: 2, Key: []byte("insert"), Value: []byte("new")},
			{OpType: common.OpTypePut, StartTs: 3, CRTs: 4, Key: []byte("update"), Value: []byte("new"), OldValue: []byte("old")},
			{OpType: common.OpTypeDelete, StartTs: 5, CRTs: 6, Key: []byte("delete"), OldValue: []byte("old")},
		},
		callback: func() {},
	}}

	entryMetrics := []prometheus.Counter{
		eventStoreKVEntryCount.WithLabelValues("insert"),
		eventStoreKVEntryCount.WithLabelValues("update"),
		eventStoreKVEntryCount.WithLabelValues("delete"),
	}
	before := make([]float64, len(entryMetrics))
	for i, metric := range entryMetrics {
		before[i] = testutil.ToFloat64(metric)
	}

	var encoder batchEncoder
	defer encoder.close()
	require.NoError(t, store.writeEvents(store.dbs[0], events, &encoder))

	for i, metric := range entryMetrics {
		require.Equal(t, before[i]+1, testutil.ToFloat64(metric))
	}
}

func TestEventStoreIterReadsLegacyCompressedValuesWithEncryptionManager(t *testing.T) {
	restoreCfg := setZstdCompressionForTest(t, true)
	defer restoreCfg()

	dir := t.TempDir()
	_, storeInt := newEventStoreForTest(dir)
	store := storeInt.(*eventStore)
	defer store.Close(context.Background())

	entry := common.RawKVEntry{
		OpType:  common.OpTypePut,
		StartTs: 100,
		CRTs:    200,
		Key:     []byte("legacy-compressed"),
		Value:   bytes.Repeat([]byte("value"), store.compressionThreshold),
	}
	events := []eventWithCallback{{
		subID:    1,
		tableID:  1,
		kvs:      []common.RawKVEntry{entry},
		callback: func() {},
	}}

	var encoder batchEncoder
	defer encoder.close()

	err := store.writeEvents(store.dbs[0], events, &encoder)
	require.NoError(t, err)

	innerIter, err := store.dbs[0].NewIter(&pebble.IterOptions{})
	require.NoError(t, err)
	decoder := store.decoderPool.Get().(*zstd.Decoder)
	iter := &eventStoreIter{
		tableSpan: &heartbeatpb.TableSpan{
			TableID:  1,
			StartKey: []byte{},
			EndKey:   []byte{0xFF},
		},
		innerIter:         innerIter,
		decoder:           decoder,
		decoderPool:       store.decoderPool,
		encryptionManager: encryption.NewEncryptionManager(&unencryptedMetaManager{}),
		keyspaceID:        42,
	}
	require.True(t, iter.innerIter.First())

	readEntry, ok := iter.Next()
	require.True(t, ok)
	require.Equal(t, entry.Key, readEntry.Key)
	require.Equal(t, entry.Value, readEntry.Value)

	rowCount, err := iter.Close()
	require.NoError(t, err)
	require.Equal(t, int64(1), rowCount)
}

func TestEventStoreGetIteratorConcurrently(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	_, store := newEventStoreForTest(dir)
	defer store.Close(ctx)

	// 1. Register a dispatcher.
	dispatcherID := common.NewDispatcherID()
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	span := &heartbeatpb.TableSpan{TableID: 1, StartKey: []byte("a"), EndKey: []byte("z")}
	startTs := uint64(100)
	var resolvedTs atomic.Uint64
	resolvedTs.Store(startTs)
	ok := store.RegisterDispatcher(cfID, dispatcherID, span, startTs, func(watermark, latestCommitTs uint64) {
		resolvedTs.Store(watermark)
	}, false, false, false)
	require.True(t, ok)

	// 2. Write some data.
	var events []eventWithCallback
	var lastCommitTs uint64
	for i := 0; i < 10; i++ {
		lastCommitTs = startTs + uint64(i*10) + 5
		entry := &common.RawKVEntry{
			OpType:  common.OpTypePut,
			StartTs: startTs + uint64(i*10),
			CRTs:    lastCommitTs,
			Key:     []byte(fmt.Sprintf("key-%d", i)),
			// Make value large enough to trigger compression.
			Value: bytes.Repeat([]byte("value"), store.(*eventStore).compressionThreshold),
		}
		events = append(events, eventWithCallback{
			subID:    1,
			tableID:  1,
			kvs:      []common.RawKVEntry{*entry},
			callback: func() {},
		})
	}
	var encoder batchEncoder
	defer encoder.close()
	err := store.(*eventStore).writeEvents(store.(*eventStore).dbs[0], events, &encoder)
	require.NoError(t, err)

	// 3. Advance resolved ts for the subscription.
	dispatcherStat := store.(*eventStore).dispatcherMeta.dispatcherStats[dispatcherID]
	require.NotNil(t, dispatcherStat)
	subStat := dispatcherStat.subStat
	require.NotNil(t, subStat)
	subStat.resolvedTs.Store(lastCommitTs + 1)

	// 4. Concurrently get iterators and read data.
	concurrency := 10
	iterations := 100
	var wg sync.WaitGroup
	wg.Add(concurrency)

	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				dataRange := common.DataRange{
					Span:          span,
					CommitTsStart: startTs,
					CommitTsEnd:   lastCommitTs + 1,
				}
				iter := requireEventIterator(t, store, dispatcherID, dataRange)
				require.NotNil(t, iter, "iterator should not be nil")

				var receivedEvents []*common.RawKVEntry
				for {
					ev, ok := iter.Next()
					if !ok {
						break
					}
					receivedEvents = append(receivedEvents, ev)
				}
				require.Len(t, receivedEvents, 10, "should receive 10 events")
				_, err := iter.Close()
				require.NoError(t, err)
			}
		}()
	}
	wg.Wait()
}

func TestEventStoreResumeTokenSupportsRowLevelResume(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	_, storeInt := newEventStoreForTest(dir)
	store := storeInt.(*eventStore)
	defer store.Close(ctx)

	const (
		tableID      int64  = 1
		txnStartTs   uint64 = 120
		txnCommitTs  uint64 = 200
		nextStartTs  uint64 = 130
		nextCommitTs uint64 = 201
	)

	dispatcherID := common.NewDispatcherID()
	cfID := common.NewChangefeedID4Test("default", "test-cf")
	span := &heartbeatpb.TableSpan{TableID: tableID, StartKey: []byte("a"), EndKey: []byte("z")}
	ok := store.RegisterDispatcher(cfID, dispatcherID, span, 100, func(watermark, latestCommitTs uint64) {}, false, false, false)
	require.True(t, ok)

	dispatcherStat := store.dispatcherMeta.dispatcherStats[dispatcherID]
	require.NotNil(t, dispatcherStat)
	subStat := dispatcherStat.subStat
	require.NotNil(t, subStat)

	events := []eventWithCallback{
		{
			subID:   subStat.subID,
			tableID: tableID,
			kvs: []common.RawKVEntry{
				{OpType: common.OpTypePut, StartTs: txnStartTs, CRTs: txnCommitTs, Key: []byte("row-1"), Value: []byte("value-1")},
				{OpType: common.OpTypePut, StartTs: txnStartTs, CRTs: txnCommitTs, Key: []byte("row-2"), Value: []byte("value-2")},
				{OpType: common.OpTypePut, StartTs: nextStartTs, CRTs: nextCommitTs, Key: []byte("next-row"), Value: []byte("value-3")},
			},
			callback: func() {},
		},
	}
	var encoder batchEncoder
	defer encoder.close()
	err := store.writeEvents(store.dbs[subStat.dbIndex], events, &encoder)
	require.NoError(t, err)
	subStat.resolvedTs.Store(nextCommitTs)

	type scannedEvent struct {
		key      string
		position ScanPosition
	}
	collectEvents := func(request ScanRequest) []scannedEvent {
		iter, err := store.GetIterator(dispatcherID, request)
		require.NoError(t, err)
		if iter == nil {
			return nil
		}
		positionIter, ok := iter.(EventIteratorWithScanPosition)
		require.True(t, ok)

		events := make([]scannedEvent, 0)
		for {
			rawKV, position, _ := positionIter.NextWithScanPosition()
			if rawKV == nil {
				break
			}
			require.NotEmpty(t, position)
			events = append(events, scannedEvent{
				key:      string(rawKV.Key),
				position: position,
			})
		}
		rowCount, err := iter.Close()
		require.NoError(t, err)
		require.Equal(t, int64(len(events)), rowCount)
		return events
	}

	fullRange := ScanRequest{
		Range: common.DataRange{
			Span:          span,
			CommitTsStart: txnCommitTs - 1,
			CommitTsEnd:   nextCommitTs,
		},
	}
	fullEvents := collectEvents(fullRange)
	require.Len(t, fullEvents, 3)
	require.Equal(t, []string{"row-1", "row-2", "next-row"}, []string{
		fullEvents[0].key,
		fullEvents[1].key,
		fullEvents[2].key,
	})

	resumeAfterTxnStart := ScanRequest{
		Range: common.DataRange{
			Span:          span,
			CommitTsStart: txnCommitTs,
			CommitTsEnd:   nextCommitTs,
		},
		Cursor: ScanCursor{TxnStartTs: txnStartTs},
	}
	// Cursor.TxnStartTs can resume after a txn start-ts, but it cannot
	// identify a specific row inside the same txn. Once set to txnStartTs, all
	// rows in that txn are skipped, including row-2.
	txnLevelEvents := collectEvents(resumeAfterTxnStart)
	require.Len(t, txnLevelEvents, 1)
	require.Equal(t, []string{"next-row"}, []string{txnLevelEvents[0].key})

	resumeAfterRow1 := ScanRequest{
		Range: common.DataRange{
			Span:          span,
			CommitTsStart: txnCommitTs,
			CommitTsEnd:   nextCommitTs,
		},
		Cursor: ScanCursor{Position: fullEvents[0].position},
	}
	rowLevelEvents := collectEvents(resumeAfterRow1)
	require.Len(t, rowLevelEvents, 2)
	require.Equal(t, []string{"row-2", "next-row"}, []string{
		rowLevelEvents[0].key,
		rowLevelEvents[1].key,
	})
}

func TestEventWithCallbackSizerUsesCurrentKVBytes(t *testing.T) {
	event := eventWithCallback{
		kvs: []common.RawKVEntry{{
			Key:         []byte("key"),
			Value:       []byte("value"),
			OldValue:    []byte("old"),
			KeyLen:      1,
			ValueLen:    1,
			OldValueLen: 1,
		}},
	}

	require.Equal(t, len("key")+len("value")+len("old"), eventWithCallbackSizer(event))
}

func TestEventStoreIter_NextWithFiltering(t *testing.T) {
	t.Parallel()

	// Define a set of reusable events for different test cases.
	// The span for the iterator will be [keyB, keyD).
	// Filtered events (outside the span)
	filteredInsert := &common.RawKVEntry{OpType: common.OpTypePut, Key: []byte("keyA1"), Value: []byte("valA1"), StartTs: 300, CRTs: 301}
	filteredDelete := &common.RawKVEntry{OpType: common.OpTypeDelete, Key: []byte("keyA2"), OldValue: []byte("valA2"), StartTs: 302, CRTs: 303}
	filteredUpdate := &common.RawKVEntry{OpType: common.OpTypePut, Key: []byte("keyA3"), Value: []byte("valA3"), OldValue: []byte("oldValA3"), StartTs: 304, CRTs: 305}
	filteredAtEnd := &common.RawKVEntry{OpType: common.OpTypePut, Key: []byte("keyD"), Value: []byte("valD"), StartTs: 310, CRTs: 311}

	// Kept events (inside the span)
	keptInsert := &common.RawKVEntry{OpType: common.OpTypePut, Key: []byte("keyB1"), Value: []byte("valB1"), StartTs: 400, CRTs: 401}
	keptDelete := &common.RawKVEntry{OpType: common.OpTypeDelete, Key: []byte("keyB2"), OldValue: []byte("valB2"), StartTs: 402, CRTs: 403}
	keptUpdate := &common.RawKVEntry{OpType: common.OpTypePut, Key: []byte("keyB3"), Value: []byte("valB3"), OldValue: []byte("oldValB3"), StartTs: 404, CRTs: 405}

	testCases := []struct {
		name           string
		allEvents      []*common.RawKVEntry
		expectedEvents []*common.RawKVEntry
	}{
		{
			name:           "FilteredInsert-then-KeptDelete",
			allEvents:      []*common.RawKVEntry{filteredInsert, keptDelete},
			expectedEvents: []*common.RawKVEntry{keptDelete},
		},
		{
			name:           "FilteredDelete-then-KeptInsert",
			allEvents:      []*common.RawKVEntry{filteredDelete, keptInsert},
			expectedEvents: []*common.RawKVEntry{keptInsert},
		},
		{
			name:           "FilteredUpdate-then-KeptInsert",
			allEvents:      []*common.RawKVEntry{filteredUpdate, keptInsert},
			expectedEvents: []*common.RawKVEntry{keptInsert},
		},
		{
			name:           "FilteredUpdate-then-KeptDelete",
			allEvents:      []*common.RawKVEntry{filteredUpdate, keptDelete},
			expectedEvents: []*common.RawKVEntry{keptDelete},
		},
		{
			name:           "KeptInsert-then-FilteredAtEnd",
			allEvents:      []*common.RawKVEntry{keptInsert, filteredAtEnd},
			expectedEvents: []*common.RawKVEntry{keptInsert},
		},
		{
			name:           "MultipleFiltered-then-KeptUpdate",
			allEvents:      []*common.RawKVEntry{filteredInsert, filteredDelete, keptUpdate},
			expectedEvents: []*common.RawKVEntry{keptUpdate},
		},
	}

	var subID uint64 = 1
	var tableID int64 = 42
	iteratorSpan := &heartbeatpb.TableSpan{
		TableID:  tableID,
		StartKey: common.ToComparableKey([]byte("keyB")),
		EndKey:   common.ToComparableKey([]byte("keyD")),
	}

	// This test now focuses on a single, more comprehensive scenario.
	for _, tc := range testCases {
		dir := t.TempDir()
		db, err := pebble.Open(dir, &pebble.Options{})
		require.NoError(t, err)
		t.Run(tc.name, func(t *testing.T) {
			// Write test data
			batch := db.NewBatch()
			for _, event := range tc.allEvents {
				key := EncodeKey(subID, tableID, event, CompressionNone)
				value := event.Encode()
				require.NoError(t, batch.Set(key, value, pebble.NoSync))
			}
			require.NoError(t, batch.Commit(pebble.NoSync))

			// Create iterator with a wider range to ensure it sees all keys,
			// so we can test the internal filtering logic.
			start := encodeTxnCommitTsBoundaryKey(subID, tableID, 0)
			end := encodeTxnCommitTsBoundaryKey(subID, tableID, 500)
			innerIter, err := db.NewIter(&pebble.IterOptions{
				LowerBound: start,
				UpperBound: end,
			})
			require.NoError(t, err)
			_ = innerIter.First()

			decoder, err := zstd.NewReader(nil)
			require.NoError(t, err)

			iter := &eventStoreIter{
				tableSpan:     iteratorSpan,
				needCheckSpan: true, // Enable span checking logic
				innerIter:     innerIter,
				decoder:       decoder,
				decoderPool:   nil, // Not needed for this test
			}

			// Collect results
			var results []*common.RawKVEntry
			for {
				rawKV, _ := iter.Next()
				if rawKV == nil {
					break
				}
				// Make a copy to verify against later, as the original pointer's content might be overwritten if reused.
				kvCopy := *rawKV
				results = append(results, &kvCopy)
			}
			require.NoError(t, iter.innerIter.Close())

			// Verify results
			require.Len(t, results, len(tc.expectedEvents), "Should only read events within the span")

			for i, res := range results {
				// Check content correctness
				require.True(t, bytes.Equal(tc.expectedEvents[i].Key, res.Key))
				require.True(t, bytes.Equal(tc.expectedEvents[i].Value, res.Value))
				require.True(t, bytes.Equal(tc.expectedEvents[i].OldValue, res.OldValue))
				require.Equal(t, tc.expectedEvents[i].OpType, res.OpType)
				require.Equal(t, tc.expectedEvents[i].StartTs, res.StartTs)
				require.Equal(t, tc.expectedEvents[i].CRTs, res.CRTs)
			}
		})
		require.NoError(t, db.Close())
		require.NoError(t, os.RemoveAll(dir))
	}
}
