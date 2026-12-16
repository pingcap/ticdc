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
	"context"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
)

func TestSchemaStoreGCKeeperStopsRefreshingTombstoneKeyspace(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("keyspace state is only available in next-gen mode")
	}

	originalConfig := config.GetGlobalServerConfig()
	cfg := originalConfig.Clone()
	cfg.EnableLegacySafePoint = true
	config.StoreGlobalServerConfig(cfg)
	defer config.StoreGlobalServerConfig(originalConfig)

	testCases := []struct {
		name              string
		refreshErr        error
		keyspaceState     keyspacepb.KeyspaceState
		loadErr           error
		shouldContinue    bool
		expectedLoadCalls int
	}{
		{
			name:           "successful refresh",
			keyspaceState:  keyspacepb.KeyspaceState_ENABLED,
			shouldContinue: true,
		},
		{
			name:              "tombstone keyspace",
			refreshErr:        errors.New("cannot update keyspace that's TOMBSTONE"),
			keyspaceState:     keyspacepb.KeyspaceState_TOMBSTONE,
			shouldContinue:    false,
			expectedLoadCalls: 1,
		},
		{
			name:              "enabled keyspace",
			refreshErr:        errors.New("temporary safepoint refresh failure"),
			keyspaceState:     keyspacepb.KeyspaceState_ENABLED,
			shouldContinue:    true,
			expectedLoadCalls: 1,
		},
		{
			name:              "keyspace state lookup failure",
			refreshErr:        errors.New("temporary safepoint refresh failure"),
			loadErr:           errors.New("temporary keyspace state lookup failure"),
			shouldContinue:    true,
			expectedLoadCalls: 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pdCli := &mockSchemaStorePDClient{
				MockPDClient: &gc.MockPDClient{
					SetServiceSafePointV2Func: func(
						context.Context, uint32, string, int64, uint64,
					) (uint64, error) {
						return 100, tc.refreshErr
					},
				},
				keyspaceMeta: &keyspacepb.KeyspaceMeta{State: tc.keyspaceState},
				loadErr:      tc.loadErr,
			}
			keeper := newSchemaStoreGCKeeper(pdCli, common.KeyspaceMeta{ID: 42, Name: "test-keyspace"})

			require.Equal(t, tc.shouldContinue, keeper.refreshSafepoint(context.Background(), 100))
			require.Equal(t, tc.expectedLoadCalls, pdCli.loadCalls)
		})
	}
}

type mockSchemaStorePDClient struct {
	*gc.MockPDClient
	keyspaceMeta *keyspacepb.KeyspaceMeta
	loadErr      error
	loadCalls    int
}

func (m *mockSchemaStorePDClient) LoadKeyspaceByID(
	context.Context, uint32,
) (*keyspacepb.KeyspaceMeta, error) {
	m.loadCalls++
	return m.keyspaceMeta, m.loadErr
}

func TestSchemaStoreGCKeeperLifecycle(t *testing.T) {
	originalConfig := config.GetGlobalServerConfig()
	cfg := originalConfig.Clone()
	cfg.AdvertiseAddr = "127.0.0.1:8300"
	cfg.EnableLegacySafePoint = false
	config.StoreGlobalServerConfig(cfg)
	defer config.StoreGlobalServerConfig(originalConfig)

	pdCli, state := newMockGCServiceClientForSchemaStoreGC(t)
	keeper := newSchemaStoreGCKeeper(pdCli, common.DefaultKeyspace)
	serviceID := keeper.serviceID()

	require.Contains(t, serviceID, "node_127_0_0_1_8300")
	other := newSchemaStoreGCKeeper(pdCli, common.DefaultKeyspace)
	require.NotEqual(t, serviceID, other.serviceID())

	ctx := context.Background()
	require.NoError(t, keeper.initialize(ctx, 100))
	assertSchemaStoreBarrierTS(t, state, serviceID, 100)

	require.NoError(t, keeper.refresh(ctx, 130))
	assertSchemaStoreBarrierTS(t, state, serviceID, 130)

	require.NoError(t, keeper.close(ctx))
	if kerneltype.IsClassic() {
		require.Equal(t, uint64(math.MaxUint64), state.serviceSafePoint[serviceID])
		return
	}
	if config.GetGlobalServerConfig().EnableLegacySafePoint {
		_, ok := state.legacyServiceSafePoint[serviceID]
		require.False(t, ok)
		return
	}
	_, ok := state.gcBarriers[serviceID]
	require.False(t, ok)
}

func TestCloseSchemaStoreGCKeeperUsesFreshContext(t *testing.T) {
	originalConfig := config.GetGlobalServerConfig()
	cfg := originalConfig.Clone()
	cfg.AdvertiseAddr = "127.0.0.1:8300"
	cfg.EnableLegacySafePoint = false
	config.StoreGlobalServerConfig(cfg)
	defer config.StoreGlobalServerConfig(originalConfig)

	pdCli, state := newMockGCServiceClientForSchemaStoreGC(t)
	keeper := newSchemaStoreGCKeeper(pdCli, common.DefaultKeyspace)
	serviceID := keeper.serviceID()

	ctx := context.Background()
	require.NoError(t, keeper.initialize(ctx, 100))
	assertSchemaStoreBarrierTS(t, state, serviceID, 100)

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, keeper.close(canceledCtx), context.Canceled)

	store := &schemaStore{ctx: canceledCtx, cancel: cancel, keyspaceSchemaStoreMap: map[uint32]*keyspaceSchemaStore{
		common.DefaultKeyspace.ID: {gcKeeper: keeper},
	}}
	require.NoError(t, store.Close(canceledCtx))
	if kerneltype.IsClassic() {
		require.Equal(t, uint64(math.MaxUint64), state.serviceSafePoint[serviceID])
		return
	}
	if config.GetGlobalServerConfig().EnableLegacySafePoint {
		_, ok := state.legacyServiceSafePoint[serviceID]
		require.False(t, ok)
		return
	}
	_, ok := state.gcBarriers[serviceID]
	require.False(t, ok)
}

func TestSchemaStoreCloseSharesKeeperDeletionBudget(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("only Next-Gen has multiple keyspaces")
	}
	original := config.GetGlobalServerConfig()
	cfg := original.Clone()
	cfg.EnableLegacySafePoint = true
	config.StoreGlobalServerConfig(cfg)
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	synctest.Test(t, func(t *testing.T) {
		client, _ := newMockGCServiceClientForSchemaStoreGC(t)
		client.DeleteServiceSafePointV2Func = func(ctx context.Context, id uint32, service string) (uint64, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		}
		ctx, cancel := context.WithCancel(t.Context())
		store := &schemaStore{ctx: ctx, cancel: cancel, keyspaceSchemaStoreMap: make(map[uint32]*keyspaceSchemaStore)}
		for id := range uint32(3) {
			child, stop := context.WithCancel(t.Context())
			store.keyspaceSchemaStoreMap[id] = &keyspaceSchemaStore{
				ctx: child, cancel: stop, gcKeeper: newSchemaStoreGCKeeper(client, common.KeyspaceMeta{ID: id}),
			}
		}
		start := time.Now()
		require.NoError(t, store.Close(ctx))
		require.Equal(t, schemaStoreGCDeleteTimeout, time.Since(start))
		for _, child := range store.keyspaceSchemaStoreMap {
			require.ErrorIs(t, child.ctx.Err(), context.Canceled)
		}
	})
}

func TestNextGenKeeperSurvivesDelayedDelete(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("next-gen only")
	}
	original := config.GetGlobalServerConfig()
	cfg := original.Clone()
	cfg.EnableLegacySafePoint = true
	config.StoreGlobalServerConfig(cfg)
	t.Cleanup(func() { config.StoreGlobalServerConfig(original) })
	client, state := newMockGCServiceClientForSchemaStoreGC(t)
	meta := common.KeyspaceMeta{ID: 42, Name: "test"}
	old := newSchemaStoreGCKeeper(client, meta)
	require.NoError(t, old.initialize(t.Context(), 200))
	store := &schemaStore{pdCli: client}
	deleteKeeper := client.DeleteServiceSafePointV2Func
	var delayedID string
	client.DeleteServiceSafePointV2Func = func(_ context.Context, _ uint32, id string) (uint64, error) {
		delayedID = id
		return 0, context.DeadlineExceeded
	}
	closeSchemaStoreGCKeeper(t.Context(), old)
	require.Equal(t, old.serviceID(), delayedID)

	keeper := newSchemaStoreGCKeeper(client, meta)
	ts, err := store.acquireInitialGCSafePoint(t.Context(), meta, keeper)
	require.NoError(t, err)
	require.Equal(t, state.txnSafePoint, ts)
	require.NotEqual(t, old.serviceID(), keeper.serviceID())
	require.Len(t, state.legacyServiceSafePoint, 2)

	// PD applies the timed-out request after the new barrier is installed.
	_, err = deleteKeeper(t.Context(), meta.ID, delayedID)
	require.NoError(t, err)
	require.Equal(t, map[string]uint64{keeper.serviceID(): ts}, state.legacyServiceSafePoint)
}

func TestClassicKeeperSurvivesDelayedDelete(t *testing.T) {
	if !kerneltype.IsClassic() {
		t.Skip("classic only")
	}
	client, state := newMockGCServiceClientForSchemaStoreGC(t)
	old := newSchemaStoreGCKeeper(client, common.DefaultKeyspace)
	require.NoError(t, old.initialize(t.Context(), 100))
	state.serviceSafePoint["ticdc-default-changefeed"] = 200
	update := client.UpdateServiceGCSafePointFunc
	var delayedID string
	client.UpdateServiceGCSafePointFunc = func(ctx context.Context, id string, ttl int64, ts uint64) (uint64, error) {
		if ttl == 0 && ts == math.MaxUint64 {
			delayedID = id
			return 0, context.DeadlineExceeded
		}
		return update(ctx, id, ttl, ts)
	}
	require.ErrorIs(t, old.close(t.Context()), context.DeadlineExceeded)
	require.Equal(t, old.serviceID(), delayedID)

	// Restart at the same address while PD still protects the old snapshot.
	store := &schemaStore{pdCli: client}
	keeper := newSchemaStoreGCKeeper(client, common.DefaultKeyspace)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	ts, err := store.acquireInitialGCSafePoint(ctx, common.DefaultKeyspace, keeper)
	require.NoError(t, err)
	require.EqualValues(t, 100, ts)
	require.Equal(t, old.serviceID(), delayedID)
	require.Equal(t, ts, state.serviceSafePoint[keeper.serviceID()])

	// PD applies the old deletion after the new keeper is installed.
	_, err = update(ctx, delayedID, 0, math.MaxUint64)
	require.NoError(t, err)
	require.Equal(t, ts, minSchemaStoreServiceSafePoint(state))
	require.NoError(t, keeper.refresh(ctx, 130))
	require.EqualValues(t, 130, minSchemaStoreServiceSafePoint(state))
}

func TestSanitizeSchemaStoreNodeID(t *testing.T) {
	testCases := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "empty string",
			input:    "",
			expected: "unknown",
		},
		{
			name:     "whitespace only",
			input:    "   ",
			expected: "unknown",
		},
		{
			name:     "advertise address",
			input:    "127.0.0.1:8300",
			expected: "127_0_0_1_8300",
		},
		{
			name:     "path like value",
			input:    "node/a:b",
			expected: "node_a_b",
		},
		{
			name:     "keep allowed characters",
			input:    "node-1_abcXYZ",
			expected: "node-1_abcXYZ",
		},
		{
			name:     "trim surrounding spaces",
			input:    "  node-1  ",
			expected: "node-1",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.expected, sanitizeSchemaStoreNodeID(tc.input))
		})
	}
}

func assertSchemaStoreBarrierTS(t *testing.T, state *schemaStoreGCMockState, serviceID string, expected uint64) {
	t.Helper()
	if kerneltype.IsClassic() {
		require.Equal(t, expected, state.serviceSafePoint[serviceID])
		return
	}
	if config.GetGlobalServerConfig().EnableLegacySafePoint {
		require.Equal(t, expected, state.legacyServiceSafePoint[serviceID])
		return
	}
	require.Equal(t, expected, state.gcBarriers[serviceID])
}

func minSchemaStoreServiceSafePoint(state *schemaStoreGCMockState) uint64 {
	minSafePoint := uint64(math.MaxUint64)
	for _, ts := range state.serviceSafePoint {
		if ts < minSafePoint {
			minSafePoint = ts
		}
	}
	return minSafePoint
}

type schemaStoreGCMockState struct {
	serviceSafePoint       map[string]uint64
	legacyServiceSafePoint map[string]uint64
	gcBarriers             map[string]uint64
	txnSafePoint           uint64
}

func newMockGCServiceClientForSchemaStoreGC(t *testing.T) (*gc.MockPDClient, *schemaStoreGCMockState) {
	t.Helper()

	state := &schemaStoreGCMockState{
		serviceSafePoint:       make(map[string]uint64),
		legacyServiceSafePoint: make(map[string]uint64),
		gcBarriers:             make(map[string]uint64),
		txnSafePoint:           100,
	}
	gcStatesCli := &mockSchemaStoreGCStatesClient{state: state}
	pdCli := &gc.MockPDClient{
		UpdateServiceGCSafePointFunc: func(ctx context.Context, serviceID string, ttl int64, safePoint uint64) (uint64, error) {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			minSafePoint := uint64(math.MaxUint64)
			for _, ts := range state.serviceSafePoint {
				if ts < minSafePoint {
					minSafePoint = ts
				}
			}
			if len(state.serviceSafePoint) != 0 && safePoint < minSafePoint {
				return minSafePoint, nil
			}
			state.serviceSafePoint[serviceID] = safePoint
			return min(minSafePoint, safePoint), nil
		},
		GetGCStatesClientFunc: func(keyspaceID uint32) pdgc.GCStatesClient {
			return gcStatesCli
		},
		GetMinServiceSafePointV2Func: func(ctx context.Context, keyspaceID uint32) (uint64, error) {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			return state.txnSafePoint, nil
		},
		SetServiceSafePointV2Func: func(
			ctx context.Context, keyspaceID uint32, serviceID string, ttl int64, safePoint uint64,
		) (uint64, error) {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			state.legacyServiceSafePoint[serviceID] = safePoint
			return state.txnSafePoint, nil
		},
		DeleteServiceSafePointV2Func: func(ctx context.Context, keyspaceID uint32, serviceID string) (uint64, error) {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			delete(state.legacyServiceSafePoint, serviceID)
			return state.txnSafePoint, nil
		},
	}

	return pdCli, state
}

type mockSchemaStoreGCStatesClient struct {
	state *schemaStoreGCMockState
}

func (m *mockSchemaStoreGCStatesClient) SetGCBarrier(
	ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration,
) (*pdgc.GCBarrierInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if barrierTS < m.state.txnSafePoint {
		return nil, errors.New("ErrGCBarrierTSBehindTxnSafePoint")
	}
	m.state.gcBarriers[barrierID] = barrierTS
	return pdgc.NewGCBarrierInfo(barrierID, barrierTS, ttl, time.Now()), nil
}

func (m *mockSchemaStoreGCStatesClient) DeleteGCBarrier(
	ctx context.Context, barrierID string,
) (*pdgc.GCBarrierInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	barrierTS, ok := m.state.gcBarriers[barrierID]
	if !ok {
		return nil, nil
	}
	delete(m.state.gcBarriers, barrierID)
	return pdgc.NewGCBarrierInfo(barrierID, barrierTS, 0, time.Now()), nil
}

func (m *mockSchemaStoreGCStatesClient) GetGCState(ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
	if err := ctx.Err(); err != nil {
		return pdgc.GCState{}, err
	}
	gcBarriers := make([]*pdgc.GCBarrierInfo, 0, len(m.state.gcBarriers))
	for id, ts := range m.state.gcBarriers {
		gcBarriers = append(gcBarriers, pdgc.NewGCBarrierInfo(id, ts, 0, time.Now()))
	}
	return pdgc.NewGCStateWithGCBarriers(0, m.state.txnSafePoint, 0, gcBarriers), nil
}

func (m *mockSchemaStoreGCStatesClient) SetGlobalGCBarrier(
	ctx context.Context, barrierID string, barrierTS uint64, ttl time.Duration,
) (*pdgc.GlobalGCBarrierInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return pdgc.NewGlobalGCBarrierInfo(barrierID, barrierTS, ttl, time.Now()), nil
}

func (m *mockSchemaStoreGCStatesClient) DeleteGlobalGCBarrier(
	ctx context.Context, barrierID string,
) (*pdgc.GlobalGCBarrierInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, nil
}

func (m *mockSchemaStoreGCStatesClient) GetAllKeyspacesGCStates(
	ctx context.Context, opts ...pdgc.GCStatesAPIOption,
) (pdgc.ClusterGCStates, error) {
	gcState, err := m.GetGCState(ctx, opts...)
	if err != nil {
		return pdgc.ClusterGCStates{}, err
	}
	return pdgc.NewClusterGCStatesWithoutGlobalGCBarriers(map[uint32]pdgc.GCState{
		0: gcState,
	}), nil
}
