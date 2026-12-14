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

//go:build nextgen
// +build nextgen

package gc

import (
	"context"
	stderrors "errors"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	cerrors "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/constants"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func setEnableLegacySafePointForTest(t *testing.T, enable bool) {
	t.Helper()

	original := config.GetGlobalServerConfig()
	cfg := original.Clone()
	cfg.EnableLegacySafePoint = enable
	config.StoreGlobalServerConfig(cfg)

	t.Cleanup(func() {
		config.StoreGlobalServerConfig(original)
	})
}

func TestTryUpdateKeyspaceGCBarrierDoesNotReturnSnapshotLost(t *testing.T) {
	setEnableLegacySafePointForTest(t, false)
	appcontext.SetService(appcontext.DefaultPDClock, pdutil.NewClock4Test())

	keyspaceID := uint32(1)
	keyspaceName := "test"
	checkpointTs := common.Ts(100)
	txnSafePoint := uint64(200)

	pdCliForGCStates := &mockPdClientForServiceGCSafePoint{
		serviceSafePoint: make(map[string]uint64),
		gcBarriers:       make(map[string]uint64),
		txnSafePoint:     txnSafePoint,
	}
	gcStatesClient := &mockGCStatesClient{
		keyspaceID: keyspaceID,
		parent:     pdCliForGCStates,
	}
	pdClient := &MockPDClient{
		GetGCStatesClientFunc: func(id uint32) pdgc.GCStatesClient {
			require.Equal(t, keyspaceID, id)
			return gcStatesClient
		},
		UpdateServiceGCSafePointFunc: func(ctx context.Context, serviceID string, ttl int64, safePoint uint64) (uint64, error) {
			return 0, stderrors.New("not used")
		},
	}

	m := NewManager("test-service", pdClient)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	protected, err := m.TryUpdateKeyspaceGCBarrier(ctx, keyspaceID, []common.KeyspaceMeta{{ID: keyspaceID, Name: keyspaceName}}, checkpointTs)
	require.NoError(t, err)
	require.False(t, protected)

	cfID := common.NewChangeFeedIDWithName("test-changefeed", keyspaceName)
	err = m.CheckStaleCheckpointTs(keyspaceID, cfID, checkpointTs)
	require.Error(t, err)
	errCode, ok := cerrors.RFCCode(err)
	require.True(t, ok)
	require.Equal(t, cerrors.ErrSnapshotLostByGC.RFCCode(), errCode)
}

func TestTryUpdateKeyspaceGCBarrierUsesServiceSafePointV2WhenEnabled(t *testing.T) {
	setEnableLegacySafePointForTest(t, true)
	appcontext.SetService(appcontext.DefaultPDClock, pdutil.NewClock4Test())

	keyspaceID := uint32(1)
	keyspaceName := "test"
	checkpointTs := common.Ts(100)

	setServiceSafePointV2Calls := 0
	getMinServiceSafePointV2Calls := 0
	var manager *gcManager
	pdClient := &MockPDClient{
		GetGCStatesClientFunc: func(id uint32) pdgc.GCStatesClient {
			require.FailNow(t, "GetGCStatesClient should not be called when service safe point v2 is enabled")
			return nil
		},
		GetMinServiceSafePointV2Func: func(ctx context.Context, id uint32) (uint64, error) {
			getMinServiceSafePointV2Calls++
			require.Equal(t, keyspaceID, id)
			return uint64(checkpointTs), nil
		},
		SetServiceSafePointV2Func: func(
			ctx context.Context, id uint32, serviceID string, ttl int64, safePoint uint64,
		) (uint64, error) {
			setServiceSafePointV2Calls++
			require.Equal(t, keyspaceID, id)
			require.Equal(t, "test-service-keyspace-1", serviceID)
			require.Equal(t, manager.gcTTL, ttl)
			require.Equal(t, uint64(checkpointTs), safePoint)
			return safePoint, nil
		},
	}

	manager = NewManager("test-service", pdClient).(*gcManager)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	protected, err := manager.TryUpdateKeyspaceGCBarrier(ctx, keyspaceID, []common.KeyspaceMeta{{ID: keyspaceID, Name: keyspaceName}}, checkpointTs)
	require.NoError(t, err)
	require.True(t, protected)
	require.Equal(t, 1, setServiceSafePointV2Calls)
	require.Equal(t, 1, getMinServiceSafePointV2Calls)

	barrierInfo, ok := manager.keyspaceGCBarrierInfoMap.Load(keyspaceID)
	require.True(t, ok)
	require.Equal(t, &keyspaceGCBarrierInfo{
		lastSafePointTs: uint64(checkpointTs),
		isTiCDCBlockGC:  true,
	}, barrierInfo)
}

func TestEnsureChangefeedStartTsSafetyUsesServiceSafePointV2WhenEnabled(t *testing.T) {
	setEnableLegacySafePointForTest(t, true)

	const (
		keyspaceID = uint32(1)
		startTs    = uint64(99)
	)
	changefeedID := common.NewChangeFeedIDWithName("test-changefeed", "default")

	testCases := []struct {
		name         string
		minSafePoint uint64
		expectedErr  string
	}{
		{
			name:         "reject start ts behind minimum safe point",
			minSafePoint: 200,
			expectedErr: "[CDC:ErrStartTsBeforeGC]fail to create or maintain changefeed " +
				"because start-ts 99 is earlier than or equal to GC safepoint at 200",
		},
		{
			name:         "accept start ts bigger than the minimum safe point",
			minSafePoint: startTs - 1,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pdClient := &MockPDClient{
				GetGCStatesClientFunc: func(id uint32) pdgc.GCStatesClient {
					require.FailNow(t, "GetGCStatesClient should not be called when service safe point v2 is enabled")
					return nil
				},
				SetServiceSafePointV2Func: func(
					ctx context.Context, id uint32, serviceID string, ttl int64, safePoint uint64,
				) (uint64, error) {
					require.Equal(t, keyspaceID, id)
					require.Equal(t, "test-service-default_test-changefeed", serviceID)
					require.Equal(t, int64(60), ttl)
					require.Equal(t, startTs, safePoint)
					return tc.minSafePoint, nil
				},
			}

			err := EnsureChangefeedStartTsSafety(
				context.Background(), pdClient, "test-service-", keyspaceID, changefeedID, 60, startTs)
			if tc.expectedErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.expectedErr)
		})
	}
}

func TestTryUpdateKeyspaceGCBarrierDoesNotUseServiceSafePointV2WhenDisabled(t *testing.T) {
	setEnableLegacySafePointForTest(t, false)
	appcontext.SetService(appcontext.DefaultPDClock, pdutil.NewClock4Test())

	keyspaceID := uint32(1)
	keyspaceName := "test"
	checkpointTs := common.Ts(100)

	pdClient := &MockPDClient{
		GetGCStatesClientFunc: func(id uint32) pdgc.GCStatesClient {
			require.Equal(t, keyspaceID, id)
			return unsupportedGCStatesClient{}
		},
		SetServiceSafePointV2Func: func(
			ctx context.Context, id uint32, serviceID string, ttl int64, safePoint uint64,
		) (uint64, error) {
			require.FailNow(t, "SetServiceSafePointV2 should not be called when service safe point v2 is disabled")
			return 0, nil
		},
	}

	manager := NewManager("test-service", pdClient).(*gcManager)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	protected, err := manager.TryUpdateKeyspaceGCBarrier(ctx, keyspaceID, []common.KeyspaceMeta{{ID: keyspaceID, Name: keyspaceName}}, checkpointTs)
	require.False(t, protected)
	require.Error(t, err)
	errCode, ok := cerrors.RFCCode(err)
	require.True(t, ok)
	require.Equal(t, cerrors.ErrUpdateGCBarrierFailed.RFCCode(), errCode)
}

type renewingGCStatesClient struct {
	pdgc.GCStatesClient
	get func(...pdgc.GCStatesAPIOption) pdgc.GCState
	set func(string, uint64, time.Duration)
}

func (c renewingGCStatesClient) GetGCState(_ context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
	return c.get(opts...), nil
}

func (c renewingGCStatesClient) SetGCBarrier(_ context.Context, id string, ts uint64, ttl time.Duration) (*pdgc.GCBarrierInfo, error) {
	c.set(id, ts, ttl)
	return pdgc.NewGCBarrierInfo(id, ts, ttl, time.Now()), nil
}

func TestRenewSharedGCBarrierKeepsConfirmedTimestamp(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		name := "native"
		if legacy {
			name = "legacy"
		}
		t.Run(name, func(t *testing.T) {
			setEnableLegacySafePointForTest(t, legacy)
			const serviceID = "test-service"
			const ttl = 60
			const barrierTS = 99
			pdBarriers := []*pdgc.GCBarrierInfo{
				pdgc.NewGCBarrierInfo("other-service", 80, time.Second, time.Now()),
				pdgc.NewGCBarrierInfo(serviceID, barrierTS, time.Second, time.Now()),
			}
			setCalls := 0
			set := func(id string, ts uint64, actualTTL time.Duration) {
				require.Equal(t, serviceID, id)
				require.EqualValues(t, barrierTS, ts)
				require.Equal(t, ttl*time.Second, actualTTL)
				setCalls++
			}
			pdClient := &MockPDClient{
				GetGCStatesClientFunc: func(id uint32) pdgc.GCStatesClient {
					require.EqualValues(t, constants.NullKeyspaceID, id)
					return renewingGCStatesClient{
						get: func(opts ...pdgc.GCStatesAPIOption) pdgc.GCState {
							options := pdgc.DefaultGCStatesAPIOptions()
							for _, opt := range opts {
								opt(&options)
							}
							require.False(t, options.ExcludeGCBarriers)
							return pdgc.NewGCStateWithGCBarriers(id, 70, 60, pdBarriers)
						},
						set: func(id string, ts uint64, actualTTL time.Duration) {
							require.False(t, legacy)
							set(id, ts, actualTTL)
						},
					}
				},
				SetServiceSafePointV2Func: func(_ context.Context, scopeID uint32, id string, ttl int64, ts uint64) (uint64, error) {
					require.True(t, legacy)
					require.EqualValues(t, constants.NullKeyspaceID, scopeID)
					set(id, ts, time.Duration(ttl)*time.Second)
					return 70, nil
				},
			}
			// The owner has no cached state and can renew directly from PD.
			manager := &gcManager{pdClient: pdClient, gcServiceID: serviceID, gcTTL: ttl}
			for range 3 {
				require.NoError(t, manager.RenewSharedGCBarrier(context.Background()))
			}
			require.Equal(t, 3, setCalls)
			pdBarriers = pdBarriers[:1]
			require.NoError(t, manager.RenewSharedGCBarrier(context.Background()))
			require.Equal(t, 3, setCalls)
		})
	}
}

func TestDeleteKeyspaceGCBarrierClearsSharedScopeAndAliasCache(t *testing.T) {
	setEnableLegacySafePointForTest(t, false)
	const serviceID = "test-service"
	removedKeyspace := common.KeyspaceMeta{ID: 1, Name: "removed-keyspace"}
	sharedScope := &mockPdClientForServiceGCSafePoint{
		gcBarriers: map[string]uint64{serviceID: 100, "other-service": 120},
	}
	pdClient := &MockPDClient{
		GetGCStatesClientFunc: func(id uint32) pdgc.GCStatesClient {
			if id == constants.NullKeyspaceID {
				return sharedScope.GetGCStatesClient(constants.NullKeyspaceID)
			}
			return (&mockPdClientForServiceGCSafePoint{}).GetGCStatesClient(id)
		},
	}
	manager := &gcManager{pdClient: pdClient, gcServiceID: serviceID}
	manager.keyspaceGCBarrierInfoMap.Store(removedKeyspace.ID, &keyspaceGCBarrierInfo{lastSafePointTs: 100})
	ctx := context.Background()

	otherKeyspace := common.KeyspaceMeta{ID: 2, Name: "other-keyspace"}
	manager.keyspaceGCBarrierInfoMap.Store(otherKeyspace.ID, &keyspaceGCBarrierInfo{lastSafePointTs: 100})
	require.NoError(t, manager.DeleteKeyspaceGCBarrier(ctx, constants.NullKeyspaceID, []common.KeyspaceMeta{removedKeyspace, otherKeyspace}))
	require.Equal(t, map[string]uint64{"other-service": 120}, sharedScope.gcBarriers)
	for _, keyspace := range []common.KeyspaceMeta{removedKeyspace, otherKeyspace} {
		_, cached := manager.keyspaceGCBarrierInfoMap.Load(keyspace.ID)
		require.False(t, cached)
	}
}

func TestDeleteRedirectedKeyspaceBarrierPreservesSharedBarrier(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		name := "native"
		if legacy {
			name = "legacy"
		}
		t.Run(name, func(t *testing.T) {
			setEnableLegacySafePointForTest(t, legacy)
			const serviceID = "test-service"
			removed := common.KeyspaceMeta{ID: 1, Name: "removed"}
			shared := &mockPdClientForServiceGCSafePoint{gcBarriers: map[string]uint64{
				serviceID: 99,
			}}
			// PD now redirects the formerly independent keyspace. The request
			// must address only the barrier ID for the intended scope.
			pdClient := &MockPDClient{
				GetGCStatesClientFunc: func(scopeID uint32) pdgc.GCStatesClient {
					require.False(t, legacy)
					require.Equal(t, removed.ID, scopeID)
					return shared.GetGCStatesClient(constants.NullKeyspaceID)
				},
				DeleteServiceSafePointV2Func: func(ctx context.Context, scopeID uint32, id string) (uint64, error) {
					require.Equal(t, removed.ID, scopeID)
					_, err := shared.GetGCStatesClient(constants.NullKeyspaceID).DeleteGCBarrier(ctx, id)
					return 0, err
				},
			}
			manager := &gcManager{pdClient: pdClient, gcServiceID: serviceID}
			require.NoError(t, manager.DeleteKeyspaceGCBarrier(context.Background(), removed.ID, []common.KeyspaceMeta{removed}))
			require.Equal(t, map[string]uint64{serviceID: 99}, shared.gcBarriers)
		})
	}
}

func TestGetAndDeleteKeyspaceGCSafepointUseServiceSafePointV2WhenEnabled(t *testing.T) {
	setEnableLegacySafePointForTest(t, true)

	keyspaceID := uint32(1)
	serviceID := "test-service"
	minSafePoint := uint64(120)

	getServiceSafePointV2Calls := 0
	deleteServiceSafePointV2Calls := 0
	pdClient := &MockPDClient{
		GetGCStatesClientFunc: func(id uint32) pdgc.GCStatesClient {
			require.Equal(t, keyspaceID, id)
			return unsupportedGCStatesClient{}
		},
		GetMinServiceSafePointV2Func: func(ctx context.Context, id uint32) (uint64, error) {
			getServiceSafePointV2Calls++
			require.Equal(t, keyspaceID, id)
			return minSafePoint, nil
		},
		DeleteServiceSafePointV2Func: func(ctx context.Context, id uint32, sid string) (uint64, error) {
			deleteServiceSafePointV2Calls++
			require.Equal(t, keyspaceID, id)
			require.Equal(t, serviceID+"-keyspace-1", sid)
			return minSafePoint, nil
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	gotMinSafePoint, err := UnifyGetServiceGCSafepoint(ctx, pdClient, keyspaceID, serviceID)
	require.NoError(t, err)
	require.Equal(t, minSafePoint, gotMinSafePoint)
	require.Equal(t, 1, getServiceSafePointV2Calls)

	manager := &gcManager{pdClient: pdClient, gcServiceID: serviceID}
	scopeID, err := manager.ResolveKeyspaceGCScope(ctx, keyspaceID)
	require.NoError(t, err)
	require.Equal(t, keyspaceID, scopeID)
	require.NoError(t, manager.DeleteKeyspaceGCBarrier(ctx, scopeID, []common.KeyspaceMeta{{ID: keyspaceID, Name: "test"}}))
	require.NoError(t, DeleteCoordinatorGCSafepoint(ctx, pdClient, keyspaceID, serviceID))
	require.Equal(t, 2, deleteServiceSafePointV2Calls)
}

type unsupportedGCStatesClient struct{}

func (unsupportedGCStatesClient) SetGCBarrier(
	ctx context.Context,
	barrierID string,
	barrierTS uint64,
	ttl time.Duration,
) (*pdgc.GCBarrierInfo, error) {
	return nil, status.Error(codes.Unimplemented, "unknown method SetGCBarrier")
}

func (unsupportedGCStatesClient) DeleteGCBarrier(ctx context.Context, barrierID string) (*pdgc.GCBarrierInfo, error) {
	return nil, status.Error(codes.Unimplemented, "unknown method DeleteGCBarrier")
}

func (unsupportedGCStatesClient) GetGCState(ctx context.Context, opts ...pdgc.GCStatesAPIOption) (pdgc.GCState, error) {
	return pdgc.GCState{}, status.Error(codes.Unimplemented, "unknown method GetGCState")
}

func (unsupportedGCStatesClient) SetGlobalGCBarrier(
	ctx context.Context,
	barrierID string,
	barrierTS uint64,
	ttl time.Duration,
) (*pdgc.GlobalGCBarrierInfo, error) {
	return nil, status.Error(codes.Unimplemented, "unknown method SetGlobalGCBarrier")
}

func (unsupportedGCStatesClient) DeleteGlobalGCBarrier(
	ctx context.Context,
	barrierID string,
) (*pdgc.GlobalGCBarrierInfo, error) {
	return nil, status.Error(codes.Unimplemented, "unknown method DeleteGlobalGCBarrier")
}

func (unsupportedGCStatesClient) GetAllKeyspacesGCStates(
	ctx context.Context,
	opts ...pdgc.GCStatesAPIOption,
) (pdgc.ClusterGCStates, error) {
	return pdgc.ClusterGCStates{}, status.Error(codes.Unimplemented, "unknown method GetAllKeyspacesGCStates")
}
