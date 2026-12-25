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

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/config"
	cerrors "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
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

	protected, err := m.TryUpdateKeyspaceGCBarrier(ctx, common.KeyspaceMeta{ID: keyspaceID, Name: keyspaceName}, checkpointTs)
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
			require.Equal(t, "test-service", serviceID)
			require.Equal(t, manager.gcTTL, ttl)
			require.Equal(t, uint64(checkpointTs), safePoint)
			return safePoint, nil
		},
	}

	manager = NewManager("test-service", pdClient).(*gcManager)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	protected, err := manager.TryUpdateKeyspaceGCBarrier(ctx, common.KeyspaceMeta{ID: keyspaceID, Name: keyspaceName}, checkpointTs)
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
	const serviceID = "test-service-default_test-changefeed"

	testCases := []struct {
		name         string
		minSafePoint uint64
		expectedErr  string
	}{
		{
			name:         "reject start ts at minimum safe point",
			minSafePoint: startTs,
			expectedErr: "[CDC:ErrStartTsBeforeGC]fail to create or maintain changefeed " +
				"because start-ts 99 is earlier than or equal to GC safepoint at 99",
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
					ctx context.Context, id uint32, gcServiceID string, ttl int64, safePoint uint64,
				) (uint64, error) {
					require.Equal(t, keyspaceID, id)
					require.Equal(t, serviceID, gcServiceID)
					require.Equal(t, int64(60), ttl)
					require.Equal(t, startTs-1, safePoint)
					return tc.minSafePoint, nil
				},
			}

			err := EnsureChangefeedStartTsSafety(
				context.Background(), pdClient, serviceID, keyspaceID, 60, startTs)
			if tc.expectedErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.expectedErr)
		})
	}
}

func TestEnsureChangefeedStartTsSafetyPDTimeout(t *testing.T) {
	setEnableLegacySafePointForTest(t, false)
	// PD rejected the barrier, but the actual safepoint could not be read.
	native := &mockPdClientForServiceGCSafePoint{
		txnSafePoint:  100,
		getGCStateErr: context.DeadlineExceeded,
	}
	err := EnsureChangefeedStartTsSafety(t.Context(), native, "temporary", 1, 60, 100)
	require.ErrorIs(t, err, cerrors.ErrGetGCBarrierFailed)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	setEnableLegacySafePointForTest(t, true)
	legacy := &MockPDClient{
		SetServiceSafePointV2Func: func(context.Context, uint32, string, int64, uint64) (uint64, error) {
			return 0, context.DeadlineExceeded
		},
	}
	err = EnsureChangefeedStartTsSafety(t.Context(), legacy, "temporary", 1, 60, 100)
	require.ErrorIs(t, err, cerrors.ErrUpdateServiceSafepointFailed)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestLegacyTemporaryProtectionSurvivesCoordinatorRemoval(t *testing.T) {
	setEnableLegacySafePointForTest(t, true)
	const keyspaceID = 1
	const startTs = 100
	points := map[string]uint64{"coordinator": 90}
	client := &MockPDClient{
		SetServiceSafePointV2Func: func(_ context.Context, _ uint32, id string, _ int64, ts uint64) (uint64, error) {
			points[id] = ts
			return min(points["coordinator"], ts), nil
		},
		DeleteServiceSafePointV2Func: func(_ context.Context, _ uint32, id string) (uint64, error) {
			delete(points, id)
			return points["creating"], nil
		},
	}
	// The previous feed disappears after validation but before the new feed
	// becomes visible to the coordinator.
	require.NoError(t, EnsureChangefeedStartTsSafety(t.Context(), client, "creating", keyspaceID, ChangefeedTemporaryGCTTL, startTs))
	require.NoError(t, UnifyDeleteGcSafepoint(t.Context(), client, keyspaceID, "coordinator"))
	require.Equal(t, map[string]uint64{"creating": startTs - 1}, points)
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

	protected, err := manager.TryUpdateKeyspaceGCBarrier(ctx, common.KeyspaceMeta{ID: keyspaceID, Name: keyspaceName}, checkpointTs)
	require.False(t, protected)
	require.Error(t, err)
	errCode, ok := cerrors.RFCCode(err)
	require.True(t, ok)
	require.Equal(t, cerrors.ErrUpdateGCBarrierFailed.RFCCode(), errCode)
}

func TestSkipDeletingMissingOrSharedGCBarrier(t *testing.T) {
	keyspace := common.KeyspaceMeta{ID: 42, Name: "test"}
	var metas []*keyspacepb.KeyspaceMeta
	var lookupErr error
	client := &MockPDClient{
		GetAllKeyspacesFunc: func(_ context.Context, startID, limit uint32) ([]*keyspacepb.KeyspaceMeta, error) {
			require.Equal(t, keyspace.ID, startID)
			require.Equal(t, uint32(1), limit)
			return metas, lookupErr
		},
	}
	manager := &gcManager{pdClient: client, gcServiceID: "shared"}
	checkDelete := func(ctx context.Context, expected error) {
		t.Helper()
		manager.keyspaceGCBarrierInfoMap.Store(keyspace.ID, &keyspaceGCBarrierInfo{})
		require.ErrorIs(t, manager.DeleteKeyspaceGCBarrier(ctx, keyspace), expected)
		_, cached := manager.keyspaceGCBarrierInfoMap.Load(keyspace.ID)
		require.False(t, cached)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	checkDelete(ctx, context.Canceled)
	lookupErr = context.DeadlineExceeded
	checkDelete(t.Context(), context.DeadlineExceeded)
	lookupErr = nil

	// The range is empty or starts at the next keyspace if the target was deleted.
	checkDelete(t.Context(), nil)
	metas = []*keyspacepb.KeyspaceMeta{{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspace.ID + 1},
		Config:   map[string]string{"gc_management_type": "keyspace_level"},
	}}
	checkDelete(t.Context(), nil)
	metas[0] = &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspace.ID}}
	checkDelete(t.Context(), nil)
	metas[0].Config = map[string]string{"gc_management_type": "unified", "safe_point_version": "v2"}
	checkDelete(t.Context(), nil)
}

func TestNativeKeyspaceGCBarrierUsesCoordinatorServiceID(t *testing.T) {
	setEnableLegacySafePointForTest(t, false)
	const serviceID = "test-service"
	keyspace := common.KeyspaceMeta{ID: 1, Name: "test-keyspace"}
	pdState := &mockPdClientForServiceGCSafePoint{
		gcBarriers:   make(map[string]uint64),
		txnSafePoint: 50,
	}
	pdClient := &MockPDClient{
		GetAllKeyspacesFunc: func(context.Context, uint32, uint32) ([]*keyspacepb.KeyspaceMeta, error) {
			return []*keyspacepb.KeyspaceMeta{{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspace.ID},
				Config:   map[string]string{"gc_management_type": "keyspace_level"},
			}}, nil
		},
		GetGCStatesClientFunc: func(id uint32) pdgc.GCStatesClient {
			require.Equal(t, keyspace.ID, id)
			return pdState.GetGCStatesClient(id)
		},
	}
	manager := &gcManager{pdClient: pdClient, gcServiceID: serviceID, gcTTL: 60}
	ctx := context.Background()
	installed, err := manager.TryUpdateKeyspaceGCBarrier(ctx, keyspace, 99)
	require.NoError(t, err)
	require.True(t, installed)
	require.Equal(t, map[string]uint64{serviceID: 99}, pdState.gcBarriers)
	otherKeyspaceID := keyspace.ID + 1
	manager.keyspaceGCBarrierInfoMap.Store(otherKeyspaceID, &keyspaceGCBarrierInfo{})

	require.NoError(t, manager.DeleteKeyspaceGCBarrier(ctx, keyspace))
	require.Empty(t, pdState.gcBarriers)
	_, cached := manager.keyspaceGCBarrierInfoMap.Load(keyspace.ID)
	require.False(t, cached)
	_, cached = manager.keyspaceGCBarrierInfoMap.Load(otherKeyspaceID)
	require.True(t, cached)
}

func TestGetAndDeleteKeyspaceGCSafepointUseServiceSafePointV2WhenEnabled(t *testing.T) {
	setEnableLegacySafePointForTest(t, true)

	keyspaceID := uint32(1)
	serviceID := "test-service"
	minSafePoint := uint64(120)

	getServiceSafePointV2Calls := 0
	deleteServiceSafePointV2Calls := 0
	pdClient := &MockPDClient{
		GetAllKeyspacesFunc: func(context.Context, uint32, uint32) ([]*keyspacepb.KeyspaceMeta, error) {
			return []*keyspacepb.KeyspaceMeta{{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: keyspaceID},
				Config:   map[string]string{"safe_point_version": "v2"},
			}}, nil
		},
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
			require.Equal(t, serviceID, sid)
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
	require.NoError(t, manager.DeleteKeyspaceGCBarrier(ctx, common.KeyspaceMeta{ID: keyspaceID, Name: "test"}))
	require.Equal(t, 1, deleteServiceSafePointV2Calls)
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
