// Copyright 2021 PingCAP, Inc.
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

package gc

import (
	"context"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/tikv/client-go/v2/oracle"
	pd "github.com/tikv/pd/client"
	pdgc "github.com/tikv/pd/client/clients/gc"
	pdopt "github.com/tikv/pd/client/opt"
)

// MockPDClient mocks pd.Client to facilitate unit testing.
type MockPDClient struct {
	pd.Client
	ClusterID        uint64
	GetAllStoresFunc func(ctx context.Context, opts ...pdopt.GetStoreOption) ([]*metapb.Store, error)

	GetAllKeyspacesFunc          func(ctx context.Context, startID, limit uint32) ([]*keyspacepb.KeyspaceMeta, error)
	UpdateGCSafePointFunc        func(context.Context, uint64) (uint64, error)
	UpdateServiceGCSafePointFunc func(ctx context.Context, serviceID string, ttl int64, safePoint uint64) (uint64, error)
	GetGCStatesClientFunc        func(keyspaceID uint32) pdgc.GCStatesClient
	GetMinServiceSafePointV2Func func(ctx context.Context, keyspaceID uint32) (uint64, error)
	SetServiceSafePointV2Func    func(ctx context.Context, keyspaceID uint32, serviceID string, ttl int64, safePoint uint64) (uint64, error)
	DeleteServiceSafePointV2Func func(ctx context.Context, keyspaceID uint32, serviceID string) (uint64, error)
}

// UpdateServiceGCSafePoint implements pd.Client.UpdateServiceGCSafePoint.
func (m *MockPDClient) UpdateServiceGCSafePoint(ctx context.Context, serviceID string, ttl int64, safePoint uint64) (uint64, error) {
	return m.UpdateServiceGCSafePointFunc(ctx, serviceID, ttl, safePoint)
}

// GetTS implements pd.Client.GetTS.
func (m *MockPDClient) GetTS(_ context.Context) (int64, int64, error) {
	return oracle.GetPhysical(time.Now()), 0, nil
}

// Close implements pd.Client.Close()
// This method is used in some unit test cases.
func (m *MockPDClient) Close() {}

// GetClusterID gets the cluster ID from PD.
func (m *MockPDClient) GetClusterID(_ context.Context) uint64 {
	return m.ClusterID
}

// GetAllStores gets all stores from PD.
func (m *MockPDClient) GetAllStores(
	ctx context.Context, opts ...pdopt.GetStoreOption,
) ([]*metapb.Store, error) {
	return m.GetAllStoresFunc(ctx, opts...)
}

// GetAllKeyspaces implements pd.Client.GetAllKeyspaces.
func (m *MockPDClient) GetAllKeyspaces(ctx context.Context, startID, limit uint32) ([]*keyspacepb.KeyspaceMeta, error) {
	if m.GetAllKeyspacesFunc != nil {
		return m.GetAllKeyspacesFunc(ctx, startID, limit)
	}
	return m.Client.GetAllKeyspaces(ctx, startID, limit)
}

// LoadGlobalConfig loads global config from PD.
func (m *MockPDClient) LoadGlobalConfig(
	_ context.Context,
	_ []string, _ string,
) ([]pd.GlobalConfigItem, int64, error) {
	return []pd.GlobalConfigItem{
		{
			Name:  "source_id",
			Value: "1",
		},
	}, 0, nil
}

// GetGCStatesClient implements pd.Client.GetGCStatesClient.
func (m *MockPDClient) GetGCStatesClient(keyspaceID uint32) pdgc.GCStatesClient {
	if m.GetGCStatesClientFunc != nil {
		return m.GetGCStatesClientFunc(keyspaceID)
	}
	if m.Client != nil {
		return m.Client.GetGCStatesClient(keyspaceID)
	}
	return nil
}

// GetMinServiceSafePointV2 implements pdgc.LegacyClientV2.GetMinServiceSafePointV2.
func (m *MockPDClient) GetMinServiceSafePointV2(ctx context.Context, keyspaceID uint32) (uint64, error) {
	if m.GetMinServiceSafePointV2Func != nil {
		return m.GetMinServiceSafePointV2Func(ctx, keyspaceID)
	}
	if legacyCli, ok := m.Client.(pdgc.LegacyClientV2); ok {
		return legacyCli.GetMinServiceSafePointV2(ctx, keyspaceID)
	}
	return 0, errors.New("GetMinServiceSafePointV2Func is not set")
}

// SetServiceSafePointV2 implements pdgc.LegacyClientV2.SetServiceSafePointV2.
func (m *MockPDClient) SetServiceSafePointV2(
	ctx context.Context, keyspaceID uint32, serviceID string, ttl int64, safePoint uint64,
) (uint64, error) {
	if m.SetServiceSafePointV2Func != nil {
		return m.SetServiceSafePointV2Func(ctx, keyspaceID, serviceID, ttl, safePoint)
	}
	if legacyCli, ok := m.Client.(pdgc.LegacyClientV2); ok {
		return legacyCli.SetServiceSafePointV2(ctx, keyspaceID, serviceID, ttl, safePoint)
	}
	return 0, errors.New("SetServiceSafePointV2Func is not set")
}

// DeleteServiceSafePointV2 implements pdgc.LegacyClientV2.DeleteServiceSafePointV2.
func (m *MockPDClient) DeleteServiceSafePointV2(ctx context.Context, keyspaceID uint32, serviceID string) (uint64, error) {
	if m.DeleteServiceSafePointV2Func != nil {
		return m.DeleteServiceSafePointV2Func(ctx, keyspaceID, serviceID)
	}
	if legacyCli, ok := m.Client.(pdgc.LegacyClientV2); ok {
		return legacyCli.DeleteServiceSafePointV2(ctx, keyspaceID, serviceID)
	}
	return 0, errors.New("DeleteServiceSafePointV2Func is not set")
}

// UpdateGCSafePoint implements the legacy PD GC state read/update API.
func (m *MockPDClient) UpdateGCSafePoint(ctx context.Context, safePoint uint64) (uint64, error) {
	if m.UpdateGCSafePointFunc != nil {
		return m.UpdateGCSafePointFunc(ctx, safePoint)
	}
	return m.Client.UpdateGCSafePoint(ctx, safePoint) //nolint:staticcheck // Required for TiDB 8.5 compatibility.
}
