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

package txnutil

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
)

func TestDirectSharedLockWrapperResolveFails(t *testing.T) {
	wrapper := &kvrpcpb.LockInfo{
		Key:         []byte("shared-wrapper"),
		LockVersion: 100,
		LockType:    kvrpcpb.Op_SharedLock,
		SharedLockInfos: []*kvrpcpb.LockInfo{
			{
				Key:         []byte("shared-wrapper"),
				PrimaryLock: []byte("primary-1"),
				LockVersion: 101,
				LockType:    kvrpcpb.Op_Lock,
			},
		},
	}
	lock := txnkv.NewLock(wrapper)

	_, err := txnlock.NewLockResolver(nil).ResolveLocks(
		tikv.NewBackoffer(context.Background(), 1),
		0,
		[]*txnkv.Lock{lock},
	)

	require.Error(t, err)
	require.Contains(t, err.Error(), "trying to resolve a shared lock directly")
}

// lockScanClient supplies ScanLock pages while using client-go's actual resolver.
type lockScanClient struct {
	tikv.Client
	scan func(*kvrpcpb.ScanLockRequest) []*kvrpcpb.LockInfo
}

func (c lockScanClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdScanLock {
		return &tikvrpc.Response{Resp: &kvrpcpb.ScanLockResponse{Locks: c.scan(req.ScanLock())}}, nil
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

type leftMergeClient struct {
	tikv.Client
	bounds [][2]string
}

func (c *leftMergeClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type != tikvrpc.CmdScanLock {
		return c.Client.SendRequest(ctx, addr, req, timeout)
	}
	scan := req.ScanLock()
	c.bounds = append(c.bounds, [2]string{string(scan.StartKey), string(scan.EndKey)})
	resp := &kvrpcpb.ScanLockResponse{}
	if len(c.bounds) == 1 {
		// Let client-go update its region cache from [m, z) to [a, z).
		epoch := *req.RegionEpoch
		epoch.Version++
		merged := &metapb.Region{
			Id: req.RegionId, RegionEpoch: &epoch, Peers: []*metapb.Peer{req.Peer},
			StartKey: []byte("a"), EndKey: []byte("z"),
		}
		resp.RegionError = &errorpb.Error{EpochNotMatch: &errorpb.EpochNotMatch{CurrentRegions: []*metapb.Region{merged}}}
	} else if string(scan.StartKey) <= "b" && "b" < string(scan.EndKey) {
		resp.Locks = []*kvrpcpb.LockInfo{{
			Key: []byte("b"), PrimaryLock: []byte("b"), LockType: kvrpcpb.Op_Put, LockVersion: 100, LockTtl: 1,
		}}
	}
	return &tikvrpc.Response{Resp: resp}, nil
}

func TestScanRegionLocksReclipsStartOnLeftMerge(t *testing.T) {
	for _, tc := range []struct {
		name      string
		start     []byte
		wantStart string
		wantCount int
	}{
		{"initial", nil, "a", 1},
		{"continuation", []byte("k"), "k", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var regions []uint64
			rpc := &leftMergeClient{}
			store, err := mockstore.NewMockStore(
				mockstore.WithStoreType(mockstore.MockTiKV),
				mockstore.WithClusterInspector(func(c testutils.Cluster) {
					_, regions, _ = mockstore.BootstrapWithMultiRegions(c, []byte("a"), []byte("m"), []byte("z"))
				}),
				mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
					rpc.Client = c
					return rpc
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close()) })

			bo := tikv.NewGcResolveLockMaxBackoffer(context.Background())
			page := &kvrpcpb.ScanLockRequest{StartKey: tc.start, MaxVersion: 2000, Limit: scanLockLimit}
			infos, count, err := scanRegionLocks(bo, store.(tikv.Storage), regions[2], page)
			require.NoError(t, err)
			require.Equal(t, [][2]string{{"m", "z"}, {tc.wantStart, "z"}}, rpc.bounds)
			require.Equal(t, tc.wantCount, count)
			require.Len(t, infos, tc.wantCount)
			if tc.wantCount > 0 {
				require.Equal(t, []byte("b"), infos[0].Key)
			}
		})
	}
}

func TestProgressRepairScansPastSharedMetadata(t *testing.T) {
	wrapper := &kvrpcpb.LockInfo{LockType: kvrpcpb.Op_SharedLock}
	for i := range scanLockLimit {
		wrapper.SharedLockInfos = append(wrapper.SharedLockInfos, &kvrpcpb.LockInfo{
			Key: []byte("m"), LockType: kvrpcpb.Op_Lock, LockVersion: uint64(i + 1),
		})
	}
	ctx := context.Background()
	dataKey := []byte{'m', 0}
	expired := &kvrpcpb.LockInfo{Key: dataKey, PrimaryLock: dataKey, LockType: kvrpcpb.Op_Put, LockVersion: 10}
	var regionID uint64
	var starts [][]byte
	store, err := mockstore.NewMockStore(
		mockstore.WithClusterInspector(func(c testutils.Cluster) { _, _, regionID = mockstore.BootstrapWithSingleStore(c) }),
		mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
			return lockScanClient{c, func(scan *kvrpcpb.ScanLockRequest) []*kvrpcpb.LockInfo {
				starts = append(starts, scan.StartKey)
				if len(scan.StartKey) == 0 || string(scan.StartKey) == "z" {
					return []*kvrpcpb.LockInfo{wrapper}
				}
				return []*kvrpcpb.LockInfo{expired}
			}}
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	meta := &keyspacepb.KeyspaceMeta{Name: "test"}
	manager := keyspace.NewMockManager(gomock.NewController(t))
	manager.EXPECT().GetKeyspaceByID(ctx, uint32(1)).Return(meta, nil).AnyTimes()
	manager.EXPECT().GetStorage(ctx, meta.Name).Return(store, nil).AnyTimes()
	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	defer appcontext.SetService(appcontext.KeyspaceManager, previous)
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)

	found := testutil.ToFloat64(metricResolveLockFoundCounter)
	resolved := testutil.ToFloat64(metricResolveLockResolvedCounter)
	r := NewDataLockResolver()
	next, err := r.ResolveDataLocks(ctx, 1, regionID, 2000, nil)
	require.NoError(t, err)
	require.Equal(t, dataKey, next)
	next, err = r.ResolveDataLocks(ctx, 1, regionID, 2000, next)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Len(t, starts, 2)
	require.Empty(t, starts[0])
	require.Equal(t, dataKey, starts[1])
	require.Equal(t, found+1025, testutil.ToFloat64(metricResolveLockFoundCounter))
	require.Equal(t, resolved+1, testutil.ToFloat64(metricResolveLockResolvedCounter))

	_, err = r.ResolveDataLocks(ctx, 1, regionID, 2000, []byte("z"))
	require.ErrorContains(t, err, "did not advance")
}

func TestProgressRepairSelectsOnlyDataLocks(t *testing.T) {
	infos := []*kvrpcpb.LockInfo{
		{LockType: kvrpcpb.Op_PessimisticLock, LockTtl: 10},
		{LockType: kvrpcpb.Op_SharedPessimisticLock, LockTtl: 10},
		{LockType: kvrpcpb.Op_Lock, LockTtl: 10},
		{LockType: kvrpcpb.Op_SharedLock, LockTtl: 10},
		{LockType: kvrpcpb.Op_Put, PrimaryLock: []byte("p"), LockTtl: 10},
		{LockType: kvrpcpb.Op_Del, PrimaryLock: []byte("p"), LockTtl: 0},
	}
	groups := locksToResolve(infos, true)
	require.Len(t, groups.foldable, 1)
	require.Len(t, groups.foldable[lockGroupKey{txnID: 0, primary: "p"}], 1)
	require.Equal(t, kvrpcpb.Op_Put, groups.foldable[lockGroupKey{txnID: 0, primary: "p"}][0].LockType)
	require.Len(t, groups.unfolded, 1)
	require.Len(t, groups.unfolded[0], 1)
	require.Equal(t, kvrpcpb.Op_Del, groups.unfolded[0][0].LockType)
}

func TestLocksToResolveConservativeIsolation(t *testing.T) {
	infos := []*kvrpcpb.LockInfo{
		// Same TxnID, different Primary -> separate foldable groups.
		{Key: []byte("k1"), PrimaryLock: []byte("p1"), LockVersion: 100, LockType: kvrpcpb.Op_Put, LockTtl: 5000},
		{Key: []byte("k2"), PrimaryLock: []byte("p1"), LockVersion: 100, LockType: kvrpcpb.Op_Del, LockTtl: 5000},
		{Key: []byte("k3"), PrimaryLock: []byte("p2"), LockVersion: 100, LockType: kvrpcpb.Op_Put, LockTtl: 5000},
		// TTL == 0 -> unfolded.
		{Key: []byte("k4"), PrimaryLock: []byte("p1"), LockVersion: 100, LockType: kvrpcpb.Op_Put, LockTtl: 0},
		// IsTxnFile == true -> unfolded.
		{Key: []byte("k5"), PrimaryLock: []byte("p1"), LockVersion: 100, LockType: kvrpcpb.Op_Put, LockTtl: 5000, IsTxnFile: true},
		// Pessimistic locks -> unfolded (in full Resolve).
		{Key: []byte("k6"), PrimaryLock: []byte("p6"), LockVersion: 200, LockType: kvrpcpb.Op_PessimisticLock, LockTtl: 5000},
		{Key: []byte("k7"), PrimaryLock: []byte("p7"), LockVersion: 201, LockType: kvrpcpb.Op_SharedPessimisticLock, LockTtl: 5000},
		// Ordinary Op_Lock (non-shared-member) -> foldable in full Resolve, skipped in dataOnly.
		{Key: []byte("k8"), PrimaryLock: []byte("p8"), LockVersion: 300, LockType: kvrpcpb.Op_Lock, LockTtl: 5000},
		// Shared lock members -> unfolded in full Resolve, skipped in dataOnly.
		{
			Key:      []byte("s"),
			LockType: kvrpcpb.Op_SharedLock,
			SharedLockInfos: []*kvrpcpb.LockInfo{
				{Key: []byte("s"), PrimaryLock: []byte("ps1"), LockVersion: 400, LockType: kvrpcpb.Op_Lock, LockTtl: 5000},
				{Key: []byte("s"), PrimaryLock: []byte("ps2"), LockVersion: 401, LockType: kvrpcpb.Op_PessimisticLock, LockTtl: 5000},
			},
		},
	}

	full := locksToResolve(infos, false)
	require.Len(t, full.foldable, 3)
	require.Len(t, full.foldable[lockGroupKey{txnID: 100, primary: "p1"}], 2)
	require.Len(t, full.foldable[lockGroupKey{txnID: 100, primary: "p2"}], 1)
	require.Len(t, full.foldable[lockGroupKey{txnID: 300, primary: "p8"}], 1)

	require.Len(t, full.unfolded[100], 2) // TTL==0 and IsTxnFile
	require.Len(t, full.unfolded[200], 1) // Op_PessimisticLock
	require.Len(t, full.unfolded[201], 1) // Op_SharedPessimisticLock
	require.Len(t, full.unfolded[400], 1) // SharedLockInfos member (Op_Lock)
	require.Len(t, full.unfolded[401], 1) // SharedLockInfos member (Op_PessimisticLock)

	dataOnly := locksToResolve(infos, true)
	require.Len(t, dataOnly.foldable, 2)
	require.Len(t, dataOnly.foldable[lockGroupKey{txnID: 100, primary: "p1"}], 2)
	require.Len(t, dataOnly.foldable[lockGroupKey{txnID: 100, primary: "p2"}], 1)
	require.Len(t, dataOnly.unfolded, 1)
	require.Len(t, dataOnly.unfolded[100], 2) // TTL==0 and IsTxnFile
}

// countingPagedLockClient paginates MockTiKV ScanLock responses at Limit and
// records the status checks and cleanup requests sent by client-go.
type countingPagedLockClient struct {
	tikv.Client
	liveTS      map[uint64]bool
	txnSize     uint64
	scanCount   int
	checkReqs   []*kvrpcpb.CheckTxnStatusRequest
	resolveReqs []*kvrpcpb.ResolveLockRequest
}

func (c *countingPagedLockClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	switch req.Type {
	case tikvrpc.CmdCheckTxnStatus:
		c.checkReqs = append(c.checkReqs, req.CheckTxnStatus())
	case tikvrpc.CmdResolveLock:
		c.resolveReqs = append(c.resolveReqs, req.ResolveLock())
	}
	resp, err := c.Client.SendRequest(ctx, addr, req, timeout)
	if err == nil && req.Type == tikvrpc.CmdScanLock {
		c.scanCount++
		scan := req.ScanLock()
		page := resp.Resp.(*kvrpcpb.ScanLockResponse)
		i, _ := slices.BinarySearchFunc(page.Locks, scan.StartKey, func(lock *kvrpcpb.LockInfo, key []byte) int {
			return bytes.Compare(lock.Key, key)
		})
		end := len(page.Locks)
		if scan.Limit > 0 {
			end = min(i+int(scan.Limit), end)
		}
		page.Locks = page.Locks[i:end]
		for _, lock := range page.Locks {
			lock.TxnSize = c.txnSize
			lock.LockTtl = 1
			if c.liveTS[lock.LockVersion] {
				lock.LockTtl = 60000
			}
		}
	}
	return resp, err
}

func setupMockLockResolverStore(t *testing.T, rpc *countingPagedLockClient) (tikv.Storage, uint64) {
	t.Helper()
	var regionID uint64
	store, err := mockstore.NewMockStore(
		mockstore.WithStoreType(mockstore.MockTiKV),
		mockstore.WithClusterInspector(func(c testutils.Cluster) { _, _, regionID = mockstore.BootstrapWithSingleStore(c) }),
		mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
			rpc.Client = c
			return rpc
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	manager := keyspace.NewMockManager(gomock.NewController(t))
	manager.EXPECT().GetKeyspaceByID(gomock.Any(), uint32(1)).Return(&keyspacepb.KeyspaceMeta{Name: "test"}, nil).AnyTimes()
	manager.EXPECT().GetStorage(gomock.Any(), "test").Return(store, nil).AnyTimes()
	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	t.Cleanup(func() { appcontext.SetService(appcontext.KeyspaceManager, previous) })
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)
	return store.(tikv.Storage), regionID
}

func prewriteMockLocks(t *testing.T, s tikv.Storage, regionID, ts, ttl uint64, mutations []*kvrpcpb.Mutation) {
	t.Helper()
	bo := tikv.NewGcResolveLockMaxBackoffer(context.Background())
	loc, err := s.GetRegionCache().LocateRegionByID(bo, regionID)
	require.NoError(t, err)
	resp, err := s.SendReq(bo, tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		Mutations: mutations, PrimaryLock: mutations[0].Key, StartVersion: ts, LockTtl: ttl,
	}), loc.Region, tikv.ReadTimeoutMedium)
	require.NoError(t, err)
	require.Empty(t, resp.Resp.(*kvrpcpb.PrewriteResponse).Errors)
}

func scanAllMockLocks(t *testing.T, s tikv.Storage, regionID, maxVersion uint64) []*kvrpcpb.LockInfo {
	t.Helper()
	bo := tikv.NewGcResolveLockMaxBackoffer(context.Background())
	loc, err := s.GetRegionCache().LocateRegionByID(bo, regionID)
	require.NoError(t, err)
	resp, err := s.SendReq(bo, tikvrpc.NewRequest(tikvrpc.CmdScanLock, &kvrpcpb.ScanLockRequest{
		MaxVersion: maxVersion, Limit: 0,
	}), loc.Region, tikv.ReadTimeoutMedium)
	require.NoError(t, err)
	return resp.Resp.(*kvrpcpb.ScanLockResponse).GetLocks()
}

func TestResolveLiveBulkTxnProbesOncePerPage(t *testing.T) {
	rpc := &countingPagedLockClient{liveTS: make(map[uint64]bool)}
	s, regionID := setupMockLockResolverStore(t, rpc)
	ctx := context.Background()

	liveTS, err := s.CurrentTimestamp(oracle.GlobalTxnScope)
	require.NoError(t, err)
	rpc.liveTS[liveTS] = true

	mutations := make([]*kvrpcpb.Mutation, 0, 2048)
	for i := range 2048 {
		mutations = append(mutations, &kvrpcpb.Mutation{
			Key:   []byte(fmt.Sprintf("a%04d", i)),
			Op:    kvrpcpb.Op_Put,
			Value: []byte("v"),
		})
	}
	prewriteMockLocks(t, s, regionID, liveTS, 60000, mutations)

	resolvedBefore := testutil.ToFloat64(metricResolveLockResolvedCounter)
	next, err := NewDataLockResolver().ResolveDataLocks(ctx, 1, regionID, liveTS, nil)
	require.NoError(t, err)
	require.Equal(t, []byte("a1023\x00"), next)
	require.Equal(t, 1, rpc.scanCount)
	require.Len(t, rpc.checkReqs, 1)
	require.Equal(t, liveTS, rpc.checkReqs[0].LockTs)
	require.Equal(t, resolvedBefore, testutil.ToFloat64(metricResolveLockResolvedCounter))

	rpc.scanCount = 0
	rpc.checkReqs = nil
	err = NewLockerResolver().Resolve(ctx, 1, regionID, liveTS)
	require.NoError(t, err)
	require.Equal(t, 1, rpc.scanCount)
	require.Len(t, rpc.checkReqs, 1)
	require.Equal(t, liveTS, rpc.checkReqs[0].LockTs)
	require.Equal(t, resolvedBefore, testutil.ToFloat64(metricResolveLockResolvedCounter))

	require.Len(t, scanAllMockLocks(t, s, regionID, liveTS), 2048)
}

func TestResolveFoldableTxnRPCs(t *testing.T) {
	for _, tc := range []struct {
		name        string
		size        int
		live        bool
		primaryLast bool
	}{
		{name: "live", size: 600, live: true},
		{name: "expired primary first", size: 600},
		{name: "expired secondary first", size: 600, primaryLast: true},
		{name: "expired lite", size: 10},
		{name: "expired lite secondary first", size: 10, primaryLast: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc := &countingPagedLockClient{txnSize: uint64(tc.size)}
			s, regionID := setupMockLockResolverStore(t, rpc)
			ts, ttl := uint64(10), uint64(1)
			if tc.live {
				var err error
				ts, err = s.CurrentTimestamp(oracle.GlobalTxnScope)
				require.NoError(t, err)
				ttl = 60000
				rpc.liveTS = map[uint64]bool{ts: true}
			}
			keys := make([][]byte, tc.size)
			mutations := make([]*kvrpcpb.Mutation, tc.size)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("e%04d", i))
				mutations[i] = &kvrpcpb.Mutation{Key: keys[i], Op: kvrpcpb.Op_Put, Value: []byte("v")}
			}
			if tc.primaryLast {
				// Prewrite uses the first mutation as primary. ScanLock returns key order.
				slices.Reverse(mutations)
			}
			prewriteMockLocks(t, s, regionID, ts, ttl, mutations)

			resolvedBefore := testutil.ToFloat64(metricResolveLockResolvedCounter)
			next, err := NewDataLockResolver().ResolveDataLocks(context.Background(), 1, regionID, ts, nil)
			require.NoError(t, err)
			require.Nil(t, next)
			require.Equal(t, 1, rpc.scanCount)
			require.Len(t, rpc.checkReqs, 1)
			require.Equal(t, ts, rpc.checkReqs[0].LockTs)
			require.Equal(t, mutations[0].Key, rpc.checkReqs[0].PrimaryKey)
			require.Equal(t, regionID, rpc.checkReqs[0].Context.RegionId)
			resolved := testutil.ToFloat64(metricResolveLockResolvedCounter) - resolvedBefore
			if tc.live {
				require.Empty(t, rpc.resolveReqs)
				require.Zero(t, resolved)
				require.Len(t, scanAllMockLocks(t, s, regionID, ts), tc.size)
				return
			}

			for _, req := range rpc.resolveReqs {
				require.Equal(t, ts, req.StartVersion)
				require.Equal(t, regionID, req.Context.RegionId)
			}
			// MockTiKV ignores Keys, so check the actual cleanup request.
			if tc.size < 512 {
				// In lite mode this client-go resolves the primary during
				// CheckTxnStatus and sends one request per secondary.
				require.Len(t, rpc.resolveReqs, tc.size-1)
				var secondaries [][]byte
				for _, req := range rpc.resolveReqs {
					require.Len(t, req.Keys, 1)
					secondaries = append(secondaries, req.Keys[0])
				}
				if tc.primaryLast {
					keys = keys[:len(keys)-1]
				} else {
					keys = keys[1:]
				}
				require.ElementsMatch(t, keys, secondaries)
			} else {
				require.Len(t, rpc.resolveReqs, 1)
				require.Empty(t, rpc.resolveReqs[0].Keys)
			}
			require.Equal(t, float64(tc.size), resolved)
			require.Empty(t, scanAllMockLocks(t, s, regionID, ts))
		})
	}
}

func TestResolveSamePageMixedLiveAndExpiredTxns(t *testing.T) {
	for _, fullResolve := range []bool{false, true} {
		name := "dataOnly"
		if fullResolve {
			name = "fullResolve"
		}
		t.Run(name, func(t *testing.T) {
			rpc := &countingPagedLockClient{liveTS: make(map[uint64]bool)}
			s, regionID := setupMockLockResolverStore(t, rpc)
			ctx := context.Background()

			liveTS, err := s.CurrentTimestamp(oracle.GlobalTxnScope)
			require.NoError(t, err)
			rpc.liveTS[liveTS] = true

			// Page 1: 1,022 live locks + 2 expired locks = 1,024 locks (full page).
			live := make([]*kvrpcpb.Mutation, 0, scanLockLimit-2)
			for i := range scanLockLimit - 2 {
				live = append(live, &kvrpcpb.Mutation{
					Key:   []byte(fmt.Sprintf("a%04d", i)),
					Op:    kvrpcpb.Op_Put,
					Value: []byte("v"),
				})
			}
			prewriteMockLocks(t, s, regionID, liveTS, 60000, live)
			prewriteMockLocks(t, s, regionID, 10, 1, []*kvrpcpb.Mutation{
				{Key: []byte("b0"), Op: kvrpcpb.Op_Put, Value: []byte("v")},
				{Key: []byte("b1"), Op: kvrpcpb.Op_Put, Value: []byte("v")},
			})
			// Page 2 holds a lock older than the live transaction on page 1.
			prewriteMockLocks(t, s, regionID, 20, 1, []*kvrpcpb.Mutation{
				{Key: []byte("c0"), Op: kvrpcpb.Op_Put, Value: []byte("v")},
			})

			resolvedBefore := testutil.ToFloat64(metricResolveLockResolvedCounter)
			r := NewDataLockResolver()
			var next []byte
			if fullResolve {
				err = NewLockerResolver().Resolve(ctx, 1, regionID, liveTS)
				require.NoError(t, err)
			} else {
				next, err = r.ResolveDataLocks(ctx, 1, regionID, liveTS, nil)
				require.NoError(t, err)
				require.Equal(t, []byte("b1\x00"), next)
			}

			require.Equal(t, 1, rpc.scanCount)
			require.Len(t, rpc.checkReqs, 2)
			checkedTxns := map[uint64]int{}
			for _, req := range rpc.checkReqs {
				checkedTxns[req.LockTs]++
			}
			require.Equal(t, map[uint64]int{liveTS: 1, 10: 1}, checkedTxns)
			require.Equal(t, resolvedBefore+2, testutil.ToFloat64(metricResolveLockResolvedCounter))

			remaining := scanAllMockLocks(t, s, regionID, liveTS)
			require.Len(t, remaining, len(live)+1)
			require.Equal(t, []byte("c0"), remaining[len(live)].Key)
			if !fullResolve {
				next, err = r.ResolveDataLocks(ctx, 1, regionID, liveTS, next)
				require.NoError(t, err)
				require.Nil(t, next)
				require.Len(t, rpc.checkReqs, 3)
				require.Equal(t, uint64(20), rpc.checkReqs[2].LockTs)
				require.Equal(t, resolvedBefore+3, testutil.ToFloat64(metricResolveLockResolvedCounter))
				remaining = scanAllMockLocks(t, s, regionID, liveTS)
				require.Len(t, remaining, len(live))
			}
			for i, m := range live {
				require.Equal(t, m.Key, remaining[i].Key)
				require.Equal(t, liveTS, remaining[i].LockVersion)
			}
		})
	}
}

func TestResolveDoesNotFoldDistinctPrimariesOrZeroTTL(t *testing.T) {
	ctx := context.Background()
	var regionID uint64
	var checkReqs []*kvrpcpb.CheckTxnStatusRequest
	var scanLocks []*kvrpcpb.LockInfo

	store, err := mockstore.NewMockStore(
		mockstore.WithStoreType(mockstore.MockTiKV),
		mockstore.WithClusterInspector(func(c testutils.Cluster) { _, _, regionID = mockstore.BootstrapWithSingleStore(c) }),
		mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
			return &hijackCheckClient{
				Client: c,
				onScan: func(*kvrpcpb.ScanLockRequest) []*kvrpcpb.LockInfo { return scanLocks },
				onCheck: func(req *kvrpcpb.CheckTxnStatusRequest) {
					checkReqs = append(checkReqs, req)
				},
			}
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	s := store.(tikv.Storage)

	liveTS, err := s.CurrentTimestamp(oracle.GlobalTxnScope)
	require.NoError(t, err)
	// Prewrite two live primaries under the same liveTS so CheckTxnStatus sees live locks.
	prewriteMockLocks(t, s, regionID, liveTS, 60000, []*kvrpcpb.Mutation{
		{Key: []byte("p1"), Op: kvrpcpb.Op_Put, Value: []byte("v")},
	})
	prewriteMockLocks(t, s, regionID, liveTS, 60000, []*kvrpcpb.Mutation{
		{Key: []byte("p2"), Op: kvrpcpb.Op_Put, Value: []byte("v")},
	})

	manager := keyspace.NewMockManager(gomock.NewController(t))
	manager.EXPECT().GetKeyspaceByID(gomock.Any(), uint32(1)).Return(&keyspacepb.KeyspaceMeta{Name: "test"}, nil).AnyTimes()
	manager.EXPECT().GetStorage(gomock.Any(), "test").Return(store, nil).AnyTimes()
	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	t.Cleanup(func() { appcontext.SetService(appcontext.KeyspaceManager, previous) })
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)

	// Two locks sharing TxnID but with distinct primaries must not be folded.
	scanLocks = []*kvrpcpb.LockInfo{
		{Key: []byte("k1"), PrimaryLock: []byte("p1"), LockVersion: liveTS, LockType: kvrpcpb.Op_Put, LockTtl: 60000},
		{Key: []byte("k2"), PrimaryLock: []byte("p2"), LockVersion: liveTS, LockType: kvrpcpb.Op_Put, LockTtl: 60000},
	}
	_, err = NewDataLockResolver().ResolveDataLocks(ctx, 1, regionID, liveTS, nil)
	require.NoError(t, err)
	require.Len(t, checkReqs, 2)
	primaries := map[string]bool{}
	for _, req := range checkReqs {
		primaries[string(req.PrimaryKey)] = true
	}
	require.Equal(t, map[string]bool{"p1": true, "p2": true}, primaries)

	// A TTL == 0 lock must remain unfolded and trigger forced rollback (CurrentTs == MaxUint64)
	// even when paired with a TTL > 0 lock of the same (TxnID, Primary).
	checkReqs = nil
	scanLocks = []*kvrpcpb.LockInfo{
		{Key: []byte("k1"), PrimaryLock: []byte("p1"), LockVersion: liveTS, LockType: kvrpcpb.Op_Put, LockTtl: 60000},
		{Key: []byte("p1"), PrimaryLock: []byte("p1"), LockVersion: liveTS, LockType: kvrpcpb.Op_Put, LockTtl: 0},
	}
	_, err = NewDataLockResolver().ResolveDataLocks(ctx, 1, regionID, liveTS, nil)
	require.NoError(t, err)
	foundForceRollback := false
	for _, req := range checkReqs {
		if req.CurrentTs == math.MaxUint64 {
			foundForceRollback = true
		}
	}
	require.True(t, foundForceRollback, "expected TTL == 0 lock to issue forced CheckTxnStatus with MaxUint64")
}

type hijackCheckClient struct {
	tikv.Client
	onScan  func(*kvrpcpb.ScanLockRequest) []*kvrpcpb.LockInfo
	onCheck func(*kvrpcpb.CheckTxnStatusRequest)
}

func (c *hijackCheckClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	switch req.Type {
	case tikvrpc.CmdScanLock:
		return &tikvrpc.Response{Resp: &kvrpcpb.ScanLockResponse{Locks: c.onScan(req.ScanLock())}}, nil
	case tikvrpc.CmdCheckTxnStatus:
		c.onCheck(req.CheckTxnStatus())
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func TestResolveDataLocksCachesKeyspaceStorage(t *testing.T) {
	wrapper := &kvrpcpb.LockInfo{LockType: kvrpcpb.Op_SharedLock}
	for i := range scanLockLimit {
		wrapper.SharedLockInfos = append(wrapper.SharedLockInfos, &kvrpcpb.LockInfo{
			Key: []byte("m"), LockType: kvrpcpb.Op_Lock, LockVersion: uint64(i + 1),
		})
	}
	ctx := context.Background()
	var regionID uint64
	var starts [][]byte
	store, err := mockstore.NewMockStore(
		mockstore.WithClusterInspector(func(c testutils.Cluster) { _, _, regionID = mockstore.BootstrapWithSingleStore(c) }),
		mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
			return lockScanClient{c, func(scan *kvrpcpb.ScanLockRequest) []*kvrpcpb.LockInfo {
				starts = append(starts, scan.StartKey)
				if len(scan.StartKey) == 0 {
					return []*kvrpcpb.LockInfo{wrapper}
				}
				return nil
			}}
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	meta := &keyspacepb.KeyspaceMeta{Name: "test"}
	lookupErr := errors.New("transient pd error")
	manager := keyspace.NewMockManager(gomock.NewController(t))
	gomock.InOrder(
		manager.EXPECT().GetKeyspaceByID(ctx, uint32(1)).Return(nil, lookupErr).Times(1),
		manager.EXPECT().GetKeyspaceByID(ctx, uint32(1)).Return(meta, nil).Times(1),
		manager.EXPECT().GetStorage(ctx, meta.Name).Return(store, nil).Times(1),
	)
	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	t.Cleanup(func() { appcontext.SetService(appcontext.KeyspaceManager, previous) })
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)

	r := NewDataLockResolver()
	_, err = r.ResolveDataLocks(ctx, 1, regionID, 2000, nil)
	require.ErrorIs(t, err, lookupErr)

	next, err := r.ResolveDataLocks(ctx, 1, regionID, 2000, nil)
	require.NoError(t, err)
	require.Equal(t, []byte{'m', 0}, next)

	next, err = r.ResolveDataLocks(ctx, 1, regionID, 2000, next)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Len(t, starts, 2)
}

func TestResolveTailSharedLockFoundCounterNoDoubleCount(t *testing.T) {
	ctx := context.Background()
	pageLocks := make([]*kvrpcpb.LockInfo, 0, scanLockLimit)
	for i := range scanLockLimit - 1 {
		pageLocks = append(pageLocks, &kvrpcpb.LockInfo{
			Key:         []byte(fmt.Sprintf("k%04d", i)),
			PrimaryLock: []byte("p"),
			LockVersion: 10,
			LockType:    kvrpcpb.Op_Put,
			LockTtl:     1,
		})
	}
	truncatedTail := &kvrpcpb.LockInfo{
		Key:      []byte("s"),
		LockType: kvrpcpb.Op_SharedLock,
		SharedLockInfos: []*kvrpcpb.LockInfo{
			{Key: []byte("s"), PrimaryLock: []byte("ps1"), LockVersion: 20, LockType: kvrpcpb.Op_Lock, LockTtl: 1},
		},
	}
	pageLocks = append(pageLocks, truncatedTail)
	fullTail := &kvrpcpb.LockInfo{
		Key:      []byte("s"),
		LockType: kvrpcpb.Op_SharedLock,
		SharedLockInfos: []*kvrpcpb.LockInfo{
			{Key: []byte("s"), PrimaryLock: []byte("ps1"), LockVersion: 20, LockType: kvrpcpb.Op_Lock, LockTtl: 1},
			{Key: []byte("s"), PrimaryLock: []byte("ps2"), LockVersion: 21, LockType: kvrpcpb.Op_Lock, LockTtl: 1},
			{Key: []byte("s"), PrimaryLock: []byte("ps3"), LockVersion: 22, LockType: kvrpcpb.Op_Lock, LockTtl: 1},
		},
	}

	var regionID uint64
	var pageScans, pointScans int
	store, err := mockstore.NewMockStore(
		mockstore.WithClusterInspector(func(c testutils.Cluster) { _, _, regionID = mockstore.BootstrapWithSingleStore(c) }),
		mockstore.WithClientHijacker(func(c tikv.Client) tikv.Client {
			return lockScanClient{c, func(scan *kvrpcpb.ScanLockRequest) []*kvrpcpb.LockInfo {
				if scan.Limit == 0 && bytes.Equal(scan.StartKey, []byte("s")) {
					pointScans++
					return []*kvrpcpb.LockInfo{fullTail}
				}
				pageScans++
				if len(scan.StartKey) == 0 {
					return pageLocks
				}
				return nil
			}}
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	meta := &keyspacepb.KeyspaceMeta{Name: "test"}
	manager := keyspace.NewMockManager(gomock.NewController(t))
	manager.EXPECT().GetKeyspaceByID(ctx, uint32(1)).Return(meta, nil).Times(1)
	manager.EXPECT().GetStorage(ctx, meta.Name).Return(store, nil).Times(1)
	previous, _ := appcontext.TryGetService[keyspace.Manager](appcontext.KeyspaceManager)
	t.Cleanup(func() { appcontext.SetService(appcontext.KeyspaceManager, previous) })
	appcontext.SetService[keyspace.Manager](appcontext.KeyspaceManager, manager)

	foundBefore := testutil.ToFloat64(metricResolveLockFoundCounter)
	err = NewLockerResolver().Resolve(ctx, 1, regionID, 2000)
	require.NoError(t, err)
	require.Equal(t, 2, pageScans)
	require.Equal(t, 1, pointScans)
	require.Equal(t, foundBefore+float64(scanLockLimit-1+len(fullTail.SharedLockInfos)), testutil.ToFloat64(metricResolveLockFoundCounter))
}
