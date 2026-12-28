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

package cli

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config/kerneltype"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/keyspace"
	"github.com/pingcap/ticdc/pkg/txnutil/gc"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore/tikv"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	pdgc "github.com/tikv/pd/client/clients/gc"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type resetPDClient struct {
	*gc.MockPDClient
	*keyspace.MockManager
}

func (c *resetPDClient) Close() { c.MockManager.Close() }

type failedResetGCClient struct{ pdgc.GCStatesClient }

func (failedResetGCClient) DeleteGCBarrier(context.Context, string) (*pdgc.GCBarrierInfo, error) {
	return nil, context.DeadlineExceeded
}

func TestUnsafeResetKeyspaceGC(t *testing.T) {
	if kerneltype.IsClassic() {
		t.Skip("keyspace GC only applies to Next-Gen")
	}
	for _, tc := range []struct {
		name                   string
		legacy, partialFailure bool
	}{
		{name: "native"},
		{name: "legacy", legacy: true},
		{name: "native partial failure", partialFailure: true},
		{name: "legacy partial failure", legacy: true, partialFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cmd := &cobra.Command{}
			cmd.SetContext(ctx)
			var output bytes.Buffer
			cmd.SetOut(&output)
			o := newUnsafeResetOptions()
			o.addFlags(cmd)
			if tc.legacy {
				require.NoError(t, cmd.ParseFlags([]string{"--legacy-safepoint"}))
			}

			ctrl := gomock.NewController(t)
			cli := etcd.NewMockClient(ctrl)
			o.etcdClient = &etcd.CDCEtcdClientImpl{Client: cli, ClusterID: o.clusterID}
			serviceID := o.etcdClient.GetGCServiceID()
			pd := &resetPDClient{&gc.MockPDClient{}, keyspace.NewMockManager(ctrl)}
			o.pdClient = pd
			pd.EXPECT().Close()
			cli.EXPECT().Close()
			feeds := &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{}}
			addFeed := func(ks, name string) {
				key := etcd.GetEtcdKeyChangeFeedInfo(o.clusterID, common.NewChangeFeedDisplayName(name, ks))
				feeds.Kvs = append(feeds.Kvs, &mvccpb.KeyValue{Key: []byte(key)})
			}
			addFeed("healthy", "one")
			addFeed("healthy", "two")
			meta := func(id uint32) *keyspacepb.KeyspaceMeta {
				return &keyspacepb.KeyspaceMeta{Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id}}
			}
			pd.EXPECT().LoadKeyspace(ctx, "healthy").Return(meta(42), nil)
			if tc.partialFailure {
				addFeed("unknown", "one")
				addFeed("blocked", "one")
				pd.EXPECT().LoadKeyspace(ctx, "unknown").Return(nil, context.DeadlineExceeded)
				pd.EXPECT().LoadKeyspace(ctx, "blocked").Return(meta(43), nil)
			}
			gomock.InOrder(
				cli.EXPECT().Get(ctx, etcd.CaptureInfoKeyPrefix(o.clusterID), gomock.Any()).Return(&clientv3.GetResponse{}, nil),
				cli.EXPECT().Get(ctx, gomock.Any(), gomock.Any()).Return(feeds, nil),
				cli.EXPECT().Delete(ctx, gomock.Any(), gomock.Any()).Return(&clientv3.DeleteResponse{}, nil),
			)

			native := tikv.NewMockPD(nil).GetGCStatesClient(42)
			_, err := native.SetGCBarrier(ctx, serviceID, 100, time.Minute)
			require.NoError(t, err)
			var deleted []uint32
			pd.GetGCStatesClientFunc = func(id uint32) pdgc.GCStatesClient {
				require.False(t, tc.legacy)
				if id == 43 {
					return failedResetGCClient{}
				}
				require.Equal(t, uint32(42), id)
				return native
			}
			pd.DeleteServiceSafePointV2Func = func(_ context.Context, id uint32, service string) (uint64, error) {
				require.True(t, tc.legacy)
				require.Equal(t, serviceID, service)
				deleted = append(deleted, id)
				if id == 43 {
					return 0, context.DeadlineExceeded
				}
				return 0, nil
			}

			err = o.run(cmd)
			if tc.partialFailure {
				require.ErrorIs(t, err, errors.ErrDeleteServiceSafepointFailed)
				require.ErrorContains(t, err, "blocked (delete), unknown (lookup)")
				require.Empty(t, output.String())
			} else {
				require.NoError(t, err)
				require.Contains(t, output.String(), "reset and all metadata truncated")
			}
			if tc.legacy {
				want := []uint32{42}
				if tc.partialFailure {
					want = append(want, 43)
				}
				require.ElementsMatch(t, want, deleted)
			} else {
				barrier, err := native.DeleteGCBarrier(ctx, serviceID)
				require.NoError(t, err)
				require.Nil(t, barrier)
			}
		})
	}
}
