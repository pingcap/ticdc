// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package state

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestExecutorBindingFencesLateReceiptsAndPreservesStatus(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := etcd.NewMockCDCEtcdClient(ctrl)
	raw := etcd.NewMockClient(ctrl)
	client.EXPECT().GetEtcdClient().Return(raw).AnyTimes()
	client.EXPECT().GetClusterID().Return("test").AnyTimes()
	repo := &Repository{Client: client}
	id := common.NewChangeFeedIDWithName("snapshot", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{ChangefeedID: id, Epoch: 2, State: config.StateNormal}
	data, err := info.Marshal()
	require.NoError(t, err)
	raw.EXPECT().Get(gomock.Any(), gomock.Any()).Return(&clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Value: []byte(data), ModRevision: 7}}}, nil).AnyTimes()
	old := &protocol.State{Generation: "g", SnapshotID: "g", SnapshotTS: 42, Executor: "original", InputDigest: "frozen"}
	next := *old
	next.Executor = "replacement"
	client.EXPECT().GetChangeFeedStatus(gomock.Any(), id).Return(&config.ChangeFeedStatus{Snapshot: old}, int64(9), nil)
	require.ErrorContains(t, repo.SaveSnapshot(context.Background(), id, 2, &next), "executor changed")
	client.EXPECT().GetChangeFeedStatus(gomock.Any(), id).Return(&config.ChangeFeedStatus{Snapshot: old, CheckpointTs: 42, Progress: config.ProgressStopping}, int64(10), nil)
	raw.EXPECT().Txn(gomock.Any(), gomock.Len(2), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ []clientv3.Cmp, ops []clientv3.Op, _ []clientv3.Op) (*clientv3.TxnResponse, error) {
		var got config.ChangeFeedStatus
		require.NoError(t, got.Unmarshal(ops[0].ValueBytes()))
		require.Equal(t, uint64(42), got.CheckpointTs)
		require.Equal(t, config.ProgressStopping, got.Progress)
		require.Equal(t, "replacement", got.Snapshot.Executor)
		return &clientv3.TxnResponse{Succeeded: true}, nil
	})
	require.NoError(t, repo.Bind(context.Background(), id, 2, &next, "original"))
	client.EXPECT().GetChangeFeedStatus(gomock.Any(), id).Return(&config.ChangeFeedStatus{Snapshot: &next}, int64(11), nil)
	require.ErrorContains(t, repo.SaveSnapshot(context.Background(), id, 2, old), "executor changed")
}

func TestPausedSnapshotRemainsReadableButCannotWrite(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := etcd.NewMockCDCEtcdClient(ctrl)
	raw := etcd.NewMockClient(ctrl)
	id := common.NewChangeFeedIDWithName("paused", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{ChangefeedID: id, Epoch: 2, State: config.StateStopped}
	next := &protocol.State{SnapshotID: "snapshot", SnapshotTS: 42, Phase: "APPLYING"}
	client.EXPECT().GetClusterID().Return("test").AnyTimes()
	client.EXPECT().GetEtcdClient().Return(raw).AnyTimes()
	data, err := info.Marshal()
	require.NoError(t, err)
	status, err := (&config.ChangeFeedStatus{Snapshot: next}).Marshal()
	require.NoError(t, err)
	response := func(v string) *pb.ResponseOp {
		return &pb.ResponseOp{Response: &pb.ResponseOp_ResponseRange{ResponseRange: &pb.RangeResponse{Kvs: []*mvccpb.KeyValue{{Value: []byte(v)}}}}}
	}
	raw.EXPECT().Txn(gomock.Any(), gomock.Nil(), gomock.Len(2), gomock.Nil()).Return(&clientv3.TxnResponse{Responses: []*pb.ResponseOp{response(data), response(status)}}, nil).Times(2)
	repo := &Repository{Client: client}
	got, err := repo.LoadSnapshot(context.Background(), id, 2)
	require.NoError(t, err)
	require.Equal(t, next, got)
	repo.RequireRunning = true
	_, err = repo.LoadSnapshot(context.Background(), id, 2)
	require.ErrorContains(t, err, "stale snapshot owner")
	raw.EXPECT().Get(gomock.Any(), gomock.Any()).Return(&clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Value: []byte(data), ModRevision: 7}}}, nil)
	require.ErrorContains(t, repo.SaveSnapshot(context.Background(), id, 2, next), "no longer active")
}

func TestTargetPreparationIntentCannotBeReset(t *testing.T) {
	ctrl := gomock.NewController(t)
	client, raw := etcd.NewMockCDCEtcdClient(ctrl), etcd.NewMockClient(ctrl)
	client.EXPECT().GetEtcdClient().Return(raw).AnyTimes()
	client.EXPECT().GetClusterID().Return("test").AnyTimes()
	id := common.NewChangeFeedIDWithName("sql", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{ChangefeedID: id, Epoch: 2, State: config.StateNormal}
	data, err := info.Marshal()
	require.NoError(t, err)
	raw.EXPECT().Get(gomock.Any(), gomock.Any()).Return(&clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Value: []byte(data), ModRevision: 7}}}, nil)
	old := &protocol.State{Generation: "g", SnapshotID: "g", SnapshotTS: 42, TargetPreparationStarted: true}
	next := *old
	next.TargetPreparationStarted = false
	client.EXPECT().GetChangeFeedStatus(gomock.Any(), id).Return(&config.ChangeFeedStatus{Snapshot: old}, int64(1), nil)
	require.ErrorContains(t, (&Repository{Client: client}).SaveSnapshot(t.Context(), id, 2, &next), "cannot reset")
}
