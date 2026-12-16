// Copyright 2024 PingCAP, Inc.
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

package changefeed

import (
	"context"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/errors"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestGetAllChangefeeds(t *testing.T) {
	ctrl := gomock.NewController(t)
	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()

	// get changefeeds failed
	backend := NewEtcdBackend(cdcClient)
	cdcClient.EXPECT().GetChangefeedInfoAndStatus(gomock.Any()).Return(int64(0), nil, nil, errors.New("get key failed")).Times(1)
	resp, err := backend.GetAllChangefeeds(context.Background())
	require.Nil(t, resp)
	require.NotNil(t, err)

	// info unmarshal failed, changefeed will be ignored
	cdcClient.EXPECT().GetChangefeedInfoAndStatus(gomock.Any()).Return(
		int64(0),
		map[common.ChangeFeedDisplayName]*mvccpb.KeyValue{
			{Name: "test", Keyspace: "default"}: {Key: []byte("/tidb/cdc/default/default/changefeed/info/test"), Value: []byte("{}")},
		},
		map[common.ChangeFeedDisplayName]*mvccpb.KeyValue{
			{Name: "test", Keyspace: "default"}: {Key: []byte("/tidb/cdc/default/default/changefeed/info/test"), Value: []byte("invalid json")},
		},
		nil,
	).Times(1)
	resp, err = backend.GetAllChangefeeds(context.Background())
	require.NotNil(t, resp)
	require.Nil(t, err)
	require.Len(t, resp, 0)

	// status unmarshal failed, changefeed will not be ignored, and the checkpoint ts will be the start ts
	// the old version of changefeed without gid
	cdcClient.EXPECT().GetChangefeedInfoAndStatus(gomock.Any()).Return(
		int64(0),
		map[common.ChangeFeedDisplayName]*mvccpb.KeyValue{
			{Name: "test", Keyspace: "default"}: {Key: []byte("/tidb/cdc/default/default/changefeed/info/test"), Value: []byte("}{")},
		},
		map[common.ChangeFeedDisplayName]*mvccpb.KeyValue{
			{Name: "test", Keyspace: "default"}: {Key: []byte("/tidb/cdc/default/default/changefeed/info/test"), Value: []byte(`{"changefeed-id":"test", "start-ts": 1}`)},
		},
		nil,
	).Times(1)
	// put the gid and status
	etcdClient.EXPECT().Put(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).Times(2)
	resp, err = backend.GetAllChangefeeds(context.Background())
	require.NotNil(t, resp)
	require.Nil(t, err)
	require.Len(t, resp, 1)
	for _, v := range resp {
		require.Equal(t, uint64(1), v.Status.CheckpointTs)
		require.Equal(t, config.ProgressNone, v.Status.Progress)
	}

	// has no info, changefeed will be ignored
	cdcClient.EXPECT().GetChangefeedInfoAndStatus(gomock.Any()).Return(
		int64(0),
		map[common.ChangeFeedDisplayName]*mvccpb.KeyValue{
			{Name: "test", Keyspace: "default"}: {Key: []byte("/tidb/cdc/default/default/changefeed/info/test"), Value: []byte("{}")},
		},
		nil,
		nil,
	).Times(1)
	resp, err = backend.GetAllChangefeeds(context.Background())
	require.NotNil(t, resp)
	require.Nil(t, err)
	require.Len(t, resp, 0)
}

func TestCreateChangefeed(t *testing.T) {
	ctrl := gomock.NewController(t)
	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	// create changefeeds failed
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(nil, errors.New("txn failed")).Times(1)
	require.NotNil(t, backend.CreateChangefeed(context.Background(), &config.ChangeFeedInfo{}))

	// txn fail
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&clientv3.TxnResponse{Succeeded: false}, nil).Times(1)
	require.NotNil(t, backend.CreateChangefeed(context.Background(), &config.ChangeFeedInfo{}))

	// txn success
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Len(2), gomock.Len(2), gomock.Any()).
		Return(&clientv3.TxnResponse{Succeeded: true}, nil).Times(1)
	require.Nil(t, backend.CreateChangefeed(context.Background(), &config.ChangeFeedInfo{}))
}

func TestUpdateChangefeed(t *testing.T) {
	ctrl := gomock.NewController(t)
	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)
	cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, common.ChangeFeedID) (*config.ChangeFeedStatus, int64, error) {
		return &config.ChangeFeedStatus{}, 1, nil
	}).AnyTimes()

	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, errors.New("txn failed")).Times(1)
	require.NotNil(t, backend.UpdateChangefeed(context.Background(), &config.ChangeFeedInfo{}, 0, config.ProgressStopping))

	// txn fail
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&clientv3.TxnResponse{Succeeded: false}, nil).Times(20)
	require.NotNil(t, backend.UpdateChangefeed(context.Background(), &config.ChangeFeedInfo{}, 0, config.ProgressStopping))

	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Len(1), NewFuncMatcher(func(i any) bool {
		ops := i.([]clientv3.Op)
		require.Len(t, ops, 2)
		require.True(t, ops[0].IsPut())
		require.True(t, ops[1].IsPut())
		return true
	}), gomock.Any()).Return(&clientv3.TxnResponse{Succeeded: true}, nil).Times(1)
	require.Nil(t, backend.UpdateChangefeed(context.Background(), &config.ChangeFeedInfo{}, 2, config.ProgressStopping))
}

func TestBumpChangefeedEpoch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	regionThreshold := 20
	info := &config.ChangeFeedInfo{
		ChangefeedID: changefeedID,
		Config: &config.ReplicaConfig{
			Scheduler: &config.ChangefeedSchedulerConfig{
				RegionThreshold: &regionThreshold,
			},
		},
		State: config.StateStopped,
		Epoch: 8,
	}
	value, err := info.Marshal()
	require.NoError(t, err)
	infoKey := etcd.GetEtcdKeyChangeFeedInfo("test-cluster-id", changefeedID.DisplayName)

	etcdClient.EXPECT().
		Get(gomock.Any(), infoKey).
		Return(&clientv3.GetResponse{
			Kvs: []*mvccpb.KeyValue{{
				Value:       []byte(value),
				ModRevision: 3,
			}},
		}, nil).
		Times(1)
	etcdClient.EXPECT().
		Txn(gomock.Any(), gomock.Len(1), NewFuncMatcher(func(i any) bool {
			ops := i.([]clientv3.Op)
			require.Len(t, ops, 1)
			require.True(t, ops[0].IsPut())
			persistedInfo := &config.ChangeFeedInfo{}
			require.NoError(t, persistedInfo.Unmarshal(ops[0].ValueBytes()))
			require.NotNil(t, persistedInfo.Config.Scheduler.RegionCountPerSpan)
			require.NotZero(t, *persistedInfo.Config.Scheduler.RegionCountPerSpan)
			return true
		}), gomock.Len(0)).
		Return(&clientv3.TxnResponse{Succeeded: true}, nil).
		Times(1)

	normalState := config.StateNormal
	got, err := backend.BumpChangefeedEpoch(context.Background(), changefeedID, 7, EpochBumpOptions{
		State: &normalState,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(9), got.Epoch)
	require.Equal(t, config.StateNormal, got.State)
	require.NotNil(t, got.Config.Scheduler.RegionCountPerSpan)
	require.NotZero(t, *got.Config.Scheduler.RegionCountPerSpan)
}

func TestBumpChangefeedEpochUpdatesStatus(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{
		ChangefeedID: changefeedID,
		Config:       config.GetDefaultReplicaConfig(),
		Epoch:        8,
	}
	value, err := info.Marshal()
	require.NoError(t, err)
	infoKey := etcd.GetEtcdKeyChangeFeedInfo("test-cluster-id", changefeedID.DisplayName)
	persistedStatus := &config.ChangeFeedStatus{
		CheckpointTs: 200,
		Progress:     config.ProgressNone,
	}

	etcdClient.EXPECT().
		Get(gomock.Any(), infoKey).
		Return(&clientv3.GetResponse{
			Kvs: []*mvccpb.KeyValue{{
				Value:       []byte(value),
				ModRevision: 3,
			}},
		}, nil).
		Times(1)
	cdcClient.EXPECT().
		GetChangeFeedStatus(gomock.Any(), changefeedID).
		Return(persistedStatus, int64(5), nil).
		Times(1)
	etcdClient.EXPECT().
		Txn(gomock.Any(), gomock.Len(2), NewFuncMatcher(func(i any) bool {
			ops := i.([]clientv3.Op)
			require.Len(t, ops, 2)
			require.True(t, ops[0].IsPut())
			require.True(t, ops[1].IsPut())
			status := &config.ChangeFeedStatus{}
			require.NoError(t, status.Unmarshal(ops[1].ValueBytes()))
			require.Equal(t, uint64(300), status.CheckpointTs)
			require.Equal(t, config.ProgressStopping, status.Progress)
			return true
		}), gomock.Len(0)).
		Return(&clientv3.TxnResponse{Succeeded: true}, nil).
		Times(1)

	got, err := backend.BumpChangefeedEpoch(context.Background(), changefeedID, 9, EpochBumpOptions{
		UpdateStatus: true,
		CheckpointTs: 300,
		Progress:     config.ProgressStopping,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(9), got.Epoch)
}

func TestResumeChangefeed(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{
		ChangefeedID: changefeedID,
		Config:       config.GetDefaultReplicaConfig(),
		State:        config.StateFailed,
		Error:        &config.RunningError{Message: "old error"},
		Epoch:        8,
	}
	value, err := info.Marshal()
	require.NoError(t, err)
	infoKey := etcd.GetEtcdKeyChangeFeedInfo("test-cluster-id", changefeedID.DisplayName)
	persistedStatus := &config.ChangeFeedStatus{
		CheckpointTs: 200,
		Progress:     config.ProgressStopping,
	}

	etcdClient.EXPECT().
		Get(gomock.Any(), infoKey).
		Return(&clientv3.GetResponse{
			Kvs: []*mvccpb.KeyValue{{
				Value:       []byte(value),
				ModRevision: 3,
			}},
		}, nil).
		Times(1)
	cdcClient.EXPECT().
		GetChangeFeedStatus(gomock.Any(), changefeedID).
		Return(persistedStatus, int64(5), nil).
		Times(1)
	etcdClient.EXPECT().
		Txn(gomock.Any(), gomock.Len(2), NewFuncMatcher(func(i any) bool {
			ops := i.([]clientv3.Op)
			require.Len(t, ops, 2)
			require.True(t, ops[0].IsPut())
			require.True(t, ops[1].IsPut())

			persistedInfo := &config.ChangeFeedInfo{}
			require.NoError(t, persistedInfo.Unmarshal(ops[0].ValueBytes()))
			require.Equal(t, uint64(9), persistedInfo.Epoch)
			require.Equal(t, config.StateNormal, persistedInfo.State)
			require.Nil(t, persistedInfo.Error)

			status := &config.ChangeFeedStatus{}
			require.NoError(t, status.Unmarshal(ops[1].ValueBytes()))
			require.Equal(t, uint64(300), status.CheckpointTs)
			require.Equal(t, config.ProgressNone, status.Progress)
			return true
		}), gomock.Len(0)).
		Return(&clientv3.TxnResponse{Succeeded: true}, nil).
		Times(1)

	got, err := backend.ResumeChangefeed(context.Background(), changefeedID, 9, 300)
	require.NoError(t, err)
	require.Equal(t, uint64(9), got.Epoch)
	require.Equal(t, config.StateNormal, got.State)
	require.Nil(t, got.Error)
}

func TestBumpChangefeedEpochRetriesOnCASConflict(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	firstInfo := &config.ChangeFeedInfo{
		ChangefeedID: changefeedID,
		Config:       config.GetDefaultReplicaConfig(),
		Epoch:        8,
	}
	firstValue, err := firstInfo.Marshal()
	require.NoError(t, err)
	secondInfo := &config.ChangeFeedInfo{
		ChangefeedID: changefeedID,
		Config:       config.GetDefaultReplicaConfig(),
		Epoch:        9,
	}
	secondValue, err := secondInfo.Marshal()
	require.NoError(t, err)
	infoKey := etcd.GetEtcdKeyChangeFeedInfo("test-cluster-id", changefeedID.DisplayName)

	etcdClient.EXPECT().
		Get(gomock.Any(), infoKey).
		Return(&clientv3.GetResponse{
			Kvs: []*mvccpb.KeyValue{{
				Value:       []byte(firstValue),
				ModRevision: 3,
			}},
		}, nil).
		Times(1)
	etcdClient.EXPECT().
		Txn(gomock.Any(), gomock.Len(1), gomock.Len(1), gomock.Len(0)).
		Return(&clientv3.TxnResponse{Succeeded: false}, nil).
		Times(1)
	etcdClient.EXPECT().
		Get(gomock.Any(), infoKey).
		Return(&clientv3.GetResponse{
			Kvs: []*mvccpb.KeyValue{{
				Value:       []byte(secondValue),
				ModRevision: 4,
			}},
		}, nil).
		Times(1)
	etcdClient.EXPECT().
		Txn(gomock.Any(), gomock.Len(1), gomock.Len(1), gomock.Len(0)).
		Return(&clientv3.TxnResponse{Succeeded: true}, nil).
		Times(1)

	got, err := backend.BumpChangefeedEpoch(context.Background(), changefeedID, 7, EpochBumpOptions{})
	require.NoError(t, err)
	require.Equal(t, uint64(10), got.Epoch)
}

func TestPauseChangefeed(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	info := &config.ChangeFeedInfo{ChangefeedID: changefeedID, State: config.StateNormal}
	status := &config.ChangeFeedStatus{Progress: config.ProgressStopping}

	data, err := info.Marshal()
	require.NoError(t, err)
	etcdClient.EXPECT().Get(gomock.Any(), gomock.Any()).Return(&clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Value: []byte(data), ModRevision: 7}}}, nil).Times(3)
	cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), changefeedID).Return(nil, int64(0), context.DeadlineExceeded)
	require.ErrorIs(t, backend.PauseChangefeed(context.Background(), changefeedID), context.DeadlineExceeded)
	cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), changefeedID).Return(status, int64(8), nil)
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Len(2), gomock.Any(), gomock.Any()).Return(&clientv3.TxnResponse{}, nil)
	cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), changefeedID).Return(&config.ChangeFeedStatus{CheckpointTs: 42}, int64(9), nil)
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Len(2), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ []clientv3.Cmp, ops []clientv3.Op, _ []clientv3.Op) (*clientv3.TxnResponse, error) {
		var got config.ChangeFeedStatus
		require.NoError(t, got.Unmarshal(ops[1].ValueBytes()))
		require.EqualValues(t, 42, got.CheckpointTs)
		require.Equal(t, config.ProgressStopping, got.Progress)
		return &clientv3.TxnResponse{Succeeded: true}, nil
	})
	err = backend.PauseChangefeed(context.Background(), changefeedID)
	require.Nil(t, err)
}

func TestDeleteChangefeed(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)

	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), NewFuncMatcher(func(i interface{}) bool {
		ops := i.([]clientv3.Op)
		require.Len(t, ops, 2)
		require.True(t, ops[0].IsDelete())
		require.True(t, ops[1].IsDelete())
		return true
	}), gomock.Any()).Return(&clientv3.TxnResponse{Succeeded: true}, nil).Times(1)

	err := backend.DeleteChangefeed(context.Background(), changefeedID)
	require.Nil(t, err)
}

func TestSetChangefeedProgress(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)
	status := &config.ChangeFeedStatus{Progress: config.ProgressNone}

	cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), changefeedID).Return(status, int64(0), nil).Times(1)
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(&clientv3.TxnResponse{Succeeded: true}, nil).Times(1)

	err := backend.SetChangefeedProgress(context.Background(), changefeedID, config.ProgressRemoving)
	require.Nil(t, err)
}

func TestSetChangefeedProgressRetriesOnCASConflict(t *testing.T) {
	// Scenario: SetChangefeedProgress races with another writer updating the same etcd key.
	// Steps:
	// 1) First CAS attempt fails (TxnResponse.Succeeded=false) due to ModRevision mismatch.
	// 2) The function retries (re-reads status + re-attempts Txn) and succeeds.
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)

	changefeedID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)

	// The first read observes modRevision=1; CAS fails. The second read observes modRevision=2; CAS succeeds.
	cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), changefeedID).
		Return(&config.ChangeFeedStatus{Progress: config.ProgressNone}, int64(1), nil).Times(1)
	cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), changefeedID).
		Return(&config.ChangeFeedStatus{Progress: config.ProgressNone}, int64(2), nil).Times(1)

	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&clientv3.TxnResponse{Succeeded: false}, nil).Times(1)
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(&clientv3.TxnResponse{Succeeded: true}, nil).Times(1)

	err := backend.SetChangefeedProgress(context.Background(), changefeedID, config.ProgressRemoving)
	require.NoError(t, err)
}

func TestSetChangefeedProgressPreservesRemoving(t *testing.T) {
	// Verify a completed pause cannot clear ProgressRemoving.
	// false: progress is already ProgressRemoving when pause tries to clear it.
	// true: progress changes from ProgressStopping to ProgressRemoving while pause tries to clear it.
	for _, conflict := range []bool{false, true} {
		name := "already removing"
		if conflict {
			name = "remove wins while clearing progress"
		}
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
			etcdClient := etcd.NewMockClient(ctrl)
			cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
			cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
			backend := NewEtcdBackend(cdcClient)
			cfID := common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName)

			if conflict {
				cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), cfID).
					Return(&config.ChangeFeedStatus{Progress: config.ProgressStopping}, int64(1), nil)
				etcdClient.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
					Return(&clientv3.TxnResponse{Succeeded: false}, nil)
			}
			cdcClient.EXPECT().GetChangeFeedStatus(gomock.Any(), cfID).
				Return(&config.ChangeFeedStatus{Progress: config.ProgressRemoving}, int64(2), nil)

			require.NoError(t, backend.SetChangefeedProgress(context.Background(), cfID, config.ProgressNone))
		})
	}
}

func checkpointReadResponse(t *testing.T, n int, status *config.ChangeFeedStatus, revision int64) *clientv3.TxnResponse {
	t.Helper()
	value, err := status.Marshal()
	require.NoError(t, err)
	resp := &clientv3.TxnResponse{Succeeded: true}
	for range n {
		resp.Responses = append(resp.Responses, &etcdserverpb.ResponseOp{
			Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: &etcdserverpb.RangeResponse{
				Kvs: []*mvccpb.KeyValue{{Value: []byte(value), ModRevision: revision}},
			}},
		})
	}
	return resp
}

func TestUpdateChangefeedCheckpointTs(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cdcClient := etcd.NewMockCDCEtcdClient(ctrl)
	etcdClient := etcd.NewMockClient(ctrl)
	cdcClient.EXPECT().GetEtcdClient().Return(etcdClient).AnyTimes()
	cdcClient.EXPECT().GetClusterID().Return("test-cluster-id").AnyTimes()
	backend := NewEtcdBackend(cdcClient)
	cps := map[common.ChangeFeedID]uint64{
		common.NewChangeFeedIDWithName("test1", common.DefaultKeyspaceName): 100,
	}
	etcdClient.EXPECT().Txn(gomock.Any(), nil, gomock.Len(1), nil).
		Return(checkpointReadResponse(t, 1, &config.ChangeFeedStatus{}, 1), nil).Times(20)
	etcdClient.EXPECT().Txn(gomock.Any(), gomock.Len(1), gomock.Len(1), nil).
		Return(&clientv3.TxnResponse{Succeeded: false}, nil).Times(20)
	err := backend.UpdateChangefeedCheckpointTs(context.Background(), cps)
	require.NotNil(t, err)

	cps = make(map[common.ChangeFeedID]uint64)
	for i := 0; i < 129; i++ {
		cps[common.NewChangeFeedIDWithName(fmt.Sprintf("%d", i), common.DefaultKeyspaceName)] = 100
	}
	for _, size := range []int{128, 1} {
		etcdClient.EXPECT().Txn(gomock.Any(), nil, gomock.Len(size), nil).
			Return(checkpointReadResponse(t, size, &config.ChangeFeedStatus{}, 1), nil)
		etcdClient.EXPECT().Txn(gomock.Any(), gomock.Len(size), gomock.Len(size), nil).
			Return(&clientv3.TxnResponse{Succeeded: true}, nil)
	}
	err = backend.UpdateChangefeedCheckpointTs(context.Background(), cps)
	require.Nil(t, err)
}

type FuncMarcher struct {
	m func(any) bool
}

func NewFuncMatcher(m func(any) bool) gomock.Matcher {
	return &FuncMarcher{
		m: m,
	}
}

func (f *FuncMarcher) Matches(x any) bool {
	return f.m(x)
}

func (f *FuncMarcher) String() string {
	return "func"
}

// TestFinishInit checks that acknowledgements are fenced and
// modify only metadata, leaving checkpoint and removal progress untouched.
func TestFinishInit(t *testing.T) {
	for _, scenario := range []string{"success", "conflict", "failure", "old-epoch", "recreated", "removed", "already-done"} {
		t.Run(scenario, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			client := etcd.NewMockClient(ctrl)
			cdc := etcd.NewMockCDCEtcdClient(ctrl)
			cdc.EXPECT().GetEtcdClient().Return(client).AnyTimes()
			cdc.EXPECT().GetClusterID().Return("default").AnyTimes()
			backend := NewEtcdBackend(cdc)
			id := common.NewChangeFeedIDWithName("paused", common.DefaultKeyspaceName)
			info := &config.ChangeFeedInfo{ChangefeedID: id, Epoch: 2, State: config.StateNormal, BootstrapPending: new(true)}
			if scenario == "old-epoch" {
				info.Epoch = 3
			}
			if scenario == "recreated" {
				info.ChangefeedID = common.NewChangeFeedIDWithName("paused", common.DefaultKeyspaceName)
			}
			if scenario == "already-done" {
				info.BootstrapPending = nil
			}
			value, err := info.Marshal()
			require.NoError(t, err)
			response := &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{{Value: []byte(value), ModRevision: 10}}}
			if scenario == "removed" {
				response.Kvs = nil
			}
			key := etcd.GetEtcdKeyChangeFeedInfo("default", id.DisplayName)
			client.EXPECT().Get(gomock.Any(), key).Return(response, nil)
			if scenario == "success" || scenario == "conflict" || scenario == "failure" {
				client.EXPECT().Txn(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, compares []clientv3.Cmp, ops, _ []clientv3.Op) (*clientv3.TxnResponse, error) {
						require.Equal(t, []clientv3.Cmp{clientv3.Compare(clientv3.ModRevision(key), "=", int64(10))}, compares)
						require.Len(t, ops, 1)
						require.Equal(t, key, string(ops[0].KeyBytes()))
						saved := &config.ChangeFeedInfo{}
						require.NoError(t, saved.Unmarshal(ops[0].ValueBytes()))
						require.Nil(t, saved.BootstrapPending)
						require.Equal(t, info.Epoch, saved.Epoch)
						require.Equal(t, info.State, saved.State)
						if scenario == "failure" {
							return nil, errors.New("etcd unavailable")
						}
						return &clientv3.TxnResponse{Succeeded: scenario == "success"}, nil
					})
			}
			result, err := backend.FinishInit(context.Background(), id, 2)
			if scenario == "conflict" || scenario == "failure" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if scenario == "success" || scenario == "already-done" {
				require.NotNil(t, result)
				require.Nil(t, result.BootstrapPending)
			} else {
				require.Nil(t, result)
			}
		})
	}
}
