// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package state

import (
	"context"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/etcd"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type Repository struct {
	Client         etcd.CDCEtcdClient
	RequireRunning bool
}

func (b *Repository) LoadSnapshot(ctx context.Context, id common.ChangeFeedID, epoch uint64) (*protocol.State, error) {
	cluster := b.Client.GetClusterID()
	resp, err := b.Client.GetEtcdClient().Txn(ctx, nil, []clientv3.Op{
		clientv3.OpGet(etcd.GetEtcdKeyChangeFeedInfo(cluster, id.DisplayName)),
		clientv3.OpGet(etcd.GetEtcdKeyJob(cluster, id.DisplayName)),
	}, nil)
	if err != nil {
		return nil, protocol.Wrap(err)
	}
	if len(resp.Responses) != 2 ||
		len(resp.Responses[0].GetResponseRange().Kvs) != 1 || len(resp.Responses[1].GetResponseRange().Kvs) != 1 {
		return nil, protocol.Invalid("changefeed disappeared")
	}
	var info config.ChangeFeedInfo
	if err := info.Unmarshal(resp.Responses[0].GetResponseRange().Kvs[0].Value); err != nil {
		return nil, err
	}
	if info.Epoch != epoch || info.ChangefeedID != id || b.RequireRunning && !info.State.IsRunning() {
		return nil, protocol.Invalid("stale snapshot owner")
	}
	var status config.ChangeFeedStatus
	if err := status.Unmarshal(resp.Responses[1].GetResponseRange().Kvs[0].Value); err != nil {
		return nil, err
	}
	return status.Snapshot, nil
}

func (b *Repository) SaveSnapshot(ctx context.Context, id common.ChangeFeedID, epoch uint64, next *protocol.State) error {
	return b.save(ctx, id, epoch, next, nil)
}

// Bind changes placement with an expected previous binding, under the same status CAS.
func (b *Repository) Bind(ctx context.Context, id common.ChangeFeedID, epoch uint64, next *protocol.State, previous string) error {
	return b.save(ctx, id, epoch, next, &previous)
}

func (b *Repository) save(ctx context.Context, id common.ChangeFeedID, epoch uint64, next *protocol.State, previous *string) error {
	infoKey := etcd.GetEtcdKeyChangeFeedInfo(b.Client.GetClusterID(), id.DisplayName)
	statusKey := etcd.GetEtcdKeyJob(b.Client.GetClusterID(), id.DisplayName)
	for range 20 {
		ir, e := b.Client.GetEtcdClient().Get(ctx, infoKey)
		if e != nil {
			return protocol.Wrap(e)
		}
		if len(ir.Kvs) != 1 {
			return protocol.Invalid("changefeed disappeared")
		}
		var info config.ChangeFeedInfo
		if e = info.Unmarshal(ir.Kvs[0].Value); e != nil {
			return e
		}
		if info.Epoch != epoch || info.ChangefeedID != id || !info.State.IsRunning() {
			return protocol.Invalid("snapshot owner no longer active")
		}
		status, rev, e := b.Client.GetChangeFeedStatus(ctx, id)
		if e != nil {
			return protocol.Wrap(e)
		}
		if old := status.Snapshot; old != nil {
			if old.Generation != next.Generation || old.SnapshotID != next.SnapshotID || old.SnapshotTS != next.SnapshotTS {
				return protocol.Invalid("snapshot identity changed")
			}
			if old.Phase == "SNAPSHOT_COMMITTED" && *old != *next {
				return protocol.Invalid("cannot roll back committed snapshot")
			}
			if (previous == nil && old.Executor != next.Executor) || (previous != nil && old.Executor != *previous) {
				return protocol.Invalid("snapshot executor changed")
			}
			if old.InputDigest != "" && old.InputDigest != next.InputDigest {
				return protocol.Invalid("frozen snapshot input changed")
			}
			if next.PreparedTables < old.PreparedTables ||
				(next.PreparedTables == old.PreparedTables && next.TargetTableDigest != old.TargetTableDigest) {
				return protocol.Invalid("cannot replace prepared snapshot tables")
			}
			if old.TargetPreparationStarted && !next.TargetPreparationStarted {
				return protocol.Invalid("cannot reset snapshot target preparation")
			}
		}
		if next.Phase == "SNAPSHOT_COMMITTED" && (next.PlanRef.URI == "" || next.Applied != next.Total) {
			return protocol.Invalid("incomplete snapshot commit")
		}

		status.Snapshot = next
		bts, e := status.Marshal()
		if e != nil {
			return e
		}
		res, e := b.Client.GetEtcdClient().Txn(ctx, []clientv3.Cmp{
			clientv3.Compare(clientv3.ModRevision(infoKey), "=", ir.Kvs[0].ModRevision),
			clientv3.Compare(clientv3.ModRevision(statusKey), "=", rev),
		}, []clientv3.Op{clientv3.OpPut(statusKey, bts)}, nil)
		if e != nil {
			return protocol.Wrap(e)
		}
		if res.Succeeded {
			return nil
		}
	}
	return protocol.Invalid("snapshot runtime CAS contention")
}
