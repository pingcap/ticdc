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

type Repository struct{ Client etcd.CDCEtcdClient }

func (b *Repository) LoadSnapshot(ctx context.Context, id common.ChangeFeedID, epoch uint64) (*protocol.State, error) {
	info, e := b.Client.GetChangeFeedInfo(ctx, id.DisplayName)
	if e != nil {
		return nil, protocol.Wrap(e)
	}
	if info.Epoch != epoch || info.ChangefeedID != id {
		return nil, protocol.Invalid("stale snapshot owner")
	}
	status, _, e := b.Client.GetChangeFeedStatus(ctx, id)
	if e != nil {
		return nil, protocol.Wrap(e)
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
