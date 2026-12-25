// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package changefeed

import (
	"context"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/snapshot/state"
)

func (b *EtcdBackend) LoadSnapshot(ctx context.Context, id common.ChangeFeedID, epoch uint64) (*protocol.State, error) {
	return (&state.Repository{Client: b.etcdClient}).LoadSnapshot(ctx, id, epoch)
}

func (b *EtcdBackend) SaveSnapshot(ctx context.Context, id common.ChangeFeedID, epoch uint64, next *protocol.State) error {
	return (&state.Repository{Client: b.etcdClient}).SaveSnapshot(ctx, id, epoch, next)
}
