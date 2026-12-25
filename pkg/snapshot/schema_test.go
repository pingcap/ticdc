// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestFreezeSchemaPinsTimestampAndPhysicalPartitions(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	h.DDL2Job("create table test.frozen(id int primary key, v int)")
	h.DDL2Job("create table test.partitioned(id int primary key) partition by range(id)(partition p0 values less than(10),partition p1 values less than(maxvalue))")
	h.DDL2Job("create table test.excluded(id int primary key)")
	ver, err := h.Storage().CurrentVersion(oracle.GlobalTxnScope)
	require.NoError(t, err)
	h.DDL2Job("alter table test.frozen add column later int")
	cfg := &config.ChangefeedConfig{Filter: &config.FilterConfig{Rules: []string{"test.frozen", "test.partitioned"}}}
	bundle, spans, err := FreezeSchema(context.Background(), h.Storage(), ver.Ver, cfg)
	require.NoError(t, err)
	require.Equal(t, ver.Ver, bundle.SnapshotTS)
	require.Len(t, bundle.Tables, 3)
	require.Len(t, spans, 3)
	partitions := 0
	for i, s := range bundle.Tables {
		require.Equal(t, s.TableID, spans[i].TableID)
		require.Less(t, string(spans[i].Start), string(spans[i].End))
		info, err := common.UnmarshalJSONToTableInfo(s.Data)
		require.NoError(t, err)
		if info.GetTableName() == "frozen" {
			require.Len(t, info.GetColumns(), 2)
		} else {
			require.Equal(t, "partitioned", info.GetTableName())
			partitions++
		}
	}
	require.Equal(t, 2, partitions)
}
