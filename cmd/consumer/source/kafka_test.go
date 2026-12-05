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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package source

import (
	"testing"

	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
)

func TestKafkaReaderCheckDMLTablePartitionCache(t *testing.T) {
	cfg := config.GetDefaultReplicaConfig()
	router, err := eventrouter.NewEventRouter(cfg.Sink, false, "test_topic", false, false)
	require.NoError(t, err)

	r := &kafkaReader{
		protocol:   config.ProtocolOpen,
		router:     router,
		topic:      "test_topic",
		partitions: 5,
	}
	tInfo := common.WrapTableInfo("db1", &model.TableInfo{
		ID:   1,
		Name: ast.NewCIStr("t1"),
	})
	dml := &event.DMLEvent{
		PhysicalTableID: 1,
		CommitTs:        100,
		TableInfo:       tInfo,
	}

	gen := router.GetPartitionGenerator("db1", "t1")
	expected, _, err := gen.GeneratePartitionIndexAndKey(nil, r.partitions, tInfo, 100)
	require.NoError(t, err)

	// First call populates tablePartitions; second call hits cache without iterating rows.
	require.NotPanics(t, func() {
		r.CheckDML(dml, expected, 1)
		r.CheckDML(dml, expected, 2)
	})
	cached, ok := r.tablePartitions.Load(tablePartitionKey{schema: "db1", table: "t1"})
	require.True(t, ok)
	require.Equal(t, expected, cached.(int32))

	wrong := (expected + 1) % r.partitions
	require.Panics(t, func() {
		r.CheckDML(dml, wrong, 3)
	})
}
