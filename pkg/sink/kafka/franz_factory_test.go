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

package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
)

func TestSharedClientLifecycle(t *testing.T) {
	const topic = "shared-client"
	cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	defer cluster.Close()

	o := testOptions(cluster.ListenAddrs())
	o.Topic = topic
	stats := newTestStatistics(t)
	created, err := newFranzFactory(
		t.Context(),
		o,
		common.NewChangefeedID4Test(common.DefaultKeyspaceName, "shared-client"),
		stats,
	)
	require.NoError(t, err)
	factory := created.(*franzFactory)
	defer factory.Close()

	adminClient, err := factory.AdminClient(t.Context())
	require.NoError(t, err)

	asyncClient, err := factory.AsyncProducer(t.Context())
	require.NoError(t, err)
	asyncProducer := asyncClient.(*asyncProducer)
	require.Same(t, stats, asyncProducer.statistics)

	syncClient, err := factory.SyncProducer(t.Context())
	require.NoError(t, err)
	syncProducer := syncClient.(*syncProducer)

	require.Same(t, factory.client, asyncProducer.client)
	require.Same(t, factory.client, syncProducer.client)
	require.NoError(t, syncProducer.SendMessage(t.Context(), topic, 0, &codecCommon.Message{Value: []byte("sync")}))

	syncProducer.Close()
	require.NoError(t, asyncProducer.AsyncSend(t.Context(), topic, 0, &codecCommon.Message{Value: []byte("value")}))
	require.Eventually(t, func() bool {
		return asyncProducer.client.BufferedProduceRecords() == 0
	}, time.Second, time.Millisecond)

	asyncProducer.Close()
	topics, err := adminClient.GetTopicsMeta(t.Context(), []string{topic}, false)
	require.NoError(t, err)
	require.Contains(t, topics, topic)

	adminClient.Close()
	require.NoError(t, factory.client.Context().Err())
	factory.Close()
	require.ErrorIs(t, asyncProducer.client.Context().Err(), context.Canceled)
	factory.Close()
}

// The snapshot API must isolate real clients, not just producer wrappers.
func TestSnapshotFactoriesOwnClientsAndMetrics(t *testing.T) {
	for _, client := range []string{KafkaClientSarama, KafkaClientFranz} {
		t.Run(client, func(t *testing.T) {
			const topic = "snapshot-clients"
			cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
			defer cluster.Close()
			o := testOptions(cluster.ListenAddrs())
			o.Client = client
			o.Topic = topic
			id := common.NewChangefeedID4Test(common.DefaultKeyspaceName, "snapshot-"+client)
			first, err := NewSnapshotFactory(t.Context(), o, id, "0")
			require.NoError(t, err)
			defer first.Close()
			second, err := NewSnapshotFactory(t.Context(), o, id, "1")
			require.NoError(t, err)
			defer second.Close()
			p1, err := first.AsyncProducer(t.Context())
			require.NoError(t, err)
			defer CloseSnapshotProducer(p1)
			p2, err := second.AsyncProducer(t.Context())
			require.NoError(t, err)
			defer CloseSnapshotProducer(p2)
			if client == KafkaClientFranz {
				require.NotSame(t, p1.(*asyncProducer).client, p2.(*asyncProducer).client)
			} else {
				require.NotSame(t, p1.(*saramaAsyncProducer).client, p2.(*saramaAsyncProducer).client)
				require.NotSame(t, first.(*saramaFactory).metricRegistry, second.(*saramaFactory).metricRegistry)
			}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- p2.AsyncRunCallback(ctx) }()
			CloseSnapshotProducer(p1)
			first.Close()
			ack := make(chan struct{})
			require.NoError(t, p2.AsyncSend(ctx, topic, 0, &codecCommon.Message{Value: []byte("still alive"), Callback: func() { close(ack) }}))
			select {
			case <-ack:
			case <-time.After(5 * time.Second):
				t.Fatal("closing another worker stopped this producer")
			}
			cancel()
			<-done
		})
	}
}
