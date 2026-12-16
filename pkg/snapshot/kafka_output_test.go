// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
)

func TestKafkaWorkersEncodeAndAcknowledgeIndependently(t *testing.T) {
	for _, client := range []string{"sarama", "franz"} {
		t.Run(client, func(t *testing.T) {
			helper := commonEvent.NewEventTestHelper(t)
			defer helper.Close()
			helper.DDL2Job("create table test.snapshot_output (id int primary key, v varchar(50))")
			const topic = "snapshot-output"
			cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, topic))
			defer cluster.Close()
			uri, err := url.Parse(
				"kafka://" + cluster.ListenAddrs()[0] + "/" + topic + "?kafka-client=" + client + "&partition-num=2&replication-factor=1",
			)
			require.NoError(t, err)
			sinkConfig := config.GetDefaultReplicaConfig().Sink
			sinkConfig.Protocol = util.AddressOf("open-protocol")
			cfg := &config.ChangefeedConfig{
				ChangefeedID: common.NewChangeFeedIDWithName("snapshot-output-"+client, common.DefaultKeyspaceName),
				Epoch:        7, SinkConfig: sinkConfig, CaseSensitive: true, Snapshot: &protocol.Config{ApplyWorkers: 2},
			}
			w, err := newKafkaWriter(t.Context(), cfg, uri, nil, nil)
			require.NoError(t, err)
			defer w.Close()
			first, second := <-w.idle, <-w.idle
			require.NotSame(t, first.output, second.output)
			require.NotSame(t, first.output.(*kafkaOutput).encoder, second.output.(*kafkaOutput).encoder)
			events := []*commonEvent.DMLEvent{
				helper.DML2Event("test", "snapshot_output", "insert into test.snapshot_output values(1,'first')"),
				helper.DML2Event("test", "snapshot_output", "insert into test.snapshot_output values(2,'second')"),
			}
			ack := make(chan int, 2)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			for i, worker := range []*applyWorker{first, second} {
				events[i].AddPostFlushFunc(func() { ack <- i })
				require.NoError(t, worker.output.Write(ctx, events[i]))
			}
			seen := map[int]bool{}
			for range events {
				select {
				case i := <-ack:
					require.False(t, seen[i])
					seen[i] = true
				case <-ctx.Done():
					t.Fatal("worker's encoded batch was not acknowledged")
				}
			}
			w.idle <- first
			w.idle <- second
			require.NoError(t, w.DrainSnapshot(ctx, common.ChangeFeedID{}, 7))
		})
	}
}
