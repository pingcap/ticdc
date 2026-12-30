// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"encoding/json"
	"net/url"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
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
			require.Nil(t, w.publishSchema)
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

func TestSnapshotCanalJSONInitialDDL(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	h.Tk().MustExec("create table test.snap_one(id int primary key) partition by hash(id) partitions 2")
	h.Tk().MustExec("create table test.snap_two(id int primary key)")
	h.Tk().MustExec("create table test.excluded(id int primary key)")
	ver, err := h.Storage().CurrentVersion(oracle.GlobalTxnScope)
	require.NoError(t, err)
	h.Tk().MustExec("alter table test.snap_two add column later int")
	for _, tc := range []struct {
		client    string
		broadcast bool
	}{
		{"sarama", false},
		{"sarama", true},
		{"franz", false},
		{"franz", true},
	} {
		client := tc.client
		name := client + "/default"
		if tc.broadcast {
			name = client + "/partition-all"
		}
		t.Run(name, func(t *testing.T) {
			const topic = "initial-ddl"
			cluster := kfake.MustCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, topic))
			defer cluster.Close()
			uri, err := url.Parse("kafka://" + cluster.ListenAddrs()[0] + "/" + topic + "?kafka-client=" + client + "&partition-num=2&replication-factor=1")
			require.NoError(t, err)
			extension := client == "franz"
			if extension {
				uri.RawQuery += "&enable-tidb-extension=true"
			}
			cfg := &config.ChangefeedConfig{
				ChangefeedID: common.NewChangeFeedIDWithName("ddl-"+client, common.DefaultKeyspaceName),
				SinkURI:      uri.String(), SinkConfig: config.GetDefaultReplicaConfig().Sink,
				Filter:   &config.FilterConfig{Rules: []string{"test.snap_*"}},
				Snapshot: &protocol.Config{ApplyWorkers: 1},
			}
			cfg.SinkConfig.Protocol = util.AddressOf("canal-json")
			if tc.broadcast {
				cfg.SinkConfig.DDLDispatchRule = util.AddressOf(config.DDLDispatchRulePartitionAll)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			bundle, _, err := FreezeSchema(ctx, h.Storage(), ver.Ver, cfg)
			require.NoError(t, err)
			require.Len(t, bundle.InitialDDL, 2)
			require.Equal(t, ver.Ver-1, bundle.InitialDDL[0].Event.FinishedTs)
			w, err := newKafkaWriter(ctx, cfg, uri, nil, nil)
			require.NoError(t, err)
			defer w.Close()
			require.NoError(t, w.publishSchema(ctx, bundle.InitialDDL))
			require.EqualValues(t, 2, cluster.PartitionInfo(topic, 0).HighWatermark)
			if tc.broadcast {
				require.EqualValues(t, 2, cluster.PartitionInfo(topic, 1).HighWatermark)
			} else {
				require.Zero(t, cluster.PartitionInfo(topic, 1).HighWatermark)
			}
			reader, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
				topic: {0: kgo.NewOffset().AtStart()},
			}))
			require.NoError(t, err)
			defer reader.Close()
			for _, name := range []string{"snap_one", "snap_two"} {
				fetch := reader.PollRecords(ctx, 1)
				require.NoError(t, fetch.Err())
				require.Len(t, fetch.Records(), 1)
				var msg map[string]any
				require.NoError(t, json.Unmarshal(fetch.Records()[0].Value, &msg))
				require.Equal(t, true, msg["isDdl"])
				require.Equal(t, "CREATE", msg["type"])
				require.Equal(t, "test", msg["database"])
				require.Equal(t, name, msg["table"])
				require.Contains(t, msg["sql"], "CREATE TABLE")
				require.NotContains(t, msg["sql"], "later")
				if extension {
					var fields struct {
						TiDB struct {
							CommitTs uint64 `json:"commitTs"`
						} `json:"_tidb"`
					}
					require.NoError(t, json.Unmarshal(fetch.Records()[0].Value, &fields))
					require.Equal(t, ver.Ver-1, fields.TiDB.CommitTs)
				} else {
					require.NotContains(t, msg, "_tidb")
				}
			}
		})
	}
}
