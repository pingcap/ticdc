// Copyright 2025 PingCAP, Inc.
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

package kafka

import (
	"context"

	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	"github.com/pingcap/ticdc/pkg/common"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
)

// NewFactory selects the Kafka client for one changefeed without automatic fallback.
// stats may be nil for callers that only perform admin operations, such as config verification.
func NewFactory(ctx context.Context, o *options, changefeedID common.ChangeFeedID, stats *statistics.Statistics) (Factory, error) {
	if o.Client == KafkaClientSarama {
		return newSaramaFactory(ctx, o, changefeedID, stats)
	}
	return newFranzFactory(ctx, o, changefeedID, stats)
}

// NewSnapshotFactory creates an independent factory/client with worker-scoped
// metrics. It never aliases the normal sink's client or metric lifecycle.
func NewSnapshotFactory(ctx context.Context, o *options, id common.ChangeFeedID, worker string) (Factory, error) {
	copyOptions := *o
	copyOptions.snapshotWorker = worker
	factory, err := NewFactory(ctx, &copyOptions, id, nil)
	if err == nil {
		// Export the broker-adjusted limits before this worker builds its encoder.
		o.MaxMessageBytes = copyOptions.MaxMessageBytes
		o.MaxBatchedBytes = copyOptions.MaxBatchedBytes
	}
	return factory, err
}

// CloseSnapshotProducer joins asynchronous client shutdown before the snapshot
// can commit. Normal sinks retain their nonblocking Close behavior.
func CloseSnapshotProducer(producer AsyncProducer) {
	producer.Close()
	if p, ok := producer.(*saramaAsyncProducer); ok && p.closeDone != nil {
		<-p.closeDone
	}
}

// Factory creates Kafka components for one changefeed.
type Factory interface {
	// Close releases factory-owned resources after all components are closed.
	Close()
	// AdminClient return a kafka cluster admin client
	AdminClient(ctx context.Context) (AdminClient, error)
	// SyncProducer creates a sync producer to writer message to kafka
	SyncProducer(ctx context.Context) (SyncProducer, error)
	// AsyncProducer creates an async producer to write messages to Kafka.
	AsyncProducer(ctx context.Context) (AsyncProducer, error)
	// MetricsCollector returns the kafka metrics collector
	MetricsCollector(adminClient AdminClient) MetricsCollector
}

// SyncProducer is the kafka sync producer
type SyncProducer interface {
	// SendMessage produces a given message, and returns only when it either has
	// succeeded or failed to produce. It will return the partition and the offset
	// of the produced message, or an error if the message failed to produce.
	SendMessage(ctx context.Context, topic string, partitionNum int32, message *codecCommon.Message) error

	// SendMessages produces a given set of messages, and returns only when all
	// messages in the set have either succeeded or failed. Note that messages
	// can succeed and fail individually; if some succeed and some fail,
	// SendMessages will return an error.
	SendMessages(ctx context.Context, topic string, partitionNum int32, message *codecCommon.Message) error

	// Close stops the producer. It must be called before Factory.Close.
	Close()
}

// AsyncProducer is the kafka async producer
type AsyncProducer interface {
	// Close stops the producer. It must be called before Factory.Close.
	Close()

	// AsyncSend is the input channel for the user to write messages to that they
	// wish to send.
	AsyncSend(ctx context.Context, topic string, partition int32, message *codecCommon.Message) error

	// AsyncRunCallback invokes callbacks for successfully delivered messages and
	// returns the first terminal delivery error. The caller should run it in a
	// background goroutine.
	AsyncRunCallback(ctx context.Context) error
}
