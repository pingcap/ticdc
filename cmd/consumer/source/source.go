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

// Package source reads encoded changes from an upstream system.
//
// A source owns transport concerns: connections, offsets, acknowledgements and
// partition routing. The conductor only sees decoded events.
package source

import (
	"context"
	"net/url"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	"github.com/pingcap/ticdc/pkg/cloudstorage"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"go.uber.org/zap"
)

const (
	// readBatchRows bounds one source read burst.
	readBatchRows = 1024
)

// AckPosition carries the transport-specific acknowledgement coordinates for a
// single input without allocating a per-message closure.
type AckPosition struct {
	Partition   int32
	Offset      int64
	LeaderEpoch int32
	Token       any
}

// PayloadKind identifies the semantic role of one Payload emitted by a Reader.
type PayloadKind uint8

const (
	// PayloadMQ represents an encoded MQ message payload decoded via Key/Value.
	PayloadMQ PayloadKind = iota
	// PayloadStorageDML represents a Cloud Storage data file decoded via Value + File.
	PayloadStorageDML
	// PayloadStorageDDL represents a Cloud Storage schema change record carried in File.
	PayloadStorageDDL
	// PayloadStorageWatermark marks a completed Cloud Storage scan or version boundary.
	PayloadStorageWatermark
)

// Payload is one unit of encoded source data and its transport acknowledgement.
type Payload struct {
	Kind      PayloadKind
	Partition int32
	Key       []byte
	Value     []byte
	Offset    int64

	// File is set for storage inputs that decode one file with its schema.
	File *File
	// Watermark marks a completed storage scan.
	Watermark uint64
	// Confirmable reports whether AckPos carries a transport acknowledgement position.
	Confirmable bool
	// AckPos carries the transport coordinates used by Acker.Ack.
	AckPos AckPosition
}

// File is the storage file context needed to decode its rows.
type File struct {
	Schema  *cloudstorage.SchemaFile
	TableID int64
	// MultiDispatcher is true when a table version has multiple dispatcher streams.
	MultiDispatcher bool
}

// Acker is optionally implemented by sources whose input positions can be acknowledged.
type Acker interface {
	Ack(ctx context.Context, pos AckPosition) error
}

// Reader reads source data. Read and Close are called by one goroutine.
type Reader interface {
	// Read returns the next available inputs. It may return no inputs when the
	// source has nothing available yet.
	Read(context.Context) ([]*Payload, error)
	// Partitions returns the number of independently read partitions. A source
	// without partitions publishes a global watermark instead.
	Partitions() int32
	Close()
}

// Validator is implemented by sources that can verify decoded inputs against
// their partition routing rules.
type Validator interface {
	// CheckDML validates that a dispatched row batch was read from the
	// partition its routing selects.
	CheckDML(dml *event.DMLEvent, partition int32, offset int64)
}

// SchemaNotifier is implemented by sources that retire schema files once the
// conductor has scheduled their DDL.
type SchemaNotifier interface {
	MarkProcessed(tables []event.SchemaTableName, timestamp uint64)
}

// EventRouterProvider is optionally implemented by Kafka sources that construct
// an EventRouter, allowing Conductor to share the same routing instance.
type EventRouterProvider interface {
	EventRouter() *eventrouter.EventRouter
}

// Pauser is implemented by sources that can pause and resume reading
// individual input streams to bound conductor memory.
type Pauser interface {
	Pause(ids []int32)
	Resume(ids []int32)
}

// Kind identifies the upstream transport.
type Kind string

const (
	KindKafka   Kind = "kafka"
	KindPulsar  Kind = "pulsar"
	KindStorage Kind = "storage"
)

// TypeOf classifies an upstream URI. It panics on an unsupported scheme
// because the consumer cannot start without a known source.
func TypeOf(uri *url.URL) Kind {
	if config.IsPulsarScheme(uri.Scheme) {
		return KindPulsar
	}

	switch uri.Scheme {
	case config.KafkaScheme, config.KafkaSSLScheme:
		return KindKafka
	case config.FileScheme, "local", config.S3Scheme, "ks3", "oss",
		config.GCSScheme, config.GSScheme, config.AzblobScheme, config.AzureScheme:
		return KindStorage
	}

	log.Panic("consumer upstream scheme is unsupported", zap.String("scheme", uri.Scheme))
	return ""
}

// TLSOptions carries transport TLS paths from CLI flags.
type TLSOptions struct {
	CA   string
	Cert string
	Key  string
}

// PulsarAuthOptions carries Pulsar mTLS settings from CLI flags.
type PulsarAuthOptions struct {
	TLSCertificatePath string
	TLSPrivateKeyPath  string
}

// Options configures a source reader.
type Options struct {
	UpstreamURI   *url.URL
	ConsumerID    string
	ReplicaConfig *config.ReplicaConfig
	CodecConfig   *common.Config
	FlushInterval time.Duration
	TLS           TLSOptions
	PulsarAuth    PulsarAuthOptions
}

// Open builds the reader for the upstream URI.
func Open(ctx context.Context, opts Options) Reader {
	switch TypeOf(opts.UpstreamURI) {
	case KindKafka:
		return newKafkaReader(ctx, opts)
	case KindPulsar:
		return newPulsarReader(opts)
	default:
		return newStorageReader(ctx, opts)
	}
}
