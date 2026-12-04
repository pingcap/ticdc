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

// Package decode turns encoded source inputs into TiCDC events.
//
// The group preserves source submission order and keeps undecoded inputs in
// their original slots, so the conductor sees every input in read order.
package decode

import (
	"context"
	"database/sql"
	"encoding/binary"
	"net/url"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/codec"
	"github.com/pingcap/ticdc/pkg/sink/codec/canal"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/csv"
	"github.com/pingcap/ticdc/pkg/sink/codec/schemamanager"
	"github.com/pingcap/ticdc/pkg/sink/codec/simple"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	decoderQueueSize  = 128
	decodeConcurrency = 16
)

// Future carries one input and the events decoded from it. The decoder owning
// the input populates its events or pending Simple DMLs, records its byte
// size, clears raw input references, and closes done; the conductor reads them after Ready.
type Future struct {
	Payload *source.Payload
	Events  []event.Event
	// Pending holds Simple DMLs whose table schema was absent when decoded so
	// Conductor can park and wake them on its own goroutine.
	Pending []*simple.PendingMessage
	// Bytes retains len(Payload.Key)+len(Payload.Value) before runDecoder clears them.
	Bytes int64
	// RequireWatermarkGate retains Payload.File.RequireWatermarkGate before runDecoder clears Payload.File.
	RequireWatermarkGate bool
	// SkippedRows counts DML rows skipped at decode time because CommitTs <= durableCheckpoint.
	SkippedRows int64
	done        chan struct{}
}

type rowSkipper interface {
	NextDMLCommitTs() uint64
	SkipDMLEvent()
}

// Group decodes inputs across concurrent decoders while preserving submission
// order. Same-partition MQ inputs map deterministically to the same decoder,
// and storage inputs round-robin across decoders.
type Group struct {
	kind              source.Kind
	codecConfig       *common.Config
	upstreamDB        *sql.DB
	claimCheckStorage storeapi.Storage
	schemaManager     schemamanager.SchemaManager
	selectors         *columnselector.ColumnSelectors
	validator         source.Validator
	decoders          []common.EventDecoder
	// pendingDecoder is a Simple decoder dedicated to Conductor's single-goroutine
	// assembly of parked DMLs via DecodePending.
	pendingDecoder *simple.Decoder
	// schemas caches table versions shared across all decoders.
	schemas *common.TableInfoProvider
	// index round-robins storage and parallel open-protocol DML inputs across decoders.
	index int
	// durableCheckpoint returns the writer's durable CommitTs for pre-decode replay skipping.
	durableCheckpoint func() uint64
	// queues dispatches undecoded inputs to the decoder pipelines.
	queues []chan *Future
	// output queues inputs for the conductor in submission order. A Future may
	// still be decoding when it enters.
	output chan *Future
}

// Options configures a decode group.
type Options struct {
	CodecConfig     *common.Config
	ReplicaConfig   *config.ReplicaConfig
	UpstreamURI     *url.URL
	UpstreamTiDBDSN string
	Validator       source.Validator
}

// NewGroup builds a decode group with concurrency decoupled from source partitions.
func NewGroup(ctx context.Context, opts Options) *Group {
	kind := source.TypeOf(opts.UpstreamURI)
	topic := strings.Trim(opts.UpstreamURI.Path, "/")
	codecConfig := opts.CodecConfig

	// MQ queues single messages, whereas storage queues whole data files;
	// cap each storage worker queue to 1 so buffered files stay bounded near decodeConcurrency.
	outputSize, workerQueueSize := decoderQueueSize, decoderQueueSize
	if kind == source.KindStorage {
		outputSize, workerQueueSize = decodeConcurrency, 1
	}

	group := &Group{
		kind:        kind,
		codecConfig: codecConfig,
		validator:   opts.Validator,
		schemas:     common.NewTableInfoProvider(),
		decoders:    make([]common.EventDecoder, decodeConcurrency),
		queues:      make([]chan *Future, decodeConcurrency),
		output:      make(chan *Future, outputSize),
	}
	for i := range group.queues {
		group.queues[i] = make(chan *Future, workerQueueSize)
	}

	if codecConfig.Protocol == config.ProtocolCsv {
		selectors, err := columnselector.New(opts.ReplicaConfig.Sink, util.GetOrZero(opts.ReplicaConfig.CaseSensitive))
		if err != nil {
			log.Panic("consumer column selection configuration is invalid", zap.Error(err))
		}
		group.selectors = selectors
	}

	// Storage decodes each file with a decoder built from that file's schema,
	// so pipelines need no long-lived protocol decoder instance.
	if kind == source.KindStorage {
		return group
	}

	upstreamDB := newUpstreamDB(ctx, opts.UpstreamTiDBDSN)
	group.upstreamDB = upstreamDB

	if codecConfig.LargeMessageHandle.EnableClaimCheck() {
		switch codecConfig.Protocol {
		case config.ProtocolOpen, config.ProtocolDefault, config.ProtocolCanalJSON, config.ProtocolSimple:
			storage, err := util.GetExternalStorageWithDefaultTimeout(ctx, codecConfig.LargeMessageHandle.ClaimCheckStorageURI)
			if err != nil {
				log.Panic("consumer claim-check storage initialization failed", zap.Error(err))
			}
			group.claimCheckStorage = storage
		}
	}

	if codecConfig.Protocol == config.ProtocolAvro || codecConfig.Protocol == config.ProtocolDebeziumAvro {
		schemaM, err := schemamanager.NewConfluentSchemaManager(ctx, codecConfig.AvroConfluentSchemaRegistry, nil)
		if err != nil {
			log.Panic("consumer schema registry initialization failed", zap.Error(err))
		}
		group.schemaManager = schemaM
	}

	for i := range group.decoders {
		item, err := codec.NewEventDecoder(ctx, codecConfig, topic, upstreamDB, group.claimCheckStorage, group.schemaManager)
		if err != nil {
			log.Panic("consumer event decoder initialization failed", zap.String("protocol", codecConfig.Protocol.String()), zap.Error(err))
		}

		item.ShareTableInfo(group.schemas)
		group.decoders[i] = item
	}

	if codecConfig.Protocol == config.ProtocolSimple {
		raw, err := simple.NewDecoder(ctx, codecConfig, upstreamDB, group.claimCheckStorage)
		if err != nil {
			log.Panic("consumer event decoder initialization failed", zap.String("protocol", codecConfig.Protocol.String()), zap.Error(err))
		}
		raw.ShareTableInfo(group.schemas)
		group.pendingDecoder = raw.(*simple.Decoder)
	}

	return group
}

// Schemas returns the table info cache shared by the decoders.
func (d *Group) Schemas() *common.TableInfoProvider {
	return d.schemas
}

// SetDurableCheckpoint registers a lock-free reader of the durable CommitTs so
// decoders can skip already-persisted DML rows before decoding JSON values.
func (d *Group) SetDurableCheckpoint(fn func() uint64) {
	d.durableCheckpoint = fn
}

// Close releases the upstream metadata connection and shared decoder clients.
func (d *Group) Close() {
	if d.upstreamDB != nil {
		if err := d.upstreamDB.Close(); err != nil {
			log.Warn("consumer upstream database close failed", zap.Error(err))
		}
	}

	if d.claimCheckStorage != nil {
		d.claimCheckStorage.Close()
	}

	if d.schemaManager != nil {
		d.schemaManager.Close()
	}
}

func (d *Group) decoderIndex(item *source.Payload) int {
	if d.kind == source.KindStorage {
		idx := d.index % len(d.queues)
		d.index++
		return idx
	}

	return int(uint32(item.Partition) % uint32(len(d.queues)))
}

func (d *Group) parallelOpen() bool {
	return d.kind != source.KindStorage && d.codecConfig != nil &&
		(d.codecConfig.Protocol == config.ProtocolOpen || d.codecConfig.Protocol == config.ProtocolDefault)
}

func openPayloadHasDDL(key []byte) bool {
	const (
		batchVersion1        = 1
		versionPrefixBytes   = 8
		keyLengthPrefixBytes = 8
	)
	if len(key) < versionPrefixBytes+keyLengthPrefixBytes {
		return true
	}
	if binary.BigEndian.Uint64(key[:versionPrefixBytes]) != batchVersion1 {
		return true
	}
	pos := versionPrefixBytes
	for pos < len(key) {
		if pos+keyLengthPrefixBytes > len(key) {
			return true
		}
		kLen := binary.BigEndian.Uint64(key[pos : pos+keyLengthPrefixBytes])
		pos += keyLengthPrefixBytes
		if kLen > uint64(len(key)-pos) {
			return true
		}
		msgKey := key[pos : pos+int(kLen)]
		pos += int(kLen)
		tp, ok := openKeyMessageType(msgKey)
		if !ok || (tp != common.MessageTypeRow && tp != common.MessageTypeResolved) {
			return true
		}
	}
	return false
}

func openKeyMessageType(b []byte) (common.MessageType, bool) {
	i := 0
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n') {
		i++
	}
	if i >= len(b) || b[i] != '{' {
		return 0, false
	}
	i++
	for i < len(b) {
		for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n' || b[i] == ',') {
			i++
		}
		if i >= len(b) || b[i] == '}' || b[i] != '"' {
			return 0, false
		}
		i++
		kStart := i
		for i < len(b) && b[i] != '"' {
			if b[i] == '\\' {
				return 0, false
			}
			i++
		}
		if i >= len(b) {
			return 0, false
		}
		kEnd := i
		i++
		for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n') {
			i++
		}
		if i >= len(b) || b[i] != ':' {
			return 0, false
		}
		i++
		for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\r' || b[i] == '\n') {
			i++
		}
		if i >= len(b) {
			return 0, false
		}
		isTypeField := kEnd-kStart == 1 && b[kStart] == 't'
		switch b[i] {
		case '"':
			if isTypeField {
				return 0, false
			}
			i++
			for i < len(b) && b[i] != '"' {
				if b[i] == '\\' {
					i += 2
					continue
				}
				i++
			}
			if i >= len(b) {
				return 0, false
			}
			i++
		case '{', '[':
			return 0, false
		default:
			vStart := i
			for i < len(b) && b[i] != ',' && b[i] != '}' && b[i] != ' ' && b[i] != '\t' && b[i] != '\r' && b[i] != '\n' {
				i++
			}
			if isTypeField {
				if i == vStart {
					return 0, false
				}
				var v int
				for _, ch := range b[vStart:i] {
					if ch < '0' || ch > '9' {
						return 0, false
					}
					v = v*10 + int(ch-'0')
				}
				return common.MessageType(v), true
			}
		}
	}
	return 0, false
}

// Add transfers ownership of the source to the group. The reader calls it
// serially, so output receives futures in the source's submission order even
// though the decoders finish them in any order.
func (d *Group) Add(ctx context.Context, payloads []*source.Payload) error {
	parallelOpen := d.parallelOpen()
	for _, item := range payloads {
		f := &Future{
			Payload: item,
			done:    make(chan struct{}),
		}

		var idx int
		ddlSync := false
		if parallelOpen && item.Watermark == 0 {
			if openPayloadHasDDL(item.Key) {
				idx = 0
				ddlSync = true
			} else {
				idx = d.index % len(d.queues)
				d.index++
			}
		} else {
			idx = d.decoderIndex(item)
		}

		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case d.queues[idx] <- f:
		}

		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case d.output <- f:
		}

		// Block until a DDL updates shared schemas before dispatching later DML payloads.
		if ddlSync {
			if err := f.Ready(ctx); err != nil {
				return err
			}
		}
	}

	return nil
}

func (d *Group) Output() <-chan *Future {
	return d.output
}

func (d *Group) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)

	for i, dec := range d.decoders {
		futures := d.queues[i]
		g.Go(func() error {
			return d.runDecoder(ctx, dec, futures)
		})
	}

	return g.Wait()
}

func (d *Group) runDecoder(ctx context.Context, dec common.EventDecoder, futures <-chan *Future) error {
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case f := <-futures:
			if err := d.decodeInput(ctx, dec, f); err != nil {
				return err
			}
			if f.Payload != nil {
				f.Bytes = int64(len(f.Payload.Key) + len(f.Payload.Value))
				if f.Payload.File != nil {
					f.RequireWatermarkGate = f.Payload.File.RequireWatermarkGate
				}
				f.Payload.Key = nil
				f.Payload.Value = nil
				f.Payload.File = nil
			}

			close(f.done)
		}
	}
}

// Ready blocks until the decoder finished every event of the input.
func (f *Future) Ready(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-f.done:
	}

	return nil
}

// DecodePending assembles a parked Simple DML once its table schema is ready
// and validates its original partition routing. Called serially by Conductor.
func (d *Group) DecodePending(pending *simple.PendingMessage, tableInfo *commonType.TableInfo, partition int32, offset int64) *event.DMLEvent {
	dml := d.pendingDecoder.DecodeDMLWithInfo(pending, tableInfo)
	if dml == nil {
		log.Panic("consumer DML decoding failed",
			zap.Int32("partition", partition),
			zap.Int64("offset", offset),
			zap.String("schema", pending.Schema),
			zap.String("table", pending.Table),
			zap.Uint64("tableVersion", pending.SchemaVersion))
	}

	if d.validator != nil {
		d.validator.CheckDML(dml, partition, offset)
	}

	return dml
}

func (d *Group) addRow(f *Future, dml *event.DMLEvent) {
	if dml == nil {
		log.Panic("consumer DML decoding failed",
			zap.Int32("partition", f.Payload.Partition),
			zap.Int64("offset", f.Payload.Offset))
	}

	if d.validator != nil {
		d.validator.CheckDML(dml, f.Payload.Partition, f.Payload.Offset)
	}

	f.Events = append(f.Events, dml)
}

func (d *Group) decodeSimpleRow(schemaDecoder *simple.Decoder, future *Future) {
	pending := schemaDecoder.TakePendingDML()
	if released := d.schemas.ReleasedWatermark(); released != 0 && pending.CommitTs <= released {
		return
	}

	if tableInfo := d.schemas.Read(pending.Schema, pending.Table, pending.SchemaVersion); tableInfo != nil {
		d.addRow(future, schemaDecoder.DecodeDMLWithInfo(pending, tableInfo))
		return
	}

	future.Pending = append(future.Pending, pending)
}

// decodeInput decodes one input payload into future.
func (d *Group) decodeInput(ctx context.Context, dec common.EventDecoder, future *Future) error {
	payload := future.Payload
	if payload.File != nil {
		return d.decodeStorage(ctx, future)
	}

	if payload.Watermark != 0 {
		future.Events = append(future.Events, &event.ResolvedEvent{ResolvedTs: payload.Watermark})
		return nil
	}

	simpleDec, _ := dec.(*simple.Decoder)
	dec.AddKeyValue(payload.Key, payload.Value)
	for {
		if err := context.Cause(ctx); err != nil {
			return err
		}

		kind, more := dec.HasNext()
		if !more {
			return nil
		}

		switch kind {
		case common.MessageTypeRow:
			if simpleDec != nil {
				d.decodeSimpleRow(simpleDec, future)
				continue
			}
			if d.durableCheckpoint != nil {
				if skipper, ok := dec.(rowSkipper); ok {
					if ts := skipper.NextDMLCommitTs(); ts != 0 && ts <= d.durableCheckpoint() {
						skipper.SkipDMLEvent()
						future.SkippedRows++
						continue
					}
				}
			}

			dml := dec.NextDMLEvent()
			if dml == nil {
				log.Panic("consumer DML decoding failed",
					zap.Int32("partition", payload.Partition),
					zap.Int64("offset", payload.Offset))
			}
			d.addRow(future, dml)
		case common.MessageTypeDDL:
			ddlEvent := dec.NextDDLEvent()
			if ddlEvent.IsBootstrap || ddlEvent.Query == "" {
				if simpleDec != nil {
					future.Events = append(future.Events, ddlEvent)
				}
				continue
			}

			future.Events = append(future.Events, ddlEvent)
		case common.MessageTypeResolved:
			future.Events = append(future.Events, &event.ResolvedEvent{ResolvedTs: dec.NextResolvedEvent()})
		}
	}
}

func (d *Group) decodeStorage(ctx context.Context, future *Future) error {
	payload := future.Payload
	schema := payload.File.Schema
	if payload.Value == nil {
		scope := event.InfluenceTypeNormal
		switch {
		case schema.Schema == "" || model.ActionType(schema.Type) == model.ActionCreateView:
			scope = event.InfluenceTypeAll
		case schema.Table == "":
			scope = event.InfluenceTypeDB
		}

		ddlEvent := schema.DDLEvent()
		if ddlEvent.TableInfo != nil {
			ddlEvent.TableInfo.UpdateTS = schema.TableVersion
		}
		ddlEvent.BlockedTables = &event.InfluencedTables{InfluenceType: scope}
		future.Events = append(future.Events, ddlEvent)
		return nil
	}

	table := schema.TableInfo()
	table.UpdateTS = schema.TableVersion

	var decoder common.Decoder
	switch d.codecConfig.Protocol {
	case config.ProtocolCsv:
		var err error
		decoder, err = csv.NewDecoderWithColumnSelector(ctx, d.codecConfig, table, payload.Value, d.selectors.GetForTableInfo(table))
		if err != nil {
			return errors.WrapError(errors.ErrCodecDecode, err)
		}
	case config.ProtocolCanalJSON:
		decoder = canal.NewTxnDecoder(d.codecConfig)
		decoder.AddKeyValue(nil, payload.Value)
	default:
		return errors.ErrCodecDecode.GenWithStack("storage consumer protocol is unsupported")
	}

	for {
		if err := context.Cause(ctx); err != nil {
			return err
		}

		kind, more := decoder.HasNext()
		if !more {
			return nil
		}

		if kind != common.MessageTypeRow {
			continue
		}

		dml := decoder.NextDMLEvent()
		if dml == nil {
			log.Panic("consumer DML decoding failed",
				zap.String("schema", schema.Schema),
				zap.String("table", schema.Table),
				zap.Uint64("tableVersion", schema.TableVersion))
		}

		dml.PhysicalTableID = payload.File.TableID
		dml.TableInfo.UpdateTS = schema.TableVersion
		future.Events = append(future.Events, dml)
	}
}

func newUpstreamDB(ctx context.Context, dsn string) *sql.DB {
	if dsn == "" {
		return nil
	}

	upstreamDB, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Panic("consumer upstream database open failed", zap.Error(err))
	}

	upstreamDB.SetMaxOpenConns(10)
	upstreamDB.SetMaxIdleConns(10)
	upstreamDB.SetConnMaxLifetime(10 * time.Minute)

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err = upstreamDB.PingContext(ctx); err != nil {
		log.Panic("consumer upstream database connection failed", zap.Error(err))
	}

	return upstreamDB
}
