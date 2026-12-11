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
	"net/url"
	"strings"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/cmd/consumer/source"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	"github.com/pingcap/ticdc/pkg/cloudstorage"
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
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	decoderQueueSize  = 32
	decodeConcurrency = 16
)

// PendingRow is a protocol-neutral handle for a DML row waiting for its schema version.
// Its raw payload is opaque outside package decode.
type PendingRow struct {
	Schema        string
	Table         string
	SchemaVersion uint64
	CommitTs      uint64
	Bytes         int64
	raw           *simple.PendingMessage
}

// Future carries one input and the events decoded from it. The decoder owning
// the input populates its decoded events, pending rows, and transport metadata,
// clears Payload to nil, and closes done; the conductor reads them after Ready.
type Future struct {
	Payload     *source.Payload
	Events      []event.Event
	Partition   int32
	Offset      int64
	Confirmable bool
	AckPos      source.AckPosition
	// Pending holds parked DML rows whose table schema was absent when decoded so
	// Conductor can park and wake them on its own goroutine.
	Pending []PendingRow
	// Bytes retains len(Payload.Key)+len(Payload.Value) before runDecoder clears Payload.
	Bytes int64
	// MultiDispatcherTableID carries Payload.File.TableID when Payload.File.MultiDispatcher
	// is true so Conductor can gate only the affected table without stalling others.
	MultiDispatcherTableID int64
	// SkippedRows counts DML rows skipped at decode time because CommitTs <= durableCheckpoint
	// or <= ReleasedWatermark.
	SkippedRows int64
	done        chan struct{}
}

// Group decodes inputs round-robin across concurrent decoders while
// preserving submission order.
type Group struct {
	// codecConfig configures the downstream-protocol event decoders.
	codecConfig *common.Config
	// upstreamDB optionally connects to upstream TiDB for handle-key-only lookups.
	upstreamDB *sql.DB
	// claimCheckStorage reads offloaded claim-check message payloads when enabled.
	claimCheckStorage storeapi.Storage
	// schemaManager tracks Confluent/Glue Avro schema registries when enabled.
	schemaManager schemamanager.SchemaManager
	// selectors applies per-table column filters for sink output parity.
	selectors *columnselector.ColumnSelectors
	// validator checks per-row partition routing invariants on decoded DML events.
	validator source.Validator
	// decoders holds the concurrent protocol decoder instances shared across workers.
	decoders []common.EventDecoder
	// pendingDecoder is a Simple decoder dedicated to Conductor's single-goroutine
	// assembly of parked DMLs via DecodePending.
	pendingDecoder *simple.Decoder
	// schemas caches table versions shared across all decoders.
	schemas *common.TableInfoProvider
	// durableCheckpoint returns the writer's durable CommitTs for pre-decode replay skipping.
	durableCheckpoint func() uint64
	// input dispatches undecoded payloads to the shared pool of decoder workers.
	input chan *Future
	// output queues inputs for the conductor in submission order. A Future may
	// still be decoding when it enters.
	output chan *Future
}

type storageDecodeState struct {
	lastCSVSchema *cloudstorage.SchemaFile
	lastCSVTable  *commonType.TableInfo
	canalTxnDec   common.Decoder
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

	// MQ buffers single messages across the shared pool, whereas storage queues
	// whole data files; cap storage backlog to decodeConcurrency files.
	queueSize := decoderQueueSize
	if kind == source.KindStorage {
		queueSize = decodeConcurrency
	}

	group := &Group{
		codecConfig: codecConfig,
		validator:   opts.Validator,
		schemas:     common.NewTableInfoProvider(),
		decoders:    make([]common.EventDecoder, decodeConcurrency),
		input:       make(chan *Future, queueSize),
		output:      make(chan *Future, queueSize),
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

// ReleasedSchemaWatermark returns the watermark through which schema versions have
// been retired. Callers must invoke it from the single goroutine owning Conductor.
func (d *Group) ReleasedSchemaWatermark() uint64 {
	if d == nil || d.schemas == nil {
		return 0
	}
	return d.schemas.ReleasedWatermark()
}

// ReleaseSchemasBefore retires cached schema versions strictly covered by watermark.
// Callers must invoke it from the single goroutine owning Conductor.
func (d *Group) ReleaseSchemasBefore(watermark uint64) {
	if d == nil || d.schemas == nil {
		return
	}
	if watermark > d.schemas.ReleasedWatermark() {
		d.schemas.ReleaseBefore(watermark)
	}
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

// Add transfers ownership of the source to the group. The reader calls it
// serially, so output receives futures in the source's submission order even
// though the decoders finish them in any order.
func (d *Group) Add(ctx context.Context, payloads []*source.Payload) error {
	for _, item := range payloads {
		f := &Future{
			Payload: item,
			done:    make(chan struct{}),
		}

		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case d.input <- f:
		}

		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case d.output <- f:
		}
	}

	return nil
}

func (d *Group) Output() <-chan *Future {
	return d.output
}

func (d *Group) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)

	for _, dec := range d.decoders {
		g.Go(func() error {
			return d.runDecoder(ctx, dec)
		})
	}

	return g.Wait()
}

func (d *Group) runDecoder(ctx context.Context, dec common.EventDecoder) error {
	simpleDec, _ := dec.(*simple.Decoder)
	skipper, _ := dec.(common.RowSkipper)
	var storageState storageDecodeState

	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case f := <-d.input:
			if err := d.decodeInput(ctx, dec, simpleDec, skipper, &storageState, f); err != nil {
				return err
			}
			f.Partition = f.Payload.Partition
			f.Offset = f.Payload.Offset
			f.Confirmable = f.Payload.Confirmable
			f.AckPos = f.Payload.AckPos
			f.Bytes = int64(len(f.Payload.Key) + len(f.Payload.Value))
			if f.Payload.File != nil && f.Payload.File.MultiDispatcher {
				f.MultiDispatcherTableID = f.Payload.File.TableID
			}
			f.Payload = nil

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

// TryDecodePending resolves item against the shared schema cache and decodes it
// when ready. It returns (nil, true) if item is covered by the released schema
// watermark and should be dropped, (dml, false) if decoded, or (nil, false) if
// the schema version has not arrived yet.
//
// Callers must invoke TryDecodePending serially from the single goroutine owning Conductor.
func (d *Group) TryDecodePending(item PendingRow, partition int32, offset int64) (dml *event.DMLEvent, skipped bool) {
	if released := d.schemas.ReleasedWatermark(); released != 0 && item.CommitTs <= released {
		return nil, true
	}
	tableInfo := d.schemas.Read(item.Schema, item.Table, item.SchemaVersion)
	if tableInfo == nil {
		return nil, false
	}
	return d.DecodePending(item, tableInfo, partition, offset), false
}

// DecodePending assembles a parked Simple DML once its table schema is ready
// and validates its original partition routing.
// Callers must invoke DecodePending serially from the single goroutine owning Conductor.
func (d *Group) DecodePending(item PendingRow, tableInfo *commonType.TableInfo, partition int32, offset int64) *event.DMLEvent {
	dml := d.pendingDecoder.DecodeDMLWithInfo(item.raw, tableInfo)

	if d.validator != nil {
		d.validator.CheckDML(dml, partition, offset)
	}

	return dml
}

func (d *Group) addRow(f *Future, dml *event.DMLEvent) {
	if d.validator != nil {
		d.validator.CheckDML(dml, f.Payload.Partition, f.Payload.Offset)
	}

	f.Events = append(f.Events, dml)
}

func (d *Group) decodeSimpleRow(schemaDecoder *simple.Decoder, future *Future) {
	pending := schemaDecoder.TakePendingDML()
	if released := d.schemas.ReleasedWatermark(); released != 0 && pending.CommitTs <= released {
		future.SkippedRows++
		return
	}

	if tableInfo := d.schemas.Read(pending.Schema, pending.Table, pending.SchemaVersion); tableInfo != nil {
		d.addRow(future, schemaDecoder.DecodeDMLWithInfo(pending, tableInfo))
		return
	}

	future.Pending = append(future.Pending, PendingRow{
		Schema:        pending.Schema,
		Table:         pending.Table,
		SchemaVersion: pending.SchemaVersion,
		CommitTs:      pending.CommitTs,
		Bytes:         pending.Bytes,
		raw:           pending,
	})
}

// decodeInput decodes one input payload into future.
func (d *Group) decodeInput(
	ctx context.Context,
	dec common.EventDecoder,
	simpleDec *simple.Decoder,
	skipper common.RowSkipper,
	storageState *storageDecodeState,
	future *Future,
) error {
	payload := future.Payload
	switch payload.Kind {
	case source.PayloadStorageDML, source.PayloadStorageDDL:
		return d.decodeStorage(ctx, storageState, future)
	case source.PayloadStorageWatermark:
		future.Events = append(future.Events, &event.ResolvedEvent{ResolvedTs: payload.Watermark})
		return nil
	}

	var checkpoint uint64
	if skipper != nil && d.durableCheckpoint != nil {
		checkpoint = d.durableCheckpoint()
	}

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
			if checkpoint != 0 {
				if ts := skipper.NextDMLCommitTs(); ts != 0 && ts <= checkpoint {
					skipper.SkipDMLEvent()
					future.SkippedRows++
					continue
				}
			}

			d.addRow(future, dec.NextDMLEvent())
		case common.MessageTypeDDL:
			ddlEvent := dec.NextDDLEvent()
			if simpleDec != nil || (!ddlEvent.IsBootstrap && ddlEvent.Query != "") {
				future.Events = append(future.Events, ddlEvent)
			}
		case common.MessageTypeResolved:
			future.Events = append(future.Events, &event.ResolvedEvent{ResolvedTs: dec.NextResolvedEvent()})
		}
	}
}

func (d *Group) decodeStorage(ctx context.Context, state *storageDecodeState, future *Future) error {
	payload := future.Payload
	schema := payload.File.Schema
	if payload.Kind == source.PayloadStorageDDL {
		future.Events = append(future.Events, schema.DDLEvent())
		return nil
	}

	var decoder common.Decoder
	switch d.codecConfig.Protocol {
	case config.ProtocolCsv:
		table := state.lastCSVTable
		if schema != state.lastCSVSchema || table == nil {
			table = schema.TableInfo()
			state.lastCSVSchema = schema
			state.lastCSVTable = table
		}
		var err error
		decoder, err = csv.NewDecoderWithColumnSelector(ctx, d.codecConfig, table, payload.Value, d.selectors.GetForTableInfo(table))
		if err != nil {
			return errors.WrapError(errors.ErrCodecDecode, err)
		}
	case config.ProtocolCanalJSON:
		if state.canalTxnDec == nil {
			state.canalTxnDec = canal.NewTxnDecoder(d.codecConfig)
		}
		decoder = state.canalTxnDec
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
		dml.PhysicalTableID = payload.File.TableID
		if dml.TableInfo.UpdateTS == 0 {
			dml.TableInfo.UpdateTS = schema.TableVersion
		}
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
