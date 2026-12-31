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

package redo

import (
	"context"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/downstreamadapter/sink/helper"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/redo/writer"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/ticdc/utils/chann"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// Sink manages redo log writer, buffers un-persistent redo logs, calculates
// redo log resolved ts. It implements Sink interface.
type Sink struct {
	ctx          context.Context
	cancel       context.CancelCauseFunc
	changefeedID common.ChangeFeedID
	ddlWriter    writer.RedoDDLWriter
	dmlWriter    writer.RedoDMLWriter

	logBuffer         *chann.UnlimitedChannel[logMessage, any]
	maxLogSizeInBytes int

	// isNormal indicate whether the sink is in the normal state.
	isNormal *atomic.Bool
	isClosed *atomic.Bool

	metricCollector *metricCollector
}

type logMessage struct {
	row          *commonEvent.RedoRowEvent
	flushBarrier chan error
}

// New creates a new redo sink.
func New(ctx context.Context, changefeedID common.ChangeFeedID,
	cfg *config.ConsistentConfig,
) (*Sink, error) {
	var err error
	config, err := writer.NewConfig(changefeedID, cfg)
	if err != nil {
		return nil, err
	}
	s := &Sink{
		changefeedID:      changefeedID,
		logBuffer:         chann.NewUnlimitedChannelDefault[logMessage](),
		maxLogSizeInBytes: int(config.MaxLogSizeInBytes()),
		isNormal:          atomic.NewBool(true),
		isClosed:          atomic.NewBool(false),
	}

	var (
		start     = time.Now()
		ddlWriter writer.RedoDDLWriter
		dmlWriter writer.RedoDMLWriter
	)
	defer func() {
		if err == nil {
			return
		}
		if ddlWriter != nil {
			if closeErr := ddlWriter.Close(); closeErr != nil && !errors.Is(closeErr, context.Canceled) {
				log.Warn("redo: failed to close ddl writer after create failure",
					zap.String("keyspace", changefeedID.Keyspace()),
					zap.String("changefeed", changefeedID.Name()),
					zap.Error(closeErr))
			}
		}
		if dmlWriter != nil {
			if closeErr := dmlWriter.Close(); closeErr != nil && !errors.Is(closeErr, context.Canceled) {
				log.Warn("redo: failed to close dml writer after create failure",
					zap.String("keyspace", changefeedID.Keyspace()),
					zap.String("changefeed", changefeedID.Name()),
					zap.Error(closeErr))
			}
		}
	}()

	ddlWriter, err = writer.NewDDLWriter(ctx, config)
	if err != nil {
		log.Error("redo: failed to create redo log writer",
			zap.String("keyspace", changefeedID.Keyspace()),
			zap.String("changefeed", changefeedID.Name()),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err))
		return nil, err
	}
	dmlWriter, err = writer.NewDMLWriter(ctx, config)
	if err != nil {
		log.Error("redo: failed to create redo log writer",
			zap.String("keyspace", changefeedID.Keyspace()),
			zap.String("changefeed", changefeedID.Name()),
			zap.Duration("duration", time.Since(start)),
			zap.Error(err))
		return nil, err
	}
	s.ctx, s.cancel = context.WithCancelCause(ctx)
	s.ddlWriter = ddlWriter
	s.dmlWriter = dmlWriter
	s.metricCollector = newMetricCollector(changefeedID)
	return s, nil
}

func (s *Sink) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		defer s.logBuffer.Close()
		return s.dmlWriter.Run(ctx)
	})
	g.Go(func() error {
		return s.sendMessages(ctx)
	})
	err := g.Wait()
	s.isNormal.Store(false)
	s.cancel(err)
	return err
}

func (s *Sink) FlushDMLBeforeBlock(_ commonEvent.BlockEvent) error {
	if s.isClosed.Load() || !s.isNormal.Load() {
		return errors.ErrRedoWriterStopped.GenWithStackByArgs()
	}
	// The writer may not have seen all rows in logBuffer yet. Queue the
	// barrier with them so the dispatcher cannot report WAITING too early.
	done := make(chan error, 1)
	s.logBuffer.Push(logMessage{flushBarrier: done})
	select {
	case <-s.ctx.Done():
		return context.Cause(s.ctx)
	case err := <-done:
		if err != nil {
			s.isNormal.Store(false)
		}
		return err
	}
}

func (s *Sink) WriteBlockEvent(event commonEvent.BlockEvent) error {
	switch e := event.(type) {
	case *commonEvent.DDLEvent:
		start := time.Now()
		err := s.ddlWriter.WriteDDLEvent(s.ctx, e)
		if err != nil {
			s.isNormal.Store(false)
			return err
		}
		if s.metricCollector != nil {
			s.metricCollector.observeDDLWrite(time.Since(start))
		}
		log.Info("redo sink send DDL event",
			zap.String("keyspace", s.changefeedID.Keyspace()), zap.String("changefeed", s.changefeedID.Name()),
			zap.String("query", e.GetDDLQuery()), zap.Uint64("startTs", event.GetStartTs()), zap.Uint64("commitTs", event.GetCommitTs()),
			zap.String("schema", e.GetSchemaName()), zap.String("table", e.GetTableName()), zap.Int64("tableID", e.GetTableID()))
	}
	return nil
}

func (s *Sink) AddDMLEvent(event *commonEvent.DMLEvent) {
	rowsCount := event.Len()
	events := make([]logMessage, 0, rowsCount)
	postEnqueue, postFlush := event.DetachPostCallbacks()
	rowPostEnqueue := helper.NewRowCallback(uint64(rowsCount), postEnqueue)
	rowPostFlush := helper.NewRowCallback(uint64(rowsCount), postFlush)

	var (
		startTs         = event.GetStartTs()
		commitTs        = event.GetCommitTs()
		physicalTableID = event.GetTableID()
	)
	for {
		row, ok := event.GetNextRow()
		if !ok {
			event.Rewind()
			break
		}
		events = append(events, logMessage{row: &commonEvent.RedoRowEvent{
			StartTs:         startTs,
			CommitTs:        commitTs,
			Event:           row,
			PhysicalTableID: physicalTableID,
			TableInfo:       event.TableInfo,
			Callback:        rowPostFlush,
			EnqueueCallback: rowPostEnqueue,
		}})
	}
	s.logBuffer.Push(events...)
}

func (s *Sink) SetWriteGate(gate *writelease.Gate) {
	s.dmlWriter.SetWriteGate(gate)
	s.ddlWriter.SetWriteGate(gate)
}

func (s *Sink) IsNormal() bool {
	return s.isNormal.Load()
}

func (s *Sink) SinkType() common.SinkType {
	return common.RedoSinkType
}

func (s *Sink) SetTableSchemaStore(tableSchemaStore *commonEvent.TableSchemaStore) {
	s.ddlWriter.SetTableSchemaStore(tableSchemaStore)
}

func (s *Sink) Close() {
	if !s.isClosed.CompareAndSwap(false, true) {
		return
	}
	start := time.Now()
	s.cancel(errors.ErrRedoWriterStopped.FastGenByArgs())
	s.logBuffer.Close()
	if s.ddlWriter != nil {
		if err := s.ddlWriter.Close(); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("redo sink fails to close ddl writer",
				zap.String("keyspace", s.changefeedID.Keyspace()),
				zap.String("changefeed", s.changefeedID.Name()),
				zap.Error(err))
		}
	}
	if s.dmlWriter != nil {
		if err := s.dmlWriter.Close(); err != nil && !errors.Is(err, context.Canceled) {
			log.Error("redo sink fails to close dml writer",
				zap.String("keyspace", s.changefeedID.Keyspace()),
				zap.String("changefeed", s.changefeedID.Name()),
				zap.Error(err))
		}
	}
	if s.metricCollector != nil {
		s.metricCollector.close()
	}
	log.Info("redo sink closed",
		zap.String("keyspace", s.changefeedID.Keyspace()),
		zap.String("changefeed", s.changefeedID.Name()),
		zap.Duration("duration", time.Since(start)))
}

func (s *Sink) sendMessages(ctx context.Context) error {
	for {
		event, ok, err := s.logBuffer.GetWithContext(ctx)
		if err != nil {
			return errors.Trace(err)
		}
		if !ok {
			return nil
		}
		if event.flushBarrier != nil {
			err := s.dmlWriter.FlushPendingEvents(ctx)
			event.flushBarrier <- err
			if err != nil {
				return err
			}
			continue
		}

		start := time.Now()
		if err := s.dmlWriter.AddDMLEvents(ctx, event.row); err != nil {
			return err
		}
		if s.metricCollector != nil {
			s.metricCollector.observeRowWrite(1, time.Since(start))
		}
	}
}

func (s *Sink) AddCheckpointTs(_ uint64) {}

func (s *Sink) BatchCount() int {
	return 4096
}

func (s *Sink) BatchBytes() int {
	return s.maxLogSizeInBytes
}
