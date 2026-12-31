// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package writer

import (
	"context"
	"encoding/binary"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/pingcap/log"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/redo"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/spool"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

var _ RedoDMLWriter = (*dmlWriter)(nil)

type dmlWriter struct {
	cfg           *Config
	encodeWorkers *encodingWorkerGroup
	fileWorkers   *fileWorkerGroup
	spool         *spool.Spool
	spoolEntries  *chann.UnlimitedChannel[*redoSpoolEntry, any]
	extStorage    storeapi.Storage

	lifecycleMu sync.Mutex
	runStarted  bool
	closed      atomic.Bool
	cancel      context.CancelFunc
	runDone     chan struct{}
	closeOnce   sync.Once
}

type redoSpoolEntry struct {
	entry            *spool.Entry
	flushImmediately bool
	flushBarrier     chan error
}

const (
	redoSpoolDirectory = "redo-sink-spool"
	// Keep the redo spool's in-memory hot set small enough that it does not
	// compete with the changefeed event quota. The spool can use local disk for
	// the remaining encoded events.
	defaultRedoSpoolMemoryRatio = 0.2
	maxRedoSpoolMemoryBytes     = int64(256 * 1024 * 1024)

	// Batch encoded rows before handing them to the spool. The spool supports
	// multiple messages per entry, and batching avoids one local append/read and
	// one unlimited-channel node per row under sustained workloads.
	redoSpoolBatchCount           = 4096
	redoSpoolBatchBytes           = 16 * 1024 * 1024
	redoSpoolInitialBatchCapacity = 64
)

func redoSpoolMemoryRatio(diskQuotaBytes int64) float64 {
	if diskQuotaBytes <= 0 {
		diskQuotaBytes = redo.DefaultSpoolDiskQuota
	}
	maxMemoryRatio := float64(maxRedoSpoolMemoryBytes) / float64(diskQuotaBytes)
	if maxMemoryRatio < defaultRedoSpoolMemoryRatio {
		return maxMemoryRatio
	}
	return defaultRedoSpoolMemoryRatio
}

// NewDMLWriter creates a new redo DML writer.
func NewDMLWriter(
	ctx context.Context, cfg *Config, opts ...Option,
) (RedoDMLWriter, error) {
	uri := cfg.URI()
	if redo.IsBlackholeStorage(uri.Scheme) {
		return newBlackHoleDMLWriter(strings.HasSuffix(uri.Scheme, "invalid")), nil
	}
	return newDMLWriter(ctx, cfg, opts...)
}

func newDMLWriter(
	ctx context.Context, cfg *Config, opts ...Option,
) (RedoDMLWriter, error) {
	extStorage, err := redo.InitExternalStorage(ctx, *cfg.URI())
	if err != nil {
		return nil, err
	}

	encodeWorkers := newEncodingWorkerGroup(cfg)
	fileWorkerInput := make(chan *polymorphicRedoEvent, redo.DefaultEncodingOutputChanSize)
	fileWorkers := newFileWorkerGroup(
		cfg, fileWorkerInput, extStorage, opts...)
	spoolRootDir := filepath.Join(
		config.GetGlobalServerConfig().DataDir, config.DefaultRedoDir,
	)
	spoolBuffer, err := spool.New(
		cfg.ChangeFeedID(),
		spool.WithRootDir(spoolRootDir),
		spool.WithDirectoryNamespace(redoSpoolDirectory, cfg.CaptureID()),
		spool.WithDiskQuotaBytes(cfg.SpoolDiskQuota()),
		spool.WithMemoryRatio(redoSpoolMemoryRatio(cfg.SpoolDiskQuota())),
	)
	if err != nil {
		extStorage.Close()
		return nil, err
	}

	return &dmlWriter{
		cfg:           cfg,
		encodeWorkers: encodeWorkers,
		fileWorkers:   fileWorkers,
		spool:         spoolBuffer,
		spoolEntries:  chann.NewUnlimitedChannelDefault[*redoSpoolEntry](),
		extStorage:    extStorage,
		runDone:       make(chan struct{}),
	}, nil
}

func (l *dmlWriter) Run(ctx context.Context) error {
	l.lifecycleMu.Lock()
	if l.closed.Load() || l.runStarted {
		l.lifecycleMu.Unlock()
		return errors.ErrRedoWriterStopped.GenWithStackByArgs()
	}
	l.runStarted = true
	newCtx, cancel := context.WithCancel(ctx)
	l.cancel = cancel
	l.lifecycleMu.Unlock()
	defer cancel()
	defer close(l.runDone)
	defer l.closed.Store(true)

	eg, egCtx := errgroup.WithContext(newCtx)
	eg.Go(func() error {
		return l.encodeWorkers.Run(egCtx)
	})
	eg.Go(func() error {
		return l.writeEncodedEventsToSpool(egCtx)
	})
	eg.Go(func() error {
		return l.readEncodedEventsFromSpool(egCtx)
	})
	eg.Go(func() error {
		return l.fileWorkers.Run(egCtx)
	})
	err := eg.Wait()
	// The writer may stop because the caller canceled ctx. Report the cancellation
	// instead of a generic stopped-writer error so callers can tell them apart.
	if ctxErr := context.Cause(ctx); ctxErr != nil && errors.Is(err, errors.ErrRedoWriterStopped) {
		return errors.Trace(ctxErr)
	}
	return err
}

func (l *dmlWriter) writeEncodedEventsToSpool(ctx context.Context) error {
	var pending *polymorphicRedoEvent
	for {
		first := pending
		pending = nil
		if first == nil {
			select {
			case <-ctx.Done():
				return errors.Trace(context.Cause(ctx))
			case first = <-l.encodeWorkers.outputCh:
			}
		}
		if first == nil {
			return errors.ErrUnexpected.FastGenByArgs("encoded redo event is nil")
		}
		if first.flushBarrier != nil {
			l.spoolEntries.Push(&redoSpoolEntry{flushBarrier: first.flushBarrier})
			continue
		}

		events := make([]*polymorphicRedoEvent, 0, redoSpoolInitialBatchCapacity)
		events = append(events, first)
		batchBytes := len(first.data)
	drain:
		for len(events) < redoSpoolBatchCount && batchBytes < redoSpoolBatchBytes {
			select {
			case <-ctx.Done():
				return errors.Trace(context.Cause(ctx))
			case event := <-l.encodeWorkers.outputCh:
				if event == nil {
					return errors.ErrUnexpected.FastGenByArgs("encoded redo event is nil")
				}
				if event.flushBarrier != nil || batchBytes+len(event.data) > redoSpoolBatchBytes {
					pending = event
					break drain
				}
				events = append(events, event)
				batchBytes += len(event.data)
			default:
				break drain
			}
		}

		msgs := make([]*common.Message, 0, len(events))
		postEnqueueCallbacks := make([]func(), 0, len(events))
		for _, event := range events {
			key := make([]byte, 8)
			binary.LittleEndian.PutUint64(key, event.commitTs)
			msg := common.NewMsg(key, event.data)
			// Keep one callback slot per message so the spool reader can map
			// callbacks back to their encoded rows without losing association.
			msg.Callback = event.postFlush
			if msg.Callback == nil {
				msg.Callback = func() {}
			}
			msgs = append(msgs, msg)
			if event.postEnqueue != nil {
				postEnqueueCallbacks = append(postEnqueueCallbacks, event.postEnqueue)
			}
		}
		var postEnqueue func()
		if len(postEnqueueCallbacks) != 0 {
			postEnqueue = func() {
				for _, callback := range postEnqueueCallbacks {
					callback()
				}
			}
		}

		for {
			action, entry, err := l.spool.TryEnqueue(msgs, postEnqueue)
			if err != nil {
				return err
			}
			if action == spool.EnqueueActionWaitDiskQuota {
				if err := l.flushPendingEvents(ctx); err != nil {
					return err
				}
				if err := l.spool.WaitForDiskQuota(ctx, msgs); err != nil {
					return err
				}
				continue
			}
			l.spoolEntries.Push(&redoSpoolEntry{
				entry:            entry,
				flushImmediately: action == spool.EnqueueActionAcceptedOversized,
			})
			break
		}
	}
}

// flushPendingEvents is called by the spool writer itself to free disk quota.
// It must only flush entries already in the spool, bypassing the encoders.
func (l *dmlWriter) flushPendingEvents(ctx context.Context) error {
	flushBarrier := make(chan error, 1)
	l.spoolEntries.Push(&redoSpoolEntry{flushBarrier: flushBarrier})
	select {
	case <-ctx.Done():
		return errors.Trace(context.Cause(ctx))
	case err := <-flushBarrier:
		return err
	}
}

func (l *dmlWriter) readEncodedEventsFromSpool(ctx context.Context) error {
	for {
		spooled, ok, err := l.spoolEntries.GetWithContext(ctx)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if spooled.flushBarrier != nil {
			select {
			case <-ctx.Done():
				return errors.Trace(context.Cause(ctx))
			case l.fileWorkers.inputCh <- &polymorphicRedoEvent{flushBarrier: spooled.flushBarrier}:
			}
			continue
		}
		entry := spooled.entry
		reader, err := l.spool.NewMessageReader(entry)
		if err != nil {
			return err
		}
		encodedEvents := make([]*polymorphicRedoEvent, 0, redoSpoolInitialBatchCapacity)
		for {
			key, data, _, ok, err := reader.Next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			if len(key) != 8 || len(data) == 0 {
				return errors.ErrUnexpected.FastGenByArgs("invalid encoded redo spool entry")
			}
			encodedEvents = append(encodedEvents, &polymorphicRedoEvent{
				commitTs: binary.LittleEndian.Uint64(key),
				data:     data,
			})
		}
		if len(encodedEvents) == 0 {
			return errors.ErrUnexpected.FastGenByArgs("encoded redo spool entry is empty")
		}
		postFlushCallbacks := reader.PostFlushCallbacks()
		if len(postFlushCallbacks) != len(encodedEvents) {
			return errors.ErrUnexpected.FastGenByArgs(
				"encoded redo spool entry callback count does not match message count")
		}
		var remaining atomic.Int64
		remaining.Store(int64(len(encodedEvents)))
		for i, encodedEvent := range encodedEvents {
			callback := postFlushCallbacks[i]
			encodedEvent.flushImmediately = spooled.flushImmediately && i == len(encodedEvents)-1
			encodedEvent.postFlush = func() {
				callback()
				if remaining.Add(-1) == 0 {
					l.spool.Release(entry)
				}
			}
			select {
			case <-ctx.Done():
				return errors.Trace(context.Cause(ctx))
			case l.fileWorkers.inputCh <- encodedEvent:
			}
		}
	}
}

func (l *dmlWriter) AddDMLEvents(ctx context.Context, events ...*commonEvent.RedoRowEvent) error {
	// Check cancellation first: the writer stops because of it, and the caller
	// must not see a stopped-writer error that hides the cancellation.
	if ctxErr := context.Cause(ctx); ctxErr != nil {
		return errors.Trace(ctxErr)
	}
	if l.closed.Load() {
		return errors.ErrRedoWriterStopped.GenWithStackByArgs()
	}
	for _, event := range events {
		if event == nil {
			log.Warn("writing nil event to redo log, ignore this",
				zap.String("keyspace", l.cfg.ChangeFeedID().Keyspace()),
				zap.String("changefeed", l.cfg.ChangeFeedID().Name()))
			continue
		}
		if err := l.encodeWorkers.AddEvent(ctx, event); err != nil {
			return err
		}
	}
	return nil
}

func (l *dmlWriter) FlushPendingEvents(ctx context.Context) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if l.closed.Load() {
		return errors.ErrRedoWriterStopped.GenWithStackByArgs()
	}
	done := make(chan error, 1)
	if err := l.encodeWorkers.Flush(ctx, done); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case err := <-l.encodeWorkers.closed:
		return encodingStoppedError(ctx, err)
	case err := <-done:
		return err
	}
}

func (l *dmlWriter) SetWriteGate(gate *writelease.Gate) {
	l.fileWorkers.setWriteGate(gate)
}

func (l *dmlWriter) Close() error {
	l.closeOnce.Do(func() {
		l.closed.Store(true)

		l.lifecycleMu.Lock()
		cancel := l.cancel
		runStarted := l.runStarted
		l.lifecycleMu.Unlock()

		if cancel != nil {
			cancel()
		}
		if runStarted {
			<-l.runDone
		} else {
			// Run will never start the encoders to wake outstanding flushes.
			close(l.encodeWorkers.closed)
		}

		l.extStorage.Close()
		l.spool.Close()
	})
	return nil
}
