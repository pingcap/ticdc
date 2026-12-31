// Copyright 2023 PingCAP, Inc.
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

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/redo"
	"github.com/pingcap/ticdc/pkg/redo/codec"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// polymorphicRedoEvent wraps RedoLog and callback for file worker.
type polymorphicRedoEvent struct {
	commitTs         common.Ts
	data             []byte
	postEnqueue      func()
	postFlush        func()
	flushImmediately bool
	flushBarrier     chan error
}

func (e *polymorphicRedoEvent) PostFlush() {
	if e.postFlush != nil {
		e.postFlush()
	}
}

func toPolymorphicDMLEvent(
	event *commonEvent.RedoRowEvent,
) (*polymorphicRedoEvent, error) {
	rl := event.ToRedoLog()

	rawData, err := codec.MarshalRedoLog(rl, nil)
	if err != nil {
		return nil, errors.WrapError(errors.ErrMarshalFailed, err)
	}
	lenField, padBytes := EncodeFrameSize(len(rawData))
	data := make([]byte, 8+len(rawData)+padBytes)
	binary.LittleEndian.PutUint64(data[:8], lenField)
	copy(data[8:], rawData)
	// Store the callback fields instead of method values such as event.PostFlush.
	// A method value captures event and would retain its RowChange and TableInfo until the callback runs.
	return &polymorphicRedoEvent{
		commitTs:    rl.GetCommitTs(),
		postEnqueue: event.EnqueueCallback,
		postFlush:   event.Callback,
		data:        data,
	}, nil
}

type encodingTask struct {
	row     *commonEvent.RedoRowEvent
	barrier *encodingBarrier
}

type encodingBarrier struct {
	remaining atomic.Int64
	done      chan error
}

type encodingWorkerGroup struct {
	changefeed common.ChangeFeedID

	outputCh  chan *polymorphicRedoEvent
	inputChs  []chan encodingTask
	workerNum int

	nextWorker atomic.Uint64
	closed     chan error
}

func newEncodingWorkerGroup(cfg *Config) *encodingWorkerGroup {
	workerNum := cfg.EncodingWorkerNum()
	if workerNum <= 0 {
		workerNum = redo.DefaultEncodingWorkerNum
	}
	inputChs := make([]chan encodingTask, workerNum)
	for i := 0; i < workerNum; i++ {
		inputChs[i] = make(chan encodingTask, redo.DefaultEncodingInputChanSize)
	}
	return &encodingWorkerGroup{
		changefeed: cfg.ChangeFeedID(),
		inputChs:   inputChs,
		outputCh:   make(chan *polymorphicRedoEvent, redo.DefaultEncodingOutputChanSize),
		workerNum:  workerNum,
		closed:     make(chan error, 1),
	}
}

func (e *encodingWorkerGroup) Run(ctx context.Context) (err error) {
	defer func() {
		log.Warn("redo encoding workers closed",
			zap.String("keyspace", e.changefeed.Keyspace()),
			zap.String("changefeed", e.changefeed.Name()),
			zap.Error(err))
		if err != nil {
			select {
			case e.closed <- err:
			default:
			}
		}
		close(e.closed)
	}()
	g, egCtx := errgroup.WithContext(ctx)
	for i := 0; i < e.workerNum; i++ {
		idx := i
		g.Go(func() error {
			return e.runWorker(egCtx, idx)
		})
	}
	log.Info("redo log encoding workers started",
		zap.String("keyspace", e.changefeed.Keyspace()),
		zap.String("changefeed", e.changefeed.Name()),
		zap.Int("workerNum", e.workerNum))
	return g.Wait()
}

func (e *encodingWorkerGroup) AddEvent(ctx context.Context, event *commonEvent.RedoRowEvent) error {
	idx := int((e.nextWorker.Inc() - 1) % uint64(e.workerNum))
	return e.addTask(ctx, idx, encodingTask{row: event})
}

// Flush puts a marker behind the rows in each encoder's FIFO. Only the last
// encoder to reach it forwards the barrier, after all prior rows are on outputCh.
func (e *encodingWorkerGroup) Flush(ctx context.Context, done chan error) error {
	barrier := &encodingBarrier{done: done}
	barrier.remaining.Store(int64(len(e.inputChs)))
	for idx := range e.inputChs {
		if err := e.addTask(ctx, idx, encodingTask{barrier: barrier}); err != nil {
			return err
		}
	}
	return nil
}

func (e *encodingWorkerGroup) addTask(ctx context.Context, idx int, task encodingTask) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case err := <-e.closed:
		return encodingStoppedError(ctx, err)
	case e.inputChs[idx] <- task:
	}
	return nil
}

func encodingStoppedError(ctx context.Context, err error) error {
	// Cancellation and shutdown can race. A closed channel can also yield nil
	// after the first waiter has consumed the worker error.
	if ctxErr := context.Cause(ctx); ctxErr != nil {
		return ctxErr
	}
	if err == nil {
		return errors.ErrRedoWriterStopped.GenWithStackByArgs()
	}
	return errors.WrapError(errors.ErrRedoWriterStopped, err)
}

func (e *encodingWorkerGroup) runWorker(ctx context.Context, idx int) error {
	for {
		select {
		case <-ctx.Done():
			return errors.Trace(context.Cause(ctx))
		case task := <-e.inputChs[idx]:
			var redoLogEvent *polymorphicRedoEvent
			switch {
			case task.barrier != nil:
				if task.barrier.remaining.Dec() != 0 {
					continue
				}
				redoLogEvent = &polymorphicRedoEvent{flushBarrier: task.barrier.done}
			case task.row == nil:
				log.Warn("received nil event in redo encoding worker",
					zap.String("keyspace", e.changefeed.Keyspace()),
					zap.String("changefeed", e.changefeed.Name()))
				continue
			default:
				var err error
				redoLogEvent, err = toPolymorphicDMLEvent(task.row)
				if err != nil {
					return err
				}
			}
			select {
			case <-ctx.Done():
				return errors.Trace(context.Cause(ctx))
			case err := <-e.closed:
				return encodingStoppedError(ctx, err)
			case e.outputCh <- redoLogEvent:
			}
		}
	}
}
