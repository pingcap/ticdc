//  Copyright 2023 PingCAP, Inc.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  See the License for the specific language governing permissions and
//  limitations under the License.

package writer

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/pierrec/lz4/v4"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/compression"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/redo"
	redoCommon "github.com/pingcap/ticdc/pkg/redo/common"
	"github.com/pingcap/ticdc/pkg/uuid"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

type fileCache struct {
	data        []byte
	fileSize    int64
	maxCommitTs common.Ts
	// After memoryWriter become stable, this field would be used to
	// avoid traversing log files.
	minCommitTs common.Ts

	filename  string
	completed bool
	writer    *dataWriter
	// postFlush contains callbacks for the events persisted in this file.
	// Keeping callbacks with their file lets the writer release completed files
	// in creation order as soon as each durable prefix is available.
	postFlush []func()
}

type dataWriter struct {
	buf    *bytes.Buffer
	writer io.Writer
	closer io.Closer
}

func (w *dataWriter) Write(p []byte) (n int, err error) {
	return w.writer.Write(p)
}

func (w *dataWriter) Close() error {
	if w.closer != nil {
		return w.closer.Close()
	}
	return nil
}

type fileWorkerGroup struct {
	cfg           *Config
	op            *LogWriterOptions
	workerNum     int
	inputCh       chan *polymorphicRedoEvent
	extStorage    storeapi.Storage
	uuidGenerator uuid.Generator

	pool       sync.Pool
	files      []*fileCache
	flushCh    chan *fileCache
	completeCh chan *fileCache

	metricWriteBytes       prometheus.Gauge
	metricFlushAllDuration prometheus.Observer
	metricBusyRatio        prometheus.Counter
	writeGate              *writelease.Gate
}

func (f *fileWorkerGroup) setWriteGate(gate *writelease.Gate) {
	f.writeGate = gate
}

// newFileWorkerGroup creates a DML fileWorkerGroup.
// fileWorkerGroup receives encoded redo events and writes them to cache, with
// background goroutines handling file flush.
func newFileWorkerGroup(
	cfg *Config,
	inputCh chan *polymorphicRedoEvent,
	extStorage storeapi.Storage,
	opts ...Option,
) *fileWorkerGroup {
	workerNum := cfg.FlushWorkerNum()
	if workerNum <= 0 {
		workerNum = redo.DefaultFlushWorkerNum
	}

	op := &LogWriterOptions{}
	for _, opt := range opts {
		opt(op)
	}

	if inputCh == nil {
		inputCh = make(chan *polymorphicRedoEvent, redo.DefaultEncodingInputChanSize*workerNum)
	}

	return &fileWorkerGroup{
		cfg:           cfg,
		op:            op,
		workerNum:     workerNum,
		inputCh:       inputCh,
		extStorage:    extStorage,
		uuidGenerator: uuid.NewGenerator(),
		pool: sync.Pool{
			New: func() interface{} {
				// Use pointer here to prevent static checkers from reporting errors.
				// Ref: https://github.com/dominikh/go-tools/issues/1336.
				buf := make([]byte, 0, cfg.MaxLogSizeInBytes())
				return &buf
			},
		},
		flushCh:    make(chan *fileCache, 32),
		completeCh: make(chan *fileCache, workerNum),
		metricWriteBytes: redoWriteBytesGauge.
			WithLabelValues(cfg.ChangeFeedID().Keyspace(), cfg.ChangeFeedID().Name(), redo.RedoRowLogFileType),
		metricFlushAllDuration: redoFlushAllDurationHistogram.
			WithLabelValues(cfg.ChangeFeedID().Keyspace(), cfg.ChangeFeedID().Name(), redo.RedoRowLogFileType),
		metricBusyRatio: redoCommon.RedoWorkerBusyRatio.
			WithLabelValues(cfg.ChangeFeedID().Keyspace(), cfg.ChangeFeedID().Name(), redo.RedoRowLogFileType),
	}
}

func (f *fileWorkerGroup) Run(
	ctx context.Context,
) (err error) {
	defer func() {
		f.close()
		log.Warn("redo file workers closed",
			zap.String("keyspace", f.cfg.ChangeFeedID().Keyspace()),
			zap.String("changefeed", f.cfg.ChangeFeedID().Name()),
			zap.Error(err))
	}()

	eg, egCtx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		return f.bgWriteLogs(egCtx, f.inputCh)
	})
	for i := 0; i < f.workerNum; i++ {
		eg.Go(func() error {
			return f.bgFlushFileCache(egCtx)
		})
	}
	log.Info("redo file workers started",
		zap.String("keyspace", f.cfg.ChangeFeedID().Keyspace()),
		zap.String("changefeed", f.cfg.ChangeFeedID().Name()),
		zap.Int("workerNum", f.workerNum))
	return eg.Wait()
}

func (f *fileWorkerGroup) close() {
	redoFlushAllDurationHistogram.
		DeleteLabelValues(f.cfg.ChangeFeedID().Keyspace(), f.cfg.ChangeFeedID().Name(), redo.RedoRowLogFileType)
	redoWriteBytesGauge.
		DeleteLabelValues(f.cfg.ChangeFeedID().Keyspace(), f.cfg.ChangeFeedID().Name(), redo.RedoRowLogFileType)
	redoCommon.RedoWorkerBusyRatio.
		DeleteLabelValues(f.cfg.ChangeFeedID().Keyspace(), f.cfg.ChangeFeedID().Name(), redo.RedoRowLogFileType)
}

func (f *fileWorkerGroup) bgFlushFileCache(egCtx context.Context) error {
	for {
		select {
		case <-egCtx.Done():
			return errors.Trace(egCtx.Err())
		case file := <-f.flushCh:
			err := f.syncWriteFile(egCtx, file)
			if err != nil {
				return errors.Trace(err)
			}
			select {
			case <-egCtx.Done():
				return errors.Trace(egCtx.Err())
			case f.completeCh <- file:
			}
		}
	}
}

func (f *fileWorkerGroup) multiPartUpload(ctx context.Context, file *fileCache) error {
	multipartWrite, err := f.extStorage.Create(ctx, file.filename, &storeapi.WriterOption{
		Concurrency: f.cfg.FlushConcurrency(),
	})
	if err != nil {
		return errors.Trace(err)
	}
	if _, err = multipartWrite.Write(ctx, file.writer.buf.Bytes()); err != nil {
		return errors.Trace(err)
	}
	return errors.Trace(multipartWrite.Close(ctx))
}

func (f *fileWorkerGroup) bgWriteLogs(
	egCtx context.Context, inputCh <-chan *polymorphicRedoEvent,
) (err error) {
	d := time.Duration(f.cfg.FlushIntervalInMs()) * time.Millisecond
	ticker := time.NewTicker(d)
	defer ticker.Stop()
	for {
		select {
		case <-egCtx.Done():
			return errors.Trace(egCtx.Err())
		case file := <-f.completeCh:
			start := time.Now()
			f.completeFile(file)
			f.metricBusyRatio.Add(time.Since(start).Seconds())
		case <-ticker.C:
			start := time.Now()
			err := f.flushAll(egCtx)
			f.metricBusyRatio.Add(time.Since(start).Seconds())
			if err != nil {
				return errors.Trace(err)
			}
		case event := <-inputCh:
			if event == nil {
				log.Error("inputCh of redo file worker is closed unexpectedly")
				return errors.ErrUnexpected.FastGenByArgs("inputCh of redo file worker is closed unexpectedly")
			}
			if event.flushBarrier != nil {
				start := time.Now()
				err := f.flushAll(egCtx)
				f.metricBusyRatio.Add(time.Since(start).Seconds())
				event.flushBarrier <- err
				if err != nil {
					return errors.Trace(err)
				}
				continue
			}
			start := time.Now()
			err := f.writeToCache(egCtx, event)
			if err != nil {
				f.metricBusyRatio.Add(time.Since(start).Seconds())
				return errors.Trace(err)
			}
			if event.flushImmediately {
				if err := f.flushAll(egCtx); err != nil {
					f.metricBusyRatio.Add(time.Since(start).Seconds())
					return errors.Trace(err)
				}
			}
			f.metricBusyRatio.Add(time.Since(start).Seconds())
		}
	}
}

func (f *fileWorkerGroup) syncWriteFile(egCtx context.Context, file *fileCache) error {
	failpoint.Inject("PauseRedoFileUpload", func() {
		failpoint.Inject("WaitRedoFileUpload", nil)
	})
	var err error
	if err = writelease.WaitForWrite(egCtx, f.writeGate); err != nil {
		return err
	}
	start := time.Now()
	file.filename = f.getLogFileName(file.maxCommitTs)
	if err = file.writer.Close(); err != nil {
		return err
	}
	if err = writelease.WaitForWrite(egCtx, f.writeGate); err != nil {
		return err
	}
	if f.cfg.FlushConcurrency() <= 1 {
		err = f.extStorage.WriteFile(egCtx, file.filename, file.writer.buf.Bytes())
	} else {
		err = f.multiPartUpload(egCtx, file)
	}
	f.metricFlushAllDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		return err
	}
	// Capture the backing slice before clearing the cache field: taking the
	// address of file.data itself and putting that interior pointer would hand
	// the pool a pointer to a nil slice (file.data is set to nil below), losing
	// the max-log-size buffer reuse and keeping the whole fileCache alive.
	buf := file.data[:0]
	file.data = nil
	f.pool.Put(&buf)
	return nil
}

// newFileCache write event to a new file cache.
func (f *fileWorkerGroup) newFileCache(
	data []byte, commitTs common.Ts, postFlush func(),
) *fileCache {
	bufPtr := f.pool.Get().(*[]byte)
	buf := *bufPtr
	buf = buf[:0]
	var (
		wr     io.Writer
		closer io.Closer
	)
	bufferWriter := bytes.NewBuffer(buf)
	wr = bufferWriter
	if f.cfg.Compression() == compression.LZ4 {
		wr = lz4.NewWriter(bufferWriter)
		closer = wr.(io.Closer)
	}
	_, err := wr.Write(data)
	if err != nil {
		log.Error("write to new file failed", zap.Error(err))
		return nil
	}

	dw := &dataWriter{
		buf:    bufferWriter,
		writer: wr,
		closer: closer,
	}
	return &fileCache{
		data:        buf,
		fileSize:    int64(len(data)),
		maxCommitTs: commitTs,
		minCommitTs: commitTs,
		writer:      dw,
		postFlush:   []func(){postFlush},
	}
}

func (f *fileWorkerGroup) writeToCache(
	egCtx context.Context, event *polymorphicRedoEvent,
) (err error) {
	commitTs := event.commitTs
	data := event.data
	if len(data) == 0 {
		return errors.ErrUnexpected.FastGenByArgs("encoded redo event data is empty")
	}
	writeLen := int64(len(data))
	if writeLen > f.cfg.MaxLogSizeInBytes() {
		// TODO: maybe we need to deal with the oversized commonEvent.
		return errors.ErrRedoFileSizeExceed.GenWithStackByArgs(writeLen, f.cfg.MaxLogSizeInBytes())
	}
	defer f.metricWriteBytes.Add(float64(writeLen))

	if len(f.files) == 0 {
		file := f.newFileCache(data, commitTs, event.postFlush)
		if file == nil {
			return errors.ErrRedoWriterStopped.FastGenByArgs("failed to create file cache")
		}
		f.files = append(f.files, file)
		return nil
	}

	file := f.files[len(f.files)-1]
	if file.fileSize+writeLen > f.cfg.MaxLogSizeInBytes() {
		if err := f.sendFileToFlush(egCtx, file); err != nil {
			return errors.Trace(err)
		}
		file := f.newFileCache(data, commitTs, event.postFlush)
		if file == nil {
			return errors.ErrRedoWriterStopped.FastGenByArgs("failed to create file cache")
		}
		f.files = append(f.files, file)
		return nil
	}

	_, err = file.writer.Write(data)
	if err != nil {
		return err
	}

	file.fileSize += writeLen
	file.postFlush = append(file.postFlush, event.postFlush)
	if commitTs > file.maxCommitTs {
		file.maxCommitTs = commitTs
	}
	if commitTs < file.minCommitTs {
		file.minCommitTs = commitTs
	}
	return nil
}

func (f *fileWorkerGroup) flushAll(egCtx context.Context) error {
	if len(f.files) == 0 {
		return nil
	}

	file := f.files[len(f.files)-1]
	if err := f.sendFileToFlush(egCtx, file); err != nil {
		return errors.Trace(err)
	}

	// Uploads may finish out of order. Drain every file before accepting more
	// writes so an uploaded tail cannot be reused after its buffer is pooled.
	for len(f.files) > 0 {
		select {
		case <-egCtx.Done():
			// A failed upload cancels the group. Report the upload error to
			// the barrier waiter before it can mask the failure as cancellation.
			return context.Cause(egCtx)
		case completed := <-f.completeCh:
			f.completeFile(completed)
		}
	}
	failpoint.Inject("CheckRedoFileLifecycle", func() {
		if len(f.files) != 0 {
			log.Panic("redo flush returned with pending files", zap.Int("pendingFiles", len(f.files)))
		}
	})
	return nil
}

// sendFileToFlush submits a file without blocking completion handling when the
// flush queue is full. Only the log writer goroutine calls this method and
// completeFile, so the file list and callbacks remain single-owner state.
func (f *fileWorkerGroup) sendFileToFlush(ctx context.Context, file *fileCache) error {
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case completed := <-f.completeCh:
			f.completeFile(completed)
		case f.flushCh <- file:
			return nil
		}
	}
}

func (f *fileWorkerGroup) completeFile(file *fileCache) {
	failpoint.Inject("CheckRedoFileLifecycle", func() {
		if len(f.files) > 1 && file == f.files[len(f.files)-1] && !f.files[0].completed {
			log.Info("inject redo tail upload completed before older files")
		}
	})
	file.completed = true

	released := 0
	for released < len(f.files) && f.files[released].completed {
		completed := f.files[released]
		for _, callback := range completed.postFlush {
			if callback != nil {
				callback()
			}
		}
		completed.postFlush = nil
		f.files[released] = nil
		released++
	}
	f.files = f.files[released:]
}

func (f *fileWorkerGroup) getLogFileName(maxCommitTS common.Ts) string {
	if f.op != nil && f.op.GetLogFileName != nil {
		return f.op.GetLogFileName()
	}
	uid := f.uuidGenerator.NewString()
	if common.DefaultKeyspaceName == f.cfg.ChangeFeedID().Keyspace() {
		return fmt.Sprintf(redo.RedoLogFileFormatV1,
			f.cfg.CaptureID(), f.cfg.ChangeFeedID().Name(), redo.RedoRowLogFileType,
			maxCommitTS, uid, redo.LogEXT)
	}
	return fmt.Sprintf(redo.RedoLogFileFormatV2,
		f.cfg.CaptureID(), f.cfg.ChangeFeedID().Keyspace(), f.cfg.ChangeFeedID().Name(),
		redo.RedoRowLogFileType, maxCommitTS, uid, redo.LogEXT)
}
