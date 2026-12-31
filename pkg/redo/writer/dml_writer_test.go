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
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/redo/testutil"
	"github.com/pingcap/ticdc/pkg/sink/spool"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/stretchr/testify/require"
)

func useTestDataDir(t *testing.T) string {
	t.Helper()
	originalConfig := config.GetGlobalServerConfig()
	testConfig := originalConfig.Clone()
	testConfig.DataDir = t.TempDir()
	config.StoreGlobalServerConfig(testConfig)
	t.Cleanup(func() {
		config.StoreGlobalServerConfig(originalConfig)
	})
	return testConfig.DataDir
}

func TestNewDMLWriter(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dataDir := useTestDataDir(t)

	_, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)
	changefeedID := common.NewChangeFeedIDWithName("test-changefeed", common.DefaultKeyspaceName)
	consistentCfg := testutil.NewConsistentConfig(uri.String())
	consistentCfg.SpoolDiskQuota = util.AddressOf(int64(1024))
	cfg, err := NewConfig(changefeedID, consistentCfg)
	require.NoError(t, err)
	cfg.captureID = "capture-a"

	lw, err := NewDMLWriter(ctx, cfg)
	require.NoError(t, err)
	spoolDir := filepath.Join(
		dataDir, config.DefaultRedoDir, redoSpoolDirectory, cfg.CaptureID(),
		changefeedID.Keyspace(), changefeedID.Name(),
	)
	require.DirExists(t, spoolDir)
	require.NoError(t, lw.Close())
	require.NoDirExists(t, spoolDir)
	require.Error(t, lw.Run(ctx))
	require.ErrorIs(t, lw.FlushPendingEvents(ctx), errors.ErrRedoWriterStopped)
	require.NoError(t, lw.Close())
}

func TestDMLWriterCloseWaitsForRunBeforeClosingSpool(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dataDir := useTestDataDir(t)

	_, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)
	changefeedID := common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName)
	consistentCfg := testutil.NewConsistentConfig(uri.String())
	consistentCfg.SpoolDiskQuota = util.AddressOf(int64(1))
	consistentCfg.MaxLogSize = util.AddressOf(int64(1))
	consistentCfg.EncodingWorkerNum = util.AddressOf(1)
	consistentCfg.FlushWorkerNum = util.AddressOf(1)
	cfg, err := NewConfig(changefeedID, consistentCfg)
	require.NoError(t, err)
	cfg.captureID = "capture-a"

	lw, err := NewDMLWriter(ctx, cfg)
	require.NoError(t, err)
	spoolDir := filepath.Join(
		dataDir, config.DefaultRedoDir, redoSpoolDirectory, cfg.CaptureID(),
		changefeedID.Keyspace(), changefeedID.Name(),
	)

	runDone := make(chan error, 1)
	go func() {
		runDone <- lw.Run(ctx)
	}()

	callbackStarted := make(chan struct{})
	releaseCallback := make(chan struct{})
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseCallback) })
	}
	t.Cleanup(release)
	require.NoError(t, lw.AddDMLEvents(ctx, &commonEvent.RedoRowEvent{
		CommitTs: 1,
		Callback: func() {
			close(callbackStarted)
			<-releaseCallback
		},
	}))
	select {
	case <-callbackStarted:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for post-flush callback")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- lw.Close()
	}()
	select {
	case err := <-closeDone:
		require.FailNow(t, "Close returned before the running pipeline exited", "error: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	require.DirExists(t, spoolDir)

	release()
	require.NoError(t, <-closeDone)
	require.ErrorIs(t, <-runDone, context.Canceled)
	require.NoDirExists(t, spoolDir)
	require.Error(t, lw.AddDMLEvents(ctx, &commonEvent.RedoRowEvent{}))
	require.NoError(t, lw.Close())
}

// TestDMLWriterCancelReportsCanceled verifies that a writer stopped by context
// cancellation reports the cancellation from Run and AddDMLEvents instead of
// ErrRedoWriterStopped. The sink may still hand over buffered rows after the run
// loop exited, and those writes must not hide why the writer stopped.
func TestDMLWriterCancelReportsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	useTestDataDir(t)

	_, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)
	changefeedID := common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName)
	cfg, err := NewConfig(changefeedID, testutil.NewConsistentConfig(uri.String()))
	require.NoError(t, err)
	cfg.captureID = "capture-cancel"

	lw, err := NewDMLWriter(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, lw.Close())
	})

	runDone := make(chan error, 1)
	go func() {
		runDone <- lw.Run(ctx)
	}()

	cancel()
	select {
	case err := <-runDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "dml writer did not stop after context cancellation")
	}
	require.ErrorIs(t, lw.AddDMLEvents(ctx, &commonEvent.RedoRowEvent{}), context.Canceled)
	require.ErrorIs(t, lw.FlushPendingEvents(ctx), context.Canceled)
}

func TestRedoSpoolMemoryRatio(t *testing.T) {
	t.Parallel()

	require.Equal(t, 0.025, redoSpoolMemoryRatio(0))
	require.Equal(t, 0.025, redoSpoolMemoryRatio(-1))
	require.Equal(t, defaultRedoSpoolMemoryRatio, redoSpoolMemoryRatio(1024*1024*1024))
	require.Equal(t, 0.025, redoSpoolMemoryRatio(10*1024*1024*1024))
}

func TestDMLWriterSpoolsEncodedBytesBeforePostEnqueue(t *testing.T) {
	changefeedID := common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName)
	spoolBuffer, err := spool.New(
		changefeedID,
		spool.WithRootDir(t.TempDir()),
		spool.WithDiskQuotaBytes(1000),
		spool.WithSegmentBytes(1<<20),
		spool.WithMemoryRatio(0.2),
		spool.WithHighWatermarkRatio(0.6),
		spool.WithLowWatermarkRatio(0.3),
	)
	require.NoError(t, err)
	defer spoolBuffer.Close()

	encodedCh := make(chan *polymorphicRedoEvent, 2)
	dmlWriter := &dmlWriter{
		encodeWorkers: &encodingWorkerGroup{outputCh: encodedCh},
		spool:         spoolBuffer,
		spoolEntries:  chann.NewUnlimitedChannelDefault[*redoSpoolEntry](),
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- dmlWriter.writeEncodedEventsToSpool(ctx)
	}()

	var firstEnqueued atomic.Int64
	var secondEnqueued atomic.Int64
	firstData := []byte(strings.Repeat("a", 350))
	secondData := []byte(strings.Repeat("b", 350))
	encodedCh <- &polymorphicRedoEvent{
		commitTs:    1,
		data:        firstData,
		postEnqueue: func() { firstEnqueued.Add(1) },
	}

	readCtx, readCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer readCancel()
	firstEntry, ok, err := dmlWriter.spoolEntries.GetWithContext(readCtx)
	require.NoError(t, err)
	require.True(t, ok)
	// Send the second event only after the first entry has been emitted. This
	// keeps this test focused on quota callback behavior instead of batching.
	encodedCh <- &polymorphicRedoEvent{
		commitTs:    2,
		data:        secondData,
		postEnqueue: func() { secondEnqueued.Add(1) },
	}
	secondEntry, ok, err := dmlWriter.spoolEntries.GetWithContext(readCtx)
	require.NoError(t, err)
	require.True(t, ok)

	require.True(t, firstEntry.entry.IsSpilled())
	require.True(t, secondEntry.entry.IsSpilled())
	require.False(t, firstEntry.flushImmediately)
	require.False(t, secondEntry.flushImmediately)
	require.Equal(t, int64(1), firstEnqueued.Load())
	require.Equal(t, int64(0), secondEnqueued.Load())

	reader, err := spoolBuffer.NewMessageReader(firstEntry.entry)
	require.NoError(t, err)
	_, encodedData, _, ok, err := reader.Next()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, firstData, encodedData)

	spoolBuffer.Release(firstEntry.entry)
	require.Equal(t, int64(0), secondEnqueued.Load())
	spoolBuffer.Release(secondEntry.entry)
	require.Equal(t, int64(1), secondEnqueued.Load())

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestDMLWriterBatchesSpoolEntriesAndReleasesAfterAllFlushes(t *testing.T) {
	changefeedID := common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName)
	spoolBuffer, err := spool.New(
		changefeedID,
		spool.WithRootDir(t.TempDir()),
		spool.WithDiskQuotaBytes(1024*1024),
		spool.WithSegmentBytes(1024*1024),
		spool.WithMemoryRatio(0.2),
	)
	require.NoError(t, err)
	defer spoolBuffer.Close()

	encodedCh := make(chan *polymorphicRedoEvent, 4)
	spoolEntries := chann.NewUnlimitedChannelDefault[*redoSpoolEntry]()
	dmlWriter := &dmlWriter{
		encodeWorkers: &encodingWorkerGroup{outputCh: encodedCh},
		spool:         spoolBuffer,
		spoolEntries:  spoolEntries,
	}

	var enqueued atomic.Int64
	var flushed atomic.Int64
	for i := 1; i <= 3; i++ {
		encodedCh <- &polymorphicRedoEvent{
			commitTs:    uint64(i),
			data:        []byte(strings.Repeat(string(rune('a'+i-1)), 100*1024)),
			postEnqueue: func() { enqueued.Add(1) },
			postFlush:   func() { flushed.Add(1) },
		}
	}

	// A marker encountered while draining the batch must follow its rows
	// through the spool without being serialized as an empty row.
	barrier := make(chan error, 1)
	encodedCh <- &polymorphicRedoEvent{flushBarrier: barrier}

	writeCtx, cancelWrite := context.WithCancel(context.Background())
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- dmlWriter.writeEncodedEventsToSpool(writeCtx)
	}()

	readCtx, cancelRead := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRead()
	spooled, ok, err := spoolEntries.GetWithContext(readCtx)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, spooled.entry.IsSpilled())
	require.Equal(t, int64(3), enqueued.Load())
	marker, ok, err := spoolEntries.GetWithContext(readCtx)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, barrier, marker.flushBarrier)

	cancelWrite()
	require.ErrorIs(t, <-writeDone, context.Canceled)

	fileWorkerInput := make(chan *polymorphicRedoEvent, 3)
	dmlWriter.fileWorkers = &fileWorkerGroup{inputCh: fileWorkerInput}
	spoolEntries.Push(spooled)
	consumeCtx, cancelConsume := context.WithCancel(context.Background())
	consumeDone := make(chan error, 1)
	go func() {
		consumeDone <- dmlWriter.readEncodedEventsFromSpool(consumeCtx)
	}()

	events := make([]*polymorphicRedoEvent, 0, 3)
	for range 3 {
		select {
		case event := <-fileWorkerInput:
			events = append(events, event)
		case <-readCtx.Done():
			require.FailNow(t, "timed out waiting for decoded redo event")
		}
	}
	for i, event := range events {
		require.Equal(t, uint64(i+1), event.commitTs)
		require.False(t, event.flushImmediately)
	}

	events[0].PostFlush()
	events[1].PostFlush()
	require.Equal(t, int64(2), flushed.Load())
	require.True(t, spooled.entry.IsSpilled())
	events[2].PostFlush()
	require.Equal(t, int64(3), flushed.Load())
	require.False(t, spooled.entry.IsSpilled())

	cancelConsume()
	require.ErrorIs(t, <-consumeDone, context.Canceled)
}

func TestDMLWriterFlushesBeforeWaitingForDiskQuota(t *testing.T) {
	changefeedID := common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName)
	spoolBuffer, err := spool.New(
		changefeedID,
		spool.WithRootDir(t.TempDir()),
		spool.WithDiskQuotaBytes(1000),
		spool.WithSegmentBytes(1<<20),
		spool.WithMemoryRatio(0.01),
	)
	require.NoError(t, err)
	defer spoolBuffer.Close()

	encodedCh := make(chan *polymorphicRedoEvent, 1)
	spoolEntries := chann.NewUnlimitedChannelDefault[*redoSpoolEntry]()
	dmlWriter := &dmlWriter{
		encodeWorkers: &encodingWorkerGroup{outputCh: encodedCh},
		spool:         spoolBuffer,
		spoolEntries:  spoolEntries,
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- dmlWriter.writeEncodedEventsToSpool(ctx)
	}()

	readCtx, readCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer readCancel()
	encodedCh <- &polymorphicRedoEvent{commitTs: 1, data: []byte(strings.Repeat("a", 700))}
	firstEntry, ok, err := spoolEntries.GetWithContext(readCtx)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, firstEntry.entry)

	encodedCh <- &polymorphicRedoEvent{commitTs: 2, data: []byte(strings.Repeat("b", 700))}
	barrier, ok, err := spoolEntries.GetWithContext(readCtx)
	require.NoError(t, err)
	require.True(t, ok)
	require.Nil(t, barrier.entry)
	require.NotNil(t, barrier.flushBarrier)

	// A real file worker releases the first entry's quota before acknowledging
	// the ordered barrier.
	spoolBuffer.Release(firstEntry.entry)
	barrier.flushBarrier <- nil
	secondEntry, ok, err := spoolEntries.GetWithContext(readCtx)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, secondEntry.entry)
	spoolBuffer.Release(secondEntry.entry)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestDMLWriterMarksOversizedEncodedBytesForImmediateFlush(t *testing.T) {
	changefeedID := common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName)
	spoolBuffer, err := spool.New(
		changefeedID,
		spool.WithRootDir(t.TempDir()),
		spool.WithDiskQuotaBytes(100),
	)
	require.NoError(t, err)
	defer spoolBuffer.Close()

	encodedCh := make(chan *polymorphicRedoEvent, 1)
	dmlWriter := &dmlWriter{
		encodeWorkers: &encodingWorkerGroup{outputCh: encodedCh},
		spool:         spoolBuffer,
		spoolEntries:  chann.NewUnlimitedChannelDefault[*redoSpoolEntry](),
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- dmlWriter.writeEncodedEventsToSpool(ctx)
	}()

	encodedCh <- &polymorphicRedoEvent{
		commitTs: 1,
		data:     []byte(strings.Repeat("a", 200)),
	}
	readCtx, readCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer readCancel()
	entry, ok, err := dmlWriter.spoolEntries.GetWithContext(readCtx)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, entry.entry.InMemory())
	require.True(t, entry.flushImmediately)
	spoolBuffer.Release(entry.entry)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}
