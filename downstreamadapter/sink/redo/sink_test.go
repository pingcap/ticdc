// Copyright 2023 PingCAP, Inc.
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
	"fmt"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/redo"
	"github.com/pingcap/ticdc/pkg/redo/testutil"
	"github.com/pingcap/ticdc/pkg/redo/writer"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/utils/chann"
	"github.com/pingcap/tidb/pkg/objstore/mockobjstore"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/stretchr/testify/require"
	ubergomock "go.uber.org/mock/gomock"
	"golang.org/x/sync/errgroup"
)

// Use a smaller worker number for test to speed up the test.
var workerNumberForTest = 2

func newTestConsistentConfig(storage string) *config.ConsistentConfig {
	cfg := testutil.NewConsistentConfig(storage)
	cfg.FlushIntervalInMs = util.AddressOf(int64(redo.MinFlushIntervalInMs))
	cfg.MetaFlushIntervalInMs = util.AddressOf(int64(redo.MinFlushIntervalInMs))
	cfg.EncodingWorkerNum = util.AddressOf(workerNumberForTest)
	cfg.FlushWorkerNum = util.AddressOf(workerNumberForTest)
	return cfg
}

func TestNewClosesWritersWhenDMLConstructionFails(t *testing.T) {
	ctrl := ubergomock.NewController(t)
	ddlStorage := mockobjstore.NewMockStorage(ctrl)
	dmlStorage := mockobjstore.NewMockStorage(ctrl)
	ddlStorage.EXPECT().Close().Times(1)
	dmlStorage.EXPECT().Close().Times(1)

	oldInitExternalStorage := redo.InitExternalStorage
	t.Cleanup(func() {
		redo.InitExternalStorage = oldInitExternalStorage
	})
	initCalls := 0
	redo.InitExternalStorage = func(context.Context, url.URL) (storeapi.Storage, error) {
		initCalls++
		if initCalls == 1 {
			return ddlStorage, nil
		}
		return dmlStorage, nil
	}

	spoolBaseDir := filepath.Join(t.TempDir(), "not-a-directory")
	require.NoError(t, os.WriteFile(spoolBaseDir, []byte("file"), 0o600))
	originalServerConfig := config.GetGlobalServerConfig()
	testServerConfig := originalServerConfig.Clone()
	testServerConfig.DataDir = spoolBaseDir
	config.StoreGlobalServerConfig(testServerConfig)
	t.Cleanup(func() {
		config.StoreGlobalServerConfig(originalServerConfig)
	})
	cfg := newTestConsistentConfig("file:///tmp/redo")

	_, err := New(
		t.Context(),
		common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName),
		cfg,
	)
	require.Error(t, err)
	require.Equal(t, 2, initCalls)
}

func TestConsistentConfig(t *testing.T) {
	t.Parallel()
	levelCases := []struct {
		level string
		valid bool
	}{
		{"none", true},
		{"eventual", true},
		{"NONE", false},
		{"", false},
	}
	for _, lc := range levelCases {
		require.Equal(t, lc.valid, redo.IsValidConsistentLevel(lc.level))
	}

	levelEnableCases := []struct {
		level      string
		consistent bool
	}{
		{"invalid-level", false},
		{"none", false},
		{"eventual", true},
	}
	for _, lc := range levelEnableCases {
		require.Equal(t, lc.consistent, redo.IsConsistentEnabled(lc.level))
	}

	storageCases := []struct {
		storage string
		valid   bool
	}{
		{"local", true},
		{"nfs", true},
		{"s3", true},
		{"blackhole", true},
		{"Local", false},
		{"", false},
	}
	for _, sc := range storageCases {
		require.Equal(t, sc.valid, redo.IsValidConsistentStorage(sc.storage))
	}

	s3StorageCases := []struct {
		storage   string
		s3Enabled bool
	}{
		{"local", false},
		{"nfs", false},
		{"s3", true},
		{"blackhole", false},
	}
	for _, sc := range s3StorageCases {
		require.Equal(t, sc.s3Enabled, redo.IsExternalStorage(sc.storage))
	}
}

func TestRedoSinkBatchConfig(t *testing.T) {
	cfg := newTestConsistentConfig("blackhole://")
	cfg.MaxLogSize = util.AddressOf(int64(32))

	sink, err := New(
		context.Background(),
		common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName),
		cfg,
	)
	require.NoError(t, err)
	defer sink.Close()

	require.Equal(t, 4096, sink.BatchCount())
	require.Equal(t, int(32*redo.Megabyte), sink.BatchBytes())
}

func TestRedoSinkTwoStageAck(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	job := helper.DDL2Job("create table t (id int primary key)")
	require.NotNil(t, job)
	event := helper.DML2Event("test", "t", "insert into t values (1), (2), (3)")

	callbacks := make([]string, 0, 2)
	event.AddPostEnqueueFunc(func() {
		callbacks = append(callbacks, "enqueue")
	})
	event.AddPostFlushFunc(func() {
		callbacks = append(callbacks, "flush")
	})

	sink := &Sink{
		ctx:       context.Background(),
		logBuffer: chann.NewUnlimitedChannelDefault[logMessage](),
	}
	sink.AddDMLEvent(event)
	require.Empty(t, callbacks)

	sink.logBuffer.Close()
	rowEvents, ok := sink.logBuffer.GetMultipleNoGroup(
		make([]logMessage, 0, event.Len()))
	require.True(t, ok)
	require.Len(t, rowEvents, int(event.Len()))

	for _, rowEvent := range rowEvents[:len(rowEvents)-1] {
		rowEvent.row.PostEnqueue()
	}
	require.Empty(t, callbacks)
	rowEvents[len(rowEvents)-1].row.PostEnqueue()
	require.Equal(t, []string{"enqueue"}, callbacks)

	for _, rowEvent := range rowEvents[:len(rowEvents)-1] {
		rowEvent.row.PostFlush()
	}
	require.Equal(t, []string{"enqueue"}, callbacks)

	rowEvents[len(rowEvents)-1].row.PostFlush()
	require.Equal(t, []string{"enqueue", "flush"}, callbacks)
}

func TestRedoSinkFlushDMLBeforeBlock(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	helper.DDL2Job("create table t (id int primary key)")
	event := helper.DML2Event("test", "t", "insert into t values (1), (2), (3)")
	var enqueued, flushed atomic.Bool
	event.AddPostEnqueueFunc(func() { enqueued.Store(true) })
	event.AddPostFlushFunc(func() { flushed.Store(true) })

	uploadStarted, releaseUpload := make(chan struct{}), make(chan struct{})
	storage := mockobjstore.NewMockStorage(ubergomock.NewController(t))
	storage.EXPECT().Close().Times(2)
	storage.EXPECT().WriteFile(ubergomock.Any(), ubergomock.Any(), ubergomock.Any()).
		DoAndReturn(func(ctx context.Context, _ string, _ []byte) error {
			close(uploadStarted)
			select {
			case <-releaseUpload:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	oldInit := redo.InitExternalStorage
	redo.InitExternalStorage = func(context.Context, url.URL) (storeapi.Storage, error) {
		return storage, nil
	}
	defer func() { redo.InitExternalStorage = oldInit }()

	// Only the block event can trigger a flush during this test.
	cfg := newTestConsistentConfig("file://" + t.TempDir())
	cfg.FlushIntervalInMs = util.AddressOf(time.Hour.Milliseconds())
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	s, err := New(ctx, common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName), cfg)
	require.NoError(t, err)
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(ctx) }()
	defer func() {
		cancel()
		<-runDone
		s.Close()
	}()

	s.AddDMLEvent(event)
	done := make(chan error, 1)
	go func() { done <- s.FlushDMLBeforeBlock(&commonEvent.DDLEvent{}) }()
	select {
	case err := <-done:
		t.Fatalf("flush returned before the row upload started: %v", err)
	case <-ctx.Done():
		t.Fatal("row upload did not start")
	case <-uploadStarted:
	}
	require.True(t, enqueued.Load())
	require.False(t, flushed.Load())
	select {
	case err := <-done:
		t.Fatalf("flush returned while the row upload was blocked: %v", err)
	default:
	}
	close(releaseUpload)
	require.NoError(t, <-done)
	require.True(t, flushed.Load())

	// A failed upload must stop the dispatcher before it reports WAITING.
	uploadErr := errors.ErrRedoFileOp.GenWithStackByArgs()
	storage.EXPECT().WriteFile(ubergomock.Any(), ubergomock.Any(), ubergomock.Any()).Return(uploadErr)
	event = helper.DML2Event("test", "t", "insert into t values (4)")
	flushed.Store(false)
	event.AddPostFlushFunc(func() { flushed.Store(true) })
	s.AddDMLEvent(event)
	require.ErrorIs(t, s.FlushDMLBeforeBlock(&commonEvent.DDLEvent{}), uploadErr)
	require.False(t, flushed.Load())
	require.False(t, s.IsNormal())
	require.ErrorIs(t, s.FlushDMLBeforeBlock(nil), errors.ErrRedoWriterStopped)
}

func TestRedoSinkCloseUnblocksFlush(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := New(ctx, common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName),
		newTestConsistentConfig("blackhole://"))
	require.NoError(t, err)
	defer s.Close()

	// Leave the barrier queued to exercise Close racing with a pending caller.
	done := make(chan error, 1)
	go func() { done <- s.FlushDMLBeforeBlock(nil) }()
	_, ok, err := s.logBuffer.GetWithContext(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	s.Close()
	require.ErrorIs(t, <-done, errors.ErrRedoWriterStopped)
	require.ErrorIs(t, s.FlushDMLBeforeBlock(nil), errors.ErrRedoWriterStopped)
}

// TestRedoSinkInProcessor tests how redo log manager is used in processor.
func TestRedoSinkInProcessor(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t1 (id int, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)
	createTableSQL = "create table t2 (id int, name varchar(32));"
	job = helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)
	createTableSQL = "create table t3 (id int, name varchar(32));"
	job = helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)
	createTableSQL = "create table t4 (id int, name varchar(32));"
	job = helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	testWriteDMLs := func(storage string, useFileBackend bool) {
		ctx, cancel := context.WithCancel(ctx)
		cfg := newTestConsistentConfig(storage)
		cfg.UseFileBackend = util.AddressOf(useFileBackend)
		dmlMgr, err := New(ctx, common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName), cfg)
		require.NoError(t, err)
		defer dmlMgr.Close()

		var eg errgroup.Group
		eg.Go(func() error {
			return dmlMgr.Run(ctx)
		})

		testCases := []struct {
			rows []*commonEvent.DMLEvent
		}{
			{
				rows: []*commonEvent.DMLEvent{
					helper.DML2Event("test", "t1",
						"insert into t1 values (1, 'test1')"),
					helper.DML2Event("test", "t1",
						"insert into t1 values (2, 'test2')"),
					helper.DML2Event("test", "t1",
						"insert into t1 values (3, 'test3')"),
					helper.DML2Event("test", "t1",
						"insert into t1 values (4, 'test4')"),
				},
			},
			{
				rows: []*commonEvent.DMLEvent{
					helper.DML2Event("test", "t2",
						"insert into t2 values (1, 'test1')"),
					helper.DML2Event("test", "t2",
						"insert into t2 values (2, 'test2')"),
				},
			},
			{
				rows: []*commonEvent.DMLEvent{
					helper.DML2Event("test", "t3",
						"insert into t3 values (1, 'test1')"),
				},
			},
			{
				rows: []*commonEvent.DMLEvent{
					helper.DML2Event("test", "t4",
						"insert into t4 values (1, 'test1')"),
					helper.DML2Event("test", "t4",
						"insert into t4 values (2, 'test1')"),
					helper.DML2Event("test", "t4",
						"insert into t4 values (3, 'test1')"),
				},
			},
		}
		for _, tc := range testCases {
			for _, row := range tc.rows {
				dmlMgr.AddDMLEvent(row)
			}
		}

		cancel()
		require.ErrorIs(t, eg.Wait(), context.Canceled)
	}

	testWriteDMLs("blackhole://", true)
	storages := []string{
		fmt.Sprintf("file://%s", t.TempDir()),
		fmt.Sprintf("nfs://%s", t.TempDir()),
	}
	for _, storage := range storages {
		testWriteDMLs(storage, true)
		testWriteDMLs(storage, false)
	}
}

// TestRedoSinkError tests whether internal error in bgUpdateLog could be managed correctly.
func TestRedoSinkError(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	createTableSQL := "create table t (id int primary key, name varchar(32));"
	job := helper.DDL2Job(createTableSQL)
	require.NotNil(t, job)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	cfg := newTestConsistentConfig("blackhole-invalid://")
	logMgr, err := New(ctx, common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName), cfg)
	require.NoError(t, err)
	defer logMgr.Close()

	var eg errgroup.Group
	eg.Go(func() error {
		return logMgr.Run(ctx)
	})

	testCases := []struct {
		rows []*commonEvent.DMLEvent
	}{
		{
			rows: []*commonEvent.DMLEvent{
				helper.DML2Event("test", "t",
					"insert into t values (1, 'test1')"),
				helper.DML2Event("test", "t",
					"insert into t values (2, 'test2')"),
				helper.DML2Event("test", "t",
					"insert into t values (3, 'test3')"),
			},
		},
	}
	for _, tc := range testCases {
		for _, row := range tc.rows {
			logMgr.AddDMLEvent(row)
		}
	}

	err = eg.Wait()
	require.Regexp(t, ".*invalid black hole writer.*", err)
	require.Regexp(t, ".*WriteLog.*", err)
}

func BenchmarkBlackhole(b *testing.B) {
	runBenchTest(b, "blackhole://", false)
}

func BenchmarkMemoryWriter(b *testing.B) {
	storage := fmt.Sprintf("file://%s", b.TempDir())
	runBenchTest(b, storage, false)
}

func BenchmarkFileWriter(b *testing.B) {
	storage := fmt.Sprintf("file://%s", b.TempDir())
	runBenchTest(b, storage, true)
}

func runBenchTest(b *testing.B, storage string, useFileBackend bool) {
	ctx, cancel := context.WithCancel(context.Background())
	cfg := newTestConsistentConfig(storage)
	cfg.EncodingWorkerNum = util.AddressOf(redo.DefaultEncodingWorkerNum)
	cfg.FlushWorkerNum = util.AddressOf(redo.DefaultFlushWorkerNum)
	cfg.UseFileBackend = util.AddressOf(useFileBackend)
	dmlMgr, err := New(ctx, common.NewChangeFeedIDWithName("test", common.DefaultKeyspaceName), cfg)
	require.NoError(b, err)
	defer dmlMgr.Close()

	var eg errgroup.Group
	eg.Go(func() error {
		return dmlMgr.Run(ctx)
	})

	// Init tables
	numOfTables := 200
	tables := make([]common.TableID, 0, numOfTables)
	maxTsMap := common.NewSpanHashMap[*common.Ts]()
	startTs := uint64(100)
	for i := range numOfTables {
		tableID := common.TableID(i)
		tables = append(tables, tableID)
		span := common.TableIDToComparableSpan(common.DefaultKeyspaceID, tableID)
		ts := startTs
		maxTsMap.ReplaceOrInsert(span, &ts)
	}

	// write rows
	maxRowCount := 100000
	wg := sync.WaitGroup{}
	b.ResetTimer()
	for _, tableID := range tables {
		wg.Add(1)
		tableInfo := &common.TableInfo{TableName: common.TableName{Schema: "test", Table: fmt.Sprintf("t_%d", tableID)}}
		go func(span heartbeatpb.TableSpan) {
			defer wg.Done()
			maxCommitTs := maxTsMap.GetV(span)
			var rows []*commonEvent.DMLEvent
			for i := range maxRowCount {
				if i%100 == 0 {
					// prepare new row change events
					b.StopTimer()
					*maxCommitTs += rand.Uint64() % 10
					rows = []*commonEvent.DMLEvent{
						{CommitTs: *maxCommitTs, PhysicalTableID: span.TableID, TableInfo: tableInfo},
						{CommitTs: *maxCommitTs, PhysicalTableID: span.TableID, TableInfo: tableInfo},
						{CommitTs: *maxCommitTs, PhysicalTableID: span.TableID, TableInfo: tableInfo},
					}

					b.StartTimer()
				}
				for _, row := range rows {
					dmlMgr.AddDMLEvent(row)
				}
			}
		}(common.TableIDToComparableSpan(common.DefaultKeyspaceID, tableID))
	}
	wg.Wait()

	cancel()

	require.ErrorIs(b, eg.Wait(), context.Canceled)
}

func TestRedoSinkSendMessages(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockWriter := writer.NewMockRedoDMLWriter(ctrl)
	mockWriter.EXPECT().
		AddDMLEvents(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, events ...*commonEvent.RedoRowEvent) error {
			require.Len(t, events, 1)
			return nil
		}).
		Times(3)

	s := &Sink{
		dmlWriter: mockWriter,
		logBuffer: chann.NewUnlimitedChannelDefault[logMessage](),
	}

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- s.sendMessages(ctx)
	}()

	events := make([]logMessage, 0, 3)
	for range 3 {
		events = append(events, logMessage{row: &commonEvent.RedoRowEvent{}})
	}
	s.logBuffer.Push(events...)
	s.logBuffer.Close()

	err := <-doneCh
	require.NoError(t, err)
}
