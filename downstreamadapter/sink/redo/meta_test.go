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
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/redo"
	misc "github.com/pingcap/ticdc/pkg/redo/common"
	"github.com/pingcap/ticdc/pkg/redo/testutil"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/ticdc/pkg/uuid"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/tidb/pkg/objstore/mockobjstore"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/mock/gomock"
	"golang.org/x/sync/errgroup"
)

func TestInitAndWriteMeta(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	captureID := "test-capture"
	nConfig := config.GetGlobalServerConfig().Clone()
	config.StoreGlobalServerConfig(nConfig)
	changefeedID := common.NewChangeFeedIDWithName("test-changefeed", common.DefaultKeyspaceName)

	extStorage, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)

	// write some meta and log files
	metas := []misc.LogMeta{
		misc.NewMeta(1, 2),
		misc.NewMeta(8, 9),
		misc.NewMeta(9, 11),
	}

	var toRemoveFiles []string
	for _, meta := range metas {
		data, err := meta.MarshalMsg(nil)
		require.NoError(t, err)
		metaName := getMetafileName(captureID, changefeedID, uuid.NewGenerator())
		err = extStorage.WriteFile(ctx, metaName, data)
		require.NoError(t, err)
		toRemoveFiles = append(toRemoveFiles, metaName)
	}

	var notRemoveFiles []string
	require.NoError(t, err)
	for i := 0; i < 10; i++ {
		fileName := fmt.Sprintf(redo.RedoLogFileFormatV1, captureID, changefeedID.Name(),
			redo.RedoRowLogFileType, 100+i, uuid.NewGenerator().NewString(), redo.LogEXT)
		err = extStorage.WriteFile(ctx, fileName, []byte{})
		require.NoError(t, err)
		notRemoveFiles = append(notRemoveFiles, fileName)
	}

	startTs := uint64(10)
	cfg := testutil.NewConsistentConfig(uri.String())
	m := NewRedoMeta(changefeedID, startTs, cfg)
	require.NoError(t, m.PreStart(ctx))

	var eg errgroup.Group
	eg.Go(func() error {
		return m.Run(ctx)
	})

	require.Eventually(t, func() bool {
		return startTs == m.metaCheckpointTs.getFlushed()
	}, time.Second, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		return uint64(11) == m.metaResolvedTs.getFlushed()
	}, time.Second, 50*time.Millisecond)

	for _, fileName := range toRemoveFiles {
		ret, err := extStorage.FileExists(ctx, fileName)
		require.NoError(t, err)
		require.False(t, ret, "file %s should be removed", fileName)
	}
	for _, fileName := range notRemoveFiles {
		ret, err := extStorage.FileExists(ctx, fileName)
		require.NoError(t, err)
		require.True(t, ret, "file %s should not be removed", fileName)
	}

	testWriteMeta(ctx, t, m)

	cancel()
	require.ErrorIs(t, eg.Wait(), context.Canceled)
}

func TestRedoMetaSharedStorage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		keyspace string
		previous bool
		recreate bool
		expected misc.LogMeta
	}{
		{"new", common.DefaultKeyspaceName, false, false, misc.NewMeta(10, 10)},
		{"restart", "tenant_a", true, false, misc.NewMeta(12, 15)},
		{"recreate", common.DefaultKeyspaceName, true, true, misc.NewMeta(10, 10)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			storage, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
			require.NoError(t, err)
			defer storage.Close()

			id := common.NewChangeFeedIDWithName("cf-a", tc.keyspace)
			foreign := misc.NewMeta(100, 200)
			data, err := foreign.MarshalMsg(nil)
			require.NoError(t, err)
			otherFiles := map[string][]byte{
				"cap1_" + tc.keyspace + "_cf-b_meta_uuid.meta":             data,
				"cdc_0:8300_other_" + tc.keyspace + "_cf-a_meta_uuid.meta": data,
				"cap2_" + tc.keyspace + "_cf-a_meta_.meta":                 []byte("invalid"),
			}
			for path, content := range otherFiles {
				require.NoError(t, storage.WriteFile(ctx, path, content))
			}

			own := getMetafileName("cdc_0:8300", id, uuid.NewGenerator())
			if tc.previous {
				previous := misc.NewMeta(12, 15)
				data, err := previous.MarshalMsg(nil)
				require.NoError(t, err)
				require.NoError(t, storage.WriteFile(ctx, own, data))
			}
			if tc.recreate {
				require.NoError(t, storage.WriteFile(ctx, getDeletedChangefeedMarker(id), []byte("D")))
			}

			m := NewRedoMeta(id, 10, testutil.NewConsistentConfig(uri.String()))
			m.captureID = "[::1]:8300"
			defer m.CleanupMetrics()
			require.NoError(t, m.PreStart(ctx))
			defer m.closeExtStorage()
			require.Equal(t, tc.expected, m.GetFlushedMeta())
			exists, err := storage.FileExists(ctx, own)
			require.NoError(t, err)
			require.False(t, exists)

			require.NoError(t, m.Cleanup(ctx))
			exists, err = storage.FileExists(ctx, m.preMetaFile)
			require.NoError(t, err)
			require.False(t, exists)
			for path, content := range otherFiles {
				got, err := storage.ReadFile(ctx, path)
				require.NoError(t, err, path)
				require.Equal(t, content, got, path)
			}
		})
	}
}

func TestRedoMetaPreservesForeignLogs(t *testing.T) {
	ctx := t.Context()
	storage, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)
	defer storage.Close()

	// B is paused with no deletion marker. Its keyspace contains A's full identity.
	idA := common.NewChangeFeedIDWithName("a", "tenant")
	idB := common.NewChangeFeedIDWithName("b", "tenant_a")
	meta := misc.NewMeta(100, 200)
	data, err := meta.MarshalMsg(nil)
	require.NoError(t, err)
	filesB := map[string][]byte{getMetafileName("cdc:8300", idB, uuid.NewGenerator()): data}
	for _, fileType := range []string{redo.RedoRowLogFileType, redo.RedoDDLLogFileType} {
		path := fmt.Sprintf(redo.RedoLogFileFormatV2, "cdc:8300", idB.Keyspace(), idB.Name(),
			fileType, 150, uuid.NewGenerator().NewString(), redo.LogEXT)
		filesB[path] = []byte(fileType)
	}
	for path, content := range filesB {
		require.NoError(t, storage.WriteFile(ctx, path, content))
	}
	checkFilesB := func() {
		t.Helper()
		for path, content := range filesB {
			got, err := storage.ReadFile(ctx, path)
			require.NoError(t, err, path)
			require.Equal(t, content, got, path)
		}
	}

	cfg := testutil.NewConsistentConfig(uri.String())
	a := NewRedoMeta(idA, 200, cfg)
	defer a.CleanupMetrics()
	a.captureID = "cdc:8300"
	require.NoError(t, a.PreStart(ctx))
	defer a.closeExtStorage()
	own := fmt.Sprintf(redo.RedoLogFileFormatV2, "cdc_0:8300", idA.Keyspace(), idA.Name(),
		redo.RedoRowLogFileType, 150, uuid.NewGenerator().NewString(), redo.LogEXT)
	require.NoError(t, storage.WriteFile(ctx, own, []byte("row")))
	require.NoError(t, a.Cleanup(ctx))
	exists, err := storage.FileExists(ctx, own)
	require.NoError(t, err)
	require.False(t, exists)
	checkFilesB()

	// A late upload from the old changefeed should be removed on recreation.
	require.NoError(t, storage.WriteFile(ctx, own, []byte("late row")))
	recreated := NewRedoMeta(idA, 210, cfg)
	recreated.captureID = "cdc:8300"
	require.NoError(t, recreated.PreStart(ctx))
	defer recreated.closeExtStorage()
	exists, err = storage.FileExists(ctx, own)
	require.NoError(t, err)
	require.False(t, exists)
	checkFilesB()
}

func TestRedoLogGCIsolation(t *testing.T) {
	tenant := &RedoMeta{changeFeedID: common.NewChangeFeedIDWithName("a", "tenant")}
	defaultKS := &RedoMeta{changeFeedID: common.NewChangeFeedIDWithName("a", common.DefaultKeyspaceName)}
	for _, fileType := range []string{redo.RedoRowLogFileType, redo.RedoDDLLogFileType} {
		v1 := fmt.Sprintf(redo.RedoLogFileFormatV1, "cdc_0:8300", "a", fileType, 150, "uuid", redo.LogEXT)
		v2 := fmt.Sprintf(redo.RedoLogFileFormatV2, "[::1]:8300", "tenant", "a", fileType, 150, "uuid", redo.LogEXT)
		foreign := fmt.Sprintf(redo.RedoLogFileFormatV2, "cdc:8300", "tenant_a", "b", fileType, 150, "uuid", redo.LogEXT)
		require.True(t, defaultKS.shouldRemoved(v1, 151))
		require.False(t, defaultKS.shouldRemoved(v2, 151))
		require.True(t, tenant.shouldRemoved(v2, 151))
		require.False(t, tenant.shouldRemoved(v2, 150))
		require.False(t, tenant.shouldRemoved(v2+redo.TmpEXT, 151))
		require.False(t, tenant.shouldRemoved(v2+redo.SortLogEXT, 151))
		require.False(t, tenant.shouldRemoved(v1, 151))
		require.False(t, tenant.shouldRemoved(foreign, 151))
	}
}

func TestRedoMetaPreservesForeignDeleteMarker(t *testing.T) {
	ctx := t.Context()
	storage, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)
	defer storage.Close()
	checkFile := func(path string, wantExists bool) {
		t.Helper()
		exists, err := storage.FileExists(ctx, path)
		require.NoError(t, err)
		require.Equal(t, wantExists, exists, path)
	}

	// A's keyspace and name also occur in B's marker "delete_tenant_a_b".
	idA := common.NewChangeFeedIDWithName("a", "tenant")
	idB := common.NewChangeFeedIDWithName("b", "tenant_a")
	markerA := getDeletedChangefeedMarker(idA)
	markerB := getDeletedChangefeedMarker(idB)
	metaB := getMetafileName("cdc:8300", idB, uuid.NewGenerator())

	// B's cleanup stopped after writing its marker but before removing its meta.
	stale := misc.NewMeta(100, 200)
	data, err := stale.MarshalMsg(nil)
	require.NoError(t, err)
	require.NoError(t, storage.WriteFile(ctx, metaB, data))
	require.NoError(t, storage.WriteFile(ctx, markerB, []byte("D")))

	// Both pre-start cleanup and explicit cleanup of A must leave B intact.
	require.NoError(t, storage.WriteFile(ctx, markerA, []byte("D")))
	cfg := testutil.NewConsistentConfig(uri.String())
	a := NewRedoMeta(idA, 10, cfg)
	defer a.CleanupMetrics()
	a.captureID = "cdc:8300"
	require.NoError(t, a.PreStart(ctx))
	defer a.closeExtStorage()
	checkFile(markerA, false)
	checkFile(markerB, true)
	require.NoError(t, a.Cleanup(ctx))
	checkFile(markerA, true)
	checkFile(markerB, true)
	checkFile(metaB, true)

	// Recreating B must consume only B's marker and discard its stale watermarks.
	b := NewRedoMeta(idB, 10, cfg)
	defer b.CleanupMetrics()
	require.NoError(t, b.PreStart(ctx))
	defer b.closeExtStorage()
	require.Equal(t, misc.NewMeta(10, 10), b.GetFlushedMeta())
	checkFile(markerA, true)
	checkFile(markerB, false)
	checkFile(metaB, false)
}

func TestRedoMetaFlushWaitsForWriteGate(t *testing.T) {
	ctx := t.Context()
	changefeedID := common.NewChangeFeedIDWithName(t.Name(), common.DefaultKeyspaceName)
	_, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)
	m := NewRedoMeta(changefeedID, 1, testutil.NewConsistentConfig(uri.String()))
	gate := writelease.NewGate()
	m.SetWriteGate(gate)
	require.True(t, gate.RenewEtcd(time.Now(), writelease.EtcdProofDuration))
	require.NoError(t, m.PreStart(ctx))
	t.Cleanup(func() {
		m.closeExtStorage()
		m.CleanupMetrics()
	})
	initialMetaFile := m.preMetaFile
	require.NotEmpty(t, initialMetaFile)
	gate.SetP2PRequired(true)

	done := make(chan error, 1)
	go func() {
		done <- m.flush(ctx, misc.NewMeta(2, 3))
	}()

	time.Sleep(100 * time.Millisecond)
	require.Equal(t, initialMetaFile, m.preMetaFile)

	require.True(t, gate.RenewP2P(time.Now(), writelease.P2PLeaseDuration))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("redo metadata flush did not resume after the capture write gate reopened")
	}
	require.NotEqual(t, initialMetaFile, m.preMetaFile)
	exists, err := m.extStorage.FileExists(ctx, initialMetaFile)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestPreCleanupAndWriteMeta(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	captureID := "test-capture"
	nConfig := config.GetGlobalServerConfig().Clone()
	config.StoreGlobalServerConfig(nConfig)
	changefeedID := common.NewChangeFeedIDWithName("test-changefeed", common.DefaultKeyspaceName)

	extStorage, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)

	// write some meta and log files
	metas := []misc.LogMeta{
		misc.NewMeta(1, 2),
		misc.NewMeta(8, 9),
		misc.NewMeta(9, 11),
		misc.NewMeta(11, 12),
	}
	var toRemoveFiles []string
	for _, meta := range metas {
		data, err := meta.MarshalMsg(nil)
		require.NoError(t, err)
		metaName := getMetafileName(captureID, changefeedID, uuid.NewGenerator())
		err = extStorage.WriteFile(ctx, metaName, data)
		require.NoError(t, err)
		toRemoveFiles = append(toRemoveFiles, metaName)
	}
	// write delete mark to simulate a deleted changefeed
	err = extStorage.WriteFile(ctx, getDeletedChangefeedMarker(changefeedID), []byte{})
	require.NoError(t, err)
	for _, suffix := range []string{"", redo.TmpEXT, redo.SortLogEXT} {
		fileName := fmt.Sprintf(redo.RedoLogFileFormatV1, captureID, changefeedID.Name(),
			redo.RedoRowLogFileType, 1, uuid.NewGenerator().NewString(), redo.LogEXT) + suffix
		err = extStorage.WriteFile(ctx, fileName, []byte{})
		require.NoError(t, err)
		toRemoveFiles = append(toRemoveFiles, fileName)
	}

	startTs := uint64(10)
	cfg := testutil.NewConsistentConfig(uri.String())
	m := NewRedoMeta(changefeedID, startTs, cfg)
	require.NoError(t, m.PreStart(ctx))

	var eg errgroup.Group
	eg.Go(func() error {
		return m.Run(ctx)
	})

	require.Eventually(t, func() bool {
		return startTs == m.metaCheckpointTs.getFlushed()
	}, time.Second, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		return startTs == m.metaResolvedTs.getFlushed()
	}, time.Second, 50*time.Millisecond)

	for _, fileName := range toRemoveFiles {
		ret, err := extStorage.FileExists(ctx, fileName)
		require.NoError(t, err)
		require.False(t, ret, "file %s should be removed", fileName)
	}
	testWriteMeta(ctx, t, m)

	cancel()
	require.ErrorIs(t, eg.Wait(), context.Canceled)
}

func testWriteMeta(ctx context.Context, t *testing.T, m *RedoMeta) {
	checkMeta := func(targetCheckpointTs, targetResolvedTs uint64) {
		var checkpointTs, resolvedTs uint64
		var metas []*misc.LogMeta
		cnt := 0
		m.extStorage.WalkDir(ctx, nil, func(path string, size int64) error {
			if !strings.HasSuffix(path, redo.MetaEXT) {
				return nil
			}
			cnt++
			data, err := m.extStorage.ReadFile(ctx, path)
			require.NoError(t, err)
			meta := &misc.LogMeta{}
			_, err = meta.UnmarshalMsg(data)
			require.NoError(t, err)
			metas = append(metas, meta)
			return nil
		})
		require.Equal(t, 1, cnt)
		misc.ParseMeta(metas, &checkpointTs, &resolvedTs)
		require.Equal(t, targetCheckpointTs, checkpointTs)
		require.Equal(t, targetResolvedTs, resolvedTs)
	}

	// test both regressed
	meta := m.GetFlushedMeta()
	m.UpdateMeta(1, 2)
	checkMeta(meta.CheckpointTs, meta.ResolvedTs)

	// test checkpoint regressed
	m.UpdateMeta(3, 20)
	require.Eventually(t, func() bool {
		return m.metaResolvedTs.getFlushed() == 20
	}, time.Second, 50*time.Millisecond)
	checkMeta(meta.CheckpointTs, 20)

	// test resolved regressed
	m.UpdateMeta(15, 18)
	require.Eventually(t, func() bool {
		return m.metaCheckpointTs.getFlushed() == 15
	}, time.Second, 50*time.Millisecond)
	checkMeta(15, 20)

	// test both advanced
	m.UpdateMeta(16, 21)
	require.Eventually(t, func() bool {
		return m.metaCheckpointTs.getFlushed() == 16
	}, time.Second, 50*time.Millisecond)
	checkMeta(16, 21)
}

func TestGCAndCleanup(t *testing.T) {
	t.Skip("the case can't pass, needs to be fixed")

	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	captureID := "test-capture"
	nConfig := config.GetGlobalServerConfig().Clone()
	config.StoreGlobalServerConfig(nConfig)
	changefeedID := common.NewChangeFeedIDWithName("test-changefeed", common.DefaultKeyspaceName)

	extStorage, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)

	checkGC := func(checkpointTs uint64) {
		time.Sleep(time.Duration(redo.DefaultGCIntervalInMs) * time.Millisecond * 20)
		checkEqual := false
		extStorage.WalkDir(ctx, nil, func(path string, size int64) error {
			if strings.HasSuffix(path, redo.MetaEXT) {
				return nil
			}
			commitTs, _, err := redo.ParseLogFileName(path)
			require.NoError(t, err)
			require.LessOrEqual(t, checkpointTs, commitTs)
			if checkpointTs == commitTs {
				checkEqual = true
			}
			return nil
		})
		require.True(t, checkEqual)
	}

	// write some log files
	maxCommitTs := 20
	for i := 1; i <= maxCommitTs; i++ {
		for _, logType := range []string{redo.RedoRowLogFileType, redo.RedoDDLLogFileType} {
			// fileName with different captureID and maxCommitTs
			curCaptureID := fmt.Sprintf("%s%d", captureID, i%10)
			maxCommitTs := i
			fileName := fmt.Sprintf(redo.RedoLogFileFormatV1, curCaptureID, changefeedID.Name(),
				logType, maxCommitTs, uuid.NewGenerator().NewString(), redo.LogEXT)
			err := extStorage.WriteFile(ctx, fileName, []byte{})
			require.NoError(t, err)
		}
	}

	startTs := uint64(3)
	cfg := testutil.NewConsistentConfig(uri.String())

	m := NewRedoMeta(changefeedID, startTs, cfg)

	var eg errgroup.Group
	eg.Go(func() error {
		return m.Run(ctx)
	})

	require.Eventually(t, func() bool {
		return startTs == m.metaCheckpointTs.getFlushed()
	}, time.Second, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		return startTs == m.metaResolvedTs.getFlushed()
	}, time.Second, 50*time.Millisecond)

	checkGC(startTs)

	for i := startTs; i <= uint64(maxCommitTs); i++ {
		m.UpdateMeta(i, 100)
		checkGC(i)
	}

	cancel()
	require.ErrorIs(t, eg.Wait(), context.Canceled)

	cleanupCtx, cleanupCancel := context.WithCancel(context.Background())
	defer cleanupCancel()
	m.Cleanup(cleanupCtx)
	ret, err := extStorage.FileExists(cleanupCtx, getDeletedChangefeedMarker(changefeedID))
	require.NoError(t, err)
	require.True(t, ret)
	cnt := 0
	extStorage.WalkDir(cleanupCtx, nil, func(path string, size int64) error {
		cnt++
		return nil
	})
	require.Equal(t, 1, cnt)
}

func TestRedoMetaMetrics(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nConfig := config.GetGlobalServerConfig().Clone()
	config.StoreGlobalServerConfig(nConfig)

	changefeedID := common.NewChangeFeedIDWithName("test-redo-meta-metrics", common.DefaultKeyspaceName)
	keyspace := changefeedID.Keyspace()
	changefeed := changefeedID.Name()
	defer redoCheckpointTsGauge.DeleteLabelValues(keyspace, changefeed)
	defer redoResolvedTsGauge.DeleteLabelValues(keyspace, changefeed)

	_, uri, err := util.GetTestExtStorage(ctx, t.TempDir())
	require.NoError(t, err)

	startTs := oracle.ComposeTS(10_000, 0)
	cfg := testutil.NewConsistentConfig(uri.String())

	m := NewRedoMeta(changefeedID, startTs, cfg)
	require.NoError(t, m.PreStart(ctx))

	var eg errgroup.Group
	eg.Go(func() error {
		return m.Run(ctx)
	})

	require.Eventually(t, func() bool {
		checkpointTs := promtestutil.ToFloat64(redoCheckpointTsGauge.WithLabelValues(keyspace, changefeed))
		resolvedTs := promtestutil.ToFloat64(redoResolvedTsGauge.WithLabelValues(keyspace, changefeed))
		return checkpointTs == float64(10_000) && resolvedTs == float64(10_000)
	}, time.Second, 50*time.Millisecond)

	m.UpdateMeta(oracle.ComposeTS(20_000, 0), oracle.ComposeTS(21_000, 0))
	require.Eventually(t, func() bool {
		checkpointTs := promtestutil.ToFloat64(redoCheckpointTsGauge.WithLabelValues(keyspace, changefeed))
		resolvedTs := promtestutil.ToFloat64(redoResolvedTsGauge.WithLabelValues(keyspace, changefeed))
		return checkpointTs == 20_000 && resolvedTs == 21_000
	}, time.Second, 50*time.Millisecond)

	cancel()
	require.ErrorIs(t, eg.Wait(), context.Canceled)
}

func TestPreStartClosesExternalStorageOnFailure(t *testing.T) {
	controller := gomock.NewController(t)
	mockStorage := mockobjstore.NewMockStorage(controller)
	mockStorage.EXPECT().FileExists(gomock.Any(), gomock.Any()).Return(false, context.DeadlineExceeded)
	mockStorage.EXPECT().Close().Times(1)

	oldInitExternalStorage := redo.InitExternalStorage
	defer func() {
		redo.InitExternalStorage = oldInitExternalStorage
	}()
	redo.InitExternalStorage = func(context.Context, url.URL) (storeapi.Storage, error) {
		return mockStorage, nil
	}

	storageURI, err := url.Parse("file:///tmp/redo-meta-test")
	require.NoError(t, err)

	cfg := &config.ConsistentConfig{
		Storage:               util.AddressOf(storageURI.String()),
		MetaFlushIntervalInMs: util.AddressOf(int64(redo.DefaultMetaFlushIntervalInMs)),
	}
	m := NewRedoMeta(common.NewChangeFeedIDWithName("test-changefeed", common.DefaultKeyspaceName), 1, cfg)
	err = m.PreStart(context.Background())
	require.Error(t, err)
	require.Nil(t, m.extStorage)
}
