// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/ticdc/downstreamadapter/sink"
	"github.com/pingcap/ticdc/pkg/cloudstorage"
	"github.com/pingcap/ticdc/pkg/common"
	appcontext "github.com/pingcap/ticdc/pkg/common/context"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/pdutil"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/snapshot/store"
	"github.com/pingcap/ticdc/pkg/util"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"golang.org/x/sync/errgroup"
)

func TestStorageSnapshotConcurrentRangesAndReplay(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	job := helper.DDL2Job("create table test.snapshot_storage (id int primary key, v varchar(50))")
	table := helper.GetTableInfo(job)
	appcontext.SetService(appcontext.DefaultPDClock, pdutil.NewClock4Test())

	objects := store.Local{Root: t.TempDir()}
	schema, err := table.Marshal()
	require.NoError(t, err)
	ver, err := helper.Storage().CurrentVersion(oracle.GlobalTxnScope)
	require.NoError(t, err)
	spec := protocol.Spec{JobID: "storage", SnapshotID: "storage", SnapshotTS: ver.Ver}
	spec.SchemaRef, err = objects.Put("schema.json", bootstrap.SchemaBundle{
		SnapshotTS: spec.SnapshotTS, Tables: []bootstrap.Schema{{TableID: table.TableName.TableID, Data: schema}},
	})
	require.NoError(t, err)
	plan := protocol.ObjectRef{Digest: "storage-plan"}
	const rangeCount, rowsPerRange = 8, 16
	exports := make([]protocol.Export, rangeCount)
	for i := range exports {
		values := make([]string, rowsPerRange)
		for j := range values {
			id := i*rowsPerRange + j + 1
			values[j] = fmt.Sprintf("insert into test.snapshot_storage values(%d,'value-%d')", id, id)
		}
		raw := helper.DML2RawKv(table.TableName.TableID, spec.SnapshotTS,
			values...)
		require.Len(t, raw, rowsPerRange)
		exports[i] = storageTestExport(t, objects.Root, spec, plan, table.TableName.TableID, i, raw)
	}

	dir := t.TempDir()
	// LocalStorage's lazy parent creation can race between concurrent writes.
	// Prepare the fixture prefixes while leaving all sink writes concurrent.
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "test", "snapshot_storage", "meta"), 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "test", "snapshot_storage", fmt.Sprint(spec.SnapshotTS), "meta"), 0o700))
	sinkConfig := config.GetDefaultReplicaConfig().Sink
	sinkConfig.Protocol = util.AddressOf("canal-json")
	sinkConfig.DateSeparator = util.AddressOf(config.DateSeparatorNone)
	sinkConfig.CloudStorageConfig = &config.CloudStorageConfig{SpoolBaseDir: util.AddressOf(t.TempDir())}
	cfg := &config.ChangefeedConfig{
		ChangefeedID: common.NewChangeFeedIDWithName("snapshot-storage", common.DefaultKeyspaceName),
		SinkURI:      "file://" + filepath.ToSlash(dir) + "?flush-interval=100ms&worker-count=4",
		SinkConfig:   sinkConfig, CaseSensitive: true, Epoch: 7,
		Snapshot: &protocol.Config{ApplyWorkers: 4},
		// The caller's incremental scheduler stays in single-dispatcher mode.
		EnableTableAcrossNodes: false,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	w, err := newStorageWriter(ctx, cfg, 0, nil, nil)
	require.NoError(t, err)
	defer w.Close()
	require.False(t, cfg.EnableTableAcrossNodes)
	cfg.Filter = &config.FilterConfig{Rules: []string{"test.snapshot_storage"}}
	bundle, _, err := FreezeSchema(ctx, helper.Storage(), spec.SnapshotTS, cfg)
	require.NoError(t, err)
	require.NoError(t, w.publishSchema(ctx, bundle.InitialDDL))
	initial := readInitialSchema(t, dir, "test/snapshot_storage")
	require.Contains(t, initial.Query, "CREATE TABLE")
	group, runCtx := errgroup.WithContext(ctx)
	for _, ex := range exports {
		group.Go(func() error {
			n, err := w.ApplySnapshot(runCtx, cfg.ChangefeedID, cfg.Epoch, spec, plan, ex)
			if err == nil && n != rowsPerRange {
				return fmt.Errorf("unexpected range row count %d", n)
			}
			return err
		})
	}
	require.NoError(t, group.Wait())
	// A replay gets a fresh dispatcher namespace, retaining both copies.
	n, err := w.ApplySnapshot(ctx, cfg.ChangefeedID, cfg.Epoch, spec, plan, exports[0])
	require.NoError(t, err)
	require.EqualValues(t, rowsPerRange, n)
	require.NoError(t, w.DrainSnapshot(ctx, cfg.ChangefeedID, cfg.Epoch))

	counts, files := readStorageTestRows(t, dir)
	for id := 1; id <= rangeCount*rowsPerRange; id++ {
		want := 1
		if id <= rowsPerRange {
			want = 2
		}
		require.Equal(t, want, counts[id], "row %d must survive concurrent ranges and replay", id)
	}
	require.NotEmpty(t, files)
	for _, name := range files {
		require.True(t, strings.HasPrefix(name, "CDC_"), "snapshot file must have a dispatcher namespace: %s", name)
	}

	// Reuse the unmodified configuration for ordinary incremental output.
	sk, err := sink.New(ctx, cfg, cfg.ChangefeedID, 0)
	require.NoError(t, err)
	defer sk.Close()
	sinkCtx, stopSink := context.WithCancel(ctx)
	defer stopSink()
	done := make(chan error, 1)
	go func() { done <- sk.Run(sinkCtx) }()
	event := helper.DML2Event("test", "snapshot_storage",
		fmt.Sprintf("insert into test.snapshot_storage values(%d,'value-%d')", rangeCount*rowsPerRange+1, rangeCount*rowsPerRange+1))
	event.TableInfoVersion = spec.SnapshotTS
	acked := make(chan struct{}, 1)
	event.AddPostFlushFunc(func() { acked <- struct{}{} })
	sk.AddDMLEvent(event)
	select {
	case <-acked:
	case <-ctx.Done():
		t.Fatal("incremental row was not acknowledged")
	}
	stopSink()
	<-done
	counts, files = readStorageTestRows(t, dir)
	require.Len(t, counts, rangeCount*rowsPerRange+1)
	require.Equal(t, 1, counts[rangeCount*rowsPerRange+1])
	legacyFile := false
	for _, name := range files {
		legacyFile = legacyFile || !strings.HasPrefix(name, "CDC_")
	}
	require.Equal(t, initial, readInitialSchema(t, dir, "test/snapshot_storage"))
	require.True(t, legacyFile, "incremental sink must keep its original filename mode")
	require.False(t, cfg.EnableTableAcrossNodes)
}

func storageTestExport(
	t *testing.T, dir string, spec protocol.Spec, plan protocol.ObjectRef, tableID int64, index int, raw []*common.RawKVEntry,
) protocol.Export {
	t.Helper()
	span := protocol.Span{
		RangeID: fmt.Sprintf("range-%d", index), TableID: tableID,
		Start: raw[0].Key, End: append(bytes.Clone(raw[len(raw)-1].Key), 0),
	}
	header := protocol.Header{
		Version: 1, Compression: "none", JobID: spec.JobID, SnapshotID: spec.SnapshotID,
		SnapshotTS: spec.SnapshotTS, PlanDigest: plan.Digest, RangeID: span.RangeID, AttemptID: "first", TableID: tableID,
	}
	var file, block bytes.Buffer
	u32 := func(b *bytes.Buffer, n int) { require.NoError(t, binary.Write(b, binary.LittleEndian, uint32(n))) }
	metadata := func(v any) []byte { b, err := json.Marshal(v); require.NoError(t, err); return b }
	file.WriteString("SNAPKV01")
	h := metadata(header)
	u32(&file, len(h))
	file.Write(h)
	var size uint64
	for _, kv := range raw {
		u32(&block, len(kv.Key))
		u32(&block, len(kv.Value))
		block.Write(kv.Key)
		block.Write(kv.Value)
		size += uint64(len(kv.Key) + len(kv.Value))
	}
	u32(&file, block.Len())
	u32(&file, len(raw))
	file.Write(block.Bytes())
	footer := metadata(protocol.Footer{Blocks: 1, KVCount: uint64(len(raw)), LogicalBytes: size, First: raw[0].Key, Last: raw[len(raw)-1].Key})
	u32(&file, 0)
	u32(&file, len(footer))
	file.Write(footer)
	file.WriteString("SNAPEND1")
	path := filepath.Join(dir, span.RangeID+".skv")
	require.NoError(t, os.WriteFile(path, file.Bytes(), 0o600))
	ref, err := protocol.Ref(path)
	require.NoError(t, err)
	return protocol.Export{Range: span, AttemptID: header.AttemptID, KVCount: uint64(len(raw)), Chunks: []protocol.Chunk{{
		ObjectRef: ref, KVCount: uint64(len(raw)), LogicalBytes: size, First: raw[0].Key, Last: raw[len(raw)-1].Key,
	}}}
}

func readStorageTestRows(t *testing.T, dir string) (map[int]int, []string) {
	t.Helper()
	counts := make(map[int]int)
	var files []string
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		require.NoError(t, err)
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "CDC") || !strings.HasSuffix(entry.Name(), ".json") {
			return nil
		}
		files = append(files, entry.Name())
		f, err := os.Open(path)
		require.NoError(t, err)
		defer f.Close()
		decoder := json.NewDecoder(f)
		for {
			var event struct {
				Type string              `json:"type"`
				Data []map[string]string `json:"data"`
			}
			err := decoder.Decode(&event)
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			require.Equal(t, "INSERT", event.Type)
			for _, row := range event.Data {
				id, err := strconv.Atoi(row["id"])
				require.NoError(t, err)
				require.Equal(t, fmt.Sprintf("value-%d", id), row["v"])
				counts[id]++
			}
		}
		return nil
	})
	require.NoError(t, err)
	return counts, files
}

func TestStorageSnapshotInitialDDL(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	appcontext.SetService(appcontext.DefaultPDClock, pdutil.NewClock4Test())
	h.Tk().MustExec("create database snapshot_empty")
	h.Tk().MustExec("create table test.snap_part(id int primary key) partition by hash(id) partitions 2")
	ver, err := h.Storage().CurrentVersion(oracle.GlobalTxnScope)
	require.NoError(t, err)
	cfg := &config.ChangefeedConfig{
		ChangefeedID: common.NewChangeFeedIDWithName("storage-ddl", common.DefaultKeyspaceName),
		SinkConfig:   config.GetDefaultReplicaConfig().Sink,
		Snapshot:     &protocol.Config{ApplyWorkers: 1, BackupURI: "file:///backup"},
		Filter:       &config.FilterConfig{Rules: []string{"test.snap_*", "snapshot_empty.*"}},
	}
	cfg.SinkConfig.Protocol = util.AddressOf("csv")
	for _, scheme := range []string{"s3", "gcs", "gs", "azblob", "azure", "file", "noop"} {
		cfg.SinkURI = scheme + "://bucket/path"
		require.NoError(t, Validate(cfg))
		bundle, _, err := FreezeSchema(t.Context(), h.Storage(), ver.Ver, cfg)
		require.NoError(t, err)
		require.Len(t, bundle.InitialDDL, 3)
		require.Equal(t, "snapshot_empty", bundle.InitialDDL[0].Event.SchemaName)
		require.Equal(t, model.ActionCreateSchema, bundle.InitialDDL[1].Event.GetDDLType())
		require.Len(t, bundle.InitialDDL[2].PhysicalIDs, 2)
	}
	for _, byID := range []bool{false, true} {
		t.Run(fmt.Sprint(byID), func(t *testing.T) {
			dir := t.TempDir()
			cfg.SinkURI = "file://" + filepath.ToSlash(dir)
			cfg.SinkConfig.CloudStorageConfig = &config.CloudStorageConfig{
				SpoolBaseDir: util.AddressOf(t.TempDir()), UseTableIDAsPath: &byID,
			}
			bundle, _, err := FreezeSchema(t.Context(), h.Storage(), ver.Ver, cfg)
			require.NoError(t, err)
			w, err := newStorageWriter(t.Context(), cfg, 0, nil, nil)
			require.NoError(t, err)
			defer w.Close()
			for range 2 {
				require.NoError(t, w.publishSchema(t.Context(), bundle.InitialDDL))
			}
			for _, db := range []string{"snapshot_empty", "test"} {
				file := readInitialSchema(t, dir, db)
				require.Equal(t, byte(model.ActionCreateSchema), file.Type)
				require.Contains(t, file.Query, "CREATE DATABASE")
				require.Equal(t, db, file.Schema)
				require.Equal(t, ver.Ver-2, file.TableVersion)
			}
			paths := []string{"test/snap_part"}
			if byID {
				paths = nil
				for _, id := range bundle.InitialDDL[2].PhysicalIDs {
					paths = append(paths, fmt.Sprint(id))
				}
			}
			for i, path := range paths {
				file := readInitialSchema(t, dir, path)
				require.Equal(t, byte(model.ActionCreateTable), file.Type)
				require.Equal(t, ver.Ver-1, file.TableVersion)
				require.Len(t, file.Columns, 1)
				if i == 0 {
					require.Contains(t, file.Query, "CREATE TABLE")
					require.Contains(t, file.Query, "PARTITION BY")
				} else {
					require.Empty(t, file.Query)
				}
			}
		})
	}
}

func readInitialSchema(t *testing.T, dir, path string) cloudstorage.SchemaFile {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, path, "meta", "schema_*.json"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	data, err := os.ReadFile(files[0])
	require.NoError(t, err)
	var file cloudstorage.SchemaFile
	require.NoError(t, json.Unmarshal(data, &file))
	return file
}
