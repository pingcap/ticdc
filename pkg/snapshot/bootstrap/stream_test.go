// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package bootstrap

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
)

// TestStreamServer is executed as the snapshot child, with the same HTTP/2
// framing used by PackedReaderHttpServer. The first scan deliberately drops
// its trailer. Even a range with no rows needs a successful retry.
func TestStreamServer(t *testing.T) {
	if os.Getenv("CDC_TEST_STREAM_SERVER") != "1" {
		return
	}
	listener, err := net.Listen("unix", os.Args[len(os.Args)-1])
	require.NoError(t, err)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/shards" {
			_, _ = w.Write([]byte(`{"ranges":[{"start_key_hex":"61","end_key_hex":"7a"}]}`))
			return
		}
		if _, err := os.Stat(os.Getenv("CDC_TEST_RETRY")); err != nil {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Trailer", "X-Dumper-Scan-Status")
		w.WriteHeader(http.StatusOK)
		w.Header().Set("X-Dumper-Scan-Status", "complete")
	})
	server := &http.Server{Handler: handler, Protocols: new(http.Protocols), ReadHeaderTimeout: 5 * time.Second}
	server.Protocols.SetUnencryptedHTTP2(true)
	require.NoError(t, server.Serve(listener))
}

func TestStreamNoCommitBeforeSuccessfulRetry(t *testing.T) {
	root := t.TempDir()
	exe, err := os.Executable()
	require.NoError(t, err)
	binary := filepath.Join(root, "cse")
	manifest := []byte{0x10, 3, 0x18, 42}
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(manifest) }))
	defer store.Close()
	t.Setenv("DFS_S3_ENDPOINT", store.URL)
	t.Setenv("DFS_S3_KEY_ID", "test")
	t.Setenv("DFS_S3_SECRET_KEY", "test")
	t.Setenv("CDC_TEST_STREAM_SERVER", "1")
	t.Setenv("CDC_TEST_RETRY", filepath.Join(root, "retry"))
	require.NoError(t, os.WriteFile(binary, []byte("#!/bin/sh\nexec \""+exe+"\" -test.run=^TestStreamServer$ -- \"$5\"\n"), 0o700))
	ctrl := gomock.NewController(t)
	repo := NewMockRepository(ctrl)
	capture := NewMockCapture(ctrl)
	id := common.NewChangeFeedIDWithName("stream", "ks")
	var saved *protocol.State
	repo.EXPECT().LoadSnapshot(gomock.Any(), id, uint64(1)).DoAndReturn(func(context.Context, common.ChangeFeedID, uint64) (*protocol.State, error) {
		if saved == nil {
			return nil, nil
		}
		state := *saved
		return &state, nil
	}).AnyTimes()
	repo.EXPECT().SaveSnapshot(gomock.Any(), id, uint64(1), gomock.Any()).DoAndReturn(func(_ context.Context, _ common.ChangeFeedID, _ uint64, s *protocol.State) error {
		state := *s
		saved = &state
		return nil
	}).AnyTimes()
	capture.EXPECT().ApplySnapshot(gomock.Any(), id, uint64(1), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ common.ChangeFeedID, _ uint64, _ protocol.Spec, span protocol.Span, scan protocol.Scan) (uint64, error) {
		if scan == nil {
			return 0, protocol.Invalid("missing stream")
		}
		return 0, scan(ctx, span, func(k, v []byte) error { return protocol.Invalid("unexpected row") })
	}).Times(2)
	capture.EXPECT().AbortSnapshot(id).Times(4)
	capture.EXPECT().DrainSnapshot(gomock.Any(), id, uint64(1)).Return(protocol.Invalid("drain interrupted"))
	capture.EXPECT().DrainSnapshot(gomock.Any(), id, uint64(1)).Return(nil)
	c := Controller{ID: id, TS: 42, Epoch: 1, ArtifactDir: root, CSEBinary: binary, Repository: repo, Capture: capture, Config: &protocol.Config{BackupURI: "s3://bucket/a.packed.meta", BackupDigest: protocol.Digest(manifest)}, Freeze: func() (SchemaBundle, []protocol.Span, error) {
		return SchemaBundle{SnapshotTS: 42}, []protocol.Span{{TableID: 1, Start: []byte("a"), End: []byte("z")}}, nil
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c.MinFreeBytes = 1 << 62
	require.ErrorContains(t, c.Run(ctx), "minimum free space")
	require.Empty(t, saved.SpecRef.URI)
	c.MinFreeBytes = 0
	require.ErrorContains(t, c.Run(ctx), "without completion")
	require.Equal(t, "APPLYING", saved.Phase)
	require.Zero(t, saved.Applied)
	c.MinFreeBytes = 1 << 62
	require.ErrorContains(t, c.Run(ctx), "minimum free space")
	c.MinFreeBytes = 0
	// A lost page must be reconstructed from the accepted plan without
	// waiting for a second export notification.
	var spec protocol.Spec
	require.NoError(t, protocol.Read(saved.SpecRef, &spec))
	require.NoError(t, os.Remove(filepath.Join(root, "cdc", spec.JobID, "tasks", "000000.json")))
	require.NoError(t, os.WriteFile(filepath.Join(root, "retry"), nil, 0o600))
	require.ErrorContains(t, c.Run(ctx), "drain interrupted")
	require.Equal(t, "DRAINING", saved.Phase)
	require.NoError(t, os.Remove(binary))
	require.NoError(t, c.Run(ctx))
	require.Equal(t, "SNAPSHOT_COMMITTED", saved.Phase)
	require.Equal(t, 1, saved.Applied)
}
