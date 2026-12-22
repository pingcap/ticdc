// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
)

func testSpan() protocol.Span {
	return protocol.Span{TableID: 1, Start: []byte("t\x80\x00\x00\x00\x00\x00\x00\x01_r"), End: []byte("t\x80\x00\x00\x00\x00\x00\x00\x01_s")}
}

func testFrame(key []byte) []byte {
	b := binary.LittleEndian.AppendUint32(nil, uint32(len(key)))
	b = binary.LittleEndian.AppendUint32(b, 1)
	return append(append(b, key...), 42)
}

func TestStreamRequiresCompleteTrailerAndValidFrames(t *testing.T) {
	r := testSpan()
	frame := testFrame(append(bytes.Clone(r.Start), 1))
	for _, tc := range []struct {
		name, status string
		data         []byte
		ok           bool
	}{
		{"empty", "complete", nil, true},
		{"good", "complete", frame, true},
		{"missing", "", frame, false},
		{"failed", "failed", frame, false},
		{"short", "complete", frame[:len(frame)-1], false},
		{"partial-header", "complete", frame[:2], false},
		{"oversize", "complete", bytes.Repeat([]byte{255}, 8), false},
		{"out-of-bounds", "complete", testFrame(r.End), false},
		{"duplicate", "complete", append(bytes.Clone(frame), frame...), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{Body: io.NopCloser(bytes.NewReader(tc.data)), Trailer: make(http.Header)}
			resp.Trailer.Set("X-Dumper-Scan-Status", tc.status)
			err := readStream(resp, r, func(k, v []byte) error { require.Equal(t, []byte{42}, v); return nil })
			require.Equal(t, tc.ok, err == nil)
		})
	}
}

// Spawn the test binary as a real child to exercise private sockets, HTTP/2
// trailers, shutdown, and stock dumper flags without access to cloud infrastructure.
func TestStreamHelper(t *testing.T) {
	if os.Getenv("CDC_TEST_DUMPER") != "1" {
		return
	}
	args := os.Args[len(os.Args)-11:]
	require.Equal(t, "packed-backup-dumper", args[0])
	require.Equal(t, "--metadata-url", args[1])
	require.Equal(t, "--unix-socket", args[3])
	require.Equal(t, []string{"--snapshot", "42", "--scan-concurrency", "2", "--strict-file-memory-quota", "512MiB"}, args[5:])
	require.Equal(t, "us-east-1", os.Getenv("DFS_S3_REGION"))
	bucket := os.Getenv("DFS_S3_BUCKET")
	require.Equal(t, bucket+"/a.packed.meta", args[2])
	id := bucket[len(bucket)-1] - '0'
	listener, err := net.Listen("unix", args[4])
	require.NoError(t, err)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("start_key_hex") == "00" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		if r.URL.Path == "/shards" {
			_ = json.NewEncoder(w).Encode(map[string]any{"ranges": []map[string]string{{"start_key_hex": r.URL.Query().Get("start_key_hex"), "end_key_hex": r.URL.Query().Get("end_key_hex")}}})
			return
		}
		w.Header().Add("Trailer", "X-Dumper-Scan-Status")
		_, _ = w.Write(testFrame(append(testSpan().Start, id)))
		w.Header().Set("X-Dumper-Scan-Status", "complete")
	})
	server := &http.Server{Handler: handler, Protocols: new(http.Protocols), ReadHeaderTimeout: 5 * time.Second}
	server.Protocols.SetUnencryptedHTTP2(true)
	require.NoError(t, server.Serve(listener))
}

func TestDumperIsolatedFeedsAndInspect(t *testing.T) {
	t.Setenv("CDC_TEST_DUMPER", "1")
	exe, err := os.Executable()
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "helper")
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\nexec \""+exe+"\" -test.run=^TestStreamHelper$ -- \"$@\"\n"), 0o700))
	manifest := []byte{0x0a, 0, 0x10, 3, 0x18, 42, 0x28, 1}
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/bucket2/a.packed.meta" {
			_, _ = w.Write(append(bytes.Clone(manifest[:7]), 2))
			return
		}
		_, _ = w.Write(manifest)
	}))
	defer store.Close()
	t.Setenv("DFS_S3_REGION", "")
	t.Setenv("DFS_S3_ENDPOINT", store.URL)
	t.Setenv("DFS_S3_KEY_ID", "test")
	t.Setenv("DFS_S3_SECRET_KEY", "test")
	ctx := t.Context()
	cfg := &protocol.Config{BackupURI: "s3://bucket1/a.packed.meta"}
	_, err = Inspect(ctx, cfg, 4, 1, 0)
	require.ErrorContains(t, err, "cluster")
	_, err = Inspect(ctx, cfg, 3, 2, 0)
	require.ErrorContains(t, err, "keyspace")
	_, err = Inspect(ctx, cfg, 3, 1, 43)
	require.ErrorContains(t, err, "start-ts")
	cfg.BackupDigest = protocol.Digest(nil)
	_, err = Inspect(ctx, cfg, 3, 1, 0)
	require.ErrorContains(t, err, "digest")
	var wg sync.WaitGroup
	for id := range 2 {
		runner := New(t.TempDir(), path)
		runner.Workers = 2
		runner.ReadMemoryQuota = 512 << 20
		cfg := &protocol.Config{BackupURI: fmt.Sprintf("s3://bucket%d/a.packed.meta", id+1)}
		ts, err := Inspect(ctx, cfg, 3, uint32(id+1), 0)
		require.NoError(t, err)
		require.EqualValues(t, 42, ts)
		if id == 0 {
			require.Equal(t, protocol.Digest(manifest), cfg.BackupDigest)
			_, err = runner.Serve(ctx, protocol.Spec{BackupURI: cfg.BackupURI, BackupDigest: protocol.Digest(nil), SnapshotTS: 42})
			require.ErrorContains(t, err, "changed")
		}
		spec := protocol.Spec{BackupURI: cfg.BackupURI, BackupDigest: cfg.BackupDigest, JobID: "j", SnapshotID: "s", SnapshotTS: 42, KeyspaceID: uint32(id + 1), SelectedSpans: []protocol.Span{testSpan()}}
		d, err := runner.Serve(ctx, spec)
		require.NoError(t, err)
		defer d.Close()
		d.idleTimeout = 100 * time.Millisecond
		stalled := protocol.Span{Start: []byte{0}, End: []byte{1}}
		require.Error(t, d.Scan(ctx, stalled, nil))
		_, err = d.Plan(ctx, protocol.Spec{SelectedSpans: []protocol.Span{stalled}})
		require.Error(t, err)
		d.idleTimeout = time.Minute
		plan, err := d.Plan(ctx, spec)
		require.NoError(t, err)
		require.Len(t, plan.Ranges, 1)
		for range 3 {
			wg.Go(func() {
				n := 0
				err := d.Scan(ctx, plan.Ranges[0], func(k, v []byte) error {
					if k[len(k)-1] != byte(id+1) {
						t.Error("feed read the wrong backup")
					}
					n++
					return nil
				})
				if err != nil || n != 1 {
					t.Errorf("scan: %d %v", n, err)
				}
			})
		}
	}
	wg.Wait()
}

func TestDumperCancelQueuedScan(t *testing.T) {
	d := &Dumper{scans: make(chan struct{}, 1)}
	d.scans <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Error(t, d.Scan(ctx, testSpan(), nil))
	require.Len(t, d.scans, 1)
}

func TestRejectNonPackedInputs(t *testing.T) {
	for _, raw := range []string{"s3://bucket/native.meta", "s3://bucket/../a.packed.meta", "s3://bucket/a.packed.meta?endpoint=http://other", "s3://user:secret@bucket/a.packed.meta", "s3://bucket/%3Fsecret.packed.meta", "file:///a.packed.meta"} {
		_, _, err := packedPath(raw)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "secret")
	}
}

func TestInspectInvalidPackedManifest(t *testing.T) {
	t.Setenv("DFS_S3_KEY_ID", "test")
	t.Setenv("DFS_S3_SECRET_KEY", "test")
	for _, tc := range []struct {
		name, reason string
		data         []byte
	}{
		{"unpacked", "unpacked", []byte{0x60, 1}},
		{"before-safe-ts", "invalid packed", []byte{0x20, 43}},
		{"other-content-bucket", "manifest bucket", []byte{0x3a, 1, 'b'}},
		{"truncated", "invalid packed", []byte{0x3a, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := append([]byte{0x0a, 0, 0x10, 3, 0x18, 42, 0x28, 1}, tc.data...)
			store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }))
			defer store.Close()
			t.Setenv("DFS_S3_ENDPOINT", store.URL)
			cfg := &protocol.Config{BackupURI: "s3://bucket/a.packed.meta"}
			_, err := Inspect(t.Context(), cfg, 3, 1, 0)
			require.ErrorContains(t, err, tc.reason)
			require.Empty(t, cfg.BackupDigest)
		})
	}
}
