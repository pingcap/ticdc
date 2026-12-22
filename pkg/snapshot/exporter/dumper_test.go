// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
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
// trailers, shutdown, and task files without access to cloud infrastructure.
func TestStreamHelper(t *testing.T) {
	if os.Getenv("CDC_TEST_DUMPER") != "1" {
		return
	}
	var task struct {
		Socket string        `json:"socket"`
		Output string        `json:"output_dir"`
		Spec   protocol.Spec `json:"spec"`
	}
	idx := 0
	for i, arg := range os.Args {
		if arg == "--task-spec" {
			idx = i + 1
		}
	}
	data, err := os.ReadFile(os.Args[idx])
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &task))
	if task.Socket == "" {
		result := map[string]any{"cluster_id": 3, "snapshot_ts": 42, "packed": true, "source_digest": protocol.Digest([]byte("manifest"))}
		b, _ := json.Marshal(result)
		require.NoError(t, os.WriteFile(filepath.Join(task.Output, "identity.json"), b, 0o600))
		return
	}
	listener, err := net.Listen("unix", task.Socket)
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
		_, _ = w.Write(testFrame(append(testSpan().Start, byte(task.Spec.KeyspaceID))))
		w.Header().Set("X-Dumper-Scan-Status", "complete")
	})
	server := new(http2.Server)
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		go server.ServeConn(conn, &http2.ServeConnOpts{Handler: handler})
	}
}

func TestDumperIsolatedFeedsAndInspect(t *testing.T) {
	t.Setenv("CDC_TEST_DUMPER", "1")
	exe, err := os.Executable()
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "helper")
	require.NoError(t, os.WriteFile(path, []byte("#!/bin/sh\nexec \""+exe+"\" -test.run=^TestStreamHelper$ -- \"$@\"\n"), 0o700))
	cfg := &protocol.Config{BackupURI: "s3://bucket/a.packed.meta"}
	ctx := t.Context()
	ts, err := Inspect(ctx, path, cfg, 3, 1, "tenant", 0)
	require.NoError(t, err)
	require.EqualValues(t, 42, ts)
	require.Equal(t, protocol.Digest([]byte("manifest")), cfg.BackupDigest)
	_, err = Inspect(ctx, path, cfg, 4, 1, "tenant", 0)
	require.ErrorContains(t, err, "cluster")
	_, err = Inspect(ctx, path, cfg, 3, 1, "tenant", 43)
	require.ErrorContains(t, err, "start-ts")
	cfg.BackupDigest = protocol.Digest(nil)
	_, err = Inspect(ctx, path, cfg, 3, 1, "tenant", 0)
	require.ErrorContains(t, err, "digest")
	var wg sync.WaitGroup
	for id := range 2 {
		runner := New(t.TempDir(), path)
		runner.Workers = 2
		runner.ReadMemoryQuota = 512 << 20
		spec := protocol.Spec{JobID: "j", SnapshotID: "s", SnapshotTS: 42, KeyspaceID: uint32(id + 1), SelectedSpans: []protocol.Span{testSpan()}}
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
