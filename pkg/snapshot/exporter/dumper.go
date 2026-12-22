// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package exporter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
)

// A Dumper owns one child and one multiplexed transport for the lifetime of a
// snapshot. No endpoint, credential or mutable reader is shared between feeds.
type Dumper struct {
	transport   *http.Transport
	idleTimeout time.Duration
	scans       chan struct{}
	stop        func()
}

func writeTask(dir string, task map[string]any) (string, error) {
	task["protocol_version"] = 1
	task["output_dir"] = dir
	data, err := json.Marshal(task)
	if err != nil || len(data) > 4<<20 {
		return "", protocol.Invalid("invalid snapshot task")
	}
	path := filepath.Join(dir, "task.json")
	return path, protocol.Wrap(os.WriteFile(path, data, 0o600))
}

// Inspect reads metadata only. Bind the original source before installing the
// upstream GC service so a replaced manifest can never shift the boundary.
func Inspect(ctx context.Context, binary string, cfg *protocol.Config, cluster uint64, keyspace uint32, name string, start uint64) (uint64, error) {
	if binary == "" || cfg.BackupURI == "" {
		return 0, protocol.Invalid("backup URI and snapshot CSE binary required")
	}
	dir, err := os.MkdirTemp("", "cdc-inspect-")
	if err != nil {
		return 0, protocol.Wrap(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	spec := protocol.Spec{BackupURI: cfg.BackupURI, BackupDigest: cfg.BackupDigest, KeyspaceID: keyspace}
	path, err := writeTask(dir, map[string]any{"spec": spec, "keyspace_name": name})
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	// #nosec G204 -- trusted server binary. Backup URIs never enter argv.
	cmd := exec.CommandContext(ctx, binary, "snapshot", "inspect", "--task-spec", path)
	configureProcess(cmd)
	if err = cmd.Run(); err != nil {
		return 0, protocol.Invalid("cannot inspect backup metadata for selected keyspace")
	}
	var result struct {
		Cluster uint64 `json:"cluster_id"`
		TS      uint64 `json:"snapshot_ts"`
		Digest  string `json:"source_digest"`
		Packed  bool   `json:"packed"`
	}
	ref, err := protocol.Ref(filepath.Join(dir, "identity.json"))
	if err != nil || protocol.Read(ref, &result) != nil || !protocol.ValidDigest(result.Digest) || result.Cluster != cluster || result.TS <= 1 {
		return 0, protocol.Invalid("invalid backup identity or upstream cluster mismatch")
	}
	if start != 0 && start != result.TS {
		return 0, protocol.Invalid("start-ts must equal backup timestamp")
	}
	if cfg.BackupDigest != "" && (!result.Packed || result.Digest != cfg.BackupDigest) {
		return 0, protocol.Invalid("packed backup digest mismatch")
	}
	if result.Packed {
		cfg.BackupDigest = result.Digest
	}
	cfg.SourceDigest = result.Digest
	return result.TS, nil
}

func (s *Runner) Serve(ctx context.Context, spec protocol.Spec) (*Dumper, error) {
	dir, err := os.MkdirTemp("", "cdc-dump-")
	if err != nil {
		return nil, protocol.Wrap(err)
	}
	// The child only needs the verified manifest. A large table list can exceed
	// the task limit and must stay on the CDC side.
	spec.SelectedSpans = nil
	socket := filepath.Join(dir, "d.sock")
	path, err := writeTask(dir, map[string]any{"spec": spec, "socket": socket, "workers": s.Workers})
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	// #nosec G204 -- binary and memory limit are server-controlled.
	cmd := exec.CommandContext(ctx, s.Binary, "snapshot", "serve", "--task-spec", path, "--file-memory-limit-mib", strconv.FormatInt(s.ReadMemoryQuota>>20, 10))
	configureProcess(cmd)
	if err = cmd.Start(); err != nil {
		cancel()
		_ = os.RemoveAll(dir)
		return nil, protocol.Invalid("cannot start snapshot dumper")
	}
	done := make(chan struct{})
	s.Statistics.Worker("export", 1)
	go func() {
		_ = cmd.Wait()
		s.recordProcess(cmd.ProcessState)
		s.Statistics.Worker("export", -1)
		close(done)
	}()
	// The dumper only speaks HTTP/2 on this feed's private Unix socket.
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	d := &Dumper{
		idleTimeout: 2 * time.Minute,
		scans:       make(chan struct{}, max(1, s.Workers)),
		transport: &http.Transport{
			Protocols: protocols,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", socket)
			},
		},
		stop: func() {
			cancel()
			<-done
			_ = os.RemoveAll(dir)
		},
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.NewTimer(2 * time.Minute)
	defer timeout.Stop()
	for {
		select {
		case <-done:
			d.Close()
			return nil, protocol.Invalid("snapshot dumper exited before serving")
		case <-ctx.Done():
			d.Close()
			return nil, protocol.Wrap(ctx.Err())
		case <-timeout.C:
			d.Close()
			return nil, protocol.Invalid("snapshot dumper startup timed out")
		case <-ticker.C:
			if st, e := os.Stat(socket); e == nil && st.Mode()&os.ModeSocket != 0 {
				return d, nil
			}
		}
	}
}

func (d *Dumper) Close() {
	d.transport.CloseIdleConnections()
	d.stop()
}

func (d *Dumper) get(ctx context.Context, path string, r protocol.Span) (*http.Response, error) {
	url := fmt.Sprintf("http://dumper/%s?start_key_hex=%x&end_key_hex=%x", path, r.Start, r.End)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, protocol.Invalid("invalid dumper request")
	}
	resp, err := d.transport.RoundTrip(req)
	if err != nil {
		return nil, protocol.Invalid("snapshot dumper %s request failed", path)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, protocol.Invalid("snapshot dumper %s returned status %d", path, resp.StatusCode)
	}
	return resp, nil
}

func (d *Dumper) Plan(ctx context.Context, spec protocol.Spec) (protocol.Plan, error) {
	plan := protocol.Plan{ProtocolVersion: 1, JobID: spec.JobID, SnapshotID: spec.SnapshotID, SnapshotTS: spec.SnapshotTS}
	for _, span := range spec.SelectedSpans {
		shardCtx, cancel := context.WithTimeout(ctx, d.idleTimeout)
		resp, err := d.get(shardCtx, "shards", span)
		if err != nil {
			cancel()
			return plan, err
		}
		var shards struct {
			Ranges []struct {
				Start string `json:"start_key_hex"`
				End   string `json:"end_key_hex"`
			} `json:"ranges"`
		}
		const maxShardResponse = 16 << 20
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxShardResponse+1))
		_ = resp.Body.Close()
		cancel()
		if err != nil || len(data) > maxShardResponse || json.Unmarshal(data, &shards) != nil {
			return plan, protocol.Invalid("invalid dumper shard response")
		}
		for _, r := range shards.Ranges {
			start, e1 := hex.DecodeString(r.Start)
			end, e2 := hex.DecodeString(r.End)
			if e1 != nil || e2 != nil {
				return plan, protocol.Invalid("invalid dumper shard keys")
			}
			plan.Ranges = append(plan.Ranges, protocol.Span{RangeID: strconv.Itoa(len(plan.Ranges)), TableID: span.TableID, Start: start, End: end})
		}
	}
	return plan, protocol.ValidatePlan(spec, plan)
}

// Arm the timeout only for blocking reads. A slow sink can hold a decoded
// batch for any length of time without losing its scan.
type timedBody struct {
	io.ReadCloser
	timer   *time.Timer
	timeout time.Duration
}

func (b timedBody) Read(p []byte) (int, error) {
	b.timer.Reset(b.timeout)
	n, err := b.ReadCloser.Read(p)
	b.timer.Stop()
	return n, err
}

func (d *Dumper) Scan(ctx context.Context, span protocol.Span, emit func([]byte, []byte) error) error {
	// Tokio threads do not limit the number of concurrently pinned SSTs.
	// Queue before starting the HTTP timeout, then release on EOF or failure.
	select {
	case d.scans <- struct{}{}:
		defer func() { <-d.scans }()
	case <-ctx.Done():
		return protocol.Wrap(ctx.Err())
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	timer := time.AfterFunc(d.idleTimeout, cancel)
	resp, err := d.get(ctx, "data", span)
	timer.Stop()
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	resp.Body = timedBody{resp.Body, timer, d.idleTimeout}
	return readStream(resp, span, emit)
}

func readStream(resp *http.Response, span protocol.Span, emit func([]byte, []byte) error) error {
	input := bufio.NewReaderSize(resp.Body, 64<<10)
	var header [8]byte
	var previous, buf []byte
	for {
		_, err := io.ReadFull(input, header[:])
		if errors.Is(err, io.EOF) && resp.Trailer.Get("X-Dumper-Scan-Status") == "complete" {
			return nil
		}
		if err != nil {
			return protocol.Invalid("snapshot KV stream ended without completion")
		}
		k, v := binary.LittleEndian.Uint32(header[:4]), binary.LittleEndian.Uint32(header[4:])
		if k < 11 || uint64(k)+uint64(v) > 128<<20 {
			return protocol.Invalid("invalid snapshot KV frame size")
		}
		if cap(buf) < int(k+v) {
			buf = make([]byte, k+v)
		}
		buf = buf[:k+v]
		if _, err = io.ReadFull(input, buf); err != nil {
			return protocol.Invalid("truncated snapshot KV frame")
		}
		key := buf[:k:k]
		if key[0] != 't' || key[9] != '_' || key[10] != 'r' || int64(binary.BigEndian.Uint64(key[1:9])^(uint64(1)<<63)) != span.TableID ||
			bytes.Compare(key, span.Start) < 0 || bytes.Compare(key, span.End) >= 0 || bytes.Compare(key, previous) <= 0 {
			return protocol.Invalid("invalid or out-of-order snapshot row key")
		}
		previous = append(previous[:0], key...)
		if err = emit(key, buf[k:]); err != nil {
			return err
		}
	}
}
