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

func (s *Runner) Serve(ctx context.Context, spec protocol.Spec) (*Dumper, error) {
	bucket, key, err := packedPath(spec.BackupURI)
	if err != nil {
		return nil, err
	}
	if !protocol.ValidDigest(spec.BackupDigest) || spec.SnapshotTS <= 1 {
		return nil, protocol.Invalid("missing packed backup identity")
	}
	dir, err := os.MkdirTemp("", "cdc-dump-")
	if err != nil {
		return nil, protocol.Wrap(err)
	}
	socket := filepath.Join(dir, "d.sock")
	ctx, cancel := context.WithCancel(ctx)
	// #nosec G204 -- The executable is server configuration. The metadata path has no URI options.
	cmd := exec.CommandContext(ctx, s.Binary, "packed-backup-dumper",
		"--metadata-url", bucket+"/"+key, "--unix-socket", socket,
		"--snapshot", strconv.FormatUint(spec.SnapshotTS, 10),
		"--scan-concurrency", strconv.Itoa(s.Workers),
		"--strict-file-memory-quota", strconv.FormatInt(s.ReadMemoryQuota>>20, 10)+"MiB")
	cmd.Env = append(os.Environ(), "DFS_BACKEND=s3", "DFS_S3_BUCKET="+bucket, "DFS_S3_REGION="+backupRegion())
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
				// The stock dumper opens the manifest before binding the socket.
				// Recheck its immutable key on each start before allowing any scans.
				data, err := readManifest(ctx, bucket, key)
				if err != nil {
					d.Close()
					return nil, err
				}
				if protocol.Digest(data) != spec.BackupDigest {
					d.Close()
					return nil, protocol.Invalid("packed backup changed since creation")
				}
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
			plan.Ranges = append(plan.Ranges, protocol.Span{
				RangeID: strconv.Itoa(len(plan.Ranges)), TableID: span.TableID,
				Start: start, End: end,
			})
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
