// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadLargeSchemaMetadata(t *testing.T) {
	want := struct{ Schema string }{Schema: strings.Repeat("table metadata ", 400000)}
	b, err := json.Marshal(want)
	require.NoError(t, err)
	require.Greater(t, len(b), 4<<20)
	path := filepath.Join(t.TempDir(), "schema.json")
	require.NoError(t, os.WriteFile(path, b, 0o600))
	ref, err := Ref(path)
	require.NoError(t, err)
	var got struct{ Schema string }
	require.NoError(t, Read(ref, &got))
	require.Equal(t, want, got)
	for _, bad := range []ObjectRef{
		{URI: path, Digest: ref.Digest, Size: maxMetadataBytes + 1},
		{URI: path, Digest: ref.Digest, Size: ref.Size - 1},
		{URI: path, Digest: "corrupt", Size: ref.Size},
	} {
		require.Error(t, Read(bad, &got))
	}
}

func TestCoverageAndStableIdentity(t *testing.T) {
	spec := Spec{JobID: "j", SnapshotID: "s", SnapshotTS: 1, SelectedSpans: []Span{{TableID: 1, Start: []byte("a"), End: []byte("z")}}}
	good := Plan{ProtocolVersion: 1, JobID: "j", SnapshotID: "s", SnapshotTS: 1, Ranges: []Span{{"r0", 1, []byte("a"), []byte("m")}, {"r1", 1, []byte("m"), []byte("z")}}}
	require.NoError(t, ValidatePlan(spec, good))
	for _, r := range []Span{{"x/r1", 1, []byte("m"), []byte("z")}, {"r1", 1, []byte("n"), []byte("z")}, {"r1", 1, []byte("l"), []byte("z")}, {"r0", 1, []byte("m"), []byte("z")}, {"r1", 2, []byte("m"), []byte("z")}} {
		p := good
		p.Ranges = append([]Span(nil), good.Ranges...)
		p.Ranges[1] = r
		require.Error(t, ValidatePlan(spec, p))
	}
}

func TestRustGoldenAndCorruption(t *testing.T) {
	path := "testdata/rust-v1.skv"
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	expected := Header{Version: 1, Compression: "none", JobID: "golden", SnapshotID: "golden", SnapshotTS: 42, PlanDigest: "golden", RangeID: "r0", AttemptID: "a0", TableID: 1}
	ref := Chunk{KVCount: 2, LogicalBytes: 12, First: []byte("a"), Last: []byte("b")}
	span := Span{Start: []byte("a"), End: []byte("z")}
	var got []string
	footer, err := decode(bytes.NewReader(b), expected, span, ref, func(k, v []byte) error { got = append(got, string(k)); return nil })
	require.NoError(t, err)
	require.Equal(t, uint64(2), footer.KVCount)
	require.Equal(t, []string{"a", "b"}, got)
	for _, bad := range [][]byte{b[:len(b)-1], append(append([]byte(nil), b...), 0), append([]byte("BADMAGIC"), b[8:]...)} {
		_, err := decode(bytes.NewReader(bad), expected, span, ref, func([]byte, []byte) error { return nil })
		require.Error(t, err)
	}
	bad := append([]byte(nil), b...)
	binary.LittleEndian.PutUint32(bad[8:12], ^uint32(0))
	_, err = decode(bytes.NewReader(bad), expected, span, ref, func([]byte, []byte) error { return nil })
	require.Error(t, err)
	f := filepath.Join(t.TempDir(), "chunk")
	require.NoError(t, os.WriteFile(f, b, 0o600))
	ref.ObjectRef, err = Ref(f)
	require.NoError(t, err)
	got = nil
	_, err = DecodeChunk(ref, expected, span, func(k, v []byte) error {
		got = append(got, string(k))
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"a", "b"}, got)
	bad = append([]byte(nil), b...)
	bad[len(bad)/2] ^= 1
	for _, data := range [][]byte{bad, b[:len(b)-1], append(append([]byte(nil), b...), 0)} {
		require.NoError(t, os.WriteFile(f, data, 0o600))
		called := false
		_, err = DecodeChunk(ref, expected, span, func([]byte, []byte) error { called = true; return nil })
		require.Error(t, err)
		require.False(t, called)
	}
	// A valid digest must not let a corrupt footer leak rows to the sink.
	require.NoError(t, os.WriteFile(f, b[:len(b)-1], 0o600))
	ref.ObjectRef, err = Ref(f)
	require.NoError(t, err)
	_, err = DecodeChunk(ref, expected, span, func([]byte, []byte) error { t.Fatal("unexpected row"); return nil })
	require.Error(t, err)
	ref.Size = (64 << 20) + 1
	_, err = DecodeChunk(ref, expected, span, func([]byte, []byte) error {
		t.Fatal("oversized chunk must not emit rows")
		return nil
	})
	require.Error(t, err)
}

func TestStateRoundTrip(t *testing.T) {
	state := State{Generation: "g", Phase: "SNAPSHOT_COMMITTED"}
	b, e := json.Marshal(state)
	require.NoError(t, e)
	var out State
	require.NoError(t, json.Unmarshal(b, &out))
	require.Equal(t, state, out)
}

func TestVerifiedBufferTruncationAndRetainedRows(t *testing.T) {
	b, err := os.ReadFile("testdata/rust-v1.skv")
	require.NoError(t, err)
	expected := Header{Version: 1, Compression: "none", JobID: "golden", SnapshotID: "golden", SnapshotTS: 42, PlanDigest: "golden", RangeID: "r0", AttemptID: "a0", TableID: 1}
	ref := Chunk{KVCount: 2, LogicalBytes: 12, First: []byte("a"), Last: []byte("b")}
	span := Span{Start: []byte("a"), End: []byte("z")}
	for i := range b {
		_, err := decode(&bufferReader{data: b[:i]}, expected, span, ref, func([]byte, []byte) error { return nil })
		require.Error(t, err, "truncation at %d", i)
	}
	var keys, values [][]byte
	_, err = decode(&bufferReader{data: b}, expected, span, ref, func(k, v []byte) error { keys = append(keys, k); values = append(values, v); return nil })
	require.NoError(t, err)
	require.Equal(t, []byte("a"), keys[0])
	require.Equal(t, []byte("b"), keys[1])
	for _, row := range append(keys, values...) {
		require.Equal(t, len(row), cap(row), "append must not overwrite the following frame")
	}
}

func TestRuntimeLimits(t *testing.T) {
	var defaults *Config
	require.NoError(t, defaults.ValidateRuntime())
	require.Equal(t, 4, defaults.ApplyConcurrency())
	require.EqualValues(t, 128<<20, defaults.InflightLimit())
	var configured Config
	require.NoError(t, json.Unmarshal([]byte(`{"apply-workers":8,"write-memory-quota-per-worker":268435456}`), &configured))
	require.EqualValues(t, 256<<20, configured.InflightLimit())
	encoded, err := json.Marshal(configured)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"write-memory-quota-per-worker":268435456`)
	require.NotContains(t, string(encoded), `"write-memory-quota":`)
	for _, c := range []Config{{ApplyWorkers: -1}, {ApplyWorkers: 33}, {WriteMemoryQuotaPerWorker: 1}, {WriteMemoryQuotaPerWorker: (1 << 30) + 1}} {
		require.Error(t, c.ValidateRuntime())
	}
	require.NoError(t, (&Config{ApplyWorkers: 16, WriteMemoryQuotaPerWorker: 32 << 20}).ValidateRuntime())
}

func TestRejectInvalidExportMetadata(t *testing.T) {
	span := Span{RangeID: "r", Start: []byte("a"), End: []byte("z")}
	c := Chunk{ObjectRef: ObjectRef{Size: 1, Digest: Digest(nil)}, KVCount: 1, First: []byte("a"), Last: []byte("a")}
	ex := Export{ProtocolVersion: 1, AttemptID: "a", Range: span, Chunks: []Chunk{c}, KVCount: 1}
	validate := func() error { return ValidateExport(Spec{}, ObjectRef{}, span, ex) }
	require.NoError(t, validate())
	for _, s := range []string{strings.Repeat("g", 64), strings.Repeat("A", 64)} {
		ex.Chunks[0].Digest = s
		require.Error(t, validate())
	}
	ex.Chunks[0] = c
	ex.Chunks[0].KVCount = ^uint64(0)
	c.First, c.Last = []byte("b"), []byte("b")
	ex.Chunks = append(ex.Chunks, c)
	ex.KVCount = 0
	require.Error(t, validate())
	require.Error(t, ValidateMetadataSize(maxMetadataBytes+1))
	require.NoError(t, ValidateMetadataSize(maxMetadataBytes))
}
