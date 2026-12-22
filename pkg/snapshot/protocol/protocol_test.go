// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package protocol

import (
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

func TestStateRoundTrip(t *testing.T) {
	state := State{Generation: "g", Phase: "SNAPSHOT_COMMITTED"}
	b, e := json.Marshal(state)
	require.NoError(t, e)
	var out State
	require.NoError(t, json.Unmarshal(b, &out))
	require.Equal(t, state, out)
}

func TestRuntimeLimits(t *testing.T) {
	var defaults *Config
	require.NoError(t, defaults.ValidateRuntime())
	require.Equal(t, 4, defaults.ApplyConcurrency())
	require.Equal(t, 4, defaults.ExportConcurrency())
	require.EqualValues(t, 128<<20, defaults.InflightLimit())
	var configured Config
	require.NoError(t, json.Unmarshal([]byte(`{"apply-workers":8,"write-memory-quota-per-worker":268435456}`), &configured))
	require.EqualValues(t, 256<<20, configured.InflightLimit())
	require.Equal(t, 8, configured.ExportConcurrency())
	configured.ExportWorkers = 2
	require.Equal(t, 2, configured.ExportConcurrency())
	encoded, err := json.Marshal(configured)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"write-memory-quota-per-worker":268435456`)
	require.NotContains(t, string(encoded), `"write-memory-quota":`)
	for _, c := range []Config{{ApplyWorkers: -1}, {ApplyWorkers: 33}, {WriteMemoryQuotaPerWorker: 1}, {WriteMemoryQuotaPerWorker: (1 << 30) + 1}} {
		require.Error(t, c.ValidateRuntime())
	}
	require.NoError(t, (&Config{ApplyWorkers: 16, WriteMemoryQuotaPerWorker: 32 << 20}).ValidateRuntime())
}

func TestSnapshotSourceFrozenOnUpdate(t *testing.T) {
	old := Config{BackupURI: "s3://bucket/a.meta", BackupDigest: Digest(nil), SourceDigest: Digest([]byte("a"))}
	next := old
	next.ApplyWorkers++
	require.True(t, next.SameSource(&old))
	require.False(t, next.SameSource(nil))
	next.BackupURI = "s3://bucket/b.meta"
	require.False(t, next.SameSource(&old))
	next = old
	next.SourceDigest = ""
	require.False(t, next.SameSource(&old))
	next = old
	next.BackupDigest = ""
	require.False(t, next.SameSource(&old))
}
