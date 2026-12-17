// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package protocol

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"

	"github.com/pingcap/ticdc/pkg/errors"
)

func Invalid(format string, args ...any) error {
	return errors.ErrSnapshotBootstrap.GenWithStackByArgs(fmt.Sprintf(format, args...))
}

func Wrap(err error) error {
	if err == nil {
		return nil
	}
	return errors.WrapError(errors.ErrSnapshotBootstrap, err, "I/O or encoding")
}

type ObjectRef struct {
	URI    string `json:"uri"`
	Digest string `json:"digest"`
	Size   int64  `json:"size"`
}
type Span struct {
	RangeID string `json:"range_id,omitempty"`
	TableID int64  `json:"physical_table_id"`
	Start   []byte `json:"start_key"`
	End     []byte `json:"end_key"`
}
type Spec struct {
	ProtocolVersion int    `json:"protocol_version"`
	JobID           string `json:"job_id"`
	SnapshotID      string `json:"snapshot_id"`
	SnapshotTS      uint64 `json:"snapshot_ts"`
	KeyspaceID      uint32 `json:"keyspace_id"`
	BackupURI       string `json:"backup_uri"`
	BackupDigest    string `json:"backup_digest"`
	// Native backups are packed once on the executor. The source identity
	// survives relocation even when the newly packed manifest differs.
	SourceDigest  string    `json:"source_digest,omitempty"`
	PreparedDir   string    `json:"prepared_dir,omitempty"`
	SelectedSpans []Span    `json:"selected_spans"`
	SchemaRef     ObjectRef `json:"schema_ref"`
}
type Plan struct {
	ProtocolVersion int    `json:"protocol_version"`
	JobID           string `json:"job_id"`
	SnapshotID      string `json:"snapshot_id"`
	SnapshotTS      uint64 `json:"snapshot_ts"`
	Ranges          []Span `json:"ranges"`
}
type Chunk struct {
	ObjectRef
	KVCount      uint64 `json:"kv_count"`
	LogicalBytes uint64 `json:"logical_bytes"`
	First        []byte `json:"first_key"`
	Last         []byte `json:"last_key"`
}
type Export struct {
	ProtocolVersion int     `json:"protocol_version"`
	JobID           string  `json:"job_id"`
	SnapshotID      string  `json:"snapshot_id"`
	SnapshotTS      uint64  `json:"snapshot_ts"`
	PlanDigest      string  `json:"plan_digest"`
	Range           Span    `json:"range"`
	AttemptID       string  `json:"attempt_id"`
	Chunks          []Chunk `json:"chunks"`
	KVCount         uint64  `json:"kv_count"`
}
type Header struct {
	Version     int    `json:"chunk_format_version"`
	Compression string `json:"compression"`
	JobID       string `json:"job_id"`
	SnapshotID  string `json:"snapshot_id"`
	SnapshotTS  uint64 `json:"snapshot_ts"`
	PlanDigest  string `json:"plan_digest"`
	RangeID     string `json:"range_id"`
	AttemptID   string `json:"attempt_id"`
	TableID     int64  `json:"physical_table_id"`
	Seq         uint64 `json:"chunk_seq"`
}
type Footer struct {
	Blocks       uint64 `json:"block_count"`
	KVCount      uint64 `json:"kv_count"`
	LogicalBytes uint64 `json:"logical_bytes"`
	First        []byte `json:"first_key"`
	Last         []byte `json:"last_key"`
}

// State is the optional snapshot child of ChangeFeedStatus, never a second job key.
type State struct {
	Generation  string    `json:"generation"`
	SnapshotID  string    `json:"snapshot_id"`
	SnapshotTS  uint64    `json:"snapshot_ts"`
	Phase       string    `json:"phase"`
	SpecRef     ObjectRef `json:"spec_ref"`
	PlanRef     ObjectRef `json:"plan_ref"`
	Cursor      string    `json:"ready_cursor"`
	Applied     int       `json:"applied"`
	Total       int       `json:"total"`
	Executor    string    `json:"executor,omitempty"`
	InputDigest string    `json:"input_digest,omitempty"`
	// Persisted before the first target DDL. Relocation must preserve this intent:
	// an existing table is a conflict only for a fresh snapshot, not its retry.
	TargetPreparationStarted bool `json:"target_preparation_started,omitempty"`
	// A rolling digest of downstream TiDB table IDs proves ownership of the
	// prepared prefix without storing one record per table in etcd.
	PreparedTables    int    `json:"prepared_tables,omitempty"`
	TargetTableDigest string `json:"target_table_digest,omitempty"`
}

// Config controls the independent snapshot pipeline. Quotas are in bytes.
type Config struct {
	ApplyWorkers int `toml:"apply-workers" json:"apply-workers,omitempty"`
	// WriteMemoryQuotaPerWorker bounds mounted rows awaiting sink ACKs in each
	// apply worker. Default: 128 MiB. Chunk buffers and sink overhead are additional.
	WriteMemoryQuotaPerWorker int64 `toml:"write-memory-quota-per-worker" json:"write-memory-quota-per-worker,omitempty"`
	// ReadMemoryQuotaPerProcess bounds SST file contents cached in memory, not process RSS.
	ReadMemoryQuotaPerProcess int64 `toml:"read-memory-quota-per-process" json:"read-memory-quota-per-process,omitempty"`
	ExportWorkers             int   `toml:"export-workers" json:"export-workers,omitempty"`
	// DiskQuota covers this changefeed's complete snapshot directory. Default: 200 GB.
	DiskQuota int64  `toml:"disk-quota" json:"disk-quota,omitempty"`
	BackupURI string `toml:"backup-uri" json:"backup-uri"`
	// A pre-packed backup supplies its manifest digest and skips native preparation.
	BackupDigest string `toml:"backup-digest" json:"backup-digest"`
}

// ApplyConcurrency and InflightLimit bound capture-side work independently of
// CSE export workers. Each worker owns a byte budget for mounted data awaiting ACK;
// each worker additionally owns at most one bounded input chunk and batch.
func (c *Config) ApplyConcurrency() int {
	if c == nil || c.ApplyWorkers == 0 {
		return 4
	}
	return c.ApplyWorkers
}

func (c *Config) InflightLimit() int64 {
	if c == nil || c.WriteMemoryQuotaPerWorker == 0 {
		return 128 << 20
	}
	return c.WriteMemoryQuotaPerWorker
}

func (c *Config) ReadLimit() int64 {
	if c == nil || c.ReadMemoryQuotaPerProcess == 0 {
		return 512 << 20
	}
	return c.ReadMemoryQuotaPerProcess
}

func (c *Config) DiskLimit() int64 {
	if c == nil || c.DiskQuota == 0 {
		return 200_000_000_000
	}
	return c.DiskQuota
}

func (c *Config) ExportConcurrency() int {
	if c == nil || c.ExportWorkers == 0 {
		return 1
	}
	return c.ExportWorkers
}

func (c *Config) ValidateRuntime() error {
	if c.ReadLimit() < 1<<20 || c.ReadLimit()%(1<<20) != 0 {
		return Invalid("read-memory-quota-per-process must be a positive whole MiB")
	}
	if c.DiskLimit() < 128<<20 {
		return Invalid("disk-quota must be at least 128 MiB")
	}
	if c.ExportConcurrency() < 1 || c.ExportConcurrency() > 32 {
		return Invalid("export-workers must be between 1 and 32")
	}
	if c.ApplyConcurrency() < 1 || c.ApplyConcurrency() > 32 {
		return Invalid("apply-workers must be between 1 and 32")
	}
	if c.InflightLimit() < 32<<20 || c.InflightLimit() > 1<<30 {
		return Invalid("write-memory-quota-per-worker must be between 32 MiB and 1 GiB")
	}
	return nil
}

func Digest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
func Ref(path string) (ObjectRef, error) {
	f, e := os.Open(path)
	if e != nil {
		return ObjectRef{}, Wrap(e)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	n, e := io.Copy(h, f)
	return ObjectRef{path, hex.EncodeToString(h.Sum(nil)), n}, Wrap(e)
}

// Frozen logical schemas and physical decode metadata for thousands of tables
// share one immutable object. Keep its allocation bounded independently of chunks.
const maxMetadataBytes = 128 << 20

func ValidateMetadataSize(size int64) error {
	if size < 0 || size > maxMetadataBytes {
		return Invalid("metadata size exceeds 128 MiB")
	}
	return nil
}

func ValidDigest(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	for _, b := range []byte(s) {
		if (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

func Read(ref ObjectRef, dst any) error {
	if err := ValidateMetadataSize(ref.Size); err != nil {
		return err
	}
	f, e := os.Open(ref.URI)
	if e != nil {
		return Wrap(e)
	}
	defer func() { _ = f.Close() }()
	b, e := io.ReadAll(io.LimitReader(f, ref.Size+1))
	if e != nil {
		return Wrap(e)
	}
	if int64(len(b)) != ref.Size || Digest(b) != ref.Digest {
		return Invalid("metadata checksum mismatch")
	}
	return Wrap(json.Unmarshal(b, dst))
}

func SameSpan(a, b Span) bool {
	return a.RangeID == b.RangeID && a.TableID == b.TableID && bytes.Equal(a.Start, b.Start) && bytes.Equal(a.End, b.End)
}

func ValidatePlan(spec Spec, p Plan) error {
	if p.ProtocolVersion != 1 || p.JobID != spec.JobID || p.SnapshotID != spec.SnapshotID || p.SnapshotTS != spec.SnapshotTS {
		return Invalid("plan identity mismatch")
	}
	spans := append([]Span(nil), spec.SelectedSpans...)
	ranges := append([]Span(nil), p.Ranges...)
	less := func(a, b Span) bool {
		if a.TableID != b.TableID {
			return a.TableID < b.TableID
		}
		return bytes.Compare(a.Start, b.Start) < 0
	}
	sort.Slice(spans, func(i, j int) bool { return less(spans[i], spans[j]) })
	sort.Slice(ranges, func(i, j int) bool { return less(ranges[i], ranges[j]) })
	ids := map[string]bool{}
	idx := 0
	for i, s := range spans {
		if len(s.Start) == 0 || bytes.Compare(s.Start, s.End) >= 0 {
			return Invalid("invalid selection")
		}
		if i > 0 && s.TableID == spans[i-1].TableID && bytes.Compare(spans[i-1].End, s.Start) > 0 {
			return Invalid("overlapping selected spans")
		}
		next := s.Start
		for idx < len(ranges) && ranges[idx].TableID == s.TableID && bytes.Compare(ranges[idx].Start, s.End) < 0 {
			r := ranges[idx]
			// IDs become immutable winner filenames. Reject path aliases.
			if r.RangeID == "" || len(r.RangeID) > 128 || strings.ContainsAny(r.RangeID, "/\\\x00") ||
				strings.Contains(r.RangeID, "..") || r.RangeID == "." ||
				ids[r.RangeID] ||
				!bytes.Equal(r.Start, next) ||
				bytes.Compare(r.Start, r.End) >= 0 ||
				bytes.Compare(r.End, s.End) > 0 {
				return Invalid("coverage hole, overlap, or duplicate range")
			}
			ids[r.RangeID] = true
			next = r.End
			idx++
		}
		if !bytes.Equal(next, s.End) {
			return Invalid("incomplete coverage")
		}
	}
	if idx != len(ranges) {
		return Invalid("unselected range")
	}
	return nil
}

func ValidateExport(spec Spec, plan ObjectRef, r Span, e Export) error {
	if e.ProtocolVersion != 1 ||
		e.JobID != spec.JobID ||
		e.SnapshotID != spec.SnapshotID ||
		e.SnapshotTS != spec.SnapshotTS ||
		e.PlanDigest != plan.Digest ||
		!SameSpan(r, e.Range) ||
		e.AttemptID == "" {
		return Invalid("export identity mismatch")
	}
	var count uint64
	var last []byte
	for _, c := range e.Chunks {
		if c.Size <= 0 ||
			c.Size > 64<<20 ||
			c.KVCount == 0 ||
			!ValidDigest(c.Digest) || c.KVCount > math.MaxUint64-count ||
			bytes.Compare(c.First, r.Start) < 0 ||
			bytes.Compare(c.First, c.Last) > 0 ||
			bytes.Compare(c.Last, r.End) >= 0 ||
			last != nil && bytes.Compare(last, c.First) >= 0 {
			return Invalid("invalid chunk bounds or size")
		}
		last = c.Last
		count += c.KVCount
	}
	if count != e.KVCount {
		return Invalid("export count mismatch")
	}
	return nil
}
