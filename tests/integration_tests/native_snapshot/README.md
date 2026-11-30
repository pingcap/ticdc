# Native snapshot bootstrap

Snapshot execution lives in `pkg/snapshot`. The maintainer waits for snapshot
completion before bootstrapping incremental dispatcher managers. The executor
owns a separate instance of the existing sink; no standalone provider runs.
Schema is frozen directly from upstream metadata at the backup timestamp.

The first version supports Kafka and cloud storage, without initial schema events.
Snapshot rows use the ordinary insert envelope. Delivery is at least once:
recovery can repeat rows. Completion requires every range's sink flush callbacks,
followed by closing the snapshot sink and persisting `SNAPSHOT_COMMITTED`.

## Existing backup and configuration

Cloud must create the backup beforehand. Its timestamp must match the
changefeed's `start-ts`. Supply the packed backup manifest URI and SHA256 digest.
The exporter needs the corresponding object storage credentials in its environment.
Do not embed credentials in URLs used in examples or operational output.

```toml
[snapshot]
backup-uri = "s3://bucket/path/backup.meta?endpoint=http://object-storage:9000&region=local"
backup-digest = "<sha256-of-backup-manifest>"
export-workers = 1
# Per CSE subprocess: SST file contents cached in memory, not total process RSS.
read-memory-quota-per-process = 536870912
apply-workers = 4
# Mounted rows awaiting sink ACKs; shared by all apply workers (default 256 MiB).
# Input chunks and the sink's internal buffers are additional memory.
write-memory-quota-per-worker = 134217728 # 128 MiB per apply worker
# Entire per-changefeed snapshot directory, including partial export attempts.
# Default is decimal 200 GB. Export admission pauses near the quota; a range
# exceeding it is interrupted and must be retried with a sufficient quota.
disk-quota = 200000000000
```

Disk usage checks are sampled and may briefly overshoot the quota; this is not
a filesystem hard quota.

Each apply worker keeps its own Kafka producer/client and encoder across ranges.
The default write quota is 128 MiB per worker; four workers allow 512 MiB of
mounted data awaiting ACKs in total. Cloud storage shares one file/index backend
while retaining independent worker quotas.

All byte quotas are integers. Snapshot files live under
`<data-dir>/snapshot/<changefeed-id>/`, alongside the sorter's parent directory.
Install the matching `cse-ctl` at `/usr/local/bin/cse-ctl`, or set the absolute
server option `--snapshot-cse-binary`. `deployments/snapshot.Dockerfile` accepts
prebuilt `bin/cdc` and `bin/cse-ctl` for a runtime containing both binaries.

## Recovery and multiple CDC nodes

The first executor is the initial maintainer node. Its advertised address is
persisted, so maintainer migration does not move export work. NodeManager's
alive-node view controls relocation: the address must remain unavailable for
60 seconds. A new process at the original address reuses local files. A new
executor re-exports the same immutable snapshot; duplicate inserts are allowed.
Task leases and `APPLYING` reduce unnecessary retries; durable `APPLIED` receipts
permit chunk deletion. Failed CSE subprocesses get three local attempts, then
report an error through normal changefeed backoff and list/query output.

## Validation

```sh
go test -race -tags=intest ./pkg/snapshot/...
NEXT_GEN=1 make cdc
```

`demo.py` is the small SQL/Kafka fixture driver. Its `prepare` action creates a
backup as test setup, then performs incremental DML and DDL. `start` launches
only CDC; `create`, `wait`, and `verify` check snapshot plus incremental output.
Use `--export-workers` for CSE concurrency. `verify/main.go` identifies snapshot
rows by their commit timestamp matching the supplied immutable spec, and checks
row values, ordering and duplicate row keys without requiring extra Kafka fields.

## Monitoring

The TiCDC dashboard includes a Snapshot row with export and sink-ACK throughput,
active workers, range progress, per-worker write-memory usage, sampled artifact disk
usage, retry/failure counts, and stage and operation durations. Both throughput
series use logical KV key+value bytes. Apply counters advance on PostFlush, not
when a batch is enqueued, and count replayed writes again. Export and apply run
concurrently, so their wall-clock durations must not be added.

`ticdc_snapshot_cse_cpu_seconds_total` accounts for completed subprocesses' user
and system CPU time. `last_child_accounting_peak_rss_bytes` in
`ticdc_snapshot_resource` and `peak_rss_bytes` in `worker-stats.json` report the
last completed child's `wait4` resource-accounting high-water mark. On Linux,
this can include parent RSS inherited before exec; it does not measure CSE's
runtime RSS. Use live process sampling for CDC/CSE CPU and RSS. Artifact disk
usage is sampled while CSE commands run and retains its last sample afterward.
