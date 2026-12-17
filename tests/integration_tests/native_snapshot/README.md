# Native snapshot bootstrap

Snapshot execution lives in `pkg/snapshot`. The maintainer waits for snapshot
completion before bootstrapping incremental dispatcher managers. The executor
owns a separate instance of the existing sink; no standalone provider runs.
Schema is frozen directly from upstream metadata at the backup timestamp.

TiDB targets receive database and table definitions before data. Kafka and
cloud storage receive rows without initial schema events.
Snapshot rows use the ordinary insert envelope. Delivery is at least once:
recovery can repeat rows. Completion requires every range's sink flush callbacks,
followed by closing the snapshot sink and persisting `SNAPSHOT_COMMITTED`.

The SQL target must be TiDB with writable, initially absent target tables.
Keep these names exclusive to this changefeed. On resume, CDC checks the
downstream table IDs against its saved creation receipts. If DDL succeeded
but the executor lost its receipt before saving it, the next CREATE stops
on the existing table. Inspect that table before restarting with a clean target.

Kafka Simple Protocol requires schema announcements and is unsupported for
snapshot bootstrap. Target-name routing, transaction start timestamp filters
and SQL dry runs are also unsupported.

## Existing backup and configuration

Cloud must create the backup beforehand. Its timestamp must match the
changefeed's `start-ts`. Supply the native NG cluster backup metadata URI, including the
DFS prefix and backup name. With `backup-digest` omitted, CDC runs
`cse-ctl snapshot prepare` for the changefeed keyspace before planning or
target DDL. The backup timestamp must match and the keyspace must be enabled
with its original ID. Keep the backup metadata, SSTs and archived WAL available.
This input is a native NG cluster backup, not a classic BR backup directory.

Preparation writes the packed manifest and newly generated files locally.
The backup bucket only needs read access. Restart on the same executor reuses
the saved preparation. Relocation repeats the pack and checks the original
manifest digest. For an existing packed manifest, set `backup-uri` to that
manifest and supply its SHA-256 in `backup-digest` to skip preparation.
The exporter needs the corresponding object storage credentials in its environment.
Do not embed credentials in URLs used in examples or operational output.

```toml
[snapshot]
backup-uri = "s3://bucket/prefix/backup/20261130/025415.meta?endpoint=http://object-storage:9000&region=local"
export-workers = 1
# Per CSE subprocess: SST file contents cached in memory, not total process RSS.
read-memory-quota-per-process = 536870912
apply-workers = 4
# Mounted rows awaiting sink ACKs, per apply worker.
# Input chunks and the sink's internal buffers are additional memory.
write-memory-quota-per-worker = 134217728 # 128 MiB per apply worker
# Entire per-changefeed snapshot directory, including local pack and export attempts.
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
# Set RUN to the fresh fixture directory used with --root.
mkdir -p "${RUN:?set RUN to a fresh fixture directory}/bin"
cp bin/cdc "$RUN/bin/cdc"
go build -o "$RUN/bin/snapshot-verify" ./tests/integration_tests/native_snapshot/verify
```

`demo.py` is the small SQL/Kafka fixture driver. Its `prepare` action creates a
backup as test setup, then performs incremental DML and DDL. `start` launches
only CDC; `create`, `wait`, and `verify` check snapshot plus incremental output.
Pass the same `--database` to `demo.py` and `live.py`. Only `snapshot_demo`
can be dropped with `--reset-fixture`. Ensure the backup timestamp remains
above the GC safe point until changefeed creation. The fixture leaves cluster
GC settings unchanged.

Upgrade all captures before enabling snapshots. Older captures cannot answer
snapshot control messages. A registered executor retains ownership even if
its message channel is unreachable. Relocation starts only after it leaves
the node manager's live set.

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
