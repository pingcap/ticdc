# Bootstrap a changefeed from an NG Packed Backup

A single changefeed loads existing rows and then follows live writes. For
example, a search index created at 10:10 can load a 10:00 backup and then
receive a payment update committed at 10:03.

## Create the changefeed

Use an existing, immutable, keyspace-specific Packed Backup on S3 from
the same upstream. The keyspace must still be enabled with its original ID.
Keep the upstream online for schema metadata and incremental history. The
backup timestamp must be newer than the GC safe point at creation. Retain
the manifest and all referenced files in the same bucket throughout
initialization and retries. Never overwrite or repoint the manifest.

Install NG TiCDC and the stock `cse-ctl` with `packed-backup-dumper` on
each capture. The default path is `/usr/local/bin/cse-ctl`. Override it with
`--snapshot-cse-binary`. Both processes need read access to the backup.
Configure `DFS_S3_REGION` and, for an S3-compatible service, `DFS_S3_ENDPOINT`
on the server. Keep credentials and query parameters out of the URI.
`deployments/snapshot.Dockerfile` checks for the dumper command.

`POST /api/v2/changefeeds?keyspace=shop-prod`.

```json
{
  "changefeed_id": "orders-search",
  "sink_uri": "kafka://broker:9092/orders?protocol=canal-json&enable-tidb-extension=true",
  "replica_config": {
    "filter": { "rules": ["shop.orders"] },
    "snapshot": {
      "backup-uri": "s3://example-bucket/cluster-a/packed_backup/shop/100000.packed.meta"
    }
  }
}
```

TiCDC reads the packed manifest at creation, checks the cluster and keyspace
IDs, and uses the backup timestamp B as the start TSO. If supplied, `start_ts`
must equal B. Native cluster manifests and Classic BR directories are unsupported.

## Execution and recovery

```mermaid
sequenceDiagram
    participant U as User
    participant C as TiCDC
    participant D as cse-ctl
    participant S as Sink
    U->>C: Create changefeed with a backup URI
    C->>C: Read packed metadata and validate cluster, keyspace and B
    C->>C: Check GC, protect history and freeze schema at B
    C->>D: Serve ranges over HTTP/2 on a private Unix socket
    D-->>C: Stream visible record KVs at B
    C->>S: Send initial schema where supported and insert rows
    S-->>C: Acknowledge every range
    C->>C: Drain and persist SNAPSHOT_COMMITTED
    C->>S: Replicate changes with commit TSO greater than B
```

Each snapshot runs on its maintainer's node with a dedicated dumper.
The reader streams into the sink workers. A range becomes durable after
its sink callbacks complete. A retry on the same disk can reuse the plan
and range receipts. Losing the disk or moving to a new node
can cause a full replay. Consumers must tolerate duplicates. Upgrade all
captures together before enabling the feature.

TiDB requires exclusive, initially absent tables. CDC creates the schema
and records target table IDs. An ambiguous CREATE without a saved receipt
requires manual inspection. Initial DDL uses the schema at B and does not
copy masking policies. Canal-JSON Kafka publishes initial table DDLs at B−1
using the same DDL dispatch rule as incremental replication. By default they
go to partition 0. Set `ddl-dispatch-rule` to `partition-all` to broadcast
them. Storage publishes database and table definitions. Kafka Open Protocol
sends snapshot rows without these initial DDLs.

During bootstrap TiCDC rejects Kafka Simple Protocol, target-name routing,
transaction start timestamp filters and SQL dry runs. The `/synced` endpoint
reports `false` until the snapshot commits. After commit, normal incremental
configuration and lag checks apply.

## Tuning and monitoring

`apply-workers` defaults to 4. By default, `export-workers` follows it.
The smaller value limits concurrent scans. One dumper shares the
`read-memory-quota-per-process` SST budget across all scans (512 MiB by
default). Adjust it for the data layout and concurrency. Each apply worker
has a separate 128 MiB `write-memory-quota-per-worker` for mounted batches
awaiting confirmation. Process RSS also includes transport and sink buffers.
The sampled `disk-quota` defaults to 200 GB per feed for local
metadata under `<data-dir>/snapshot/<changefeed-id>/`.

Dashboard export counters advance when a scan completes. Apply counters
advance on sink acknowledgement. Both use logical key and value bytes and
count replayed work. Export time includes sink backpressure. The two stages
overlap. Their durations cannot be added. CSE CPU and peak RSS accounting
are collected on child exit. On Linux the latter can include inherited RSS.

## Fixture

```sh
go test -race -tags=intest,nextgen ./pkg/snapshot/...
NEXT_GEN=1 make cdc
mkdir -p "${RUN:?set RUN to a fresh fixture directory}/bin"
cp bin/cdc "$RUN/bin/cdc"
go build -o "$RUN/bin/snapshot-verify" ./tests/integration_tests/native_snapshot/verify
```

Use `demo.py` with the same `--root` for `prepare`, `start`, `create`, `wait`,
`verify` and `stop`. The fixture creates and packs a backup before submitting the changefeed.
Supply `--cse-config` for the fixture's backup service.
Use the same broker, database, topic and changefeed name with `live.py`.
The fixture uses Open Protocol and leaves upstream GC settings unchanged.
