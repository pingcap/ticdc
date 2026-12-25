# Schema Recovery and Incremental Replication After PiTR

## Motivation

A changefeed can remain active while BR performs point-in-time recovery (PiTR)
on the upstream cluster. Suppose a full backup contains only `parent`. During
the log backup period, an application creates `late` and adds an index to it.
When BR restores the logs, it writes the metadata for `late` directly to TiKV.
TiCDC can receive the DDL that repairs the index before SchemaStore knows about
the table. This ordering caused the panic in [issue #7006](https://github.com/pingcap/ticdc/issues/7006).

Recovering the schema when the repair DDL arrives still leaves a gap. If TiCDC
starts reading changes to `late` at the first subsequent DDL, it can miss writes
between the end of the restore and that DDL.

## When a table joins replication

BR's restore target determines which data the user must prepare downstream.
TiCDC uses two commit timestamps on the cluster receiving the restore.

| Timestamp | What TiCDC learns | Scheduling |
| --- | --- | --- |
| **R**, the commit of a refresh in `SchemaDiff` | The scope of a metadata change | Drain retiring spans. Admit eligible tables that remain in Normal mode. |
| **U**, the commit of a table's unlock job | The final schema of that table | Admit its eligible physical IDs from U, even if another table stays locked. |

A restore can publish many refreshes and unlock tables one at a time. For
example, an existing table enters Restore mode at 100 and unlocks at 120.

```mermaid
sequenceDiagram
    participant S as SchemaStore
    participant T as Table Trigger
    participant D as Old Dispatcher
    participant M as Maintainer
    participant N as New Dispatcher
    S->>T: R = 100, retire the old span
    S->>D: Barrier at 100
    D->>M: Flushed earlier writes, including one at 90
    T->>M: Ready to remove the span
    M->>D: Remove
    S->>T: U = 120, table becomes writable
    T->>M: Add the table from 120
    M->>T: ACK after accounting for the pending span
    M->>N: Register at 150, read commits after 120
    Note over N: Includes the first write at 121
```

## Detecting Refreshes and Recovering Schemas

### Determining the refresh timestamp

In each keyspace, the DDL Job Fetcher subscribes to the KV ranges for DDL jobs
and schema diffs. It registers all subscriptions before it starts pulling events.
The minimum `resolvedTs` across these subscriptions determines how far
SchemaStore can process events in commit order.

The [SchemaDiff parser](../../logservice/schemastore/schema_refresh_fetcher.go)
recognizes two kinds of refresh markers.

| Upstream marker | Snapshot scope |
| --- | --- |
| `ActionNone` with `RegenerateSchemaMap=true` and both schema ID and table ID set to `-1` | All user databases |
| `ActionRefreshMeta` | The table or database identified by the marker, or all user databases if the marker specifies no scope |

The refreshed schema becomes visible when the schema diff commits. The
corresponding DDL job may reach `Done` later. The fetcher converts the marker
into a DDL event, sets both its commit and finish timestamps to R, and preserves
the schema version from the diff. It queues the event alongside regular DDL
events and skips the corresponding `ActionRefreshMeta` job when it arrives.

### Reading and persisting the snapshot at R

[SchemaStore](../../logservice/schemastore/catalog_refresh.go) opens an upstream
snapshot at R. A database marker reads only DBInfo. If the database is
gone, SchemaStore retires all its local tables. An existing database keeps
its local table membership until BR publishes the individual table markers.
A table marker reads that table by ID. Only a global marker lists every
user table.

SchemaStore compares the reported scope with its local history at R − 1.
If the destination appears first, the comparison includes local owners
displaced by the incoming physical IDs or reused name. A missing ID in a
source refresh can retire its dispatcher without searching other databases
in TiKV. A destination refresh can later admit that ID again.

This is safe only while the table cannot receive business writes. The old
dispatcher must flush earlier writes at the removal barrier. The replacement
must start no later than the first point at which the table can accept
writes. A partial restore uses TiDB's Restore mode to enforce this condition.
Full restores require write isolation from the operator.

BR unlocks tables individually. SchemaStore records a protected table's
definition for later DDLs but excludes it from live scheduling and bootstrap
snapshots. An existing span drains at R before removal. A protected CREATE
or another refresh cannot start a replacement while the table remains locked.

The Done job at U supplies the final definition. This also covers a missing
table after BR rewrote earlier metadata on retry. If BR unlocks one table
and fails on the next, the first table can already replicate. Returning
from Import mode on an existing table does not trigger this path. Log-only
tables that stay in Normal mode rely on R.

A single Pebble record holds the previous membership (`CatalogBefore`) and
the new definitions (`Catalog`). SchemaStore reads the old names, physical
IDs, restore mode and key eligibility from the same metadata that ordinary
DDLs maintain. It keeps complete historical definitions in the versioned
table store for decoding earlier writes. Scoped refreshes build reverse
lookups for table names and partition owners on demand. Ordinary DDL and
refreshes maintain these lookups together with the current bindings. A
restart rebuilds them from the replayed catalog on first use.

SchemaStore updates DDL history, registered table versions and current
mappings before advancing the schema `resolvedTs`. Bootstrap replays the
same DDL handlers once in commit order to rebuild table membership and
splitting eligibility. Repeating a refresh with unchanged membership
produces no new admission.

A physical table ID can reappear after a drop. If BR restores ID 20 at 110
after a drop at 100, version history preserves the gap. A lookup at 99 returns
the old schema, a lookup at 105 reports a dropped table, and a lookup at 110
returns the restored schema. The same rules apply when SchemaStore rebuilds
version history from disk.

If a regular DDL requires a database or table missing from the local catalog,
SchemaStore reports an error and stops before advancing the schema `resolvedTs`
past that DDL. A later DDL cannot establish when a restored table first became
visible or which earlier writes to replicate.

## Adding Restored Tables to a Changefeed

### Computing scheduling changes by physical table ID

Changefeeds can have different filters and eligibility rules. For each Table
Trigger, SchemaStore applies the changefeed's rules to both catalogs in the
same refresh record and compares the resulting sets of physical IDs. It uses
partition IDs for partitioned tables and tracks table name changes separately.

| Change at refresh or unlock | Scheduling action |
| --- | --- |
| A table enters Restore mode | Drain any existing span and defer admission until its unlock |
| A physical ID becomes eligible for replication | Set `Restored=true` and use U for a protected table or R for a table that remains writable |
| The physical ID, database, and eligibility stay the same | Keep the Dispatcher and apply the schema update in order |
| A physical ID disappears or loses eligibility | Wait at the DDL barrier for earlier writes to finish, then remove the span |
| A physical ID moves between databases and remains eligible | Update the database that owns the span at the barrier |
| A table keeps its name but changes physical ID | Remove the old ID and apply the admission rule to the new ID |

For example, a partition change from {21, 22} to {22, 23} on a table in
Normal mode records R for the Table Trigger and all three physical IDs.
Dispatcher 21 drains and exits at the barrier. Partition 22 keeps its
progress and receives the new schema. Partition 23 starts at R.

[SchemaStore](../../logservice/schemastore/catalog_refresh.go) shares a
single physical ID index for multi-table or partitioned refreshes. It caches one
filter's scheduling decisions. Each participant gets a private copy of the
barrier. A continuing Dispatcher receives only its own schema update.
Single-table events without partitions use the decoded record directly.

### Protecting the checkpoint

The same rules apply at R and U. In the example above, a checkpoint of
130 before registration could skip the write committed at 121.

1. An addition without a barrier caps the Table Trigger checkpoint at one
   less than the earliest unacknowledged start timestamp. Removals wait for
   the Table Trigger and all retiring Dispatchers at the same barrier.
2. The [Maintainer](../../maintainer/maintainer.go) accounts for the pending
   span's start timestamp before sending an ACK. Add requests, retransmissions
   and checkpoint publication share a lock so a concurrent calculation cannot
   miss both the request and the span.
3. The [Span Controller](../../maintainer/span/span_controller.go) rejects
   a restored start timestamp behind the committed checkpoint. Registration
   also checks the upstream GC safepoint. EventService reports missing history
   to the local EventCollector before the handshake.

Refreshes carry `NotSync` so the sink skips SQL. When MySQL DDL timestamps
are enabled, the writer records the Table Trigger and newly added physical
IDs together in `ddl_ts_v1`. This preserves the original admission even if a
later filter matches both sides of a rename. Snapshot replay also derives
start timestamps for missing spans. Live spans retain their own progress.

## Handling BR Repair DDL

The downstream must already have the indexes and constraints of the restore
target. BR rebuilds physical indexes on the upstream and temporarily removes
dependent foreign keys. Replaying those operations downstream can rebuild
large indexes unnecessarily and temporarily remove constraints.

BR prefixes the SQL executed by `RepairIngestIndex` with
`/*br:repair-index*/`, including retries from checkpoint. The
[SchemaStore classifier](../../logservice/schemastore/snapshot_ddl.go)
checks the leading marker in the original job query and limits it to
these single-action jobs:

- Add or drop an index, including a unique index.
- Add or drop a nonclustered primary key.
- Add or drop a foreign key.

Snapshot CREATE jobs retain their separate `/*from(br)*/` marker. SchemaStore
persists the metadata-only decision for replay. A retry can retain the
entire batch SQL even when TiDB omits existing tables from the job. For
a fully marked batch, match the newly created tables by name in their
original order. Ignore views and sequences in this batch. Neither has physical rows to schedule.
Protected tables need only their metadata until U. On writable tables a repair can remove and readmit a table when its
last replication key disappears and returns. The resulting
events carry `NotSync` so the sink skips the SQL. The existing system
database filter covers the `__tidb_br_temporary_` prefix.

Outside Restore mode, unmarked jobs follow ordinary changefeed rules. BR versions that do not
emit the repair marker cannot request this behavior. The marker is a
reserved convention in this prototype. A client that supplies the exact
same prefix on matching SQL can also trigger it. Production deployments
must reserve the marker for BR or use trusted job metadata.

## Failure Handling and Restart

Changefeeds in the same keyspace share a schema `resolvedTs`. Suppose GC has
removed the snapshot needed for `shop.late` at 100, and `other.orders` gains
a column at 120. A failed refresh can hide a rename, so the old table name
cannot identify every affected changefeed. SchemaStore
[records the known database and failure timestamp](../../logservice/schemastore/schema_error.go)
and continues processing the DDL at 120.

When a Table Trigger reads events, SchemaStore matches the failure scope
against the changefeed's filters. A changefeed that replicates only `other.*`
can receive the new column definition and advance its checkpoint. Existing
Dispatchers also check for failures when reading table-level DDL state.
Partitions use their parent table's ID. Even if the shared schema `resolvedTs`
has passed 100, the Dispatcher for `shop.late` receives an error before it
can use the stale schema.

| Failure | Response |
| --- | --- |
| An upstream snapshot read fails temporarily | Requeue the failed event and all later events. Keep the schema `resolvedTs` before the failure while retrying. |
| A refresh fails permanently for a known database | Stop changefeeds that include that database. Changefeeds that exclude it can continue. |
| The scope is unknown, or a later DDL spans the failed scope and cannot be split | Stop schema processing for the keyspace and report the error without further retries. |
| GC has removed the history required by a registration request | Return the failure to the requesting Dispatcher. Other changefeeds retain their own progress on the table. |

On restart, SchemaStore rebuilds the catalog from an upstream KV snapshot at
the GC safepoint and replays later events in commit order.
Production startup discards the previous local directory. For this reason,
forcing a Pebble flush for every marker adds latency without changing cold
recovery. On local replay, an existing record ahead of the applied history
must still update memory. A repeated record in the history is skipped.

Keep the bootstrap GC snapshot outside the interval from BR’s first
metadata write W through the instant before publication R. The unlock job
can repair an incomplete refresh only for the table it releases. A path
without a per-table unlock still needs complete refresh coverage and a
stable final snapshot before writes resume. Replaying an unchanged refresh
must preserve the last admission after the final removal.

## Compatibility

**TiDB/BR v7.5 PiTR is unsupported for an active changefeed.** BR v7.5
publishes the global schema refresh, but its index repair SQL lacks the
`/*br:repair-index*/` marker. TiCDC handles those statements as ordinary DDL
and may replay them on the prepared downstream.

The feature uses existing changefeed settings. Before starting PiTR, prepare
the downstream schema, data, and foreign key dependencies to match the upstream
restore target. Keep enough upstream history to cover scheduling delays.

Scheduling messages carry the restore flag in `heartbeatpb.Table.Restored`.
Use a marker-aware BR and TiCDC together for this workflow.

## Test Coverage

- [Ownership invariants](../../logservice/schemastore/catalog_invariants_test.go)
  replay scheduling across marker permutations, filters, retries and cold
  restarts. They verify the prior and final schemas and partial unlocks.
- [Barrier ordering](../../maintainer/barrier_test.go) and
  [row scans](../../pkg/eventservice/event_scanner_test.go) exercise delayed
  removal, admission retries and writes on both sides of the protected gap.
- [Catalog recovery and replay tests](../../logservice/schemastore/catalog_reconcile_test.go)
  cover table replacement under the same name, partition changes, moves
  between databases, and filtering.
  [Version history tests](../../logservice/schemastore/catalog_refresh_test.go)
  cover restoring a dropped ID and checking the GC safepoint.
- [Scheduling and checkpoint tests](../../maintainer/maintainer_test.go)
  introduce a table addition during checkpoint sampling and verify that the
  Maintainer serializes both operations.
  [Failure isolation tests](../../logservice/schemastore/catalog_scope_test.go)
  verify that an unrelated database receives DDL after the failure.
- [Marker tests](../../logservice/schemastore/snapshot_ddl_test.go)
  check action filtering, disk replay, and scheduling with and without
  `force-replicate`.
- The [PiTR integration test](../../tests/integration_tests/pitr_restore/README.md)
  injects two snapshot read failures and pauses TiCDC after the refresh
  record enters Pebble but before memory is updated. Once BR finishes, the
  test inserts, updates, and deletes rows with independently verifiable
  results. It then kills and restarts TiCDC and checks the restored data, indexes, foreign keys, and
  replication progress on unaffected tables.
  It also checks that a marked repair preserves the downstream index ID
  and ordinary index changes still replicate.
