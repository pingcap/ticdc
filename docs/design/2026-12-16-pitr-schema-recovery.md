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

[PR #7036](https://github.com/pingcap/ticdc/pull/7036) uses **R**, the commit
timestamp of the transaction that publishes BR's metadata refresh in a
`SchemaDiff`. SchemaStore reads the schema at R. The Maintainer sets R as the
start timestamp for each physical table that joins replication. Given a matching
downstream baseline, TiCDC replicates changes committed after R.

The user selects a restore target that determines which data BR recovers from
backup. R belongs to the upstream cluster where BR runs the restore. It tells
TiCDC where to start reading new writes on that cluster.

Suppose the changefeed replicates `parent` and `old` before the refresh. In the
snapshot at R, `old` is gone and `late` has appeared. The diagram shows how a
single refresh removes `old` from replication and starts `late` at R. Replication
of `parent` continues from its existing checkpoint without joining the DDL barrier.

```mermaid
sequenceDiagram
    participant S as SchemaStore
    participant T as Table Trigger
    participant O as Dispatcher for old
    participant M as Maintainer
    participant L as Dispatcher for late
    Note over S,L: Before the refresh, the changefeed replicates parent and old
    S->>S: Read the snapshot at R<br/>and compare catalogs
    par Table Trigger reaches the DDL barrier at R
        S->>T: Add late and remove old
        T->>M: Report scheduling changes and wait
    and Dispatcher for old reaches the same barrier
        S->>O: Remove old from replication
        O->>O: Finish writes committed before R
        O->>M: Report arrival at R
    end
    M->>T: Both participants are ready. Process the refresh
    T-->>M: Refresh complete. Skipped downstream SQL
    M->>M: Remove old and register R<br/>as the start timestamp for late
    M->>L: Start reading late at R
    L->>L: Replicate writes committed after R
    Note over S,L: After the refresh, the changefeed replicates parent and late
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

Suppose the refresh for `late` commits at 100 and the index repair commits at
110. The DDL job subscription has reached 120, but the schema diff subscription
has reached only 95. The repair stays in the queue. Once both subscriptions
have reached 110, SchemaStore loads the schema at 100 and then applies the
index change at 110. Schema version breaks ties between events with the same
commit timestamp.

### Reading and persisting the snapshot at R

[SchemaStore](../../logservice/schemastore/catalog_refresh.go) opens an upstream
snapshot at R. It looks up a single table by ID, lists tables in one database
for a database refresh, or scans all user databases for a global refresh.
A table refresh may repeat a change already covered by a database refresh.
SchemaStore recognizes the duplicate using the database ID, database name,
and a fingerprint of the table definition. It keeps the original start
timestamp. Regular DDL invalidates these fingerprints.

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

BR unlocks tables individually. The commit U of a successful transition
to Normal contains the final table definition in the Done job. A checkpoint
retry can overwrite earlier raw metadata while TiCDC is catching up. If the
table was missing or still in Restore mode, SchemaStore uses that definition
to refresh it at U without waiting for another BR attempt. This also covers
a crash after one table was unlocked while the others were still protected.
An existing table returning from Import mode is left alone. Tables that stay
in Normal mode during log-only replay use the refresh at R.

A single Pebble record stores the previous catalog (`CatalogBefore`) and the
new catalog (`Catalog`) for all databases in the refresh scope.
After flushing the record, SchemaStore updates the in-memory
database, table, and partition mappings and the DDL history. It then advances
the schema `resolvedTs`.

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

| Change at R | Scheduling action |
| --- | --- |
| A physical ID becomes eligible for replication | Include it in `NeedAddedTables` with `Restored=true` and start timestamp R |
| The physical ID, database, and eligibility stay the same | Keep the Dispatcher and apply the schema update in order |
| A physical ID disappears or loses eligibility | Wait at the DDL barrier for earlier writes to finish, then remove the span |
| A physical ID moves between databases and remains eligible | Update the database that owns the span at the barrier |
| A table keeps its name but changes physical ID | Remove the old ID and schedule the new ID from R |

Suppose `late` has partitions 21 and 22 before the refresh and partitions 22
and 23 afterward. SchemaStore records R in the DDL history of the Table Trigger
and all three partitions. This lets partition 21 receive the refresh even
though it has disappeared from the snapshot. Its Dispatcher joins the Table
Trigger at the barrier and exits replication after earlier writes finish.
Partition 22 retains its progress, and partition 23 starts at R. The table
name `late` stays in the changefeed.

### Delivering schemas to Dispatchers

A global refresh can cover thousands of tables.
[SchemaStore](../../logservice/schemastore/catalog_refresh.go) builds one shared
index per refresh record. The index maps physical IDs to table definitions
before and after the refresh. The Table Trigger reads the full catalog.
Dispatchers involved in removals or moves between databases receive the full
barrier information. The index caches one filter’s scheduling decisions and
copies the mutable fields for each Dispatcher.

A Dispatcher that continues replication, such as the one for partition 22,
fetches only its own table metadata. The refresh arrives in order through the
DDL channel. EventCollector updates its local cache and uses the new schema
to decode subsequent row events. An exchange can move a partition ID to a
standalone table. Its Dispatcher stays live and receives the new owner's
schema. A new Dispatcher starts at R and reads events strictly after R, so
it skips its own refresh. SchemaStore releases the index when it
garbage-collects the corresponding DDL history.

### Protecting the checkpoint during scheduling

In the diagram, suppose R is 100. After BR finishes, the application writes
a row at 105. The Dispatcher for `late` registers at 120. Starting at 100 lets
it read the write at 105. The Table Trigger and Maintainer keep the checkpoint
from advancing past R until the calculation accounts for the new table.

The `NotSync` flag tells the sink to skip downstream SQL for the refresh.
The Table Trigger still reports scheduling changes. In the diagram, the
Maintainer waits for both the Dispatcher for `old` and the Table Trigger to
reach R, then handles the removal and addition at the same barrier.

When a refresh only adds tables, the Table Trigger can send the request
directly. It records R before sending the request. If several additions await
acknowledgment, the earliest pending R caps its checkpoint at R − 1.

The [Maintainer](../../maintainer/maintainer.go) includes the start timestamp
of the pending span in the checkpoint calculation before acknowledging the
request. The acknowledgment lets the Table Trigger lift that restriction
even while the new Dispatcher is starting. Once the Dispatcher reports
progress, the Maintainer uses it to advance the checkpoint.

The Maintainer needs a consistent view of scheduling state throughout each
checkpoint calculation. For example, it could read the old span list, process
an addition and clear the pending event, then read the barrier state. Both
observations would miss the new table. The Maintainer uses the same lock for
add requests, retransmissions, and checkpoint sampling and publication.

### Validating the start timestamp and rebuilding scheduling state

When creating a Dispatcher, the scheduler normally takes the later of the
requested start timestamp and the committed checkpoint. A committed checkpoint
of 108 would skip the write at 105. The
[Span Controller](../../maintainer/span/span_controller.go) therefore checks R
when adding a table marked `Restored`. If R precedes the committed checkpoint,
the changefeed fails.

Registration at R also checks the upstream GC safepoint. If R precedes the
safepoint, EventService sends the error to the local EventCollector before the
registration handshake. The Dispatcher reports the failure to the Maintainer.
This path works even when the Table Trigger and the new Dispatcher run on
different captures.

A `NotSync` refresh skips the user DDL. When the refresh adds tables and
MySQL DDL timestamps are enabled, the writer records the Table Trigger and
the added physical IDs together in `ddl_ts_v1`. Existing spans keep their
own progress. Recording the admission while the original filter is active
matters when a restore renames a table into the changefeed. After a filter
change, both names may match and the snapshot alone cannot tell when the
table joined.

SchemaStore also derives admission timestamps during snapshot replay.
The Maintainer uses these for missing spans and preserves live spans.
For example, if the checkpoint is 90 and the table joined at 100, MySQL
recovery starts the table at 100 even if the new filter caused the
Maintainer to request 90. This includes the write at 105.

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
persists the metadata-only decision for replay. It applies the upstream
schema and normal scheduling rules, including removal and readmission of
a table when its last replication key disappears and returns. The resulting
events carry `NotSync` so the sink skips the SQL. The existing system
database filter covers the `__tidb_br_temporary_` prefix.

Unmarked jobs follow ordinary changefeed rules. BR versions that do not
emit the repair marker cannot request this behavior. The marker is a
reserved convention in this prototype. A client that supplies the exact
same prefix on matching SQL can also trigger it. Production deployments
must reserve the marker for BR or use trusted job metadata.

## Failure Handling and Restart

Changefeeds in the same keyspace share a schema `resolvedTs`. Suppose GC has
removed the snapshot needed for `shop.late` at 100, and `other.orders` gains
a column at 120. When SchemaStore can identify the affected table, it
[records the table and failure timestamp](../../logservice/schemastore/schema_error.go)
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
| A refresh fails permanently for a known table or database | Record the scope and prevent affected tables from reading stale schemas. Other changefeeds continue processing DDL and DML. |
| The scope is unknown, or a later DDL spans the failed scope and cannot be split | Stop schema processing for the keyspace and report the error without further retries. |
| GC has removed the history required by a registration request | Return the failure to the requesting Dispatcher. Other changefeeds retain their own progress on the table. |

On restart, SchemaStore rebuilds the catalog from an upstream KV snapshot at
the GC safepoint and replays later events in commit order.
If the process exits after flushing a refresh record but before updating
in-memory state, the rebuild determines which tables to schedule again.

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
  record reaches disk. Once BR finishes, the test inserts, updates, and
  deletes rows with independently verifiable results. It then kills and
  restarts TiCDC and checks the restored data, indexes, foreign keys, and
  replication progress on unaffected tables.
  It also checks that a marked repair preserves the downstream index ID
  and ordinary index changes still replicate.
