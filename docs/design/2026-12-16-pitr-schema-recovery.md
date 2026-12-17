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

SchemaStore reads the previous schema at R − 1 from local version history.
It matches tables by both name and ID. For example, if the ID of `shop.late`
changes from 20 to 30, a lookup by the new ID returns only 30. SchemaStore
also looks up the previous table by database ID and table name. It includes
ID 20 in the previous catalog so the scheduler can remove it.

A single Pebble record stores the previous catalog (`CatalogBefore`), the new
catalog (`Catalog`), and the flag that allows tables to join replication
(`CatalogAdmission`). A global refresh uses one record for all affected
databases. After flushing the record, SchemaStore updates the in-memory
database, table, and partition mappings and the DDL history. It then advances
the schema `resolvedTs`.

A physical table ID can reappear after a drop. If BR restores ID 20 at 110
after a drop at 100, version history preserves the gap. A lookup at 99 returns
the old schema, a lookup at 105 reports a dropped table, and a lookup at 110
returns the restored schema. The same rules apply when SchemaStore rebuilds
version history from disk.

### Recovering missing metadata for regular DDL

If a DDL event committed at T lacks database or table metadata, SchemaStore
can load the missing schema from a snapshot at T − 1 and then apply the DDL
once. The snapshot must be newer than the published schema `resolvedTs`.
For a table missing from the local catalog, each physical ID must already
have DDL history or a registered version store.

SchemaStore sets `CatalogAdmission=false` on these records. They repair the
history of objects TiCDC already tracks. The upstream refresh marker determines
when a new table joins replication.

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
barrier information.

A Dispatcher that continues replication, such as the one for partition 22,
fetches only its own table metadata. The refresh arrives in order through the
DDL channel. EventCollector updates its local cache and uses the new schema
to decode subsequent row events. SchemaStore releases the index when it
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

During bootstrap, the Maintainer replays table additions to recover the
earliest start timestamp for each missing span. Later refreshes of the same
physical ID can update the schema while preserving that start timestamp.

## Replicating BR Repair DDL

### Handling snapshot creation and index repairs

The downstream cluster already has the restored baseline. Snapshot
`CREATE DATABASE` and `CREATE TABLE` statements marked with `/*from(br)*/` update only
TiCDC metadata. For a batch of table creations, every statement must carry
the marker. TiCDC applies the changefeed's usual rules to DDL that repairs
indexes, primary keys, and foreign keys. The system database filter also
covers BR's `__tidb_br_temporary_` prefix.

### Handling a temporary loss of the replication key

Suppose `late` has a nonclustered primary key and one non-unique secondary
index. BR drops the primary key, rebuilds the secondary index, and restores
the primary key. By default, a table needs a primary key or a unique key
whose columns are all non-nullable. Dropping the primary key temporarily
makes `late` ineligible for replication.

| Operation | Default behavior |
| --- | --- |
| Drop the last replication key | Apply the original `ALTER`, record the schemas before and after the change, and remove the table Dispatcher |
| Drop or add a secondary index, or repair a foreign key | The Table Trigger checks schema history and filters, then forwards repairs the downstream can apply |
| Restore a replication key | The Table Trigger applies the DDL and schedules a Dispatcher from the timestamp when the table regains eligibility |

The default rules filter out regular DML while the table lacks a replication
key. Applications should resume writes once BR succeeds and the table regains
eligibility. With `force-replicate` enabled, the existing Dispatcher continues
replicating the table.

### Checking which columns exist downstream

Under the default rules, the table Dispatcher has already stopped. The Table
Trigger handles repairs during this interval. The
[selection logic](../../logservice/schemastore/keyless_ddl.go) considers
statements containing only index or foreign key operations. It uses each
changefeed's filters to infer the downstream schema.

Suppose the unique index `uk` is the last replication key on `late`. The
upstream executes `DROP INDEX uk, ADD COLUMN b INT` followed by
`ADD INDEX idx_b(b)`. The Table Trigger evaluates the first `ALTER` against
the changefeed's filters using the schema that preceded it. A changefeed that
forwarded the first `ALTER` checks the resulting schema, finds `b`, and can
forward the index creation. A changefeed that filtered out the first `ALTER`
checks the earlier schema, finds no `b`, and skips the index creation.

TiCDC looks up each referenced column by name and compares its ID, type,
and generated column expression. If the upstream drops `b` and creates another
column named `b` while the table lacks a replication key, the new column ID
distinguishes the two.

### Finding the schema at the time of key loss

SchemaStore records changes to replication keys by table ID and timestamp.
If a new capture lacks local history, a changefeed queries upstream DDL
history only when it selects the table and needs to evaluate a repair.

The [history lookup](../../logservice/schemastore/keyless_history.go) scans
backward from a snapshot just before the repair DDL committed. It reads 16
jobs per batch, scans at most 16,384 jobs, and retains up to 16 MiB of encoded
data for relevant jobs. A create, restore, or truncate operation marks the
start of the current table's lifetime and ends the search.

### Verifying that a multi-clause DDL statement completed

Under the default rules, multi-clause `ALTER` statements that change a
replication key or repair a table while it lacks a key carry the
`RequireAllDDLChanges` flag. During replay, the MySQL sink may receive an
otherwise ignorable error, such as a missing index or a duplicate column.
The [completion check](../../pkg/sink/mysql/ddl_repair_completion.go) reads
`SHOW CREATE TABLE` and verifies the final schema required by each clause.

For example, `DROP INDEX uk, ADD COLUMN b INT NOT NULL DEFAULT 7 AFTER id`
requires that `uk` be absent and that `b` immediately follow `id` with the
specified type, nullability, and default. The check treats integer defaults
`7` and `'7'` as equivalent. If only the index drop succeeded, the sink
reports a non-retryable error.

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
| History is insufficient to determine whether to forward a repair | Return an error event to the changefeed that needs the repair. Keep the returned watermark at the last successful event. |

On restart, SchemaStore rebuilds the catalog from an upstream KV snapshot at
the GC safepoint and replays later events in commit order. Separately stored
replication key history identifies key changes that predate the snapshot.
If the process exits after flushing a refresh record but before updating
in-memory state, the rebuild determines which tables to schedule again.

## Compatibility

The feature uses existing changefeed settings. Before starting PiTR, prepare
the downstream schema, data, and foreign key dependencies to match the upstream
restore target. Keep enough upstream history to cover scheduling delays.

Scheduling messages carry the restore flag in `heartbeatpb.Table.Restored`.
Redo logs preserve `RequireAllDDLChanges`. We recommend upgrading all replication
components before running PiTR. TiDB and BR must both be at version 8.5 or later.

## Test Coverage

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
- [Repair history tests](../../logservice/schemastore/keyless_ddl_test.go)
  cover new captures, filters, and history lookup limits.
  [MySQL replay tests](../../pkg/sink/mysql/ddl_repair_completion_test.go)
  check multi-clause `ALTER` completion against the resulting table definition.
- The [PiTR integration test](../../tests/integration_tests/pitr_restore/README.md)
  injects two snapshot read failures and pauses TiCDC after the refresh
  record reaches disk. Once BR finishes, the test inserts, updates, and
  deletes rows with independently verifiable results. It then kills and
  restarts TiCDC and checks the restored data, indexes, foreign keys, and
  replication progress on unaffected tables.
  The [replication key history test](../../tests/integration_tests/pitr_restore/keyless_history.sh)
  restarts TiCDC with an empty data directory to verify upstream DDL history
  lookup and failure isolation between changefeeds.
