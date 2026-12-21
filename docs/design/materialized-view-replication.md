# Replicating TiDB materialized views to Kafka

[Tracking issue #6649](https://github.com/pingcap/ticdc/issues/6649)

## Problem

A TiDB materialized view (MV) stores the result of a query in a physical
table. A changefeed follows physical table IDs. If the schema store skips
an MV creation job, the changefeed can keep advancing its checkpoint while
missing every change to the MV. The same failure can occur when a refresh
keeps the SQL name but replaces the physical table.

## What a changefeed delivers

TiDB owns the MV definition and refresh schedule. Kafka receives ordinary
table events for an MV that matches the changefeed's table filter. The MV
needs a primary key or a unique key on non-null columns unless
`force-replicate` is enabled. Other sinks, including redo, advance their
checkpoints without writing MV events.

| TiDB operation | Kafka output |
| --- | --- |
| `CREATE MATERIALIZED VIEW` | `CREATE TABLE` for the result schema, without the initial rows |
| `REFRESH MATERIALIZED VIEW ... FAST` | Row changes on the active physical table |
| `REFRESH MATERIALIZED VIEW ... COMPLETE OUT OF PLACE` | No cutover DDL or rows from the shadow build. Subsequent changes come from the replacement table. |
| `DROP MATERIALIZED VIEW` | `DROP TABLE` |
| Changes to a materialized view log (MLog) or shadow table | No events |

An out-of-place refresh can change the result without producing any MV
events. Consumers that need a complete copy must load the initial result
and reconcile changes made in the shadow table before cutover.

### Event filters

In `ignore-event` rules, use `create table` and `drop table` for MV creation
and removal. Use `mview refresh out of place cutover` to match a cutover.
For MV-specific jobs, `ignore-sql` matches the original TiDB SQL when
available. When TiDB records a drop as an ordinary table drop, the rule
matches the per-table `DROP TABLE` statement. [Event filters](../../pkg/filter/ddl.go)
can suppress a downstream write while preserving the routing changes for
a selected MV.

## How a refresh changes the stream

Consider an MV named `sales.by_region` with table ID 200. A second MV reads
its changes through an MLog with ID 201. At commit timestamp T, a refresh
replaces both IDs.

```text
                     Before T          Cutover at T      After T
sales.by_region      200 active   ---> retire 200    +-> 300 active
shadow table         300 building ---> promote 300 --+
output MLog          201 for 200  ---> replace 201   --> 301 for 300
Kafka MV events      changes from 200  no DDL            changes from 300
```

A `FAST` refresh that updates the active table produces ordinary DML.
During `COMPLETE OUT OF PLACE`, TiDB writes the replacement result to 300
while 200 remains active. For example, if the total for a region changes
from 10 to 15 only in the shadow table, Kafka sees no update at T. A later
`FAST` refresh changing 15 to 18 produces an event for the new table.
A consumer cannot infer the value 15 from the checkpoint crossing T.

## Schema and event handling

```text
TiDB DDL jobs --> schema store --> per-changefeed DDL and table scheduling
                      |                         |
                      | schema at commit time   | active physical IDs
                      v                         v
TiKV row changes --> event service --------> dispatcher --> Kafka
                                                |
                                                +--> local completion for other sinks
```

### Catalog membership and eligibility

The schema store records MVs, MLogs and shadow tables in the shared catalog
before applying any changefeed filter. Keeping the internal IDs allows a
later cutover or drop to resolve its inputs even when a changefeed selects
only a base table. Discarding internal jobs on ingestion would lose that
history.

- `BasicTableInfo` in [types.go](../../logservice/schemastore/types.go)
  records the three table kinds from TiDB metadata. Both snapshot loading
  and incremental DDL handling populate these flags.
- [VerifyTables](../../logservice/schemastore/validator.go) excludes MLogs
  and shadow tables from eligibility checks. They can still appear in the
  catalog inventory. [loadAllPhysicalTablesAtTs](../../logservice/schemastore/disk_format.go)
  excludes them from scheduling even with `force-replicate` enabled.
- Each partition of a partitioned MV has its own physical ID.

### Create and drop

The [DDL handlers](../../logservice/schemastore/persist_storage_ddl_handlers.go)
read MV creation metadata from the job arguments. The binlog table can be
the base table, so checking that ID for duplicates could suppress a valid
create. Invalid MV arguments return an error before the duplicate check.
[tryUpdateResolvedTs](../../logservice/schemastore/schema_store.go) accepts
an MV create with schema version zero.

For a matching MV, `buildDDLEventForCreateMaterializedView` adds the physical
IDs and emits `CREATE TABLE`. It derives the visible columns, type attributes,
character sets, collations, primary key and unique indexes from the result
schema, including index prefix lengths.

A drop removes the active IDs and emits `DROP TABLE`. If the job
only identifies the table, `enrichPersistedDDLEventForDropMaterializedView`
looks up the schema at `FinishedTs - 1` so the drop uses the same key checks.

### Cutover and ordering

1. The cutover handler records `TableID=200`, `ExtraTableID=300` and the
   new schema. When TiDB replaces the output MLog, it also records
   `OldMLogID=201`, `NewMLogID=301` and `MLogTableName`. A later drop must
   find 301 even if the feed excludes both MVs.
2. [handleDDLJob](../../logservice/schemastore/persist_storage.go) writes
   the event before exposing its timestamp to readers. Under the storage
   lock it updates DDL histories and registered schema versions using the
   old mapping, then replaces the catalog entries.
3. `buildDDLEventForTableReplacement` reuses the scheduling logic for
   `TRUNCATE TABLE`. The old dispatchers and table trigger participate in
   the barrier. Each table dispatcher sees its own ID in the event, while
   the trigger sees the new ID. For a partitioned MV, `PrevPartitions`
   supplies the IDs to retire and the new schema supplies the IDs to add.
4. [BarrierEvent.scheduleBlockEvent](../../maintainer/barrier_event.go)
   removes the old tasks and starts the new ones at T. The event always
   sets `NotSync`, including when an event rule matches
   `mview refresh out of place cutover`. Sending a downstream truncate
   would erase rows without supplying the replacement result.

### Sink behavior and cost

The [table metadata](../../pkg/common/table_info.go) carries a
`MaterializedView` flag through routing and serialization. This lets the
[dispatcher](../../downstreamadapter/dispatcher/basic_dispatcher.go)
recognize the generated table DDL and DML using a flag and a sink type
check per event, without another catalog lookup. Kafka receives the
selected events. Other sinks, including redo, complete MV events locally.
[EmitBootstrap](../../downstreamadapter/dispatcher/event_dispatcher.go)
uses the same sink check for schema messages.

The dispatcher registers the whole DML batch with table progress before
any event can finish. Local `PostFlush` runs the progress and wake callbacks.
For a skipped DDL, `PassBlockEventToSink` advances progress after preceding
writes have flushed. Dropping events before this accounting could stall
the batch or let the checkpoint advance too early.

## Recovery and compatibility

At startup, the schema store rebuilds its catalog from a TiKV snapshot at
the GC safe point, then fetches subsequent DDL jobs. For historical lookups,
`loadAllPhysicalTablesAtTs` replays DDL through the requested timestamp
before selecting physical IDs. After two cutovers a lookup must return only
the latest active IDs for the MV.

The pinned TiDB model decodes the original cutover arguments.
`decodeMViewCutoverMLogIDs` reads the optional output log IDs added in
TiDB 8.5.8 from V1 array positions 9 and 10 (zero-based) or V2 JSON fields.
When a persisted event lacks these fields but the new MV metadata refers
to an output log, catalog replay finds the old log by schema and log name
and reads the new ID from `MaterializedViewBase.MLogID`. This fallback
scans the catalog. Explicit IDs permit a direct lookup.

On a returned DDL error, `tryUpdateResolvedTs` requeues the failed job and
later jobs and holds the resolved timestamp below the failure. Inconsistent
cutover metadata, such as a shadow ID mismatch or an ambiguous legacy log
mapping, triggers a panic. Operators should compare the upstream job and
the catalog IDs before retrying.

## Verification and rollout

- Exercise schema history with legacy arguments, missing log fields,
  consecutive cutovers and a drop of the replacement MLog. Check both
  table and trigger histories. Verify the sink callbacks and filters in
  their owning packages.
- Run `make integration_test_kafka CASE=materialized_view` with the
  integration binaries, a TiDB build supporting nested MVs and a local
  Kafka broker. The [test](../../tests/integration_tests/materialized_view/run.sh)
  starts a MySQL feed before creating the base table and a Kafka feed
  after the base MLog exists. Both select `mv_it.*`.
- Compare `GET /api/v2/changefeeds/{id}/tables` with the upstream IDs
  after each of two cutovers, after a TiCDC restart and after the drops.
  The MySQL feed must advance past the same operations and deliver all
  base table writes without creating MV tables.

The parent MV has five groups before it is dropped. The
[Canal-JSON assertions](../../tests/integration_tests/materialized_view/check_events.py)
check the following boundaries on one Kafka partition.

| Group | First materialized | Expected event for the parent |
| --- | --- | --- |
| 0 | MV creation | No row event |
| 1 | FAST refresh on the original ID | Insert with sum 10 |
| 2 | Shadow build before the first cutover | No row event |
| 3 | FAST refresh on the first replacement ID | Insert with sum 30 |
| 4 | FAST refresh after the second cutover and restart | Insert with sum 40 |

### Operations

- Upgrade all captures before enabling MV workloads. Start with a narrow
  table filter and compare actual Kafka changes with upstream refreshes.
  A moving checkpoint alone cannot detect a missing dispatcher. Inspect
  `remove table` and `add new table` logs at the cutover timestamp.
- Before rolling back to a version that ignores MV jobs, pause affected
  feeds and coordinate refreshes. Plan to reconcile downstream data if
  the older version misses changes. Redo omits MV events.

The regression cases include [wildcard feed validation](https://github.com/pingcap/tidb/issues/73157)
and [dropping the replacement MLog](https://github.com/pingcap/tidb/issues/73167).
