# Materialized view replication to Kafka

A TiDB materialized view (MV) stores a query result in a physical table.
TiDB computes the result at creation and updates it on refresh. TiCDC
replicates changes to the stored result. A base table write alone produces
no MV event.

A changefeed selects an MV by name, but TiCDC reads row changes by
physical table ID. An out-of-place refresh preserves the name and replaces
the physical table. **TiCDC handles MV-specific DDL to track the active
physical IDs.** With that mapping in place, TiCDC replicates row changes
to Kafka through the same path as for a regular table.

## 1. Replication scope

The MV and its base tables can be selected independently. A selected MV
follows the usual key requirements for tables. It needs a primary key or
a unique key on non-null columns unless `force-replicate` is enabled.

| TiDB operation | Effect on physical IDs | Kafka output for the MV |
| --- | --- | --- |
| `CREATE MATERIALIZED VIEW` | Register the result table or its partitions | `CREATE TABLE` for the result schema |
| `REFRESH ... FAST` | Keep the active IDs | Row changes written by the refresh |
| `REFRESH ... COMPLETE OUT OF PLACE` | Switch to the replacement IDs at commit | No event for the switch |
| `DROP MATERIALIZED VIEW` | Retire the active IDs | `DROP TABLE` |

Kafka is the only sink that receives MV events. The stream is incremental.
It excludes the initial result computed at creation and rows written while
TiDB builds a replacement table. A consumer that needs a complete copy must
load the initial result and reconcile the result after each out-of-place
refresh.

## 2. Schema tracking and table selection

TiDB uses two kinds of internal tables during refresh. A **materialized
view log (MLog)** records changes to a source table for a `FAST` refresh.
A **shadow table** holds the new result during an out-of-place refresh.
An MV that serves as the source of another MV can have its own output MLog.

The schema store records these roles in
[`BasicTableInfo`](../../logservice/schemastore/types.go) during snapshot
loading and DDL processing. It keeps the internal IDs so a later cutover
can promote the correct shadow table and replace the corresponding MLog.
Both [eligibility checks](../../logservice/schemastore/validator.go) and
[physical table selection](../../logservice/schemastore/disk_format.go)
exclude internal tables even with `force-replicate` enabled.

### Create and drop

The [DDL handlers](../../logservice/schemastore/persist_storage_ddl_handlers.go)
read the MV ID and result schema from the create job arguments because
the job's binlog metadata can describe a base table. TiCDC generates
`CREATE TABLE` from the visible result columns, preserving type attributes,
character sets, collations, primary and unique keys, and index prefix lengths.

Dropping an MV reuses the ordinary table drop path. When the job carries
only the table ID, the schema store looks up the schema immediately before
the drop to apply the same eligibility checks. TiCDC removes the physical
IDs and emits a `DROP TABLE` event.

### Filtering

Table filters determine which MVs a changefeed tracks.
[Event filters](../../pkg/filter/ddl.go) can suppress a DDL message while
TiCDC still updates the physical IDs for a selected MV.
In `ignore-event` rules, MV creation and removal match
`create table` and `drop table`. A cutover matches
`mview refresh out of place cutover`.

For MV-specific jobs, `ignore-sql` matches the original TiDB statement when
available. For an ordinary `ActionDropTable` job, it matches the per-table
`DROP TABLE` statement.

## 3. Out-of-place refresh and recovery

TiDB keeps the current MV active while it builds the replacement in a
shadow table. The **cutover** is the commit that promotes the shadow table
to the active MV. In the following example, TiDB also replaces the MV's
output MLog at the cutover timestamp T.

| Object | Before T | At T | After T |
| --- | --- | --- | --- |
| Table 200 | Active MV | Retire | No dispatcher |
| Table 300 | Shadow table | Promote | Active MV under the same name |
| Output MLog | Log 201 for table 200 | Replace | Log 301 for table 300 |
| Kafka stream | Row changes from 200 | No cutover event | Row changes from 300 |

1. The [schema store](../../logservice/schemastore/persist_storage.go)
   persists the old and new IDs, the replacement schema and any output
   MLog replacement in one cutover event. For a partitioned MV,
   `PrevPartitions` identifies the old physical IDs and the new schema
   supplies the replacement IDs.
2. TiCDC reuses the table replacement logic for `TRUNCATE TABLE`. The DDL
   barrier coordinates the old dispatchers and the table trigger. The
   [maintainer](../../maintainer/barrier_event.go) retires the old tasks
   and starts the replacement tasks at T.
3. TiCDC marks the event `NotSync` so the switch produces no downstream DDL.
   Sending a truncate would erase the consumer's rows without supplying
   the replacement result.

If TiDB inserts a row into table 300 before T and updates it after T,
Kafka receives only the update under the MV's original name.

### Replaying schema history

On restart, the schema store replays DDL from a snapshot through the
requested timestamp before selecting physical IDs. Replay reconstructs
the same mapping as live processing, including across consecutive cutovers.
TiCDC reads optional output MLog IDs from V1 and V2 jobs. For older records
without these IDs, it locates the old log by schema and name and reads the
new ID from `MaterializedViewBase.MLogID`.

## 4. Row replication and checkpoint progress

A `FAST` refresh writes directly to the active physical table. TiDB reads
the MLog and computes the result. For each transaction on that table,
the [event scanner](../../pkg/eventservice/event_scanner.go) looks up
the schema at `commitTs - 1` and decodes the row changes into ordinary
`DMLEvent` messages. This path also handles subsequent refreshes on a
replacement table.

The [dispatcher](../../downstreamadapter/dispatcher/basic_dispatcher.go)
checks the `MaterializedView` flag in the
[table metadata](../../pkg/common/table_info.go) and the sink type
before forwarding DDL and DML. [Bootstrap schema messages](../../downstreamadapter/dispatcher/event_dispatcher.go)
use the same Kafka-only rule.

Changefeeds using other sinks, including redo, still schedule MV tables
and participate in DDL barriers. The dispatcher registers the entire DML
batch with table progress before completing MV events locally through
`PostFlush`. This prevents a local completion from advancing the checkpoint
past pending writes in the batch. For DDL, the dispatcher waits for earlier
writes to flush before advancing progress.

## 5. Verification

The [integration test](../../tests/integration_tests/materialized_view/run.sh)
uses two nested MVs and compares the physical IDs scheduled by Kafka and
MySQL changefeeds with TiDB's active IDs across two cutovers and a restart.
The [Kafka assertions](../../tests/integration_tests/materialized_view/check_events.py)
check the generated DDL and distinguish rows written by `FAST` refreshes
from those computed at creation or during a shadow build. The MySQL
changefeed continues to deliver base table writes and creates no MV tables.
