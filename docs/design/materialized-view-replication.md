# Materialized view replication to Kafka

A TiDB materialized view (MV) stores the result of a query in a physical
table. TiDB computes the result when it creates the MV and updates the
stored rows on each refresh.

TiCDC handles MV-specific DDL to map each MV to its active physical table.
It records the mapping when TiDB creates the MV, updates it when an
out-of-place refresh switches tables, and removes it when TiDB drops the MV.

With this mapping in place, TiCDC replicates row changes from the active
table to Kafka just as it does for a regular table.

## Subscribing to sales totals by region

Suppose `sales.orders` has a primary key on `id` and two non-null integer
columns, `region_id` and `amount`. In a TiDB session with MVs enabled,
create a materialized view log (MLog) to track changes to orders and an
MV that stores one row per region.

```sql
USE sales;
CREATE MATERIALIZED VIEW LOG ON orders(region_id, amount);
CREATE MATERIALIZED VIEW by_region(region_id, total, order_count)
REFRESH FAST AS
    SELECT region_id, SUM(amount), COUNT(*)
    FROM orders
    GROUP BY region_id;
```

A Kafka changefeed can select just the MV by name.

```toml
[filter]
rules = ["sales.by_region"]
```

Suppose a region has two orders totaling 70. When a third order for 30
arrives, TiDB records the change in the MLog. The next `FAST` refresh reads
the log and updates the region's row in `by_region`. The changefeed then
sends the new total of 100 and order count of 3 to Kafka.

## Supported operations

An MV follows the same table filter and key requirements as an ordinary
table. It needs a primary key or a unique key on non-null columns unless
`force-replicate` is enabled. Kafka is the only sink that receives MV
events. Other sinks, including redo, continue to replicate selected base
tables and advance their checkpoints without writing MV events.

| Upstream operation | What Kafka receives |
| --- | --- |
| `CREATE MATERIALIZED VIEW` | `CREATE TABLE` describing the result columns and keys |
| `REFRESH MATERIALIZED VIEW ... FAST` | Row changes on the active MV table |
| `REFRESH MATERIALIZED VIEW ... COMPLETE OUT OF PLACE` | No event for the switch itself. Subsequent changes come from the replacement table. |
| `DROP MATERIALIZED VIEW` | `DROP TABLE` for the MV |
| Creation, changes or removal of an MLog or shadow table | No events |

**The stream is incremental.** TiCDC does not send the initial rows computed
at MV creation or the rows written to a shadow table during an out-of-place
refresh. Consumers that need a full copy must load the initial result and
reconcile the replacement result after each out-of-place refresh.

### Event filters

Use `create table` and `drop table` in `ignore-event` rules for MV creation
and removal. The event name for a cutover is `mview refresh out of place cutover`.
A cutover always updates routing for a selected MV and produces no Kafka DDL.

For MV-specific jobs, `ignore-sql` matches the original TiDB statement when
available. If TiDB records a drop as an ordinary table drop, the rule matches
the per-table `DROP TABLE` statement. [Event filters](../../pkg/filter/ddl.go)
can suppress a DDL message while TiCDC continues tracking the selected MV.

## How TiCDC follows a refresh

TiCDC selects the MV by its SQL name and reads row changes by physical table
ID. A `FAST` refresh updates the active table in place. For a
`COMPLETE OUT OF PLACE` refresh, TiDB builds a new result in a shadow table
and makes it active in one commit. This switch is the **cutover**.

In the sales example, suppose another MV uses `by_region` as its source.
TiDB maintains a separate output MLog on `by_region` for that second MV.
The following refresh replaces both the result table and its output MLog
at commit timestamp T.

| Object | Before T | At T | After T |
| --- | --- | --- | --- |
| `sales.by_region` | Active table 200 | Switch to table 300 | Active table 300 |
| Shadow table | TiDB builds table 300 | Table 300 becomes the MV | No shadow table |
| Output MLog | Log 201 for table 200 | Replace log 201 | Log 301 for table 300 |
| Kafka stream | Changes from table 200 | No cutover event | Changes from table 300 |

Now suppose an order for 50 arrives in the same region. TiDB computes a
total of 150 in the shadow table. Kafka receives no update for the region
at T. If a later `FAST` refresh raises the total to 180, Kafka receives the
row change from table 300 under the same name, `sales.by_region`.

## Implementation

### Schema and table selection

The schema store tracks MVs, MLogs and shadow tables in its shared catalog.
[BasicTableInfo](../../logservice/schemastore/types.go) records each table's
role from both snapshots and DDL jobs. Keeping the internal IDs lets TiCDC
follow replacements even when the changefeed selects only the MV.
[VerifyTables](../../logservice/schemastore/validator.go) excludes internal
tables from key checks, and [physical table selection](../../logservice/schemastore/disk_format.go)
excludes them from scheduling even with `force-replicate` enabled.

On creation, the [DDL handlers](../../logservice/schemastore/persist_storage_ddl_handlers.go)
read the MV's ID and result schema from the job arguments. TiCDC schedules
the active table or its partitions and generates `CREATE TABLE` from the
visible columns, type attributes, character sets, collations, primary key
and unique indexes, including index prefix lengths. On drop, TiCDC uses
the pre-drop schema to identify the MV, retires its physical IDs and
generates `DROP TABLE`.

### Ordering and recovery

1. The [schema store](../../logservice/schemastore/persist_storage.go)
   persists the cutover at T with the old and new table IDs, the new
   schema and any replacement output MLog IDs. For a partitioned MV,
   it records the previous partition IDs and reads the new IDs from the
   replacement schema.
2. The DDL barrier coordinates the old dispatchers and the table trigger.
   The [maintainer](../../maintainer/barrier_event.go) retires the old
   tasks and starts the replacement tasks at T. TiCDC reuses the table
   replacement logic for `TRUNCATE TABLE` and marks the cutover `NotSync`
   so Kafka consumers keep their existing rows.
3. On restart, TiCDC rebuilds the catalog from a snapshot and replays DDL
   up to the requested timestamp. A lookup before T returns table 200.
   A lookup at or after T returns 300 until the next replacement or drop.

TiCDC reads output MLog IDs from both V1 and V2 cutover jobs. For older
persisted events without those IDs, replay finds the old MLog by schema
and name and reads the new ID from `MaterializedViewBase.MLogID`.

### Sink delivery

The [dispatcher](../../downstreamadapter/dispatcher/basic_dispatcher.go)
uses the `MaterializedView` flag in the [table metadata](../../pkg/common/table_info.go)
and the sink type to forward MV events only to Kafka. This check requires
no additional catalog lookup.
[Bootstrap schema messages](../../downstreamadapter/dispatcher/event_dispatcher.go)
use the same rule.

For other sinks, the dispatcher registers the full DML batch with table
progress before completing MV events locally. For DDL, it waits for earlier
writes to flush before advancing progress. This keeps MV events ordered
with base table writes on the same changefeed.

## End-to-end coverage

The [integration test](../../tests/integration_tests/materialized_view/run.sh)
runs Kafka and MySQL changefeeds through two out-of-place refreshes and a
TiCDC restart. It compares the scheduled IDs with TiDB's active table IDs
after each switch and after restart. The [Kafka assertions](../../tests/integration_tests/materialized_view/check_events.py)
check the generated DDL and the rows produced by `FAST` refreshes before
and after the switches. The MySQL changefeed delivers all six base rows
and creates no MV tables.
