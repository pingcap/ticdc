# Materialized view replication to Kafka

A TiDB materialized view (MV) stores the result of a query in a physical
table. TiDB computes the result when it creates the MV and updates the
stored rows on each refresh.

TiCDC handles MV-specific DDL to map each MV to its active physical table.
It records the mapping when TiDB creates the MV, updates it when an
out-of-place refresh switches tables, and removes it when TiDB drops the MV.

With this mapping in place, TiCDC replicates row changes from the active
table to Kafka just as it does for a regular table.

## 1. Replication scope

A changefeed can select an MV independently of its base tables. The MV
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

A changefeed selects an MV by name. TiCDC schedules replication by physical
table ID, or by partition ID for a partitioned MV. The schema store tracks
which IDs hold the active result at each commit timestamp.

TiDB also uses internal tables during refresh. A **materialized view log
(MLog)** records source table changes for a `FAST` refresh. A **shadow
table** holds the replacement result during an out-of-place refresh.

When loading a snapshot or processing DDL, the schema store records each
table's role in `BasicTableInfo`. It retains internal table IDs so it can
resolve later DDL jobs. TiCDC excludes MLogs and shadow tables from
eligibility checks and dispatcher scheduling even with `force-replicate`
enabled.

### Create and drop

The schema store reads the MV ID and result schema from the create job
arguments because the job's binlog metadata can describe a base table.
TiCDC generates `CREATE TABLE` from the visible result columns, preserving
type attributes, character sets, collations, primary and unique keys, and
index prefix lengths.

Dropping an MV reuses the ordinary table drop path. When the job carries
only the table ID, the schema store looks up the schema immediately before
the drop to apply the same eligibility checks. TiCDC removes the physical
IDs and emits a `DROP TABLE` event.

### Filtering

Table filters determine which MVs a changefeed tracks. Event filters
can suppress a DDL message while TiCDC still updates the physical IDs
for a selected MV. In `ignore-event` rules, MV creation and removal match
`create table` and `drop table`. A cutover matches
`mview refresh out of place cutover`.

For MV-specific jobs, `ignore-sql` matches the original TiDB statement when
available. For an ordinary `ActionDropTable` job, it matches the per-table
`DROP TABLE` statement.

## 3. Out-of-place refresh and recovery

TiDB keeps the current MV active while it builds the replacement in a
shadow table. The **cutover** is the commit that promotes the shadow table
to the active MV. The MV keeps its name. In this example, TiDB switches
the result table and replaces an associated MLog at commit timestamp T.

| Object | Before T | At T | After T |
| --- | --- | --- | --- |
| Table 200 | Active MV | Retire | No dispatcher |
| Table 300 | Shadow table | Promote | Active MV under the same name |
| Associated MLog | Log 201 for table 200 | Replace | Log 301 for table 300 |
| Kafka stream | Row changes from 200 | No cutover event | Row changes from 300 |

1. The schema store persists the old and new table IDs and the replacement
   schema in one cutover event. For a partitioned MV, `PrevPartitions`
   identifies the old physical IDs and the new schema supplies the
   replacement IDs. If TiDB also replaces the MLog, the event records
   both log IDs so later DDL jobs can refer to the new log.
2. TiCDC reuses the table replacement logic for `TRUNCATE TABLE`. The DDL
   barrier coordinates the old dispatchers and the table trigger. The
   maintainer retires the old tasks and starts the replacement tasks at T.
3. TiCDC marks the event `NotSync` so the switch produces no downstream DDL.
   Sending a truncate would erase the consumer's rows without supplying
   the replacement result.

If TiDB inserts a row into table 300 before T and updates it after T,
Kafka receives only the update under the MV's original name.

### Replaying schema history

On restart, the schema store replays DDL from a snapshot through the
requested timestamp before selecting physical IDs. Replay reconstructs
the same mapping as live processing, including across consecutive cutovers.

TiCDC reads optional MLog IDs from V1 and V2 cutover jobs. If an older
record omits these IDs but the replacement schema references an MLog,
the schema store finds the old log by schema and name and reads the new
ID from `MaterializedViewBase.MLogID`.

## 4. Row replication and checkpoint progress

During a `FAST` refresh, TiDB reads the MLog and writes the resulting
changes to the active MV table. TiCDC reads the committed changes from
that table. For each transaction, the event scanner looks up the schema
at `commitTs - 1` and decodes the rows into ordinary `DMLEvent` messages.
After a cutover, TiCDC uses the same decoding path for the replacement IDs.

The dispatcher uses the `MaterializedView` flag in the table metadata and
the sink type to forward MV events only to Kafka. The same rule applies
to DDL, DML and bootstrap schema messages.

Changefeeds using other sinks, including redo, still schedule MV tables
and participate in DDL barriers. The dispatcher registers the entire DML
batch with table progress before completing MV events locally through
`PostFlush`. This prevents a local completion from advancing the checkpoint
past pending writes in the batch. For DDL, the dispatcher waits for earlier
writes to flush before advancing progress.
