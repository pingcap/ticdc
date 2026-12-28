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

A Kafka changefeed can select an MV independently of its base tables. The MV
follows the usual key requirements for tables. It needs a primary key or
a unique key on non-null columns unless `force-replicate` is enabled.

| TiDB operation | How TiCDC tracks the result table | Kafka output for the MV |
| --- | --- | --- |
| `CREATE MATERIALIZED VIEW` | Record the result table ID | `CREATE TABLE` for the result schema |
| `ALTER MATERIALIZED VIEW ... COMMENT` | Update the result table comment | `ALTER TABLE ... COMMENT` |
| `MODIFY COLUMN` on a base table | Update each affected MV's result schema | `ALTER TABLE` for the changed result columns |
| `REFRESH ... FAST` | Keep the same table ID | Row changes written by the refresh |
| `REFRESH ... COMPLETE OUT OF PLACE` | Switch to the new table ID at commit | No event for the switch |
| `DROP MATERIALIZED VIEW` | Remove the mapping | `DROP TABLE` |

The Kafka stream is incremental. It excludes the initial result computed
at creation and rows written while TiDB builds a replacement table.
A consumer that needs a complete copy must load the initial result and
reconcile the result after each out-of-place refresh.

## 2. Schema tracking and table selection

A changefeed selects an MV by name. TiCDC schedules replication by physical
table ID. The schema store tracks which table holds the MV's result at
each commit timestamp.

TiDB also uses internal tables during refresh. A **materialized view log
(MLog)** records source table changes for a `FAST` refresh. A **shadow
table** holds the replacement result during an out-of-place refresh.

The schema store keeps the same DDL history for all changefeeds, including
the IDs of internal tables needed to resolve later DDL jobs. Each
changefeed selects tables from this history according to its sink and
table filters.

Only Kafka changefeeds can select MV result tables. TiCDC applies this
rule when validating a changefeed, loading tables at startup and processing
subsequent DDL. All changefeeds exclude MLogs and shadow tables.
`force-replicate` only relaxes the key requirement.

### Create, alter and drop

The schema store reads the MV ID and result schema from the create job
arguments because the job's binlog metadata can describe a base table.
TiCDC generates `CREATE TABLE` from the visible result columns, preserving
type attributes, character sets, collations, primary and unique keys,
index prefix lengths, and the MV's table comment.

An ordinary table created with `CREATE TABLE t LIKE mv` can be selected
independently of the MV. TiCDC builds a standalone `CREATE TABLE` from
the schema of `t` so the DDL can proceed without an MV dispatcher or a
copy of the MV downstream.

When a user changes an MV's comment, TiCDC generates `ALTER TABLE ... COMMENT`
from the comment stored by TiDB. If the same statement also changes the
refresh schedule, only the comment is sent to Kafka.

Dropping an MV reuses the ordinary table drop path. When the job carries
only the table ID, the schema store looks up the schema immediately before
the drop to apply the same eligibility checks. TiCDC stops replicating
the result table and emits a `DROP TABLE` event.

### Changes to base table columns

When a base column changes type, TiDB can update the result columns of
several MVs in the same DDL job. For example, widening `sales.amount` can
also widen both `MIN(amount)` and `MAX(amount)` in a summary MV.

TiCDC relies on TiDB including the updated MV schemas in the job. The
schema store compares each result schema with its previous version and
records the changes at the base table's DDL commit timestamp. This also
covers nested MVs and statements that modify several columns.

All selected tables share one DDL barrier. TiCDC sends one `ALTER TABLE`
per affected MV to Kafka, using its result column names and types. A
changefeed that selects only the MV receives its schema change before
the next refresh's row events, without receiving the base table's DDL.

### Filtering

Table filters determine which MVs a changefeed replicates.

In `ignore-event` rules, MV creation and removal match `create table`
and `drop table`, respectively. TiCDC applies `ignore-sql` to the original
MV statement when available. For an MV schema change caused by a base
table `ALTER`, the filter matches the original base table statement.

When a selected MV undergoes an out-of-place refresh, TiCDC switches
replication to the new physical table regardless of event filter rules.
The switch produces no downstream DDL.

## 3. Out-of-place refresh and recovery

TiDB keeps the current MV active while it builds the replacement in a
shadow table. The **cutover** is the commit that promotes the shadow table
to the active MV. The MV keeps its name. If the result table has its own
MLog, TiDB replaces that log in the same commit. In the example below,
both changes take effect at commit timestamp T.

| Object | Before T | At T | After T |
| --- | --- | --- | --- |
| Table 200 | Active MV | Retire | No dispatcher |
| Table 300 | Shadow table | Promote | Active MV under the same name |
| Result table's MLog | Log 201 for table 200 | Replace | Log 301 for table 300 |
| Kafka stream | Row changes from 200 | No cutover event | Row changes from 300 |

1. The schema store persists the old and new table IDs and the replacement
   schema in one cutover event. If TiDB also replaces the MLog, the event
   records both log IDs. TiCDC does not replicate MLog rows, but it needs
   the new ID to process later DDL jobs. For example, if TiDB drops the
   log after T, the drop job refers to ID 301.
2. TiCDC reuses the table replacement logic for `TRUNCATE TABLE`. The DDL
   barrier coordinates the old dispatchers and the table trigger. The
   maintainer retires the old tasks and starts the replacement tasks at T.
3. TiCDC marks the event `NotSync` so the switch produces no downstream DDL.
   Sending a truncate would erase the consumer's rows without supplying
   the replacement result.

Simple consumers look up the schema version referenced by each row. TiDB
assigns the replacement table a new version even when the columns stay the
same. Each Simple encoder group sends a `BOOTSTRAP` message before its first
row for an MV table ID and schema version, even when periodic bootstrap is
disabled. This message carries the schema without executing any SQL.

If TiDB inserts a row into table 300 before T and updates it after T,
Kafka receives only the update under the MV's original name.

On restart, the schema store replays DDL from a snapshot through the
requested timestamp. In this example, it maps the MV name to table 200
for timestamps before T and to table 300 for timestamps at or after T.

## 4. Row replication

During a `FAST` refresh, TiDB reads the MLog and writes the resulting
changes to the active MV table. TiCDC reads the committed changes from
that table. For each transaction, the event scanner looks up the schema
at `commitTs - 1` and decodes the rows into ordinary `DMLEvent` messages.
After a cutover, TiCDC decodes rows from the new table in the same way.

The Kafka dispatcher sends these events and tracks their progress in the
same way as for ordinary tables. Other sinks have no MV rows to process
and can advance their checkpoints independently of MV refreshes.
