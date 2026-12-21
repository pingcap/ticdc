# Materialized view replication

TiCDC routes a TiDB materialized view (MV) as a physical table. Kafka receives
ordinary table DDL and row changes for the MV. The MV definition and refresh
schedule stay in TiDB. See the [replication design](design/materialized-view-replication.md)
for a cutover example and the recovery procedure.

## DDL and table routing

| Source event | TiCDC behavior | Kafka output |
| --- | --- | --- |
| `CREATE MATERIALIZED VIEW` | Records the MV metadata and adds the physical table when it passes the table filter and eligibility checks. | `CREATE TABLE` with visible columns, type attributes, the primary key, and unique indexes. |
| `DROP MATERIALIZED VIEW` | Removes the MV's physical table from the changefeed. | `DROP TABLE`. |
| Materialized view log or shadow table creation and removal | Updates schema metadata for TiDB's internal tables. | No events. |
| `REFRESH MATERIALIZED VIEW ... COMPLETE OUT OF PLACE` cutover | Replaces the MV's physical table ID and any partition IDs with the shadow table's IDs. Updates the output log's table ID when TiDB replaces that log. | No DDL. |

During an out-of-place refresh, TiDB creates a shadow table and writes the
refresh result to it. TiCDC starts dispatching row changes from the new
physical table at the cutover commit timestamp. This means that the initial
contents of a newly created MV and rows written to a shadow table before
cutover require a separate load if the consumer needs them.

Sinks other than Kafka, including redo, advance progress locally for MV DDL
and row events. These events still participate in TiCDC's table routing and
barriers. On restart, TiCDC replays the schema history to recover the current
MV ID and keeps internal log and shadow tables out of the physical table list.

The current MV table follows ordinary table filtering and eligibility rules.
A primary key or a non-null unique key is required unless `force-replicate`
is enabled.

## Event filters

Use `create table` and `drop table` in `ignore-event` rules to match MV creation
and removal. Use `mview refresh out of place cutover` to match a cutover.
For MV-specific jobs, `ignore-sql` matches the original TiDB SQL when available.
When TiDB records a drop as an ordinary table drop, the rule matches the
per-table `DROP TABLE` statement. Cutovers always update table routing for
matching tables and produce no downstream DDL.
