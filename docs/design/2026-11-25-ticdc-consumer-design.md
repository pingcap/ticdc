# TiCDC Consumer Design

- Author(s): TiCDC Team
- Tracking Issue(s): [6996](https://github.com/pingcap/ticdc/issues/6996)

## Background

TiCDC Consumer replaces separate MQ and Cloud Storage consumer tools with a single unified pipeline for integration tests and large-scale data verification. It reads change events produced by TiCDC (from Kafka, Pulsar, or Cloud Storage) and replays them into downstream databases such as MySQL and TiDB.

Across sources, formats, and concurrency levels, the Consumer preserves two consistency invariants:

1. **In-order execution of row changes**: Changes affecting the same row execute in upstream order so the final downstream state matches the source.
2. **DDL and DML ordering constraint (DDL Barrier)**: Every DDL statement executes only after all preceding DML events for affected tables have persisted downstream, and subsequent DML events for those tables wait until the DDL completes.

---

## Design Details

### Architecture and Unified Source Model

The Consumer connects four stages in sequence: `source` -> `decoder group` -> `conductor` -> `writer`.

```text
  [Kafka / Pulsar / Cloud Storage]
                 |
                 v
           +-----------+
           |  source   |  Encapsulates source access; commits offsets; wakes Storage scans
           +-----------+
                 |  Normalized payloads
                 v
         +---------------+
         | decoder group |  Concurrent decoding; shared schema cache
         +---------------+
                 |  DML / DDL / Watermark
                 v
           +-----------+
           | conductor |  Aggregates W; deduplicates DDLs; enforces scoped DDL Barrier & flush scheduling
           +-----------+
                 |  Ready DML / DDL
                 v
           +-----------+
           |  writer   |  Filters replays; drives DB sink persistence; advances C
           +-----------+
                 |
                 v
        [Downstream DB Sink]
```

- **`source`**: Hides data source details; validates sharding consistency when routing rules apply; triggers prompt Cloud Storage file refreshes during `DDL Barrier` waits; and commits consumption progress asynchronously.
- **`decoder group`**: Decodes normalized payloads concurrently without coupling to source partition layout while preserving per-sequence submission order. For `Simple` protocol metadata messages without a downstream DDL query (`Bootstrap`), `decoder group` updates the shared schema cache and forwards the `Bootstrap` event to `conductor` in submission order so `conductor` wakes any parked `waiting` DMLs while skipping downstream DDL execution.
- **`conductor`**: Aggregates the global Source Watermark $W$ and effective watermark $W_{\text{eff}}$, enforces scoped `DDL Barrier` rules and per-table fast-flush versus global-watermark gating, buffers pending DMLs per table (while `writer.AddDML` merges adjacent same-table same-partition same-`commit-ts` events up to row and byte caps), pauses ahead partitions and serializes tied minimum-watermark partitions under memory pressure (accounting for both `conductor` buffers and active `writer` dedup keys), coordinates schema cache GC, and drives `source` commits as $C$ advances. Startup configures `GOMEMLIMIT` to 80% of container cgroup or host memory when `GOMEMLIMIT` is unset.
- **`writer`**: Filters duplicate replays, delegates DML batching and asynchronous execution to the downstream DB sink, and advances the Persisted Checkpoint $C$.

All supported sources normalize into the same abstraction model, and every downstream event forwarded to `conductor` (`DML`, `DDL`, and `Watermark`) carries a valid `commit-ts` so downstream gating and deduplication operate identically across sources:

| Source        | Input Unit                  | Source Watermark ($W$)                     | Progress Commit             |
| ------------- | --------------------------- | ------------------------------------------ | --------------------------- |
| Kafka         | Message batch per partition | Minimum `ResolvedTs` across all partitions | Async consumer group offset |
| Pulsar        | Message batch per partition (merged across all topic partitions) | Minimum `ResolvedTs` across all partitions (keeps $W_{\text{eff}}$ gating; Pulsar Sink still sends single unkeyed DDLs and watermarks to one router-selected partition) | Async subscription ack |
| Cloud Storage | Data or schema file payload | Persisted `metadata.checkpoint-ts`         | In-memory / scan progress   |

---

### Watermarks, Checkpointing, and Offset Confirmation

The pipeline tracks the global watermarks below (each monotonically non-decreasing):

- **Source Watermark ($W$)**: The timestamp boundary up to which upstream output is complete and no events with a smaller `commit-ts` will arrive.
- **Effective Watermark ($W_{\text{eff}}$)**: The scheduling, barrier, and schema-retention boundary adjusted for DMLs whose schema has not arrived yet (for example, Simple protocol DMLs arriving ahead of their `Bootstrap` or cross-partition `DDL`). When a DML arrives without a matching schema, `decoder group` parks the raw DML in a shared waiting table and completes the submission slot immediately with a lightweight pending placeholder carrying the event's `commit-ts`, preventing head-of-line blocking so subsequent `DDL` and `Bootstrap` messages keep flowing. `conductor` computes:

$$W_{\text{eff}} = \min\bigl(W,\ \text{earliest pending decode commit-ts} - 1\bigr)$$

  When no DML is awaiting schema resolution, $W_{\text{eff}} = W$. Once the matching schema arrives on any partition, `decoder group` synchronously wakes and decodes the waiting DMLs using that schema and clears their placeholders, allowing $W_{\text{eff}}$ and $C$ to advance.
- **Persisted Checkpoint ($C$)**: The timestamp boundary up to which every DML and DDL event with `commit-ts <= C` has persisted downstream and succeeded.

$C$ never outruns in-flight work or unresolved decode placeholders. It advances only after asynchronous sink persistence callbacks complete, bounded above by:

$$C \le \min\bigl(W_{\text{eff}},\ \text{earliest pending event commit-ts in } \text{conductor}/\text{writer} - 1\bigr)$$

To confirm external progress safely under concurrent or out-of-order downstream completion, `conductor` records confirmable `source` positions per partition with a monotonically non-decreasing `through` timestamp (the running maximum observed on that partition). Whenever $C$ advances, `conductor` finds the prefix on each partition with `through <= C` and triggers asynchronous offset acknowledgement via `source`.

---

### Scheduling, Concurrency, and DDL Barrier

`conductor` flushes events as soon as their safety dependencies are satisfied while preserving per-row order and `DDL Barrier` invariants:

- **Scoped `DDL Barrier` (`ddlBarrier`)**: Each pending DDL blocks only its affected scope so unrelated tables can continue flushing:
  - Table-scoped DDLs (`CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `TRUNCATE TABLE`, `RENAME TABLE`, `EXCHANGE PARTITION`, `CREATE TABLE ... LIKE ...`, `CREATE TABLE` with `FOREIGN KEY ... REFERENCES`) block only the referenced tables.
  - Schema-scoped DDLs (`CREATE DATABASE`, `DROP DATABASE`, `ALTER DATABASE`) block tables in that database.
  - Global DDLs (`CREATE VIEW` or `InfluenceTypeAll`) block all tables.
- **DML flush conditions** include earlier DDL barriers for the table and the writer's in-flight capacity. The conductor can submit a row ahead of $W_{\text{eff}}$ only when conflicting mutations arrive in one ordered stream, prerequisite DDLs precede the DML on that stream, and no rows for that table await a schema. Otherwise the conductor submits eligible rows in commit order through $W_{\text{eff}}$.
  - **Fast flush** applies to single-partition Kafka topics and single-dispatcher Cloud Storage tables. On multi-partition Kafka topics, protocols other than Simple can fast-flush `default`/`table` routes under `partition-all` or on partition 0 under `partition-zero`. They can also fast-flush handle-key `index-value` routes under `partition-all` with default PK/UK update splitting (`output-raw-change-event = false`) and no secondary unique keys.
  - **Simple DML on multi-partition Kafka topics** waits for the effective watermark. Table routing hashes the original names, so a filtered DDL that changes `t` to `T` can move writes to another partition even though TiDB resolves both names to the same table. Index routing can also separate values that share a unique index prefix. One consumer must receive resolved timestamps from every partition in the topic. A slow partition or a missing schema can hold back later writes across the topic and increase buffering. Once the watermark covers the rows, independent writes can still run concurrently.
  - **Global-watermark gated (`dml.commit-ts` $\le W_{\text{eff}}$)**: Kafka tables with secondary unique keys, non-PK/column partitioning, or `output-raw-change-event = true` (where unsplit nonclustered PK/UK updates route only by the new row); non-partition-0 streams and splitting rules under `partition-zero`; Cloud Storage tables that expose multiple `DispatcherID`s at runtime; and Pulsar (all tables, as Pulsar Sink routes unkeyed DDLs and watermarks round-robin to an arbitrary partition).
- **DDL readiness**:
  - Independent `CREATE DATABASE` and `CREATE TABLE` DDLs (without `LIKE` or `FOREIGN KEY ... REFERENCES` dependencies) may execute once no earlier conflicting DDL or earlier affected DML precedes them and the source topology guarantees DDL ordering ahead of fast-flush DMLs (all Kafka and Cloud Storage tasks; Pulsar waits on $W_{\text{eff}}$).
  - Modifying DDLs (`ALTER`, `DROP`, `TRUNCATE`, `RENAME`, `CREATE TABLE ... LIKE ...` or `FOREIGN KEY ... REFERENCES`) always require $W_{\text{eff}} \ge \text{ddl.commit-ts}$ and persistence of all earlier DMLs for affected tables.
- **Checkpointing and buffered memory**:
  - Persisted Checkpoint $C$, external offset commits, and schema cache reclamation always remain bounded by $W_{\text{eff}}$.
  - Waiting DMLs remain buffered per table in `conductor` while `writer.AddDML` merges adjacent same-table same-partition same-`commit-ts` events (capped by `maxMergedDMLRows` and `maxMergedDMLBytes`), with aggregate buffered and dedup memory bounded by `pacer`.
- **Concurrent execution with row-level order**: Eligible tables and rows dispatch concurrently through the downstream sink, while same-table same-`commit-ts` rows preserve row order (`DELETE` before `UPDATE` before `INSERT`). Once a ready DDL is selected in `writer.Flush`, `conductor` drains the buffered DML batch and executes the DDL synchronously before resuming the next dispatch round.
- **Filtered DDLs** can change a table ID or name without a DDL barrier. The writer tracks in-flight writes by physical ID and by case-insensitive schema and table name. The conductor uses the same name comparison for pending writes. Schema lookup and SQL generation preserve the original spelling. A change in spelling, logical table ID, or schema waits for earlier writes to the affected table to finish. Simple rows from different physical IDs can also share a cached schema after a truncate. The writer compares their MySQL conflict keys without the dispatcher ID so disjoint partitions can proceed. When Simple omits an index prefix length, a binary collation permits comparing the first character or byte. For other collations, only the remaining index columns distinguish writes.

---

### Memory Pacing and Partition Throttling

`pacer` regulates source reading under memory pressure by tracking combined `conductor` buffered bytes (`bufferedBytes`) and active `writer` dedup memory (`mutationBytes`):

- **Thresholds and hysteresis**: Throttling enables at `pauseBytes` and disables at `resumeBytes`, defaulting to `512 MiB` pause and `256 MiB` resume on multi-GiB hosts and scaling down with `GOMEMLIMIT` via $\min(512\text{ MiB}, \max(64\text{ MiB}, \text{GOMEMLIMIT}/6))$ with `resumeBytes = pauseBytes / 2`.
- **Tied minimum-watermark serialization**: While throttling is active, only the single lowest-ID partition at `minWatermark` (`id == minIdx`, preferring partition 0 on a tie) stays unpaused; ahead partitions and tied siblings pause until `minIdx` advances, reducing worst-case concurrent buffered watermark intervals to one partition at the cost of lower aggregate ingestion throughput while throttled.
- **Deadlock-prevention exemption and worst-case bound**: When throttling is active, partitions with `resolved <= maxWaitingTs` stay unpaused so missing `Simple` schemas and DDLs can arrive. Because this exemption bypasses `pendingBytes` pausing to prevent deadlock, during a stalled global watermark worst-case memory is bounded by the exempted single partition's backlog before the required DDL or watermark arrives.

---

### Schema Lifecycle and Deduplication

- **Shared multi-version schema cache**: Decoders share a versioned `TableInfoProvider` so schema updates from `DDL` and `Bootstrap` messages are visible across all concurrent decoders. As $W_{\text{eff}}$ advances, `conductor` notifies the cache to reclaim expired schema versions below $W_{\text{eff}}$. Before querying historical schemas or parking a DML in the waiting table, decoders skip stale replay events whose `commit-ts` is already covered by the reclaimed watermark, filtering directly on `commit-ts` without requiring table schemas.
- **Broadcast DDL deduplication and ordering**: Because Kafka `PartitionAll` protocols broadcast identical DDLs across partitions, schema decoding and deduplication split responsibilities across two stages:
  1. At `decoder group`: each DDL or `Bootstrap` message synchronously updates the shared schema cache, forwards non-empty DDLs plus `Simple` `Bootstrap` events along its partition's submission slot in `decode.Group.Output`, and drops query-empty non-`Simple` DDLs;
  2. At `conductor`: `Conductor.accept` wakes any `waiting` DMLs on the updated schema (skipping downstream DDL execution for `Bootstrap`) and deduplicates broadcast DDLs serially by `ddlKey` in submission order, admitting the first copy into `pendingDDL` and retaining the DDL's `commit-ts` as the partition marker on duplicate copies so source offsets still stay behind the DDL without allowing later DMLs on an earlier-submitted partition to leapfrog ahead.
- **Fail-fast error handling**: Unrecoverable decoding errors or downstream write failures abort the pipeline immediately without advancing $C$ or committing unpersisted offsets; as a test and verification tool, the Consumer itself does not support cross-restart recovery.
- **Three-layer replay deduplication and sink batching**: `writer` passes ready DML events directly to the downstream DB sink for native batching and filters duplicate events via three checks:
  1. Drops events with `commit-ts <= C` (or per-`(table, partition)` durable checkpoint $C_{T,p}$ for fast-flush streams) as already durable;
  2. Tracks written Handle keys per `(table, partition)` in `Writer.mutations` and reclaims keys once durability advances:
     - **Time-bucketed per-`(table, partition)` sharding**: Dedup state shards keys by `(tableID, partition)` and TSO time bucket (`mutationBucketShift = 29`), storing pointer-free 24-byte `mutationKey` entries `(commitTs, rowHash)` with `rowType` folded into the 128-bit digest. Empty buckets are deleted immediately when pruned, and idle entries are deleted once both `tm.checkpoint <= w.checkpoint.Load()` and `tm.watermark <= w.checkpoint.Load()`.
     - **Per-`(table, partition)` checkpoint (`tm.checkpoint`) bounds**: Active for fast-flush streams when `Partitions() > 0` (Cloud Storage reports `Partitions() == 0` and uses global $C$ directly). `conductor` tracks each fast-flush `(tableID, partition)` pair and updates `Writer.AdvanceTable` whenever partition watermarks, DDL barriers, or waiting bounds change, clamping each stream's watermark by `minWaitingTs - 1` under `Simple` waiting while `Writer` clamps `tm.checkpoint` by `pendingDML`, `inFlightPartitions`, `tm.pending - 1`, and `tm.watermark`. Because keys are isolated by partition, fast partitions of a multi-partition handle-key `index-value` table reclaim their own dedup windows without prematurely dropping valid earlier rows on slower partitions.
     - **DDL source-route lifecycle**: For `RENAME TABLE`, `RENAME TABLES`, or `EXCHANGE PARTITION`, `conductor` clears active `(tableID, partition)` bindings before `WriteDDL`, and `Writer.WriteDDL` resets per-table watermarks after in-flight DMLs drain while preserving monotonic `tm.checkpoint <= ddl.commit-ts - 1` so stale partition bindings never drop post-rename rows. After `DROP TABLE`, `TRUNCATE TABLE`, or `DROP DATABASE`, `conductor` prunes matching bindings.
  3. Retains an in-memory `(commit-ts, schema, table, query)` set (`seenDDLs`) in `conductor` so broadcast or replayed DDLs never re-execute across replay windows.

---

### Benefits

- **Per-table fast flush** lets eligible tables continue writing while tables that need cross-stream ordering wait for the effective watermark.
- **High throughput without sacrificing safety**: Concurrent decoding and cross-table/cross-row dispatch avoid single-partition or whole-table bottlenecks while keeping per-row order and `DDL Barrier` invariants intact.
- **Safe deduplication**: Bounding $C$ by downstream persistence callbacks and pairing offset commits with `writer` deduplication handles duplicate events cleanly within a Consumer run.
