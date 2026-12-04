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
- **`conductor`**: Aggregates the global Source Watermark $W$ and effective watermark $W_{\text{eff}}$, enforces scoped `DDL Barrier` rules and DML flush conditions across three `WatermarkGate` modes (`none`, `PartitionZero` on $W_{0,\text{eff}}$, and `global` on $W_{\text{eff}}$), packs single-row DMLs into per-table `dmlPage` chunks while buffered, pauses ahead partitions (and serializes tied minimum-watermark partitions, keeping Partition 0 active when DDLs gate flush under `PartitionZero`) under memory pressure (accounting for both `conductor` buffers and active `writer` dedup keys), coordinates schema cache GC, and drives `source` commits as $C$ advances. Startup configures `GOMEMLIMIT` to 80% of container cgroup or host memory when `GOMEMLIMIT` is unset.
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

- **Scoped `DDL Barrier` (`ddlBarrier`)**: Each pending DDL blocks only its affected scope in `readyHeap`, allowing unrelated tables to continue flushing:
  - Table-scoped DDLs (`CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `TRUNCATE TABLE`, `RENAME TABLE`, `EXCHANGE PARTITION`, `CREATE TABLE ... LIKE ...`, `CREATE TABLE` with `FOREIGN KEY ... REFERENCES`) block only the referenced tables.
  - Schema-scoped DDLs (`CREATE DATABASE`, `DROP DATABASE`, `ALTER DATABASE`) block tables in that database.
  - Global DDLs (`CREATE VIEW` or `InfluenceTypeAll`) block all tables.
- **DML flush conditions**: A DML entry in `readyHeap` is eligible to flush as soon as nothing blocks it:
  1. No pending DDL blocking its table has `ddl.commit-ts < dml.commit-ts`.
  2. For `simple` protocol, that table has no parked schema-missing rows in `waiting`.
  3. Writer in-flight capacity permits submission.
  4. `WatermarkGate` adds watermark gating whenever single-stream ordering guarantees do not hold:
     - **`PartitionZero` (`WatermarkGatePartitionZero`)**: Kafka `PartitionZero` protocols (`canal` and `canal-json`) using single-table-per-partition routing (`default` or `table`, or single-partition topics), where upstream writes all DDLs exclusively to partition 0 while each table's DMLs arrive in order from a single partition; DMLs and independent `CREATE` DDLs require `commit-ts` $\le W_{0,\text{eff}}$ (partition 0's watermark bounded by `minWaitingTs - 1`) without waiting for slow partitions, whereas modifying DDLs and external offset commits continue to wait on $W_{\text{eff}}$. See [Partition-0 DDL Watermark Gating and Pacing](2026-12-04-consumer-partition-zero-gating-and-pacing.md).
     - **`global` (`WatermarkGateGlobal`, `RequireWatermarkGate`)**: requires `dml.commit-ts` $\le W_{\text{eff}}$ across all streams:
       - Pulsar (all protocols): Pulsar Sink `ddl_producer.syncBroadcastMessage` sends a single unkeyed DDL or watermark message routed round-robin to one partition; consumers must consume and merge all topic partitions together (`pulsarReader` uses one subscription covering every partition), because independent per-partition consumers would miss DDLs routed to other partitions. `RequireWatermarkGate` preserves legacy $W_{\text{eff}}$ gating (DMLs wait for $W_{\text{eff}}$), while true per-partition DDL/watermark delivery remains a Pulsar Sink responsibility.
       - Multi-partition Kafka topics configured with splitting partition rules (`ts`, `columns`, `index-value`, `rowid`), where same-table causal changes or split updates span multiple partitions (even on `canal` / `canal-json`).
       - Cloud Storage when `enable-table-across-nodes` is enabled or a table version contains files from multiple `DispatcherID`s, where split/merge/move or PK changes can separate related rows across `DispatcherID` spans.
  - For Kafka `PartitionAll` protocols (`open`, `simple`, `avro`, `debezium`, `debezium-avro`) using single-table-per-partition routing (`default` or `table`, or single-partition topics), upstream broadcasts DDLs to all partitions before subsequent DMLs; for Cloud Storage, `storageReader` emits schema DDLs before data files in `TableVersion` order, so single-dispatcher files can bypass $W_{\text{eff}}$ while the conductor-wide gate remains `WatermarkGateNone` (no `enable-table-across-nodes` and no multi-dispatcher table version seen). When `WatermarkGateNone` is active, conditions 1–3 suffice without waiting on $W_{\text{eff}}$.
- **DDL readiness**:
  - Independent `CREATE DATABASE` and `CREATE TABLE` DDLs (without `LIKE` or `FOREIGN KEY ... REFERENCES` dependencies) may execute once no earlier conflicting DDL precedes them and `WatermarkGate` permits (`WatermarkGateNone`, or `commit-ts` $\le W_{0,\text{eff}}$ under `WatermarkGatePartitionZero`; under `WatermarkGateGlobal`, they wait for $W_{\text{eff}}$).
  - Modifying DDLs (`ALTER`, `DROP`, `TRUNCATE`, `RENAME`, `CREATE TABLE ... LIKE ...` or `FOREIGN KEY ... REFERENCES`) always require $W_{\text{eff}} \ge \text{ddl.commit-ts}$ and persistence of all earlier DMLs for affected tables.
- **Checkpointing and buffered memory**:
  - Persisted Checkpoint $C$, external offset commits, and schema cache reclamation always remain bounded by $W_{\text{eff}}$.
  - While DMLs wait (behind a blocking DDL, a pending schema lookup, $W_{0,\text{eff}}$ under `PartitionZero`, or $W_{\text{eff}}$ under `global`), `conductor` packs single-row `DMLEvent`s into per-table multi-row `dmlPage` chunks and returns decoder pooled chunks immediately.
- **Concurrent execution with row-level order**: Eligible tables and rows dispatch concurrently through the downstream sink, while same-table same-`commit-ts` rows preserve row order (`DELETE` before `UPDATE` before `INSERT`). Once a ready DDL is selected in `writer.Flush`, `conductor` drains the buffered DML batch and executes the DDL synchronously before resuming the next dispatch round.

---

### Schema Lifecycle and Deduplication

- **Shared multi-version schema cache**: Decoders share a versioned `TableInfoProvider` so schema updates from `DDL` and `Bootstrap` messages are visible across all concurrent decoders. As $W_{\text{eff}}$ advances, `conductor` notifies the cache to reclaim expired schema versions below $W_{\text{eff}}$. Before querying historical schemas or parking a DML in the waiting table, decoders skip stale replay events whose `commit-ts` is already covered by the reclaimed watermark, filtering directly on `commit-ts` without requiring table schemas.
- **Broadcast DDL deduplication and ordering**: Because Kafka `PartitionAll` protocols broadcast identical DDLs across partitions, schema decoding and deduplication split responsibilities across two stages:
  1. At `decoder group`: each DDL or `Bootstrap` message synchronously updates the shared schema cache, forwards non-empty DDLs plus `Simple` `Bootstrap` events along its partition's submission slot in `decode.Group.Output`, and drops query-empty non-`Simple` DDLs;
  2. At `conductor`: `Conductor.accept` wakes any `waiting` DMLs on the updated schema (skipping downstream DDL execution for `Bootstrap`) and deduplicates broadcast DDLs serially by `ddl.Key` in submission order, admitting the first copy into `pendingDDL` and retaining the DDL's `commit-ts` as the partition marker on duplicate copies so source offsets still stay behind the DDL without allowing later DMLs on an earlier-submitted partition to leapfrog ahead.
- **Fail-fast error handling**: Unrecoverable decoding errors or downstream write failures abort the pipeline immediately without advancing $C$ or committing unpersisted offsets; as a test and verification tool, the Consumer itself does not support cross-restart recovery.
- **Three-layer replay deduplication and sink batching**: `writer` passes ready DML events directly to the downstream DB sink for native batching and filters duplicate events via three checks:
  1. Drops events with `commit-ts <= C` (or per-table durable checkpoint $C_T$ for single-partition tables) as already durable;
  2. Tracks written Handle keys per table in `tableMutations`, reclaiming keys with `commit-ts <= C` once $C$ advances and reclaiming keys with `commit-ts <= C_T` on partitioned sources (`Partitions() > 0`) when a single-partition table's own stream watermark advances ahead of global $C$ (Cloud Storage reports `Partitions() == 0` and uses global $C$ directly);
  3. Retains an in-memory `(commit-ts, schema, table, query)` set for executed DDLs so non-idempotent DDLs never re-execute across replay windows.

---

### Benefits

- **Source- and routing-aware consistency**: Flushing unblocked DMLs directly for Kafka `PartitionAll` protocols with single-table-per-partition routing, and for single-dispatcher Cloud Storage while conductor-wide gate remains `WatermarkGateNone`, and gating `PartitionZero` single-table streams on $W_{0,\text{eff}}$ while retaining global `RequireWatermarkGate` for Pulsar, splitting partitioners, and split-table storage—avoids unnecessary watermark stalls without relaxing causal order, scoped `DDL Barrier`, or $C$-driven offset confirmation.
- **High throughput without sacrificing safety**: Concurrent decoding and cross-table/cross-row dispatch avoid single-partition or whole-table bottlenecks while keeping per-row order and `DDL Barrier` invariants intact.
- **Safe deduplication**: Bounding $C$ by downstream persistence callbacks and pairing offset commits with `writer` deduplication handles duplicate events cleanly within a Consumer run.
