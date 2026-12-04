# Consumer Partition-0 DDL Watermark Gating, Pacing, and Per-Table Mutation Pruning

**Branch / Baseline**: `consumer-oom` (commit `dcfcc36ac` + PR #7057 review fixes)  
**Scope**: `cmd/consumer` (`consumer.go`, `conductor/`, `writer/`)  
**Non-Goals**: Local disk spilling and upstream TiCDC dispatch/watermark throttling are deferred.

---

## 1. Background & Live Evidence

In testbed `cdc-testbed-tps-8247184-1-347` (`kafka_chaos_canal`, 5 partitions, `canal-json`, single `consumer-0` pod with `8 GiB` memory limit and `GOMEMLIMIT=6.4 GiB`), the consumer process (`PID 56`) suffered an OOMKill (`memory.oom_control` -> `oom_kill 1`) after reaching:

- `bufferedBytes = 6.74 GB` (total ingested `17.51 GB`, `rowsPerSec = 0`, `checkpointLag = 52m50s`)
- `VmRSS > 7.0 GiB / 8 GiB` (`RssAnon > 6.9 GiB`)

Upstream TiCDC and Kafka inspection revealed why a single `TIDB_WATERMARK` gap exceeded 17.5 GB raw JSON / 6.74 GB packed DMLs:

1. **6-minute upstream pause + 78-table backlog**: `kafka-chaos-canal` was created at `20:03:45`, paused at `20:03:54`, and resumed at `20:09:38` with ~78 tables (`workload_1`, `workload_2`, `tpcc_1~3`) queued for catch-up (`add dispatcher operator` queued 60–90s).
2. **Slow dispatchers pinned global `TIDB_WATERMARK`**: `upstream-ticdc-0`/`1` logged `slow dispatcher by checkpointTs` (`lag=6m46s` on `workload_1.sbtest3`/`sbtest5`/`sbtest9`/`sbtest17`/`sbtest19`, stuck at `470911768733155346..470911770174947329`), freezing TiCDC's global `checkpointTs` (`TIDB_WATERMARK`) while fast tables (`workload_2`, `tpcc_1~3.order_line`/`stock`) wrote tens of gigabytes to Kafka.
3. **5-partition size skew under `TablePartitionGenerator`**: `P0 = 18.3 GB`, `P1 = 43.1 GB`, `P2 = 10.9 GB`, `P3 = 17.0 GB`, `P4 = 24.5 GB` (`113.9 GB` total).
4. **Measured `TIDB_WATERMARK` distribution in `P0` segments**:
   - `seg 0` (`1.07 GB`): 10 watermarks up to `470911768772476950`
   - `seg 1` (`1.07 GB`): 1 watermark (`470911770292912148`)
   - `seg 2` (`1.07 GB`): 68 watermarks (`470911772311420962..470911836431843352`)
   - `seg 3` (`1.07 GB`): 0 watermarks

Three consumer bottlenecks amplified this workload into OOM:

1. **Overly coarse global watermark gate for `canal`/`canal-json`**: Under `PartitionZero` DDL delivery + single-table-per-partition DML routing (`default`/`table`), all DDLs live exclusively on Partition 0 (`P0`). Waiting on slow partitions `P1..P4` just to release unblocked DMLs forced all buffered DMLs between two global watermarks to sit in RAM even though `P0` had already delivered DDLs far ahead (`W_0 = 470911836431843352`).
2. **Unserialized tied partitions in `pacer`**: Whenever partitions tied at `resolved == minWatermark`, `pacer.sync` resumed all tied partitions simultaneously even when buffered memory remained well above `1 GiB` (`4.19 GB -> 4.93 GB`).
3. **Global-checkpoint-only dedup pruning in `Writer`**: Flushing ahead of slow partitions without per-table `Writer.mutations` reclamation moves memory growth from `Conductor.pendingDML` into `Writer.mutations`.

---

## 2. Architecture & Invariants

### 2.1 Scheme A — `WatermarkGate` Modes & Partition-0 DDL Gating

Replace the boolean gate with a 3-mode `conductor.WatermarkGate`:

| Mode | Trigger Condition | DML Flush & Independent `CREATE` Bypass Gate | Modifying DDL & Global Checkpoint / Offset Commit |
| --- | --- | --- | --- |
| `WatermarkGateNone` | Kafka `PartitionAll` (`open`, `simple`, `avro`, `debezium`, `debezium-avro`) with single-table routing (`default`/`table`) or `partitions <= 1`; or single-dispatcher Cloud Storage (`Partitions() == 0`, per-table pruning not used since its global watermark tracks read progress directly) | Immediate (subject to DDL barrier, Simple schema `waiting`, and writer capacity) | Global `effectiveWatermark()` |
| `WatermarkGatePartitionZero` | Kafka `PartitionZero` (`canal`, `canal-json`, mapped via `helper.GetDDLDispatchRule`) with single-table routing (`default`/`table`) or `partitions <= 1` | `commitTs <= W_{0,eff}` (`pacer.partitionWatermark(0)` bounded by `minWaitingTs - 1` if non-zero), plus DDL barrier and writer capacity | Global `effectiveWatermark()` |
| `WatermarkGateGlobal` | Splitting Kafka rules (`ts`, `columns`, `index-value`, `rowid` when `partitions > 1`), Pulsar (round-robin DDL/watermark routing), or multi-dispatcher Cloud Storage (`EnableTableAcrossNodes` or dynamic file hint) | `commitTs <= effectiveWatermark()` | Global `effectiveWatermark()` |

Upgrade monotonicity (`WatermarkGateNone < WatermarkGatePartitionZero < WatermarkGateGlobal`): `SetWatermarkGate` only upgrades `c.watermarkGate` and never downgrades it. At startup, `newConsumer` logs the selected `watermarkGate` mode along with `sourceType`, `partitions`, and `protocol`.

#### Preconditions, Benefit & Safety under `WatermarkGatePartitionZero`

1. **Incident `8247184` coverage and upstream checkpoint dependency**: `$W_0$` is the latest `TIDB_WATERMARK` (`checkpointTs`) value observed on partition 0—not partition 0's Kafka read offset. In incident `8247184`, `$W_0$` (`470911836431843352`) led the pinned global watermark (`470911768733155346..470911770174947329`) by ~4.2 minutes of TSO (~11 GB of flushable data at ~2.6 GB/min), covering the entire `6.74 GB` buffer so Partition-0 gating alone avoids OOM. However, if upstream `checkpointTs` completely freezes rather than advancing ahead on fast partitions while lagging on slow partitions, `$W_0$` also freezes and Partition-0 gating cannot drain buffered DMLs.
2. **Primary safety guarantee (global modifying DDLs)**: Across all three modes, `nextReady` enforces `head.commitTs <= effectiveWatermark()` on modifying DDLs (`ALTER`, `DROP`, `TRUNCATE`, `RENAME`, `EXCHANGE PARTITION`, `CREATE TABLE ... LIKE/FK`, `CREATE VIEW`), and `WriteDDL` drains all earlier DMLs before executing. `WatermarkGatePartitionZero` relaxes only unblocked DMLs and independent `CREATE` DDLs.
3. **DDL completeness across upstream & consumer components**: In TiCDC's Kafka sink, both DDLs (`downstreamadapter/sink/kafka/sink.go:465`) and checkpoints (`downstreamadapter/sink/kafka/sink.go:521`) use the same `s.ddlProducer`, whose synchronous `SendMessage`/`SendMessages` calls `ProduceSync(...).FirstErr()` (`pkg/sink/kafka/franz_sync_producer.go`), and block events flush preceding DMLs before emitting DDLs. Therefore, seeing `TIDB_WATERMARK(X)` on partition 0 guarantees every DDL with `commitTs <= X` has already been synchronously acknowledged to partition 0 at an earlier offset.
4. **Per-table DML order and runtime config consistency**: With `default`/`table` routing (or 1 partition), every DML for table `T` arrives from one partition `p(T)` in `commitTs` order; `kafkaReader.CheckDML` verifies per-row partitioner agreement at runtime against local `--config` dispatch rules so silent multi-partition table splitting fails fast if misconfigured.
5. **External offset durability unchanged**: `observeCheckpoint` and Kafka offset commits remain strictly bounded by `min(w.Checkpoint(), pendingDDL[0].commitTs - 1)` under global `effectiveWatermark()`. On crash/restart, Kafka replays from the durable global offset.

---

### 2.2 Scheme B — Pacer Tie Serialization + Partition-0 DDL Wake-Up

In `pacer.sync(pendingBytes int64, maxWaitingTs, ddlGateTargetTs uint64)`:

```go
minIdx, minWatermark, _ := p.min()
for id, resolved := range p.watermarks {
	behindWaiting := maxWaitingTs != 0 && resolved <= maxWaitingTs
	needDDLSource := ddlGateTargetTs != 0 && id == 0 && resolved < ddlGateTargetTs
	wantPause := p.throttling && !behindWaiting && !needDDLSource && (resolved > minWatermark || id != minIdx)
	...
}
```

1. **Tied minimum serialization & memory bound**: When throttling is active (`>= pausePendingBytes` down to `<= resumePendingBytes`, defaulting to `1 GiB / 512 MiB` on multi-GiB pods and scaling down via `min(1 GiB, max(64 MiB, goMemLimit/4))` with `resume = pause / 2`), only the single lowest-ID partition at `minWatermark` (`id == minIdx`, naturally preferring `P0` when `P0` ties) stays unpaused. Tied siblings stay paused until `minIdx` advances past `minWatermark`, then advance one by one. This reduces worst-case concurrent in-memory buffering under throttling from every partition's watermark interval down to a single partition's watermark interval.
2. **Intentional throttling throughput trade-off**: Because only one tied partition reads while throttling is active (`pendingBytes >= p.pauseBytes` until draining below `p.resumeBytes`), aggregate ingestion throughput intentionally drops to roughly single-partition throughput during memory pressure so operators should treat that `rowsPerSec`/`bytesPerSec` drop as expected backpressure hysteresis.
3. **Partition-0 wake-up (`ddlGateTargetTs`)**: Under `WatermarkGatePartitionZero`, when buffered ready DMLs (`readyHeap[0].entries[0].commitTs`) or independent `CREATE` DDLs (`pendingDDL[0]` or `readyBypassDDL`) are blocked waiting for `W_0` to reach `targetTs`, `ddlGateTargetTs` equals the earliest waiting `commitTs` across `readyHeap[0]`, `pendingDDL[0]`, and `readyBypassDDL` so `P0` wakes only as far as needed to unblock progress. While `W_0 < ddlGateTargetTs`, `P0` (`needDDLSource`) stays unpaused alongside `minIdx` so `P0` advances `W_0` and immediately unlocks DML flushing on other partitions. `needDDLSource` is an intentional `pendingBytes`-exempt exception on `P0` bounded by `W_0 >= ddlGateTargetTs` (active only when `P0` already leads `minWatermark`), so large DML backlogs buffered on `P1..Pn` cannot block `P0` from delivering the DDL watermark needed to drain them. Once `W_0 >= ddlGateTargetTs`, `P0` re-pauses if still throttled and ahead.

---

### 2.3 Per-Table `Writer.mutations` Sharding & Pruning

When `WatermarkGatePartitionZero` (or `WatermarkGateNone`) flushes fast tables ahead of a stalled slow partition, global `w.checkpoint` stays pinned by the slow partition. Without per-table pruning, flushed `mutationKey` entries accumulate in RAM for every fast-table row until global `w.checkpoint` catches up.

#### Design

1. **Sharded `Writer.tableMutations` (`map[int64]*tableMutations`)**:
   - Remove `tableID` from `mutationKey`, keeping `(commitTs, rowType, handle)` inside per-table `tableMutations`:
     - `keys map[mutationKey]struct{}`
     - `minCommitTs uint64`, `bytes int64`
     - `watermark uint64`, `pending uint64`, `checkpoint uint64`
   - When `len(tm.keys) == 0`, set `tm.keys = nil` so Go immediately reclaims the hash bucket array without allocating a replacement empty map on still-active tables, and delete idle entries once `tm.checkpoint <= w.checkpoint && tm.watermark <= w.checkpoint`.
2. **Safety conditions to advance `tm.checkpoint` for table `T`**:
   - Active only when `c.watermarkGate != WatermarkGateGlobal` and `c.pacer.partitionCount() > 0` (note: Cloud Storage reports `Partitions() == 0` so per-table pruning is skipped; its global watermark already tracks read progress directly).
   - `c.tableSources[T]` records the source partition for `T` across all DML ingress paths (`acceptEvent`, `acceptPending`, and `wakeWaiting`, storing `partition >= 0` while single-partition and `-1` if `T` ever spans multiple partitions).
   - `Conductor.advanceWriter` keeps the per-future fast path `O(1)` by only calling `AdvanceTable` for `c.dirtyTableSources` unless a partition watermark (`pacer.watermarkVersion()`), DDL queue (`ddlVersion`), waiting bound (`minWaitingTs`), or `watermarkGate` changed.
   - `tableWatermark(T)` is computed from `W_{p(T)} = c.pacer.partitionWatermark(p(T))`, capped by `c.ddlSourceWatermark()` under `WatermarkGatePartitionZero` and by `c.minWaitingTs - 1` under Simple schema waiting.
   - `tablePending(T)` is the earliest of `c.pendingDML[T]` head `commitTs` and `c.minBlockingDDLTs(T, src.name)`.
   - `Writer.advanceTableCheckpoints()` sets `tm.checkpoint = max(tm.checkpoint, tableThrough)` where `tableThrough` is capped by `w.pendingDML` for `T`, `w.inFlight` for `T`, `tm.pending - 1`, and `tm.watermark`. Once `tm.checkpoint >= tm.minCommitTs`, all keys with `commitTs <= tm.checkpoint` are deleted from `tm.keys`.
   - `filterRows` checks both `dml.CommitTs <= w.checkpoint` and `dml.CommitTs <= tm.checkpoint`, dropping any late/replayed event already covered by the per-table checkpoint while retaining global `w.checkpoint` for external offset confirmation.
3. **DDL source-table lifecycle & cross-partition safety (`RENAME` / `EXCHANGE` / `DROP` / `TRUNCATE`)**:
   - Right after `WriteDDL` succeeds for `ActionRenameTable`, `ActionRenameTables`, or `ActionExchangeTablePartition` (which wait for global `effectiveWatermark()` and drain writer queues), `Conductor` clears `c.tableSources` and calls `w.ClearTableWatermarks()` so stale pre-DDL partition bindings are dropped while preserving monotonic `tm.checkpoint <= ddl.commitTs - 1` for post-rename rows on the new partition.
   - Right after `WriteDDL` succeeds for `ActionDropTable`, `ActionTruncateTable`, or `ActionDropSchema`, `Conductor` prunes matching entries (by `tableID` and schema/table name) from `c.tableSources` so long-running DDL workloads do not accumulate stale entries.

---

## 3. Walkthrough Example (3-Partition `canal-json`)

- **`P0`**: all DDLs + small table `t0` (`100 MB`)
- **`P1`**: heavy table `t1` (`tpcc_1.order_line`, `3 GB` / 10M rows)
- **`P2`**: slow table `t2` (`workload_1.sbtest3`, stuck at `W_2 = 100`)

1. **Step 1 (Scheme B — P0 priority on tie)**: `P0 = P1 = P2 = 100` with memory `>= 1 GiB`. Pacer keeps only `P0` (`minIdx = 0`) unpaused and pauses `P1, P2`. `P0` scans ahead and advances `W_0 = 500` (global `watermark` stays `100`).
2. **Step 2 (Scheme A — P1 streams through `W_0`)**: `P0` pauses (`500 > 100`) and Pacer wakes `P1` (`minIdx = 1`). `P1` reads 3 GB of `t1` rows in `commitTs = 150..480`. Because `commitTs <= W_0 (500)` and no DDL blocks `t1`, all 3 GB flush immediately to MySQL with minimal `pendingDML` buffering. (If `P0` delivered `ALTER TABLE t1@300`, `150..299` flush, `301..480` wait in `parkedDML`, and `ALTER@300` waits for `W_eff >= 300`.)
3. **Step 3 (Per-table `Writer.mutations` pruning)**: When `P1` advances `W_1 = 500` and in-flight writes finish, `P2` is still at `100` (global `w.Checkpoint() == 100`, Kafka offsets held at `100`). Because `t1` comes solely from `P1`, `AdvanceTable(t1, 500, ...)` advances `tm.checkpoint` to `500` and prunes all 10M `mutationKey` entries for `t1` (`~1.1 GB`), releasing heap immediately without waiting for `P2`.
