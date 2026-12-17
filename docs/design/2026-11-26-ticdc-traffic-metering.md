# TiCDC Traffic Metering Design

- Author(s): [3AceShowHand](https://github.com/3AceShowHand)
- Tracking Issue(s): [6204](https://github.com/pingcap/ticdc/issues/6204)

## Background

TiCDC provides per-changefeed replication traffic metering to support usage accounting and usage-based billing.

**Design Goals**:

- **Deterministic, protocol- and sink-independent metering**: identical logical data changes produce the same metered bytes across different encoding protocols and downstream sink types.
- **Follow existing control-plane messaging patterns**: reuse existing control-plane message types, communication directions, and frequencies without adding new message types or RPCs.
- **Non-intrusive to replication and cluster operations**: avoid becoming a replication bottleneck during normal synchronization and never block changefeed or cluster operational workflows (such as pause, resume, delete, and arbitrary-order rolling upgrades).
- **Accurate metering with explicit fault bounds**: guarantee accurate metering during steady-state operation while bounding deviations under abnormal failures.
- **Controlled object storage request cost**: merge per-cycle records into a single upload per minute to avoid request amplification and small-file proliferation across many keyspaces and changefeeds.

The end-to-end pipeline consists of three stages (**Metering Collection → Cross-Node Aggregation → Object Storage Reporting**), illustrated below:

```mermaid
flowchart LR
    filter["Event Filter"] --> dispatcher["Event Dispatcher (Canonical Byte Calculation)"]
    dispatcher --> flush["Event-Level PostFlush"]
    flush --> dm["DispatcherManager (dm_epoch, totalBytes)"]
    dm -- "HeartBeatRequest / MaintainerBootstrapResponse / MaintainerCloseResponse" --> maintainer["Maintainer (maintainer_epoch, totalBytes)"]
    maintainer -- "MaintainerStatus / CoordinatorBootstrapResponse" --> coordinator["Coordinator (In-Memory pendingBytes / Baselines)"]
    coordinator --> reporter["Reporter (metering_sdk)"]
    reporter --> obj["Object Storage"]
```

The sections below describe each stage along this data flow in order.

---

## Design Details

### Metering Definition and Collection

#### 1. Definition of `effective_bytes` and Canonical Byte Rules

`effective_bytes` represents the volume of effective logical data bytes replicated by a changefeed to the downstream sink. In the current version, only DML traffic is measured; DDL traffic will be added as a separate field once a suitable measurement definition is established.

Row-level metering sums the applicable logical row images:

- **Row images**: `Insert` meters the new row; `Delete` meters the old row; `Update` meters both the old row and the new row.
- **Column filtering (`column-selectors`)**: for sinks where `column-selectors` apply (such as Kafka, Pulsar, and Cloud Storage), filtered-out columns are excluded from metering; MySQL sinks ignore `column-selectors` and meter all replicated table columns. Virtual generated columns are not replicated and are excluded from metering for every sink.

Per-column byte counts are computed from decoded logical values, independent of wire encoding formats or downstream protocols:

| SQL Type | Rule | Bytes |
| --- | --- | --- |
| Any `NULL` | Fixed overhead for null values | `1` |
| `TINYINT` / `SMALLINT` / `INT24` / `INT` / `BIGINT` | Fixed integer width, ignoring `UNSIGNED` and display width | `1` / `2` / `3` / `4` / `8` |
| `FLOAT` / `DOUBLE` | Fixed floating-point width, ignoring precision modifiers | `4` / `8` |
| `YEAR` / `DATE` / `TIME` / `DATETIME` / `TIMESTAMP` | Fixed temporal width, ignoring FSP | `2` / `4` / `8` / `8` / `8` |
| `CHAR` / `VARCHAR` / `TEXT` family | Actual UTF-8 text length without padding or space trimming | Actual byte length |
| `BINARY` / `VARBINARY` / `BLOB` family | Actual binary length, preserving existing trailing `0x00` bytes in fixed-length binary columns | Actual byte length |
| `DECIMAL` | Compact byte length of the normalized decimal value | Normalized byte length |
| `BIT` | Minimum big-endian bytes after stripping leading zero bytes, at least `1` byte for zero | `max(1, trimmed bytes)` |
| `JSON` | Binary JSON payload length excluding the root type tag | Payload byte length |
| `ENUM` / `SET` | UTF-8 length of the active name string; empty names count as `0` | Name byte length |
| `VECTOR` (`float32`) | Computed by element count without dimension headers | `4 × elements` |
| Other / unenumerated SQL types | Fallback to raw decoded chunk byte length, consistent with Sink and Codec generic fallback behavior | Raw chunk byte length |

These per-value rules remain backward-stable across dependency upgrades so identical input data yields identical byte counts across versions.

#### 2. Collection Point and Confirmation Boundary

Metering executes at the common event dispatching layer without intruding into codecs or sink-specific SQL builders:

1. In the event dispatching layer, before an event is enqueued to the downstream sink (and after sink-agnostic processing such as event filtering and column pruning), `effective_bytes` is computed for the DML event using the rules above.
2. Event-level `PostFlush` serves as the confirmation boundary. Following the principle that any data event confirmed as replicated is metered, `PostFlush` adds the event's byte count into the owning `DispatcherManager`'s monotonically increasing in-memory counter `totalBytes`.
3. Downstream batch merging or cancellation, safe-mode rewrites, MQ message splitting, and compression do not alter an event's metered size; MQ sinks likewise do not meter at individual message-callback granularity.
4. Metering covers all regular sinks as well as `blackhole` and MySQL DryRun mode for testing, but excludes `redo` to avoid double-counting writes before downstream replication.

---

### Cross-Node Aggregation and Failure Recovery

#### 1. In-Memory State Model

Coordinator maintains unreported per-changefeed traffic balances (`pendingBytes`) and monotonic Maintainer baselines in memory, without modifying or persisting metering state in etcd:

- **`pendingBytes`**: incremental bytes accumulated since the last successful object storage upload that have not yet been reported.
- **`lastByChangefeed`**: latest observed `(maintainer_epoch, totalBytes)` baseline per `ChangeFeedID`, used for deduplication and bootstrap anchoring without double-counting historical totals.

Lifecycle semantics are as follows:

- **Pause, resume, and deletion**: `Pause` and `Delete` do not block on metering I/O; closing `DispatcherManager` instances report their final `(dm_epoch, totalBytes)` on `MaintainerCloseResponse` (and graceful node drains enqueue a final non-blocking `HeartBeatRequest`), Maintainer reflects the updated total in its final `MaintainerStatus`, and Coordinator preserves unreported `pendingBytes` in memory until uploaded. Paused changefeeds with zero delta are skipped on upload; `Resume` starts the newly launched Maintainer and DM from `0`, while the bumped `maintainer_epoch` lets Coordinator distinguish the resumed generation from the pre-pause baseline.
- **Deletion tracking cleanup**: when a changefeed deletion is accepted, baseline tracking (`lastByChangefeed`) for that instance is released while any remaining unreported `pendingBytes > 0` stays in memory to be included in the next periodic upload or shutdown flush and cleared upon commit.
- **Existing changefeeds**: existing changefeeds automatically participate from current cumulative totals upon bootstrap anchoring without backfilling historical traffic.

#### 2. Heartbeat Reuse and ACK-Free Cumulative Aggregation

Cross-node aggregation reuses existing upward control-plane messages without adding new RPCs, message types, or reverse ACKs:

- **Monotonic generation identifiers and Coordinator switchover fencing**:
  - `maintainer_epoch`: identifies a changefeed's Maintainer generation.
  - `dm_epoch`: non-zero `uint64` monotonically assigned by `DispatcherOrchestrator` whenever a `DispatcherManager` instance is created on a node; paired with `node.ID` so Maintainer distinguishes rebuilt DM instances on the same node and discards stale packets.
  - Coordinator failover relies on the existing election `Version` check in `CoordinatorBootstrapRequest` without adding a `coordinator_version` field to metering payloads: `MaintainerManager` verifies the new Coordinator's election `Version` and updates its target `coordinatorID` before snapshotting `CoordinatorBootstrapResponse`, keeping the old and new Coordinators on disjoint byte intervals (`<= X` and `> X`).

The protocol operates as follows:

1. **DispatcherManager (`dm_epoch`, `totalBytes`)**: each node enables DML byte collection locally when `[metering]` is configured (when disabled, `totalBytes` stays `0`). `DispatcherOrchestrator` assigns a non-zero `dm_epoch` on each `DispatcherManager` construction independently of `[metering]` enablement. On `PostFlush`, bytes add monotonically into `totalBytes`. Every `HeartBeatRequest`, `MaintainerBootstrapResponse`, and `MaintainerCloseResponse` carries `(dm_epoch, totalBytes)`.
2. **Maintainer (Bootstrap anchoring + per-node diffing)**:
   - Maintainer aggregates and forwards `metering_bytes` unconditionally without gating on local `[metering]` config.
   - On `MaintainerBootstrapResponse`, Maintainer anchors `lastByNode[from] = (resp.DmEpoch, resp.MeteringBytes)` without counting historical bytes already accumulated by surviving DMs; newly created DMs start at `0`.
   - On `HeartBeatRequest` or `MaintainerCloseResponse`: legacy or non-metering nodes report `metering_bytes == 0` and naturally contribute zero delta; defensively anchor unbootstrapped senders without adding unknown history; add `total` directly when `dm_epoch > prev.dmEpoch`; add `total - prev.lastTotal` when `dm_epoch == prev.dmEpoch && total > prev.lastTotal`; ignore duplicate/regressed/stale packets. Maintainer makes no cross-node waiting barrier and never stalls on slow or un-upgraded peers.
3. **Coordinator (Bootstrap anchoring + fail-fast on fatal metering errors)**:
   - If `[metering]` is configured, `coordinator.Run` returns an error and triggers election `resign` if `Reporter` initialization fails or if a periodic upload fails with a non-`ErrFileExists` error (after exhausting retries, or immediately for non-retryable errors such as HTTP 401/403/404), preventing silent unbilled replication.
   - On `CoordinatorBootstrapResponse`, Coordinator anchors surviving Maintainers at `(status.MaintainerEpoch, status.MeteringBytes)` without double-counting history, and anchors newly created/absent changefeeds at `(0, 0)`.
   - On subsequent `MaintainerStatus`, Coordinator diffs deltas within the same `maintainer_epoch` and counts from `0` when `maintainer_epoch` increases, accumulating increments into `pendingBytes`.

#### 3. Accuracy, Fault Bounds, and Rolling Upgrade

**Exact Metering (Zero Under-Counting, Zero Over-Counting)**:

- Steady-state DML replication.
- Control-plane packet loss, timeout retries, message reordering, and reconnections after short network partitions.
- Transient object storage retries and `ErrFileExists` deferral across whole minutes.
- Surviving-node traffic flows during `V1 -> V2` rolling upgrades.

**Bounded Under-Counting Scenarios**:

| Scenario | Cause of Under-Counting | Upper Bound |
| --- | --- | --- |
| DM node `kill -9` crash | Flushed events confirmed after the last heartbeat received by Maintainer before abrupt termination | Since last received heartbeat (`<= 1` heartbeat interval / `< 1s` under healthy delivery) |
| `Pause` / `Delete` and graceful node drain | Majority of remaining balance sent via `MaintainerCloseResponse` or final heartbeat; async or race tail during teardown | Tiny tail or `0` |
| Maintainer crash or migration | Delta flushed between old Maintainer's last `MaintainerStatus` and new Maintainer's bootstrap anchoring of surviving DMs | Sub-second to few-second switchover window |
| Coordinator graceful failover (`owner_resign`) | Switchover window until new Coordinator anchors surviving Maintainers, or bounded `10s` shutdown flush timing out under storage outage | Switchover delta (or un-flushed balance) |
| Coordinator `kill -9` crash | Unreported in-memory `pendingBytes` lost since last successful upload | `< 60s` (or full unuploaded window during prolonged storage outages) |
| Legacy (pre-metering) to new mixed-version window | Un-upgraded legacy nodes lack metering logic and report `0` | Tables hosted on legacy nodes prior to their upgrade |

**Zero Over-Counting Invariants**:

Measuring "effective data confirmed delivered to the downstream sink" treats at-least-once replayed writes after crashes as genuine downstream traffic rather than over-counting. Under this definition, steady-state, packet loss, migration, failover, rolling upgrade, and storage timeout scenarios incur **zero over-counting**, provided three invariants hold:

- **Invariant 1 (Bootstrap First-Packet Anchoring)**: taking over surviving upstream instances via `MaintainerBootstrapResponse` or `CoordinatorBootstrapResponse` initializes the `lastTotal` baseline from the bootstrap packet so pre-takeover totals are not re-counted.
- **Invariant 2 (Strict Generation Monotonicity)**: `lastTotal` resets from `0` only when a strictly higher `dm_epoch` or `maintainer_epoch` is observed; stale packets from lower generations are discarded.
- **Invariant 3 (No Cross-Minute Re-Upload of Failed Writes)**: retries within one `Upload` call target the same minute object under `OverwriteExisting = false` (catching prior persisted retries via `ErrFileExists`). After per-upload retries fail, `Reporter.Run` returns an error and triggers `resign` without carrying the failed batch into a later minute object; on cancellation, shutdown flush runs inside `Reporter.Run` and resolves any interrupted periodic upload against its original minute key within the shutdown budget before flushing remaining uncommitted deltas.

**Mixed-Version Rolling Upgrade (Arbitrary Order)**:

- Nodes act independently without cross-version gating barriers; arbitrary node upgrade orders (including Coordinator-first upgrades) are non-blocking and leave existing etcd metadata untouched.

---

### Object Storage Reporting and Configuration

#### 1. Enablement and Configuration

Traffic metering is configured statically across the cluster and is enabled whenever `[metering]` specifies a non-empty storage `type`, without deployment-mode gates or dynamic control-plane toggles. Example TOML configuration:

```toml
[metering]
type = "s3"
region = "us-west-2"
bucket = "my-metering-bucket"
prefix = "prod"
endpoint = "https://s3.us-west-2.amazonaws.com"
shared-pool-id = "1234567890123456789"

[metering.aws]
assume-role-arn = "arn:aws:iam::123456789012:role/ticdc-metering"
```

#### 2. Storage Path and Data Format

During its term, Coordinator uploads per-minute **incremental traffic deltas** for each changefeed to object storage via the Metering SDK (`github.com/pingcap/metering_sdk`), leaving final cumulative summation over time windows to the downstream billing system.

- **Object path and topology mapping**: `<prefix>/metering/ru/<minute-unix>/ticdc/<shared_pool_id>/<self_id>-<part>.json.gz`, where `shared_pool_id` maps to the physical cluster ID, `cluster_id` in `data[]` maps to the logical cluster ID (`keyspace_name`), and `changefeed` maps to the globally unique internal changefeed name.
- **File grouping and `self_id`**: `self_id` is formed as `<normalized_cluster_id>_<coordinator_version>` (replacing `-` with `_` in `cluster-id` to satisfy the SDK's path-identifier constraints). Including `coordinator_version` isolates overlapping coordinator terms so an old term cannot overwrite or collide with a new coordinator's objects under the same minute prefix. Because `cluster-id` defaults to `default`, multiple TiCDC clusters sharing the same `bucket`, `prefix`, and `shared_pool_id` must configure distinct `cluster-id` values to avoid object-name collisions. Each cycle merges all changefeeds with non-zero deltas across the cluster into a single object, avoiding timeouts and small-file explosion across many keyspaces.
- **Overwrite protection and pagination**: overwrite within the same minute is disabled (`OverwriteExisting = false`) so retries within a term cannot clobber a previously uploaded delta; if an existing-file conflict occurs, in-memory deltas are preserved and merged into the next whole-minute upload. Single-cycle pagination is disabled by default (one file per minute), while multi-`-part` splitting across `data[]` elements remains supported. The configured `prefix` is passed through directly to the Metering SDK.
- **Flat record schema**: `data[]` uses a flat schema where each entry represents one changefeed without redundant fixed category labels or internal UUIDs:

```json
{
  "timestamp": 1788912000,
  "category": "ticdc",
  "self_id": "default_1",
  "shared_pool_id": "1234567890123456789",
  "part": 0,
  "data": [
    {
      "version": "1",
      "cluster_id": "12345678901234567890",
      "changefeed": "changefeed-2035974607254523904",
      "effective_bytes": {
        "value": 104857600,
        "unit": "Bytes"
      }
    },
    {
      "version": "1",
      "cluster_id": "12345678901234567890",
      "changefeed": "changefeed-2035974607254523905",
      "effective_bytes": {
        "value": 20480,
        "unit": "Bytes"
      }
    }
  ]
}
```

#### 3. Reporting Schedule and Graceful Shutdown

- **Whole-minute scheduling and retries**: Coordinator runs a single background reporting loop on a startup-relative 60-second ticker and truncates each uploaded object timestamp to the whole minute (`reportTime.Truncate(time.Minute)`). Only changefeeds with pending delta `> 0` are included; if the entire cluster has zero pending delta, the upload is skipped. At most one upload runs at a time and missed cycles are not caught up in bursts; each upload attempt has an 8-second timeout with up to 5 total attempts (1s base, 5s max retry backoff).
- **Snapshot deduction and failure retention**: before uploading, Coordinator snapshots positive `pendingBytes`; upon success, it deducts only the uploaded snapshot (preserving concurrent heartbeat increments accumulated during upload), removes deleted changefeed entries (`removed == true`) whose balance drops to zero, and retains live changefeeds' cumulative baselines to prevent recounting historical bytes. On file conflict (`ErrFileExists`), in-memory `pendingBytes` is retained intact for the next whole-minute cycle; on terminal upload errors (non-conflict failures after exhausting retries, or non-retryable errors), `Reporter.Run` returns an error to end the Coordinator term without uploading the pending balance.
- **Best-effort final delta on deletion**: deleting a changefeed releases its baseline tracking while retaining any unreported `pendingBytes` in memory without I/O, keeping external delete operations non-blocking and avoiding extra small-file writes; these balances are merged into the next whole-minute upload or shutdown flush.
- **Graceful shutdown budget**: on exit, Coordinator performs a best-effort synchronous flush of unreported `pendingBytes` to the **next unused whole-minute timestamp** under an independent 10-second timeout before closing the reporter client (advancing the minute slot on `ErrFileExists` up to 5 attempts and stopping on non-conflict errors), keeping shutdown within the global 30-second graceful shutdown budget.

#### 4. Metrics and Error Logging

- **Prometheus metrics** (registered under `ticdc_metering_*` via `coordinator/metering`):
  - `ticdc_metering_uploaded_bytes_total` (`Counter`): cluster-level cumulative effective bytes successfully uploaded.
  - `ticdc_metering_pending_bytes{keyspace/namespace, changefeed}` (`GaugeVec`): current unreported bytes buffered in Coordinator memory per changefeed (series deleted via label removal after changefeed deletion drains to `0` and on Coordinator term close).
  - `ticdc_metering_upload_error_total{reason}` (`CounterVec`, `reason ∈ {"conflict", "failure"}`): cluster-level counts of `ErrFileExists` deferrals and terminal upload/shutdown-flush failures.
  - `ticdc_metering_upload_duration_seconds` (`Histogram`): bucketed upload latency of `uploader.Upload` calls in seconds.
- **Error-only logging**: normal uploads, empty cycles, and `ErrFileExists` deferrals emit no logs (`ErrFileExists` is recorded via `ticdc_metering_upload_error_total{reason="conflict"}`); terminal upload or shutdown-flush errors log `Error` with sensitive URL fields masked.

---

### Benefits

1. **Complete decoupling from protocols and sinks**: metering at the sink-agnostic event dispatching layer with event-level `PostFlush` confirmation avoids touching encoders or downstream SQL builders and remains invariant to batching and compression.
2. **Simple, decoupled cross-node aggregation**: reusing existing upward heartbeats and bootstrap/close responses with bootstrap anchoring and monotonic cumulative counters achieves zero new RPCs, zero reverse ACKs, and arbitrary-order rolling upgrades without double-counting.
3. **Zero metadata intrusion and minimal storage cost**: pure in-memory aggregation combined with per-minute single-file delta uploads leaves etcd untouched, avoids metadata downgrade burdens, and keeps cluster-wide object storage writes down to one request per minute.

