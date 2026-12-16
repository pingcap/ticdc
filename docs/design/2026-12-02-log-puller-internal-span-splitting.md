# Log Puller Internal Span Splitting

A single dispatcher can own a table range spanning millions of TiKV Regions.
The Log Puller can divide that range into **child spans** that process events
independently. The caller still owns one **logical subscription** with one ID,
one event consumer, and one resolved timestamp for the entire range.

## 1. Why split inside the puller?

The motivating workload had about 1.5 million Regions and 200 MB/s of traffic
on a table that could not be split across dispatchers. Its resolved timestamp
persistently lagged behind the upstream.

With one event processing path, an asynchronous write to EventStore can block
the next batch from any Region in the subscription. Computing progress for the
span also requires tracking the minimum across all its Regions. Giving each
child its own event path, buffer, and Region range lock lets other children
continue while one waits for a write. Each child computes progress over a
smaller range.

Splitting inside the puller leaves dispatcher placement unchanged. The puller
preserves three invariants for the caller.

- Every key in the original range belongs to **exactly one child**, even as
  TiKV splits and merges Regions.
- The parent reports the **minimum consumed progress** across all children.
- The caller can cancel the entire subscription by its **original ID** at any
  point, including while the puller is choosing boundaries.

## 2. Split policy

The policy applies to each `Subscribe` call, which may cover only part of a
table. The subscription client reads the [server settings](../../server.toml)
at construction. All changefeeds using that client share the following defaults.

```toml
[debug.puller.span-split]
enabled = true
region-threshold = 500000
region-count-per-span = 100000
```

The puller splits a subscription only when its Region count **exceeds both**
`region-threshold` and `region-count-per-span`. With the defaults, a
subscription covering exactly 500,000 Regions keeps one span. A subscription
covering 1.5 million Regions gets 15 children with 100,000 Regions each.
A subscription recreated on another server uses that server's policy.

To skip the planning pass and keep the original span, set
`debug.puller.span-split.enabled = false`. Even when splitting is disabled,
`region-threshold` must be at least 200,000 and `region-count-per-span` must
be at least 100,000. The last span may contain fewer Regions than the target.

## 3. Planning and activation

The puller records the caller's ID before queuing asynchronous initialization.
A bounded queue and a limit on concurrent initializations apply backpressure
when many subscriptions start together.

### Choosing boundaries

The planner walks Region metadata in key order, loading one batch at a time.
It retries load failures and gaps from the first uncovered key. For a target
of K Regions per span, it records a boundary after every K Regions. The first
and last spans use the original subscription's start and end keys, even if
those keys fall inside Regions.

For example, suppose the subscription covers `[a,z)`, the threshold is four
Regions, and the target is three. The planner observes seven Regions.

| Child | Regions in key order | Child range |
| --- | --- | --- |
| A | `[a,d)`, `[d,h)`, `[h,m)` | `[a,m)` |
| B | `[m,p)`, `[p,r)`, `[r,t)` | `[m,t)` |
| C | `[t,z)` | `[t,z)` |

The planner can choose these boundaries in one pass without retaining the
full Region list. The trade-off is a potentially small last child, such as C.
If the count stays at or below the threshold, the planner discards all
candidate boundaries.

### Registering the complete range

Planning reads metadata only. Once the plan is complete, the puller registers
the selected spans before scheduling the first Region request. This ensures
that a fast child cannot advance the parent while another child is still
missing from the progress calculation.

An unsplit subscription receives events under the caller's ID. For a split
subscription, only the children receive Region events. Each gets a fresh ID
from the same process-wide allocator as the caller and inherits the original
`startTs`, BDR filtering, scan priority policy, and resolved timestamp interval.
The parent retains the caller's ID, range, and callbacks.

Only the key boundaries pass from planning to scheduling. The scheduler
discovers the current Regions for each selected range, so the planner can
work without a consistent snapshot of TiKV topology. The boundaries stay
fixed for the subscription's lifetime, even if Region counts change before
the first request or during recovery.

## 4. Coverage through Region splits and merges

Each TiKV request covers the intersection of the current Region and the owning
child span. TiKV filters events using the request's `StartKey` and `EndKey`.
The puller routes events by the pair `(subscriptionID, regionID)`.

Suppose TiKV merges `[h,m)` and `[m,p)` from the example into Region R.
The two children now request different parts of the same Region.

| Child | Request ID | Region | Requested range |
| --- | --- | --- | --- |
| A | A's subscription ID | R | `[h,m)` |
| B | B's subscription ID | R | `[m,p)` |

The half-open ranges assign key `m` only to B. The same intersection rule
applies when a Region splits or a retry discovers a different layout. The
puller can recover each child independently without moving boundaries or
deduplicating events across children.

During recovery, the child's range lock retains progress for uncovered keys.
If only one replacement Region has caught up, the remaining range still
constrains the child's resolved timestamp and therefore the parent's.

## 5. Event delivery and resolved timestamps

```mermaid
flowchart LR
    A["A [a,m)"] -->|batches| D[Shared event consumer]
    B["B [m,t)"] -->|batches| D
    C["C [t,z)"] -->|batches| D
    A -->|consumed progress| M[Minimum across all children]
    B -->|consumed progress| M
    C -->|consumed progress| M
    M --> P[Parent resolved timestamp]
```

### Independent completion

The puller serializes calls to the original event consumer. Once a call
returns, another child can submit a batch even if the first batch is still
being processed. A slow synchronous call can still delay all children.

- If the consumer returns `false`, the child can report the batch's progress
  immediately.
- If the consumer returns `true`, the child waits for the completion callback
  before reporting that progress and processing the next batch.

Batches from different children may interleave. For example, a transaction
that writes keys in A and B can reach the consumer in separate batches.
EventStore stores both under the original subscription ID in the same Pebble
DB. The parent resolved timestamp tells the caller how far the entire range
has progressed.

### Computing safe progress

A child may observe a resolved timestamp from TiKV before the consumer has
finished writing the corresponding events. Its diagnostic resolved timestamp
can therefore run ahead of its **consumed progress**, the timestamp it reports
after the consumer finishes. Only the latter is safe to publish.

The parent waits for a first report from every child before publishing the
minimum. This distinguishes a child that has reported `startTs` from one
that has yet to initialize. In the example below, `startTs = 100` and the
columns for A, B, and C show their latest consumed progress.

| Event | A | B | C | Parent resolved timestamp |
| --- | --- | --- | --- | --- |
| A and B report, C is still initializing | 100 | 130 | — | No report |
| C reports while A's write through 140 is pending | 100 | 130 | 150 | 100 |
| B advances independently | 100 | 160 | 150 | 100 |
| A's write completes | 140 | 160 | 150 | 140 |

The first published value may equal `startTs`. Subsequent values must increase.
A single publisher per split subscription reads the latest progress of every
child and calls the parent callback in order. Children record their progress
and signal the publisher without waiting for it. Multiple signals can share
one minimum calculation because the latest values remain available. This can
skip intermediate timestamps without dropping data batches or completions.

The parent publishes the first minimum immediately. In normal mode it waits
at least the configured advance interval between notifications, even when
children report at different times. If progress arrives early, the publisher
recomputes the minimum at the deadline without waiting for another report.
Low-latency mode sets the interval to zero and skips this wait.

## 6. Cancellation and cleanup

Activation and cancellation are mutually exclusive. If cancellation wins,
a queued or completed plan cannot create event paths. If activation wins,
cancellation sees the complete set of registered spans.

| State at cancellation | Action | When the caller's ID is removed |
| --- | --- | --- |
| Queued or planning | Mark the subscription stopped and discard any plan. | Immediately |
| Active, unsplit | Deregister the original span's Region requests. | When its ranges drain |
| Active, split | Stop the publisher and deregister every child's Region requests. | When the last child's ranges drain |

As each span releases its last Region range, the puller removes its event path.
Stopping a child can trigger this cleanup synchronously, so the parent releases
the lock protecting child membership before stopping individual children.

`Unsubscribe` returns without waiting for outstanding consumer completions or
the publisher to exit. This allows the progress callback to cancel its own
subscription. Late completions cannot advance a stopped parent. A callback
already in progress may finish after cancellation.

## 7. Resource costs and limits

Enabling splitting adds one full **metadata pass** at startup even below the
threshold. It adds no TiKV data scan. For N Regions and target size K, the
planner retains up to ⌈N/K⌉ candidate ranges plus one batch of metadata. The
shared Region cache and active Region state still scale with N.

Each child adds an event path, buffer, range lock, and progress entry.
Recording progress costs O(1) per report. Computing the minimum costs O(S)
for S children. A smaller target reduces the Region count per path but
increases the number of paths and aggregation work.

Children share workers, scan admission, and the
[puller memory quota](2026-08-12-ticdc-log-puller-memory-quota.md).
Splitting by Region count cannot guarantee balanced write traffic or spread a
single subscription's writes across Pebble DBs. The slowest child still
limits progress for the entire range.
