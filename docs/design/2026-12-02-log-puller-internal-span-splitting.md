# Log Puller Internal Span Splitting

This document describes the implemented server-level mechanism for pulling one
large subscription through several internal key ranges. The caller keeps one
subscription ID, one event consumer, and one resolved timestamp for its original
range. The puller gives each internal range its own Region tracking and event
processing path, then combines their consumed progress.

## 1. Motivation and scope

A table that cannot be split at the dispatcher level can still cover a very
large number of TiKV Regions. The motivating workload has approximately
1.5 million Regions and 200 MB/s of traffic, with persistent puller resolved-ts
lag. These figures describe the workload that motivated the change; they are
not a benchmark result for this implementation.

Previously, one subscribed span held the Region range lock and event buffer
for the entire range and used one dynamic-stream path. An asynchronous consumer
completion could hold up that path, and span-wide progress calculations covered
all its Regions. Internal splitting reduces the number of Regions in each such
span and allows other paths to continue while one awaits consumer completion.

The change is owned by `logservice/logpuller`. Maintainer dispatcher placement,
EventStore subscription identity and storage, TiKV data-scan behavior, scan
admission, and downstream transaction handling retain their existing mechanisms.
All children share the client's memory quota and request scheduling resources.

Splitting does not reduce the total number of Regions or the incoming data rate.
The original subscription's resolved timestamp still depends on its slowest
child. The implementation does not promise a throughput increase proportional
to the number of children.

## 2. Configuration

The public server configuration is defined by
[`PullerSplitConfig`](../../pkg/config/puller.go) and illustrated in
[`server.toml`](../../server.toml):

```toml
[puller]
enable-span-split = false
region-threshold = 500000
region-count-per-span = 100000
```

| Setting | Meaning |
| --- | --- |
| `enable-span-split` | Enables Region discovery for the initial split decision. Disabled by default. |
| `region-threshold` | Split only when the original subscription covers strictly more Regions than this value. |
| `region-count-per-span` | Target Region count for each internal span when its boundaries are selected. |

Both counts must be positive, and `region-count-per-span` must not exceed
`region-threshold`. Validation applies even when the feature is disabled.

The subscription client copies these settings at construction. They apply to
new subscriptions for all changefeeds using that client. They are outside
`[debug.puller]` and are not changefeed settings. Servers should use consistent
settings so a change in subscription placement does not change the policy.
There is no runtime rebalance or reconfiguration of an existing subscription.

This is a server resource policy: the caller's range and output contract remain
the same while local Region tracking granularity changes. The public switch,
split threshold, and separate per-span target allow controlled rollout.

With splitting enabled and the defaults above, exactly 500,000 Regions retain
one span; 1,500,000 Regions produce 15 internal spans. The original range can
already be a portion of a table: the policy applies to each Subscribe call.

## 3. Subscription model and identity

| Object | Responsibility |
| --- | --- |
| `logicalSubscription` | Represents one Subscribe call, plans its ranges, and holds the activation state shared by the client's activation and cancellation paths. |
| `subscribedSpan` | Holds a key range's Region range lock, event buffer, start timestamp, and callbacks. Registered instances receive Region events. |
| `spanSplitPlan` | Counts Regions and retains candidate child boundaries for one original range. |
| `splitSubscription` | Groups the children, forwards their events to the original consumer, aggregates consumed progress, and coordinates their removal. |

`logicalSubscriptions` maps the caller's ID to one stable
`logicalSubscription`. The entry remains the same while the subscription is
queued, planning, active, or stopping. There is no separate pending-subscription
map or map-to-map transition during activation.

The existing `spanRegistry` contains the spans actually receiving Region events.
An unsplit subscription registers its original span. A split subscription
registers only its children; the original `subscribedSpan` retains the caller's
range, callbacks, and cancellation flag.

For example, a caller ID of 100 can identify a logical subscription whose
internal spans use IDs 101 through 115. The caller continues to cancel ID 100.
Every child receives a fresh ID, including the first child.

Callers and children obtain IDs through `AllocSubscriptionID`, which uses one
package-level `atomic.Uint64`. EventStore and the DDL fetcher already use this
allocator. Allocation is shared across client instances in the same process;
concurrent caller and child allocations can interleave without collisions.
IDs need not be consecutive within a group. This guarantee requires callers to
use the allocator rather than inventing IDs passed directly to Subscribe.

## 4. Initialization and Region scheduling

```mermaid
flowchart TD
    A[Subscribe: register logical subscription] --> B[subscriptionCh]
    B --> C[logicalSubscription.planSpans]
    C --> D{Splitting enabled?}
    D -->|No| E[Select original span]
    D -->|Yes| F[Count Regions and record candidate boundaries]
    F --> G{Region count exceeds threshold?}
    G -->|No| E
    G -->|Yes| H[Select internal spans]
    E --> I[subscriptionClient: activate all selected spans]
    H --> I
    I --> J[Ordinary range tasks in rangeTaskCh]
    J --> K[Existing Region discovery and request scheduling]
```

Subscribe stores the logical subscription before enqueueing it. Initialization
is asynchronous for both enabled and disabled configurations. `subscriptionCh`
has capacity 1024, and `handleSubscriptions` limits concurrent initialization to
1024 tasks. A full queue applies backpressure to Subscribe.

Once initialization has selected the spans, `subscriptionClient.activateSubscription`
registers all their event paths and Region tracking before any initial Region
task is submitted. Each child inherits the original startTs, BDR filtering,
base scan priority, resolved-ts advance interval, and priority-policy lag threshold.

`logicalSubscription.planSpans` receives the Region cache and split configuration,
and returns key ranges and the observed Region count. Planning only reads
metadata; it does not create child subscriptions, register event paths, or submit
tasks. `handleSubscriptions` passes the ranges to `activateSubscription`, then
converts each activated span to an ordinary `rangeTask` and submits it to the
client queue. Activation checks the stopped flag under the same mutex used by
Unsubscribe, so cancellation between planning and activation registers nothing.
The logical subscription has no dependency on `subscriptionClient` or an
initialization interface. Resource registration, cancellation, queue backpressure,
and task construction belong to the client. `handleRangeTasks` only
discovers Regions and schedules requests for these concrete ranges. It has no
logical-subscription field or split-planning branch.
Its existing concurrency limit is independent of the initialization limit.

### Region enumeration and boundary selection

Region enumeration lives in `region_discovery.go` as package functions with an
explicit Region cache dependency. `forEachRegion` takes a subscribed span and
visits its full range, obtaining the range, subscription ID, and stopped flag
from that object. Scheduling and retry
tasks use `forEachRegionInRange` with explicit bounds, which may cover only part
of the owning span. Both use `RegionCache.BatchLoadRegionsWithKeyRange` with a
batch limit of 1024. The traversal visits a contiguous cover in key order,
retries gaps and load errors, and observes context cancellation and the
subscription's stopped flag.
Planning uses the visitor to count Regions; scheduling uses it to create
Region requests.

`spanSplitPlan.originalSpan` is the original range, including its table and
keyspace IDs. `startKey` is the beginning of the next candidate child. Each
`region-count-per-span` Regions, the plan copies the boundary keys into a new
`TableSpan`. Boundaries are clipped to the original end key. After discovery,
`finish` returns either the original range or the candidates plus any tail.

The current algorithm fills spans to the target count and leaves a potentially
smaller final span. For 1,500,001 Regions with a target of 100,000, it produces
15 spans of 100,000 Regions and a tail of one Region, based on the observed
layout. It does not evenly distribute that total across 16 spans. Even
distribution would require changing the planning algorithm; it is not provided
by the present implementation.

Even distribution requires knowing the total before choosing boundaries. It
could retain the full Region list, or count first and select boundaries in a
second traversal. Those options trade temporary metadata retention against
another discovery pass; neither is implemented here.

The boundaries remain fixed after initialization. Region counts are observations
made during traversal, not a transactionally frozen snapshot of TiKV topology.
Subsequent Region changes can alter the counts within each fixed range.

Planning retains candidate boundaries rather than a full Region slice. However,
the underlying calls still populate the shared RegionCache. After planning,
ordinary Region scheduling traverses the selected ranges again, so enabling the
feature adds a complete metadata discovery pass even below the split threshold.
This pass reads Region metadata and does not perform another TiKV data scan.

The maintainer's
[`regionCountSplitter`](../../maintainer/split/region_count_splitter.go) uses
`LoadRegionsInKeyRange`, which wraps repeated batch loads and returns a complete
Region slice for its evenly distributed split calculation. Using the batch
interface here reuses puller discovery and permits processing each batch without
retaining that full slice. Both interfaces still enumerate Region metadata.

## 5. Event delivery and consumed progress

Each child has its own RangeLock, KV event cache, and dynamic-stream path. A
path provides independent ordering and waiting for its events; it does not
imply a dedicated worker or goroutine per child.

The children's data callbacks call `splitSubscription.consume`, which invokes
the original consumer. `consumeMu` serializes these invocations and is released
when the consumer returns. It is not held until asynchronous processing finishes.

The existing consumer contract is preserved:

- Returning `true` means the event handler waits for the supplied completion
  callback before reporting that batch's progress and waking the child's path.
- Returning `false` lets the event handler complete the batch immediately.

Thus child A can await a completion callback while child B processes another
batch. A slow synchronous invocation of the shared consumer can still hold
`consumeMu` and delay the other children. All events continue to use the
original EventStore consumer and storage identity.

`splitSubscription.updateProgress` receives progress through each child's
existing `advanceResolvedTs` callback. For a batch requiring asynchronous
consumption, the event handler invokes this callback after consumer completion.
It updates the child's consumed progress under `mu`, then sends a nonblocking
notification to a channel with capacity one. The latest timestamps remain in
the child state, so multiple notifications can be coalesced without losing
progress. Data batches and their completion callbacks are not coalesced here.

Each active split subscription starts one progress goroutine after registering
all children. Its `run` loop receives notifications and calls `advanceResolvedTs`
to compute and publish the aggregate. Child completion callbacks do not compute
the minimum or invoke the original progress callback. They can return and wake
their event paths even while the original progress callback is still running.
An unsplit subscription does not create this goroutine.

Aggregation uses consumed-progress reports rather than directly reading the
Region range locks or the child's diagnostic resolved-ts field.

Each child starts with startTs and a `ready=false` marker. The first report sets
`ready=true`. The parent reports no resolved timestamp until every child has
reported at least once, then reports the minimum consumed progress:

```text
Children A=1200, B=1300, C=1400 -> parent reports 1200
B advances to 1500            -> parent remains at 1200
A advances to 1250            -> parent reports 1250
```

Child progress is monotonically increased. The first aggregate report may equal
startTs; subsequent reports must exceed the previously reported minimum.
Only the progress goroutine accesses the last reported aggregate and invokes
the caller's progress callback, preserving notification order without a second
progress mutex. Coalescing can skip intermediate timestamps; the next report
reflects the latest minimum once all children are ready. There is no polling
interval or intentional timer delay.

## 6. Region split, merge, and key-range correctness

Child spans form adjacent, non-overlapping half-open ranges covering the
original subscription. Every Region request uses the intersection of its
Region range and its child's range. The intersection is carried in the TiKV
ChangeDataRequest's StartKey and EndKey.

For example, children A=`[a,m)` and B=`[m,z)` can later share a merged Region
R=`[h,t)`. Their requests then have the same Region ID but different request IDs
and ranges:

| Child | Region | Requested range |
| --- | --- | --- |
| A | R | `[h,m)` |
| B | R | `[m,t)` |

The key `m` belongs only to B. The protocol relies on TiKV filtering events to
the requested key range. Puller state and event routing use the pair
`(subscriptionID, regionID)`, allowing the same Region to belong to multiple
independent requests. Region recovery retains the owning child and recomputes
intersections when rediscovering Regions. The aggregation layer adds no data
deduplication and preserves the existing retry semantics.

## 7. Cancellation and removal

Registration and activation are separate. A logical subscription is discoverable
by Unsubscribe as soon as Subscribe stores it, including before initialization.
`logicalSubscription.mu` serializes activation with cancellation:

| State when canceled | Action | Removal of logical entry |
| --- | --- | --- |
| Queued or planning, `active=false` | Mark the original span stopped. | Immediate conditional removal. |
| Active, unsplit | Stop the original span through the existing Region deregistration path. | After its Region ranges drain. |
| Active, split | Mark the parent stopped and stop every child. | After all children drain. |

If cancellation acquires the lock first, a later activation sees the stopped
flag and registers nothing. If activation acquires it first, cancellation sees
the complete registered set and stops that set. A queued initializer may retain
the object after its map entry is removed; the stopped flag prevents it from
recreating event paths.

`onTableDrained` removes a span's event path and `spanRegistry` entry. For a
child, it also removes that child from `splitSubscription.children`. Once the
parent is stopped and the child set is empty, the original logical entry is
removed. Deletion checks object identity and uses `CompareAndDelete`, so an old
cleanup does not unconditionally delete whichever entry currently has that ID.
This does not establish support for duplicate concurrent Subscribe calls with
the same ID.

The locks have distinct responsibilities:

| Lock | Protected behavior |
| --- | --- |
| `logicalSubscription.mu` | Activation, the active/split fields, and cancellation's choice of cleanup path. |
| `splitSubscription.mu` | Child membership and per-child consumed progress. |
| `consumeMu` | Invocation of the shared event consumer. |

Progress reporting releases the child-state mutex before invoking caller code,
which may call Unsubscribe. Inline consumer completion only records progress
and sends a nonblocking notification, allowing it to return while `consumeMu`
is held. Child stopping happens outside the child-state mutex because an empty
RangeLock can synchronously call back into `drained`.

Stopping the group closes its stop channel once, under the same mutex and
stopped-state transition used for child cleanup. The progress goroutine exits
on that signal or client-context cancellation. The notification channel remains
open, so a delayed completion cannot send to a closed channel. Unsubscribe does
not wait for the goroutine, allowing the original progress callback to cancel
its own subscription without waiting on itself.

Unsubscribe remains asynchronous. Draining concerns Region range ownership and
event-path removal; it does not wait for all outstanding EventStore completion
callbacks. Such callbacks can retain objects after removal. Progress updates
check the parent's stopped state, but cancellation does not join callbacks that
have already entered caller code. Client Close retains the existing lifecycle.

## 8. Observability and resource cost

Successful splitting logs the original subscription ID, table ID, observed
Region count, and child count. The existing puller debug snapshot lists actual
registered spans. Child entries include `parent_subscription_id`; unsplit
entries omit that field.

```text
GET /debug/puller?subscription_limit=20&region_limit=1&keyspace=default
```

The API returns a bounded selection of the slowest local subscriptions, capped
at 20. Large groups may not be fully represented in one snapshot. A child's
`initialized` and diagnostic resolved-ts fields do not by themselves prove that
all consumer writes are complete. End-to-end checks also need the changefeed
checkpoint and downstream data.

For N Regions and S children, the planner retains O(S) boundary records plus
temporary batch metadata. The shared RegionCache and the eventual Region states
still scale with N. Each child adds an event path, a buffer, and progress state.
Each split group also owns one progress goroutine and its notification/stop
channels. Recording a child's progress takes O(1) work; each aggregate update
scans S child progress entries, with repeated notifications coalesced. Region-wide
calculations within a child cover a smaller range, but total CPU and memory
savings depend on the workload. Strict balancing by Region count, balancing by
traffic, and dynamic child resizing remain outside this implementation.

## 9. Implementation and validation

| File | Role |
| --- | --- |
| [`logical_subscription.go`](../../logservice/logpuller/logical_subscription.go) | Logical subscription state and metadata-only range planning. |
| [`split_subscription.go`](../../logservice/logpuller/split_subscription.go) | Boundary planning, child creation, forwarding, progress aggregation, and group cleanup. |
| [`region_discovery.go`](../../logservice/logpuller/region_discovery.go) | Batched Region enumeration and metadata retry shared by planning and request scheduling. |
| [`subscription_client.go`](../../logservice/logpuller/subscription_client.go) | Subscribe/Unsubscribe entry points, initialization queue processing, span activation, Region request scheduling, and drain callbacks. |
| [`debug.go`](../../logservice/logpuller/debug.go) | Child-to-parent debug identity. |

Focused unit tests cover configuration validation, threshold boundaries,
continuous range coverage, child IDs and inherited settings, cancellation
before planning, between planning and activation, and after activation;
side-effect-free planning, retry subrange discovery, concurrent activation/cancellation,
blocked queue cancellation, asynchronous and inline completion, concurrent progress, and
independent dynamic-stream paths. They also simulate replacement Regions within
a child and verify that incomplete recovery holds back the aggregate.
The concurrent-progress test blocks the original callback while children report
new progress and acknowledge inline, then verifies that the single publisher
reports the latest minimum and can unsubscribe from its own callback.

The MySQL integration case
[`puller_span_split`](../../tests/integration_tests/puller_span_split/run.sh)
uses one CDC server, one table, four explicitly created Regions, and 12 rows.
It sets the Region threshold and per-span target to 2 and disables maintainer
table splitting. It then:

1. Confirms multiple initialized children with unique IDs and one parent through
   the debug API, while the dispatcher count remains one table plus its trigger.
2. Verifies rows committed after startTs and before feed creation, exercising
   initial scanning across the internal ranges and their boundary keys.
3. Executes a transaction containing updates, deletes, and inserts across those
   ranges, waits for the checkpoint to pass a subsequent TSO, and compares every
   final row with its expected value.

The case is registered in MySQL light CI and has passed locally with TiDB/TiKV
8.5. The branch's logpuller package race tests have also passed. Standard entry
points are:

```sh
go test -race -tags=intest ./logservice/logpuller -count=1 -timeout=180s
make integration_test_mysql CASE=puller_span_split
```

The current tests do not directly exercise a Region merge across child
boundaries. A dedicated regression for the shared-Region example above remains
useful follow-up coverage. No 1.5-million-Region, 200-MB/s performance validation
has been completed; the small integration case establishes functional behavior.
