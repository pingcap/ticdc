# Shared Node Resource View for Dispatcher Balancing

## 1. Problem and decision

Equal dispatcher counts do not imply equal node load. Consider nine tables
distributed as three dispatchers per capture. If three hot tables happen to
share one capture, count balancing sees `3 / 3 / 3`, while traffic is concentrated
on that capture. This is especially visible when each table remains an
indivisible dispatcher. A per-changefeed view also misses work from other
changefeeds on the same node.

The Coordinator publishes a shared view of total node resource usage. Each
Maintainer combines that view with the traffic and placement of its own
dispatchers, chooses a source and destination, and creates its own move
operator. There is no Coordinator request or approval for each migration.
Subsequent node samples report the actual effect of accepted moves.

The initial resource vector contains EventStore write traffic, EventStore read
traffic, and aggregate sink traffic. Sink traffic estimates the benefit of
moving a dispatcher. EventStore traffic constrains destination selection:
subscriptions can be shared or remote, so moving a dispatcher does not imply
that the corresponding EventStore work immediately moves with it.

### Goals

- Improve placement even when dispatcher counts are already balanced.
- Include other changefeeds' work when evaluating node load.
- Keep dispatcher ownership and migration decisions local to each Maintainer.
- Reuse one sampling and publication path for additional traffic resources.
- Reduce oscillation while retaining count balancing and mixed-version progress.

### Scope

The new decision path operates on the default replication group, including
whole-table dispatchers. Existing split-group balancing remains separate.
Basic scheduling, drain scheduling, operator safety, and downstream write
admission retain their existing responsibilities.

The current design does not relocate EventStore subscriptions independently,
measure physical disk utilization, or balance CPU and memory. It assumes
comparable node capacity and provides a feedback heuristic rather than a global
optimizer or a bounded convergence time.

## 2. Ownership and data flow

Resource producers update component counters locally. `NodeStats` aggregates
these counters and computes one cached rate sample for the capture. The
Maintainer Manager reports that sample to the Coordinator, then shares the
returned node view with all local Maintainers.

| Message | Sender → receiver | Scheduling content |
| --- | --- | --- |
| `NodeHeartbeat` | Capture's Maintainer Manager → Coordinator | Cached node resource rates and sample sequence; cumulative counters remain for compatibility. |
| `NodeHeartbeatResponse` | Coordinator → each capture's Maintainer Manager | Smoothed rates for all published nodes and the view's availability status. |
| `HeartBeatRequest` | DispatcherManager through HeartbeatCollector → the owning Maintainer | Per-dispatcher placement, status, and recent sink traffic. |
| `ScheduleDispatcherRequest` | Maintainer's operator controller → source or target DispatcherManager through HeartbeatCollector | Remove the source dispatcher, then create it at the target using the existing operator lifecycle. |

The next node samples and dispatcher heartbeats reflect the new placement.
The Coordinator also runs on a capture and follows the same reporting path.
Node reports contain no dispatcher inventory, and move commands contain no
Coordinator approval token.

| Owner | State and responsibility |
| --- | --- |
| Resource producers | Component-owned cumulative counters; writers select a shard once and update it at the measurement boundary. |
| `NodeStats` | One capture-owned registry, integer aggregation baselines, node totals, and cached window rates; retains retired components' contributions. |
| Maintainer Manager | Reports cached node rates even when no changefeed Maintainer is hosted locally; validates Coordinator responses. |
| Coordinator | Smooths reported rates by capture and publishes the shared view; retains counter differencing for legacy reports. |
| `NodeLoadTracker` | Shares one immutable view among local Maintainers and their normal/redo span controllers. |
| Maintainer | Owns its changefeed's dispatcher details and temporary migration projections. |
| Operator controller | Admits and executes moves using the existing operator lifecycle. |

### Publication membership and local eligibility

The Coordinator's publication set `P` is its bootstrapper's `GetAllNodeIDs()`:
the captures currently tracked by membership. It can include a capture still
bootstrapping or being drained; membership does not mean that a capture is a
valid migration destination. The common resource set and Coordinator-side
completeness/freshness checks cover all of `P` until a member is removed.

Each Maintainer constructs its local eligible set `E` from the node watcher's
`GetAliveNodes()`, with the active dispatcher-drain target removed. Resource
averages are computed over `E`, and the local tracker requires a consistent
vector for every member of `E`. Being in `E` does not mean that a node has
passed the per-move load constraints. Regular balancing also pauses during an
active drain and its existing cooldown before these decisions run.

Local exclusion does not remove a capture from `P`. A member without supported
load reporting can therefore downgrade the published view even if it would
not be a local target. Without a confirmed unsupported peer, an unobserved
member selects `LOAD_INCOMPLETE` until its first report arrives.
`LOAD_UNSUPPORTED` requires a confirmed legacy protocol capability or an
accepted heartbeat without node-load reporting.
Once all members report support, an unusable or stale sample also selects
`LOAD_INCOMPLETE`.

Node observations are asynchronously collected. A published cluster view is not
an atomic measurement of all nodes at one instant. Local projections are not
reservations and are not published back to the Coordinator. Other Maintainers
continue using observations until the next accepted sample.

Write-lease grants reuse an immutable published vector while observations are
unchanged. A new accepted sample, membership change, or capability change
invalidates it. Its deadline is the earliest sample expiry in the vector;
cached heartbeats cannot extend that deadline. Rebuilding a vector never
mutates one already attached to an earlier response.

## 3. Resource model and measurement

`pkg/scheduler/resource.Load` maps `ResourceType` to a nonnegative rate. Each
dimension is evaluated independently against its own cluster average; raw byte
rates from different pipeline stages are never added into one traffic score.
`load.go` defines types and wire conversions. `stats.go` owns local collection;
there are no exported package-global byte counters.

| Resource type | Measurement point | Meaning |
| --- | --- | --- |
| `RESOURCE_SINK` | `TableProgress` after a successful DML flush | Flushed event size across all changefeeds and modes on the process, in the same event-size units as dispatcher traffic reports. |
| `RESOURCE_EVENT_STORE_WRITE` | Successful `writeEvents` batch commit | Encoded Pebble batch bytes, including batch framing. |
| `RESOURCE_EVENT_STORE_READ` | Iterator visits before decryption and decompression | Stored encoded key and value bytes, including records subsequently filtered by a shared subscription's span. |

EventStore reads include cache hits and repeated scans. In a remote-read
scenario, read load belongs to the supplying capture while sink load belongs
to the consuming capture. Tracking only writes would miss read pressure on a
supplier; tracking only reads would miss write pressure before consumption.
These are logical access counters, not physical device IO, WAL, or compaction
measurements. Sink
event-size accounting is also distinct from downstream protocol or socket
bytes. Existing Prometheus byte metrics can have different accounting
boundaries and should not be substituted without checking their definitions.

### Capture ownership and component shards

Server creates one `NodeStats` per capture in `setPreServices` and registers it
as `NodeResourceStats` in the existing application service context. It is passed
explicitly to EventStore; Maintainer Manager and DispatcherManager obtain the
same instance during construction. Hot paths retain their recorder pointers
instead of looking up a service on each event.

Each DispatcherManager registers one sink `Counter`, shared by its normal and
redo dispatchers. EventStore registers separate write and read counters. Each
counter has 16 fixed shards. A write worker, dispatcher, or iterator chooses a
recorder once at creation; writers can share a shard when their count exceeds
16. Shard padding reduces contention between independent shard updates on common
64-byte-cache-line platforms.

The node registry contains component counters, not every dispatcher or
short-lived iterator. EventStore reads first accumulate in the iterator's own
goroutine, then update its recorder at 64 KiB, when `Next` returns, or at close.
Filtered records can be combined without delaying a successfully returned row
until iterator shutdown. Writes record the committed batch size; sink updates
occur in the existing successful-flush callback.

### On-demand aggregation and retirement

For component `c`, shard `s`, and resource `r`, local aggregation uses integer
deltas:

```text
delta[c,s] = current[c,s] - previously_collected[c,s]
node_total[r] += sum(delta[c,s] for counters of resource r)
```

Reading a shard never clears it. Integer subtraction precedes conversion to
floating-point rates, preserving small increments in large cumulative values.

`NodeStats.Snapshot(now)` performs a full collection on the first call, after
cache invalidation, or when at least one second has elapsed since the last
collection. A valid sampling interval is between one and five seconds. The
node subtracts the previous sampled totals and divides by the actual local
interval to produce rates. The first collection, an invalidated cache, or an
interval over five seconds establishes a new baseline without a valid rate.

Other calls reuse the cached rates and construct independent protobuf objects.
A valid new rate sample increments `sample_seq`; repeated sends retain the
same sequence. A baseline uses zero on the wire. There is no separate sampling
goroutine or promise of refresh at each wall-clock second: aggregation is
driven by heartbeat requests. Registering an already known resource or retiring
a component does not force a full collection. Adding a previously unknown
resource dimension invalidates the cache so that the next snapshot includes a
complete vector.

The component owner must stop its writers and flush iterator remainders before
calling `Counter.Close`. Retirement collects that component's final delta and
removes its shards under the node lock. The accumulated node total retains its
contribution without keeping a registry entry for every retired component.
Repeated close is harmless; the cached wire sample reflects the contribution
at the next normal refresh. DispatcherManager retires its counter after its
shutdown wait, while EventStore defers retirement to its close path. These
calls do not themselves join arbitrary outstanding recorder writers.

### Batch lifetime and dispatcher sample lifetime

Pebble can transfer ownership of a large batch's backing data during `Commit`.
The write path therefore saves `batch.Len()` before committing and increments
the scheduling counter with that saved value only after success. Failed writes
do not contribute to the successful-write counter.

Reading the node's cumulative sink counter does not reset a dispatcher's
sampling window. Complete dispatcher heartbeats report
`TableSpanStatus.EventSizePerSecond`; status-only updates omit the sample.
`SpanReplication` retains the latest complete sample across status-only
updates, expires it separately from the node view, and clears it on rebinding.

The existing dispatcher contract distinguishes:

| Value returned by `TrafficRate` | Interpretation |
| --- | --- |
| `0` | No usable recent sample; reject resource-aware count moves for this dispatcher. |
| `1` | Idle sentinel; use zero traffic cost for count moves and exclude it from traffic-initiated moves. |
| Other positive values | Sampled sink event-size rate; traffic-initiated moves require the raw value to exceed one. |

### Wire representation

`NodeLoad` contains a repeated `ResourceUsage` vector. Requests carry raw
window rates; responses carry both Coordinator-smoothed rates and the latest
unsmoothed window. `sample_seq` distinguishes cached rate samples from legacy
counter reports; `latest_resources` preserves the current window alongside
the smoothed resource vector.

| Field | Capture report | Coordinator response |
| --- | --- | --- |
| `NodeLoad.node_id` | Sender identity comes from the message envelope. | Capture identified by this entry. |
| `NodeLoad.resources[].resource` | `RESOURCE_SINK = 1`, `RESOURCE_EVENT_STORE_WRITE = 2`, `RESOURCE_EVENT_STORE_READ = 3`. | Resource dimensions supported by every published capture. |
| `NodeLoad.resources[].bytes_per_second` | Raw rate: interval byte delta divided by local elapsed seconds. | EWMA-smoothed rate in bytes/s. |
| `NodeLoad.latest_resources[]` | Unset. | Latest unsmoothed rates, using the same resource dimensions as `resources`. |
| `NodeLoad.resources[].total_bytes` | Cumulative bytes for legacy Coordinators. | Unset. |
| `NodeLoad.flushed_event_bytes` | Legacy scalar, equal to cumulative sink bytes. | Unset. |
| `NodeLoad.bytes_per_second` | Raw sink rate, matching the sink vector entry. | Smoothed sink rate for scalar readers. |
| `NodeLoad.sample_seq` | Nonzero sample ID; unchanged for repeated cached sends. Zero selects cumulative reporting or an initial baseline. | Unset. |
| `NodeHeartbeatResponse.node_load_status` | Not applicable. | Distinguishes unsupported, incomplete, and usable views. |

The report carries no window duration or absolute sample timestamp. Nodes use
their local elapsed time to calculate rates; the Coordinator uses receipt
intervals between new samples to choose smoothing weights. The existing
heartbeat request sequence changes for each send, while `sample_seq` changes
only for a valid new accounting sample. They serve different purposes.

The transport retains its existing node identity, process epoch, heartbeat
sequence, Coordinator-version, and write-lease checks. Resource reporting is
advisory and adds no per-migration request or approval protocol.

## 4. Sampling, smoothing, and freshness

There are three calculation stages:

1. `NodeStats` aggregates local integer counters and calculates window rates.
2. The Coordinator applies EWMA independently to each node and resource, then
   publishes the common resource view.
3. Each Maintainer computes resource averages and evaluates local migrations.

Let `C[n,k]` be cumulative bytes for resource `k` on node `n`. A node computes:

- Raw rate: `r = (current C - previous C) / local elapsed seconds`.

For a newly accepted rate sample, the Coordinator computes:

- Weight: `alpha = 1 - exp(-receipt interval / 10 seconds)`.
- Smoothed rate: `L = previous L + alpha * (r - previous L)`.

The first valid rate initializes `L` directly. Later samples update it using
the time between accepted new samples, independently of how often cached
heartbeats arrive. Local sampling intervals determine the reported rate;
heartbeat arrival jitter affects the smoothing weight, not that rate's unit.
Repeated or reordered `sample_seq` values neither update EWMA nor refresh
sample freshness. A sequence gap alone does not reset EWMA or reconstruct
missing historical windows.

A receipt gap over five seconds, an invalid sample, a resource-set change, or
a switch between rate and cumulative reporting breaks smoothing continuity.
The next valid rate initializes the smoother. Legacy reports with
`sample_seq = 0` retain Coordinator-side counter differencing and require a
fresh cumulative baseline after a reset or reporting-mode change. Node removal
discards that node's observation state.

| Timing | Current value | Role |
| --- | --- | --- |
| Capture heartbeat cadence | 500 ms | Existing heartbeat throttle; execution and transport can delay actual arrival. |
| Full local component aggregation | At least 1 s between collections | Heartbeat-driven refresh; extra sends reuse cached rates and sample ID. |
| Maximum local rate window | 5 s | Longer sampling gaps establish a new baseline. |
| Coordinator node-sample freshness | 5 s | A stale node makes the published view incomplete. |
| Local node-view freshness | 5 s | A Maintainer stops resource-aware balancing when responses stop arriving. |
| Complete dispatcher traffic period | 10 s | Shared dispatcher reporting timescale. |
| Dispatcher traffic freshness | 20 s | Allows the next complete heartbeat to refresh a live dispatcher. |
| Configured balance interval `T` | 15 s by default | Existing `check-balance-interval`. |
| Enforced balance deadline | `T + U(0, T/2)` | Stored by each resource-aware balance scheduler; early checker calls preserve it. |
| Post-traffic-move observation | `max(T, 30 s)` | Shared by normal and redo modes. |

The Coordinator publishes only dimensions supported by every member of `P`.
Missing metrics are unsupported, not observed zeros. The local tracker also
rejects malformed rates, duplicate nodes/resources, missing eligible nodes,
inconsistent vectors, and stale views.

### Burst response

At one new sample per second, `alpha` is about 9.52%. The ten-second constant
is a response timescale: after ten seconds of sustained change, EWMA traverses
about 63% of the difference. It is not a ten-second qualification period.

Starting from a stable 10 MB/s, compare a five-second burst at 100 MB/s followed
by 10 MB/s with a sustained rate of 100 MB/s:

| Time | Five-second burst: smoothed MB/s | Sustained load: smoothed MB/s |
| --- | ---: | ---: |
| Before the change | 10.0 | 10.0 |
| 5 s | 45.4 | 45.4 |
| 15 s | 23.0 | 79.9 |
| 25 s | 14.8 | 92.6 |

Smoothing attenuates short bursts but does not guarantee they are ignored.
There is no pre-move sustained-overload check. A burst or its decaying residual
can still satisfy the migration conditions when the latest node window also
permits an improving move. The first valid rate has no prior smoothed value
to damp it. Dispatcher traffic uses an independent report window, which need
not align with node sampling.

For example, A drops from 100 to 20 MiB/s while B remains at 25 MiB/s. After
ten seconds, A's EWMA is about 49.4 MiB/s. Moving A's 20 MiB/s dispatcher looks
beneficial to EWMA alone, but would change the latest loads from `20 / 25` to
`0 / 45`. The latest-window check rejects it.

The checker controller executes its checker schedulers together and uses the
earliest requested wakeup. A split checker can cause an earlier invocation,
but each resource-aware balance scheduler stores its own randomized deadline.
An early invocation returns that same deadline without running balance work or
redrawing the delay. The first invocation can run immediately; subsequent
checks honor the stored deadline. This spaces checks without requiring
sustained overload before an initial burst-triggered move. The in-flight check
and post-move observation deadline separately pace later migrations.

## 5. Local scheduling decisions

### Eligibility and availability

A balance scheduler first honors drain state and its existing drain cooldown.
It waits while its own operator controller has work or its span controller has
absent dispatchers. Split work retains priority within the configured default
group budget. Migration selection then requires at least two eligible nodes.

| Shared-view status | Default-group balancing behavior |
| --- | --- |
| `LOAD_AVAILABLE` | Fill count deficits with resource-checked batches; try one traffic move only if no count move is admitted. |
| `LOAD_INCOMPLETE` | Wait for a complete, fresh view; do not infer that unobserved nodes are idle. |
| `LOAD_UNSUPPORTED` | Retain legacy count balancing without resource guards. |

When neither sink traffic nor dispatcher counts are imbalanced, the default
group move path returns before retrieving and scanning every dispatcher. Other
split-checking work remains independent of that fast path.

### Traffic-initiated moves

This path runs only when counts have no deficit or count balancing cannot
admit a move under the resource and operator constraints.

Let `L[n,r]` be the node rate and `A[r]` the average across eligible nodes. A
node is sink-overloaded when both conditions hold:

```text
L[source, sink] > 1 byte/s
L[source, sink] > 1.2 * A[sink]
```

The absolute noise floor prevents a decayed sink residual from triggering a
dispatcher scan when counts are already balanced. Small rates remain visible
in observations; they do not by themselves initiate traffic balancing.

The Maintainer examines its own default-group dispatchers and candidate
destinations once. For a working dispatcher with a fresh rate `q > 1` on an
overloaded source, a target must:

1. Be an eligible node other than the source.
2. Have sink traffic below `A[sink]`.
3. Satisfy `0 < q < 0.9 * (L[source,sink] - L[target,sink])`.
4. Pass every other available resource constraint.

The pairwise sink condition must hold for both the smoothed rates and the
latest node windows. This prevents a historical hotspot from moving current
work toward a node that is already busier. It remains an estimate based on
asynchronous reports, rather than a guarantee about future traffic.

For each non-sink byte-rate resource `r`, reject the target if all conditions hold:

```text
L[target,r] > 1 byte/s
L[target,r] > 1.2 * A[r]
L[target,r] > L[source,r]
```

The absolute floor prevents a decaying EWMA residual from indefinitely blocking
moves when all current work has stopped. Rates remain unchanged in the shared
view; the floor applies only to destination screening.

This prevents a sink-idle node from appearing attractive while already serving
more EventStore traffic than the source. It still permits moving toward a node
with lower pressure when both nodes are above the average.

The pairwise sink condition reduces the projected source/target gap and leaves
headroom against moving too much traffic. For example, a 1,000-unit dispatcher
can move from a 3,000-unit source to an idle target. A sole 1,000-unit hot
dispatcher cannot move from a 1,000-unit source to an idle target merely to
exchange which node is busy.

For each admissible dispatcher/target pair, calculate its fractional projected
gap reduction:

- `gap = L[source,sink] - L[target,sink]`
- `reduction = gap - abs(gap - 2*q)`
- `improvement = reduction / gap`

Choose candidates in descending preference tiers:

| Tier | Minimum projected gap reduction | Used when |
| --- | --- | --- |
| First | 20% | At least one pair meets 20%. |
| Second | 10% | No pair meets 20%, but at least one meets 10%. |
| Third | 1% | Neither stricter tier has a candidate, but at least one pair meets 1%. |
| Absolute fallback | At least 1 MiB/s absolute gap reduction | No percentage tier has a candidate. |

Each pair is assigned to its strictest matching tier. During one scan,
reservoir sampling retains one uniformly random pair per tier. After scanning,
the Maintainer selects the strictest nonempty tier and attempts operator
admission for its sampled pair. Only four candidates are stored; relaxing the
threshold does not rescan dispatchers or destinations. Every tier retains all
resource constraints, including the absolute EventStore noise floor.

For a 100 MB/s gap, tasks with rates 40 MB/s, 6 MB/s, and 2 MB/s reduce the
projected gap by 80%, 12%, and 4%, respectively. They belong to the first,
second, and third tiers. If all three are present, the first tier wins; 2 MB/s
can be selected when neither stricter tier has a candidate.

The absolute fallback avoids a fixed percentage cutoff blocking substantial
work on a large source. For example, A can have 256 dispatchers at 1 MiB/s each
while B has 256 idle dispatchers. Moving one task reduces the gap by 2 MiB/s,
only 0.78125% of the initial 256 MiB/s gap. Equal counts provide no count-balancing
fallback, but this pair meets the 1 MiB/s absolute reduction threshold. A 2 B/s
task against a 100 MB/s gap meets neither the percentage tiers nor this floor,
so it still cannot consume a traffic move or observation window.

If no pair meets any percentage tier or the absolute fallback, no traffic move
is admitted. Failed operator admission also starts no traffic cooldown. A
successful admission records the specific move operator in shared pacing state
and ends the traffic round; there is no Coordinator approval request.

### Count balancing and projection

When a count deficit exists, count balancing runs first. It fills
count-underloaded nodes toward the floor of the average dispatcher count,
within the remaining batch budget. Any accepted count move ends this
invocation after the batch completes, without starting traffic pacing. If no
count move is admitted, the Maintainer can try one traffic-initiated move.
With a usable resource view, both endpoints must have resource
records in the local view; replicas left on a departed capture are rejected
before operator admission. Each attempted move also follows these guards:

1. Reject a missing traffic sample (`TrafficRate == 0`). Convert the complete
   idle sentinel (`TrafficRate == 1`) into projected cost `q = 0`.
2. For positive cost, require the same pairwise sink improvement:
   `q < 0.9 * (L[source,sink] - L[target,sink])`. A zero-cost idle move skips
   this strictly positive sink-cost condition. Both the smoothed and latest
   sink views must pass, and accepted moves project into both views.
3. For every non-sink dimension, apply the destination constraint above,
   including for zero-cost moves.
4. Admit the operator before applying any projection.

Count moves do not require a source above `1.2 * A[sink]` or a target below
`A[sink]`. The improvement tiers apply only to traffic-initiated moves;
count moves retain the original pairwise improvement guard. Resource-aware
count moves still require a count deficit at the target and a surplus at the
source; legacy unsupported-view count moves retain their existing behavior.

For example, A has 1,024 dispatchers at 1 MiB/s each and B is empty. With a
batch budget of at least 512 and fresh matching resource reports, count
balancing admits 512 moves and projects sink traffic from `1,024 / 0` to
`512 / 512` MiB/s. Each move passes the resource checks against the updated
projection. A smaller budget limits the batch accordingly. This expansion
does not enter the single-traffic-move observation window.

A resource-rejected pair does not end the round. The search checks other
destinations, dispatchers, and sources. It ends when no pair is accepted or the move budget
is exhausted. Each source keeps its task cursor across successful moves and
heap updates. A task rejected by every destination is deferred until the next
balance invocation, so it incurs at most one attempt per destination in this
round. Every attempted move still runs the admission callback against current
projections. The search has no fixed wall-clock budget; a full scan can still
be expensive for a large imbalanced changefeed with many rejected pairs.
Coordinator changefeed balancing disables rejection retries: a failed operator
admission, including a PD/etcd epoch-bump failure, ends that round while
retaining any earlier accepted moves. Trying another destination cannot
resolve a failed epoch bump.

Before admission, the callback captures the origin node ID. The same origin is
used for `canMove` and the accepted move's projection, even if operator status
processing rebinds the span before projection executes:

```text
projected_source_sink = max(0, source_sink - q)
projected_target_sink = target_sink + q
```

Only this Maintainer's temporary smoothed and latest sink views change.
EventStore rates are not subtracted from the source or added to the target, because subscription sharing
and remote service make that prediction unreliable. Subsequent samples report
the real changes.

### Shared normal/redo pacing

`NewScheduleController` creates one `TrafficBalanceState` for both normal and
redo balance schedulers. If either admits a traffic move, both default-group
move paths wait for that specific operator to reach a terminal state. The
operator's synchronized `IsFinished` check is independent of unrelated work
in its controller. The first eligible check that observes completion starts
the shared `max(T, 30 s)` observation window, even if operator cleanup or other
operations remain pending. A slow migration cannot consume this window before
it finishes. Each mode still retains its own stable-controller checks.

The one-move limit applies to traffic-initiated moves. Count balancing retains
its configured batch behavior, and count moves do not start a traffic cooldown.
Basic scheduling and drain operations retain their own limits and are not
globally serialized by this state. Split-group balancing is also separate;
default-group split checks run before the shared move-state check. The existing `balance-move-batch-size`
defaults to 1,024 and covers split and move work for a default-group invocation.

### Decision example

A changefeed has three whole-table dispatchers on each of A, B, and C. A's sink
load was 10 MB/s, then its next five one-second samples each report 100 MB/s.
With one new report received per second, its smoothed load becomes
`10 * exp(-5/10) + 100 * (1 - exp(-5/10)) = 45.4 MB/s`.
Assume the following fresh view and no active operation or observation delay:

| Node | Dispatcher count | Sink MB/s | EventStore write MB/s | EventStore read MB/s |
| --- | ---: | ---: | ---: | ---: |
| A | 3 | 45.4 | 50 | 60 |
| B | 3 | 20 | 160 | 40 |
| C | 3 | 10 | 30 | 10 |

All resource columns are smoothed rates. The sink mean is about 25.1 MB/s,
so A exceeds the 30.2 MB/s source threshold. For an A dispatcher with `q = 20`,
both B and C pass the sink pairwise guard. B fails the write constraint because
160 exceeds both `1.2 * 80 = 96` and A's 50. C remains eligible, so the Maintainer
can create A → C without Coordinator approval.

Successful execution produces counts `2 / 3 / 4`. Subsequent samples, rather
than an immediate edit to the shared view, report the actual resource effect.
If no traffic move were admitted in the original `3 / 3 / 3` placement, there
would be no count deficit to fill. After traffic subsides, a later count move
is possible only after pacing permits it and the per-move resource guards pass;
the policy does not specifically restore the old placement.

## 6. Concurrency and failure boundaries

| State | Access discipline |
| --- | --- |
| Component shard counters | Atomic increments and loads; iterator accumulation stays in its scan goroutine. |
| `NodeStats` registry, collection baselines, totals, and cache | Protected by a node mutex; wire snapshots own their protobuf objects. Retirement requires writers to have stopped first. |
| Coordinator samples, legacy baselines, and smoothed rates | Owned by its single event-handling goroutine. |
| Local node resource view | `Replace` constructs fresh maps and publishes them with status/timestamp under `RWMutex`; returned snapshots are immutable by contract. |
| Migration projection | Clones both the node map and each resource map before updates. |
| Dispatcher node binding and retained traffic | Protected by `nodeIDMutex`; status pointers are published atomically. |
| `TrafficBalanceState` and scheduler random generator | Confined to the schedule controller's single checker goroutine. |

Concurrent direct calls to the same scheduler are outside this execution
contract. Adding a lock only around shared pacing state would not establish
thread safety for the rest of a scheduler. If checkers are parallelized later,
admission, random selection, pacing, and projection ownership must be reviewed
together.

Coordinator failover invalidates pending response sequences and the local view
until the new Coordinator supplies usable observations. Delayed or replayed
responses cannot refresh the tracker. Missing dispatcher samples defer the
affected move rather than guessing its cost. These decisions trade balancing
speed for avoiding moves based on unreliable data.

Multiple Maintainers can still act on the same observation and choose the same
target. Random selection, requested jitter, and local observation windows reduce
this effect without eliminating it. The next samples provide correction;
there is no cluster-wide reservation or guarantee that each intermediate
placement improves total load.

## 7. Compatibility and extension

Resource information is advisory and does not change the existing write-lease
protocol version. Keep legacy scalar fields and existing protobuf field
numbers. A new capture reports window rates with nonzero `sample_seq` while
also populating cumulative compatibility counters. An old Coordinator ignores
`sample_seq` and derives rates from those counters.

| Peer combination | Behavior |
| --- | --- |
| New peers | Exchange window-rate samples, deduplicate by `sample_seq`, and use all common dimensions. |
| Cumulative-vector capture with a new Coordinator | Derive rates from cumulative counters when `sample_seq = 0`. |
| Sink-only capture with a new Coordinator | Accept its scalar counter and distribute the common sink dimension. |
| Coordinator without `latest_resources` | Use its existing smoothed view for compatibility; latest-window agreement requires the new Coordinator. |
| Newly discovered capture before its first report | Select `LOAD_INCOMPLETE` and wait; unknown capability does not enable unguarded count balancing. |
| Confirmed legacy capture or accepted heartbeat without node-load reporting | The cluster resource view is unsupported; count balancing remains available. |
| New capture with a sink-only Coordinator | Read scalar sink rates; EventStore dimensions remain unsupported. |
| Coordinator without load response fields | Protobuf defaults select `LOAD_UNSUPPORTED`; retain count balancing. |
| Coordinator without the supported heartbeat/write-lease protocol | Bootstrap explicitly selects the unsupported resource path instead of waiting forever for responses. |
| Malformed or stale supported data | Select `LOAD_INCOMPLETE` and wait for a usable view. |

Unknown positive resource types can be carried by the vector. A current reader
still validates rate values, uniqueness, and the required sink dimension. A
resource participates only when every member of `P` supports it; older readers
can ignore the new vector while retaining the scalar sink fields.

To add another cumulative traffic resource:

1. Append a stable `ResourceType` value and regenerate the protobuf code.
2. Declare its support in `NodeStats` initialization when idle captures must
   advertise a zero value; create component counters with `NewCounter`.
3. Instrument a defined measurement boundary, checking buffer ownership and
   failure semantics before choosing when to increment a recorder. Retire the
   component counter only after its writers stop.
4. Reuse node window-rate calculation, Coordinator smoothing, and
   common-dimension publication.
5. Verify destination screening, resets, stale data, mixed peers, and resource
   ownership with focused tests.

The current sampling contract describes byte deltas converted to rates,
with cumulative bytes retained for compatibility.
CPU, memory, capacities, or gauges need an explicit sampling/normalization
contract before being added. A resource that should actively initiate moves
also needs a cost model for the work being moved; registering a new counter
alone does not provide one.

For `K` registered component-resource counters and `S = 16` shards per counter,
full local aggregation costs `O(K * S + R)` with `O(K * S + R)` stored state.
Cached wire snapshots cost `O(R)` to construct; retirement collects only the
closing counter's `S` shards. This work does not scale with the number of
dispatcher or iterator objects. Recorder assignment and byte updates are
constant-time operations, but concurrent writers can still share a shard.

The Coordinator stores `O(N * R)` state for `N` nodes and `R` resources. Each
reply carries that node view, giving approximately `O(N^2 * R)` aggregate
distribution volume across all nodes per reporting round. Local checks copy
`O(N * R)` resource state, while dispatcher scans remain local to a changefeed.
This avoids central dispatcher-level planning but does not remove the cost of
broadcasting a cluster-wide view or scanning an imbalanced large changefeed.
Tiered traffic selection evaluates up to `D * N` pairs for `D` local dispatchers,
with `O(R)` resource checks and at most four tier comparisons per pair. It
performs one full candidate scan, rather than exiting on the first admitted
pair, and uses constant extra candidate state instead of rescanning per tier.

## 8. Validation and observed results

The validation contracts follow the ownership boundaries described above:

| Contract | Coverage |
| --- | --- |
| Node collection | Capture isolation, one-second caching, actual sampling intervals, stale-window baselines, retirement, precision, and concurrent updates. |
| Rate reporting | Serialization, valid and invalid rate vectors, sample deduplication, sequence gaps, idle decay, and smoothing reset. |
| Mixed versions | Legacy cumulative vectors and scalar counters, modern rates, common-dimension publication, and reporting-mode transitions. |
| Migration decisions | Whole-table hotspots, other changefeeds' node load, busy EventStore targets, alternative count-balancing candidates, and accepted-move projection. |
| Pacing and concurrency | Shared normal/redo state, observation after operation completion, immutable snapshots, and dispatcher binding changes. |

The window-rate implementation passed 160 focused tests and 589 tests across
the scheduling and producer packages with race detection, `intest`, and
failpoints; these runs overlap in the resource package. Protobuf regeneration
and a main-binary build also completed. These are implementation validation
results, not checks rerun for this documentation edit.

The earlier whole-table real-chain workload predates the current collection
and wire-rate implementation. It demonstrates the original hotspot scenario,
but does not validate this implementation under live mixed-version upgrades,
node churn, or arbitrary concurrent load. Those remain separate acceptance
scenarios, not guarantees of the algorithm.

## 9. Source navigation

The implementation is organized along the following ownership boundaries:

| Area | Source |
| --- | --- |
| Resource types and conversion | `pkg/scheduler/resource/load.go`; `heartbeatpb/heartbeat.proto` |
| Capture-owned counters, shards, caching, and retirement | `pkg/scheduler/resource/stats.go` |
| Capture initialization and shared statistics wiring | `server/server.go`; `pkg/common/context/app_context.go`; `downstreamadapter/dispatchermanager/dispatcher_manager.go` |
| Complete traffic period | `heartbeatpb/node_load.go`; `downstreamadapter/dispatchermanager/task.go` |
| Sink flush accounting | `downstreamadapter/dispatcher/table_progress.go` |
| EventStore accounting | `logservice/eventstore/event_store.go` |
| Capture report/response validation | `maintainer/maintainer_manager_node.go` |
| Coordinator samples and publication | `coordinator/node_load.go`; `coordinator/capture_write_lease.go` |
| Shared tracker and retained dispatcher samples | `maintainer/replica/node_load.go`; `maintainer/replica/replication_span.go` |
| Local decision and projection | `maintainer/scheduler/balance.go`; `maintainer/scheduler/resource_load.go` |
| Normal/redo pacing and wiring | `maintainer/scheduler/traffic_balance.go`; `maintainer/scheduler.go` |
| Count candidate search and checker execution | `pkg/scheduler/balance.go`; `pkg/scheduler/scheduler.go` |
| Existing interval and batch configuration | `pkg/config/scheduler_config.go` |
