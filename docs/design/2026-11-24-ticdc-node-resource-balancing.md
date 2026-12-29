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
- Reduce oscillation while retaining count balancing.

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
| `NodeHeartbeat` | Capture's Maintainer Manager → Coordinator | New window rates and sample sequence, or an explicit empty baseline. Omitted between samples. |
| `NodeHeartbeatResponse` | Coordinator → each capture's Maintainer Manager | Smoothed and latest rates for every node when a complete snapshot is due. |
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
| Coordinator | Smooths reported rates by capture and publishes the shared view. |
| `NodeLoadTracker` | Shares one immutable view among local Maintainers and their normal/redo span controllers. |
| Maintainer | Owns its changefeed's dispatcher details and temporary migration projections. |
| Operator controller | Admits and executes moves using the existing operator lifecycle. |

### Publication membership and local eligibility

The Coordinator's publication set `P` is its bootstrapper's `GetAllNodeIDs()`:
the captures currently tracked by membership. It can include a capture still
bootstrapping or being drained; membership does not mean that a capture is a
valid migration destination. The Coordinator checks the freshness and resource
dimensions of all samples in `P` until a member is removed.

Each Maintainer constructs its local eligible set `E` from the node watcher's
`GetAliveNodes()`, with the active dispatcher-drain target removed. Resource
averages are computed over `E`, and the local tracker requires a consistent
vector for every member of `E`. Being in `E` does not mean that a node has
passed the per-move load constraints. Regular balancing also pauses during an
active drain and its existing cooldown before these decisions run.

Local exclusion does not remove a capture from `P`. The Coordinator omits
the snapshot until every member has a fresh, valid sample with the same
resource dimensions. This includes captures waiting for their first window.

### Rolling upgrades

Maintainers start with count balancing and return to it when the Coordinator
changes. They can continue balancing even if a legacy Coordinator never
responds to heartbeats. Captures advertise `node_load_protocol_version` in
`CoordinatorBootstrapResponse` independently of write leases and the local
traffic scheduling setting.

The Coordinator selects version 1 only after every capture in `P` advertises
support. An incompatible capture or a capture awaiting bootstrap selects
version zero. Each accepted `NodeHeartbeatResponse` grant carries the cluster
version. Version zero clears the cached view and enables count balancing
without resource checks. Version 1 enables resource checks immediately, so
Maintainers wait for a complete snapshot before moving dispatchers. Missing,
malformed or stale reports alone never trigger count-only mode.

### Snapshot delivery

Node observations are asynchronously collected. A published cluster view is not
an atomic measurement of all nodes at one instant. Local projections are not
reservations and are not published back to the Coordinator. Other Maintainers
continue using observations until the next accepted sample.

Each capture can receive a complete snapshot on its first eligible grant
and then at most once every two seconds. The Coordinator checks this interval
before validating the view. Within the same mode, a grant without a snapshot
leaves the local view and its original deadline unchanged, whether the interval
has yet to elapse or a complete snapshot is unavailable.

Grants can share one immutable snapshot until a new sample or membership
change invalidates it. The earliest sample expiry determines its deadline
at the Coordinator. A capture that changes Coordinator clears its local view
immediately.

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
A valid new rate sample increments `sample_seq`. After a successful send the
manager omits that sample on subsequent heartbeats to the same Coordinator.
A failed send can retry the sample. A new Coordinator can receive the cached
sample immediately. A baseline carries a zero sequence and an empty resource
vector to invalidate the previous observation.
Heartbeat requests drive aggregation. Registering an already known resource
or retiring a component does not force a full collection. Adding a previously unknown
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

`NodeLoad` carries a vector of resource rates. Captures send raw window rates
and a sample sequence. Complete snapshots include both the smoothed rates
and the latest unsmoothed window for each node.

| Field | Capture report | Coordinator response |
| --- | --- | --- |
| `NodeLoad.node_id` | Sender identity comes from the message envelope. | Capture identified by this entry. |
| `NodeLoad.resources[].resource` | `RESOURCE_SINK = 1`, `RESOURCE_EVENT_STORE_WRITE = 2`, `RESOURCE_EVENT_STORE_READ = 3`. | The same resource dimensions for every capture. |
| `NodeLoad.resources[].bytes_per_second` | Raw rate: interval byte delta divided by local elapsed seconds. | EWMA-smoothed rate in bytes/s. |
| `NodeLoad.latest_resources[]` | Unset. | Latest unsmoothed rates, using the same resource dimensions as `resources`. |
| `NodeLoad.sample_seq` | A positive ID identifies one cached sample. Zero means the sampling window is incomplete. | Unset. |
| `NodeHeartbeatResponse.node_load_protocol_version` | Not applicable. | Zero selects count balancing. Version 1 requires a fresh and complete view. |
| `NodeHeartbeatResponse.node_load_generation` | Not applicable. | The Coordinator assigns a generation when it rebuilds a snapshot and reuses it on cached deliveries. |
| `NodeHeartbeatResponse.node_loads` | Not applicable. | A complete snapshot replaces the local view. Within the same mode an empty list leaves it untouched. |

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

A receipt gap over five seconds, an invalid sample, a resource-set
change, or a new baseline breaks smoothing continuity. The next valid rate
initializes the smoother. The Coordinator keeps the last sequence across
baselines to reject replays. An omitted report leaves the observation and
its receipt time unchanged. Node removal discards the observation state.

| Timing | Current value | Role |
| --- | --- | --- |
| Capture heartbeat cadence | 500 ms | Existing heartbeat throttle; execution and transport can delay actual arrival. |
| Full local component aggregation | At least 1 s between collections | Heartbeats omit previously sent valid samples. |
| Full snapshot per recipient | 2 s | Only grants carrying a complete snapshot advance the interval. |
| Maximum local rate window | 5 s | Longer sampling gaps establish a new baseline. |
| Coordinator node-sample freshness | 5 s | A stale node makes the published view incomplete. |
| Local node-view freshness | 5 s | A Maintainer stops resource-aware balancing when complete snapshots stop arriving. |
| Complete dispatcher traffic period | 10 s | Shared dispatcher reporting timescale. |
| Dispatcher traffic freshness | 20 s | Allows the next complete heartbeat to refresh a live dispatcher. |
| Configured balance interval `T` | 15 s by default | Existing `check-balance-interval`. |
| Enforced balance deadline | `T + U(0, T/2)` | Stored by each resource-aware balance scheduler; early checker calls preserve it. |
| Traffic qualification | At least 10 s | A complete dispatcher sample must also arrive after qualification. |
| Fine refinement qualification and spacing | `max(60 s, 4*T)` | Persistent 5%–20% imbalance; successful rounds share spacing across modes. |
| Post-traffic-plan observation | `max(T, 30 s)` | Starts after every operation in the shared batch finishes. |

The Coordinator requires matching resource dimensions across `P`.
Each complete snapshot includes both smoothed and latest rates. The local tracker
rejects malformed rates, duplicate nodes/resources, missing eligible nodes,
inconsistent vectors, and stale views.

The two five-second deadlines use different receipt times. When the Coordinator
receives an explicit baseline, it stops publishing the old sample. A Maintainer
can still use its last complete snapshot for up to five seconds from receipt.
If a capture silently stops reporting, the Coordinator can publish its last
sample for up to five seconds after receiving it. A snapshot sent at that
boundary can remain usable locally for another five seconds. This gives up
to ten seconds from the Coordinator's last sample receipt, excluding transport
and queueing delays. A snapshot at exactly the local deadline remains usable.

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

Smoothing attenuates short bursts. A newly observed hotspot must remain
eligible for at least one ten-second dispatcher reporting period. A candidate
must have a complete sample received at or after that qualification deadline;
a retained pre-burst sample cannot enter a new small-task batch. A smaller
persistent imbalance waits at least sixty seconds before refinement.

These checks use receipt times. They do not establish exact alignment between
node and dispatcher sampling windows, and cannot guarantee that every short
burst is ignored. The dominant-dispatcher guard below provides an additional
conservative boundary when a dispatcher rate and node totals disagree.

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
| Complete, fresh local view | Fill count deficits with resource-checked batches; otherwise try one bounded traffic plan. |
| Reporting confirmed cluster-wide, with a missing, incomplete, or expired local view | Wait for a complete, fresh view. |
| Cluster support unknown or incompatible | Balance by dispatcher count without requiring node or dispatcher traffic samples. |
| Traffic scheduling disabled locally | Use count balancing without a node load tracker. |

When neither sink traffic nor dispatcher counts are imbalanced, the default
group move path returns before retrieving and scanning every dispatcher. Other
split-checking work remains independent of that fast path.

### Qualification and hysteresis

Let `L[n,r]` be the smoothed node rate, `R[n,r]` its latest window, and
`A[r]` the mean over eligible nodes. Ignore sink rates at or below 1 byte/s.

| Source state | Entry and pacing | Exit |
| --- | --- | --- |
| Hotspot | `L[source,sink] > 1.2*A[sink]`; qualify for at least 10 s and require a subsequent complete dispatcher sample. | Clear the active state at or below `1.05*A[sink]`. |
| Refinement | A source above `1.05*A[sink]` that has not entered the hotspot state waits `max(60 s, 4*T)`. | Clear the state at or below `1.05*A[sink]`. |

An established hotspot can continue improving below the 20% entry threshold.
A workload initially at 17% imbalance also receives a refinement opportunity.
Failed refinement attempts are spaced locally, and successful refinement plans
share the same minimum spacing across normal and redo schedulers. A transition
from refinement to hotspot restarts the ten-second qualification.

A stable or idle changefeed returns before dispatcher traversal when it has no
count deficit and no qualified source holding any of its default-group tasks.
Qualification state is removed when a source leaves or drops below the exit
threshold. Early calls from other checker schedulers still honor the stored
randomized deadline.

### Migration safety

For a working dispatcher with a usable positive rate `q`, require:

1. Both endpoints have records in the eligible resource view.
2. The dispatcher is not dominant on its source:
   `q <= min(L[source,sink], R[source,sink]) / 2`.
3. The pair improves in both node views:
   `q < 0.9*(L[source,sink]-L[target,sink])`, with the same condition for `R`.
4. Every available non-sink resource passes the destination constraint.

A zero-cost idle count move skips the positive sink conditions. The dominance
rule applies to both traffic and guarded count moves. It keeps a table that
accounts for most of a source stable while other work can be evacuated. Exactly
half is allowed, so two equal hot tables can be separated. Drain and failure
recovery retain their existing placement paths.

For each non-sink byte-rate resource `r`, reject a destination when all hold:

```text
L[target,r] > 1 byte/s
L[target,r] > 1.2 * A[r]
L[target,r] > L[source,r]
```

EventStore work may be shared or remote. Its reported rates screen destinations;
only sink traffic is projected after admission.

The dominance rule is deliberately conservative: a majority dispatcher may
stay even when a transfer appears beneficial. This avoids exchanging the main
bottleneck on the strength of a mismatched rate window. It does not identify
the exact sampling error or predict future throughput.

### Single moves and small-task batches

For each qualified source/destination pair, the planner considers admissible
single dispatchers and a bounded collection of small dispatchers. A traffic
plan has one source and one destination. A small-task batch obeys both bounds:

- At most `min(remaining move budget, 16)` operations.
- Total projected sink traffic no greater than
  `0.1*min(L[source,sink]-L[target,sink], R[source,sink]-R[target,sink])`.

Candidates are resource-checked before entering a bounded random reservoir.
The sampled collection is packed within the byte-rate budget. Evaluate both
the bounded batch and the available small-task collection, with the latter
clamped to that same traffic budget. If the full collection has useful
aggregate benefit, a bounded part can make progress even below the individual
cutoffs. Retain that evacuation episode for the remaining collection, including
its last partial batch; clear it when that collection finishes, the source
exits, or no candidate traffic remains. Thus the sixteen-operation limit does
not introduce a new permanent table-count cutoff.
Larger individual moves retain the per-dispatcher safety checks and their
observation period; the small-batch byte budget does not apply to them.

For total plan traffic `Q`, calculate:

```text
gap = L[source,sink] - L[target,sink]
reduction = gap - abs(gap - 2*Q)
improvement = reduction / gap
```

| Preference tier | Required projected gap reduction |
| --- | --- |
| First | At least 20%. |
| Second | At least 10%. |
| Third | At least 1%. |
| Absolute fallback | At least 1 MiB/s when no percentage tier qualifies. |

A sub-threshold batch belonging to a useful collection is a final preference
tier after the absolute fallback. Select the strictest qualifying tier, then
the larger gap reduction per operator, then the larger total reduction. Equal
plans are selected randomly. This avoids adding many negligible tasks to one
useful migration merely to obtain a tiny increase in total benefit. This retains
useful single hot-table moves while allowing many individually sub-threshold
small tasks to form a useful batch. A collection whose total available benefit is negligible still cannot start
an evacuation episode merely by containing many tasks.

The planner snapshots dispatcher samples once, checks each source/destination
pair once, and retains bounded candidate plans. It does not restart its search
after each accepted operation. Before each admission, recheck the dispatcher's
binding, working state, retained rate, and resource constraints. Project only
accepted operations. Failed admission consumes neither projected traffic nor
an in-flight slot.

There is no Coordinator approval request or global capacity reservation.

### Count balancing and projection

When a count deficit exists, count balancing runs first. It fills
count-underloaded nodes toward the floor of the average dispatcher count,
within the remaining batch budget. Any accepted count move ends this
invocation after the batch completes, without starting traffic pacing. If no
count move is admitted, the Maintainer can try one bounded traffic plan.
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
4. Reject positive-cost dominant dispatchers using the same half-source bound.
5. Admit the operator before applying any projection.

Count moves do not require a source above `1.2 * A[sink]` or a target below
`A[sink]`. The improvement tiers apply only to traffic-initiated moves;
count moves retain the original pairwise improvement guard. Resource-aware
count moves still require a count deficit at the target and a surplus at the
source.

For example, A has 1,024 dispatchers at 1 MiB/s each and B is empty. With a
batch budget of at least 512 and fresh matching resource reports, count
balancing admits 512 moves and projects sink traffic from `1,024 / 0` to
`512 / 512` MiB/s. Each move passes the resource checks against the updated
projection. A smaller budget limits the batch accordingly. This expansion
does not enter the traffic-plan observation window.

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

### Shared normal/redo pacing and observations

`NewScheduleController` creates one `TrafficBalanceState` for normal and redo
balance schedulers. At most one traffic plan is in flight across both modes.
It tracks the exact admitted operators and waits for all of them to finish,
without waiting for unrelated operators in either controller. The first
eligible check that observes completion starts the shared `max(T, 30 s)`
observation period. A slow member of a batch cannot consume that period while
it is still running. Each mode also retains its stable-controller checks.

A single larger move and a small-task batch both receive an observation
period, but a batch pays it once for up to sixteen operations. Count balancing
retains its existing configured batch budget and does not start traffic pacing.
Basic scheduling, drain, and split groups retain their existing limits.

When a count batch admits a move with positive sink traffic, the shared
state records the snapshot generation. The batch can continue using its
projected rates. Both modes then wait for a newer snapshot before balancing
the default group again. Rejected moves and idle-only batches leave the
snapshot available. Empty grants and repeated deliveries of a cached snapshot
do not advance the generation. The tracker keeps a local counter across
Coordinator changes so that a new Coordinator can restart its own numbering.

A new snapshot allows another check even if the previous count operators
are still running. Its samples may predate the effects of those moves.

An admitted plan logs its source and destination resource vectors, latest
vectors, dispatcher sample receipt age, moved traffic, operation count, tier,
and rejection counters. New rejection classes are logged once per stalled
episode, rather than per candidate or on every unchanged check. At the end of
observation, a paired record compares expected peak relief with observed
smoothed and latest relief, together with total cluster traffic before/after.
Observed relief is contextual evidence: other changefeeds and asynchronous
flushes can change it without the migration being its sole cause.

### Decision example

A changefeed has fifty dispatchers on each of three nodes. Their sink rates
are `80 / 8 / 8 MiB/s`. The hot dispatcher actually carries 72.16 MiB/s, but
its independently sampled rate is 64 MiB/s; each background table carries
0.16 MiB/s. Counts are balanced.

The old pairwise check admitted the hot table because `64 < 0.9*(80-8)`.
Its predicted gap reduction was 22.22%, yet moving it would produce a real
peak of 80.16 MiB/s. The half-source guard now rejects this dominant candidate.

One background table reduces the gap by only 0.32 MiB/s, or 0.4444%, and fails
the individual thresholds. A batch of sixteen reduces it by 5.12 MiB/s, or
7.1111%, while moving 2.56 MiB/s within the 7.2 MiB/s budget. Its first accepted
batch changes counts to `34 / 66 / 50`. Resource guards prevent count balancing
from returning these active tables to the hot node.

In the settled-input model, four bounded batches evacuate all forty-nine
background tables. The hot table stays in place and the final sink rates are
`72.16 / 11.84 / 12 MiB/s`, at the indivisible hot-table lower bound. Once
traffic subsides, guarded count balancing can restore counts when the node
resource views show that those moves are safe. It need not restore identical
table placement.

For a separate `37.1 / 32.1 / 26.5 MiB/s` view, the mean is 31.9. The highest
node never reaches the 38.28 entry threshold, but remains above the 33.495
refinement threshold. After qualification, moving 5.3 MiB/s can improve the
view to `31.8 / 32.1 / 31.8`; the former 20% stopping interval no longer prevents
that opportunity indefinitely.

## 6. Concurrency and failure boundaries

| State | Access discipline |
| --- | --- |
| Component shard counters | Atomic increments and loads; iterator accumulation stays in its scan goroutine. |
| `NodeStats` registry, collection baselines, totals, and cache | Protected by a node mutex; wire snapshots own their protobuf objects. Retirement requires writers to have stopped first. |
| Last reported sample sequence | Owned by the Maintainer Manager event loop, including forced heartbeats and Coordinator changes. |
| Coordinator samples, smoothed rates, and per-recipient send times | Owned by its single event-handling goroutine. |
| Local node resource view | `Replace` constructs fresh maps and publishes them with the receipt time under `RWMutex`. Returned snapshots are immutable by contract. |
| Migration projection | Clones both the node map and each resource map before updates. |
| Dispatcher node binding and retained traffic | Protected by `nodeIDMutex`; status pointers are published atomically. |
| `TrafficBalanceState`, per-source hysteresis, and scheduler random generator | Confined to the schedule controller's single checker goroutine. |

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

## 7. Resource extensions

Resource reporting uses the existing write-lease transport. The Coordinator
validates rate values, resource uniqueness, and the required sink dimension.
A vector can carry additional positive resource types. All captures must
report the same dimensions, including zero rates for idle resources.

Adding another traffic resource requires the following steps.

1. Append a stable `ResourceType` value and regenerate the protobuf code.
2. Declare its support in `NodeStats` initialization when idle captures must
   advertise a zero value. Create component counters with `NewCounter`.
3. Instrument a defined measurement boundary, checking buffer ownership and
   failure semantics before choosing when to increment a recorder. Retire the
   component counter only after its writers stop.
4. Reuse node window-rate calculation, Coordinator smoothing, and
   complete resource publication.
5. Verify destination screening, resets, stale data, mismatched vectors, and
   resource ownership with focused tests.

Only the capture keeps cumulative byte counts. It converts deltas to rates
before sending a heartbeat.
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

The Coordinator stores `O(N * R)` state for `N` nodes and `R` resources. Full
snapshots cost `O(N^2 * R)` across all recipients per distribution round.
Intervening grants omit the node view. Local checks copy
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
| Snapshot completeness | Missing samples, baseline resets, mismatched resources, stale windows, and recovery. |
| Migration decisions | Whole-table hotspots, other changefeeds' node load, busy EventStore targets, alternative count-balancing candidates, and accepted-move projection. |
| Pacing and concurrency | Shared normal/redo state, observation after operation completion, immutable snapshots, and dispatcher binding changes. |

The migration changes passed 735 tests across the Maintainer, Coordinator,
and shared scheduler packages with race detection, `intest`, and failpoints,
plus a main-binary build. Settled-input regressions evacuated 19, 49, and 99
background tables in 2, 4, and 7 bounded batches while retaining the dominant
hot table. A 4,500-table model evacuated 1,499 background tables in 94 batches.
These models advance settled observations between batches; they do not measure
live convergence time or establish the sampling inputs of archived migrations.

The earlier whole-table real-chain workload predates the current collection
and wire-rate implementation. It demonstrates the original hotspot scenario,
but does not validate this implementation under node churn or arbitrary
concurrent load. These scenarios require separate validation.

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
| Local decision, plan selection, and projection | `maintainer/scheduler/balance.go`; `maintainer/scheduler/traffic_plan.go`; `maintainer/scheduler/resource_load.go` |
| Normal/redo pacing and wiring | `maintainer/scheduler/traffic_balance.go`; `maintainer/scheduler.go` |
| Count candidate search and checker execution | `pkg/scheduler/balance.go`; `pkg/scheduler/scheduler.go` |
| Existing interval and batch configuration | `pkg/config/scheduler_config.go` |
