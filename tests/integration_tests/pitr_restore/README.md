# PiTR recovery gate

This is a Classic CDC / TiDB sink end-to-end test for TiDB/BR 8.5+.
Build dependencies before timing the test:

```sh
make integration_test_build
make integration_test_mysql CASE=pitr_restore
```

BR is only prepared by this case. An existing `br` on `PATH` is reused;
otherwise, the case downloads the TiUP binary matching `tidb-server -V`.
Development versions use the corresponding version-line nightly package.
Set `BR_VERSION` to an explicit TiUP package version for custom TiDB builds.
No BR compilation is required by the shared integration-test build targets.

The normal integration harness starts the upstream and downstream. To avoid a
third cluster, the downstream also supplies the tiny full/log backup fixture;
it already contains the exact restored baseline. The full backup contains only
`parent`; `late` and `original` are created in the log backup. CDC starts
before upstream PiTR. Native BR checkpoint remains enabled, and repair DDL
is not filtered.
`late` uses a nonclustered primary key, an ordinary index and a foreign key,
so native repair also exercises losing and restoring its only replication key.
The test also explicitly drops the primary key, drops/adds the ordinary index,
then adds the primary key back. This makes the keyless repair ordering
deterministic even when native BR schedules index repair in a different order.

Two faults are required, with evidence checked by the script:

1. Fail two historical catalog reads, keeping resolved/checkpoint behind the
   refresh transaction's commit timestamp **R**, then retry successfully.
2. Kill CDC after writing the catalog event, before applying it to the runtime
   directory or admitting restored tables. Restart with the same data directory.

While admission is delayed, write INSERT/UPDATE/DELETE and ADD COLUMN. Check
that checkpoint does not pass R before the crash, the witnesses reach the
prepared downstream after restart, a normal table continues afterwards, and
final data, indexes and foreign keys match. The retained witnesses detect each
DML type; final checksum alone cannot prove delivery of a row inserted and
deleted entirely within the delay window.

While admission is delayed, rename `original` to `renamed`, drop its middle
column and update the remaining value. After restart, check the downstream
columns and row, then drop the table upstream. Wait for checkpoint advancement
and verify both names are absent downstream before running RECOVER TABLE.
Check that the recovered row and a new insert both arrive downstream.

The case has three restored tables and one normal table, seven baseline rows
and five retained rows across `late` and `renamed`. TiKV block caches are capped
at 128 MB per store, BR concurrency at two, and checksum concurrency at one.
Like the other integration cases, it uses the shared startup/cleanup helpers
and bounded
readiness checks. The measured whole-case runtime, including startup and
cleanup, should stay below eight minutes.
Building binaries is the suite's separate preparation stage.

The restart exercises today's production startup, which rebuilds schema storage
from upstream KV. Direct disk replay is covered by schemastore unit tests; this
case does not claim that production startup reuses the Pebble directory. It also
does not replace BR cancellation/resume, checkpoint-overrun or large-scale
qualification.

The final phase restarts CDC into an empty data directory while auxiliary
tables have no replication key. A test hook bypasses local proof (which an old
GC snapshot could otherwise reconstruct), ensuring the real upstream DDL
history reader is exercised. It checks an observed successful history read,
delivery of the repair index, and subsequent DML after key reacquisition. A
table-specific injected history failure must fail only its selecting feed;
an independent control feed must continue through that failure, and a
force-replicate feed must deliver the same keyless DDL without reading history.
