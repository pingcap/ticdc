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
it holds the prepared rows and schema for each restore. The full backup
contains `parent` and `backlog`. The log backup adds `late` and `original`,
then changes the schema of `backlog` after the first restore target. CDC starts
before upstream PiTR. Native BR checkpoint remains enabled. Use the paired BR build to mark
repairs during the native restore.
`late` uses a nonclustered primary key, an ordinary index and a foreign key,
so native repair also exercises losing and restoring its only replication key.
The test also uses explicitly marked SQL to drop the primary key, drop and add the ordinary index,
then add the primary key back. This makes the keyless repair ordering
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

### Log-only restore with pending writes

After the feed catches up, pause it and insert row 2 into the already
replicated `backlog` table. Verify that the downstream has not received this
row. Restore only the subsequent log interval, which adds a column with a
default value of 7. Immediately insert row 3 with an explicit value of 33,
kill TiCDC, restart it and resume the feed. Wait for the checkpoint to pass
both writes, then verify all three rows including the original row. Separate
keys keep a later write from hiding the loss of the earlier one.

TiKV block caches are capped
at 128 MB per store, BR concurrency at two, and checksum concurrency at one.
Like the other integration cases, it uses the shared startup/cleanup helpers
and bounded
readiness checks. The measured whole-case runtime, including startup and
cleanup, should stay below eight minutes.
Building binaries is the suite's separate preparation stage.

Each restart exercises today's production startup, which rebuilds schema storage
from upstream KV. Direct disk replay is covered by schemastore unit tests; this
case does not claim that production startup reuses the Pebble directory. It also
does not replace BR cancellation/resume, checkpoint-overrun or large-scale
qualification.

A separate control creates an ordinary index, repairs it with marked SQL,
then removes it with unmarked SQL. The downstream index ID must remain
unchanged across the marked repair. Both ordinary DDLs must replicate.
