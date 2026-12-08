# Workload Tool Usage Guide

This tool helps generate and manipulate test data for database performance testing.

## Prerequisites

- Go environment (1.16 or later recommended)

- Access to a target database (e.g., TiDB, MySQL)

## Building the Tool

```bash
cd tools/workload
make
```

## Common Usage Scenarios

### 0. DDL Workload

Run DDL workload based on a TOML config file:

```bash
./bin/workload -action ddl \
    -database-host 127.0.0.1 \
    -database-port 4000 \
    -database-db-name test \
    -ddl-config ./ddl.toml \
    -ddl-worker 1 \
    -ddl-timeout 2m
```

`ddl.toml` example (fixed mode):

```toml
mode = "fixed"

tables = [
  "test.sbtest1",
  "test.sbtest2",
]

[rate_per_minute]
add_column = 10
drop_column = 10
add_index = 5
drop_index = 5
truncate_table = 1
```

`ddl.toml` example (random mode, omit `tables`):

```toml
mode = "random"

[rate_per_minute]
add_column = 10
drop_column = 10
add_index = 5
drop_index = 5
truncate_table = 0
```

### 1. Sysbench-style Data Insertion

Insert test data using sysbench-compatible schema:

```bash
./bin/workload -action insert \
    -database-host 127.0.0.1 \
    -database-port 4000 \
    -database-db-name db1 \
    -total-row-count 100000000 \
    -table-count 1000 \
    -workload-type sysbench \
    -thread 32 \
    -batch-size 64
```

Notes:
- This example runs **DML only**. DDL is disabled by default unless `-ddl-config` is provided.

### 2. Large Row Update Workload

Update existing data with large row operations:

```bash
./bin/workload -action update \
    -database-host 127.0.0.1 \
    -database-port 4000 \
    -database-db-name large \
    -total-row-count 100000000 \
    -table-count 1 \
    -large-ratio 0.1 \
    -workload-type large_row \
    -thread 16 \
    -batch-size 64 \
    -percentage-for-update 1
```

Additional parameters for update:

- large-ratio: Ratio of large rows in the dataset
- percentage-for-update: Percentage of rows to update

### 3. DML Only (Explicit)

Run DML only (no DDL) while using `write` mode:

```bash
./workload -action write \
    -database-host 127.0.0.1 \
    -database-port 4000 \
    -database-db-name db1 \
    -table-count 1000 \
    -workload-type sysbench \
    -thread 32 \
    -batch-size 64 \
    -only-dml
```

### 4. DML + DDL Together

Run DDL concurrently with DML by providing a DDL config:

```bash
./bin/workload -action write \
    -database-host 127.0.0.1 \
    -database-port 4000 \
    -database-db-name db1 \
    -table-count 1000 \
    -workload-type sysbench \
    -thread 32 \
    -batch-size 64 \
    -ddl-config ./ddl.toml \
    -ddl-worker 1 \
    -ddl-timeout 2m
```

### 5. DDL Only

Run only DDL (useful for testing DDL concurrency/replication without DML):

```bash
./bin/workload -only-ddl \
    -database-host 127.0.0.1 \
    -database-port 4000 \
    -database-db-name db1 \
    -table-count 1000 \
    -workload-type sysbench \
    -ddl-config ./ddl.toml \
    -ddl-worker 1 \
    -ddl-timeout 2m
```

(Equivalent: `-action ddl`.)

### 6. Insert + Update + DDL Together (No Delete)

Run insert and update concurrently, and execute DDL in parallel:

```bash
./bin/workload -action write \
    -database-host 127.0.0.1 \
    -database-port 4000 \
    -database-db-name db1 \
    -table-count 1000 \
    -workload-type sysbench \
    -thread 32 \
    -batch-size 64 \
    -percentage-for-update 0.5 \
    -percentage-for-delete 0 \
    -ddl-config ./ddl.toml \
    -ddl-worker 1 \
    -ddl-timeout 2m
```

### 7. Wide Table With JSON Workload

Generate writes for `wide_table_with_json_primary` and `wide_table_with_json_secondary` (two tables per shard). Use `-row-size` to control payload width and `-table-count` to control shard count.

```bash
./workload -action write \
    -database-host 127.0.0.1 \
    -database-port 4000 \
    -database-db-name json_payload \
    -total-row-count 1000000 \
    -table-count 16 \
    -workload-type wide_table_with_json \
    -row-size $((16 * 1024)) \
    -thread 32 \
    -batch-size 32 \
    -percentage-for-update 0.5 \
    -percentage-for-delete 0.05
```

### 8. Wide Row Churn Workload

`wide_row_churn` runs against `node_2425` using the original table's clustered
BIGINT primary key, binary columns and unique secondary index. Use a dedicated
TiDB test database.

```bash
cd tools/workload
go build -mod=readonly -o ./bin/workload .

./bin/workload -workload-type wide_row_churn -action prepare \
    -database-host 127.0.0.1 -database-port 4000 -database-db-name node_bench \
    -thread 128 -batch-size 128 -total-row-count 1000000 -pre-split-regions 128

./bin/workload -workload-type wide_row_churn -action write \
    -database-host 127.0.0.1 -database-port 4000 -database-db-name node_bench \
    -thread 256

# Use multi-row INSERTs to reduce the number of insert transactions.
./bin/workload -workload-type wide_row_churn -action write \
    -database-host 127.0.0.1 -database-port 4000 -database-db-name node_bench \
    -thread 256 -write-insert-batch-size 16

# Place each batch randomly, with adjacent keys inside the batch.
./bin/workload -workload-type wide_row_churn -action write \
    -database-host 127.0.0.1 -database-port 4000 -database-db-name node_bench \
    -thread 256 -write-insert-batch-size 16 -write-insert-key-mode adjacent
```

- Create `node_bench` before starting. By default, prepare uses `-thread`
  concurrent loaders and inserts exactly `-total-row-count` rows into an empty
  table, including the final partial batch. Re-run with the same count and
  `-skip-create-table` to fill
  in missing seed rows after interruption. The example seed size is for a smoke
  test. Increase it for longer runs and larger TiKV keyspaces.
- Prepare starts at logical row ordinal zero by default. To skip a known range
  of already attempted rows or append a disjoint range, pass
  `-prepare-start-row N -skip-create-table`. It processes `[N, total-row-count)`;
  `-total-row-count` is still the exclusive end, not the number of additional
  rows. For example, `-prepare-start-row 1000000 -total-row-count 2000000`
  processes one million ordinals. Existing rows are kept, and their no-op
  updates do not increase `insertedRows`. `preparedRows` counts all successfully
  processed input rows, including duplicates.
- `-prepare-start-row` is an explicit offset, not an automatic checkpoint.
  Lower ordinals are not checked or filled. If an interrupted run left holes
  below the offset, re-run from zero to fill those holes. Do not infer the
  offset from `MAX(__node_id)` or an estimated table row count: prepare
  permutes logical ordinals across the full primary-key range.
- `-pre-split-regions` optionally pre-splits and scatters both the record and
  unique-index ranges before loading. Use `SHOW TABLE node_2425 REGIONS` to inspect
  the distribution. Both prepare and write spread inserts over the nonnegative
  BIGINT range. [TiDB Region splitting](https://docs.pingcap.com/tidb/stable/sql-statement-split-region/)
- Write uses one autocommit statement per operation and runs until interrupted.
  `-write-insert-batch-size` controls rows per INSERT and defaults to 1; it only
  applies to write mode. `-batch-size` controls prepare mode inserts.
  With single-row inserts, the statement weights are 260 inserts, 19 primary-key `IN` deletes,
  13 point updates of `events`, and 13 point updates of `hidden` and `events`.
  Delete batches average 13 rows and can reach 100. At 20,000 inserted rows per
  second, the mix targets roughly 19,000 deletes and 2,000 updates per second.
  With larger INSERT batches, the non-insert statement weights scale with the
  insert batch size to preserve these row ratios. Updates remain single-row and
  the delete batch distribution is unchanged.
- `-write-insert-key-mode random` is the default: each inserted key is chosen
  independently across the worker's range. `adjacent` chooses a fresh random
  starting position for each batch and fills it with neighboring odd primary
  keys, keeping all keys inside the worker's range and separate from even
  prepare keys. This also groups unique-index keys because they encode the
  primary key. Batches stay distributed across the table; they do not append
  only at the end. Adjacent batches aim to involve fewer Regions per transaction,
  but may cross Region boundaries and do not guarantee higher throughput.
  Switching modes does not require preparing the table again.
- Each worker samples live primary keys with bounded range reads, then uses those
  keys for deletes and updates. A seeded table keeps the hit rate high, including
  when restarting write. Worker memory for sampling is independent of table size.
- `-row-size` defaults to 3,600 bytes of synthetic binary values, mostly in
  `aux_data` and `events`. Use the same value in prepare and write. Write
  concurrency is controlled by `-thread`. Each worker uses one TiDB connection
  and up to seven prepared statements. The progress log reports affected rows by
  operation, completed delete statements, sample queries, and errors.

## Notes

- Ensure the database is properly configured and has the necessary permissions.
- Adjust the thread and batch-size parameters based on your needs.
- Use `-batch-in-txn` to wrap each batch in a single explicit transaction (BEGIN/COMMIT).
- `wide_table_with_json` always generates JSON-like payload data.
- For workloads that support partitioned tables (e.g. bank3), set `-partitioned=false` to create non-partitioned tables.
- `-bank3-partitioned` is deprecated; use `-partitioned`.
