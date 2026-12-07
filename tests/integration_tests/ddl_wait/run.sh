#!/bin/bash

set -eu

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source $CUR/../_utils/test_prepare
WORK_DIR=$OUT_DIR/$TEST_NAME
CDC_BINARY=cdc.test
SINK_TYPE=$1

function check_downstream_indexes_match_upstream() {
	schema_name=$1
	table_name=$2
	upstream_indexes=$(mysql -uroot -h${UP_TIDB_HOST} -P${UP_TIDB_PORT} --default-character-set utf8mb4 -N -B \
		-e "SELECT INDEX_NAME, NON_UNIQUE, INDEX_TYPE, SEQ_IN_INDEX, IFNULL(COLUMN_NAME, ''), IFNULL(COLLATION, ''), IFNULL(SUB_PART, ''), IFNULL(NULLABLE, '') \
		FROM INFORMATION_SCHEMA.STATISTICS \
		WHERE TABLE_SCHEMA='${schema_name}' AND TABLE_NAME='${table_name}' \
		ORDER BY INDEX_NAME, SEQ_IN_INDEX;")
	downstream_indexes=$(mysql -uroot -h${DOWN_TIDB_HOST} -P${DOWN_TIDB_PORT} --default-character-set utf8mb4 -N -B \
		-e "SELECT INDEX_NAME, NON_UNIQUE, INDEX_TYPE, SEQ_IN_INDEX, IFNULL(COLUMN_NAME, ''), IFNULL(COLLATION, ''), IFNULL(SUB_PART, ''), IFNULL(NULLABLE, '') \
		FROM INFORMATION_SCHEMA.STATISTICS \
		WHERE TABLE_SCHEMA='${schema_name}' AND TABLE_NAME='${table_name}' \
		ORDER BY INDEX_NAME, SEQ_IN_INDEX;")

	if [ "${upstream_indexes}" != "${downstream_indexes}" ]; then
		echo "index metadata mismatch for ${schema_name}.${table_name}"
		echo "upstream indexes:"
		printf '%s\n' "${upstream_indexes}"
		echo "downstream indexes:"
		printf '%s\n' "${downstream_indexes}"
		return 1
	fi
}

# This test simulates DDL operations that take a long time.
# TiCDC blocks DDL operations until its state is not running, except for adding indexes.
# TiCDC also checks add index ddl state before execute a new DDL.
function run() {
	# No need to test kafka and storage sink.
	if [ "$SINK_TYPE" != "mysql" ]; then
		return
	fi
	rm -rf $WORK_DIR && mkdir -p $WORK_DIR

	start_tidb_cluster --workdir $WORK_DIR

	run_cdc_server_with_guard --max-restarts 3 --workdir $WORK_DIR --binary $CDC_BINARY

	cd $CUR
	GO111MODULE=on go run test.go

	TOPIC_NAME="ticdc-ddl-wait-test-$RANDOM"
	SINK_URI="mysql://root@127.0.0.1:3306/?read-timeout=300ms"

	changefeed_id="ddl-wait"
	cdc_cli_changefeed create --sink-uri="$SINK_URI" -c=${changefeed_id}

	run_sql "update test.t set col = 11 where id = 1;"
	run_sql "alter table test.t modify column col decimal(30,10);"
	run_sql "update test.t set col = 22 where id = 2;"
	run_sql "alter table test.t add index idx_col (col);"
	# The downstream add index DDL may finish quickly with fast reorg enabled,
	# so we need a short fixed-interval polling to avoid missing the running window.
	for i in $(seq 1 120); do
		run_sql 'SELECT JOB_ID FROM information_schema.ddl_jobs WHERE DB_NAME = "test" AND TABLE_NAME = "t" AND JOB_TYPE LIKE "add index%" AND (STATE = "running" OR STATE = "queueing") LIMIT 1;' \
			"${DOWN_TIDB_HOST}" "${DOWN_TIDB_PORT}" >/dev/null 2>&1 || true
		if check_contains 'JOB_ID:' >/dev/null 2>&1; then
			break
		fi
		sleep 0.5
	done
	check_contains 'JOB_ID:'
	run_sql "update test.t set col = 33 where id = 3;"
	run_sql "create table test.t_like like test.t;"
	run_sql "update test.t set col = 44 where id = 4;"
	run_sql "create table test.finish_mark (a int primary key);"
	check_table_exists test.finish_mark ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT} 300
	check_table_exists test.t_like ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT} 300
	run_sql "show index from test.t_like where Key_name='idx_col';" ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT}
	check_contains "Key_name: idx_col"

	# ensure all dml / ddl related to test.t finish
	check_cdc_server_guard --workdir "$WORK_DIR"
	check_sync_diff $WORK_DIR $CUR/conf/diff_config.toml 300
	check_cdc_server_guard --workdir "$WORK_DIR"

	# Verify the long-running modify column DDL completed once downstream without being retried.
	modify_jobs=$(mysql -uroot -h${DOWN_TIDB_HOST} -P${DOWN_TIDB_PORT} -N -B \
		-e "SELECT STATE FROM information_schema.ddl_jobs WHERE DB_NAME = 'test' AND TABLE_NAME = 't' AND JOB_TYPE = 'modify column';")
	if [ "${modify_jobs}" != "synced" ]; then
		echo "expected a single synced modify column DDL job downstream, got: ${modify_jobs}"
		exit 1
	fi

	# indexes should be the same when CDC retries happened
	# ref: https://github.com/pingcap/tiflow/issues/12128
	check_cdc_server_guard --workdir "$WORK_DIR"
	stop_cdc_server_guards

	run_sql "update test.t set col = 55 where id = 5;"
	run_sql "alter table test.t add index (col);"
	run_sql "update test.t set col = 66 where id = 6;"
	run_sql "alter table test.t add index (col);"
	run_sql "update test.t set col = 77 where id = 7;"
	sleep 10
	cleanup_process $CDC_BINARY
	run_cdc_server_with_guard --max-restarts 3 --workdir $WORK_DIR --binary $CDC_BINARY
	# make sure all tables are equal in upstream and downstream
	check_cdc_server_guard --workdir "$WORK_DIR"
	check_sync_diff $WORK_DIR $CUR/conf/diff_config.toml 300
	check_cdc_server_guard --workdir "$WORK_DIR"

	# anonymous add index related ddl
	run_sql "create table test.t_anon_idx (id int primary key, a int, b int, c int);"
	run_sql "insert into test.t_anon_idx values (1, 10, 20, 30), (2, 11, 21, 31), (3, 12, 22, 32);"
	run_sql "alter table test.t_anon_idx add index (a);"
	run_sql "alter table test.t_anon_idx add index idx_b (b), add index (a);"
	run_sql "alter table test.t_anon_idx add index (a), add unique (b, c);"
	run_sql "alter table test.t_anon_idx add index (a), add column d int;"
	run_sql "alter table test.t_anon_idx add column e int, add index (a);"
	run_sql "alter table test.t_anon_idx drop column d, drop column e;"
	run_sql "alter table test.t_anon_idx add index a_7(a);"
	run_sql "alter table test.t_anon_idx add index (a);"
	run_sql "alter table test.t_anon_idx add index (a);"
	run_sql "alter table test.t_anon_idx add index (a);"
	run_sql "create table test.t_anon_idx_like like test.t_anon_idx;"
	run_sql "insert into test.t_anon_idx values (4, 13, 23, 33);"
	check_table_exists test.t_anon_idx ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT} 300
	check_table_exists test.t_anon_idx_like ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT} 300
	check_downstream_indexes_match_upstream test t_anon_idx
	check_downstream_indexes_match_upstream test t_anon_idx_like

	# ensure both data and index schema are eventually consistent after anonymous index ddl
	check_cdc_server_guard --workdir "$WORK_DIR"
	check_sync_diff $WORK_DIR $CUR/conf/diff_config.toml 300
	check_cdc_server_guard --workdir "$WORK_DIR"
	stop_cdc_server_guards
	cleanup_process $CDC_BINARY
}

trap 'stop_test $WORK_DIR' EXIT
run $*
check_logs $WORK_DIR
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
