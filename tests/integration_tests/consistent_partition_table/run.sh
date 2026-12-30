#!/bin/bash

set -eu

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source $CUR/../_utils/test_prepare
WORK_DIR=$OUT_DIR/$TEST_NAME
CDC_BINARY=cdc.test
SINK_TYPE=$1

rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"

stop() {
	# to distinguish whether the test failed in the DML synchronization phase or the DDL synchronization phase
	echo $(mysql -h${DOWN_TIDB_HOST} -P${DOWN_TIDB_PORT} -uroot -e "show databases;")
	stop_test $WORK_DIR
}

function check_redo_checkpoint() {
	local meta
	meta=$(cdc redo meta --storage "$1" --tmp-dir "$2")
	[[ "$meta" =~ checkpoint-ts:([0-9]+) && ${BASH_REMATCH[1]} -gt "$3" ]]
}
export -f check_redo_checkpoint

function stop_after_redo_flush() {
	local suffix=$1 tso
	tso=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	ensure 12 check_redo_resolved_ts "$changefeed_id" "$tso" "$storage_path" "$tmp_download_path/meta"
	check_cdc_server_guard --workdir "$WORK_DIR" --logsuffix "$suffix"
	stop_cdc_server_guards
	cleanup_process "$CDC_BINARY"
}

function replicate() {
	local arch=$1 newarch=$2 db=$3
	local changefeed_id="partition-$arch"
	local storage_path="file://$WORK_DIR/redo"
	local tmp_download_path="$WORK_DIR/cdc_data/redo/$changefeed_id"
	local server_args=(--max-restarts 3 --workdir "$WORK_DIR" --binary "$CDC_BINARY" --cluster-id "$arch")
	TICDC_NEWARCH=$newarch run_cdc_server_with_guard "${server_args[@]}" --logsuffix "$arch.server1"
	cdc_cli_changefeed create --changefeed-id "$changefeed_id" --sink-uri="$SINK_URI" --config="$CUR/conf/changefeed.toml"

	if [[ "$newarch" == true ]]; then
		run_sql_file "$CUR/data/create.sql" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	else
		run_sql "CREATE DATABASE $db" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	fi

	# Reproduce #7216. Seed distinct rows so replaying a swap twice is visible.
	local upstream=(mysql -uroot -h "$UP_TIDB_HOST" -P "$UP_TIDB_PORT" -NB "$db")
	"${upstream[@]}" -e "CREATE TABLE a (id INT PRIMARY KEY, v VARCHAR(20));
		CREATE TABLE b LIKE a;
		CREATE TABLE c LIKE a;
		CREATE TABLE d LIKE a;
		INSERT INTO a VALUES (1, 'from-a');
		INSERT INTO b VALUES (1, 'from-b');
		INSERT INTO c VALUES (1, 'from-c');
		INSERT INTO d VALUES (1, 'from-d');
		CREATE TABLE pt (id INT PRIMARY KEY, v VARCHAR(20)) PARTITION BY RANGE (id)
			(PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20));
		CREATE TABLE x LIKE a;
		CREATE TABLE y LIKE a;
		INSERT INTO pt VALUES (1, 'part-row'), (11, 'p1');
		INSERT INTO x VALUES (2, 'table-row');
		INSERT INTO y VALUES (12, 'table-y');"
	local baseline
	baseline=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	ensure 12 check_redo_checkpoint "$storage_path" "$tmp_download_path/meta" "$baseline"

	# Hold the downstream checkpoint behind the DDLs across a restart.
	coproc LOCKER { mysql -uroot -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -NB --unbuffered "$db"; }
	local locked lock_pid=$LOCKER_PID lock_fd=${LOCKER[1]}
	echo "BEGIN PESSIMISTIC; SELECT v FROM a WHERE id = 1 FOR UPDATE;" >&"$lock_fd"
	read -r -t 30 locked <&"${LOCKER[0]}"
	[[ "$locked" == "from-a" ]]

	# Each type has two distinct commit timestamps. Restart writes A, B again.
	# Legacy redo splits multi-table renames and cannot represent a cyclic swap.
	local swaps="" expected_ddls=2
	if [[ "$newarch" == true ]]; then
		swaps="RENAME TABLE a TO tmp, b TO a, tmp TO b;
			RENAME TABLE c TO tmp, d TO c, tmp TO d;"
		expected_ddls=4
	fi
	"${upstream[@]}" -e "UPDATE a SET v = 'from-a2' WHERE id = 1;
		$swaps
		ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE x;
		ALTER TABLE pt EXCHANGE PARTITION p1 WITH TABLE y;
		INSERT INTO a VALUES (100, 'after-ddl');"
	stop_after_redo_flush "$arch.server1"

	# Ignore the CREATEs from the initial replication. The legacy writer can
	# batch both exchanges in a file named after the last commit timestamp.
	local file prefix prefixes=() copies
	for file in "$WORK_DIR/redo/"*_ddl_*.log; do
		prefix=${file%_*}
		if [[ ${prefix##*_} -gt "$baseline" ]]; then
			prefixes+=("$prefix")
		fi
	done
	if [[ "$newarch" == false ]]; then
		prefixes=("${prefixes[-1]}")
	elif [[ ${#prefixes[@]} != "$expected_ddls" ]]; then
		echo "Expected $expected_ddls DDL files before restart, got ${#prefixes[@]}" >&2
		exit 1
	fi

	# Keep the existing partition workload in the second pass only.
	if [[ "$newarch" == true ]]; then
		export GO_FAILPOINTS='github.com/pingcap/ticdc/pkg/sink/mysql/MySQLSinkHangLongTime=return(true);github.com/pingcap/ticdc/pkg/sink/mysql/MySQLSinkExecDDLDelay=return("3600")'
	fi
	TICDC_NEWARCH=$newarch run_cdc_server_with_guard "${server_args[@]}" --logsuffix "$arch.server2"
	if [[ "$newarch" == true ]]; then
		run_sql_file "$CUR/data/prepare.sql" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	fi
	stop_after_redo_flush "$arch.server2"
	export GO_FAILPOINTS=''
	echo "ROLLBACK;" >&"$lock_fd"
	exec {lock_fd}>&-
	wait "$lock_pid"

	local meta checkpoint
	meta=$(cdc redo meta --storage "$storage_path" --tmp-dir "$tmp_download_path/meta")
	echo "$meta"
	if [[ "$newarch" == false ]]; then
		[[ "$meta" == *"version:0" ]]
	fi
	[[ "$meta" =~ checkpoint-ts:([0-9]+) ]]
	checkpoint=${BASH_REMATCH[1]}
	for prefix in "${prefixes[@]}"; do
		if [[ "$checkpoint" -ge ${prefix##*_} ]]; then
			echo "Checkpoint $checkpoint already reached DDL $prefix" >&2
			exit 1
		fi
		copies=("${prefix}_"*.log)
		if [[ ${#copies[@]} != 2 ]]; then
			echo "Expected two redo files for $prefix, got ${#copies[@]}" >&2
			exit 1
		fi
	done

	# Use the current redo applier for both log formats.
	local rts
	[[ "$meta" =~ resolved-ts:([0-9]+) ]]
	rts=${BASH_REMATCH[1]}
	sed -e "s/<placeholder>/$rts/g" -e "s/partition_table\./$db./g" "$CUR/conf/diff_config.toml" >"$WORK_DIR/diff_config.toml"
	cdc redo apply --log-level debug --tmp-dir="$tmp_download_path/apply" \
		--storage="$storage_path" --sink-uri="$SINK_URI" >"$WORK_DIR/cdc_redo.$arch.log" 2>&1
	if [[ "$newarch" == true ]]; then
		# prepare.sql also drops a partition, exchanges twice and reorganizes.
		expected_ddls=$((expected_ddls + 4))
	fi
	grep -F "[appliedDDLCount=$expected_ddls]" "$WORK_DIR/cdc_redo.$arch.log"
	check_sync_diff "$WORK_DIR" "$WORK_DIR/diff_config.toml" 100
}

function run() {
	# we only support eventually consistent replication with MySQL sink
	if [ "$SINK_TYPE" != "mysql" ]; then
		return
	fi

	start_tidb_cluster --workdir $WORK_DIR

	run_sql "set @@global.tidb_enable_exchange_partition=on" ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT}

	SINK_URI="mysql://normal:123456@127.0.0.1:3306/"
	if [[ "$NEXT_GEN" != 1 ]]; then
		replicate legacy false partition_table_legacy
		mv "$WORK_DIR/redo" "$WORK_DIR/redo-legacy"
	fi
	replicate new true partition_table
}

trap stop EXIT
run $*
check_logs $WORK_DIR
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
