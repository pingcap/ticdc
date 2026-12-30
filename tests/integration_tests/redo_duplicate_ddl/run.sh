#!/bin/bash

# Reproduce #7216 with one real restart while downstream is blocked.
set -euo pipefail

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$CUR/../_utils/test_prepare"
WORK_DIR="$OUT_DIR/$TEST_NAME"
CDC_BINARY=${CDC_BINARY:-cdc.test}
SINK_URI="mysql://root@${DOWN_TIDB_HOST}:${DOWN_TIDB_PORT}/"
upstream=(mysql -uroot -h "$UP_TIDB_HOST" -P "$UP_TIDB_PORT" -NB)
downstream=(mysql -uroot -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -NB)

function check_redo_checkpoint() {
	local meta
	meta=$(cdc redo meta --storage "$1" --tmp-dir "$2")
	[[ "$meta" =~ checkpoint-ts:([0-9]+) && ${BASH_REMATCH[1]} -gt "$3" ]]
}
export -f check_redo_checkpoint

function stop_after_redo_flush() {
	local tso
	tso=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	ensure 12 check_redo_resolved_ts "$1" "$tso" "$2" "$WORK_DIR/meta"
	cleanup_process "$CDC_BINARY"
}

function test_replay() {
	local arch=$1 newarch=$2
	local db="redo_$arch"
	local storage="file://$WORK_DIR/$arch"
	local config="$WORK_DIR/$arch.toml"
	local server_args=(--workdir "$WORK_DIR" --binary "$CDC_BINARY" --cluster-id "$arch")
	cat >"$config" <<EOF
[filter]
rules = ['$db.*']
[consistent]
level = "eventual"
storage = "$storage"
EOF
	TICDC_NEWARCH=$newarch run_cdc_server "${server_args[@]}" --logsuffix ".$arch"
	cdc_cli_changefeed create --changefeed-id "$arch" --sink-uri "$SINK_URI" --config "$config"

	"${upstream[@]}" -e "CREATE DATABASE $db;
		USE $db;
		CREATE TABLE a (id INT PRIMARY KEY, v VARCHAR(20));
		CREATE TABLE b (id INT PRIMARY KEY, v VARCHAR(20));
		INSERT INTO a VALUES (1, 'from-a');
		INSERT INTO b VALUES (1, 'from-b');
		CREATE TABLE pt (id INT PRIMARY KEY, v VARCHAR(20)) PARTITION BY RANGE (id)
			(PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20));
		CREATE TABLE x (id INT PRIMARY KEY, v VARCHAR(20));
		INSERT INTO pt VALUES (1, 'part-row'), (11, 'p1');
		INSERT INTO x VALUES (2, 'table-row');"
	local baseline
	baseline=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	ensure 12 check_redo_checkpoint "$storage" "$WORK_DIR/meta" "$baseline"

	# Keep the update uncommitted downstream while redo advances past both DDLs.
	coproc LOCKER { "${downstream[@]}" --unbuffered "$db"; }
	local locked lock_pid=$LOCKER_PID lock_fd=${LOCKER[1]}
	echo "BEGIN PESSIMISTIC; SELECT v FROM a WHERE id = 1 FOR UPDATE;" >&"$lock_fd"
	read -r -t 30 locked <&"${LOCKER[0]}"
	[[ "$locked" == "from-a" ]]

	# The legacy writer splits multi-table renames and cannot represent a cyclic swap.
	local swap="" expected_ddls=1
	if [[ "$newarch" == true ]]; then
		swap="RENAME TABLE a TO tmp, b TO a, tmp TO b;"
		expected_ddls=2
	fi
	"${upstream[@]}" "$db" -e "UPDATE a SET v = 'from-a2' WHERE id = 1;
		$swap
		ALTER TABLE pt EXCHANGE PARTITION p0 WITH TABLE x;
		INSERT INTO a VALUES (100, 'after-ddl');"
	stop_after_redo_flush "$arch" "$storage"

	# Ignore the CREATEs from the initial replication. Each later DDL should
	# have one file before restart and two with different UUIDs afterwards.
	local file prefix prefixes=() copies
	for file in "$WORK_DIR/$arch/"*_ddl_*.log; do
		prefix=${file%_*}
		if [[ ${prefix##*_} -gt "$baseline" ]]; then
			prefixes+=("$prefix")
		fi
	done
	if [[ ${#prefixes[@]} != "$expected_ddls" ]]; then
		echo "Expected $expected_ddls DDL files before restart, got ${#prefixes[@]}" >&2
		exit 1
	fi

	TICDC_NEWARCH=$newarch run_cdc_server "${server_args[@]}" --logsuffix ".$arch.restart"
	stop_after_redo_flush "$arch" "$storage"
	echo "ROLLBACK;" >&"$lock_fd"
	exec {lock_fd}>&-
	wait "$lock_pid"

	local meta checkpoint
	meta=$(cdc redo meta --storage "$storage" --tmp-dir "$WORK_DIR/meta")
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
	cdc redo apply --storage "$storage" --tmp-dir "$WORK_DIR/apply-$arch" \
		--sink-uri "$SINK_URI" >"$WORK_DIR/apply-$arch.log" 2>&1

	# Both DDLs can succeed twice while leaving the rows in the wrong tables.
	local query="SELECT 'a', id, v FROM a ORDER BY id;
		SELECT 'b', id, v FROM b ORDER BY id;
		SELECT 'pt', id, v FROM pt ORDER BY id;
		SELECT 'x', id, v FROM x ORDER BY id;"
	"${upstream[@]}" "$db" -e "$query" >"$WORK_DIR/$arch.expected"
	"${downstream[@]}" "$db" -e "$query" >"$WORK_DIR/$arch.actual"
	diff -u "$WORK_DIR/$arch.expected" "$WORK_DIR/$arch.actual"
	grep -F "[appliedDDLCount=$expected_ddls]" "$WORK_DIR/apply-$arch.log"
}

if [[ "$1" != "mysql" ]]; then
	exit 0
fi

rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR"
trap 'stop_test "$WORK_DIR"' EXIT
start_tidb_cluster --workdir "$WORK_DIR"
if [[ "$NEXT_GEN" != 1 ]]; then
	test_replay legacy false
fi
test_replay new true
check_logs "$WORK_DIR"
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
