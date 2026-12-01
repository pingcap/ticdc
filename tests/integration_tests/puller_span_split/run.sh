#!/bin/bash
# Exercise internal puller splitting with one table and a few explicit Regions.

set -euo pipefail

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$CUR/../_utils/test_prepare"
WORK_DIR=$OUT_DIR/$TEST_NAME
CDC_BINARY=cdc.test
SINK_TYPE=$1
CHANGEFEED_ID=puller-span-split

if [ "$SINK_TYPE" != "mysql" ]; then
	exit 0
fi

wait_for() {
	local attempt
	for ((attempt = 0; attempt < 60; attempt++)); do
		if "$@"; then
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for $*" >&2
	return 1
}

split_subscription_ready() {
	curl -fsS --max-time 5 \
		"http://127.0.0.1:8300/debug/puller?subscription_limit=20&region_limit=1&keyspace=$KEYSPACE_NAME" \
		>"$WORK_DIR/puller.json" || return 1
	jq -e --arg table_id "$table_id" '
		[.slow_subscriptions[] | select(.table_id == $table_id)] as $children |
		($children | map(.parent_subscription_id) | unique) as $parents |
		($children | length) >= 2 and
		($parents | length) == 1 and $parents[0] != null and $parents[0] != "0" and
		($children | map(.subscription_id) | unique | length) == ($children | length) and
		all($children[]; .subscription_id != $parents[0] and .initialized and
			.locked_regions > 0 and .uncovered_ranges == 0)
	' "$WORK_DIR/puller.json" >/dev/null
}

rows_match() {
	local actual
	actual=$(mysql -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -uroot -N -B \
		-e "SELECT GROUP_CONCAT(CONCAT(id, ':', val) ORDER BY id) FROM puller_span_split.t") || return 1
	[[ $actual == "$1" ]]
}

checkpoint_advanced() {
	local checkpoint
	checkpoint=$(curl -fsS --max-time 5 \
		"http://127.0.0.1:8300/api/v2/changefeeds/$CHANGEFEED_ID?keyspace=$KEYSPACE_NAME" |
		jq -er '.checkpoint_ts') || return 1
	[[ $checkpoint =~ ^[0-9]+$ ]] && ((checkpoint >= target_ts))
}

run() {
	rm -rf "$WORK_DIR"
	mkdir -p "$WORK_DIR"
	SKIP_TIFLASH=1 start_tidb_cluster --workdir "$WORK_DIR"
	# The feed starts after table creation, so prepare the downstream schema too.
	local ddl='CREATE DATABASE puller_span_split;
		CREATE TABLE puller_span_split.t (id INT PRIMARY KEY CLUSTERED, val INT);'
	run_sql "$ddl" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	run_sql "$ddl" "$DOWN_TIDB_HOST" "$DOWN_TIDB_PORT"
	run_sql 'SPLIT TABLE puller_span_split.t BY (10), (20), (30);' "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	table_id=$(get_table_id puller_span_split t)
	local start_ts
	start_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	# Rows on both sides of every split key exercise the half-open boundaries.
	# Commit after startTs but before creating the feed to cover initial scanning.
	run_sql 'INSERT INTO puller_span_split.t VALUES
		(0,0),(1,1),(9,9),(10,10),(11,11),(19,19),
		(20,20),(21,21),(29,29),(30,30),(31,31),(39,39);' "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --config "$CUR/conf/server.toml"
	cdc_cli_changefeed create -c "$CHANGEFEED_ID" --start-ts "$start_ts" \
		--sink-uri "mysql://root@$DOWN_TIDB_HOST:$DOWN_TIDB_PORT/" --config "$CUR/conf/changefeed.toml"
	wait_for split_subscription_ready
	# One table dispatcher plus the table-trigger dispatcher; no maintainer split.
	query_dispatcher_count 127.0.0.1:8300 "$CHANGEFEED_ID" 2 30 eq
	wait_for rows_match '0:0,1:1,9:9,10:10,11:11,19:19,20:20,21:21,29:29,30:30,31:31,39:39'

	# One transaction modifies rows across the internal spans after initialization.
	run_sql 'BEGIN;
		UPDATE puller_span_split.t SET val = val + 100;
		DELETE FROM puller_span_split.t WHERE id IN (1,11,21,31);
		INSERT INTO puller_span_split.t VALUES (2,202),(12,212),(22,222),(32,232);
		COMMIT;' "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	target_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	wait_for checkpoint_advanced
	rows_match '0:100,2:202,9:109,10:110,12:212,19:119,20:120,22:222,29:129,30:130,32:232,39:139'
	cleanup_process "$CDC_BINARY"
}

trap 'stop_test "$WORK_DIR"' EXIT
run
check_logs "$WORK_DIR"
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
