#!/bin/bash
# Exercise initial scanning and streaming across eight internal puller spans.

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
	# TiDB lists record Regions in key order. Each child should own one adjacent
	# pair, but the puller debug endpoint orders children and Regions by lag.
	local expected_pairs
	expected_pairs=$(curl -fsS --max-time 5 \
		"http://$UP_TIDB_HOST:$UP_TIDB_STATUS/tables/puller_span_split/t/regions" |
		jq -ce '.record_regions | select(length == 16) | map(.region_id | tostring) |
			[range(0; 16; 2) as $i | .[$i:$i+2] | sort] | sort') || return 1
	curl -fsS --max-time 5 \
		"http://127.0.0.1:8300/debug/puller?subscription_limit=20&region_limit=2&keyspace=$KEYSPACE_NAME" \
		>"$WORK_DIR/puller.json" || return 1
	jq -e --arg table_id "$table_id" --argjson expected_pairs "$expected_pairs" '
		[.slow_subscriptions[] | select(.table_id == $table_id)] as $children |
		($children | map(.parent_subscription_id) | unique) as $parents |
		($parents | length) == 1 and $parents[0] != null and $parents[0] != "0" and
		($children | map(.subscription_id) | unique | length) == 8 and
		($children | map([.slow_regions[].region_id] | sort) | sort) == $expected_pairs and
		all($children[]; .subscription_id != $parents[0] and .initialized and
			.locked_regions == 2 and .initialized_regions == 2 and .uncovered_ranges == 0)
	' "$WORK_DIR/puller.json" >/dev/null
}

checkpoint_advanced() {
	local target_ts=$1 checkpoint
	checkpoint=$(curl -fsS --max-time 5 \
		"http://127.0.0.1:8300/api/v2/changefeeds/$CHANGEFEED_ID?keyspace=$KEYSPACE_NAME" |
		jq -er '.checkpoint_ts') || return 1
	[[ $checkpoint =~ ^[0-9]+$ ]] && ((checkpoint >= target_ts))
}

check_replication() {
	local target_ts
	target_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	wait_for checkpoint_advanced "$target_ts"
	local query='SELECT id, val FROM puller_span_split.t ORDER BY id'
	mysql -h "$UP_TIDB_HOST" -P "$UP_TIDB_PORT" -uroot -N -B -e "$query" >"$WORK_DIR/upstream.tsv"
	mysql -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -uroot -N -B -e "$query" >"$WORK_DIR/downstream.tsv"
	[[ $(wc -l <"$WORK_DIR/upstream.tsv") -eq 12288 ]]
	diff -u "$WORK_DIR/upstream.tsv" "$WORK_DIR/downstream.tsv"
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
	run_sql 'SPLIT TABLE puller_span_split.t BETWEEN (0) AND (16384) REGIONS 16;' "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	table_id=$(get_table_id puller_span_split t)
	local start_ts
	start_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	# Scan 768 rows per Region, including both sides of each split key.
	# Reserve every fourth key for inserts after initialization.
	run_sql 'INSERT INTO puller_span_split.t
		WITH RECURSIVE seq(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM seq WHERE n < 127)
		SELECT id, id FROM (SELECT a.n * 128 + b.n AS id FROM seq a CROSS JOIN seq b) AS ids
		WHERE id % 4 != 2;' "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	# Scale the minimum threshold and target down to 8 and 2 Regions respectively.
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --config "$CUR/conf/server.toml" \
		--failpoint 'github.com/pingcap/ticdc/logservice/logpuller/scaleDownSpanSplitRegionCounts=return(true)'
	cdc_cli_changefeed create -c "$CHANGEFEED_ID" --start-ts "$start_ts" \
		--sink-uri "mysql://root@$DOWN_TIDB_HOST:$DOWN_TIDB_PORT/" --config "$CUR/conf/changefeed.toml"
	wait_for split_subscription_ready
	# One table dispatcher plus the table-trigger dispatcher; no maintainer split.
	query_dispatcher_count 127.0.0.1:8300 "$CHANGEFEED_ID" 2 30 eq
	check_replication

	# One transaction modifies rows across the internal spans after initialization.
	mysql -h "$UP_TIDB_HOST" -P "$UP_TIDB_PORT" -uroot -e 'BEGIN;
		UPDATE puller_span_split.t SET val = val + 100;
		DELETE FROM puller_span_split.t WHERE id % 4 = 1;
		INSERT INTO puller_span_split.t SELECT id + 2, id + 202 FROM puller_span_split.t WHERE id % 4 = 0;
		COMMIT;'
	check_replication
	# The row count is unchanged. Check the ordered rows for the update of 0,
	# deletion of 1 and insertion of 2 even if both sides still match.
	head -n 2 "$WORK_DIR/upstream.tsv" | diff -u <(printf '0\t100\n2\t202\n') -
	cleanup_process "$CDC_BINARY"
}

trap 'stop_test "$WORK_DIR"' EXIT
run
check_logs "$WORK_DIR"
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
