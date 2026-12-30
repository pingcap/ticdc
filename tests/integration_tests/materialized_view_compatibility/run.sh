#!/bin/bash

set -euo pipefail

if [ "$1" != mysql ]; then
	exit 0
fi

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$CUR/../_utils/test_prepare"
WORK_DIR="$OUT_DIR/$TEST_NAME"
API="http://$CDC_HOST:$CDC_PORT/api/v2/changefeeds/mv-mysql"
enable_mv=""

upstream() {
	mysql -uroot -h"$UP_TIDB_HOST" -P"$UP_TIDB_PORT" -N -B -e "$enable_mv $1"
}

downstream() {
	mysql -uroot -h"$DOWN_TIDB_HOST" -P"$DOWN_TIDB_PORT" -N -B -e "$1"
}

# Check both scheduling and downstream tables after all preceding DDLs have completed.
check_tables() {
	local ts name id expected actual
	local ids=(0) # DDL dispatcher
	ts=$(upstream "BEGIN; SELECT TIDB_CURRENT_TSO(); COMMIT;")
	[[ "$ts" =~ ^[1-9][0-9]+$ ]]
	ensure 10 "curl -fsS --max-time 5 '$API?keyspace=$KEYSPACE_NAME' |
		jq -e '.state == \"normal\" and .checkpoint_ts > $ts'"

	for name in "$@"; do
		id=$(get_table_id mv_it "$name")
		ids+=("$id")
	done
	expected=$(printf '%s\n' "${ids[@]}" | jq -sc 'sort')
	actual=$(curl -fsS --max-time 5 "$API/tables?keyspace=$KEYSPACE_NAME" |
		jq -c '[.items[].table_ids[]] | sort')
	echo "Scheduled IDs $actual, expected $expected"
	[[ "$actual" == "$expected" ]]
	[[ "$(downstream "SHOW TABLES FROM mv_it" | sort)" == "$(printf '%s\n' "$@" | sort)" ]]
}

trap 'stop_test "$WORK_DIR"' EXIT
mkdir -p "$WORK_DIR"
start_tidb_cluster --workdir "$WORK_DIR"

mv_setting=$(upstream "SHOW VARIABLES LIKE 'tidb_mview_enable'")
if [[ -n "$mv_setting" ]]; then
	enable_mv="SET SESSION tidb_mview_enable=ON;"
fi

# The wildcard feed starts with an existing MV and MLog. Only src needs a downstream copy.
schema="CREATE DATABASE mv_it; USE mv_it;
	CREATE TABLE src(id INT PRIMARY KEY, g INT NOT NULL, v INT NOT NULL);"
downstream "$schema"
upstream "$schema
	CREATE MATERIALIZED VIEW LOG ON src(g,v);
	CREATE MATERIALIZED VIEW mv_parent(g,s,n) REFRESH FAST AS
		SELECT g,SUM(v),COUNT(*) FROM src GROUP BY g;"
run_cdc_server --workdir "$WORK_DIR" --binary cdc.test
printf '[filter]\nrules = ["mv_it.*"]\n' >"$WORK_DIR/feed.toml"
cdc_cli_changefeed create -c mv-mysql --config="$WORK_DIR/feed.toml" \
	--sink-uri="mysql://root:@$DOWN_TIDB_HOST:$DOWN_TIDB_PORT/" </dev/null
check_tables src

upstream "USE mv_it;
	CREATE MATERIALIZED VIEW LOG ON mv_parent(g,s,n);
	CREATE MATERIALIZED VIEW mv_child(g,s,n,nn) REFRESH FAST AS
		SELECT g,SUM(s),COUNT(*),COUNT(s) FROM mv_parent GROUP BY g;
	ALTER MATERIALIZED VIEW mv_child COMMENT = 'child totals';
	INSERT INTO src VALUES (1,1,10);
	REFRESH MATERIALIZED VIEW mv_parent FAST;
	REFRESH MATERIALIZED VIEW mv_child FAST;"
check_tables src
[[ "$(downstream "SELECT v FROM mv_it.src WHERE id=1")" == 10 ]]

# LIKE must work after the source MV changes table ID, even though MySQL has no MV.
old_id=$(get_table_id mv_it mv_parent)
upstream "USE mv_it;
	REFRESH MATERIALIZED VIEW mv_parent COMPLETE OUT OF PLACE;
	CREATE TABLE mv_copy LIKE mv_parent;
	INSERT INTO mv_copy (g,s,n) VALUES (7,70,1);"
new_id=$(get_table_id mv_it mv_parent)
[[ "$new_id" != "$old_id" ]]
check_tables src mv_copy
[[ "$(downstream "SELECT s FROM mv_it.mv_copy WHERE g=7")" == 70 ]]

kill_cdc_pid "$(get_cdc_pid "$CDC_HOST" "$CDC_PORT")"
upstream "USE mv_it;
	UPDATE src SET v=15 WHERE id=1;
	REFRESH MATERIALIZED VIEW mv_parent FAST;"
run_cdc_server --workdir "$WORK_DIR" --binary cdc.test
check_tables src mv_copy
[[ "$(downstream "SELECT v FROM mv_it.src WHERE id=1")" == 15 ]]

upstream "USE mv_it;
	DROP TABLE mv_copy;
	DROP MATERIALIZED VIEW mv_child;
	DROP MATERIALIZED VIEW LOG ON mv_parent;
	DROP MATERIALIZED VIEW mv_parent;
	DROP MATERIALIZED VIEW LOG ON src;
	INSERT INTO src VALUES (2,2,20);"
check_tables src
[[ "$(downstream "SELECT GROUP_CONCAT(v ORDER BY id) FROM mv_it.src")" == "15,20" ]]

kill_cdc_pid "$(get_cdc_pid "$CDC_HOST" "$CDC_PORT")"
check_logs "$WORK_DIR"
