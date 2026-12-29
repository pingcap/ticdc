#!/bin/bash

set -euo pipefail

# The Kafka suite also checks that a MySQL changefeed excludes MVs.
if [ "$1" != kafka ]; then
	exit 0
fi

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$CUR/../_utils/test_prepare"
WORK_DIR="$OUT_DIR/$TEST_NAME"
TOPIC="ticdc-materialized-view-$RANDOM"
API="http://$CDC_HOST:$CDC_PORT/api/v2/changefeeds"
enable_mv=""

upstream() {
	mysql -uroot -h"$UP_TIDB_HOST" -P"$UP_TIDB_PORT" -N -B -e "$enable_mv $1"
}

downstream() {
	mysql -uroot -h"$DOWN_TIDB_HOST" -P"$DOWN_TIDB_PORT" -N -B -e "$1"
}

# Wait for both sinks to pass the same timestamp before checking scheduled tables.
wait_for_feeds() {
	local ts state
	ts=$(upstream "BEGIN; SELECT TIDB_CURRENT_TSO(); COMMIT;")
	[[ "$ts" =~ ^[1-9][0-9]+$ ]]
	for _ in $(seq 1 90); do
		if state=$(curl -fsS --max-time 5 "$API?keyspace=$KEYSPACE_NAME") &&
			jq -e --argjson ts "$ts" '
				[.items[] | select(.id == "mv-kafka" or .id == "mv-mysql")] |
				length == 2 and all(.state == "normal" and .checkpoint_tso > $ts)
			' <<<"$state" >/dev/null; then
			return
		fi
		sleep 1
	done
	echo "Changefeeds did not pass $ts: $state" >&2
	return 1
}

check_tables() {
	local feed=$1 actual expected
	shift
	# All feeds have a DDL dispatcher (0).
	expected=$(printf '%s\n' 0 "$@" | jq -sc 'sort')
	actual=$(curl -fsS --max-time 5 --retry 2 --retry-connrefused "$API/$feed/tables?keyspace=$KEYSPACE_NAME" |
		jq -c '[.items[].table_ids[]] | sort')
	echo "$feed scheduled IDs $actual, expected $expected"
	[[ "$actual" == "$expected" ]]
}

check_routing() {
	wait_for_feeds
	check_tables mv-kafka "$base" "$@"
	check_tables mv-mysql "$base"
	[[ "$(downstream "SHOW TABLES FROM mv_it")" == src ]]
}

output_log_id() {
	upstream "SELECT mlog_id FROM information_schema.tidb_mlogs
		WHERE table_schema='mv_it' AND base_table_name='mv_parent'"
}

cutover() {
	local old_parent=$parent old_log new_log
	old_log=$(output_log_id)
	upstream "USE mv_it; REFRESH MATERIALIZED VIEW mv_parent COMPLETE OUT OF PLACE"
	parent=$(get_table_id mv_it mv_parent)
	new_log=$(output_log_id)
	echo "Cutover replaced parent $old_parent with $parent, output log $old_log with $new_log"
	[[ "$old_parent" != "$parent" && -n "$old_log" && -n "$new_log" && "$old_log" != "$new_log" ]]
	check_routing "$parent" "$child"
}

wait_for_simple_rows() {
	local expected=$1 actual
	local query="SELECT GROUP_CONCAT(CONCAT(g, ':', s, ':', n) ORDER BY g) FROM mv_simple.totals"
	for _ in $(seq 1 90); do
		if actual=$(downstream "$query" 2>&1) && [[ "$actual" == "$expected" ]]; then
			return
		fi
		sleep 1
	done
	echo "Simple consumer produced $actual, expected $expected" >&2
	return 1
}

trap 'stop_test "$WORK_DIR"' EXIT
mkdir -p "$WORK_DIR"
start_tidb_cluster --workdir "$WORK_DIR"
run_cdc_server --workdir "$WORK_DIR" --binary cdc.test

# Enable materialized views on each connection if TiDB exposes the session variable.
mv_setting=$(upstream "SHOW VARIABLES LIKE 'tidb_mview_enable'")
if [[ -n "$mv_setting" ]]; then
	enable_mv="SET SESSION tidb_mview_enable=ON;"
fi
printf '[filter]\nrules = ["mv_it.*"]\n' >"$WORK_DIR/feed.toml"
cdc_cli_changefeed create -c mv-mysql --config="$WORK_DIR/feed.toml" \
	--sink-uri="mysql://root:@$DOWN_TIDB_HOST:$DOWN_TIDB_PORT/"

upstream "CREATE DATABASE mv_it; USE mv_it;
	CREATE TABLE src(id INT PRIMARY KEY, g INT NOT NULL, v INT NOT NULL);
	CREATE MATERIALIZED VIEW LOG ON src(g,v);
	INSERT INTO src VALUES (0,0,5);"
# Create a wildcard feed when an MLog already exists. Do not ignore ineligible
# tables or use force-replicate to bypass validation.
cdc_cli_changefeed create -c mv-kafka --config="$WORK_DIR/feed.toml" \
	--sink-uri="kafka://127.0.0.1:9092/$TOPIC?protocol=canal-json&partition-num=1&enable-tidb-extension=true" </dev/null

upstream "USE mv_it;
	CREATE MATERIALIZED VIEW mv_parent(g,s,n) REFRESH FAST AS
		SELECT g,SUM(v),COUNT(*) FROM src GROUP BY g;
	CREATE MATERIALIZED VIEW LOG ON mv_parent(g,s,n);
	CREATE MATERIALIZED VIEW mv_child(g,s,n,nn) REFRESH FAST AS
		SELECT g,SUM(s),COUNT(*),COUNT(s) FROM mv_parent GROUP BY g;
	INSERT INTO src VALUES (1,1,10);
	REFRESH MATERIALIZED VIEW mv_parent FAST;
	REFRESH MATERIALIZED VIEW mv_child FAST;"
base=$(get_table_id mv_it src)
parent=$(get_table_id mv_it mv_parent)
child=$(get_table_id mv_it mv_child)
check_routing "$parent" "$child"

# The LIKE target is an ordinary table. Its DDL must not wait for an MV
# dispatcher or require the source MV to exist in MySQL.
upstream "USE mv_it; CREATE TABLE mv_copy LIKE mv_parent; INSERT INTO mv_copy (g,s,n) VALUES (7,70,1)"
copy_id=$(get_table_id mv_it mv_copy)
wait_for_feeds
check_tables mv-kafka "$base" "$parent" "$child" "$copy_id"
check_tables mv-mysql "$base" "$copy_id"
[[ "$(downstream "SELECT s FROM mv_it.mv_copy WHERE g=7")" == 70 ]]
upstream "DROP TABLE mv_it.mv_copy"

# Group 0 is present at creation and group 2 first appears in the shadow table.
# Only FAST refresh on the active IDs should emit changes for the parent.
upstream "INSERT INTO mv_it.src VALUES (2,2,20)"
cutover
upstream "USE mv_it; INSERT INTO src VALUES (3,3,30); REFRESH MATERIALIZED VIEW mv_parent FAST"
check_routing "$parent" "$child"
cutover

# Group 2 was built in the shadow table. On restart, Kafka should receive
# only the update committed while TiCDC was offline.
kill_cdc_pid "$(get_cdc_pid "$CDC_HOST" "$CDC_PORT")"
upstream "USE mv_it;
	UPDATE src SET v=25 WHERE id=2;
	REFRESH MATERIALIZED VIEW mv_parent FAST;"
run_cdc_server --workdir "$WORK_DIR" --binary cdc.test
check_routing "$parent" "$child"
[[ "$(downstream "SELECT v FROM mv_it.src WHERE id=2")" == 25 ]]

upstream "USE mv_it;
	INSERT INTO src VALUES (4,4,40);
	REFRESH MATERIALIZED VIEW mv_parent FAST;"
[[ "$(upstream "SELECT GROUP_CONCAT(g ORDER BY g) FROM mv_it.mv_parent")" == "0,1,2,3,4" ]]
upstream "USE mv_it;
	DROP MATERIALIZED VIEW mv_child;
	DROP MATERIALIZED VIEW LOG ON mv_parent;
	DROP MATERIALIZED VIEW mv_parent;
	INSERT INTO src VALUES (5,5,50);"
check_routing
[[ "$(downstream "SELECT GROUP_CONCAT(id ORDER BY id) FROM mv_it.src")" == "0,1,2,3,4,5" ]]

# Canal-JSON carries the marker table name on both CREATE and INSERT.
# Consume through the INSERT on the same partition after both DROP events.
upstream "CREATE TABLE mv_it.mv_done(id INT PRIMARY KEY); INSERT INTO mv_it.mv_done VALUES (1)"
kafka_dump --topic "$TOPIC" --until-table mv_done --until-count 2 >"$WORK_DIR/events.log"
python3 "$CUR/check_events.py" "$WORK_DIR/events.log"

# The Simple consumer needs the replacement schema even with periodic
# bootstrap disabled. Only this feed writes to the downstream mv_simple schema.
simple_uri="kafka://127.0.0.1:9092/${TOPIC}-simple?protocol=simple&partition-num=1"
cat >"$WORK_DIR/simple.toml" <<'EOF'
[filter]
rules = ["mv_simple.totals"]

[sink]
send-bootstrap-interval-in-sec = 0
send-bootstrap-in-msg-count = 0
EOF
cdc_cli_changefeed create -c mv-simple --config="$WORK_DIR/simple.toml" --sink-uri="$simple_uri" </dev/null
run_consumer "$WORK_DIR" "$simple_uri" "$WORK_DIR/simple.toml"
upstream "CREATE DATABASE mv_simple; USE mv_simple;
	CREATE TABLE src(id INT PRIMARY KEY, g INT NOT NULL, v INT NOT NULL);
	CREATE MATERIALIZED VIEW LOG ON src(g,v);
	CREATE MATERIALIZED VIEW totals(g,s,n) COMMENT = 'initial totals' REFRESH FAST AS
		SELECT g,SUM(v),COUNT(*) FROM src GROUP BY g;
	INSERT INTO src VALUES (1,1,10);
	REFRESH MATERIALIZED VIEW totals FAST;"
wait_for_simple_rows "1:10:1"
comment_sql="SELECT TABLE_COMMENT FROM information_schema.tables
	WHERE table_schema='mv_simple' AND table_name='totals'"
[[ "$(downstream "$comment_sql")" == "initial totals" ]]

# Only totals is selected. Widening the base column must also widen its group key.
key_type_sql="SELECT DATA_TYPE FROM information_schema.columns
	WHERE table_schema='mv_simple' AND table_name='totals' AND column_name='g'"
[[ "$(downstream "$key_type_sql")" == int ]]
upstream "USE mv_simple;
	ALTER MATERIALIZED VIEW totals COMMENT = 'owner''s totals';
	ALTER TABLE src MODIFY COLUMN g BIGINT NOT NULL;
	INSERT INTO src VALUES (4,4294967296,40);
	REFRESH MATERIALIZED VIEW totals FAST;"
wait_for_simple_rows "1:10:1,4294967296:40:1"
[[ "$(downstream "$comment_sql")" == "owner's totals" ]]
[[ "$(downstream "$key_type_sql")" == bigint ]]

# Keep existing groups across the switch, skip shadow-only group 2 and decode group 3.
old_id=$(get_table_id mv_simple totals)
upstream "USE mv_simple;
	INSERT INTO src VALUES (2,2,20);
	REFRESH MATERIALIZED VIEW totals COMPLETE OUT OF PLACE;
	INSERT INTO src VALUES (3,3,30);
	REFRESH MATERIALIZED VIEW totals FAST;"
new_id=$(get_table_id mv_simple totals)
[[ "$new_id" != "$old_id" ]]
wait_for_simple_rows "1:10:1,3:30:1,4294967296:40:1"
check_tables mv-simple "$new_id"

kill_cdc_pid "$(get_cdc_pid "$CDC_HOST" "$CDC_PORT")"
check_logs "$WORK_DIR"
