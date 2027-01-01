#!/bin/bash

set -eu

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source $CUR/../_utils/test_prepare
WORK_DIR=$OUT_DIR/$TEST_NAME
export WORK_DIR
CDC_BINARY=cdc.test
SINK_TYPE=$1
MAX_RETRIES=10

# Extract the checkpoint as text: jq numbers cannot represent every TSO exactly.
function check_target_finished() {
	local id=$1 target_ts=$2
	local result="$WORK_DIR/$id.json"
	curl -sf "http://${CDC_HOST}:${CDC_PORT}/api/v2/changefeeds/$id?keyspace=$KEYSPACE_NAME" -o "$result" || return 1
	jq -e '.state == "finished"' "$result" >/dev/null || return 1
	local checkpoint
	checkpoint=$(grep -oE '"checkpoint_ts"[[:space:]]*:[[:space:]]*[0-9]+' "$result" | grep -oE '[0-9]+$')
	[ "$checkpoint" = "$target_ts" ]
}

function check_target_data() {
	local database=$1 expected=$2 actual
	actual=$(mysql -uroot -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -Nse \
		"SELECT GROUP_CONCAT(CONCAT(id, ':', v, ':', marker) ORDER BY id) FROM $database.t;
        SELECT GROUP_CONCAT(column_name ORDER BY ordinal_position) FROM information_schema.columns
            WHERE table_schema='$database' AND table_name='t';
        SELECT COUNT(*) FROM $database.before_target;
        SELECT COUNT(*) FROM information_schema.tables
            WHERE table_schema='$database' AND table_name='after_target'") || return 1
	[ "$actual" = "$(printf '%s\n' "$expected" 'id,v,marker' 1 0)" ]
}

function check_resumed_data() {
	local database=$1 actual
	actual=$(mysql -uroot -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -Nse \
		"SELECT GROUP_CONCAT(CONCAT(id, ':', v, ':', marker, ':', beyond_target) ORDER BY id) FROM $database.t;
        SELECT id FROM $database.after_target") || return 1
	[ "$actual" = "$(printf '%s\n' '1:1000:7:9,4:40:7:9,5:50:7:9,11:1:7:9,12:2:7:9,13:3:7:9' 1)" ]
}

function run_target_ts_regression() {
	local mode=$1 database="target_ts_$1" id="target-ts-$1"
	local start_ts target_ts expected
	local config="$WORK_DIR/$id.toml"
	cat >"$config" <<EOF
memory-quota = 16777216
[filter]
rules = ["$database.*"]
EOF
	start_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	run_sql "CREATE DATABASE $database;
        CREATE TABLE $database.t (id INT PRIMARY KEY, v INT);
        INSERT INTO $database.t VALUES (1, 10), (2, 20), (3, 30)" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	if [ "$mode" = resume ]; then
		cdc_cli_changefeed create --changefeed-id="$id" --start-ts="$start_ts" --sink-uri="$SINK_URI" --config="$config"
		ensure 30 check_table_exists "$database.t" "$DOWN_TIDB_HOST" "$DOWN_TIDB_PORT"
		cdc_cli_changefeed pause --changefeed-id="$id"
		ensure 30 check_changefeed_state "$pd_addr" "$id" stopped null ""
	fi
	# Both DML and table-trigger DDL before T must be included.
	run_sql "INSERT INTO $database.t VALUES (4, 40);
        UPDATE $database.t SET v=11 WHERE id=1;
        DELETE FROM $database.t WHERE id=2;
        ALTER TABLE $database.t ADD COLUMN marker INT DEFAULT 7;
        CREATE TABLE $database.before_target (id INT PRIMARY KEY);
        INSERT INTO $database.before_target VALUES (1)" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	target_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	# Queue newer data and DDL before creating/resuming, so crossing T does not
	# depend on the relative speed of a live writer and the replication pipeline.
	run_sql "INSERT INTO $database.t(id, v) VALUES (5, 50);
        UPDATE $database.t SET v=1000 WHERE id=1;
        DELETE FROM $database.t WHERE id=3;
        ALTER TABLE $database.t ADD COLUMN beyond_target INT DEFAULT 9;
        CREATE TABLE $database.after_target (id INT PRIMARY KEY)" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	expected=$(mysql -uroot -h "$UP_TIDB_HOST" -P "$UP_TIDB_PORT" -Nse \
		"SET @@tidb_snapshot='$target_ts'; SELECT GROUP_CONCAT(CONCAT(id, ':', v, ':', marker) ORDER BY id) FROM $database.t")
	[ "$expected" = "1:11:7,3:30:7,4:40:7" ]
	if [ "$mode" = resume ]; then
		cdc_cli_changefeed update --changefeed-id="$id" --target-ts="$target_ts" --no-confirm
		cdc_cli_changefeed resume --changefeed-id="$id"
	else
		cdc_cli_changefeed create --changefeed-id="$id" --start-ts="$start_ts" \
			--target-ts="$target_ts" --sink-uri="$SINK_URI" --config="$config"
	fi
	ensure 30 check_target_finished "$id" "$target_ts"
	ensure 30 check_target_data "$database" "$expected"
	# Continued upstream writes must not change either the finished checkpoint
	# or the downstream snapshot, including after in-flight messages have drained.
	for i in $(seq 1 3); do
		run_sql "INSERT INTO $database.t(id, v) VALUES ($((10 + i)), $i)" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
		sleep 1
		check_target_finished "$id" "$target_ts"
		check_target_data "$database" "$expected"
	done
	if [ "$mode" = resume ]; then
		cdc_cli_changefeed pause --changefeed-id="$id"
		ensure 30 check_changefeed_state "$pd_addr" "$id" stopped null ""
		cdc_cli_changefeed update --changefeed-id="$id" --target-ts=0 --no-confirm >/dev/null
		ensure 30 "cdc_cli_changefeed query --changefeed-id=$id | grep -v 'Command to ticdc' |
			jq -e '.state == \"stopped\" and .target_ts == 0' >/dev/null"
		ensure 30 check_target_checkpoint "$id" "$target_ts"
		cdc_cli_changefeed resume --changefeed-id="$id" --no-confirm
		ensure 30 check_changefeed_state "$pd_addr" "$id" normal null ""
		# Check both the backlog beyond T and a fresh write to a table created after T.
		run_sql "INSERT INTO $database.after_target VALUES (1)" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
		ensure 30 check_resumed_data "$database"
		cdc_cli_changefeed pause --changefeed-id="$id"
	fi
}

function check_target_checkpoint() {
	local id=$1 expected=$2 actual
	actual=$(curl -sf "http://${CDC_HOST}:${CDC_PORT}/api/v2/changefeeds/$id?keyspace=$KEYSPACE_NAME" |
		grep -oE '"checkpoint_ts"[[:space:]]*:[[:space:]]*[0-9]+' | grep -oE '[0-9]+$') || return 1
	[ "$actual" = "$expected" ]
}

function check_target_ddl_written() {
	local id=$1 target_ts=$2 count
	count=$(mysql -uroot -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -Nse \
		"SELECT COUNT(*) FROM tidb_cdc.ddl_ts_v1 WHERE changefeed='$KEYSPACE_NAME/$id'
        AND table_id=0 AND ddl_ts=$target_ts AND finished=1") || return 1
	[ "$count" = 1 ]
}

function run_target_ts_ddl_failover() {
	local database=target_ts_ddl_failover id=target-ts-ddl-failover
	local start_ts target_ts table_id writer_pid job_id done_start_ts pattern
	local dispatcher_failpoint=github.com/pingcap/ticdc/downstreamadapter/dispatcher
	local config="$WORK_DIR/$id.toml"
	cat >"$config" <<EOF
[filter]
rules = ["$database.*"]
EOF
	start_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	run_sql "CREATE DATABASE $database;
        CREATE TABLE $database.t (id INT PRIMARY KEY, v INT);
        INSERT INTO $database.t VALUES (1, 10), (2, 20);
        RENAME TABLE $database.t TO $database.renamed" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	# TiCDC uses the commit-ts of the job-table Done row, rather than the
	# later FinishedTS in DDL history. Read that exact MVCC version for T.
	job_id=$(mysql -uroot -h "$UP_TIDB_HOST" -P "$UP_TIDB_PORT" -Nse \
		"SELECT job_id FROM mysql.tidb_ddl_history WHERE db_name='$database' ORDER BY job_id DESC LIMIT 1")
	curl -sf "http://$UP_TIDB_HOST:$UP_TIDB_STATUS/mvcc/key/mysql/tidb_ddl_job/$job_id?decode=true" \
		-o "$WORK_DIR/$id-mvcc.json"
	done_start_ts=$(jq -er '[.data | to_entries[] | select((.value.job_meta | fromjson | .state) == 4) | .key] | first' \
		"$WORK_DIR/$id-mvcc.json")
	# Keep commit-ts as text throughout: jq numeric output would round TSOs.
	pattern="\"start_ts\"[[:space:]]*:[[:space:]]*$done_start_ts"
	pattern="$pattern[[:space:]]*,[[:space:]]*\"commit_ts\"[[:space:]]*:[[:space:]]*[0-9]+"
	target_ts=$(tr -d '\n' <"$WORK_DIR/$id-mvcc.json" | grep -oE "$pattern" |
		grep -oE '"commit_ts"[[:space:]]*:[[:space:]]*[0-9]+' | grep -oE '[0-9]+$')
	[ "$target_ts" -gt "$start_ts" ]
	run_sql "INSERT INTO $database.renamed VALUES (3, 30)" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	enable_failpoint --name github.com/pingcap/ticdc/maintainer/scheduler/StopBalanceScheduler --expr 'return(true)'
	enable_failpoint --name "$dispatcher_failpoint/BlockOrWaitBeforeWrite" --expr pause
	enable_failpoint --name "$dispatcher_failpoint/BlockOrWaitReportAfterWrite" --expr pause
	cdc_cli_changefeed create --changefeed-id="$id" --start-ts="$start_ts" \
		--target-ts="$target_ts" --sink-uri="$SINK_URI" --config="$config"
	ensure 30 check_table_exists "$database.t" "$DOWN_TIDB_HOST" "$DOWN_TIDB_PORT"
	# Keep the original table trigger writer on node 1 and its table on node 2.
	GO_FAILPOINTS='github.com/pingcap/ticdc/maintainer/scheduler/StopBalanceScheduler=return(true)' \
		run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --logsuffix target-survivor --addr "127.0.0.1:8301"
	table_id=$(get_table_id "$database" renamed)
	move_table_with_retry "127.0.0.1:8301" "$table_id" "$id" 30
	disable_failpoint --name "$dispatcher_failpoint/BlockOrWaitBeforeWrite"
	ensure 30 check_target_ddl_written "$id" "$target_ts"
	ensure 30 check_target_checkpoint "$id" "$((target_ts - 1))"
	writer_pid=$(get_cdc_pid "$CDC_HOST" "$CDC_PORT")
	kill -KILL "$writer_pid"
	export CDC_PORT=8301
	# The replacement writer starts at ddl_ts=T. It cannot use checkpoint>T
	# to release the surviving table; the durable DDL completion must suffice.
	ensure 60 check_target_finished "$id" "$target_ts"
	local rows
	rows=$(mysql -uroot -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -Nse \
		"SELECT GROUP_CONCAT(CONCAT(id, ':', v) ORDER BY id) FROM $database.renamed")
	[ "$rows" = '1:10,2:20' ]
	run_sql "INSERT INTO $database.renamed VALUES (4, 40)" "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	sleep 3
	check_target_finished "$id" "$target_ts"
	rows=$(mysql -uroot -h "$DOWN_TIDB_HOST" -P "$DOWN_TIDB_PORT" -Nse \
		"SELECT GROUP_CONCAT(CONCAT(id, ':', v) ORDER BY id) FROM $database.renamed")
	[ "$rows" = '1:10,2:20' ]
	check_table_not_exists "$database.t" "$DOWN_TIDB_HOST" "$DOWN_TIDB_PORT"
}

export -f check_target_finished check_target_data check_resumed_data check_target_checkpoint check_target_ddl_written

function run() {
	rm -rf $WORK_DIR && mkdir -p $WORK_DIR
	start_tidb_cluster --workdir $WORK_DIR

	pd_addr="http://$UP_PD_HOST_1:$UP_PD_PORT_1"
	TOPIC_NAME="ticdc-changefeed-pause-resume-$RANDOM"
	case $SINK_TYPE in
	kafka) SINK_URI="kafka://127.0.0.1:9092/$TOPIC_NAME?protocol=open-protocol&partition-num=4&kafka-version=${KAFKA_VERSION}&max-message-bytes=10485760" ;;
	storage) SINK_URI="file://$WORK_DIR/storage_test/$TOPIC_NAME?protocol=canal-json&enable-tidb-extension=true" ;;
	pulsar)
		run_pulsar_cluster $WORK_DIR normal
		SINK_URI="pulsar://127.0.0.1:6650/$TOPIC_NAME?protocol=canal-json&enable-tidb-extension=true"
		;;
	*) SINK_URI="mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1" ;;
	esac

	run_cdc_server --workdir $WORK_DIR --binary $CDC_BINARY --addr "127.0.0.1:8300" --pd $pd_addr
	now=$(run_cdc_cli_tso_query $UP_PD_HOST_1 $UP_PD_PORT_1)
	# 90s after now
	target_ts=$(($now + 90 * 10 ** 3 * 2 ** 18))
	changefeed_id=$(cdc_cli_changefeed create --sink-uri="$SINK_URI" --target-ts=$target_ts 2>&1 | grep '^ID:' | head -n1 | awk -F ' ' '{print $2}')

	case $SINK_TYPE in
	kafka) run_consumer $WORK_DIR "kafka://127.0.0.1:9092/$TOPIC_NAME?protocol=open-protocol&partition-num=4&version=${KAFKA_VERSION}&max-message-bytes=10485760" ;;
	storage | pulsar) run_consumer "$WORK_DIR" "$SINK_URI" ;;
	esac

	run_sql "CREATE DATABASE changefeed_finish;" ${UP_TIDB_HOST} ${UP_TIDB_PORT}
	run_sql "CREATE table changefeed_finish.t (id int primary key auto_increment, t datetime DEFAULT CURRENT_TIMESTAMP)"
	for i in $(seq 1 10); do
		run_sql "insert into changefeed_finish.t values (),(),(),()" ${UP_TIDB_HOST} ${UP_TIDB_PORT}
	done
	check_sync_diff $WORK_DIR $CUR/conf/diff_config.toml

	sleep 90

	ensure $MAX_RETRIES check_changefeed_state "$pd_addr" "$changefeed_id" "finished" "null" ""

	if [ "$SINK_TYPE" = mysql ]; then
		run_target_ts_regression create
		run_target_ts_regression resume
		run_target_ts_ddl_failover
	fi

	cleanup_process $CDC_BINARY
}

trap 'stop_test $WORK_DIR' EXIT
run $*
check_logs $WORK_DIR
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
