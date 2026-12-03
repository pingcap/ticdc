#!/bin/bash

set -eu

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source $CUR/../_utils/test_prepare
WORK_DIR=$OUT_DIR/$TEST_NAME
CDC_BINARY=cdc.test
SINK_TYPE=$1

ddls=("create database ddl_reentrant"
	"create table ddl_reentrant.t3 (a int primary key, b int) partition by range(a) (partition p0 values less than (1000), partition p1 values less than (2000))"
	"create table ddl_reentrant.t4 (a int primary key, b int)"
)

function complete_ddls() {
	# DDLs that are supported since 5.0
	# ddls+=("alter table ddl_reentrant.t2 add column c1 int, add column c2 int, add column c3 int")
	# ddls+=("alter table ddl_reentrant.t2 drop column c1, drop column c2, drop column c3")
	# ddls+=("rename table ddl_reentrant.t2 to ddl_reentrant.tt2, ddl_reentrant.t3 to ddl_reentrant.tt3")
	# ddls+=("rename table ddl_reentrant.tt2 to ddl_reentrant.t2, ddl_reentrant.tt3 to ddl_reentrant.t3")

	# ddls+=("alter table ddl_reentrant.t2 drop primary key")
	# ddls+=("alter table ddl_reentrant.t2 add primary key pk(id)")
	# ddls+=("drop table ddl_reentrant.t2")
	# ddls+=("recover table ddl_reentrant.t2")
	# ddls+=("drop database ddl_reentrant")
	true
}

changefeedid=""
# this test contains `recover table`, which requires super privilege, so we
# can't use the normal user
SINK_URI="mysql://root@127.0.0.1:3306/"

function checkpoint_ts() {
	cdc_cli_changefeed query --changefeed-id=$1 | grep -v "Command to ticdc" | jq '.checkpoint_tso'
}

function check_ts_forward() {
	changefeedid=$1
	rts1=$(cdc_cli_changefeed query --changefeed-id=${changefeedid} | grep -v "Command to ticdc" | jq '.resolved_ts')
	checkpoint1=$(cdc_cli_changefeed query --changefeed-id=${changefeedid} | grep -v "Command to ticdc" | jq '.checkpoint_tso')
	sleep 1
	rts2=$(cdc_cli_changefeed query --changefeed-id=${changefeedid} | grep -v "Command to ticdc" | jq '.resolved_ts')
	checkpoint2=$(cdc_cli_changefeed query --changefeed-id=${changefeedid} | grep -v "Command to ticdc" | jq '.checkpoint_tso')
	if [[ "$rts1" != "null" ]] && [[ "$rts1" != "0" ]]; then
		if [[ "$rts1" -ne "$rts2" ]] || [[ "$checkpoint1" -ne "$checkpoint2" ]]; then
			echo "changefeed is working normally rts: ${rts1}->${rts2} checkpoint: ${checkpoint1}->${checkpoint2}"
			return
		fi
	fi
	exit 1
}

# The checkpoint only moves past a ts once every event before it has been
# consumed, so a checkpoint beyond $2 proves the ddl at that point is applied.
function check_checkpoint_advanced() {
	changefeedid=$1
	checkpoint=$(checkpoint_ts $changefeedid)
	if [[ "$checkpoint" =~ ^[0-9]+$ ]] && [[ "$checkpoint" -gt "$2" ]]; then
		echo "changefeed ${changefeedid} checkpoint ${checkpoint} passed $2"
		return
	fi
	echo "changefeed ${changefeedid} checkpoint ${checkpoint} has not passed $2"
	exit 1
}

export -f checkpoint_ts
export -f check_ts_forward
export -f check_checkpoint_advanced

function ddl_test() {
	ddl=$1

	echo "------------------------------------------"
	echo "test ddl $ddl"

	# The checkpoint before the ddl is also where the ddl is replayed from.
	checkpoint_before=$(checkpoint_ts $changefeedid)
	if ! [[ "$checkpoint_before" =~ ^[0-9]+$ ]] || [[ "$checkpoint_before" -le 0 ]]; then
		echo "invalid initial checkpoint_tso: ${checkpoint_before}"
		exit 1
	fi

	run_sql "$ddl" ${UP_TIDB_HOST} ${UP_TIDB_PORT}
	tso_after=$(run_cdc_cli_tso_query ${UP_PD_HOST_1} ${UP_PD_PORT_1})
	ensure 30 check_checkpoint_advanced $changefeedid $tso_after

	cdc_cli_changefeed pause --changefeed-id=${changefeedid}
	cdc_cli_changefeed resume --no-confirm --changefeed-id=${changefeedid} --overwrite-checkpoint-ts=${checkpoint_before}
	echo "resume changefeed ${changefeedid} from ${checkpoint_before} to replay the ddl (target tso ${tso_after})"
	# ResumeChangefeed synchronously resets checkpoint_tso to checkpoint_before,
	# so advancing past tso_after proves the replayed DDL was handled without stalling.
	ensure 50 check_checkpoint_advanced $changefeedid $tso_after
}

function run() {
	# No need to test kafka and storage sink.
	if [ "$SINK_TYPE" != "mysql" ]; then
		return
	fi

	rm -rf $WORK_DIR && mkdir -p $WORK_DIR

	start_tidb_cluster --workdir $WORK_DIR --tidb-config $CUR/conf/tidb_config.toml

	complete_ddls

	run_cdc_server --workdir $WORK_DIR --binary $CDC_BINARY
	changefeedid=$(cdc_cli_changefeed create --sink-uri="$SINK_URI" | grep '^ID:' | head -n1 | awk '{print $2}')
	ensure 10 check_ts_forward $changefeedid

	for ddl in "${ddls[@]}"; do
		ddl_test "$ddl"
	done

	check_db_exists ddl_reentrant ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT}
	check_table_exists ddl_reentrant.t3 ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT}
	check_table_exists ddl_reentrant.t4 ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT}

	run_sql "insert into ddl_reentrant.t3 values (1, 100)" ${UP_TIDB_HOST} ${UP_TIDB_PORT}
	seed_tso=$(run_cdc_cli_tso_query ${UP_PD_HOST_1} ${UP_PD_PORT_1})
	ensure 30 check_checkpoint_advanced $changefeedid $seed_tso

	ddl_test "alter table ddl_reentrant.t3 exchange partition p0 with table ddl_reentrant.t4 without validation"

	# If replay re-executed exchange partition instead of skipping it via ddl_ts_table,
	# the sentinel row would be swapped back into t3.
	run_sql "select count(*) as cnt from ddl_reentrant.t3 where a = 1 and b = 100" ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT}
	check_contains "cnt: 0"
	run_sql "select count(*) as cnt from ddl_reentrant.t4 where a = 1 and b = 100" ${DOWN_TIDB_HOST} ${DOWN_TIDB_PORT}
	check_contains "cnt: 1"

	cleanup_process $CDC_BINARY
}

trap 'stop_test $WORK_DIR' EXIT
run $*
check_logs $WORK_DIR
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
