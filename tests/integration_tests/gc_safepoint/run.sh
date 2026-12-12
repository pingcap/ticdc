#!/bin/bash

# This integration test verifies the GC (Garbage Collection) safepoint behavior when TiCDC is running in a cluster.
# It tests:
# 1. Safepoint advances normally when changefeeds are running
# 2. Safepoint stops advancing when all changefeeds are paused
# 3. Safepoint resumes advancing when paused changefeeds are resumed
# 4. Safepoint remains static when there's at least one paused changefeed, even if new changefeeds are created
# 5. Safepoint advances again after removing paused changefeeds
# 6. Safepoint is cleared when all changefeeds are removed
# The test supports multiple sink types (kafka, storage, pulsar, mysql) and includes data sync verification.

set -eu

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source $CUR/../_utils/test_prepare
WORK_DIR=$OUT_DIR/$TEST_NAME
CDC_BINARY=cdc.test
SINK_TYPE=$1
MAX_RETRIES=30

function get_safepoint() {
	pd_addr=$1
	pd_cluster_id=$2
	safe_point=$(ETCDCTL_API=3 etcdctl --endpoints=$pd_addr get /pd/$pd_cluster_id/gc/safe_point/service/ticdc-default --prefix | grep -oE "safe_point\":[0-9]+" | grep -oE "[0-9]+")
	echo $safe_point
}

function clear_gc_worker_safepoint() {
	pd_addr=$1
	pd_cluster_id=$2
	ETCDCTL_API=3 etcdctl --endpoints=$pd_addr del /pd/$pd_cluster_id/gc/safe_point/service/ticdc
}

function get_safepoint_key() {
	local pd_addr=$1 prefix=$2 keys
	keys=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$prefix" --prefix --keys-only) || return 1
	grep -E '/ticdc-default-[0-9]+$' <<<"$keys"
}

function check_safepoint_cleared() {
	local pd_addr=$1 safepoint_key=$2 query
	query=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$safepoint_key" --keys-only) || return 1
	if [ -n "$query" ]; then
		echo "gc safepoint is not cleared: $safepoint_key"
		return 1
	fi
}

function check_safepoint_forward() {
	pd_addr=$1
	pd_cluster_id=$2
	safe_point1=$3
	sleep 1
	safe_point2=$(get_safepoint $pd_addr $pd_cluster_id)
	if [[ "$safe_point1" == "$safe_point2" ]]; then
		echo "safepoint $safe_point1 is not forward"
		exit 1
	fi
}

function check_safepoint_equal() {
	pd_addr=$1
	pd_cluster_id=$2
	safe_point1=$(get_safepoint $pd_addr $pd_cluster_id)
	for i in $(seq 1 3); do
		sleep 1
		safe_point2=$(get_safepoint $pd_addr $pd_cluster_id)
		if [[ "$safe_point1" != "$safe_point2" ]]; then
			echo "safepoint is unexpected forward: $safe_point1 -> $safe_point2"
			exit 1
		fi
	done
}

export -f get_safepoint
export -f get_safepoint_key
export -f check_safepoint_forward
export -f check_safepoint_cleared
export -f check_safepoint_equal
export -f clear_gc_worker_safepoint

function run_next_gen() {
	rm -rf "$WORK_DIR" && mkdir -p "$WORK_DIR"
	start_tidb_cluster --workdir "$WORK_DIR"

	local pd_addr="http://$UP_PD_HOST_1:$UP_PD_PORT_1" server="http://$CDC_HOST:$CDC_PORT"
	local pd_cluster_id keyspace_id keyspace_prefix safepoint_key legacy first second
	pd_cluster_id=$(curl -fsS "$pd_addr/pd/api/v1/cluster" | grep -oE '"id"[[:space:]]*:[[:space:]]*[0-9]+' | grep -oE '[0-9]+$')
	keyspace_id=$(curl -fsS "$pd_addr/pd/api/v2/keyspaces/$KEYSPACE_NAME" | jq -er '.id')
	printf -v keyspace_prefix '/pd/%s/keyspaces/service_safe_point/%08d/ticdc-default-' "$pd_cluster_id" "$keyspace_id"

	export GO_FAILPOINTS='github.com/pingcap/ticdc/coordinator/InjectUpdateGCTickerInterval=return(5)'
	for legacy in 0 1; do
		LEGACY_SAFEPOINT=$legacy run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" \
			--addr "$CDC_HOST:$CDC_PORT" --pd "$pd_addr" --logsuffix "-legacy-$legacy"
		first="gc-first-$legacy"
		second="gc-last-$legacy"
		cdc_cli_changefeed create --server="$server" --changefeed-id="$first" --sink-uri=blackhole://
		cdc_cli_changefeed create --server="$server" --changefeed-id="$second" --sink-uri=blackhole://

		# PD stores both native GC barriers and legacy service safepoints under this prefix.
		# Match the coordinator's exact key and exclude temporary creation barriers.
		ensure 5 get_safepoint_key "$pd_addr" "$keyspace_prefix"
		safepoint_key=$(get_safepoint_key "$pd_addr" "$keyspace_prefix")
		cdc_cli_changefeed remove --server="$server" --changefeed-id="$first"
		[ -n "$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$safepoint_key" --keys-only)" ]
		cdc_cli_changefeed remove --server="$server" --changefeed-id="$second"
		ensure 5 check_safepoint_cleared "$pd_addr" "$safepoint_key"
		cleanup_process "$CDC_BINARY"
	done
}

function run() {
	if [ "$NEXT_GEN" = 1 ]; then
		if [ "$SINK_TYPE" != "mysql" ]; then
			exit 0
		fi
		run_next_gen
		return
	fi

	rm -rf $WORK_DIR && mkdir -p $WORK_DIR
	start_tidb_cluster --workdir $WORK_DIR

	pd_addr="http://$UP_PD_HOST_1:$UP_PD_PORT_1"
	TOPIC_NAME="ticdc-gc-safepoint-$RANDOM"
	case $SINK_TYPE in
	kafka) SINK_URI="kafka://127.0.0.1:9092/$TOPIC_NAME?protocol=open-protocol&partition-num=4&kafka-version=${KAFKA_VERSION}&max-message-bytes=10485760" ;;
	storage) SINK_URI="file://$WORK_DIR/storage_test/$TOPIC_NAME?protocol=canal-json&enable-tidb-extension=true" ;;
	pulsar)
		run_pulsar_cluster $WORK_DIR normal
		SINK_URI="pulsar://127.0.0.1:6650/$TOPIC_NAME?protocol=canal-json&enable-tidb-extension=true"
		;;
	*) SINK_URI="mysql://normal:123456@127.0.0.1:3306/?max-txn-row=1" ;;
	esac
	# Speed up the coordinator GC tick interval to make the test finish quickly.
	# The test checks GC safepoint changes within seconds (see check_safepoint_forward / check_safepoint_equal).
	export GO_FAILPOINTS='github.com/pingcap/ticdc/coordinator/InjectUpdateGCTickerInterval=return(5)'
	run_cdc_server --workdir $WORK_DIR --binary $CDC_BINARY --addr "127.0.0.1:8300" --pd $pd_addr
	changefeed_id=$(cdc_cli_changefeed create --pd=$pd_addr --sink-uri="$SINK_URI" | grep '^ID:' | head -n1 | awk '{print $2}')
	case $SINK_TYPE in
	kafka) run_consumer $WORK_DIR "kafka://127.0.0.1:9092/$TOPIC_NAME?protocol=open-protocol&partition-num=4&version=${KAFKA_VERSION}&max-message-bytes=10485760" ;;
	storage | pulsar) run_consumer "$WORK_DIR" "$SINK_URI" ;;
	esac

	pd_cluster_id=$(curl -s $pd_addr/pd/api/v1/cluster | grep -oE "id\":\s[0-9]+" | grep -oE "[0-9]+")
	clear_gc_worker_safepoint $pd_addr $pd_cluster_id

	run_sql "CREATE DATABASE gc_safepoint;" ${UP_TIDB_HOST} ${UP_TIDB_PORT}
	run_sql "CREATE table gc_safepoint.simple(id int primary key auto_increment, val int);" ${UP_TIDB_HOST} ${UP_TIDB_PORT}
	run_sql "INSERT INTO gc_safepoint.simple VALUES (),();" ${UP_TIDB_HOST} ${UP_TIDB_PORT}
	check_sync_diff $WORK_DIR $CUR/conf/diff_config.toml

	start_safepoint=$(get_safepoint $pd_addr $pd_cluster_id)
	ensure $MAX_RETRIES check_safepoint_forward $pd_addr $pd_cluster_id $start_safepoint

	# after the changefeed is paused, the safe_point will be not updated
	cdc_cli_changefeed pause --changefeed-id=$changefeed_id --pd=$pd_addr
	ensure $MAX_RETRIES check_changefeed_state $pd_addr $changefeed_id "stopped" "null" ""
	ensure $MAX_RETRIES check_safepoint_equal $pd_addr $pd_cluster_id

	# resume changefeed will recover the safe_point forward
	cdc_cli_changefeed resume --changefeed-id=$changefeed_id --pd=$pd_addr
	ensure $MAX_RETRIES check_changefeed_state $pd_addr $changefeed_id "normal" "null" ""
	start_safepoint=$(get_safepoint $pd_addr $pd_cluster_id)
	ensure $MAX_RETRIES check_safepoint_forward $pd_addr $pd_cluster_id $start_safepoint

	cdc_cli_changefeed pause --changefeed-id=$changefeed_id --pd=$pd_addr
	ensure $MAX_RETRIES check_changefeed_state $pd_addr $changefeed_id "stopped" "null" ""
	# create another changefeed, because there exists a paused changefeed,
	# the safe_point still does not forward
	changefeed_id2=$(cdc_cli_changefeed create --pd=$pd_addr --sink-uri="$SINK_URI" | grep '^ID:' | head -n1 | awk '{print $2}')
	ensure $MAX_RETRIES check_changefeed_state $pd_addr $changefeed_id2 "normal" "null" ""
	ensure $MAX_RETRIES check_safepoint_equal $pd_addr $pd_cluster_id

	# remove paused changefeed, the safe_point forward will recover
	cdc_cli_changefeed remove --changefeed-id=$changefeed_id --pd=$pd_addr
	start_safepoint=$(get_safepoint $pd_addr $pd_cluster_id)
	ensure $MAX_RETRIES check_safepoint_forward $pd_addr $pd_cluster_id $start_safepoint

	# remove all changefeeds, the safe_point will be cleared
	safepoint_key=$(get_safepoint_key "$pd_addr" "/pd/$pd_cluster_id/gc/safe_point/service/ticdc-default-")
	cdc_cli_changefeed remove --changefeed-id=$changefeed_id2 --pd=$pd_addr
	ensure 5 check_safepoint_cleared "$pd_addr" "$safepoint_key"

	cleanup_process $CDC_BINARY
}

trap 'stop_test $WORK_DIR' EXIT
run $*
check_logs $WORK_DIR
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
