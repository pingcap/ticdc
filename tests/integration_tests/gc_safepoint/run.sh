#!/bin/bash

# This integration test verifies the GC (Garbage Collection) safepoint behavior when TiCDC is running in a cluster.
# It tests:
# 1. Safepoint advances normally when changefeeds are running
# 2. Safepoint stops advancing when all changefeeds are paused
# 3. Safepoint resumes advancing when paused changefeeds are resumed
# 4. Safepoint remains static when there's at least one paused changefeed, even if new changefeeds are created
# 5. Safepoint advances again after removing paused changefeeds
# 6. Safepoint is cleared when all changefeeds are removed
# 7. Resume installs temporary GC protection and releases it after the coordinator takes over
# 8. Next-Gen clears the coordinator barrier when the last changefeed finishes
# 9. Next-Gen clears one keyspace's barrier while another keyspace still replicates
# 10. Rejecting a same-cluster create request clears its temporary GC protection
# The test supports multiple sink types (kafka, storage, pulsar, mysql) and includes data sync verification.

set -eu

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source $CUR/../_utils/test_prepare
WORK_DIR=$OUT_DIR/$TEST_NAME
CDC_BINARY=cdc.test
SINK_TYPE=$1
MAX_RETRIES=30
SKIP_GC_UPDATE_FAILPOINT=github.com/pingcap/ticdc/coordinator/SkipGCSafepointUpdate
FREEZE_CHECKPOINT_FAILPOINT=github.com/pingcap/ticdc/coordinator/changefeed/CoordinatorDontUpdateChangefeedCheckpoint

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

function get_creation_protection_key() {
	local pd_addr=$1 prefix=$2 keyspace=$3 changefeed=$4 keys
	keys=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$prefix" --prefix --keys-only) || return 1
	grep -F -- "-creating-${keyspace}_${changefeed}-" <<<"$keys"
}

function reject_same_upstream_and_check_gc_protection() {
	local pd_addr=$1 server=$2 prefix=$3 keyspace=$4 changefeed=gc-rejected-create result keys
	if result=$(cdc_cli_changefeed create --server="$server" --changefeed-id="$changefeed" \
		--sink-uri="mysql://root@${UP_TIDB_HOST}:${UP_TIDB_PORT}/" 2>&1) ||
		[[ "$result" != *"CDC:ErrSameUpstreamDownstream"* ]]; then
		echo "Expected create to fail with ErrSameUpstreamDownstream, got: $result"
		return 1
	fi
	keys=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$prefix" --prefix --keys-only) || return 1
	if grep -Fq -- "-creating-${keyspace}_${changefeed}-" <<<"$keys"; then
		echo "Rejected create left its temporary GC protection in PD"
		return 1
	fi
}

function check_safepoint_cleared() {
	local pd_addr=$1 safepoint_key=$2 query
	query=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$safepoint_key" --keys-only) || return 1
	if [ -n "$query" ]; then
		echo "gc safepoint is not cleared: $safepoint_key"
		return 1
	fi
}

function get_service_safepoint_ts() {
	local pd_addr=$1 key=$2 record
	record=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$key" --print-value-only) || return 1
	# Keep the full TSO precision even with jq versions that round JSON numbers.
	sed -nE 's/.*"safe_point"[[:space:]]*:[[:space:]]*([0-9]+).*/\1/p' <<<"$record"
}

function check_resume_protection_handoff() {
	local pd_addr=$1 safepoint_key=$2 resume_key=$3 expected=$4 actual
	check_safepoint_cleared "$pd_addr" "$resume_key" || return 1
	actual=$(get_service_safepoint_ts "$pd_addr" "$safepoint_key") || return 1
	if [ "$actual" != "$expected" ]; then
		echo "coordinator safepoint ${actual:-missing} does not match the expected $expected"
		return 1
	fi
}

function check_native_resume_gc_boundary() {
	local pd_addr=$1 server=$2 changefeed=$3 resume_prefix=$4
	local gc_ts output reported_ts keys
	gc_ts=$(cdc cli unsafe verify-gc-safepoint --pd="$pd_addr" --keyspace="$KEYSPACE_NAME" |
		sed -nE 's/.*snapshot-ts: ([0-9]+),.*/\1/p')
	[[ "$gc_ts" =~ ^[1-9][0-9]*$ ]]
	if output=$(cdc_cli_changefeed resume --server="$server" --changefeed-id="$changefeed" \
		--overwrite-checkpoint-ts="$gc_ts" --no-confirm 2>&1); then
		echo "resume unexpectedly succeeded at the current txn safepoint $gc_ts"
		return 1
	fi
	reported_ts=$(sed -nE 's/.*GC safepoint at ([0-9]+).*/\1/p' <<<"$output" | head -n1)
	if [[ "$output" != *"ErrStartTsBeforeGC"* || ! "$reported_ts" =~ ^[0-9]+$ || $reported_ts -lt $gc_ts ]]; then
		echo "$output"
		return 1
	fi
	keys=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$resume_prefix" --prefix --keys-only)
	[ -z "$keys" ]
	check_changefeed_state "$pd_addr" "$changefeed" stopped null
}

function resume_and_check_gc_protection() {
	local pd_addr=$1 server=$2 changefeed=$3 safepoint_key=$4 keyspace=$5 native=$6
	local resume_prefix="${safepoint_key}-resuming-${keyspace}_${changefeed}-"
	local resume_key resume_ts expected actual
	enable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT" --expr 'return(true)'
	resume_key=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$resume_prefix" --prefix --keys-only)
	[ -z "$resume_key" ]
	if [ "$native" = 1 ]; then
		check_native_resume_gc_boundary "$pd_addr" "$server" "$changefeed" "$resume_prefix"
	fi
	# With a single feed and a fixed checkpoint, the coordinator must protect
	# exactly resume_ts - 1. A higher barrier would leave the resume point exposed.
	enable_failpoint --name "$FREEZE_CHECKPOINT_FAILPOINT" --expr 'return(true)'
	resume_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	cdc_cli_changefeed resume --server="$server" --changefeed-id="$changefeed" \
		--overwrite-checkpoint-ts="$resume_ts" --no-confirm
	resume_key=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$resume_prefix" --prefix --keys-only)
	expected=$((resume_ts - 1))
	actual=$(get_service_safepoint_ts "$pd_addr" "$resume_key")
	if [ "$actual" != "$expected" ]; then
		echo "resume safepoint ${actual:-missing}, expected $expected"
		return 1
	fi
	disable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT"
	ensure 8 check_resume_protection_handoff "$pd_addr" "$safepoint_key" "$resume_key" "$expected"
	disable_failpoint --name "$FREEZE_CHECKPOINT_FAILPOINT"
	ensure 5 check_changefeed_state "$pd_addr" "$changefeed" normal null
}

function remove_and_check_temporary_gc_protection() {
	local pd_addr=$1 server=$2 changefeed=$3 safepoint_key=$4 keyspace=$5
	local create_key resume_key resume_ts
	printf 'pause = true\n' >"$WORK_DIR/remove-gc-feed.toml"
	enable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT" --expr 'return(true)'
	cdc_cli_changefeed create --server="$server" --changefeed-id="$changefeed" --sink-uri=blackhole:// \
		--config="$WORK_DIR/remove-gc-feed.toml"
	create_key=$(get_creation_protection_key "$pd_addr" "$safepoint_key" "$keyspace" "$changefeed")
	resume_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
	cdc_cli_changefeed resume --server="$server" --changefeed-id="$changefeed" \
		--overwrite-checkpoint-ts="$resume_ts" --no-confirm
	resume_key=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "${safepoint_key}-resuming-${keyspace}_${changefeed}-" --prefix --keys-only)
	[ -n "$resume_key" ]
	cdc_cli_changefeed remove --server="$server" --changefeed-id="$changefeed"
	ensure 8 check_safepoint_cleared "$pd_addr" "$create_key"
	ensure 8 check_safepoint_cleared "$pd_addr" "$resume_key"
	[ -n "$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$safepoint_key" --keys-only)" ]
	disable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT"
}

function get_schema_store_keeper_key() {
	local pd_addr=$1 prefix=$2 keys
	keys=$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$prefix" --prefix --keys-only) || return 1
	grep -E '/cdc_schema_store-keeper-' <<<"$keys"
}

function check_schema_store_table_registered() {
	grep -Fq '["register table"]' "$1"
}

function check_bootstrap_finished() {
	local log_file=$1 changefeed=$2
	grep -F '["send bootstrap messages finished"]' "$log_file" | grep -F "$changefeed" | grep -qF '[tables=1]'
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
export -f get_schema_store_keeper_key
export -f check_schema_store_table_registered
export -f check_bootstrap_finished
export -f check_safepoint_forward
export -f check_safepoint_cleared
export -f get_service_safepoint_ts
export -f check_resume_protection_handoff
export -f check_safepoint_equal
export -f clear_gc_worker_safepoint

function run_next_gen() {
	rm -rf "$WORK_DIR" && mkdir -p "$WORK_DIR"
	start_tidb_cluster --workdir "$WORK_DIR"
	run_sql 'CREATE DATABASE gc_safepoint; CREATE TABLE gc_safepoint.items (id INT PRIMARY KEY); INSERT INTO gc_safepoint.items VALUES (1);' "$UP_TIDB_HOST" "$UP_TIDB_PORT"
	printf 'pause = true\n' >"$WORK_DIR/paused-feed.toml"
	printf '[sink]\nsend-all-bootstrap-at-start = true\n' >"$WORK_DIR/bootstrap-feed.toml"

	local pd_addr="http://$UP_PD_HOST_1:$UP_PD_PORT_1" server="http://$CDC_HOST:$CDC_PORT"
	local pd_cluster_id keyspace_id keyspace_prefix safepoint_key keeper_key legacy first second start_ts target_ts
	local old_create_key new_create_key new_keeper_key
	local peer_keyspace=gc-safepoint-peer peer_keyspace_id peer_keyspace_prefix peer_safepoint_key peer_feed
	pd_cluster_id=$(curl -fsS "$pd_addr/pd/api/v1/cluster" | grep -oE '"id"[[:space:]]*:[[:space:]]*[0-9]+' | grep -oE '[0-9]+$')
	keyspace_id=$(curl -fsS "$pd_addr/pd/api/v2/keyspaces/$KEYSPACE_NAME" | jq -er '.id')
	printf -v keyspace_prefix '/pd/%s/keyspaces/service_safe_point/%08d/' "$pd_cluster_id" "$keyspace_id"
	peer_keyspace_id=$(jq -nc --arg name "$peer_keyspace" '{name:$name, config:{gc_management_type:"keyspace_level"}}' |
		curl -fsS -H 'Content-Type: application/json' --data @- "$pd_addr/pd/api/v2/keyspaces" | jq -er '.id')
	printf -v peer_keyspace_prefix '/pd/%s/keyspaces/service_safe_point/%08d/' "$pd_cluster_id" "$peer_keyspace_id"

	export GO_FAILPOINTS='github.com/pingcap/ticdc/coordinator/InjectUpdateGCTickerInterval=return(5)'
	for legacy in 0 1; do
		LEGACY_SAFEPOINT=$legacy run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" \
			--addr "$CDC_HOST:$CDC_PORT" --pd "$pd_addr" --logsuffix "-legacy-$legacy"
		reject_same_upstream_and_check_gc_protection "$pd_addr" "$server" "${keyspace_prefix}ticdc-default-" "$KEYSPACE_NAME"
		first="gc-first-$legacy"
		second="gc-last-$legacy"
		enable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT" --expr 'return(true)'
		cdc_cli_changefeed create --server="$server" --changefeed-id="$first" --sink-uri=blackhole://
		old_create_key=$(get_creation_protection_key "$pd_addr" "${keyspace_prefix}ticdc-default-" "$KEYSPACE_NAME" "$first")
		disable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT"
		# PD stores both native GC barriers and legacy service safepoints under this prefix.
		# Match the coordinator's exact key and exclude temporary creation barriers.
		ensure 5 get_safepoint_key "$pd_addr" "${keyspace_prefix}ticdc-default-"
		safepoint_key=$(get_safepoint_key "$pd_addr" "${keyspace_prefix}ticdc-default-")
		keeper_key=$(get_schema_store_keeper_key "$pd_addr" "${keyspace_prefix}cdc_schema_store-keeper-")
		cdc_cli_changefeed pause --server="$server" --changefeed-id="$first"
		ensure 5 check_changefeed_state "$pd_addr" "$first" stopped null
		resume_and_check_gc_protection "$pd_addr" "$server" "$first" "$safepoint_key" "$KEYSPACE_NAME" "$((1 - legacy))"

		if [ "$SINK_TYPE" = kafka ]; then
			cdc_cli_changefeed create --server="$server" --changefeed-id="$second" \
				--sink-uri="kafka://127.0.0.1:9092/ticdc-gc-bootstrap-$legacy-$RANDOM?protocol=simple&partition-num=1" \
				--config="$WORK_DIR/bootstrap-feed.toml"
		else
			cdc_cli_changefeed create --server="$server" --changefeed-id="$second" --sink-uri=blackhole://
		fi
		ensure 10 check_schema_store_table_registered "$WORK_DIR/cdc-legacy-$legacy.log"
		if [ "$SINK_TYPE" = kafka ]; then
			ensure 8 check_bootstrap_finished "$WORK_DIR/cdc-legacy-$legacy.log" "$second"
		fi

		remove_and_check_temporary_gc_protection "$pd_addr" "$server" "gc-remove-$legacy" "$safepoint_key" "$KEYSPACE_NAME"
		peer_feed="gc-peer-$legacy"
		KEYSPACE_NAME="$peer_keyspace" cdc_cli_changefeed create --server="$server" --changefeed-id="$peer_feed" --sink-uri=blackhole://
		peer_safepoint_key="${peer_keyspace_prefix}${safepoint_key##*/}"
		ensure 5 get_safepoint_key "$pd_addr" "${peer_keyspace_prefix}ticdc-default-"
		cdc_cli_changefeed remove --server="$server" --changefeed-id="$first"
		[ -n "$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$safepoint_key" --keys-only)" ]
		[ -n "$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$keeper_key" --keys-only)" ]
		cdc_cli_changefeed remove --server="$server" --changefeed-id="$second"
		ensure 5 check_safepoint_cleared "$pd_addr" "$safepoint_key"
		[ -n "$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$peer_safepoint_key" --keys-only)" ]
		ensure 16 check_safepoint_cleared "$pd_addr" "$keeper_key"

		# Observe the coordinator barrier while paused, then let the feed finish.
		# Its metadata and schema keeper should still exist after barrier cleanup.
		start_ts=$(run_cdc_cli_tso_query "$UP_PD_HOST_1" "$UP_PD_PORT_1")
		target_ts=$((start_ts + 1))
		ensure 8 check_safepoint_cleared "$pd_addr" "$old_create_key"
		enable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT" --expr 'return(true)'
		cdc_cli_changefeed create --server="$server" --changefeed-id="$first" --sink-uri=blackhole:// \
			--start-ts="$start_ts" --target-ts="$target_ts" --config="$WORK_DIR/paused-feed.toml"
		new_create_key=$(get_creation_protection_key "$pd_addr" "${keyspace_prefix}ticdc-default-" "$KEYSPACE_NAME" "$first")
		[ "$new_create_key" != "$old_create_key" ]
		disable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT"
		ensure 8 check_safepoint_cleared "$pd_addr" "$new_create_key"
		ensure 5 get_schema_store_keeper_key "$pd_addr" "${keyspace_prefix}cdc_schema_store-keeper-"
		new_keeper_key=$(get_schema_store_keeper_key "$pd_addr" "${keyspace_prefix}cdc_schema_store-keeper-")
		[ "$new_keeper_key" != "$keeper_key" ]
		keeper_key=$new_keeper_key
		ensure 5 get_safepoint_key "$pd_addr" "${keyspace_prefix}ticdc-default-"
		cdc_cli_changefeed resume --server="$server" --changefeed-id="$first" --no-confirm
		ensure 8 check_changefeed_state "$pd_addr" "$first" finished null
		ensure 5 check_safepoint_cleared "$pd_addr" "$safepoint_key"
		[ -n "$(ETCDCTL_API=3 etcdctl --endpoints="$pd_addr" get "$keeper_key" --keys-only)" ]
		cdc_cli_changefeed remove --server="$server" --changefeed-id="$first"
		ensure 16 check_safepoint_cleared "$pd_addr" "$keeper_key"
		KEYSPACE_NAME="$peer_keyspace" cdc_cli_changefeed remove --server="$server" --changefeed-id="$peer_feed"
		ensure 5 check_safepoint_cleared "$pd_addr" "$peer_safepoint_key"
		cleanup_process "$CDC_BINARY"
	done
}

function run() {
	if [ "$NEXT_GEN" = 1 ]; then
		if [ "$SINK_TYPE" != mysql ] && [ "$SINK_TYPE" != kafka ]; then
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
	pd_cluster_id=$(curl -s $pd_addr/pd/api/v1/cluster | grep -oE "id\":\s[0-9]+" | grep -oE "[0-9]+")
	local service_prefix="/pd/$pd_cluster_id/gc/safe_point/service/ticdc-default-"
	local old_create_key new_create_key
	reject_same_upstream_and_check_gc_protection "$pd_addr" "http://$CDC_HOST:$CDC_PORT" "$service_prefix" default
	enable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT" --expr 'return(true)'
	changefeed_id=$(cdc_cli_changefeed create --pd=$pd_addr --sink-uri="$SINK_URI" | grep '^ID:' | head -n1 | awk '{print $2}')
	old_create_key=$(get_creation_protection_key "$pd_addr" "$service_prefix" default "$changefeed_id")
	disable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT"
	case $SINK_TYPE in
	kafka) run_consumer $WORK_DIR "kafka://127.0.0.1:9092/$TOPIC_NAME?protocol=open-protocol&partition-num=4&version=${KAFKA_VERSION}&max-message-bytes=10485760" ;;
	storage | pulsar) run_consumer "$WORK_DIR" "$SINK_URI" ;;
	esac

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

	# Resume registers a temporary safepoint until the coordinator can take over.
	safepoint_key=$(get_safepoint_key "$pd_addr" "$service_prefix")
	resume_and_check_gc_protection "$pd_addr" "http://$CDC_HOST:$CDC_PORT" "$changefeed_id" "$safepoint_key" default 0
	remove_and_check_temporary_gc_protection "$pd_addr" "http://$CDC_HOST:$CDC_PORT" gc-remove "$safepoint_key" default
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
	safepoint_key=$(get_safepoint_key "$pd_addr" "$service_prefix")
	cdc_cli_changefeed remove --changefeed-id=$changefeed_id2 --pd=$pd_addr
	ensure 5 check_safepoint_cleared "$pd_addr" "$safepoint_key"

	ensure 8 check_safepoint_cleared "$pd_addr" "$old_create_key"
	enable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT" --expr 'return(true)'
	cdc_cli_changefeed create --pd="$pd_addr" --changefeed-id="$changefeed_id" --sink-uri=blackhole://
	new_create_key=$(get_creation_protection_key "$pd_addr" "$service_prefix" default "$changefeed_id")
	[ "$new_create_key" != "$old_create_key" ]
	disable_failpoint --name "$SKIP_GC_UPDATE_FAILPOINT"
	ensure 8 check_safepoint_cleared "$pd_addr" "$new_create_key"
	cdc_cli_changefeed remove --pd="$pd_addr" --changefeed-id="$changefeed_id"
	cleanup_process $CDC_BINARY
	check_safepoint_cleared "$pd_addr" "$safepoint_key"
}

trap 'stop_test $WORK_DIR' EXIT
run $*
check_logs $WORK_DIR
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
