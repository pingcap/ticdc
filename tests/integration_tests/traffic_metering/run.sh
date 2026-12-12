#!/bin/bash

set -eu

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$CUR/../_utils/test_prepare"

WORK_DIR="$OUT_DIR/$TEST_NAME"
CDC_BINARY=cdc.test
SINK_TYPE=$1

S3_ENDPOINT="127.0.0.1:$MINIO_API_PORT"
METERING_BUCKET="meteringbucket"
METERING_PREFIX="it-prefix"
METERING_POOL_ID="pool-it-1"
METERING_CLUSTER_ID="cdc-it-cluster"
METERING_SELF_ID="cdc_it_cluster"

function s3cmd_metering() {
	s3cmd --access_key="$MINIO_ACCESS_KEY" --secret_key="$MINIO_SECRET_KEY" \
		--host="$S3_ENDPOINT" --host-bucket="$S3_ENDPOINT" --no-ssl "$@"
}

function get_coordinator_addr() {
	local addr
	for addr in "127.0.0.1:8300" "127.0.0.1:8301"; do
		if curl -sf "http://$addr/status" 2>/dev/null | jq -e '.is_owner == true' >/dev/null 2>&1; then
			echo "$addr"
			return 0
		fi
	done
	return 1
}

function scrape_metric_sum() {
	local addr=$1
	local metric_name=$2
	curl -sf "http://$addr/metrics" 2>/dev/null |
		awk -v name="$metric_name" '
			$0 !~ /^#/ && ($1 == name || index($1, name "{") == 1) { sum += $NF }
			END { printf "%.0f\n", sum + 0 }
		'
}

function wait_coordinator_accounted() {
	local coord_addr=$1
	local expected_total=$2
	local timeout_sec=$3
	local i=0 u1 u2 p
	while [ "$i" -lt "$timeout_sec" ]; do
		u1=$(scrape_metric_sum "127.0.0.1:8300" "ticdc_metering_uploaded_bytes_total")
		u2=$(scrape_metric_sum "127.0.0.1:8301" "ticdc_metering_uploaded_bytes_total")
		p=$(scrape_metric_sum "$coord_addr" "ticdc_metering_pending_bytes")
		if [ $((u1 + u2 + p)) -ge "$expected_total" ]; then
			return 0
		fi
		i=$((i + 1))
		sleep 1
	done
	echo "Timed out waiting for coordinator $coord_addr to account >= $expected_total bytes (u1=$u1 u2=$u2 pending=$p)" >&2
	return 1
}

function wait_changefeed_checkpoint() {
	local cf_id=$1
	local target_ts=$2
	local i=0
	while [ "$i" -lt 60 ]; do
		local server_addr cp
		server_addr=$(get_coordinator_addr || echo "127.0.0.1:8300")
		cp=$(cdc_cli_changefeed query -c "$cf_id" --server="http://$server_addr" 2>/dev/null |
			grep -v "Command to ticdc" | jq -r '.checkpoint_tso // 0' || echo 0)
		if [[ "$cp" =~ ^[0-9]+$ ]] && [ "$cp" -ge "$target_ts" ]; then
			return 0
		fi
		i=$((i + 1))
		sleep 1
	done
	echo "Timed out waiting for changefeed $cf_id checkpoint >= $target_ts" >&2
	return 1
}

function collect_object_totals() {
	local dl_dir="$WORK_DIR/metering_downloaded"
	rm -rf "$dl_dir"
	mkdir -p "$dl_dir"

	local keys
	keys=$(s3cmd_metering ls -r "s3://$METERING_BUCKET/$METERING_PREFIX/metering/ru/" 2>/dev/null |
		awk '{print $NF}' | sed "s#^s3://$METERING_BUCKET/##" | grep '\.json\.gz$' | sort || true)
	if [ -z "$keys" ]; then
		echo '{"count":0,"totals":{}}'
		return 0
	fi

	local path_regex="^${METERING_PREFIX}/metering/ru/[0-9]+/ticdc/${METERING_POOL_ID}/${METERING_SELF_ID}_[0-9]+-0\\.json\\.gz$"
	local -a json_files=()
	local idx=0
	while IFS= read -r key; do
		[ -z "$key" ] && continue
		if ! [[ "$key" =~ $path_regex ]]; then
			echo "Unexpected metering object path: $key" >&2
			return 1
		fi
		local local_gz="$dl_dir/${idx}_$(basename "$key")"
		local local_json="${local_gz%.gz}"
		s3cmd_metering get --force "s3://$METERING_BUCKET/$key" "$local_gz" >/dev/null
		gunzip -c "$local_gz" >"$local_json"
		json_files+=("$local_json")
		idx=$((idx + 1))
	done <<<"$keys"

	jq -sc --arg ks "$KEYSPACE_NAME" '
		if all(.[]; .category == "ticdc" and (.data | type == "array" and length > 0)) then
			{
				count: length,
				totals: (
					[.[].data[] | select(.cluster_id == $ks)]
					| group_by(.changefeed)
					| map({key: .[0].changefeed, value: (map(.effective_bytes.value) | add)})
					| from_entries
				)
			}
		else
			error("invalid metering payload")
		end
	' "${json_files[@]}"
}

function wait_for_object_totals() {
	local exp_base=$1
	local exp_filtered=$2
	local exp_redo=$3
	local min_count=$4
	local timeout_sec=$5

	local i=0
	while [ "$i" -lt "$timeout_sec" ]; do
		local summary count got_base got_filtered got_redo
		summary=$(collect_object_totals)
		read -r count got_base got_filtered got_redo <<<"$(jq -r '[.count, (.totals."cf-base" // 0), (.totals."cf-filtered" // 0), (.totals."cf-redo" // 0)] | @tsv' <<<"$summary")"
		if [ "$count" -ge "$min_count" ] &&
			[ "$got_base" -eq "$exp_base" ] &&
			[ "$got_filtered" -eq "$exp_filtered" ] &&
			{ [ "$SINK_TYPE" != "mysql" ] || [ "$got_redo" -eq "$exp_redo" ]; }; then
			echo "$count"
			return 0
		fi
		i=$((i + 1))
		sleep 2
	done

	echo "Timed out waiting for object totals (base=$exp_base filtered=$exp_filtered redo=$exp_redo):" >&2
	collect_object_totals >&2 || true
	return 1
}

function run() {
	rm -rf "$WORK_DIR"
	mkdir -p "$WORK_DIR"

	start_tidb_cluster --workdir "$WORK_DIR"
	if [ "$NEXT_GEN" != "1" ]; then
		MINIO_BROWSER=off minio server --address "$S3_ENDPOINT" "$WORK_DIR/s3" >"$WORK_DIR/minio.log" 2>&1 &
		check_minio "$S3_ENDPOINT"
	fi
	s3cmd_metering mb "s3://$METERING_BUCKET" || true

	local server_cfg="$WORK_DIR/server.toml"
	cat >"$server_cfg" <<EOF
cluster-id = "$METERING_CLUSTER_ID"

[debug]
enable-kafka-franz-go = true

[metering]
type = "s3"
region = "us-east-1"
bucket = "$METERING_BUCKET"
prefix = "$METERING_PREFIX"
endpoint = "http://$S3_ENDPOINT"
shared-pool-id = "$METERING_POOL_ID"

[metering.aws]
s3-force-path-style = true
access-key = "$MINIO_ACCESS_KEY"
secret-access-key = "$MINIO_SECRET_KEY"
EOF

	local pd_url="http://${UP_PD_HOST_1}:${UP_PD_PORT_1}"
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --logsuffix "1" \
		--addr "127.0.0.1:8300" --pd "$pd_url" --config "$server_cfg" --cluster-id "$METERING_CLUSTER_ID"
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --logsuffix "2" \
		--addr "127.0.0.1:8301" --pd "$pd_url" --config "$server_cfg" --cluster-id "$METERING_CLUSTER_ID"

	ensure 15 "curl -sf http://127.0.0.1:8300/api/v2/captures | jq -e '.items | length == 2'"
	local coord1
	coord1=$(get_coordinator_addr)

	local start_ts topic_prefix="ticdc-metering-$RANDOM"
	start_ts=$(run_cdc_cli_tso_query "${UP_PD_HOST_1}" "${UP_PD_PORT_1}")

	local base_uri filtered_uri redo_uri=""
	local exp_filtered_s1=29 exp_filtered_s2=6 exp_filtered_s3=6
	case "$SINK_TYPE" in
	kafka)
		base_uri="kafka://127.0.0.1:9092/${topic_prefix}-base?protocol=open-protocol&partition-num=4&kafka-version=${KAFKA_VERSION}&max-message-bytes=10485760"
		filtered_uri="kafka://127.0.0.1:9092/${topic_prefix}-filtered?protocol=open-protocol&partition-num=4&kafka-version=${KAFKA_VERSION}&max-message-bytes=10485760"
		;;
	storage)
		base_uri="file://$WORK_DIR/storage_test/${topic_prefix}-base?flush-interval=2s&protocol=canal-json&enable-tidb-extension=true"
		filtered_uri="file://$WORK_DIR/storage_test/${topic_prefix}-filtered?flush-interval=2s&protocol=canal-json&enable-tidb-extension=true"
		;;
	pulsar)
		run_pulsar_cluster "$WORK_DIR" normal
		base_uri="pulsar://127.0.0.1:6650/${topic_prefix}-base?protocol=canal-json&enable-tidb-extension=true"
		filtered_uri="pulsar://127.0.0.1:6650/${topic_prefix}-filtered?protocol=canal-json&enable-tidb-extension=true"
		;;
	mysql)
		base_uri="mysql://normal:123456@127.0.0.1:3306/"
		filtered_uri="mysql://normal:123456@127.0.0.1:3306/?dry-run=true"
		redo_uri="mysql://normal:123456@127.0.0.1:3306/?dry-run=true"
		exp_filtered_s1=3107
		exp_filtered_s2=518
		exp_filtered_s3=262
		;;
	*)
		echo "Unsupported SINK_TYPE: $SINK_TYPE" >&2
		return 1
		;;
	esac

	cdc_cli_changefeed create -c "cf-base" --start-ts="$start_ts" --sink-uri="$base_uri" --server="http://$coord1"
	cdc_cli_changefeed create -c "cf-filtered" --start-ts="$start_ts" --sink-uri="$filtered_uri" --config="$CUR/conf/cf_filtered.toml" --server="http://$coord1"
	local -a active_cfs=("cf-base" "cf-filtered")
	local exp_redo_s1=0 exp_redo_s2=0 exp_redo_s3=0
	if [ "$SINK_TYPE" == "mysql" ]; then
		cdc_cli_changefeed create -c "cf-redo" --start-ts="$start_ts" --sink-uri="$redo_uri" --config="$CUR/conf/cf_redo.toml" --server="http://$coord1"
		active_cfs+=("cf-redo")
		exp_redo_s1=3107
		exp_redo_s2=518
		exp_redo_s3=262
	fi

	function apply_stage_sql() {
		local sql_file=$1 ts cf
		run_sql_file "$sql_file" "${UP_TIDB_HOST}" "${UP_TIDB_PORT}"
		ts=$(run_cdc_cli_tso_query "${UP_PD_HOST_1}" "${UP_PD_PORT_1}")
		for cf in "${active_cfs[@]}"; do
			wait_changefeed_checkpoint "$cf" "$ts"
		done
	}

	# Stage 1: DML + column filter + real 1-minute periodic report to MinIO.
	apply_stage_sql "$CUR/data/stage1.sql"
	local stage1_count
	stage1_count=$(wait_for_object_totals 3107 "$exp_filtered_s1" "$exp_redo_s1" 1 45)
	for _ in $(seq 1 10); do
		[ "$(scrape_metric_sum "$coord1" "ticdc_metering_pending_bytes")" -eq 0 ] && break
		sleep 1
	done
	[ "$(scrape_metric_sum "$coord1" "ticdc_metering_pending_bytes")" -eq 0 ]

	# Stage 2: pause/resume + Stage 2 SQL + coordinator resign flush & takeover.
	cdc_cli_changefeed pause -c "cf-filtered" --server="http://$coord1"
	cdc_cli_changefeed resume -c "cf-filtered" --server="http://$coord1"
	apply_stage_sql "$CUR/data/stage2.sql"

	local s2_base=3625
	local s2_filtered=$((exp_filtered_s1 + exp_filtered_s2))
	local s2_redo=$((exp_redo_s1 + exp_redo_s2))
	wait_coordinator_accounted "$coord1" $((s2_base + s2_filtered + s2_redo)) 30
	curl -sSf -X POST "http://${coord1}/api/v2/owner/resign?keyspace=${KEYSPACE_NAME}" >/dev/null
	local stage2_count
	stage2_count=$(wait_for_object_totals "$s2_base" "$s2_filtered" "$s2_redo" $((stage1_count + 1)) 20)

	local coord2=""
	for _ in $(seq 1 20); do
		coord2=$(get_coordinator_addr || true)
		[ -n "$coord2" ] && [ "$coord2" != "$coord1" ] && break
		sleep 1
	done
	[ -n "$coord2" ] && [ "$coord2" != "$coord1" ]

	# Wait until the new coordinator finishes bootstrap so stage3 is not anchored as baseline.
	local ready=0
	for _ in $(seq 1 20); do
		if cdc_cli_changefeed query -c "cf-base" --server="http://$coord2" 2>/dev/null |
			grep -v "Command to ticdc" | jq -e '.id == "cf-base"' >/dev/null 2>&1; then
			ready=1
			break
		fi
		sleep 1
	done
	[ "$ready" -eq 1 ]

	# Stage 3: new coordinator anchoring + Stage 3 SQL + second resign flush.
	apply_stage_sql "$CUR/data/stage3.sql"

	local s3_base=3887
	local s3_filtered=$((s2_filtered + exp_filtered_s3))
	local s3_redo=$((s2_redo + exp_redo_s3))
	wait_coordinator_accounted "$coord2" $((s3_base + s3_filtered + s3_redo)) 30
	curl -sSf -X POST "http://${coord2}/api/v2/owner/resign?keyspace=${KEYSPACE_NAME}" >/dev/null
	wait_for_object_totals "$s3_base" "$s3_filtered" "$s3_redo" $((stage2_count + 1)) 20 >/dev/null

	# Verify Prometheus counters/gauges and ensure logs contain no plaintext credentials.
	local grand_total=$((s3_base + s3_filtered + s3_redo))
	local u1=0 u2=0 p1=0 p2=0
	for _ in $(seq 1 10); do
		u1=$(scrape_metric_sum "127.0.0.1:8300" "ticdc_metering_uploaded_bytes_total")
		u2=$(scrape_metric_sum "127.0.0.1:8301" "ticdc_metering_uploaded_bytes_total")
		p1=$(scrape_metric_sum "127.0.0.1:8300" "ticdc_metering_pending_bytes")
		p2=$(scrape_metric_sum "127.0.0.1:8301" "ticdc_metering_pending_bytes")
		if [ $((u1 + u2)) -eq "$grand_total" ] && [ $((p1 + p2)) -eq 0 ]; then
			break
		fi
		sleep 1
	done
	[ $((u1 + u2)) -eq "$grand_total" ]
	[ $((p1 + p2)) -eq 0 ]

	local addr err_cnt
	for addr in "127.0.0.1:8300" "127.0.0.1:8301"; do
		err_cnt=$(curl -sf "http://$addr/metrics" | awk '/^ticdc_metering_upload_error_total\{.*reason="failure".*\}/ { sum += $NF } END { printf "%.0f\n", sum + 0 }')
		[ "$err_cnt" -eq 0 ]
	done

	if grep -rnE "$MINIO_ACCESS_KEY|$MINIO_SECRET_KEY" "$WORK_DIR"/cdc*.log "$WORK_DIR"/stdout*.log 2>/dev/null; then
		echo "Plaintext metering credentials leaked in CDC logs" >&2
		return 1
	fi

	cleanup_process "$CDC_BINARY"
}

trap 'stop_test "$WORK_DIR"' EXIT
run "$@"
check_logs "$WORK_DIR"
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
