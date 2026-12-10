#!/bin/bash

set -eu

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$CUR/../_utils/test_prepare"

WORK_DIR="$OUT_DIR/$TEST_NAME"
CDC_BINARY=cdc.test
SINK_TYPE=$1

METERING_S3_ENDPOINT="127.0.0.1:24927"
METERING_BUCKET="meteringbucket"
METERING_PREFIX="it-prefix"
METERING_POOL_ID="pool-it-1"
METERING_CLUSTER_ID="cdc-it-cluster"
METERING_SELF_ID="cdc_it_cluster"
METERING_AK="METERING_AK_SENTINEL_9X"
METERING_SK="METERING_SK_SENTINEL_9X"
METERING_MC_ALIAS="meteringminio"

MINIO_PID=0

function stop_minio() {
	if [ "$MINIO_PID" -ne 0 ]; then
		kill -2 "$MINIO_PID" 2>/dev/null || true
		wait "$MINIO_PID" 2>/dev/null || true
		MINIO_PID=0
	fi
}

function stop() {
	stop_minio
	stop_test "$WORK_DIR"
}

function resolve_minio_bin() {
	if [ -x "bin/minio" ]; then
		echo "bin/minio"
	elif command -v minio >/dev/null 2>&1; then
		command -v minio
	else
		echo "minio binary not found in bin/minio or PATH" >&2
		return 1
	fi
}

function s3_mb() {
	if command -v s3cmd >/dev/null 2>&1; then
		s3cmd --access_key="$METERING_AK" --secret_key="$METERING_SK" \
			--host="$METERING_S3_ENDPOINT" --host-bucket="$METERING_S3_ENDPOINT" \
			--no-ssl mb "s3://$METERING_BUCKET"
	elif command -v mc >/dev/null 2>&1; then
		mc alias set "$METERING_MC_ALIAS" "http://$METERING_S3_ENDPOINT" "$METERING_AK" "$METERING_SK"
		mc mb "$METERING_MC_ALIAS/$METERING_BUCKET"
	elif command -v aws >/dev/null 2>&1; then
		AWS_ACCESS_KEY_ID="$METERING_AK" AWS_SECRET_ACCESS_KEY="$METERING_SK" AWS_DEFAULT_REGION="us-east-1" \
			aws --endpoint-url "http://$METERING_S3_ENDPOINT" s3 mb "s3://$METERING_BUCKET"
	else
		echo "no S3 client found (need s3cmd, mc, or aws)" >&2
		return 1
	fi
}

function s3_list_keys() {
	local keys=""
	if command -v s3cmd >/dev/null 2>&1; then
		keys=$(s3cmd --access_key="$METERING_AK" --secret_key="$METERING_SK" \
			--host="$METERING_S3_ENDPOINT" --host-bucket="$METERING_S3_ENDPOINT" \
			--no-ssl ls -r "s3://$METERING_BUCKET/$METERING_PREFIX/metering/ru/" 2>/dev/null |
			awk '{print $NF}' | sed "s#^s3://$METERING_BUCKET/##" || true)
	elif command -v mc >/dev/null 2>&1; then
		keys=$(mc ls --recursive "$METERING_MC_ALIAS/$METERING_BUCKET/$METERING_PREFIX/metering/ru/" 2>/dev/null |
			awk -v prefix="$METERING_PREFIX/metering/ru/" '{print prefix $NF}' || true)
	elif command -v aws >/dev/null 2>&1; then
		keys=$(AWS_ACCESS_KEY_ID="$METERING_AK" AWS_SECRET_ACCESS_KEY="$METERING_SK" AWS_DEFAULT_REGION="us-east-1" \
			aws --endpoint-url "http://$METERING_S3_ENDPOINT" \
			s3 ls "s3://$METERING_BUCKET/$METERING_PREFIX/metering/ru/" --recursive 2>/dev/null |
			awk '{print $NF}' || true)
	fi
	printf '%s\n' "$keys" | grep '\.json\.gz$' | sort || true
}

function s3_get_file() {
	local key=$1
	local dest=$2
	mkdir -p "$(dirname "$dest")"
	if command -v s3cmd >/dev/null 2>&1; then
		s3cmd --access_key="$METERING_AK" --secret_key="$METERING_SK" \
			--host="$METERING_S3_ENDPOINT" --host-bucket="$METERING_S3_ENDPOINT" \
			--no-ssl get --force "s3://$METERING_BUCKET/$key" "$dest" >/dev/null
	elif command -v mc >/dev/null 2>&1; then
		mc cp "$METERING_MC_ALIAS/$METERING_BUCKET/$key" "$dest" >/dev/null
	elif command -v aws >/dev/null 2>&1; then
		AWS_ACCESS_KEY_ID="$METERING_AK" AWS_SECRET_ACCESS_KEY="$METERING_SK" AWS_DEFAULT_REGION="us-east-1" \
			aws --endpoint-url "http://$METERING_S3_ENDPOINT" \
			s3 cp "s3://$METERING_BUCKET/$key" "$dest" >/dev/null
	fi
}

function start_metering_minio() {
	local minio_bin
	minio_bin=$(resolve_minio_bin)
	mkdir -p "$WORK_DIR/metering_s3"
	MINIO_ROOT_USER="$METERING_AK" \
		MINIO_ROOT_PASSWORD="$METERING_SK" \
		MINIO_ACCESS_KEY="$METERING_AK" \
		MINIO_SECRET_KEY="$METERING_SK" \
		MINIO_BROWSER=off \
		"$minio_bin" server --address "$METERING_S3_ENDPOINT" "$WORK_DIR/metering_s3" \
		>"$WORK_DIR/metering_minio.log" 2>&1 &
	MINIO_PID=$!

	local i=0
	while ! curl -o /dev/null -s "http://$METERING_S3_ENDPOINT/"; do
		i=$((i + 1))
		if [ "$i" -gt 30 ]; then
			echo "Failed to start metering minio" >&2
			cat "$WORK_DIR/metering_minio.log" >&2 || true
			return 1
		fi
		sleep 1
	done
	s3_mb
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

function wait_pending_bytes_zero() {
	local addr=$1
	local timeout_sec=${2:-10}
	local i=0
	while [ "$i" -lt "$timeout_sec" ]; do
		if [ "$(scrape_metric_sum "$addr" "ticdc_metering_pending_bytes")" -eq 0 ]; then
			return 0
		fi
		i=$((i + 1))
		sleep 1
	done
	echo "Timed out waiting for pending bytes == 0 on $addr" >&2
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

function wait_cluster_metered_bytes() {
	local expected=$1
	local timeout_sec=${2:-30}
	local i=0
	local u1=0 u2=0 p1=0 p2=0 total=0
	while [ "$i" -lt "$timeout_sec" ]; do
		u1=$(scrape_metric_sum "127.0.0.1:8300" "ticdc_metering_uploaded_bytes_total")
		u2=$(scrape_metric_sum "127.0.0.1:8301" "ticdc_metering_uploaded_bytes_total")
		p1=$(scrape_metric_sum "127.0.0.1:8300" "ticdc_metering_pending_bytes")
		p2=$(scrape_metric_sum "127.0.0.1:8301" "ticdc_metering_pending_bytes")
		total=$((u1 + u2 + p1 + p2))
		if [ "$total" -eq "$expected" ]; then
			return 0
		fi
		i=$((i + 1))
		sleep 1
	done
	echo "Timed out waiting for cluster metered bytes == $expected (last u1=$u1 u2=$u2 p1=$p1 p2=$p2)" >&2
	return 1
}

# Downloads all objects in MinIO, validates object paths, schema, and sorting,
# and prints aggregated JSON summaries.
function inspect_metering_objects() {
	local stage1_max_ts=${1:-0}
	local dl_dir="$WORK_DIR/metering_downloaded"
	rm -rf "$dl_dir"
	mkdir -p "$dl_dir"

	local keys
	keys=$(s3_list_keys)
	if [ -z "$keys" ]; then
		echo '{"count":0,"max_ts":0,"totals":{},"post_stage1_has_blackhole":false}'
		return 0
	fi

	local path_regex="^${METERING_PREFIX}/metering/ru/([0-9]+)/ticdc/${METERING_POOL_ID}/${METERING_SELF_ID}-0\\.json\\.gz$"
	local -a json_files=()
	local count=0
	local max_ts=0
	local post_stage1_blackhole="false"

	while IFS= read -r key; do
		[ -z "$key" ] && continue
		if ! [[ "$key" =~ $path_regex ]]; then
			echo "Unexpected metering object path: $key" >&2
			return 1
		fi
		local dir_ts="${BASH_REMATCH[1]}"
		local local_gz="$dl_dir/${dir_ts}_$(basename "$key")"
		local local_json="${local_gz%.gz}"
		s3_get_file "$key" "$local_gz"
		gunzip -c "$local_gz" >"$local_json"

		if ! jq -e \
			--argjson ts "$dir_ts" \
			--arg self_id "$METERING_SELF_ID" \
			--arg pool_id "$METERING_POOL_ID" \
			--arg ks "$KEYSPACE_NAME" '
			.category == "ticdc"
			and .self_id == $self_id
			and .shared_pool_id == $pool_id
			and .part == 0
			and .timestamp == $ts
			and (.data | type == "array" and length > 0)
			and ((.data | sort_by(.cluster_id, .changefeed)) == .data)
			and all(.data[];
				.version == "1"
				and .cluster_id == $ks
				and .effective_bytes.unit == "Bytes"
				and (.effective_bytes.value | type == "number" and . > 0)
			)
		' "$local_json" >/dev/null; then
			echo "Invalid metering payload in $key:" >&2
			cat "$local_json" >&2
			return 1
		fi

		if [ "$stage1_max_ts" -gt 0 ] && [ "$dir_ts" -gt "$stage1_max_ts" ]; then
			if jq -e 'any(.data[]; .changefeed == "cf-blackhole")' "$local_json" >/dev/null; then
				post_stage1_blackhole="true"
			fi
		fi

		if [ "$dir_ts" -gt "$max_ts" ]; then
			max_ts="$dir_ts"
		fi
		json_files+=("$local_json")
		count=$((count + 1))
	done <<<"$keys"

	local totals_json
	totals_json=$(jq -s --arg ks "$KEYSPACE_NAME" '
		[.[].data[] | select(.cluster_id == $ks)]
		| group_by(.changefeed)
		| map({key: .[0].changefeed, value: (map(.effective_bytes.value) | add)})
		| from_entries
	' "${json_files[@]}")

	jq -nc \
		--argjson count "$count" \
		--argjson max_ts "$max_ts" \
		--argjson totals "$totals_json" \
		--argjson post_stage1_blackhole "$post_stage1_blackhole" \
		'{count: $count, max_ts: $max_ts, totals: $totals, post_stage1_has_blackhole: $post_stage1_blackhole}'
}

function verify_expected_totals() {
	local summary_json=$1
	local exp_base=$2
	local exp_filtered=$3
	local exp_blackhole=$4
	local exp_redo=$5

	local got_base got_filtered got_blackhole got_redo
	got_base=$(echo "$summary_json" | jq -r '.totals."cf-base" // 0')
	got_filtered=$(echo "$summary_json" | jq -r '.totals."cf-filtered" // 0')
	got_blackhole=$(echo "$summary_json" | jq -r '.totals."cf-blackhole" // 0')
	got_redo=$(echo "$summary_json" | jq -r '.totals."cf-redo" // 0')

	[ "$got_base" -eq "$exp_base" ] || return 1
	[ "$got_filtered" -eq "$exp_filtered" ] || return 1
	[ "$got_blackhole" -eq "$exp_blackhole" ] || return 1
	if [ "$SINK_TYPE" == "mysql" ]; then
		[ "$got_redo" -eq "$exp_redo" ] || return 1
	fi
	return 0
}

function wait_for_object_totals() {
	local exp_base=$1
	local exp_filtered=$2
	local exp_blackhole=$3
	local exp_redo=$4
	local min_count=$5
	local stage1_max_ts=$6
	local timeout_sec=$7

	local i=0
	while [ "$i" -lt "$timeout_sec" ]; do
		local summary count
		summary=$(inspect_metering_objects "$stage1_max_ts")
		count=$(echo "$summary" | jq -r '.count')
		if [ "$count" -ge "$min_count" ] &&
			verify_expected_totals "$summary" "$exp_base" "$exp_filtered" "$exp_blackhole" "$exp_redo"; then
			echo "$summary"
			return 0
		fi
		i=$((i + 1))
		sleep 2
	done

	echo "Timed out waiting for object totals (base=$exp_base filtered=$exp_filtered blackhole=$exp_blackhole redo=$exp_redo):" >&2
	inspect_metering_objects "$stage1_max_ts" >&2 || true
	return 1
}

function verify_no_credential_leak() {
	local addr
	for addr in "127.0.0.1:8300" "127.0.0.1:8301"; do
		local cfg
		cfg=$(curl -sf "http://$addr/config")
		if echo "$cfg" | grep -qE "$METERING_AK|$METERING_SK"; then
			echo "Plaintext metering credentials leaked in http://$addr/config" >&2
			return 1
		fi
	done

	if grep -rnE "$METERING_AK|$METERING_SK" "$WORK_DIR"/cdc*.log "$WORK_DIR"/stdout*.log 2>/dev/null; then
		echo "Plaintext metering credentials leaked in CDC logs" >&2
		return 1
	fi
}

function run() {
	rm -rf "$WORK_DIR"
	mkdir -p "$WORK_DIR"

	start_tidb_cluster --workdir "$WORK_DIR"
	start_metering_minio

	local pd_url="http://${UP_PD_HOST_1}:${UP_PD_PORT_1}"
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --logsuffix "1" \
		--addr "127.0.0.1:8300" --pd "$pd_url" --config "$CUR/conf/server.toml" --cluster-id "$METERING_CLUSTER_ID"
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --logsuffix "2" \
		--addr "127.0.0.1:8301" --pd "$pd_url" --config "$CUR/conf/server.toml" --cluster-id "$METERING_CLUSTER_ID"

	ensure 15 "curl -sf http://127.0.0.1:8300/api/v2/captures | jq -e '.items | length == 2'"

	local coord1
	coord1=$(get_coordinator_addr)
	echo "Initial coordinator: $coord1"

	local start_ts
	start_ts=$(run_cdc_cli_tso_query "${UP_PD_HOST_1}" "${UP_PD_PORT_1}")

	local topic_prefix="ticdc-metering-$RANDOM"
	local base_uri filtered_uri redo_uri=""
	local exp_filtered_s1 exp_filtered_s2 exp_filtered_s3
	case "$SINK_TYPE" in
	kafka)
		base_uri="kafka://127.0.0.1:9092/${topic_prefix}-base?protocol=open-protocol&partition-num=4&kafka-version=${KAFKA_VERSION}&max-message-bytes=10485760"
		filtered_uri="kafka://127.0.0.1:9092/${topic_prefix}-filtered?protocol=open-protocol&partition-num=4&kafka-version=${KAFKA_VERSION}&max-message-bytes=10485760"
		exp_filtered_s1=231
		exp_filtered_s2=6
		exp_filtered_s3=6
		;;
	storage)
		base_uri="file://$WORK_DIR/storage_test/${topic_prefix}-base?flush-interval=2s&protocol=canal-json&enable-tidb-extension=true"
		filtered_uri="file://$WORK_DIR/storage_test/${topic_prefix}-filtered?flush-interval=2s&protocol=canal-json&enable-tidb-extension=true"
		exp_filtered_s1=231
		exp_filtered_s2=6
		exp_filtered_s3=6
		;;
	pulsar)
		run_pulsar_cluster "$WORK_DIR" normal
		base_uri="pulsar://127.0.0.1:6650/${topic_prefix}-base?protocol=canal-json&enable-tidb-extension=true"
		filtered_uri="pulsar://127.0.0.1:6650/${topic_prefix}-filtered?protocol=canal-json&enable-tidb-extension=true"
		exp_filtered_s1=231
		exp_filtered_s2=6
		exp_filtered_s3=6
		;;
	mysql)
		base_uri="mysql://normal:123456@127.0.0.1:3306/"
		filtered_uri="mysql://normal:123456@127.0.0.1:3306/?dry-run=true"
		redo_uri="mysql://normal:123456@127.0.0.1:3306/?dry-run=true"
		exp_filtered_s1=3303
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
	cdc_cli_changefeed create -c "cf-blackhole" --start-ts="$start_ts" --sink-uri="blackhole://" --server="http://$coord1"
	if [ "$SINK_TYPE" == "mysql" ]; then
		cdc_cli_changefeed create -c "cf-redo" --start-ts="$start_ts" --sink-uri="$redo_uri" --config="$CUR/conf/cf_redo.toml" --server="http://$coord1"
	fi

	case "$SINK_TYPE" in
	kafka)
		run_consumer "$WORK_DIR" "kafka://127.0.0.1:9092/${topic_prefix}-base?protocol=open-protocol&partition-num=4&version=${KAFKA_VERSION}&max-message-bytes=10485760"
		;;
	storage | pulsar)
		run_consumer "$WORK_DIR" "$base_uri"
		;;
	esac

	# Stage 1: DDL + full-type DML + wide table + 1 real 1-minute periodic report
	run_sql_file "$CUR/data/stage1.sql" "${UP_TIDB_HOST}" "${UP_TIDB_PORT}"

	local ts1
	ts1=$(run_cdc_cli_tso_query "${UP_PD_HOST_1}" "${UP_PD_PORT_1}")
	wait_changefeed_checkpoint "cf-base" "$ts1"
	wait_changefeed_checkpoint "cf-filtered" "$ts1"
	wait_changefeed_checkpoint "cf-blackhole" "$ts1"
	if [ "$SINK_TYPE" == "mysql" ]; then
		wait_changefeed_checkpoint "cf-redo" "$ts1"
	fi
	check_sync_diff "$WORK_DIR" "$CUR/conf/diff_config.toml"

	local stage1_expected_total=$((3303 + exp_filtered_s1 + 3303))
	local exp_redo_s1=0 exp_redo_s2=0 exp_redo_s3=0
	if [ "$SINK_TYPE" == "mysql" ]; then
		exp_redo_s1=3303
		exp_redo_s2=518
		exp_redo_s3=262
		stage1_expected_total=$((stage1_expected_total + exp_redo_s1))
	fi

	wait_cluster_metered_bytes "$stage1_expected_total" 30

	# Wait for the 1-minute ticker upload to persist Stage 1 objects.
	local summary1 stage1_count stage1_max_ts
	summary1=$(wait_for_object_totals 3303 "$exp_filtered_s1" 3303 "$exp_redo_s1" 1 0 45)
	stage1_count=$(echo "$summary1" | jq -r '.count')
	stage1_max_ts=$(echo "$summary1" | jq -r '.max_ts')
	wait_pending_bytes_zero "$coord1" 10

	# Stage 2: changefeed lifecycle + Batch 2 + coordinator owner/resign flush
	cdc_cli_changefeed pause -c "cf-blackhole" --server="http://$coord1"
	cdc_cli_changefeed resume -c "cf-blackhole" --server="http://$coord1"
	cdc_cli_changefeed remove -c "cf-blackhole" --server="http://$coord1"

	run_sql_file "$CUR/data/stage2.sql" "${UP_TIDB_HOST}" "${UP_TIDB_PORT}"
	local ts2
	ts2=$(run_cdc_cli_tso_query "${UP_PD_HOST_1}" "${UP_PD_PORT_1}")
	wait_changefeed_checkpoint "cf-base" "$ts2"
	wait_changefeed_checkpoint "cf-filtered" "$ts2"
	if [ "$SINK_TYPE" == "mysql" ]; then
		wait_changefeed_checkpoint "cf-redo" "$ts2"
	fi

	local s2_base=$((3303 + 518))
	local s2_filtered=$((exp_filtered_s1 + exp_filtered_s2))
	local s2_redo=$((exp_redo_s1 + exp_redo_s2))
	local stage2_expected_total=$((s2_base + s2_filtered + 3303 + s2_redo))
	wait_cluster_metered_bytes "$stage2_expected_total" 30

	curl -sSf -X POST "http://${coord1}/api/v2/owner/resign?keyspace=${KEYSPACE_NAME}" >/dev/null
	local summary2 stage2_count
	summary2=$(wait_for_object_totals "$s2_base" "$s2_filtered" 3303 "$s2_redo" $((stage1_count + 1)) "$stage1_max_ts" 20)
	stage2_count=$(echo "$summary2" | jq -r '.count')
	if [ "$(echo "$summary2" | jq -r '.post_stage1_has_blackhole')" != "false" ]; then
		echo "Deleted changefeed cf-blackhole appeared in post-Stage-1 objects" >&2
		return 1
	fi

	local coord2=""
	local j=0
	while [ "$j" -lt 20 ]; do
		coord2=$(get_coordinator_addr || true)
		if [ -n "$coord2" ] && [ "$coord2" != "$coord1" ]; then
			break
		fi
		j=$((j + 1))
		sleep 1
	done
	if [ -z "$coord2" ] || [ "$coord2" == "$coord1" ]; then
		echo "Coordinator did not transfer from $coord1 to peer node (got: $coord2)" >&2
		return 1
	fi
	echo "New coordinator after resign: $coord2"

	# Stage 3: new coordinator anchoring + Batch 3 + second resign flush (tests conflict deferral when in same minute)
	run_sql_file "$CUR/data/stage3.sql" "${UP_TIDB_HOST}" "${UP_TIDB_PORT}"
	local ts3
	ts3=$(run_cdc_cli_tso_query "${UP_PD_HOST_1}" "${UP_PD_PORT_1}")
	wait_changefeed_checkpoint "cf-base" "$ts3"
	wait_changefeed_checkpoint "cf-filtered" "$ts3"
	if [ "$SINK_TYPE" == "mysql" ]; then
		wait_changefeed_checkpoint "cf-redo" "$ts3"
	fi
	check_sync_diff "$WORK_DIR" "$CUR/conf/diff_config.toml"

	local s3_base=$((s2_base + 262))
	local s3_filtered=$((s2_filtered + exp_filtered_s3))
	local s3_redo=$((s2_redo + exp_redo_s3))
	local grand_total=$((s3_base + s3_filtered + 3303 + s3_redo))
	wait_cluster_metered_bytes "$grand_total" 30

	curl -sSf -X POST "http://${coord2}/api/v2/owner/resign?keyspace=${KEYSPACE_NAME}" >/dev/null
	local summary3
	summary3=$(wait_for_object_totals "$s3_base" "$s3_filtered" 3303 "$s3_redo" $((stage2_count + 1)) "$stage1_max_ts" 20)
	if [ "$(echo "$summary3" | jq -r '.post_stage1_has_blackhole')" != "false" ]; then
		echo "Deleted changefeed cf-blackhole appeared in Stage 3 objects" >&2
		return 1
	fi

	# Final Prometheus metrics check while both TiCDC nodes are alive
	local u1 u2 p1 p2
	u1=$(scrape_metric_sum "127.0.0.1:8300" "ticdc_metering_uploaded_bytes_total")
	u2=$(scrape_metric_sum "127.0.0.1:8301" "ticdc_metering_uploaded_bytes_total")
	p1=$(scrape_metric_sum "127.0.0.1:8300" "ticdc_metering_pending_bytes")
	p2=$(scrape_metric_sum "127.0.0.1:8301" "ticdc_metering_pending_bytes")
	if [ $((u1 + u2)) -ne "$grand_total" ]; then
		echo "Uploaded metrics sum $((u1 + u2)) != expected $grand_total" >&2
		return 1
	fi
	if [ $((p1 + p2)) -ne 0 ]; then
		echo "Pending bytes metrics non-zero after final flush: $((p1 + p2))" >&2
		return 1
	fi

	local addr err_cnt
	for addr in "127.0.0.1:8300" "127.0.0.1:8301"; do
		err_cnt=$(curl -sf "http://$addr/metrics" | awk '/^ticdc_metering_upload_error_total\{.*reason="failure".*\}/ { sum += $NF } END { printf "%.0f\n", sum + 0 }')
		if [ "$err_cnt" -ne 0 ]; then
			echo "Unexpected metering upload failure error count on $addr: $err_cnt" >&2
			return 1
		fi
	done

	verify_no_credential_leak
	cleanup_process "$CDC_BINARY"
}

trap stop EXIT
run "$@"
check_logs "$WORK_DIR"
echo "[$(date)] <<<<<< run test case $TEST_NAME success! >>>>>>"
