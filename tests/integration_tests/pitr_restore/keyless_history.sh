#!/bin/bash

# Sourced by run.sh after its BR restore assertions. Use separate databases
# so a failed auxiliary feed cannot affect the original restore witnesses.
function history_feed_caught_up() {
	local feed=$1 target=$2
	curl --fail --silent --max-time 5 "http://$CDC_ADDR/api/v2/changefeeds/$feed" >"$WORK_DIR/$feed.json"
	[ "$(jq -r '.state' "$WORK_DIR/$feed.json")" = normal ] &&
		[ "$(feed_checkpoint "$WORK_DIR/$feed.json")" -ge "$target" ]
}

function history_feed_failed() {
	curl --fail --silent --max-time 5 "http://$CDC_ADDR/api/v2/changefeeds/kh-bad" >"$WORK_DIR/kh-bad.json"
	[ "$(jq -r '.state' "$WORK_DIR/kh-bad.json")" = failed ] &&
		grep -q 'injected keyless repair history failure' "$WORK_DIR/kh-bad.json"
}

function history_index_arrived() {
	[ "$(query "$DOWN_TIDB_PORT" "SELECT COUNT(*) FROM information_schema.statistics
		WHERE TABLE_SCHEMA='$1' AND TABLE_NAME='t' AND INDEX_NAME='idx_v'")" = 1 ]
}

function test_keyless_history() {
	local database port kind start finish bad_id ok_id force_id
	for port in "$UP_TIDB_PORT" "$DOWN_TIDB_PORT"; do
		for kind in ok bad control force; do
			database=kh_$kind
			query "$port" "CREATE DATABASE $database;
				CREATE TABLE $database.t(id INT PRIMARY KEY NONCLUSTERED,v INT);
				CREATE TABLE $database.anchor(id INT PRIMARY KEY);"
		done
	done
	for kind in ok bad force; do
		query "$UP_TIDB_PORT" "ALTER TABLE kh_$kind.t DROP PRIMARY KEY"
	done
	bad_id=$(query "$UP_TIDB_PORT" "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE TABLE_SCHEMA='kh_bad' AND TABLE_NAME='t'")
	ok_id=$(query "$UP_TIDB_PORT" "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE TABLE_SCHEMA='kh_ok' AND TABLE_NAME='t'")
	force_id=$(query "$UP_TIDB_PORT" "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE TABLE_SCHEMA='kh_force' AND TABLE_NAME='t'")
	start=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')

	# Restart into an empty directory inside the keyless window. GC can retain
	# the old loss DDL, so bypass local proof to deterministically exercise the
	# real upstream-history reader, independent of the initialization snapshot.
	kill -KILL "$(get_cdc_pid 127.0.0.1 18300)"
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --addr "$CDC_ADDR" \
		--logsuffix -keyless --data-dir "$WORK_DIR/cdc_keyless_data" \
		--failpoint "github.com/pingcap/ticdc/logservice/schemastore/forceKeylessHistoryRecovery=return(true);github.com/pingcap/ticdc/logservice/schemastore/observeKeylessHistoryRecovery=return(true);github.com/pingcap/ticdc/logservice/schemastore/failKeylessHistoryRecovery=return($bad_id)"
	for kind in ok bad control force; do
		{
			if [ "$kind" = force ]; then
				echo 'force-replicate = true'
			fi
			echo '[filter]'
			echo "rules = [\"kh_$kind.*\"]"
		} >"$WORK_DIR/kh-$kind.toml"
		cdc_cli_changefeed create --no-confirm --server "$CDC_ADDR" --changefeed-id "kh-$kind" \
			--start-ts "$start" --sink-uri="mysql://root@${DOWN_TIDB_HOST}:${DOWN_TIDB_PORT}/" \
			--config "$WORK_DIR/kh-$kind.toml" || return 1
		cdc_cli_changefeed query --server "$CDC_ADDR" --changefeed-id "kh-$kind" >/dev/null || return 1
		wait_for 30 history_feed_caught_up "kh-$kind" "$start"
	done
	for kind in ok bad force; do
		query "$UP_TIDB_PORT" "ALTER TABLE kh_$kind.t ADD INDEX idx_v(v)"
	done
	wait_for 30 history_index_arrived kh_ok
	wait_for 30 history_index_arrived kh_force
	wait_for 30 history_feed_failed
	grep -q "reading keyless repair history.*tableID=$ok_id]" "$WORK_DIR/cdc-keyless.log"
	if grep -q "reading keyless repair history.*tableID=$force_id]" "$WORK_DIR/cdc-keyless.log"; then
		echo 'force-replicate unexpectedly queried keyless history' >&2
		return 1
	fi
	for kind in ok force; do
		query "$UP_TIDB_PORT" "ALTER TABLE kh_$kind.t ADD PRIMARY KEY(id) NONCLUSTERED"
	done
	for kind in ok control force; do
		query "$UP_TIDB_PORT" "INSERT INTO kh_$kind.t VALUES(1,123)"
	done
	finish=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	for kind in ok control force; do
		wait_for 30 history_feed_caught_up "kh-$kind" "$finish"
		[ "$(query "$DOWN_TIDB_PORT" "SELECT v FROM kh_$kind.t WHERE id=1")" = 123 ]
	done
	for kind in ok bad control force; do
		cdc_cli_changefeed remove --server "$CDC_ADDR" --changefeed-id "kh-$kind"
	done
	echo 'Keyless history passed: fresh recovery, force-replicate bypass and unrelated-feed progress after history failure'
}
