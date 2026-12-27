#!/bin/bash

set -euo pipefail

CUR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$CUR/../_utils/test_prepare"
WORK_DIR=$OUT_DIR/$TEST_NAME
CDC_BINARY=cdc.test
CDC_ADDR="127.0.0.1:18300"
TASK=pitr-gate
STARTED=$(date +%s)
READ_FAILURE='github.com/pingcap/ticdc/logservice/schemastore/failCatalogSnapshotRead=2*return(true)'
PERSIST_PAUSE='github.com/pingcap/ticdc/logservice/schemastore/pauseAfterPersistingCatalog=1*return(true)'

# The supported first version is Classic CDC and TiDB/MySQL sink.
if [ "$1" != "mysql" ] || [ "${NEXT_GEN:-0}" = "1" ]; then
	exit 0
fi

trap 'stop_test "$WORK_DIR"' EXIT

function query() {
	mysql -h127.0.0.1 -P"$1" -uroot --connect-timeout=5 --batch --comments --skip-column-names -e "$2"
}

function wait_for() {
	local attempts=$1
	shift
	for ((i = 0; i < attempts; i++)); do
		if "$@"; then
			return 0
		fi
		sleep 1
	done
	echo "Timed out waiting for $*" >&2
	return 1
}

function backup_ready() {
	br log status --pd "$DOWN_PD_HOST:$DOWN_PD_PORT" --task-name "$TASK" --json \
		--log-file "$WORK_DIR/log-status-detail.log" >"$WORK_DIR/log-status.json"
	local checkpoint
	checkpoint=$(sed -nE 's/.*"checkpoint"[[:space:]]*:[[:space:]]*([0-9]+).*/\1/p' "$WORK_DIR/log-status.json")
	[ "$checkpoint" -ge "$LOG_END_TS" ]
}

function paused_after_persistence() {
	grep -q 'catalog refresh paused after persistence' "$WORK_DIR/cdc-first.log"
}

function feed_checkpoint() {
	# Preserve uint64 TSOs: jq 1.6 rounds JSON numbers larger than 2^53.
	sed -nE 's/.*"checkpoint_ts"[[:space:]]*:[[:space:]]*([0-9]+).*/\1/p' "$1"
}

function feed_caught_up() {
	curl --fail --silent --max-time 5 "http://$CDC_ADDR/api/v2/changefeeds/pitr-gate" >"$WORK_DIR/feed.json"
	[ "$(jq -r '.state' "$WORK_DIR/feed.json")" = "normal" ] &&
		[ "$(feed_checkpoint "$WORK_DIR/feed.json")" -ge "$FINISH_TS" ]
}

function feed_stopped() {
	curl --fail --silent --max-time 5 "http://$CDC_ADDR/api/v2/changefeeds/pitr-gate" >"$WORK_DIR/feed.json" &&
		[ "$(jq -r '.state' "$WORK_DIR/feed.json")" = "stopped" ]
}

function test_old_table_backlog() {
	# The original subscription already covers the historical log interval.
	cdc_cli_changefeed pause --server "$CDC_ADDR" -c pitr-gate
	wait_for 30 feed_stopped
	[ "$(feed_checkpoint "$WORK_DIR/feed.json")" -ge "$LOG_END_TS" ]
	query "$UP_TIDB_PORT" 'INSERT INTO pitr_gate.backlog VALUES(2,20)'
	[ "$(query "$DOWN_TIDB_PORT" 'SELECT COUNT(*) FROM pitr_gate.backlog WHERE id=2')" = "0" ]

	br restore point --pd "$UP_PD_HOST_1:$UP_PD_PORT_1" --filter 'pitr_gate.backlog' \
		--start-ts "$RESTORE_TS" --restored-ts "$LOG_END_TS" -s "local://$WORK_DIR/log-backup" \
		--concurrency 2 --log-file "$WORK_DIR/log-only-detail.log" >"$WORK_DIR/log-only.log" 2>&1
	# The first new write requires the restored schema. Neither INSERT can mask the other.
	query "$UP_TIDB_PORT" 'INSERT INTO pitr_gate.backlog VALUES(3,30,33)'
	FINISH_TS=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	kill -KILL "$(get_cdc_pid 127.0.0.1 18300)"
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --addr "$CDC_ADDR" \
		--logsuffix -backlog --data-dir "$WORK_DIR/cdc_data" --failpoint ''
	wait_for 30 feed_stopped
	cdc_cli_changefeed resume --server "$CDC_ADDR" -c pitr-gate
	wait_for 60 feed_caught_up
	[ "$(query "$DOWN_TIDB_PORT" 'SELECT GROUP_CONCAT(CONCAT(id,":",v,":",extra) ORDER BY id)
		FROM pitr_gate.backlog')" = "1:10:7,2:20:7,3:30:33" ]
}

function normal_arrived() {
	[ "$(query "$DOWN_TIDB_PORT" 'SELECT v FROM pitr_normal.t WHERE id=1')" = "20" ]
}

function test_restored_table_lifecycle() {
	# Prove the rename and column drop arrived before dropping the table.
	local columns
	columns=$(query "$DOWN_TIDB_PORT" "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION)
		FROM information_schema.columns WHERE TABLE_SCHEMA='pitr_gate' AND TABLE_NAME='renamed'")
	[ "$columns" = "id,v" ]
	[ "$(query "$DOWN_TIDB_PORT" 'SELECT v FROM pitr_gate.renamed WHERE id=1')" = "11" ]

	query "$UP_TIDB_PORT" 'DROP TABLE pitr_gate.renamed'
	FINISH_TS=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	wait_for 60 feed_caught_up
	# A final diff alone would miss a skipped DROP/RECOVER pair.
	[ "$(query "$DOWN_TIDB_PORT" "SELECT COUNT(*) FROM information_schema.tables
		WHERE TABLE_SCHEMA='pitr_gate' AND TABLE_NAME IN ('original','renamed')")" = "0" ]

	query "$UP_TIDB_PORT" 'RECOVER TABLE pitr_gate.renamed;
		INSERT INTO pitr_gate.renamed VALUES(2,22);'
	FINISH_TS=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	wait_for 60 feed_caught_up
	[ "$(query "$DOWN_TIDB_PORT" 'SELECT GROUP_CONCAT(CONCAT(id,":",v) ORDER BY id) FROM pitr_gate.renamed')" = "1:11,2:22" ]
}

function prepare_br() {
	if command -v br >/dev/null 2>&1; then
		return
	fi
	local version os arch
	version=${BR_VERSION:-$(tidb-server -V | sed -n 's/^Release Version: //p')}
	# TiDB development versions include the distance from their release tag.
	# TiUP publishes binaries for that version line under its nightly name.
	version=$(echo "$version" | sed -E 's/-[0-9]+-g[0-9a-f]+(-dirty)?$/-nightly/')
	os=$(uname -s | tr '[:upper:]' '[:lower:]')
	arch=$(uname -m)
	case "$arch" in
	x86_64) arch=amd64 ;;
	aarch64) arch=arm64 ;;
	esac
	curl --fail --location --retry 3 --connect-timeout 10 --max-time 180 \
		"https://tiup-mirrors.pingcap.com/br-$version-$os-$arch.tar.gz" -o "$WORK_DIR/br.tar.gz"
	tar -xzf "$WORK_DIR/br.tar.gz" -C "$WORK_DIR" br
	chmod +x "$WORK_DIR/br"
	export PATH="$WORK_DIR:$PATH"
}

function main() {
	rm -rf "$WORK_DIR"
	mkdir -p "$WORK_DIR"
	prepare_br
	command -v br
	start_tidb_cluster --workdir "$WORK_DIR" --tikv-config "$CUR/conf/tikv.toml"

	# The downstream doubles as the tiny backup source. It already contains
	# exactly the restored baseline, so a third TiDB cluster is unnecessary.
	query "$DOWN_TIDB_PORT" 'CREATE DATABASE pitr_gate;
		CREATE TABLE pitr_gate.backlog(id INT PRIMARY KEY, v INT);
		INSERT INTO pitr_gate.backlog VALUES(1,10);
		CREATE TABLE pitr_gate.parent(id INT PRIMARY KEY, v INT);
		INSERT INTO pitr_gate.parent VALUES(1,10),(2,20),(3,30);'
	br log start --pd "$DOWN_PD_HOST:$DOWN_PD_PORT" --task-name "$TASK" \
		-s "local://$WORK_DIR/log-backup" --log-file "$WORK_DIR/log-start-detail.log" >"$WORK_DIR/log-start.log" 2>&1
	br backup full --pd "$DOWN_PD_HOST:$DOWN_PD_PORT" --filter 'pitr_gate.*' \
		-s "local://$WORK_DIR/full-backup" --concurrency 2 \
		--log-file "$WORK_DIR/backup-detail.log" >"$WORK_DIR/backup.log" 2>&1

	# This table is absent from the full snapshot. Its discovery requires the
	# PiTR metaKV refresh path, rather than snapshot CREATE or ordinary DDL.
	query "$DOWN_TIDB_PORT" 'CREATE TABLE pitr_gate.late(id INT NOT NULL, parent_id INT, v INT,
		CONSTRAINT fk_parent FOREIGN KEY(parent_id) REFERENCES pitr_gate.parent(id));
		INSERT INTO pitr_gate.late VALUES(1,1,10),(2,2,20),(3,3,30);
		ALTER TABLE pitr_gate.late ADD PRIMARY KEY(id) NONCLUSTERED;
		ALTER TABLE pitr_gate.late ADD INDEX idx_v(v);
		CREATE TABLE pitr_gate.original(id INT PRIMARY KEY, obsolete INT, v INT);
		INSERT INTO pitr_gate.original VALUES(1,100,10);'
	RESTORE_TS=$(query "$DOWN_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	# Reserve one schema change for a second, log-only restore into an existing table.
	query "$DOWN_TIDB_PORT" 'ALTER TABLE pitr_gate.backlog ADD COLUMN extra INT NOT NULL DEFAULT 7'
	LOG_END_TS=$(query "$DOWN_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	wait_for 60 backup_ready
	br log stop --pd "$DOWN_PD_HOST:$DOWN_PD_PORT" --task-name "$TASK" \
		--log-file "$WORK_DIR/log-stop-detail.log" >"$WORK_DIR/log-stop.log" 2>&1

	for port in "$UP_TIDB_PORT" "$DOWN_TIDB_PORT"; do
		query "$port" 'CREATE DATABASE pitr_normal; CREATE TABLE pitr_normal.t(id INT PRIMARY KEY,v INT);'
	done
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --addr "$CDC_ADDR" \
		--logsuffix -first --data-dir "$WORK_DIR/cdc_data" \
		--failpoint "$READ_FAILURE;$PERSIST_PAUSE"
	cdc_cli_changefeed create --server "$CDC_ADDR" --changefeed-id pitr-gate \
		--sink-uri="mysql://root@${DOWN_TIDB_HOST}:${DOWN_TIDB_PORT}/" --config "$CUR/conf/changefeed.toml"

	# Native BR checkpoint stays enabled. The paired BR marks its repair DDL.
	br restore point --pd "$UP_PD_HOST_1:$UP_PD_PORT_1" --filter 'pitr_gate.*' \
		--full-backup-storage "local://$WORK_DIR/full-backup" -s "local://$WORK_DIR/log-backup" \
		--restored-ts "$RESTORE_TS" --concurrency 2 \
		--log-file "$WORK_DIR/restore-detail.log" >"$WORK_DIR/restore.log" 2>&1
	wait_for 30 paused_after_persistence
	grep -q 'injected catalog snapshot read failure' "$WORK_DIR/cdc-first.log"
	R=$(grep 'catalog refresh paused after persistence' "$WORK_DIR/cdc-first.log" | head -1 | sed -E 's/.*\[commitTs=([0-9]+)\].*/\1/')
	[[ "$R" =~ ^[1-9][0-9]+$ ]]
	curl --fail --silent --max-time 5 "http://$CDC_ADDR/api/v2/changefeeds/pitr-gate" >"$WORK_DIR/before-crash.json"
	[ "$(feed_checkpoint "$WORK_DIR/before-crash.json")" -le "$R" ]
	# Exercise a deterministic repair while the table temporarily has no key.
	query "$UP_TIDB_PORT" '/*br:repair-index*/ ALTER TABLE pitr_gate.late DROP PRIMARY KEY;
		/*br:repair-index*/ ALTER TABLE pitr_gate.late DROP INDEX idx_v;
		/*br:repair-index*/ ALTER TABLE pitr_gate.late ADD INDEX idx_v(v);
		/*br:repair-index*/ ALTER TABLE pitr_gate.late ADD PRIMARY KEY(id) NONCLUSTERED;'

	# Distinct retained witnesses detect missing INSERT, UPDATE and DELETE.
	# Also change the row schema while admission is delayed, exercising history.
	query "$UP_TIDB_PORT" 'UPDATE pitr_gate.late SET v=111 WHERE id=1;
		DELETE FROM pitr_gate.late WHERE id=2;
		INSERT INTO pitr_gate.late VALUES(4,1,444);
		ALTER TABLE pitr_gate.late ADD COLUMN extra INT NOT NULL DEFAULT 7;
		UPDATE pitr_gate.late SET extra=9 WHERE id=3;
		RENAME TABLE pitr_gate.original TO pitr_gate.renamed;
		ALTER TABLE pitr_gate.renamed DROP COLUMN obsolete;
		UPDATE pitr_gate.renamed SET v=11 WHERE id=1;'
	[ "$(query "$DOWN_TIDB_PORT" 'SELECT v FROM pitr_gate.late WHERE id=1')" = "10" ]
	query "$UP_TIDB_PORT" 'INSERT INTO pitr_normal.t VALUES(1,10)'

	# Fault 2: a real SIGKILL after the catalog record was written, before its
	# in-memory application, resolved publication or restored-table admission.
	kill -KILL "$(get_cdc_pid 127.0.0.1 18300)"
	run_cdc_server --workdir "$WORK_DIR" --binary "$CDC_BINARY" --addr "$CDC_ADDR" \
		--logsuffix -restarted --data-dir "$WORK_DIR/cdc_data" --failpoint ''
	query "$UP_TIDB_PORT" 'UPDATE pitr_normal.t SET v=20 WHERE id=1'
	FINISH_TS=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	wait_for 60 feed_caught_up
	wait_for 15 normal_arrived
	test_restored_table_lifecycle
	test_old_table_backlog

	sed -e "s/port = 3306/port = ${DOWN_TIDB_PORT}/" \
		-e "s/port = 4000/port = ${UP_TIDB_PORT}/" \
		"$CUR/conf/diff_config.toml" >"$WORK_DIR/diff_config.toml"
	check_sync_diff "$WORK_DIR" "$WORK_DIR/diff_config.toml" 3
	local witnesses
	witnesses=$(query "$DOWN_TIDB_PORT" 'SELECT GROUP_CONCAT(CONCAT(id,":",v,":",extra) ORDER BY id) FROM pitr_gate.late')
	[ "$witnesses" = "1:111:7,3:30:9,4:444:7" ]
	for port in "$UP_TIDB_PORT" "$DOWN_TIDB_PORT"; do
		query "$port" "SELECT INDEX_NAME,COLUMN_NAME FROM information_schema.statistics
			WHERE TABLE_SCHEMA='pitr_gate' AND TABLE_NAME='late' ORDER BY INDEX_NAME,SEQ_IN_INDEX;
			SELECT CONSTRAINT_NAME,REFERENCED_TABLE_NAME FROM information_schema.referential_constraints
			WHERE CONSTRAINT_SCHEMA='pitr_gate' ORDER BY CONSTRAINT_NAME" >"$WORK_DIR/constraints-$port.log"
	done
	diff "$WORK_DIR/constraints-$UP_TIDB_PORT.log" "$WORK_DIR/constraints-$DOWN_TIDB_PORT.log"
	# Marked repairs preserve the downstream index. Ordinary DDL still runs.
	local index_sql index_id
	index_sql="SELECT INDEX_ID FROM information_schema.tidb_indexes
		WHERE TABLE_SCHEMA='pitr_normal' AND TABLE_NAME='t' AND KEY_NAME='idx_control'"
	query "$UP_TIDB_PORT" 'ALTER TABLE pitr_normal.t ADD INDEX idx_control(v)'
	FINISH_TS=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	wait_for 60 feed_caught_up
	index_id=$(query "$DOWN_TIDB_PORT" "$index_sql")
	[[ "$index_id" =~ ^[1-9][0-9]*$ ]]
	query "$UP_TIDB_PORT" '/*br:repair-index*/ ALTER TABLE pitr_normal.t DROP INDEX idx_control;
		/*br:repair-index*/ ALTER TABLE pitr_normal.t ADD INDEX idx_control(v);'
	FINISH_TS=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	wait_for 60 feed_caught_up
	[ "$(query "$DOWN_TIDB_PORT" "$index_sql")" = "$index_id" ]
	query "$UP_TIDB_PORT" 'ALTER TABLE pitr_normal.t DROP INDEX idx_control'
	FINISH_TS=$(query "$UP_TIDB_PORT" 'BEGIN; SELECT @@tidb_current_ts; COMMIT')
	wait_for 60 feed_caught_up
	[ -z "$(query "$DOWN_TIDB_PORT" "$index_sql")" ]
	check_logs "$WORK_DIR"
	echo "PiTR gate passed: R=$R, two faults verified, elapsed=$(($(date +%s) - STARTED))s"
}

main
