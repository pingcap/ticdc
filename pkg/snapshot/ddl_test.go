// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
)

func TestFreezeSQLSchemaAtBackupTimestamp(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	h.Tk().MustExec("SET time_zone = '+08:00'")
	h.DDL2Job("CREATE TABLE test.initial_part (id bigint PRIMARY KEY NONCLUSTERED, v varchar(40) DEFAULT 'a', g bigint GENERATED ALWAYS AS (id+1) STORED) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN(10), PARTITION p1 VALUES LESS THAN(MAXVALUE))")
	h.DDL2Job("CREATE TABLE test.initial_empty (id bigint PRIMARY KEY AUTO_RANDOM, ts timestamp DEFAULT '2020-01-02 03:04:05')")
	h.Tk().MustExec("CREATE DATABASE snapshot_empty")
	ver, err := h.Storage().CurrentVersion(oracle.GlobalTxnScope)
	require.NoError(t, err)
	h.Tk().MustExec("CREATE TABLE snapshot_empty.later (id INT PRIMARY KEY)")
	h.DDL2Job("ALTER TABLE test.initial_part ADD COLUMN later int")
	cfg := &config.ChangefeedConfig{SinkURI: "tidb://example.invalid:4000", Filter: &config.FilterConfig{Rules: []string{"test.initial_*", "snapshot_empty.*"}}}
	bundle, spans, err := FreezeSchema(context.Background(), h.Storage(), ver.Ver, cfg)
	require.NoError(t, err)
	require.Len(t, spans, 3)
	require.Len(t, bundle.SQL.Databases, 2)
	require.Equal(t, "snapshot_empty", bundle.SQL.Databases[0].Name)
	require.Len(t, bundle.SQL.Tables, 2) // One CREATE per logical table, including empty tables.
	for _, table := range bundle.SQL.Tables {
		var original model.TableInfo
		require.NoError(t, json.Unmarshal(table.Data, &original))
		stmt, err := parser.New().ParseOneStmt(table.Query, "", "")
		require.NoError(t, err)
		create := stmt.(*ast.CreateTableStmt)
		require.Equal(t, "test", create.Table.Schema.O)
		require.NotContains(t, table.Query, "later")
		if table.Name == "initial_part" {
			require.NotNil(t, original.Partition)
			require.NotNil(t, create.Partition)
			require.Contains(t, table.Query, "NONCLUSTERED")
			require.Contains(t, table.Query, "GENERATED ALWAYS")
		} else {
			require.NotZero(t, original.AutoRandomBits)
			require.Contains(t, table.Query, "AUTO_RANDOM")
			require.Contains(t, table.Query, "2020-01-01 19:04:05") // UTC preserves the original +08:00 instant.
		}
	}
	// Existing sink bundles keep their original JSON shape and input digest.
	cfg.SinkURI = "kafka://example.invalid/topic"
	legacy, _, err := FreezeSchema(context.Background(), h.Storage(), ver.Ver, cfg)
	require.NoError(t, err)
	data, err := json.Marshal(legacy)
	require.NoError(t, err)
	require.NotContains(t, string(data), `"sql"`)
}

func TestRenderDDLWithFrozenDatabase(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	job := h.DDL2Job("CREATE TABLE test.frozen_ddl (id BIGINT PRIMARY KEY)")
	h.Tk().MustExec("DROP TABLE test.frozen_ddl")

	db := &model.DBInfo{Name: ast.NewCIStr("Backup-DB")}
	query, err := renderDDL(db, job.BinlogInfo.TableInfo)
	require.NoError(t, err)
	stmt, err := parser.New().ParseOneStmt(query, "", "")
	require.NoError(t, err)
	table := stmt.(*ast.CreateTableStmt).Table
	require.Equal(t, db.Name, table.Schema)
	require.Equal(t, "frozen_ddl", table.Name.O)
}

func TestRenderDDLNormalizesTTLPlacementAndEscaping(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	h.DDL2Job("CREATE PLACEMENT POLICY initial_policy FOLLOWERS=2")
	job := h.DDL2Job("CREATE TABLE test.initial_ttl (id int PRIMARY KEY, created_at datetime DEFAULT CURRENT_TIMESTAMP, v enum('a','b') DEFAULT 'a', path varchar(32) DEFAULT 'a\\\\b') TTL=created_at+INTERVAL 1 DAY TTL_ENABLE='ON' PLACEMENT POLICY=initial_policy")
	table, err := freezeSQLTable(&model.DBInfo{Name: ast.NewCIStr("test")}, job.BinlogInfo.TableInfo)
	require.NoError(t, err)
	require.Contains(t, table.Query, "TTL_ENABLE = 'OFF'")
	require.NotContains(t, table.Query, "PLACEMENT")
	parsed, err := parser.New().ParseOneStmt(table.Query, "", "")
	require.NoError(t, err)
	path := parsed.(*ast.CreateTableStmt).Cols[3]
	require.Equal(t, `a\b`, path.Options[0].Expr.(ast.ValueExpr).GetValue())
	require.Contains(t, table.Query, "ENUM('a','b')")
	expected, err := canonicalTableDDL(table.Query, "test")
	require.NoError(t, err)
	// Replay CREATE after a lost receipt, then publish the same physical table.
	staged, err := stagedCreate(table, "_ticdc_stage")
	require.NoError(t, err)
	tk := h.Tk()
	tk.MustExec("DROP TABLE test.initial_ttl")
	tk.MustExec(staged)
	const lookup = "SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema='test' AND table_name="
	id := tk.MustQuery(lookup + "'_ticdc_stage'").Rows()[0][0]
	tk.MustExec(staged)
	tk.MustExec("RENAME TABLE test._ticdc_stage TO test.initial_ttl")
	require.Equal(t, id, tk.MustQuery(lookup + "'initial_ttl'").Rows()[0][0])
	actual, err := canonicalTableDDL(tk.MustQuery("SHOW CREATE TABLE test.initial_ttl").Rows()[0][1].(string), "test")
	require.NoError(t, err)
	require.Equal(t, expected, actual)
	// Unsupported metadata fails before target DDL, without returning panic text.
	_, err = freezeSQLTable(&model.DBInfo{Name: ast.NewCIStr("test")}, &model.TableInfo{ForeignKeys: []*model.FKInfo{{}}})
	require.ErrorContains(t, err, "without foreign keys")
	_, err = renderDDL(nil, nil)
	require.ErrorContains(t, err, "unsupported context or metadata")
}

func TestCanonicalSnapshotDDL(t *testing.T) {
	// TiDB 9's frozen SHOW CREATE and TiDB 8.5's live SHOW CREATE use
	// different display formatting for these identical definitions.
	formatted, err := canonicalTableDDL("CREATE TABLE t(id BIGINT(20) NOT NULL AUTO_INCREMENT, v VARCHAR(600) DEFAULT NULL, ts TIMESTAMP DEFAULT _UTF8MB4'2020-01-02 03:04:05', g BIGINT(20) GENERATED ALWAYS AS(LENGTH(v)) STORED, UNIQUE uk_v(v), PRIMARY KEY(id) /*T![clustered_index] NONCLUSTERED */) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin", "test")
	require.NoError(t, err)
	live, err := canonicalTableDDL("CREATE TABLE t(id bigint NOT NULL AUTO_INCREMENT, v varchar(600) DEFAULT NULL, ts timestamp DEFAULT '2020-01-02 03:04:05', g bigint GENERATED ALWAYS AS(length(v)) STORED, UNIQUE KEY uk_v(v), PRIMARY KEY(id) /*T![clustered_index] NONCLUSTERED */) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin", "test")
	require.NoError(t, err)
	require.Equal(t, formatted, live)
	before := "CREATE TABLE t (id bigint PRIMARY KEY AUTO_INCREMENT, v varchar(10)) AUTO_INCREMENT=100"
	after := strings.Replace(before, "100", "1000", 1)
	a, err := canonicalTableDDL(before, "test")
	require.NoError(t, err)
	b, err := canonicalTableDDL(after, "test")
	require.NoError(t, err)
	require.Equal(t, a, b)
	c, err := canonicalTableDDL(strings.Replace(before, "varchar(10)", "varchar(11)", 1), "test")
	require.NoError(t, err)
	require.NotEqual(t, a, c)
	_, err = canonicalTableDDL("CREATE TABLE t(id int, ts datetime) TTL=ts+INTERVAL 1 DAY TTL_ENABLE='ON'", "test")
	require.ErrorContains(t, err, "TTL must remain disabled")
}
