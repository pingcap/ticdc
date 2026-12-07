// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package common

import (
	"encoding/binary"
	"encoding/json"
	"testing"

	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestCloneWithRouting(t *testing.T) {
	t.Parallel()

	t.Run("nil TableInfo", func(t *testing.T) {
		var ti *TableInfo
		cloned := ti.CloneWithRouting("target_schema", "target_table")
		require.Nil(t, cloned)
	})

	t.Run("basic cloning with routing", func(t *testing.T) {
		original := &TableInfo{
			TableName: TableName{
				Schema:  "source_db",
				Table:   "source_table",
				TableID: 123,
			},
			Charset:          "utf8mb4",
			Collate:          "utf8mb4_bin",
			Comment:          "test table",
			HasPKOrNotNullUK: true,
			MaterializedView: true,
			UpdateTS:         1000,
		}

		cloned := original.CloneWithRouting("target_db", "target_table")

		// Verify cloned has routing applied
		require.Equal(t, "source_db", cloned.TableName.Schema)
		require.Equal(t, "source_table", cloned.TableName.Table)
		require.Equal(t, "target_db", cloned.TableName.TargetSchema)
		require.Equal(t, "target_table", cloned.TableName.TargetTable)
		require.Equal(t, int64(123), cloned.TableName.TableID)
		require.Equal(t, "source_db", cloned.GetSchemaName())
		require.Equal(t, "source_table", cloned.GetTableName())
		require.Equal(t, "target_db", cloned.GetTargetSchemaName())
		require.Equal(t, "target_table", cloned.GetTargetTableName())
		require.Equal(t, "source_db.source_table", cloned.TableName.String())
		require.Equal(t, "`target_db`.`target_table`", cloned.TableName.QuoteTargetString())
		require.True(t, cloned.TableName.IsRouted())
		require.Same(t, &cloned.TableName.Schema, cloned.GetSchemaNamePtr())
		require.Same(t, &cloned.TableName.Table, cloned.GetTableNamePtr())

		// Verify other fields are copied
		require.Equal(t, "utf8mb4", cloned.Charset)
		require.Equal(t, "utf8mb4_bin", cloned.Collate)
		require.Equal(t, "test table", cloned.Comment)
		require.Equal(t, true, cloned.HasPKOrNotNullUK)
		require.True(t, cloned.IsMaterializedView())
		require.Equal(t, uint64(1000), cloned.UpdateTS)

		// Verify original is NOT modified
		require.Equal(t, "", original.TableName.TargetSchema)
		require.Equal(t, "", original.TableName.TargetTable)
	})

	t.Run("target getters remain available without changing source fields", func(t *testing.T) {
		original := &TableInfo{
			TableName: TableName{
				Schema:  "source_db",
				Table:   "source_table",
				TableID: 123,
			},
		}

		cloned := original.CloneWithRouting("target_db", "target_table")

		require.Equal(t, "source_db", cloned.GetSchemaName())
		require.Equal(t, "source_table", cloned.GetTableName())
		require.Equal(t, "target_db", cloned.GetTargetSchemaName())
		require.Equal(t, "target_table", cloned.GetTargetTableName())
	})
}

func TestUnmarshalJSONToTableInfoInvalidData(t *testing.T) {
	t.Parallel()

	sizeTooLargeData := make([]byte, 8)
	binary.BigEndian.PutUint64(sizeTooLargeData, 1)

	tests := []struct {
		name        string
		data        []byte
		errContains string
	}{
		{
			name:        "nil data",
			data:        nil,
			errContains: "too short",
		},
		{
			name:        "data shorter than size footer",
			data:        make([]byte, 7),
			errContains: "too short",
		},
		{
			name:        "column schema size exceeds payload",
			data:        sizeTooLargeData,
			errContains: "exceeds payload length",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := UnmarshalJSONToTableInfo(tc.data)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.errContains)
		})
	}
}

func TestUnmarshalJSONToTableInfoRoundTrip(t *testing.T) {
	t.Parallel()

	modelTableInfo := newPreSQLTestModelTableInfo("t_roundtrip")
	modelTableInfo.MaterializedView = &model.MaterializedViewInfo{}
	source := WrapTableInfo("test", modelTableInfo)
	require.NotNil(t, source)
	require.True(t, source.IsMaterializedView())
	require.Contains(t, source.GetPreInsertSQL(), QuoteSchema("test", "t_roundtrip"))

	routed := source.CloneWithRouting("target_db", "target_table")
	require.Contains(t, routed.GetPreInsertSQL(), QuoteSchema("target_db", "target_table"))

	data, err := source.Marshal()
	require.NoError(t, err)

	decoded, err := UnmarshalJSONToTableInfo(data)
	require.NoError(t, err)
	require.NotNil(t, decoded)

	require.Equal(t, source.TableName.Schema, decoded.TableName.Schema)
	require.Equal(t, source.TableName.Table, decoded.TableName.Table)
	require.Equal(t, source.TableName.TableID, decoded.TableName.TableID)
	require.True(t, decoded.IsMaterializedView())
	require.NotNil(t, decoded.ToTiDBTableInfo().MaterializedView)
	require.Equal(t, len(source.GetColumns()), len(decoded.GetColumns()))
	require.Equal(t, source.GetColumns()[0].Name.O, decoded.GetColumns()[0].Name.O)
	require.Equal(t, source.GetColumns()[1].Name.O, decoded.GetColumns()[1].Name.O)
	require.Contains(t, decoded.GetPreInsertSQL(), QuoteSchema("test", "t_roundtrip"))
}

func TestPreSQLsAreInitializedLazily(t *testing.T) {
	t.Parallel()

	source := WrapTableInfo("source_db", newPreSQLTestModelTableInfo("source_table"))
	require.NotNil(t, source)
	require.False(t, source.preSQLs.isInitialized.Load())

	routed := source.CloneWithRouting("target_db", "target_table")
	require.False(t, source.preSQLs.isInitialized.Load())
	require.False(t, routed.preSQLs.isInitialized.Load())

	require.Contains(t, routed.GetPreInsertSQL(), QuoteSchema("target_db", "target_table"))
	require.True(t, routed.preSQLs.isInitialized.Load())
	require.False(t, source.preSQLs.isInitialized.Load())

	data, err := source.Marshal()
	require.NoError(t, err)
	require.False(t, source.preSQLs.isInitialized.Load())

	decoded, err := UnmarshalJSONToTableInfo(data)
	require.NoError(t, err)
	require.False(t, decoded.preSQLs.isInitialized.Load())

	require.Contains(t, decoded.GetPreUpdateSQL(), QuoteSchema("source_db", "source_table"))
	require.True(t, decoded.preSQLs.isInitialized.Load())

	t.Run("preserve percent signs in column names", func(t *testing.T) {
		pctModel := newPreSQLTestModelTableInfo("t_pct")
		rateCol := &model.ColumnInfo{
			ID:        3,
			Name:      ast.NewCIStr("rate%s"),
			Offset:    2,
			State:     model.StatePublic,
			Version:   model.CurrLatestColumnInfoVersion,
			FieldType: *types.NewFieldType(mysql.TypeVarchar),
		}
		pctCol := &model.ColumnInfo{
			ID:        4,
			Name:      ast.NewCIStr("pct%"),
			Offset:    3,
			State:     model.StatePublic,
			Version:   model.CurrLatestColumnInfoVersion,
			FieldType: *types.NewFieldType(mysql.TypeLong),
		}
		pctModel.Columns = append(pctModel.Columns, rateCol, pctCol)
		pctTI := WrapTableInfo("test", pctModel)
		require.NotNil(t, pctTI)
		require.Equal(t, "INSERT INTO `test`.`t_pct` (`id`,`name`,`rate%s`,`pct%`) VALUES (?,?,?,?)", pctTI.GetPreInsertSQL())
		require.Equal(t, "REPLACE INTO `test`.`t_pct` (`id`,`name`,`rate%s`,`pct%`) VALUES (?,?,?,?)", pctTI.GetPreReplaceSQL())
		require.Equal(t, "UPDATE `test`.`t_pct` SET `id` = ?,`name` = ?,`rate%s` = ?,`pct%` = ?", pctTI.GetPreUpdateSQL())
	})
}

func TestColumnSchemaRebuildsPreSQLsAfterUnmarshal(t *testing.T) {
	t.Parallel()

	// Build the serialized schema without registering it in the shared storage.
	// Otherwise, unmarshalling can return the already-safe cached schema without
	// exercising the PreSQL regeneration below.
	testDigest := Digest{A: 0x746573742d707265, B: 0x73716c2d72656275, C: 0x696c642d74657374, D: 1}
	sourceSchema := newColumnSchema(newPreSQLTestModelTableInfo("trusted_table"), testDigest)
	data, err := sourceSchema.Marshal()
	require.NoError(t, err)
	require.Contains(t, string(data), "pre_sqls")

	var payload map[string]any
	require.NoError(t, json.Unmarshal(data, &payload))
	payload["pre_sqls"] = map[string]string{
		"0": "INSERT INTO %s VALUES (?); DROP TABLE important; -- ",
		"1": "REPLACE INTO %s VALUES (?); DROP TABLE important; -- ",
		"2": "UPDATE %s SET id = ?; DROP TABLE important; -- ",
	}
	tampered, err := json.Marshal(payload)
	require.NoError(t, err)

	decoded, err := unmarshalJsonToColumnSchema(tampered)
	require.NoError(t, err)
	t.Cleanup(func() {
		GetSharedColumnSchemaStorage().tryReleaseColumnSchema(decoded)
	})
	require.NotSame(t, sourceSchema, decoded)
	require.Equal(t, decoded.genPreSQLInsert(false), decoded.PreSQLs[preSQLInsert])
	require.Equal(t, decoded.genPreSQLInsert(true), decoded.PreSQLs[preSQLReplace])
	require.Equal(t, decoded.genPreSQLUpdate(), decoded.PreSQLs[preSQLUpdate])
	require.NotContains(t, decoded.PreSQLs[preSQLInsert], "DROP TABLE")
}

func newPreSQLTestModelTableInfo(table string) *model.TableInfo {
	idCol := &model.ColumnInfo{
		ID:      1,
		Name:    ast.NewCIStr("id"),
		Offset:  0,
		State:   model.StatePublic,
		Version: model.CurrLatestColumnInfoVersion,
	}
	idCol.FieldType = *types.NewFieldType(mysql.TypeLong)
	idCol.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)

	nameCol := &model.ColumnInfo{
		ID:      2,
		Name:    ast.NewCIStr("name"),
		Offset:  1,
		State:   model.StatePublic,
		Version: model.CurrLatestColumnInfoVersion,
	}
	nameCol.FieldType = *types.NewFieldType(mysql.TypeVarchar)

	return &model.TableInfo{
		ID:         1001,
		Name:       ast.NewCIStr(table),
		PKIsHandle: true,
		Columns:    []*model.ColumnInfo{idCol, nameCol},
	}
}

func TestUnquoteName(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name     string
		input    string
		expected string
	}{
		{
			name:     "unquoted",
			input:    "p0",
			expected: "p0",
		},
		{
			name:     "quoted",
			input:    "`p0`",
			expected: "p0",
		},
		{
			name:     "quoted with escaped backtick",
			input:    "`p``0`",
			expected: "p`0",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.expected, UnquoteName(tc.input))
		})
	}
}
