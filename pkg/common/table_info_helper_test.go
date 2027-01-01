// Copyright 2025 PingCAP, Inc.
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
	"testing"

	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// Helper to create a model.ColumnInfo
func newColumnInfo(id int64, name string, tp byte, flag uint) *model.ColumnInfo {
	ft := types.NewFieldType(tp)
	ft.AddFlag(flag)
	return &model.ColumnInfo{
		ID:        id,
		Name:      ast.NewCIStr(name),
		FieldType: *ft,
		State:     model.StatePublic,
		Version:   model.CurrLatestColumnInfoVersion,
	}
}

// Helper to create a model.IndexInfo
func newIndexInfo(name string, cols []*model.IndexColumn, isPrimary, isUnique bool) *model.IndexInfo {
	return &model.IndexInfo{
		Name:    ast.NewCIStr(name),
		Columns: cols,
		Primary: isPrimary,
		Unique:  isUnique,
		State:   model.StatePublic,
	}
}

/*
func TestColumnSchema_GetColumnList(t *testing.T) {
	tests := []struct {
		name           string
		columns        []*model.ColumnInfo
		columnsFlag    map[int]uint
		isUpdate       bool
		wantCount      int
		wantColumnList string
	}{
		{
			name: "normal columns without update",
			columns: []*model.ColumnInfo{
				{Name: ast.CIStr{O: "id", L: "id"}, ID: 1, FieldType: types.FieldType{}},
				{Name: ast.CIStr{O: "name", L: "name"}, ID: 2, FieldType: types.FieldType{}},
				{Name: ast.CIStr{O: "age", L: "age"}, ID: 3, FieldType: types.FieldType{}},
			},
			columnsFlag: map[int]uint{
				1: mysql.PriKeyFlag,
				2: mysql.UniqueKeyFlag,
				3: mysql.NotNullFlag,
			},
			isUpdate:       false,
			wantCount:      3,
			wantColumnList: "`id`,`name`,`age`",
		},
		{
			name: "normal columns with update",
			columns: []*model.ColumnInfo{
				{Name: ast.CIStr{O: "id", L: "id"}, ID: 1, FieldType: types.FieldType{}},
				{Name: ast.CIStr{O: "name", L: "name"}, ID: 2, FieldType: types.FieldType{}},
				{Name: ast.CIStr{O: "age", L: "age"}, ID: 3, FieldType: types.FieldType{}},
			},
			columnsFlag: map[int]uint{
				1: mysql.PriKeyFlag,
				2: mysql.UniqueKeyFlag,
				3: mysql.NotNullFlag,
			},
			isUpdate:       true,
			wantCount:      3,
			wantColumnList: "`id` = ?,`name` = ?,`age` = ?",
		},
		{
			name: "with generated columns",
			columns: []*model.ColumnInfo{
				{Name: ast.CIStr{O: "id", L: "id"}, ID: 1, FieldType: types.FieldType{}},
				{Name: ast.CIStr{O: "name", L: "name"}, ID: 2, FieldType: types.FieldType{}},
				{Name: ast.CIStr{O: "full_name", L: "full_name"}, ID: 3, FieldType: types.FieldType{}}, // generated column
			},
			columnsFlag: map[int]uint{
				1: mysql.PriKeyFlag,
				2: mysql.UniqueKeyFlag,
				3: mysql.GeneratedColumnFlag,
			},
			isUpdate:       false,
			wantCount:      2,
			wantColumnList: "`id`,`name`",
		},
		{
			name: "with nil column",
			columns: []*model.ColumnInfo{
				{Name: ast.CIStr{O: "id", L: "id"}, ID: 1, FieldType: types.FieldType{}},
				nil,
				{Name: ast.CIStr{O: "age", L: "age"}, ID: 3, FieldType: types.FieldType{}},
			},
			columnsFlag: map[int]uint{
				1: mysql.PriKeyFlag,
				2: 0,
				3: mysql.NotNullFlag,
			},
			isUpdate:       false,
			wantCount:      2,
			wantColumnList: "`id`,`age`",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for idx, col := range tt.columns {
				if col != nil {
					col.SetFlag(tt.columnsFlag[idx+1])
				}
			}
			s := &columnSchema{
				Columns: tt.columns,
			}
			gotCount, gotColumnList := s.getColumnList(tt.isUpdate)
			require.Equal(t, tt.wantCount, gotCount)
			require.Equal(t, tt.wantColumnList, gotColumnList)
		})
	}
}*/

func newFieldTypeWithFlag(flags ...uint) *types.FieldType {
	ft := &types.FieldType{}
	for _, flag := range flags {
		ft.AddFlag(flag)
	}
	return ft
}

func TestColumnIndex(t *testing.T) {
	columns := []*model.ColumnInfo{
		{ID: 101, Name: ast.NewCIStr("a"), FieldType: *newFieldTypeWithFlag(mysql.PriKeyFlag)},
		{ID: 102, Name: ast.NewCIStr("b"), FieldType: *newFieldTypeWithFlag(mysql.UniqueKeyFlag)},
		{ID: 103, Name: ast.NewCIStr("c"), FieldType: *newFieldTypeWithFlag()},
	}
	tableInfo := WrapTableInfo("test", &model.TableInfo{
		PKIsHandle: true,
		Columns:    columns,
	})
	require.Equal(t, tableInfo.GetIndexColumns(), [][]int64{{101}})
	require.Equal(t, tableInfo.GetPKIndex(), []int64{101})

	indices := []*model.IndexInfo{
		{ID: 1, Primary: true, State: model.StatePublic, Columns: []*model.IndexColumn{{Offset: 0}}},
		{ID: 2, Unique: true, State: model.StatePublic, Columns: []*model.IndexColumn{{Offset: 1}, {Offset: 2}}},
	}
	tableInfo = WrapTableInfo("test", &model.TableInfo{
		Columns: columns,
		Indices: indices,
	})
	require.Equal(t, tableInfo.GetIndexColumns(), [][]int64{{101}, {102, 103}})
	require.Equal(t, tableInfo.GetPKIndex(), []int64{101})
}

func TestGetOrderedHandleKeyColumnIDs(t *testing.T) {
	t.Run("pk is handle", func(t *testing.T) {
		columns := []*model.ColumnInfo{
			newColumnInfo(101, "a", mysql.TypeLong, mysql.PriKeyFlag),
			newColumnInfo(102, "b", mysql.TypeLong, 0),
		}
		tableInfo := WrapTableInfo("test", &model.TableInfo{
			PKIsHandle: true,
			Columns:    columns,
		})
		require.Equal(t, []int64{101}, tableInfo.GetOrderedHandleKeyColumnIDs())
	})

	t.Run("composite primary key", func(t *testing.T) {
		columns := []*model.ColumnInfo{
			newColumnInfo(201, "a", mysql.TypeLong, mysql.PriKeyFlag),
			newColumnInfo(202, "b", mysql.TypeLong, mysql.PriKeyFlag),
		}
		tableInfo := WrapTableInfo("test", &model.TableInfo{
			Columns: columns,
			Indices: []*model.IndexInfo{
				newIndexInfo("pk", []*model.IndexColumn{{Offset: 0}, {Offset: 1}}, true, true),
			},
		})
		require.Equal(t, []int64{201, 202}, tableInfo.GetOrderedHandleKeyColumnIDs())
	})

	t.Run("unique key fallback", func(t *testing.T) {
		columns := []*model.ColumnInfo{
			newColumnInfo(301, "a", mysql.TypeLong, 0),
			newColumnInfo(302, "b", mysql.TypeLong, mysql.NotNullFlag),
			newColumnInfo(303, "c", mysql.TypeLong, mysql.NotNullFlag),
			newColumnInfo(304, "d", mysql.TypeLong, mysql.NotNullFlag),
			newColumnInfo(305, "e", mysql.TypeLong, 0),
		}
		tableInfo := WrapTableInfo("test", &model.TableInfo{
			Columns: columns,
			Indices: []*model.IndexInfo{
				newIndexInfo("uk_long", []*model.IndexColumn{{Offset: 1}, {Offset: 2}}, false, true),
				newIndexInfo("uk_short", []*model.IndexColumn{{Offset: 3}}, false, true),
				newIndexInfo("uk_nullable", []*model.IndexColumn{{Offset: 4}}, false, true),
			},
		})
		require.True(t, tableInfo.IsHandleKey(304))
		require.Equal(t, []int64{304}, tableInfo.GetOrderedHandleKeyColumnIDs())
	})

	t.Run("no handle key", func(t *testing.T) {
		columns := []*model.ColumnInfo{
			newColumnInfo(401, "a", mysql.TypeLong, 0),
			newColumnInfo(402, "b", mysql.TypeLong, 0),
		}
		tableInfo := WrapTableInfo("test", &model.TableInfo{
			Columns: columns,
		})
		require.Equal(t, []int64{}, tableInfo.GetOrderedHandleKeyColumnIDs())
	})

	t.Run("unclustered index", func(t *testing.T) {
		columns := []*model.ColumnInfo{
			newColumnInfo(501, "a", mysql.TypeLong, 0),
			newColumnInfo(502, "b", mysql.TypeLong, 0),
		}
		tableInfo := WrapTableInfo("test", &model.TableInfo{
			Columns: columns,
			Indices: []*model.IndexInfo{
				newIndexInfo("primarykey", []*model.IndexColumn{{Offset: 0}, {Offset: 1}}, true, true),
			},
		})
		require.Equal(t, []int64{501, 502}, tableInfo.GetOrderedHandleKeyColumnIDs())
	})

	t.Run("unclustered index with unique key", func(t *testing.T) {
		columns := []*model.ColumnInfo{
			newColumnInfo(601, "a", mysql.TypeLong, 0),
			newColumnInfo(602, "b", mysql.TypeLong, 0),
			newColumnInfo(603, "c", mysql.TypeLong, 0),
		}
		tableInfo := WrapTableInfo("test", &model.TableInfo{
			Columns: columns,
			Indices: []*model.IndexInfo{
				newIndexInfo("primarykey", []*model.IndexColumn{{Offset: 0}, {Offset: 1}}, true, true),
				newIndexInfo("uniquekey", []*model.IndexColumn{{Offset: 1}, {Offset: 2}}, false, true),
			},
		})
		require.Equal(t, []int64{601, 602}, tableInfo.GetOrderedHandleKeyColumnIDs())
	})
}

func TestIndexByName(t *testing.T) {
	tableInfo := WrapTableInfo("test", &model.TableInfo{
		Indices: nil,
	})
	names, offsets, ok := tableInfo.IndexByName("idx1")
	require.False(t, ok)
	require.Nil(t, names)
	require.Nil(t, offsets)

	tableInfo = WrapTableInfo("test", &model.TableInfo{
		Indices: []*model.IndexInfo{
			{
				Name: ast.NewCIStr("idx1"),
				Columns: []*model.IndexColumn{
					{
						Name: ast.NewCIStr("col1"),
					},
				},
			},
		},
	})

	names, offsets, ok = tableInfo.IndexByName("idx2")
	require.False(t, ok)
	require.Nil(t, names)
	require.Nil(t, offsets)

	names, offsets, ok = tableInfo.IndexByName("idx1")
	require.True(t, ok)
	require.Equal(t, []string{"col1"}, names)
	require.Equal(t, []int{0}, offsets)

	names, offsets, ok = tableInfo.IndexByName("IDX1")
	require.True(t, ok)
	require.Equal(t, []string{"col1"}, names)
	require.Equal(t, []int{0}, offsets)

	names, offsets, ok = tableInfo.IndexByName("Idx1")
	require.True(t, ok)
	require.Equal(t, []string{"col1"}, names)
	require.Equal(t, []int{0}, offsets)
}

func TestColumnsByNames(t *testing.T) {
	tableInfo := WrapTableInfo("test", &model.TableInfo{
		Columns: []*model.ColumnInfo{
			{
				Name: ast.NewCIStr("col2"),
				ID:   1,
			},
			{
				Name: ast.NewCIStr("col1"),
				ID:   0,
			},
			{
				Name: ast.NewCIStr("col3"),
				ID:   2,
			},
			{
				Name:                ast.NewCIStr("col4"),
				ID:                  3,
				GeneratedExprString: "generated",
			},
		},
	})

	names := []string{"col1", "col2", "col3"}
	offsets, err := tableInfo.OffsetsByNames(names)
	require.NoError(t, err)
	require.Equal(t, []int{1, 0, 2}, offsets)

	names = []string{"col2"}
	offsets, err = tableInfo.OffsetsByNames(names)
	require.NoError(t, err)
	require.Equal(t, []int{0}, offsets)

	names = []string{"col1", "col-not-found"}
	offsets, err = tableInfo.OffsetsByNames(names)
	require.ErrorIs(t, err, errors.ErrDispatcherFailed)
	require.ErrorContains(t, err, "columns not found")
	require.Nil(t, offsets)

	names = []string{"Col1", "COL2", "CoL3"}
	offsets, err = tableInfo.OffsetsByNames(names)
	require.NoError(t, err)
	require.Equal(t, []int{1, 0, 2}, offsets)

	names = []string{"Col4"}
	offsets, err = tableInfo.OffsetsByNames(names)
	require.ErrorIs(t, err, errors.ErrDispatcherFailed)
	require.ErrorContains(t, err, "found virtual generated columns")
	require.Nil(t, offsets)
}

func TestHandleKey(t *testing.T) {
	tableInfo := &model.TableInfo{
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), Offset: 0},
			{ID: 2, Name: ast.NewCIStr("name"), Offset: 1},
		},
		Indices: []*model.IndexInfo{
			{
				ID: 1,
				Columns: []*model.IndexColumn{
					{Name: ast.NewCIStr("id"), Offset: 0},
					{Name: ast.NewCIStr("name"), Offset: 1},
				},
				Primary: true,
			},
		},
		IsCommonHandle: true,
	}
	columnSchema := newColumnSchema(tableInfo, Digest{})
	for _, colId := range columnSchema.HandleColID {
		_, ok := columnSchema.HandleKeyIDs[colId]
		require.True(t, ok)
	}
	require.Equal(t, len(columnSchema.HandleColID), len(columnSchema.HandleKeyIDs))
}

func TestGetOrSetColumnSchema_SharedSchema(t *testing.T) {
	// Create two tables with the same schema
	// Table 1: CREATE TABLE test1 (id INT PRIMARY KEY, name VARCHAR(255), age INT)

	// Create field types for table1
	idFieldType1 := types.NewFieldType(mysql.TypeLong)
	idFieldType1.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	idFieldType1.SetFlen(11)

	nameFieldType1 := types.NewFieldType(mysql.TypeVarchar)
	nameFieldType1.AddFlag(mysql.NotNullFlag)
	nameFieldType1.SetFlen(255)
	nameFieldType1.SetCharset("utf8mb4")
	nameFieldType1.SetCollate("utf8mb4_bin")

	ageFieldType1 := types.NewFieldType(mysql.TypeLong)
	ageFieldType1.AddFlag(mysql.NotNullFlag)
	ageFieldType1.SetFlen(11)

	tableInfo1 := &model.TableInfo{
		ID:             1,
		Name:           ast.NewCIStr("test1"),
		PKIsHandle:     true,
		IsCommonHandle: false,
		UpdateTS:       1234567890,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				Offset:    0,
				FieldType: *idFieldType1,
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("name"),
				Offset:    1,
				FieldType: *nameFieldType1,
			},
			{
				ID:        3,
				Name:      ast.NewCIStr("age"),
				Offset:    2,
				FieldType: *ageFieldType1,
			},
		},
		Indices: []*model.IndexInfo{
			{
				ID:      1,
				Name:    ast.NewCIStr("PRIMARY"),
				Primary: true,
				Unique:  true,
				Columns: []*model.IndexColumn{
					{
						Name:   ast.NewCIStr("id"),
						Offset: 0,
					},
				},
			},
		},
	}

	// Table 2: CREATE TABLE test2 (id INT PRIMARY KEY, name VARCHAR(255), age INT)
	// Same schema as table1, but different table name and ID

	// Create field types for table2 (same as table1)
	idFieldType2 := types.NewFieldType(mysql.TypeLong)
	idFieldType2.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	idFieldType2.SetFlen(11)

	nameFieldType2 := types.NewFieldType(mysql.TypeVarchar)
	nameFieldType2.AddFlag(mysql.NotNullFlag)
	nameFieldType2.SetFlen(255)
	nameFieldType2.SetCharset("utf8mb4")
	nameFieldType2.SetCollate("utf8mb4_bin")

	ageFieldType2 := types.NewFieldType(mysql.TypeLong)
	ageFieldType2.AddFlag(mysql.NotNullFlag)
	ageFieldType2.SetFlen(11)

	tableInfo2 := &model.TableInfo{
		ID:             2,
		Name:           ast.NewCIStr("test2"),
		PKIsHandle:     true,
		IsCommonHandle: false,
		UpdateTS:       1234567890,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				Offset:    0,
				FieldType: *idFieldType2,
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("name"),
				Offset:    1,
				FieldType: *nameFieldType2,
			},
			{
				ID:        3,
				Name:      ast.NewCIStr("age"),
				Offset:    2,
				FieldType: *ageFieldType2,
			},
		},
		Indices: []*model.IndexInfo{
			{
				ID:      1,
				Name:    ast.NewCIStr("PRIMARY"),
				Primary: true,
				Unique:  true,
				Columns: []*model.IndexColumn{
					{
						Name:   ast.NewCIStr("id"),
						Offset: 0,
					},
				},
			},
		},
	}

	storage := &SharedColumnSchemaStorage{
		m: make(map[Digest][]ColumnSchemaWithCount),
	}

	// Get column schema for both tables
	columnSchema1 := storage.GetOrSetColumnSchema(tableInfo1)
	columnSchema2 := storage.GetOrSetColumnSchema(tableInfo2)

	// Verify that both tables share the same columnSchema object
	require.Same(t, columnSchema1, columnSchema2, "Tables with same schema should share the same columnSchema object")

	// Verify that the digest is the same
	require.Equal(t, columnSchema1.Digest, columnSchema2.Digest, "Digest should be the same for tables with same schema")

	// Verify that the column information is correct
	require.Equal(t, 3, len(columnSchema1.Columns), "Should have 3 columns")
	require.Equal(t, "id", columnSchema1.Columns[0].Name.O, "First column should be 'id'")
	require.Equal(t, "name", columnSchema1.Columns[1].Name.O, "Second column should be 'name'")
	require.Equal(t, "age", columnSchema1.Columns[2].Name.O, "Third column should be 'age'")

	// Verify that the index information is correct
	require.Equal(t, 1, len(columnSchema1.Indices), "Should have 1 index")
	require.Equal(t, "PRIMARY", columnSchema1.Indices[0].Name.O, "Index should be PRIMARY")

	// Verify that the handle key information is correct
	require.Equal(t, 1, len(columnSchema1.HandleKeyIDs), "Should have 1 handle key")
	_, exists := columnSchema1.HandleKeyIDs[1] // column ID for 'id'
	require.True(t, exists, "Column 'id' should be a handle key")

	// Test with a different schema to ensure it creates a new columnSchema
	// Table 3: CREATE TABLE test3 (id INT, name VARCHAR(255)) - different schema

	// Create field types for table3 (different schema - no primary key)
	idFieldType3 := types.NewFieldType(mysql.TypeLong)
	idFieldType3.AddFlag(mysql.NotNullFlag)
	idFieldType3.SetFlen(11)

	nameFieldType3 := types.NewFieldType(mysql.TypeVarchar)
	nameFieldType3.AddFlag(mysql.NotNullFlag)
	nameFieldType3.SetFlen(255)
	nameFieldType3.SetCharset("utf8mb4")
	nameFieldType3.SetCollate("utf8mb4_bin")

	tableInfo3 := &model.TableInfo{
		ID:             3,
		Name:           ast.NewCIStr("test3"),
		PKIsHandle:     false,
		IsCommonHandle: false,
		UpdateTS:       1234567890,
		Columns: []*model.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				Offset:    0,
				FieldType: *idFieldType3,
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("name"),
				Offset:    1,
				FieldType: *nameFieldType3,
			},
		},
		Indices: []*model.IndexInfo{},
	}

	columnSchema3 := storage.GetOrSetColumnSchema(tableInfo3)

	// Verify that different schema creates a different columnSchema object
	require.NotSame(t, columnSchema1, columnSchema3, "Tables with different schema should have different columnSchema objects")
	require.NotEqual(t, columnSchema1.Digest, columnSchema3.Digest, "Digest should be different for tables with different schema")
}

func TestGetOrSetColumnSchema_DifferentHandleFlags(t *testing.T) {
	storage := &SharedColumnSchemaStorage{
		m: make(map[Digest][]ColumnSchemaWithCount),
	}

	idCol := newColumnInfo(1, "id", mysql.TypeVarchar, mysql.PriKeyFlag|mysql.NotNullFlag)
	idCol.Offset = 0
	idCol.FieldType.SetFlen(255)
	idCol.FieldType.SetCharset("utf8mb4")
	idCol.FieldType.SetCollate("utf8mb4_bin")

	indices := []*model.IndexInfo{
		{
			ID:      1,
			Name:    ast.NewCIStr("PRIMARY"),
			Primary: true,
			Unique:  true,
			State:   model.StatePublic,
			Columns: []*model.IndexColumn{
				{
					Name:   ast.NewCIStr("id"),
					Offset: 0,
				},
			},
		},
	}

	commonHandleTable := &model.TableInfo{
		ID:             1,
		Name:           ast.NewCIStr("t1"),
		PKIsHandle:     false,
		IsCommonHandle: true,
		Columns:        []*model.ColumnInfo{idCol},
		Indices:        indices,
	}

	nonCommonHandleTable := &model.TableInfo{
		ID:             2,
		Name:           ast.NewCIStr("t2"),
		PKIsHandle:     false,
		IsCommonHandle: false,
		Columns:        []*model.ColumnInfo{idCol},
		Indices:        indices,
	}

	commonSchema := storage.GetOrSetColumnSchema(commonHandleTable)
	nonCommonSchema := storage.GetOrSetColumnSchema(nonCommonHandleTable)

	require.NotSame(t, commonSchema, nonCommonSchema, "Tables with different handle flags should not share columnSchema")
	require.NotEqual(t, commonSchema.Digest, nonCommonSchema.Digest, "Digest should differ when handle flags differ")
	require.True(t, commonSchema.IsCommonHandle)
	require.False(t, nonCommonSchema.IsCommonHandle)
}

func TestGetOrSetColumnSchema_DifferentIndexState(t *testing.T) {
	storage := &SharedColumnSchemaStorage{
		m: make(map[Digest][]ColumnSchemaWithCount),
	}

	idCol := newColumnInfo(1, "id", mysql.TypeLong, mysql.PriKeyFlag|mysql.NotNullFlag)
	idCol.Offset = 0

	buildTable := func(indexState model.SchemaState) *model.TableInfo {
		return &model.TableInfo{
			ID:         1,
			Name:       ast.NewCIStr("t"),
			PKIsHandle: true,
			Columns:    []*model.ColumnInfo{idCol},
			Indices: []*model.IndexInfo{
				{
					ID:      1,
					Name:    ast.NewCIStr("PRIMARY"),
					Primary: true,
					Unique:  true,
					State:   indexState,
					Columns: []*model.IndexColumn{
						{
							Name:   ast.NewCIStr("id"),
							Offset: 0,
						},
					},
				},
			},
		}
	}

	publicSchema := storage.GetOrSetColumnSchema(buildTable(model.StatePublic))
	writeOnlySchema := storage.GetOrSetColumnSchema(buildTable(model.StateWriteOnly))

	require.NotSame(t, publicSchema, writeOnlySchema, "Tables with different index state should not share columnSchema")
	require.NotEqual(t, publicSchema.Digest, writeOnlySchema.Digest, "Digest should differ when index state differs")
}

func TestUniqueIndexMustBePublic(t *testing.T) {
	col := newColumnInfo(1, "a", mysql.TypeLong, mysql.NotNullFlag)
	idx := newIndexInfo("uk", []*model.IndexColumn{{Name: col.Name, Offset: 0}}, false, true)
	for _, state := range []model.SchemaState{model.StateDeleteOnly, model.StateWriteOnly, model.StateWriteReorganization} {
		idx.State = state
		info := WrapTableInfo("test", (&model.TableInfo{
			Columns: []*model.ColumnInfo{col},
			Indices: []*model.IndexInfo{idx},
		}).Clone())
		require.False(t, info.IsEligible(false))
		require.True(t, info.IsEligible(true))
		require.Empty(t, info.GetPrimaryKeyColumnNames())
		require.Empty(t, info.GetOrderedHandleKeyColumnIDs())
	}
}

func TestUnmarshalRechecksNonPublicPrimaryKey(t *testing.T) {
	x := newColumnInfo(1, "x", mysql.TypeLong, mysql.NotNullFlag|mysql.PriKeyFlag)
	idx := newIndexInfo("PRIMARY", []*model.IndexColumn{{Name: x.Name, Offset: 0}}, true, true)
	idx.State = model.StateWriteReorganization
	schema := NewColumnSchema4Decoder(&model.TableInfo{
		Columns: []*model.ColumnInfo{x},
		Indices: []*model.IndexInfo{idx},
	})
	// Simulate an older sender selecting the unfinished nonclustered primary key.
	schema.PKIndex = []int64{x.ID}
	schema.IndexColumns = [][]int64{{x.ID}}
	schema.HandleKeyIDs[x.ID] = struct{}{}
	schema.HandleKeyIDList = []int64{x.ID}
	data, err := schema.Marshal()
	require.NoError(t, err)
	restored, err := unmarshalJsonToColumnSchema(data)
	require.NoError(t, err)
	defer GetSharedColumnSchemaStorage().tryReleaseColumnSchema(restored)
	require.Empty(t, restored.PKIndex)
	require.Empty(t, restored.HandleKeyIDs)
	require.Empty(t, restored.HandleKeyIDList)
	require.Empty(t, restored.IndexColumns)
}

func TestUnmarshalRechecksImplicitHandle(t *testing.T) {
	x := newColumnInfo(1, "x", mysql.TypeLong, mysql.NotNullFlag)
	idx := newIndexInfo("uk", []*model.IndexColumn{{Name: x.Name, Offset: 0}}, false, true)
	idx.ConditionExprString = "x > 0"
	schema := NewColumnSchema4Decoder(&model.TableInfo{
		Columns: []*model.ColumnInfo{x},
		Indices: []*model.IndexInfo{idx},
	})
	// Older senders selected the partial index as a row handle.
	schema.HandleKeyIDs[x.ID] = struct{}{}
	schema.HandleKeyIDList = []int64{x.ID}
	data, err := schema.Marshal()
	require.NoError(t, err)
	restored, err := unmarshalJsonToColumnSchema(data)
	require.NoError(t, err)
	defer GetSharedColumnSchemaStorage().tryReleaseColumnSchema(restored)
	require.Empty(t, restored.HandleKeyIDs)
	require.Empty(t, restored.HandleKeyIDList)
	require.Equal(t, schema.IndexColumns, restored.IndexColumns)
}

func TestSharedColumnSchemaPartialIndex(t *testing.T) {
	storage := &SharedColumnSchemaStorage{m: make(map[Digest][]ColumnSchemaWithCount)}
	x := newColumnInfo(1, "x", mysql.TypeLong, 0)
	active := newColumnInfo(2, "is_active", mysql.TypeLong, 0)
	active.Offset = 1
	idx := newIndexInfo("uk", []*model.IndexColumn{{Name: x.Name, Offset: 0}}, false, true)
	idx.ConditionExprString = "is_active = 1"
	idx.AffectColumn = []*model.IndexColumn{{Name: active.Name, Offset: 1}}
	table := &model.TableInfo{Columns: []*model.ColumnInfo{x, active}, Indices: []*model.IndexInfo{idx}}
	schema := storage.GetOrSetColumnSchema(table)
	require.Same(t, schema, storage.GetOrSetColumnSchema(table.Clone()))

	differentCondition := table.Clone()
	differentCondition.Indices[0].ConditionExprString = "is_active = 0"
	differentDependency := table.Clone()
	differentDependency.Indices[0].AffectColumn[0] = &model.IndexColumn{Name: x.Name, Offset: 0}
	for _, other := range []*model.TableInfo{differentCondition, differentDependency} {
		require.False(t, schema.SameWithTableInfo(other))
		require.NotEqual(t, schema.Digest, storage.GetOrSetColumnSchema(other).Digest)
	}
}

func TestGetOrSetColumnSchema_DifferentIndexColumnLength(t *testing.T) {
	storage := &SharedColumnSchemaStorage{
		m: make(map[Digest][]ColumnSchemaWithCount),
	}

	idCol := newColumnInfo(1, "id", mysql.TypeVarchar, mysql.PriKeyFlag|mysql.NotNullFlag)
	idCol.Offset = 0
	idCol.FieldType.SetFlen(255)
	idCol.FieldType.SetCharset("utf8mb4")
	idCol.FieldType.SetCollate("utf8mb4_bin")

	buildTable := func(indexLength int) *model.TableInfo {
		return &model.TableInfo{
			ID:             1,
			Name:           ast.NewCIStr("t"),
			PKIsHandle:     false,
			IsCommonHandle: true,
			Columns:        []*model.ColumnInfo{idCol},
			Indices: []*model.IndexInfo{
				{
					ID:      1,
					Name:    ast.NewCIStr("PRIMARY"),
					Primary: true,
					Unique:  true,
					State:   model.StatePublic,
					Columns: []*model.IndexColumn{
						{
							Name:   ast.NewCIStr("id"),
							Offset: 0,
							Length: indexLength,
						},
					},
				},
			},
		}
	}

	// Prefix length affects PrimaryPrefixColumnIDs and handle decode path.
	fullLengthSchema := storage.GetOrSetColumnSchema(buildTable(types.UnspecifiedLength))
	prefixLengthSchema := storage.GetOrSetColumnSchema(buildTable(10))

	require.NotSame(t, fullLengthSchema, prefixLengthSchema,
		"Tables with different index column length should not share columnSchema")
	require.NotEqual(t, fullLengthSchema.Digest, prefixLengthSchema.Digest,
		"Digest should differ when index column length differs")
}

func TestSharedColumnSchemaSRID(t *testing.T) {
	buildTable := func(hasSRID bool, srid uint32) *model.TableInfo {
		col := newColumnInfo(1, "g", mysql.TypeGeometry, 0)
		col.HasSRID, col.SRID = hasSRID, srid
		return &model.TableInfo{Columns: []*model.ColumnInfo{col}}
	}
	storage := &SharedColumnSchemaStorage{m: make(map[Digest][]ColumnSchemaWithCount)}
	tables := []*model.TableInfo{
		buildTable(false, 0),
		buildTable(true, 0),
		buildTable(true, 4326),
	}
	for i, table := range tables {
		schema := storage.GetOrSetColumnSchema(table)
		require.Same(t, schema, storage.GetOrSetColumnSchema(table.Clone()))
		for _, other := range tables[:i] {
			// Check equality independently of the digest used for lookup.
			require.False(t, schema.SameWithTableInfo(other))
			require.NotEqual(t, schema.Digest, hashTableInfo(other))
		}

		data, err := newTableInfo("test", "t", 1, false, schema, table).Marshal()
		require.NoError(t, err)
		decoded, err := UnmarshalJSONToTableInfo(data)
		require.NoError(t, err)
		col := decoded.GetColumns()[0]
		require.Equal(t, table.Columns[0].HasSRID, col.HasSRID)
		require.Equal(t, table.Columns[0].SRID, col.SRID)
	}
}

func TestGetOrSetColumnSchema_SameColumnsAndIndices_ChecksAdditionalColumnAttrs(t *testing.T) {
	tests := []struct {
		name             string
		mutate           func(col *model.ColumnInfo) error
		expectDigestSame bool
	}{
		{
			name: "origin default value",
			mutate: func(col *model.ColumnInfo) error {
				return col.SetOriginDefaultValue(int64(2))
			},
			expectDigestSame: true,
		},
		{
			name: "default is expr",
			mutate: func(col *model.ColumnInfo) error {
				col.DefaultIsExpr = true
				return nil
			},
			expectDigestSame: false,
		},
		{
			name: "generated stored",
			mutate: func(col *model.ColumnInfo) error {
				col.GeneratedStored = true
				return nil
			},
			expectDigestSame: false,
		},
		{
			name: "hidden column",
			mutate: func(col *model.ColumnInfo) error {
				col.Hidden = true
				return nil
			},
			expectDigestSame: false,
		},
		{
			name: "generated expr string",
			mutate: func(col *model.ColumnInfo) error {
				col.GeneratedExprString = "id + 2"
				return nil
			},
			expectDigestSame: true,
		},
		{
			name: "column info version",
			mutate: func(col *model.ColumnInfo) error {
				col.Version = model.ColumnInfoVersion0
				return nil
			},
			expectDigestSame: false,
		},
	}

	newStorage := func() *SharedColumnSchemaStorage {
		return &SharedColumnSchemaStorage{m: make(map[Digest][]ColumnSchemaWithCount)}
	}

	buildTable := func(idCol, otherCol *model.ColumnInfo) *model.TableInfo {
		return &model.TableInfo{
			ID:         1,
			Name:       ast.NewCIStr("t"),
			PKIsHandle: true,
			Columns: []*model.ColumnInfo{
				idCol,
				otherCol,
			},
			Indices: []*model.IndexInfo{
				{
					ID:      1,
					Name:    ast.NewCIStr("PRIMARY"),
					Primary: true,
					Unique:  true,
					State:   model.StatePublic,
					Columns: []*model.IndexColumn{
						{
							Name:   ast.NewCIStr("id"),
							Offset: 0,
						},
					},
				},
			},
		}
	}

	buildBaseTable := func() (*model.TableInfo, error) {
		idCol := newColumnInfo(1, "id", mysql.TypeLong, mysql.PriKeyFlag|mysql.NotNullFlag)
		idCol.Offset = 0
		otherCol := newColumnInfo(2, "c", mysql.TypeLong, mysql.NotNullFlag|mysql.GeneratedColumnFlag)
		otherCol.Offset = 1
		if err := otherCol.SetDefaultValue(int64(1)); err != nil {
			return nil, err
		}
		if err := otherCol.SetOriginDefaultValue(int64(1)); err != nil {
			return nil, err
		}
		otherCol.DefaultIsExpr = false
		otherCol.GeneratedExprString = "id + 1"
		otherCol.GeneratedStored = false
		otherCol.Hidden = false
		otherCol.Version = model.CurrLatestColumnInfoVersion
		return buildTable(idCol, otherCol), nil
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storage := newStorage()

			baseTable, err := buildBaseTable()
			require.NoError(t, err)
			baseSchema := storage.GetOrSetColumnSchema(baseTable)

			variantTable, err := buildBaseTable()
			require.NoError(t, err)
			err = tt.mutate(variantTable.Columns[1])
			require.NoError(t, err)
			variantSchema := storage.GetOrSetColumnSchema(variantTable)

			if tt.expectDigestSame {
				require.Equal(t, baseSchema.Digest, variantSchema.Digest)
				require.NotSame(t, baseSchema, variantSchema)
				require.Len(t, storage.m[baseSchema.Digest], 2)
			} else {
				require.NotEqual(t, baseSchema.Digest, variantSchema.Digest)
				require.NotSame(t, baseSchema, variantSchema)
				require.Len(t, storage.m[baseSchema.Digest], 1)
				require.Len(t, storage.m[variantSchema.Digest], 1)
			}
		})
	}
}

func TestIsEligible(t *testing.T) {
	t.Parallel()

	// 1. Table with PK
	tiWithPK := WrapTableInfo("test", &model.TableInfo{
		Name: ast.NewCIStr("t1"),
		Columns: []*model.ColumnInfo{
			newColumnInfo(1, "id", mysql.TypeLong, mysql.PriKeyFlag),
		},
		PKIsHandle: true,
	})

	// 2. Table with UK on not-null column
	tiWithUK := WrapTableInfo("test", &model.TableInfo{
		Name: ast.NewCIStr("t2"),
		Columns: []*model.ColumnInfo{
			newColumnInfo(1, "id", mysql.TypeLong, mysql.NotNullFlag),
		},
		Indices: []*model.IndexInfo{
			newIndexInfo("uk_id", []*model.IndexColumn{{Name: ast.NewCIStr("id"), Offset: 0}}, false, true),
		},
	})

	// 3. Table with UK on nullable column (ineligible)
	tiWithNullableUK := WrapTableInfo("test", &model.TableInfo{
		Name: ast.NewCIStr("t3"),
		Columns: []*model.ColumnInfo{
			newColumnInfo(1, "id", mysql.TypeLong, 0),
		},
		Indices: []*model.IndexInfo{
			newIndexInfo("uk_id", []*model.IndexColumn{{Name: ast.NewCIStr("id"), Offset: 0}}, false, true),
		},
	})

	// 4. Table with no PK or UK (ineligible)
	tiNoKey := WrapTableInfo("test", &model.TableInfo{
		Name: ast.NewCIStr("t4"),
		Columns: []*model.ColumnInfo{
			newColumnInfo(1, "id", mysql.TypeLong, 0),
		},
	})

	// 5. View (eligible)
	tiView := WrapTableInfo("test", &model.TableInfo{
		Name: ast.NewCIStr("v1"),
	})
	tiView.View = &model.ViewInfo{}

	// 6. Sequence (ineligible)
	tiSeq := WrapTableInfo("test", &model.TableInfo{
		Name: ast.NewCIStr("s1"),
	})
	tiSeq.Sequence = &model.SequenceInfo{}

	require.True(t, tiWithPK.IsEligible(false))
	require.True(t, tiWithUK.IsEligible(false))
	require.False(t, tiWithNullableUK.IsEligible(false))
	require.False(t, tiNoKey.IsEligible(false))
	require.True(t, tiView.IsEligible(false))
	require.False(t, tiSeq.IsEligible(false))

	// test with forceReplicate = true
	require.True(t, tiWithPK.IsEligible(true))
	require.True(t, tiWithUK.IsEligible(true))
	require.True(t, tiWithNullableUK.IsEligible(true))
	require.True(t, tiNoKey.IsEligible(true))
	require.True(t, tiView.IsEligible(true))
	require.False(t, tiSeq.IsEligible(true), "Sequence should always be ineligible")
}
