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

package columnselector

import (
	"testing"

	"github.com/pingcap/ticdc/downstreamadapter/sink/eventrouter"
	commonType "github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestNewColumnSelector(t *testing.T) {
	// the column selector is not set
	replicaConfig := config.GetDefaultReplicaConfig()
	selectors, err := New(replicaConfig.Sink, false)
	require.NoError(t, err)
	require.NotNil(t, selectors)
	require.Len(t, selectors.selectors, 0)

	replicaConfig.Sink.ColumnSelectors = []*config.ColumnSelector{
		{
			Matcher: []string{"test.*"},
			Columns: []string{"a", "b"},
		},
		{
			Matcher: []string{"test1.*"},
			Columns: []string{"*", "!a"},
		},
		{
			Matcher: []string{"test2.*"},
			Columns: []string{"co*", "!col2"},
		},
		{
			Matcher: []string{"test3.*"},
			Columns: []string{"co?1"},
		},
	}
	selectors, err = New(replicaConfig.Sink, false)
	require.NoError(t, err)
	require.Len(t, selectors.selectors, 4)
}

func TestColumnSelectorCaseSensitive(t *testing.T) {
	sinkConfig := &config.SinkConfig{
		ColumnSelectors: []*config.ColumnSelector{{
			Matcher: []string{"Sales.Orders"},
			Columns: []string{"*", "!payload"},
		}},
	}
	payload := &model.ColumnInfo{Name: ast.NewCIStr("payload")}
	id := &model.ColumnInfo{Name: ast.NewCIStr("id")}
	for _, caseSensitive := range []bool{false, true} {
		selectors, err := New(sinkConfig, caseSensitive)
		require.NoError(t, err)
		require.False(t, selectors.Get("Sales", "Orders").Select(payload))
		for _, table := range [][2]string{{"sales", "Orders"}, {"Sales", "orders"}} {
			selector := selectors.Get(table[0], table[1])
			require.Equal(t, caseSensitive, selector.Select(payload))
			require.True(t, selector.Select(id))
		}
	}
}

func TestColumnSelectorGetSelector(t *testing.T) {
	replicaConfig := config.GetDefaultReplicaConfig()
	replicaConfig.Sink.ColumnSelectors = []*config.ColumnSelector{
		{
			Matcher: []string{"test.*"},
			Columns: []string{"a", "b"},
		},
		{
			Matcher: []string{"test1.*"},
			Columns: []string{"*", "!a"},
		},
		{
			Matcher: []string{"test2.*"},
			Columns: []string{"co*", "!col2"},
		},
		{
			Matcher: []string{"test3.*"},
			Columns: []string{"co?1"},
		},
	}
	selectors, err := New(replicaConfig.Sink, false)
	require.NoError(t, err)

	{
		selector := selectors.Get("test", "t1")
		columns := []*model.ColumnInfo{
			{
				Name: ast.NewCIStr("a"),
			},
			{
				Name: ast.NewCIStr("b"),
			},
			{
				Name: ast.NewCIStr("c"),
			},
		}
		for _, col := range columns {
			if col.Name.O != "c" {
				require.True(t, selector.Select(col))
			} else {
				require.False(t, selector.Select(col))
			}
		}
	}

	{
		selector := selectors.Get("test1", "aaa")
		columns := []*model.ColumnInfo{
			{
				Name: ast.NewCIStr("a"),
			},
			{
				Name: ast.NewCIStr("b"),
			},
			{
				Name: ast.NewCIStr("c"),
			},
		}
		for _, col := range columns {
			if col.Name.O != "a" {
				require.True(t, selector.Select(col))
			} else {
				require.False(t, selector.Select(col))
			}
		}
	}

	{
		selector := selectors.Get("test2", "t2")
		columns := []*model.ColumnInfo{
			{
				Name: ast.NewCIStr("a"),
			},
			{
				Name: ast.NewCIStr("col2"),
			},
			{
				Name: ast.NewCIStr("col1"),
			},
		}
		for _, col := range columns {
			if col.Name.O == "col1" {
				require.True(t, selector.Select(col))
			} else {
				require.False(t, selector.Select(col))
			}
		}
	}

	{
		selector := selectors.Get("test3", "t3")
		columns := []*model.ColumnInfo{
			{
				Name: ast.NewCIStr("a"),
			},
			{
				Name: ast.NewCIStr("col2"),
			},
			{
				Name: ast.NewCIStr("col1"),
			},
		}
		for _, col := range columns {
			if col.Name.O == "col1" {
				require.True(t, selector.Select(col))
			} else {
				require.False(t, selector.Select(col))
			}
		}
	}

	{
		selector := selectors.Get("test4", "t4")
		columns := []*model.ColumnInfo{
			{
				Name: ast.NewCIStr("a"),
			},
			{
				Name: ast.NewCIStr("col2"),
			},
			{
				Name: ast.NewCIStr("col1"),
			},
		}
		for _, col := range columns {
			require.True(t, selector.Select(col))
		}
	}
}

func TestVerifyTablesUsesFirstMatchingSelector(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name             string
		firstColumns     []string
		fallbackColumns  []string
		partitionColumns []string
		tables           []string
		wantError        string
	}{
		{
			name:            "later rule filters primary key",
			firstColumns:    []string{"id", "payload"},
			fallbackColumns: []string{"payload"},
			tables:          []string{"t"},
		},
		{
			name:             "later rule filters partition column",
			firstColumns:     []string{"id", "payload"},
			fallbackColumns:  []string{"id"},
			partitionColumns: []string{"payload"},
			tables:           []string{"t"},
		},
		{
			name:            "first rule filters primary key",
			firstColumns:    []string{"payload"},
			fallbackColumns: []string{"id", "payload"},
			tables:          []string{"t"},
			wantError:       "no primary key columns or unique key columns obtained after filter out",
		},
		{
			name:             "first rule filters partition column",
			firstColumns:     []string{"id"},
			fallbackColumns:  []string{"id", "payload"},
			partitionColumns: []string{"payload"},
			tables:           []string{"t"},
			wantError:        "the filtered out column is used in the column dispatcher",
		},
		{
			name:            "next table uses fallback rule",
			firstColumns:    []string{"id", "payload"},
			fallbackColumns: []string{"payload"},
			tables:          []string{"t", "t2"},
			wantError:       "test.t2",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sinkConfig := &config.SinkConfig{
				ColumnSelectors: []*config.ColumnSelector{
					{Matcher: []string{"test.t"}, Columns: tc.firstColumns},
					{Matcher: []string{"test.*"}, Columns: tc.fallbackColumns},
				},
			}
			selectors, err := New(sinkConfig, false)
			require.NoError(t, err)

			var router *eventrouter.EventRouter
			if len(tc.partitionColumns) > 0 {
				sinkConfig.DispatchRules = []*config.DispatchRule{{
					Matcher:       []string{"test.*"},
					PartitionRule: "columns",
					Columns:       tc.partitionColumns,
				}}
				router, err = eventrouter.NewEventRouter(sinkConfig, false, "topic", false, false)
				require.NoError(t, err)
			}

			tables := make([]*commonType.TableInfo, 0, len(tc.tables))
			for _, name := range tc.tables {
				tables = append(tables, commonType.WrapTableInfo("test", &model.TableInfo{
					Name:       ast.NewCIStr(name),
					PKIsHandle: true,
					Columns: []*model.ColumnInfo{
						newColumnInfoForSelectorTest(1, "id", mysql.PriKeyFlag|mysql.NotNullFlag),
						newColumnInfoForSelectorTest(2, "payload", 0),
					},
				}))
			}

			err = selectors.VerifyTables(tables, router)
			if tc.wantError == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.True(t, errors.ErrColumnSelectorFailed.Equal(err))
				require.ErrorContains(t, err, tc.wantError)
			}
		})
	}
}

func TestVerifyTablesRequiresFullUniqueKey(t *testing.T) {
	t.Parallel()

	replicaConfig := config.GetDefaultReplicaConfig()
	replicaConfig.Sink.ColumnSelectors = []*config.ColumnSelector{
		{
			Matcher: []string{"test.t"},
			Columns: []string{"a"},
		},
	}
	selectors, err := New(replicaConfig.Sink, false)
	require.NoError(t, err)

	tableInfo := commonType.WrapTableInfo("test", &model.TableInfo{
		Name: ast.NewCIStr("t"),
		Columns: []*model.ColumnInfo{
			newColumnInfoForSelectorTest(1, "a", mysql.NotNullFlag),
			newColumnInfoForSelectorTest(2, "b", mysql.NotNullFlag),
		},
		Indices: []*model.IndexInfo{
			{
				Name: ast.NewCIStr("uk_ab"),
				Columns: []*model.IndexColumn{
					{Name: ast.NewCIStr("a"), Offset: 0},
					{Name: ast.NewCIStr("b"), Offset: 1},
				},
				Unique: true,
				State:  model.StatePublic,
			},
		},
	})

	err = selectors.VerifyTables([]*commonType.TableInfo{tableInfo}, nil)
	require.Error(t, err)
	require.True(t, errors.ErrColumnSelectorFailed.Equal(err))

	replicaConfig.Sink.ColumnSelectors[0].Columns = []string{"a", "b"}
	selectors, err = New(replicaConfig.Sink, false)
	require.NoError(t, err)
	require.NoError(t, selectors.VerifyTables([]*commonType.TableInfo{tableInfo}, nil))
}

func TestVerifyTablesWithVirtualColumnInUniqueKey(t *testing.T) {
	t.Parallel()

	newVirtualColumn := func(id int64, name, expr string, dependences ...string) *model.ColumnInfo {
		col := newColumnInfoForSelectorTest(id, name, mysql.NotNullFlag)
		col.GeneratedExprString = expr
		col.Dependences = make(map[string]struct{}, len(dependences))
		for _, dependence := range dependences {
			col.Dependences[dependence] = struct{}{}
		}
		return col
	}
	hidden := newVirtualColumn(4, "_V$_uk_0", "lower(`name`)", "name")
	hidden.Hidden = true
	stored := newVirtualColumn(4, "v", "lower(`name`)", "name")
	stored.GeneratedStored = true
	storedInput := newVirtualColumn(5, "s", "lower(`name`)", "name")
	storedInput.GeneratedStored = true

	for _, tc := range []struct {
		name      string
		noPK      bool
		generated []*model.ColumnInfo
		columns   []string
		wantError bool
	}{
		{
			name:      "expression index without its base column",
			generated: []*model.ColumnInfo{hidden},
			columns:   []string{"*", "!id", "!name"},
			wantError: true,
		},
		{
			name:      "expression index with its base column",
			generated: []*model.ColumnInfo{hidden},
			columns:   []string{"*", "!id"},
		},
		{
			name:      "expression index with the primary key",
			generated: []*model.ColumnInfo{hidden},
			columns:   []string{"id", "payload"},
		},
		{
			name:      "virtual column without its base column",
			generated: []*model.ColumnInfo{newVirtualColumn(4, "v", "lower(`name`)", "name")},
			columns:   []string{"v", "payload"},
			wantError: true,
		},
		{
			name:      "virtual column without its base column or a primary key",
			noPK:      true,
			generated: []*model.ColumnInfo{newVirtualColumn(4, "v", "lower(`name`)", "name")},
			columns:   []string{"*", "!name"},
			wantError: true,
		},
		{
			name:      "virtual column with its base column and no primary key",
			noPK:      true,
			generated: []*model.ColumnInfo{newVirtualColumn(4, "v", "lower(`name`)", "name")},
			columns:   []string{"*"},
		},
		{
			name: "virtual column on a virtual column without its base column",
			generated: []*model.ColumnInfo{
				newVirtualColumn(5, "w", "lower(`name`)", "name"),
				newVirtualColumn(4, "v", "trim(`w`)", "w"),
			},
			columns:   []string{"*", "!id", "!name"},
			wantError: true,
		},
		{
			name: "virtual column on a filtered virtual column with its base column",
			generated: []*model.ColumnInfo{
				newVirtualColumn(5, "w", "lower(`name`)", "name"),
				newVirtualColumn(4, "v", "trim(`w`)", "w"),
			},
			columns: []string{"*", "!id", "!w"},
		},
		{
			name: "virtual column on a filtered stored column with its base column",
			generated: []*model.ColumnInfo{
				storedInput,
				newVirtualColumn(4, "v", "trim(`s`)", "s"),
			},
			columns: []string{"*", "!id", "!s"},
		},
		{
			name: "virtual column on a filtered stored column without its base column",
			generated: []*model.ColumnInfo{
				storedInput,
				newVirtualColumn(4, "v", "trim(`s`)", "s"),
			},
			columns:   []string{"*", "!id", "!name", "!s"},
			wantError: true,
		},
		{
			name:      "stored column without its base column",
			generated: []*model.ColumnInfo{stored},
			columns:   []string{"v", "payload"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selectors, err := New(&config.SinkConfig{
				ColumnSelectors: []*config.ColumnSelector{{
					Matcher: []string{"test.t"},
					Columns: tc.columns,
				}},
			}, false)
			require.NoError(t, err)

			idFlag := mysql.NotNullFlag
			if !tc.noPK {
				idFlag |= mysql.PriKeyFlag
			}
			columns := append([]*model.ColumnInfo{
				newColumnInfoForSelectorTest(1, "id", idFlag),
				newColumnInfoForSelectorTest(2, "name", mysql.NotNullFlag),
				newColumnInfoForSelectorTest(3, "payload", mysql.NotNullFlag),
			}, tc.generated...)
			tableInfo := commonType.WrapTableInfo("test", &model.TableInfo{
				Name:       ast.NewCIStr("t"),
				PKIsHandle: !tc.noPK,
				Columns:    columns,
				Indices: []*model.IndexInfo{{
					Name: ast.NewCIStr("uk"),
					Columns: []*model.IndexColumn{
						{Name: columns[len(columns)-1].Name, Offset: len(columns) - 1},
					},
					Unique: true,
					State:  model.StatePublic,
				}},
			})

			err = selectors.VerifyTables([]*commonType.TableInfo{tableInfo}, nil)
			if tc.wantError {
				require.True(t, errors.ErrColumnSelectorFailed.Equal(err), "got %v", err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func newColumnInfoForSelectorTest(id int64, name string, flag uint) *model.ColumnInfo {
	ft := types.NewFieldType(mysql.TypeLong)
	ft.AddFlag(flag)
	return &model.ColumnInfo{
		ID:        id,
		Name:      ast.NewCIStr(name),
		FieldType: *ft,
		State:     model.StatePublic,
	}
}
