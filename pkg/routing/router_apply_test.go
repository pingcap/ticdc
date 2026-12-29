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

package routing

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	cdcfilter "github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func newTestChangefeedID() common.ChangeFeedID {
	return common.NewChangefeedID4Test(common.DefaultKeyspaceName, "test-changefeed")
}

func TestApplyToTableInfo(t *testing.T) {
	t.Parallel()

	tableInfo := &common.TableInfo{
		TableName: common.TableName{
			Schema:  "source_db",
			Table:   "source_table",
			TableID: 1,
		},
	}

	var zeroRouter Router
	routed, err := zeroRouter.ApplyToTableInfo(tableInfo)
	require.NoError(t, err)
	require.Same(t, tableInfo, routed)

	noOpRouter, err := NewRouter(newTestChangefeedID(), false, []*config.DispatchRule{
		{
			Matcher:      []string{"other_db.*"},
			TargetSchema: "target_db",
			TargetTable:  TablePlaceholder,
		},
	})
	require.NoError(t, err)
	routed, err = noOpRouter.ApplyToTableInfo(tableInfo)
	require.NoError(t, err)
	require.Same(t, tableInfo, routed)

	router, err := NewRouter(newTestChangefeedID(), false, []*config.DispatchRule{
		{
			Matcher:      []string{"source_db.source_table"},
			TargetSchema: "target_db",
			TargetTable:  "target_table",
		},
	})
	require.NoError(t, err)

	routed, err = router.ApplyToTableInfo(tableInfo)
	require.NoError(t, err)
	require.NotSame(t, tableInfo, routed)
	require.Equal(t, "source_db", routed.GetSchemaName())
	require.Equal(t, "source_table", routed.GetTableName())
	require.Equal(t, "target_db", routed.GetTargetSchemaName())
	require.Equal(t, "target_table", routed.GetTargetTableName())
	require.Equal(t, "source_db", routed.TableName.Schema)
	require.Equal(t, "source_table", routed.TableName.Table)
	require.Equal(t, "target_db", routed.TableName.TargetSchema)
	require.Equal(t, "target_table", routed.TableName.TargetTable)

	require.Empty(t, tableInfo.TableName.TargetSchema)
	require.Empty(t, tableInfo.TableName.TargetTable)
}

func TestApplyToTableInfoReturnsAmbiguousSchemaRoutingError(t *testing.T) {
	t.Parallel()

	router := newTestRouter(t, false, []*config.DispatchRule{
		{
			Matcher:      []string{"source_db.orders"},
			TargetSchema: "orders_db",
			TargetTable:  TablePlaceholder,
		},
		{
			Matcher:      []string{"source_db.users"},
			TargetSchema: "users_db",
			TargetTable:  TablePlaceholder,
		},
	})
	tableInfo := &common.TableInfo{
		TableName: common.TableName{
			Schema: "source_db",
		},
	}

	_, err := router.ApplyToTableInfo(tableInfo)
	require.Error(t, err)
	require.True(t, errors.ErrTableRoutingFailed.Equal(err))
	require.Contains(t, err.Error(), "ambiguous schema routing")
}

func TestApplyToDDLEvent(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	sourceDBDDL := helper.DDL2Event("CREATE DATABASE `source_db`")
	oldDBDDL := helper.DDL2Event("CREATE DATABASE `old_db`")
	newDBDDL := helper.DDL2Event("CREATE DATABASE `new_db`")
	multiDBDDL := helper.DDL2Event("CREATE DATABASE `multi_db`")
	sourceTableDDL := helper.DDL2Event("CREATE TABLE `source_db`.`source_table` (`id` INT PRIMARY KEY)")
	singleTableDDL := helper.DDL2Event("ALTER TABLE `source_db`.`source_table` ADD INDEX `idx_id`(`id`)")
	helper.DDL2Event("CREATE DATABASE `other_db`")
	queryOnlyRouteDDL := helper.DDL2Event("CREATE VIEW `other_db`.`source_view` AS SELECT * FROM `source_db`.`source_table`")
	queryOnlyRouteDDL.BlockedTableNames = []event.SchemaTableName{{SchemaName: "other_db", TableName: "source_view"}}
	queryOnlyRouteDDL.MultipleTableInfos = []*common.TableInfo{{
		TableName: common.TableName{Schema: "other_db", Table: "source_view"},
	}}
	multiT1DDL := helper.DDL2Event("CREATE TABLE `multi_db`.`t1` (`id` INT PRIMARY KEY)")
	multiT2DDL := helper.DDL2Event("CREATE TABLE `multi_db`.`t2` (`id` INT PRIMARY KEY)")
	renameTablesDDL := helper.DDL2Event("RENAME TABLE `multi_db`.`t1` TO `multi_db`.`t1_new`, `multi_db`.`t2` TO `multi_db`.`t2_new`")
	oldOrdersDDL := helper.DDL2Event("CREATE TABLE `old_db`.`orders` (`id` INT PRIMARY KEY)")
	renameDDL := helper.DDL2Event("RENAME TABLE `old_db`.`orders` TO `new_db`.`orders_archive`")
	helper.DDL2Event("CREATE DATABASE `db{table}`")
	literalSchemaDDL := helper.DDL2Event("CREATE TABLE `db{table}`.`orders` (`id` INT PRIMARY KEY)")
	literalTableDDL := helper.DDL2Event("CREATE TABLE `source_db`.`table{table}` (`id` INT PRIMARY KEY)")
	literalNameRouter := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"*.*"},
		TargetSchema: "{schema}_archive",
		TargetTable:  "{schema}_{table}",
	}})

	var zeroRouter Router
	noMatchedRouter := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"other_db.*"},
		TargetSchema: "target_db",
		TargetTable:  "target_table",
	}})
	sourceRouter := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"source_db.source_table"},
		TargetSchema: "target_db",
		TargetTable:  "target_table",
	}})
	sourceSchemaRouter := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"source_db.*"},
		TargetSchema: "target_db",
		TargetTable:  "target_table",
	}})
	renameRouter := newTestRouter(t, false, []*config.DispatchRule{
		{
			Matcher:      []string{"old_db.*"},
			TargetSchema: "old_target_db",
			TargetTable:  "{table}_old",
		},
		{
			Matcher:      []string{"new_db.*"},
			TargetSchema: "new_target_db",
			TargetTable:  "{table}_new",
		},
	})
	multiRouter := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"multi_db.*"},
		TargetSchema: "target_multi_db",
		TargetTable:  "{table}_routed",
	}})

	tests := []struct {
		name       string
		router     Router
		ddl        *event.DDLEvent
		expectSame bool
		check      func(t *testing.T, original, routed *event.DDLEvent)
	}{
		{
			name:       "zero router keeps original",
			router:     zeroRouter,
			ddl:        singleTableDDL,
			expectSame: true,
		},
		{
			name:   "placeholder in source schema stays literal",
			router: literalNameRouter,
			ddl:    literalSchemaDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`db{table}_archive`.`db{table}_orders`")
				require.Equal(t, "db{table}_archive", routed.TableInfo.GetTargetSchemaName())
				require.Equal(t, "db{table}_orders", routed.TableInfo.GetTargetTableName())
			},
		},
		{
			name:   "placeholder in source table stays literal",
			router: literalNameRouter,
			ddl:    literalTableDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`source_db_archive`.`source_db_table{table}`")
				require.Equal(t, "source_db_archive", routed.TableInfo.GetTargetSchemaName())
				require.Equal(t, "source_db_table{table}", routed.TableInfo.GetTargetTableName())
			},
		},
		{
			name:       "no matched rule keeps original",
			router:     noMatchedRouter,
			ddl:        singleTableDDL,
			expectSame: true,
		},
		{
			name:   "source database ddl",
			router: sourceSchemaRouter,
			ddl:    sourceDBDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`target_db`")
				require.NotContains(t, routed.Query, "`source_db`")
				require.Equal(t, "source_db", routed.SchemaName)
				require.Equal(t, "target_db", routed.GetTargetSchemaName())
				require.Equal(t, "source_db", original.SchemaName)
			},
		},
		{
			name:   "old database ddl",
			router: renameRouter,
			ddl:    oldDBDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`old_target_db`")
				require.Equal(t, "old_db", routed.SchemaName)
				require.Equal(t, "old_target_db", routed.GetTargetSchemaName())
			},
		},
		{
			name:   "new database ddl",
			router: renameRouter,
			ddl:    newDBDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`new_target_db`")
				require.Equal(t, "new_db", routed.SchemaName)
				require.Equal(t, "new_target_db", routed.GetTargetSchemaName())
			},
		},
		{
			name:   "multi database ddl",
			router: multiRouter,
			ddl:    multiDBDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`target_multi_db`")
				require.Equal(t, "multi_db", routed.SchemaName)
				require.Equal(t, "target_multi_db", routed.GetTargetSchemaName())
			},
		},
		{
			name:   "create source table ddl",
			router: sourceRouter,
			ddl:    sourceTableDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`target_db`.`target_table`")
				require.NotSame(t, original.TableInfo, routed.TableInfo)
				require.Equal(t, "target_db", routed.TableInfo.GetTargetSchemaName())
				require.Equal(t, "target_table", routed.TableInfo.GetTargetTableName())
			},
		},
		{
			name:   "single table ddl",
			router: sourceRouter,
			ddl:    singleTableDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`target_db`.`target_table`")
				require.Equal(t, "source_db", routed.GetSchemaName())
				require.Equal(t, "source_db", routed.SchemaName)
				require.Equal(t, "source_table", routed.TableName)
				require.Equal(t, "target_db", routed.GetTargetSchemaName())
				require.Equal(t, "target_table", routed.GetTargetTableName())
				require.NotSame(t, original.TableInfo, routed.TableInfo)
				require.Equal(t, "source_db", routed.TableInfo.GetSchemaName())
				require.Equal(t, "source_table", routed.TableInfo.GetTableName())
				require.Equal(t, "target_db", routed.TableInfo.GetTargetSchemaName())
				require.Equal(t, "target_table", routed.TableInfo.GetTargetTableName())
				require.Equal(t, "target_db", routed.TableInfo.TableName.TargetSchema)
				require.Equal(t, "target_table", routed.TableInfo.TableName.TargetTable)
				require.Equal(t, event.SchemaTableName{
					SchemaName: "target_db",
					TableName:  "target_table",
				}, routed.BlockedTableNames[0])

				require.Contains(t, original.Query, "`source_db`.`source_table`")
				require.Equal(t, "source_db", original.GetSchemaName())
				require.Empty(t, original.TableInfo.TableName.TargetSchema)
				require.Empty(t, original.TableInfo.TableName.TargetTable)
			},
		},
		{
			name:   "old table create ddl",
			router: renameRouter,
			ddl:    oldOrdersDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`old_target_db`.`orders_old`")
				require.NotSame(t, original.TableInfo, routed.TableInfo)
				require.Equal(t, "old_target_db", routed.TableInfo.GetTargetSchemaName())
				require.Equal(t, "orders_old", routed.TableInfo.GetTargetTableName())
			},
		},
		{
			name:   "rename ddl",
			router: renameRouter,
			ddl:    renameDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Equal(t, "new_db", routed.SchemaName)
				require.Equal(t, "orders_archive", routed.TableName)
				require.Equal(t, "old_db", routed.ExtraSchemaName)
				require.Equal(t, "orders", routed.ExtraTableName)
				require.Equal(t, "new_target_db", routed.GetTargetSchemaName())
				require.Equal(t, "orders_archive_new", routed.GetTargetTableName())
				require.Equal(t, "old_target_db", routed.GetTargetExtraSchemaName())
				require.Equal(t, "orders_old", routed.GetTargetExtraTableName())
				require.Equal(t, event.SchemaTableName{
					SchemaName: "new_db",
					TableName:  "orders_archive",
				}, routed.TableNameChange.AddName[0])
				require.Equal(t, event.SchemaTableName{
					SchemaName: "old_db",
					TableName:  "orders",
				}, routed.TableNameChange.DropName[0])
				require.Contains(t, routed.Query, "`old_target_db`.`orders_old`")
				require.Contains(t, routed.Query, "`new_target_db`.`orders_archive_new`")
				require.Equal(t, "new_db", original.SchemaName)
				require.Equal(t, "orders_archive", original.TableName)
				require.Equal(t, "old_db", original.ExtraSchemaName)
				require.Equal(t, "orders", original.ExtraTableName)
			},
		},
		{
			name:   "multi table t1 create ddl",
			router: multiRouter,
			ddl:    multiT1DDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`target_multi_db`.`t1_routed`")
				require.NotSame(t, original.TableInfo, routed.TableInfo)
				require.Equal(t, "target_multi_db", routed.TableInfo.GetTargetSchemaName())
				require.Equal(t, "t1_routed", routed.TableInfo.GetTargetTableName())
			},
		},
		{
			name:   "multi table t2 create ddl",
			router: multiRouter,
			ddl:    multiT2DDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`target_multi_db`.`t2_routed`")
				require.NotSame(t, original.TableInfo, routed.TableInfo)
				require.Equal(t, "target_multi_db", routed.TableInfo.GetTargetSchemaName())
				require.Equal(t, "t2_routed", routed.TableInfo.GetTargetTableName())
			},
		},
		{
			name:   "rename tables routes multiple table infos",
			router: multiRouter,
			ddl:    renameTablesDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Len(t, routed.MultipleTableInfos, 2)
				require.Contains(t, routed.Query, "`target_multi_db`.`t1_routed`")
				require.Contains(t, routed.Query, "`target_multi_db`.`t1_new_routed`")
				require.Contains(t, routed.Query, "`target_multi_db`.`t2_routed`")
				require.Contains(t, routed.Query, "`target_multi_db`.`t2_new_routed`")
				require.NotSame(t, original.MultipleTableInfos[0], routed.MultipleTableInfos[0])
				require.NotSame(t, original.MultipleTableInfos[1], routed.MultipleTableInfos[1])
				require.Equal(t, "multi_db", routed.MultipleTableInfos[0].GetSchemaName())
				require.Equal(t, "t1_new", routed.MultipleTableInfos[0].GetTableName())
				require.Equal(t, "target_multi_db", routed.MultipleTableInfos[0].GetTargetSchemaName())
				require.Equal(t, "t1_new_routed", routed.MultipleTableInfos[0].GetTargetTableName())
				require.Equal(t, "multi_db", routed.MultipleTableInfos[1].GetSchemaName())
				require.Equal(t, "t2_new", routed.MultipleTableInfos[1].GetTableName())
				require.Equal(t, "target_multi_db", routed.MultipleTableInfos[1].GetTargetSchemaName())
				require.Equal(t, "t2_new_routed", routed.MultipleTableInfos[1].GetTargetTableName())
				require.Empty(t, original.MultipleTableInfos[0].TableName.TargetSchema)
				require.Empty(t, original.MultipleTableInfos[0].TableName.TargetTable)
			},
		},
		{
			name:   "single table ddl routes blocked table names",
			router: sourceRouter,
			ddl:    singleTableDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.True(t, &original.BlockedTableNames[0] != &routed.BlockedTableNames[0])
				require.Equal(t, event.SchemaTableName{
					SchemaName: "target_db",
					TableName:  "target_table",
				}, routed.BlockedTableNames[0])
				require.Equal(t, event.SchemaTableName{
					SchemaName: "source_db",
					TableName:  "source_table",
				}, original.BlockedTableNames[0])
			},
		},
		{
			name:   "query-only routing clones unchanged metadata slices",
			router: sourceSchemaRouter,
			ddl:    queryOnlyRouteDDL,
			check: func(t *testing.T, original, routed *event.DDLEvent) {
				require.Contains(t, routed.Query, "`target_db`.`target_table`")
				require.Equal(t, original.BlockedTableNames, routed.BlockedTableNames)
				require.True(t, &original.BlockedTableNames[0] != &routed.BlockedTableNames[0])
				require.Equal(t, original.MultipleTableInfos, routed.MultipleTableInfos)
				require.Same(t, original.MultipleTableInfos[0], routed.MultipleTableInfos[0])
				require.True(t, &original.MultipleTableInfos[0] != &routed.MultipleTableInfos[0])
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			routed, err := tc.router.ApplyToDDLEvent(tc.ddl)
			require.NoError(t, err)
			if tc.expectSame {
				require.Same(t, tc.ddl, routed)
				return
			}
			require.NotSame(t, tc.ddl, routed)
			tc.check(t, tc.ddl, routed)
		})
	}
}

func TestRouteViewReplacement(t *testing.T) {
	t.Parallel()

	ddl := &event.DDLEvent{
		Version: event.DDLEventVersion1, Type: byte(model.ActionCreateView),
		SchemaName: "db", TableName: "vW", ReplacedViewName: "Vw",
		Query: "CREATE OR REPLACE VIEW db.vW AS SELECT 2 AS id",
	}
	// The old name must survive delivery to the event collector.
	data, err := ddl.Marshal()
	require.NoError(t, err)
	var received event.DDLEvent
	require.NoError(t, received.Unmarshal(data))
	require.Equal(t, "Vw", received.ReplacedViewName)

	oldRule := &config.DispatchRule{Matcher: []string{"db.Vw"}, TargetSchema: "target", TargetTable: "old_v"}
	newRule := &config.DispatchRule{Matcher: []string{"db.vW"}, TargetSchema: "target", TargetTable: "new_v"}
	for _, tc := range []struct {
		name  string
		rules []*config.DispatchRule
	}{
		{"different targets", []*config.DispatchRule{oldRule, newRule}},
		{"only the old view is routed", []*config.DispatchRule{oldRule}},
		{"only the new view is routed", []*config.DispatchRule{newRule}},
		{"case-sensitive targets", []*config.DispatchRule{{Matcher: []string{"db.*"}, TargetSchema: "target"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := newTestRouter(t, true, tc.rules)
			_, err := router.ApplyToDDLEvent(&received)
			require.ErrorContains(t, err, "CREATE OR REPLACE VIEW cannot move a view")
			require.True(t, errors.ErrTableRoutingFailed.Equal(err))
			require.Equal(t, ddl.Query, received.Query)
		})
	}

	router := newTestRouter(t, true, []*config.DispatchRule{{
		Matcher: []string{"db.*"}, TargetSchema: "target", TargetTable: "shared_view",
	}})
	routed, err := router.ApplyToDDLEvent(&received)
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`target`.`shared_view`")
	require.Equal(t, "Vw", routed.ReplacedViewName)

	router = newTestRouter(t, false, []*config.DispatchRule{{
		Matcher: []string{"db.*"}, TargetSchema: "target", TargetTable: "{table}_r",
	}})
	routed, err = router.ApplyToDDLEvent(&received)
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`target`.`vW_r`")

	received.NotSync = true
	router = newTestRouter(t, true, []*config.DispatchRule{oldRule, newRule})
	_, err = router.ApplyToDDLEvent(&received)
	require.NoError(t, err)
}

func TestApplyToDDLEventRejectsAmbiguousSchemaRouting(t *testing.T) {
	router := newTestRouter(t, false, []*config.DispatchRule{
		{
			Matcher:      []string{"source_db.orders"},
			TargetSchema: "orders_db",
			TargetTable:  TablePlaceholder,
		},
		{
			Matcher:      []string{"source_db.users"},
			TargetSchema: "users_db",
			TargetTable:  TablePlaceholder,
		},
	})

	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	ddl := helper.DDL2Event("CREATE DATABASE `source_db`")

	_, err := router.ApplyToDDLEvent(ddl)
	require.Error(t, err)
	require.True(t, errors.ErrTableRoutingFailed.Equal(err))
	require.Contains(t, err.Error(), "ambiguous schema routing")
}

func TestApplyToRecoverSchemaDDLEvent(t *testing.T) {
	t.Parallel()

	newRecoverSchemaEvent := func(query, schema string) *event.DDLEvent {
		return &event.DDLEvent{
			Type:       byte(model.ActionRecoverSchema),
			SchemaName: schema,
			Query:      query,
			MultipleTableInfos: []*common.TableInfo{
				{TableName: common.TableName{Schema: schema, Table: "t1", TableID: 1}},
				{TableName: common.TableName{Schema: schema, Table: "t2", TableID: 2}},
			},
			TableNameChange: &event.TableNameChange{
				AddName: []event.SchemaTableName{
					{SchemaName: schema, TableName: "t1"},
					{SchemaName: schema, TableName: "t2"},
				},
			},
		}
	}

	t.Run("flashback database", func(t *testing.T) {
		router := newTestRouter(t, false, []*config.DispatchRule{{
			Matcher:      []string{"source_db.*"},
			TargetSchema: "target_db",
			TargetTable:  "{table}_routed",
		}})
		ddl := newRecoverSchemaEvent("FLASHBACK DATABASE `source_db`", "source_db")

		routed, err := router.ApplyToDDLEvent(ddl)
		require.NoError(t, err)
		require.NotSame(t, ddl, routed)
		require.Equal(t, "FLASHBACK DATABASE `target_db`", routed.Query)
		require.Equal(t, "target_db", routed.GetTargetSchemaName())
		require.Equal(t, "target_db", routed.MultipleTableInfos[0].GetTargetSchemaName())
		require.Equal(t, "t1_routed", routed.MultipleTableInfos[0].GetTargetTableName())
		require.Equal(t, "target_db", routed.MultipleTableInfos[1].GetTargetSchemaName())
		require.Equal(t, "t2_routed", routed.MultipleTableInfos[1].GetTargetTableName())
		require.Equal(t, ddl.TableNameChange, routed.TableNameChange)
		require.Empty(t, ddl.MultipleTableInfos[0].TableName.TargetSchema)
		require.Empty(t, ddl.MultipleTableInfos[0].TableName.TargetTable)
	})

	t.Run("table-only route still routes recovered metadata", func(t *testing.T) {
		router := newTestRouter(t, false, []*config.DispatchRule{{
			Matcher:      []string{"source_db.*"},
			TargetSchema: "source_db",
			TargetTable:  "{table}_routed",
		}})
		ddl := newRecoverSchemaEvent("FLASHBACK DATABASE `source_db`", "source_db")

		routed, err := router.ApplyToDDLEvent(ddl)
		require.NoError(t, err)
		require.NotSame(t, ddl, routed)
		require.Equal(t, ddl.Query, routed.Query)
		require.Equal(t, "source_db", routed.MultipleTableInfos[0].GetTargetSchemaName())
		require.Equal(t, "t1_routed", routed.MultipleTableInfos[0].GetTargetTableName())
	})

	t.Run("flashback database to new name", func(t *testing.T) {
		router := newTestRouter(t, false, []*config.DispatchRule{
			{
				Matcher:      []string{"old_db.*"},
				TargetSchema: "old_target_db",
				TargetTable:  "{table}_routed",
			},
			{
				Matcher:      []string{"new_db.*"},
				TargetSchema: "new_target_db",
				TargetTable:  "{table}_routed",
			},
		})
		ddl := newRecoverSchemaEvent("FLASHBACK DATABASE `old_db` TO `new_db`", "new_db")

		routed, err := router.ApplyToDDLEvent(ddl)
		require.NoError(t, err)
		require.NotSame(t, ddl, routed)
		require.Equal(t, "FLASHBACK DATABASE `old_target_db` TO `new_target_db`", routed.Query)
		require.Equal(t, "new_target_db", routed.GetTargetSchemaName())
		require.Equal(t, "new_target_db", routed.MultipleTableInfos[0].GetTargetSchemaName())
		require.Equal(t, "t1_routed", routed.MultipleTableInfos[0].GetTargetTableName())
	})

	t.Run("flashback database to rejects target table rename", func(t *testing.T) {
		router := newTestRouter(t, false, []*config.DispatchRule{
			{
				Matcher:      []string{"old_db.*"},
				TargetSchema: "old_target_db",
				TargetTable:  "{table}_old",
			},
			{
				Matcher:      []string{"new_db.*"},
				TargetSchema: "new_target_db",
				TargetTable:  "{table}_new",
			},
		})
		ddl := newRecoverSchemaEvent("FLASHBACK DATABASE `old_db` TO `new_db`", "new_db")

		_, err := router.ApplyToDDLEvent(ddl)
		require.Error(t, err)
		require.True(t, errors.ErrTableRoutingFailed.Equal(err))
		require.Contains(t, err.Error(), "schema change from old_db to new_db")
		require.Contains(t, err.Error(), "target table changes from t1_old to t1_new")
	})
}

func TestRewriteDDLQueryWithRouting(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	sourceDBDDL := helper.DDL2Event("CREATE DATABASE `source_db`")
	otherDBDDL := helper.DDL2Event("CREATE DATABASE `other_db`")
	db1DDL := helper.DDL2Event("CREATE DATABASE `db1`")
	db2DDL := helper.DDL2Event("CREATE DATABASE `db2`")
	noRouterDDL := helper.DDL2Event("CREATE TABLE `source_db`.`test_table` (`id` INT PRIMARY KEY)")
	noMatchedDDL := helper.DDL2Event("CREATE TABLE `other_db`.`test_table` (`id` INT PRIMARY KEY)")
	matchedTableDDL := helper.DDL2Event("ALTER TABLE `source_db`.`test_table` ADD COLUMN `c` INT")
	databaseDDL := helper.DDL2Event("ALTER DATABASE `source_db` CHARACTER SET utf8mb4")
	db1TableDDL := helper.DDL2Event("CREATE TABLE `db1`.`t1` (`id` INT PRIMARY KEY)")
	renameDDL := helper.DDL2Event("RENAME TABLE `db1`.`t1` TO `db2`.`t2`")

	tests := []struct {
		name              string
		router            Router
		ddl               *event.DDLEvent
		expectedChanged   bool
		expectedQuery     string
		requiredFragments []string
		forbiddenFragment string
	}{
		{
			name: "source database ddl rewrites schema",
			router: newTestRouter(t, false, []*config.DispatchRule{{
				Matcher:      []string{"source_db.*"},
				TargetSchema: "target_db",
			}}),
			ddl:               sourceDBDDL,
			expectedChanged:   true,
			requiredFragments: []string{"`target_db`"},
			forbiddenFragment: "`source_db`",
		},
		{
			name:            "other database ddl keeps original query",
			router:          newTestRouter(t, false, []*config.DispatchRule{{Matcher: []string{"source_db.*"}, TargetSchema: "target_db"}}),
			ddl:             otherDBDDL,
			expectedChanged: false,
			expectedQuery:   otherDBDDL.Query,
		},
		{
			name: "db1 database ddl rewrites schema",
			router: newTestRouter(t, false, []*config.DispatchRule{{
				Matcher:      []string{"db1.*"},
				TargetSchema: "target1",
			}}),
			ddl:               db1DDL,
			expectedChanged:   true,
			requiredFragments: []string{"`target1`"},
			forbiddenFragment: "`db1`",
		},
		{
			name: "db2 database ddl rewrites schema",
			router: newTestRouter(t, false, []*config.DispatchRule{{
				Matcher:      []string{"db2.*"},
				TargetSchema: "target2",
			}}),
			ddl:               db2DDL,
			expectedChanged:   true,
			requiredFragments: []string{"`target2`"},
			forbiddenFragment: "`db2`",
		},
		{
			name:            "no router keeps original query",
			ddl:             noRouterDDL,
			expectedChanged: false,
			expectedQuery:   noRouterDDL.Query,
		},
		{
			name: "no matched rule keeps original query",
			router: newTestRouter(t, false, []*config.DispatchRule{{
				Matcher:      []string{"source_db.*"},
				TargetSchema: "target_db",
				TargetTable:  TablePlaceholder,
			}}),
			ddl:             noMatchedDDL,
			expectedChanged: false,
			expectedQuery:   noMatchedDDL.Query,
		},
		{
			name: "matched table ddl rewrites target table",
			router: newTestRouter(t, false, []*config.DispatchRule{{
				Matcher:      []string{"source_db.*"},
				TargetSchema: "target_db",
				TargetTable:  "{table}_routed",
			}}),
			ddl:               matchedTableDDL,
			expectedChanged:   true,
			requiredFragments: []string{"`target_db`.`test_table_routed`"},
			forbiddenFragment: "`source_db`.`test_table`",
		},
		{
			name: "db1 table create ddl rewrites table",
			router: newTestRouter(t, false, []*config.DispatchRule{{
				Matcher:      []string{"db1.*"},
				TargetSchema: "target1",
				TargetTable:  TablePlaceholder,
			}}),
			ddl:               db1TableDDL,
			expectedChanged:   true,
			requiredFragments: []string{"`target1`.`t1`"},
			forbiddenFragment: "`db1`.`t1`",
		},
		{
			name: "rename ddl rewrites both tables",
			router: newTestRouter(t, false, []*config.DispatchRule{
				{
					Matcher:      []string{"db1.*"},
					TargetSchema: "target1",
					TargetTable:  TablePlaceholder,
				},
				{
					Matcher:      []string{"db2.*"},
					TargetSchema: "target2",
					TargetTable:  TablePlaceholder,
				},
			}),
			ddl:               renameDDL,
			expectedChanged:   true,
			requiredFragments: []string{"`target1`.`t1`", "`target2`.`t2`"},
		},
		{
			name: "database ddl rewrites schema",
			router: newTestRouter(t, false, []*config.DispatchRule{{
				Matcher:      []string{"source_db.*"},
				TargetSchema: "target_db",
			}}),
			ddl:               databaseDDL,
			expectedChanged:   true,
			requiredFragments: []string{"`target_db`"},
			forbiddenFragment: "`source_db`",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			newQuery, err := tc.router.rewriteParserBackedDDLQuery(tc.ddl)
			require.NoError(t, err)
			require.Equal(t, tc.expectedChanged, newQuery != tc.ddl.Query)
			if tc.expectedQuery != "" {
				require.Equal(t, tc.expectedQuery, newQuery)
			}
			for _, fragment := range tc.requiredFragments {
				require.Contains(t, newQuery, fragment)
			}
			if tc.forbiddenFragment != "" {
				require.NotContains(t, newQuery, tc.forbiddenFragment)
			}
		})
	}
}

func TestRouteRenameTablesWithIgnoredSQL(t *testing.T) {
	router := newTestRouter(t, true, []*config.DispatchRule{{
		Matcher:      []string{"Sales.A"},
		TargetSchema: "target",
		TargetTable:  "orders",
	}})
	for _, query := range []string{"", "RENAME TABLE Sales.C TO Sales.D;"} {
		ddl := &event.DDLEvent{
			Type:              byte(model.ActionRenameTables),
			Query:             query,
			BlockedTableNames: []event.SchemaTableName{{SchemaName: "Sales", TableName: "A"}},
			NeedDroppedTables: &event.InfluencedTables{InfluenceType: event.InfluenceTypeNormal, TableIDs: []int64{200}},
		}
		routed := mustRouteDDL(t, router, ddl)
		require.Equal(t, query, routed.Query)
		require.Equal(t, []event.SchemaTableName{{SchemaName: "target", TableName: "orders"}}, routed.BlockedTableNames)
		require.Equal(t, ddl.NeedDroppedTables, routed.NeedDroppedTables)
	}
}

func TestApplyToDDLEventReturnsOriginalWhenQueryDoesNotRoute(t *testing.T) {
	router := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"source_db.*"},
		TargetSchema: "target_db",
		TargetTable:  TablePlaceholder,
	}})

	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	otherDBDDL := helper.DDL2Event("CREATE DATABASE `other_db`")
	otherTableDDL := helper.DDL2Event("CREATE TABLE `other_db`.`t1` (`id` INT PRIMARY KEY)")
	ddl := helper.DDL2Event("ALTER TABLE `other_db`.`t1` ADD COLUMN `c1` INT")
	ddl.MultipleTableInfos = []*common.TableInfo{{
		TableName: common.TableName{Schema: "source_db", Table: "metadata_only"},
	}}

	routed, err := router.ApplyToDDLEvent(otherDBDDL)
	require.NoError(t, err)
	require.Same(t, otherDBDDL, routed)

	routed, err = router.ApplyToDDLEvent(otherTableDDL)
	require.NoError(t, err)
	require.Same(t, otherTableDDL, routed)

	routed, err = router.ApplyToDDLEvent(ddl)
	require.NoError(t, err)
	require.Same(t, ddl, routed)
	require.Empty(t, ddl.MultipleTableInfos[0].TableName.TargetSchema)
	require.Empty(t, ddl.MultipleTableInfos[0].TableName.TargetTable)
}

func TestApplyToDDLEventRewritesQueryOnlyTableReferences(t *testing.T) {
	router := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"source_db.*"},
		TargetSchema: "target_db",
		TargetTable:  "{table}_routed",
	}})

	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	sourceDBDDL := helper.DDL2Event("CREATE DATABASE `source_db`")
	otherDBDDL := helper.DDL2Event("CREATE DATABASE `other_db`")
	sourceOrdersDDL := helper.DDL2Event("CREATE TABLE `source_db`.`orders` (`id` INT PRIMARY KEY)")
	otherChildDDL := helper.DDL2Event("CREATE TABLE `other_db`.`child` (`id` INT PRIMARY KEY, `order_id` INT)")
	ddl := helper.DDL2Event("CREATE VIEW `other_db`.`v1` AS SELECT * FROM `source_db`.`orders`")
	qualifiedColumnDDL := helper.DDL2Event("CREATE VIEW `other_db`.`v2` AS SELECT `source_db`.`orders`.`id` FROM `source_db`.`orders`")
	aliasedColumnDDL := helper.DDL2Event("CREATE VIEW `other_db`.`v3` AS SELECT `orders`.`id` FROM `source_db`.`orders` AS `orders`")
	fkDDL := helper.DDL2Event("ALTER TABLE `other_db`.`child` ADD CONSTRAINT `fk_order` FOREIGN KEY (`order_id`) REFERENCES `source_db`.`orders`(`id`)")

	routed, err := router.ApplyToDDLEvent(sourceDBDDL)
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`target_db`")

	routed, err = router.ApplyToDDLEvent(otherDBDDL)
	require.NoError(t, err)
	require.Same(t, otherDBDDL, routed)

	routed, err = router.ApplyToDDLEvent(sourceOrdersDDL)
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`target_db`.`orders_routed`")

	routed, err = router.ApplyToDDLEvent(otherChildDDL)
	require.NoError(t, err)
	require.Same(t, otherChildDDL, routed)

	routed, err = router.ApplyToDDLEvent(ddl)
	require.NoError(t, err)
	require.NotSame(t, ddl, routed)
	require.Contains(t, routed.Query, "`other_db`.`v1`")
	require.Contains(t, routed.Query, "`target_db`.`orders_routed`")
	require.NotContains(t, routed.Query, "`source_db`.`orders`")
	require.Equal(t, "other_db", routed.GetTargetSchemaName())
	require.Equal(t, "v1", routed.GetTargetTableName())

	routed, err = router.ApplyToDDLEvent(qualifiedColumnDDL)
	require.NoError(t, err)
	require.NotSame(t, qualifiedColumnDDL, routed)
	require.Equal(t,
		"CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `other_db`.`v2` AS SELECT `target_db`.`orders_routed`.`id` AS `id` FROM `target_db`.`orders_routed`",
		routed.Query)
	require.Equal(t, "other_db", routed.GetTargetSchemaName())
	require.Equal(t, "v2", routed.GetTargetTableName())

	routed, err = router.ApplyToDDLEvent(aliasedColumnDDL)
	require.NoError(t, err)
	require.NotSame(t, aliasedColumnDDL, routed)
	require.Equal(t,
		"CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `other_db`.`v3` AS SELECT `orders`.`id` AS `id` FROM `target_db`.`orders_routed` AS `orders`",
		routed.Query)
	require.Equal(t, "other_db", routed.GetTargetSchemaName())
	require.Equal(t, "v3", routed.GetTargetTableName())

	routed, err = router.ApplyToDDLEvent(fkDDL)
	require.NoError(t, err)
	require.NotSame(t, fkDDL, routed)
	require.Contains(t, routed.Query, "REFERENCES `target_db`.`orders_routed`")
	require.NotContains(t, routed.Query, "REFERENCES `source_db`.`orders`")
	require.Equal(t, "other_db", routed.GetTargetSchemaName())
	require.Equal(t, "child", routed.GetTargetTableName())
}

func TestApplyToDDLEventRewritesCrossDatabaseDDLReferences(t *testing.T) {
	router := newTestRouter(t, false, []*config.DispatchRule{
		{
			Matcher:      []string{"cross_src.*"},
			TargetSchema: "routed_src",
			TargetTable:  "{table}_r",
		},
		{
			Matcher:      []string{"cross_dst.*"},
			TargetSchema: "routed_dst",
			TargetTable:  "{table}_r",
		},
	})

	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	routed, err := router.ApplyToDDLEvent(helper.DDL2Event("CREATE DATABASE `cross_src`"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_src`")

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("CREATE DATABASE `cross_dst`"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_dst`")

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("CREATE TABLE `cross_src`.`src` (`id` INT PRIMARY KEY)"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_src`.`src_r`")

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("CREATE TABLE `cross_dst`.`dst` LIKE `cross_src`.`src`"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "CREATE TABLE `routed_dst`.`dst_r` LIKE `routed_src`.`src_r`")
	require.NotContains(t, routed.Query, "`cross_dst`.`dst`")
	require.NotContains(t, routed.Query, "`cross_src`.`src`")
	require.Equal(t, "routed_dst", routed.GetTargetSchemaName())
	require.Equal(t, "dst_r", routed.GetTargetTableName())
	require.Equal(t, []event.SchemaTableName{{SchemaName: "routed_src", TableName: "src_r"}}, routed.BlockedTableNames)

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("ALTER TABLE `cross_dst`.`dst` RENAME TO `cross_src`.`dst_moved`"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_dst`.`dst_r`")
	require.Contains(t, routed.Query, "`routed_src`.`dst_moved_r`")
	require.NotContains(t, routed.Query, "`cross_dst`.`dst`")
	require.NotContains(t, routed.Query, "`cross_src`.`dst_moved`")
	require.Equal(t, "routed_src", routed.GetTargetSchemaName())
	require.Equal(t, "dst_moved_r", routed.GetTargetTableName())
	require.Equal(t, "routed_dst", routed.GetTargetExtraSchemaName())
	require.Equal(t, "dst_r", routed.GetTargetExtraTableName())

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("CREATE TABLE `cross_dst`.`drop_me` (`id` INT PRIMARY KEY)"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_dst`.`drop_me_r`")

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("DROP TABLE `cross_src`.`dst_moved`, `cross_dst`.`drop_me`"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_src`.`dst_moved_r`")
	require.Contains(t, routed.Query, "`routed_dst`.`drop_me_r`")
	require.NotContains(t, routed.Query, "`cross_src`.`dst_moved`")
	require.NotContains(t, routed.Query, "`cross_dst`.`drop_me`")

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("CREATE TABLE `cross_src`.`rename_a` (`id` INT PRIMARY KEY)"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_src`.`rename_a_r`")

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("CREATE TABLE `cross_dst`.`rename_b` (`id` INT PRIMARY KEY)"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_dst`.`rename_b_r`")

	routed, err = router.ApplyToDDLEvent(helper.DDL2Event("RENAME TABLE `cross_src`.`rename_a` TO `cross_dst`.`rename_a_new`, `cross_dst`.`rename_b` TO `cross_src`.`rename_b_new`"))
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`routed_src`.`rename_a_r`")
	require.Contains(t, routed.Query, "`routed_dst`.`rename_a_new_r`")
	require.Contains(t, routed.Query, "`routed_dst`.`rename_b_r`")
	require.Contains(t, routed.Query, "`routed_src`.`rename_b_new_r`")
	require.NotContains(t, routed.Query, "`cross_src`.`rename_a`")
	require.NotContains(t, routed.Query, "`cross_dst`.`rename_a_new`")
	require.NotContains(t, routed.Query, "`cross_dst`.`rename_b`")
	require.NotContains(t, routed.Query, "`cross_src`.`rename_b_new`")
	require.Len(t, routed.MultipleTableInfos, 2)
	require.Equal(t, "routed_dst", routed.MultipleTableInfos[0].GetTargetSchemaName())
	require.Equal(t, "rename_a_new_r", routed.MultipleTableInfos[0].GetTargetTableName())
	require.Equal(t, "routed_src", routed.MultipleTableInfos[1].GetTargetSchemaName())
	require.Equal(t, "rename_b_new_r", routed.MultipleTableInfos[1].GetTargetTableName())
	require.Equal(t, []event.SchemaTableName{
		{SchemaName: "routed_src", TableName: "rename_a_r"},
		{SchemaName: "routed_dst", TableName: "rename_b_r"},
	}, routed.BlockedTableNames)
}

func TestApplyToDDLEventRewritesCreateTableLikeWithSessionDefaultSchema(t *testing.T) {
	router := newTestRouter(t, false, []*config.DispatchRule{
		{
			Matcher:      []string{"source_db.*"},
			TargetSchema: "target_db",
			TargetTable:  TablePlaceholder,
		},
		{
			Matcher:      []string{"source_extra_db.*"},
			TargetSchema: "target_extra_db",
			TargetTable:  TablePlaceholder,
		},
	})

	helper := event.NewEventTestHelper(t)
	defer helper.Close()

	require.Contains(t, mustRouteDDL(t, router, helper.DDL2Event("CREATE DATABASE `source_db`")).Query, "`target_db`")
	require.Contains(t, mustRouteDDL(t, router, helper.DDL2Event("CREATE DATABASE `source_extra_db`")).Query, "`target_extra_db`")
	require.Contains(t,
		mustRouteDDL(t, router, helper.DDL2Event("CREATE TABLE `source_db`.`users` (`id` INT PRIMARY KEY)")).Query,
		"`target_db`.`users`")

	helper.Tk().MustExec("USE `source_db`")
	ddl := helper.DDL2Event("CREATE TABLE `source_extra_db`.`external_users` LIKE `users`")
	require.Equal(t, "CREATE TABLE `source_extra_db`.`external_users` LIKE `source_db`.`users`", ddl.Query)
	require.Equal(t, []event.SchemaTableName{{SchemaName: "source_db", TableName: "users"}}, ddl.BlockedTableNames)

	routed := mustRouteDDL(t, router, ddl)
	require.Equal(t, "CREATE TABLE `target_extra_db`.`external_users` LIKE `target_db`.`users`", routed.Query)
	require.Equal(t, []event.SchemaTableName{{SchemaName: "target_db", TableName: "users"}}, routed.BlockedTableNames)
}

func mustRouteDDL(t *testing.T, router Router, ddl *event.DDLEvent) *event.DDLEvent {
	t.Helper()

	routed, err := router.ApplyToDDLEvent(ddl)
	require.NoError(t, err)
	return routed
}

func newTestRouter(t *testing.T, caseSensitive bool, rules []*config.DispatchRule) Router {
	t.Helper()

	router, err := NewRouter(newTestChangefeedID(), caseSensitive, rules)
	require.NoError(t, err)
	return router
}

func TestRewriteParserBackedDDLQueryError(t *testing.T) {
	t.Parallel()

	router := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"source_db.*"},
		TargetSchema: "target_db",
		TargetTable:  TablePlaceholder,
	}})

	_, _, err := router.rewriteSingleDDLQuery("INVALID SQL !!!", "")
	code, ok := errors.RFCCode(err)
	require.True(t, ok)
	require.Equal(t, errors.ErrTableRoutingFailed.RFCCode(), code)
}

func TestApplyToDDLEventRejectsParserUnsupportedIndexDDL(t *testing.T) {
	t.Parallel()

	router := newTestRouter(t, false, []*config.DispatchRule{{
		Matcher:      []string{"source_db.*"},
		TargetSchema: "target_db",
		TargetTable:  "{table}_r",
	}})

	cases := []struct {
		name      string
		action    byte
		tableName string
	}{
		{
			name:      "add fulltext index",
			action:    byte(cdcfilter.ActionAddFullTextIndex),
			tableName: "t1",
		},
		{
			name:      "create hybrid index",
			action:    byte(cdcfilter.ActionCreateHybridIndex),
			tableName: "t2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// These CDC-local action types are derived from parser-unsupported DDLs,
			// so EventTestHelper cannot synthesize them through TiDB parser execution.
			ddl := &event.DDLEvent{
				Type:       tc.action,
				SchemaName: "source_db",
				TableName:  tc.tableName,
			}
			_, err := router.ApplyToDDLEvent(ddl)
			require.True(t, errors.ErrTableRoutingFailed.Equal(err))
			require.Contains(t, err.Error(), "table routing does not support ddl type")
		})
	}
}

func TestViewWildcardRouting(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("USE test")
	helper.DDL2Event("CREATE TABLE t (id INT PRIMARY KEY)")
	helper.Tk().MustExec("INSERT INTO t VALUES (7)")
	helper.Tk().MustExec("CREATE DATABASE dst")
	for _, table := range []string{"dst.t_r", "dst.t", "test.t_r"} {
		helper.Tk().MustExec("CREATE TABLE " + table + " (id INT PRIMARY KEY)")
		helper.Tk().MustExec("INSERT INTO " + table + " VALUES (7)")
	}
	for _, tc := range []struct{ name, query string }{
		{"v_table", "SELECT t.* FROM t"},
		{"v_schema", "SELECT test.t.* FROM test.t"},
		{"v_star", "SELECT * FROM t"},
		{"v_alias", "SELECT x.* FROM t AS x"},
		{"v_same_alias", "SELECT t.* FROM t AS t"},
		{"v_join", "SELECT t.* FROM t JOIN t AS x ON t.id = x.id"},
		{"v_nested", "SELECT x.* FROM (SELECT t.* FROM t) AS x"},
		{"v_scopes", "SELECT t.* FROM t WHERE EXISTS (SELECT t.* FROM t AS t)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			helper.Tk().MustExec("USE test")
			ddl := helper.DDL2Event("CREATE VIEW " + tc.name + " AS " + tc.query)
			helper.Tk().MustQuery("SELECT * FROM " + tc.name).Check(testkit.Rows("7"))
			helper.Tk().MustExec("DROP VIEW " + tc.name)
			for _, rule := range []*config.DispatchRule{
				{Matcher: []string{"test.*"}, TargetSchema: "dst", TargetTable: "{table}_r"},
				{Matcher: []string{"test.*"}, TargetSchema: "dst"},
				{Matcher: []string{"test.*"}, TargetTable: "{table}_r"},
			} {
				router := newTestRouter(t, false, []*config.DispatchRule{rule})
				routed, err := router.ApplyToDDLEvent(ddl)
				require.NoError(t, err)
				require.NotSame(t, ddl, routed)
				helper.Tk().MustExec("USE " + common.QuoteName(routed.GetTargetSchemaName()))
				helper.Tk().MustExec(routed.Query)
				view := common.QuoteSchema(routed.GetTargetSchemaName(), routed.GetTargetTableName())
				helper.Tk().MustQuery("SELECT * FROM " + view).Check(testkit.Rows("7"))
				helper.Tk().MustExec("DROP VIEW " + view)
			}
			unmatchedRouter := newTestRouter(t, false, []*config.DispatchRule{{Matcher: []string{"other.*"}, TargetSchema: "dst"}})
			unrouted, err := unmatchedRouter.ApplyToDDLEvent(ddl)
			require.NoError(t, err)
			require.Same(t, ddl, unrouted)
		})
	}
}

func TestViewCTERouting(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("USE test")
	helper.DDL2Event("CREATE TABLE t (id INT PRIMARY KEY)")
	helper.Tk().MustExec("INSERT INTO t VALUES (7)")
	helper.DDL2Event("CREATE TABLE orders (id INT PRIMARY KEY)")
	helper.Tk().MustExec("INSERT INTO orders VALUES (99)")
	helper.Tk().MustExec("CREATE DATABASE dst")
	for _, table := range []string{"t", "orders"} {
		helper.Tk().MustExec("CREATE TABLE dst." + table + "_r LIKE test." + table)
		helper.Tk().MustExec("INSERT INTO dst." + table + "_r SELECT * FROM test." + table)
	}
	router := newTestRouter(t, false, []*config.DispatchRule{{Matcher: []string{"test.*"}, TargetSchema: "dst", TargetTable: "{table}_r"}})
	for _, tc := range []struct{ name, query string }{
		{"plain", "WITH c AS (SELECT id FROM t) SELECT id FROM c"},
		{"shadow", "WITH orders AS (SELECT id FROM t) SELECT id FROM orders"},
		{"column", "WITH orders AS (SELECT id FROM t) SELECT orders.id FROM orders"},
		{"wildcard", "WITH orders AS (SELECT id FROM t) SELECT orders.* FROM orders"},
		{"definition", "WITH t AS (SELECT id FROM t) SELECT id FROM t"},
		{"qualified", "WITH t AS (SELECT 99 AS id) SELECT test.t.* FROM test.t"},
		{"forward", "WITH a AS (SELECT id FROM t), t AS (SELECT 99 AS id) SELECT id FROM a"},
		{"multiple", "WITH a AS (SELECT id FROM t), b AS (SELECT id FROM a) SELECT id FROM b"},
		{"nested", "WITH c AS (SELECT id FROM t) SELECT id FROM (WITH c AS (SELECT id FROM c) SELECT id FROM c) AS x"},
		{"scope", "SELECT t.* FROM t WHERE EXISTS (WITH t AS (SELECT 99 AS id) SELECT id FROM t)"},
		{"union", "WITH c AS (SELECT id FROM t) SELECT id FROM c UNION SELECT id FROM c"},
		{"recursive", "WITH RECURSIVE c(id) AS (SELECT id - 1 FROM t UNION ALL SELECT id + 1 FROM c WHERE id < 7) SELECT id FROM c WHERE id = 7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			helper.Tk().MustExec("USE test")
			ddl := helper.DDL2Event("CREATE VIEW v AS " + tc.query)
			helper.Tk().MustQuery("SELECT * FROM v").Check(testkit.Rows("7"))
			routed, err := router.ApplyToDDLEvent(ddl)
			require.NoError(t, err)
			helper.Tk().MustExec("USE dst")
			helper.Tk().MustExec(routed.Query)
			helper.Tk().MustQuery("SELECT * FROM v_r").Check(testkit.Rows("7"))
			helper.Tk().MustExec("DROP VIEW v_r")
			helper.Tk().MustExec("DROP VIEW test.v")
		})
	}
}

func TestEmptyTargetSchema(t *testing.T) {
	router := newTestRouter(t, false, []*config.DispatchRule{
		{Matcher: []string{"source_db.*"}, TargetSchema: "{table}"},
	})
	for _, tc := range []struct {
		query  string
		action model.ActionType
	}{
		{"CREATE DATABASE source_db", model.ActionCreateSchema},
		{"ALTER DATABASE source_db CHARACTER SET utf8mb4", model.ActionModifySchemaCharsetAndCollate},
		{"DROP DATABASE source_db", model.ActionDropSchema},
	} {
		t.Run(tc.query, func(t *testing.T) {
			ddl := &event.DDLEvent{Query: tc.query, Type: byte(tc.action), SchemaName: "source_db"}
			original := *ddl
			_, err := router.ApplyToDDLEvent(ddl)
			require.Error(t, err)
			require.True(t, errors.ErrTableRoutingFailed.Equal(err))
			require.Contains(t, err.Error(), "target schema is empty")
			require.Equal(t, original, *ddl)
		})
	}
	binding, err := router.Route("source_db", "orders")
	require.NoError(t, err)
	require.Equal(t, "orders", binding.Target.Schema)
}

func TestCorrelatedView(t *testing.T) {
	stored := "SELECT orders.id FROM source_db.orders WHERE EXISTS (SELECT 1 FROM source_db.lines WHERE lines.order_id = orders.id)"
	query, err := event.NormalizeCreateViewQueryWithStoredSelect("CREATE VIEW source_db.v AS "+stored, stored, "source_db", nil)
	require.NoError(t, err)
	router := newTestRouter(t, false, []*config.DispatchRule{
		{Matcher: []string{"source_db.*"}, TargetSchema: "target_db", TargetTable: "{table}_r"},
	})
	routed, err := router.ApplyToDDLEvent(&event.DDLEvent{
		Query: query, Type: byte(model.ActionCreateView), SchemaName: "source_db", TableName: "v",
	})
	require.NoError(t, err)
	require.Contains(t, routed.Query, "`target_db`.`lines_r`.`order_id`=`target_db`.`orders_r`.`id`")

	helper := event.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("CREATE DATABASE target_db")
	helper.Tk().MustExec("CREATE TABLE target_db.orders_r (id INT PRIMARY KEY)")
	helper.Tk().MustExec("CREATE TABLE target_db.lines_r (order_id INT)")
	helper.Tk().MustExec("INSERT INTO target_db.orders_r VALUES (1), (2)")
	helper.Tk().MustExec("INSERT INTO target_db.lines_r VALUES (1)")
	helper.Tk().MustExec(routed.Query)
	helper.Tk().MustQuery("SELECT * FROM target_db.v_r").Check(testkit.Rows("1"))
}

func TestViewRoutingReferenceCase(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()
	tk := helper.Tk()
	tk.MustExec("CREATE DATABASE source_db")
	tk.MustExec("CREATE DATABASE target_db")
	tk.MustExec("CREATE TABLE source_db.orders (id INT PRIMARY KEY)")
	tk.MustExec("INSERT INTO source_db.orders VALUES (7)")
	tk.MustExec("CREATE TABLE target_db.orders_r LIKE source_db.orders")
	tk.MustExec("INSERT INTO target_db.orders_r SELECT * FROM source_db.orders")
	for _, caseSensitive := range []bool{true, false} {
		mode := "insensitive"
		if caseSensitive {
			mode = "sensitive"
		}
		router := newTestRouter(t, caseSensitive, []*config.DispatchRule{{
			Matcher: []string{"source_db.orders", "source_db.v"}, TargetSchema: "target_db", TargetTable: "{table}_r",
		}})
		for _, reference := range []string{"source_db.ORDERS.id", "SOURCE_DB.orders.id", "ORDERS.id", "source_db.ORDERS.*", "ORDERS.*"} {
			t.Run(reference+"/"+mode, func(t *testing.T) {
				ddl := helper.DDL2Event("CREATE VIEW source_db.v AS SELECT " + reference + " FROM source_db.orders")
				tk.MustQuery("SELECT * FROM source_db.v").Check(testkit.Rows("7"))
				routed, err := router.ApplyToDDLEvent(ddl)
				require.NoError(t, err)
				require.Contains(t, routed.Query, "SELECT `target_db`.`orders_r`.")
				tk.MustExec(routed.Query)
				tk.MustQuery("SELECT * FROM target_db.v_r").Check(testkit.Rows("7"))
				tk.MustExec("DROP VIEW target_db.v_r")
				tk.MustExec("DROP VIEW source_db.v")
			})
		}
	}
}

func TestViewCTECorrelatedScope(t *testing.T) {
	helper := event.NewEventTestHelper(t)
	defer helper.Close()
	tk := helper.Tk()
	for _, schema := range []string{"source_db", "other_db", "target_db", "other_target"} {
		tk.MustExec("CREATE DATABASE " + schema)
	}
	for _, table := range []string{"source_db.t", "target_db.t_r"} {
		tk.MustExec("CREATE TABLE " + table + " (id INT PRIMARY KEY)")
		tk.MustExec("INSERT INTO " + table + " VALUES (1), (2)")
	}
	for _, table := range []string{"other_db.t", "other_target.t_r"} {
		tk.MustExec("CREATE TABLE " + table + " (id INT PRIMARY KEY)")
		tk.MustExec("INSERT INTO " + table + " VALUES (1)")
	}
	router := newTestRouter(t, false, []*config.DispatchRule{
		{Matcher: []string{"source_db.*"}, TargetSchema: "target_db", TargetTable: "{table}_r"},
		{Matcher: []string{"other_db.*"}, TargetSchema: "other_target", TargetTable: "{table}_r"},
	})
	for _, tc := range []struct{ name, body string }{
		{"table", "WITH c AS (SELECT t.id AS id) SELECT 1 FROM other_db.t JOIN c ON c.id = other_db.t.id"},
		{"derived", "SELECT 1 FROM other_db.t JOIN (SELECT t.id AS id) AS c ON c.id = other_db.t.id"},
		{"lateral", "SELECT 1 FROM other_db.t JOIN LATERAL (SELECT t.id AS id) AS c ON c.id = other_db.t.id WHERE c.id = source_db.t.id"},
		{"lateral before same named table", "SELECT 1 FROM other_db.t AS o JOIN LATERAL (SELECT t.id AS id) AS c ON c.id = o.id JOIN other_db.t ON other_db.t.id = c.id"},
		{"alias", "WITH c AS (SELECT t.id AS id) SELECT 1 FROM other_db.t AS t JOIN c ON c.id = t.id"},
		{"nested", "WITH c AS (WITH d AS (SELECT t.id AS id) SELECT id FROM d) SELECT 1 FROM other_db.t JOIN c ON c.id = other_db.t.id"},
		{"union", "WITH c AS (SELECT t.id AS id) SELECT 1 FROM other_db.t JOIN c ON c.id = other_db.t.id UNION ALL SELECT 1 FROM c WHERE id = 1"},
		{"recursive", "WITH RECURSIVE c(id) AS (SELECT t.id UNION ALL SELECT id + 1 FROM c WHERE id < 1) SELECT 1 FROM other_db.t JOIN c ON c.id = other_db.t.id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ddl := helper.DDL2Event("CREATE VIEW source_db.v AS SELECT t.id FROM source_db.t WHERE EXISTS (" + tc.body + ")")
			tk.MustQuery("SELECT * FROM source_db.v ORDER BY id").Check(testkit.Rows("1"))
			tk.MustExec("DROP VIEW source_db.v")
			normalized, err := event.NormalizeCreateViewQueryWithStoredSelect(ddl.Query, ddl.TableInfo.View.SelectStmt, "source_db", nil)
			require.NoError(t, err)
			for _, mode := range []string{"normalize", "route", "normalize then route"} {
				t.Run(mode, func(t *testing.T) {
					copyDDL := *ddl
					view := "source_db.v"
					if mode != "route" {
						copyDDL.Query = normalized
					}
					if mode != "normalize" {
						routed, err := router.ApplyToDDLEvent(&copyDDL)
						require.NoError(t, err)
						copyDDL = *routed
						view = "target_db.v_r"
					}
					tk.MustExec(copyDDL.Query)
					tk.MustQuery("SELECT * FROM " + view + " ORDER BY id").Check(testkit.Rows("1"))
					tk.MustExec("DROP VIEW " + view)
				})
			}
		})
	}
}
