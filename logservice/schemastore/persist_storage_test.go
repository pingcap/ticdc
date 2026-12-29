// Copyright 2024 PingCAP, Inc.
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

package schemastore

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/golang/mock/gomock"
	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/logservice/schemastore/mock"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestApplyDDLJobs(t *testing.T) {
	type PhysicalTableQueryTestCase struct {
		snapTs      uint64
		tableFilter filter.Filter
		result      []commonEvent.Table // order doesn't matter
	}
	type FetchTableDDLEventsTestCase struct {
		tableID     int64
		tableFilter filter.Filter
		startTs     uint64
		endTs       uint64
		result      []commonEvent.DDLEvent // Note: not all fields in DDLEvent are compared
	}
	type FetchTableTriggerDDLEventsTestCase struct {
		tableFilter filter.Filter
		startTs     uint64
		limit       int
		result      []commonEvent.DDLEvent // Note: not all fields in DDLEvent are compared
	}
	testCases := []struct {
		testName                    string
		initailDBInfos              []mockDBInfo
		ddlJobs                     []*model.Job
		tableMap                    map[int64]*BasicTableInfo
		partitionMap                map[int64]BasicPartitionInfo
		databaseMap                 map[int64]*BasicDatabaseInfo
		tablesDDLHistory            map[int64][]uint64
		tableTriggerDDLHistory      []uint64
		physicalTableQueryTestCases []PhysicalTableQueryTestCase         // test cases for getAllPhysicalTables, nil means not check it
		fetchTableDDLEventsTestCase []FetchTableDDLEventsTestCase        // test cases for fetchTableDDLEvents, nil means not check it
		fetchTableTriggerDDLEvents  []FetchTableTriggerDDLEventsTestCase //	test cases for fetchTableTriggerDDLEvents, nil means not check it
	}{
		// test filter rules
		{
			testName:       "filter_rules",
			initailDBInfos: nil,
			ddlJobs: []*model.Job{
				buildCreateSchemaJobForTest(100, "filter", 1000),
				buildCreateTableJobForTest(100, 200, "t1", 1010), // create table 200
				buildCreateTableJobForTest(100, 201, "t2", 1020), // create table 201
				buildCreateSchemaJobForTest(101, "haha", 2000),
				buildCreateTableJobForTest(101, 202, "t2", 2010), // create table 202
			},
			tableMap: map[int64]*BasicTableInfo{
				200: {
					SchemaID: 100,
					Name:     "t1",
				},
				201: {
					SchemaID: 100,
					Name:     "t2",
				},
				202: {
					SchemaID: 101,
					Name:     "t2",
				},
			},
			partitionMap: map[int64]BasicPartitionInfo{},
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {
					Name: "filter",
					Tables: map[int64]bool{
						200: true,
						201: true,
					},
				},
				101: {
					Name: "haha",
					Tables: map[int64]bool{
						202: true,
					},
				},
			},
			tablesDDLHistory: map[int64][]uint64{
				200: {1010},
				201: {1020},
				202: {2010},
			},
			tableTriggerDDLHistory:      []uint64{1000, 1010, 1020, 2000, 2010},
			physicalTableQueryTestCases: nil,
			fetchTableDDLEventsTestCase: []FetchTableDDLEventsTestCase{
				{
					tableID:     200,
					tableFilter: buildTableFilterByNameForTest("filter", "t1"),
					startTs:     999,
					endTs:       3000,
					result: []commonEvent.DDLEvent{
						{
							SchemaID:   100,
							Type:       byte(model.ActionCreateTable),
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{common.DDLSpanTableID},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   200,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "filter",
										TableName:  "t1",
									},
								},
							},
						},
					},
				},
			},
			fetchTableTriggerDDLEvents: []FetchTableTriggerDDLEventsTestCase{
				{
					tableFilter: buildTableFilterByNameForTest("filter", "t1"),
					startTs:     999,
					limit:       10,
					result: []commonEvent.DDLEvent{
						{
							SchemaID:   100,
							Type:       byte(model.ActionCreateSchema),
							FinishedTs: 1000,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{common.DDLSpanTableID},
							},
						},
						{
							SchemaID:   100,
							Type:       byte(model.ActionCreateTable),
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{common.DDLSpanTableID},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   200,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "filter",
										TableName:  "t1",
									},
								},
							},
						},
					},
				},
			},
		},
		// test drop schema can clear table info and partition info
		{
			"drop_schema",
			nil,
			func() []*model.Job {
				return []*model.Job{
					buildCreateSchemaJobForTest(100, "test", 1000),                                    // create schema 100
					buildCreateTableJobForTest(100, 200, "t1", 1010),                                  // create table 200
					buildCreatePartitionTableJobForTest(100, 300, "t1", []int64{301, 302, 303}, 1020), // create partition table 300
					buildDropSchemaJobForTest(100, 1030),                                              // drop schema 100
				}
			}(),
			nil,
			nil,
			nil,
			map[int64][]uint64{
				200: {1010, 1030},
				301: {1020, 1030},
				302: {1020, 1030},
				303: {1020, 1030},
			},
			[]uint64{1000, 1010, 1020, 1030},
			nil,
			nil,
			nil,
		},
		// test recover schema restores database and table metadata
		{
			"recover_schema",
			nil,
			func() []*model.Job {
				return []*model.Job{
					buildCreateSchemaJobForTest(100, "test", 1000),
					buildCreateTableJobForTest(100, 200, "t1", 1010),
					buildCreatePartitionTableJobForTest(100, 300, "pt", []int64{301, 302}, 1020),
					buildDropSchemaJobForTest(100, 1030),
					buildRecoverSchemaJobForTest(100, "test", []*model.TableInfo{
						newEligibleTableInfoForTest(200, "t1"),
						newEligiblePartitionTableInfoForTest(300, "pt", []model.PartitionDefinition{{ID: 301}, {ID: 302}}),
					}, 1040),
				}
			}(),
			map[int64]*BasicTableInfo{
				200: {SchemaID: 100, Name: "t1"},
				300: {SchemaID: 100, Name: "pt"},
			},
			map[int64]BasicPartitionInfo{
				300: {301: nil, 302: nil},
			},
			map[int64]*BasicDatabaseInfo{
				100: {
					Name:   "test",
					Tables: map[int64]bool{200: true, 300: true},
				},
			},
			map[int64][]uint64{
				200: {1010, 1030, 1040},
				301: {1020, 1030, 1040},
				302: {1020, 1030, 1040},
			},
			[]uint64{1000, 1010, 1020, 1030, 1040},
			nil,
			nil,
			[]FetchTableTriggerDDLEventsTestCase{
				{
					tableFilter: buildTableFilterByNameForTest("test", "t1"),
					startTs:     1039,
					limit:       1,
					result: []commonEvent.DDLEvent{
						{
							SchemaID:   100,
							Type:       byte(model.ActionRecoverSchema),
							FinishedTs: 1040,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{common.DDLSpanTableID},
							},
							NeedAddedTables: []commonEvent.Table{
								{SchemaID: 100, TableID: 200, Splitable: true},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{{SchemaName: "test", TableName: "t1"}},
							},
						},
					},
				},
			},
		},
		// test recover an empty schema after reloading persisted DDL events
		{
			"recover_empty_schema",
			nil,
			[]*model.Job{
				buildCreateSchemaJobForTest(100, "test", 1000),
				buildDropSchemaJobForTest(100, 1010),
				buildRecoverSchemaJobForTest(100, "test", nil, 1020),
			},
			nil,
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name:   "test",
					Tables: map[int64]bool{},
				},
			},
			nil,
			[]uint64{1000, 1010, 1020},
			nil,
			nil,
			nil,
		},
		// test a recovered schema can be dropped again
		{
			"recover_schema_then_drop_schema",
			nil,
			func() []*model.Job {
				return []*model.Job{
					buildCreateSchemaJobForTest(100, "test", 1000),
					buildCreateTableJobForTest(100, 200, "t1", 1010),
					buildDropSchemaJobForTest(100, 1020),
					buildRecoverSchemaJobForTest(100, "test", []*model.TableInfo{
						newEligibleTableInfoForTest(200, "t1"),
					}, 1030),
					buildDropSchemaJobForTest(100, 1040),
				}
			}(),
			nil,
			nil,
			nil,
			map[int64][]uint64{
				200: {1010, 1020, 1030, 1040},
			},
			[]uint64{1000, 1010, 1020, 1030, 1040},
			nil,
			nil,
			nil,
		},
		// test create table/drop table/truncate table
		{
			"create_drop_truncate_table",
			nil,
			func() []*model.Job {
				return []*model.Job{
					buildCreateSchemaJobForTest(100, "test", 1000),          // create schema 100
					buildCreateTableJobForTest(100, 200, "t1", 1010),        // create table 200
					buildCreateTableJobForTest(100, 201, "t2", 1020),        // create table 201
					buildDropTableJobForTest(100, 201, 1030),                // drop table 201
					buildTruncateTableJobForTest(100, 200, 202, "t1", 1040), // truncate table 200 to 202
				}
			}(),
			map[int64]*BasicTableInfo{
				202: {
					SchemaID: 100,
					Name:     "t1",
				},
			},
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						202: true,
					},
				},
			},
			map[int64][]uint64{
				200: {1010, 1040},
				201: {1020, 1030},
				202: {1040},
			},
			[]uint64{1000, 1010, 1020, 1030, 1040},
			[]PhysicalTableQueryTestCase{
				{
					snapTs: 1010,
					result: []commonEvent.Table{
						{
							SchemaID:  100,
							TableID:   200,
							Splitable: true,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
					},
				},
				{
					snapTs: 1020,
					result: []commonEvent.Table{
						{
							SchemaID:  100,
							TableID:   200,
							Splitable: true,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
						{
							SchemaID:  100,
							TableID:   201,
							Splitable: true,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t2",
							},
						},
					},
				},
				{
					snapTs:      1040,
					tableFilter: buildTableFilterByNameForTest("test", "t1"),
					result: []commonEvent.Table{
						{
							SchemaID:  100,
							TableID:   202,
							Splitable: true,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
					},
				},
				{
					snapTs:      1040,
					tableFilter: buildTableFilterByNameForTest("test", "t2"),
					result:      []commonEvent.Table{},
				},
			},
			nil,
			[]FetchTableTriggerDDLEventsTestCase{
				{
					startTs: 1000,
					limit:   100,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionCreateTable),
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   200,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
						},
						{
							Type:       byte(model.ActionCreateTable),
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   201,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t2",
									},
								},
							},
						},
						{
							Type:       byte(model.ActionDropTable),
							FinishedTs: 1030,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 201},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{201},
							},
							TableNameChange: &commonEvent.TableNameChange{
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t2",
									},
								},
							},
							Query: "DROP TABLE `test`.`t2`",
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t2"},
							},
						},
						{
							Type:       byte(model.ActionTruncateTable),
							FinishedTs: 1040,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 200},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   202,
									Splitable: true,
								},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{200},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
			},
		},
		// test create table/drop table for partition table
		{
			"drop_partition_table",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildCreatePartitionTableJobForTest(100, 200, "t1", []int64{301, 302, 303}, 1010), // create table 200
					buildDropPartitionTableJobForTest(100, 200, "t1", []int64{301, 302, 303}, 1020),   // drop table 200
				}
			}(),
			map[int64]*BasicTableInfo{},
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name:   "test",
					Tables: map[int64]bool{},
				},
			},
			map[int64][]uint64{
				301: {1010, 1020},
				302: {1010, 1020},
				303: {1010, 1020},
			},
			[]uint64{1010, 1020},
			nil,
			nil,
			[]FetchTableTriggerDDLEventsTestCase{
				{
					startTs: 1000,
					limit:   100,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionCreateTable),
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   301,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   302,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   303,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
						},
						{
							Type:       byte(model.ActionDropTable),
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 301, 302, 303},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{301, 302, 303},
							},
							TableNameChange: &commonEvent.TableNameChange{
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
							Query: "DROP TABLE `test`.`t1`",
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
			},
		},
		// test partition table related ddl
		{
			"partition_table",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
					tables: []*model.TableInfo{
						{
							ID:        200,
							Name:      ast.NewCIStr("t1"),
							Partition: buildPartitionDefinitionsForTest([]int64{201, 202, 203}),
						},
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildTruncatePartitionTableJobForTest(100, 200, 300, "t1", []int64{204, 205, 206}, 1020), // truncate partition table 200 to 300
					buildAddPartitionJobForTest(100, 300, "t1", []int64{204, 205, 206, 207}, 1030),           // add partition 207
					buildDropPartitionJobForTest(100, 300, "t1", []int64{205, 206, 207}, 1040),               // drop partition 204
					buildTruncatePartitionJobForTest(100, 300, "t1", []int64{206, 207, 208}, 1050),           // truncate partition 205 to 208
				}
			}(),
			map[int64]*BasicTableInfo{
				300: {
					SchemaID: 100,
					Name:     "t1",
				},
			},
			map[int64]BasicPartitionInfo{
				300: {
					206: nil,
					207: nil,
					208: nil,
				},
			},
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						300: true,
					},
				},
			},
			map[int64][]uint64{
				201: {1020},
				202: {1020},
				203: {1020},
				204: {1020, 1030, 1040},
				205: {1020, 1030, 1040, 1050},
				206: {1020, 1030, 1040, 1050},
				207: {1030, 1040, 1050},
				208: {1050},
			},
			[]uint64{1020, 1030, 1040, 1050},
			[]PhysicalTableQueryTestCase{
				{
					snapTs: 1010,
					result: []commonEvent.Table{
						{
							SchemaID:  100,
							TableID:   201,
							Splitable: false,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
						{
							SchemaID:  100,
							TableID:   202,
							Splitable: false,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
						{
							SchemaID:  100,
							TableID:   203,
							Splitable: false,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
					},
				},
				{
					snapTs: 1050,
					result: []commonEvent.Table{
						{
							SchemaID:  100,
							TableID:   206,
							Splitable: true,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
						{
							SchemaID:  100,
							TableID:   207,
							Splitable: true,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
						{
							SchemaID:  100,
							TableID:   208,
							Splitable: true,
							SchemaTableName: &commonEvent.SchemaTableName{
								SchemaName: "test",
								TableName:  "t1",
							},
						},
					},
				},
			},
			[]FetchTableDDLEventsTestCase{
				{
					tableID: 207,
					startTs: 1030,
					endTs:   1050,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionDropTablePartition),
							FinishedTs: 1040,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 204, 205, 206, 207},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{204},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(model.ActionTruncateTablePartition),
							FinishedTs: 1050,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 205, 206, 207},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{205},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   208,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
			},
			[]FetchTableTriggerDDLEventsTestCase{
				{
					startTs: 999,
					limit:   1,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionTruncateTable),
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 201, 202, 203},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{201, 202, 203},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   204,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   205,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   206,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
				{
					startTs: 1000,
					limit:   10,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionTruncateTable),
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 201, 202, 203},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{201, 202, 203},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   204,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   205,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   206,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(model.ActionAddTablePartition),
							FinishedTs: 1030,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 204, 205, 206},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   207,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(model.ActionDropTablePartition),
							FinishedTs: 1040,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 204, 205, 206, 207},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{204},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(model.ActionTruncateTablePartition),
							FinishedTs: 1050,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 205, 206, 207},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{205},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   208,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
			},
		},
		// test exchange partition
		{
			"exchange_table_partition",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
				},
				{
					dbInfo: &model.DBInfo{
						ID:   105,
						Name: ast.NewCIStr("test2"),
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildCreatePartitionTableJobForTest(100, 200, "t1", []int64{201, 202, 203}, 1010),   // create partition table 200
					buildCreateTableJobForTest(105, 300, "t2", 1020),                                    // create table 300
					buildExchangePartitionJobForTest(105, 300, 200, "t1", []int64{201, 202, 300}, 1030), // exchange partition 203 with table 300
				}
			}(),
			map[int64]*BasicTableInfo{
				200: {
					SchemaID: 100,
					Name:     "t1",
				},
				203: {
					SchemaID: 105,
					Name:     "t2",
				},
			},
			map[int64]BasicPartitionInfo{
				200: {
					201: nil,
					202: nil,
					300: nil,
				},
			},
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						200: true,
					},
				},
				105: {
					Name: "test2",
					Tables: map[int64]bool{
						203: true,
					},
				},
			},
			map[int64][]uint64{
				300: {1020, 1030},
				201: {1010},
				202: {1010},
				203: {1010, 1030},
			},
			[]uint64{1010, 1020, 1030},
			nil,
			[]FetchTableDDLEventsTestCase{
				{
					tableID: 203,
					startTs: 1010,
					endTs:   1030,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionExchangeTablePartition),
							FinishedTs: 1030,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{203, 300, 0},
							},
							UpdatedSchemas: []commonEvent.SchemaIDChange{
								{
									TableID:     300,
									OldSchemaID: 105,
									NewSchemaID: 100,
								},
								{
									TableID:     203,
									OldSchemaID: 100,
									NewSchemaID: 105,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
								{SchemaName: "test2", TableName: "t2"},
							},
						},
					},
				},
				// normal table is filtered out
				{
					tableID:     203,
					tableFilter: buildTableFilterByNameForTest("test", "t1"),
					startTs:     1010,
					endTs:       1030,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionExchangeTablePartition),
							FinishedTs: 1030,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{203, 0},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{203},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   300,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
				// partition table is filtered out
				{
					tableID:     300,
					tableFilter: buildTableFilterByNameForTest("test2", "t2"),
					startTs:     1020,
					endTs:       1030,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionExchangeTablePartition),
							FinishedTs: 1030,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{300, 0},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{300},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  105,
									TableID:   203,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test2", TableName: "t2"},
							},
						},
					},
				},
			},
			nil,
		},
		// test rename table
		{
			"rename_table",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
				},
				{
					dbInfo: &model.DBInfo{
						ID:   105,
						Name: ast.NewCIStr("test2"),
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildCreateTableJobForTest(100, 300, "t1", 1010), // create table 300
					buildRenameTableJobForTest(105, 300, "t2", 1020, &model.InvolvingSchemaInfo{
						Database: "test",
						Table:    "t1",
					}), // rename table 300 to schema 105
					buildRenameTableJobForTest(105, 300, "t3", 1030, &model.InvolvingSchemaInfo{
						Database: "test2",
						Table:    "t2",
					}), // rename table 300 in the same schema
					// rename table 300 to schema 105 with the same name again
					// check comments in buildPersistedDDLEventForRenameTable to see why this would happen
					buildRenameTableJobForTest(105, 300, "t3", 1040, nil),
				}
			}(),
			map[int64]*BasicTableInfo{
				300: {
					SchemaID: 105,
					Name:     "t3",
				},
			},
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name:   "test",
					Tables: map[int64]bool{},
				},
				105: {
					Name: "test2",
					Tables: map[int64]bool{
						300: true,
					},
				},
			},
			map[int64][]uint64{
				300: {1010, 1020, 1030, 1040},
			},
			[]uint64{1010, 1020, 1030, 1040},
			nil,
			[]FetchTableDDLEventsTestCase{
				{
					tableID: 300,
					startTs: 1010,
					endTs:   1030,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTable),
							Query:      "RENAME TABLE `test`.`t1` TO `test2`.`t2`",
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 300},
							},
							UpdatedSchemas: []commonEvent.SchemaIDChange{
								{
									TableID:     300,
									OldSchemaID: 100,
									NewSchemaID: 105,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test2",
										TableName:  "t2",
									},
								},
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(model.ActionRenameTable),
							Query:      "RENAME TABLE `test2`.`t2` TO `test2`.`t3`",
							FinishedTs: 1030,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 300},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test2",
										TableName:  "t3",
									},
								},
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test2",
										TableName:  "t2",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test2", TableName: "t2"},
							},
						},
					},
				},
				// test filter: after rename, the table is filtered out
				{
					tableID:     300,
					tableFilter: buildTableFilterByNameForTest("test", "*"),
					startTs:     1010,
					endTs:       1020,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTable),
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 300},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{300},
							},
							TableNameChange: &commonEvent.TableNameChange{
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
			},
			[]FetchTableTriggerDDLEventsTestCase{
				// test filter: before rename, the table is filtered out, so only table trigger can get the event
				{
					tableFilter: buildTableFilterByNameForTest("test2", "*"),
					startTs:     1010,
					limit:       1,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTable),
							FinishedTs: 1020,
							// This is an error event, so other fields are not set
							// TODO: check error
						},
					},
				},
				// test filter: the table is always filtered out
				{
					tableFilter: buildTableFilterByNameForTest("test3", "*"),
					startTs:     1010,
					limit:       10,
					result:      nil,
				},
			},
		},
		// test rename partition table
		{
			"rename_partition_table",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
				},
				{
					dbInfo: &model.DBInfo{
						ID:   105,
						Name: ast.NewCIStr("test2"),
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildCreatePartitionTableJobForTest(100, 300, "t1", []int64{301, 302, 303}, 1010), // create table 300
					buildRenamePartitionTableJobForTest(105, 300, "t2", []int64{301, 302, 303}, 1020), // rename table 300 to schema 105
				}
			}(),
			map[int64]*BasicTableInfo{
				300: {
					SchemaID: 105,
					Name:     "t2",
				},
			},
			map[int64]BasicPartitionInfo{
				300: {
					301: nil,
					302: nil,
					303: nil,
				},
			},
			map[int64]*BasicDatabaseInfo{
				100: {
					Name:   "test",
					Tables: map[int64]bool{},
				},
				105: {
					Name: "test2",
					Tables: map[int64]bool{
						300: true,
					},
				},
			},
			map[int64][]uint64{
				301: {1010, 1020},
				302: {1010, 1020},
				303: {1010, 1020},
			},
			[]uint64{1010, 1020},
			nil,
			[]FetchTableDDLEventsTestCase{
				{
					tableID: 301,
					startTs: 1010,
					endTs:   1020,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTable),
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 301, 302, 303},
							},
							UpdatedSchemas: []commonEvent.SchemaIDChange{
								{
									TableID:     301,
									OldSchemaID: 100,
									NewSchemaID: 105,
								},
								{
									TableID:     302,
									OldSchemaID: 100,
									NewSchemaID: 105,
								},
								{
									TableID:     303,
									OldSchemaID: 100,
									NewSchemaID: 105,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test2",
										TableName:  "t2",
									},
								},
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
				// test filter: after rename, the table is filtered out
				{
					tableID:     301,
					tableFilter: buildTableFilterByNameForTest("test", "*"),
					startTs:     1010,
					endTs:       1020,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTable),
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 301, 302, 303},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{301, 302, 303},
							},
							TableNameChange: &commonEvent.TableNameChange{
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
			},
			[]FetchTableTriggerDDLEventsTestCase{
				// test filter: before rename, the table is filtered out, so only table trigger can get the event
				{
					tableFilter: buildTableFilterByNameForTest("test2", "*"),
					startTs:     1010,
					limit:       10,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTable),
							FinishedTs: 1020,
							// TODO: check error
						},
					},
				},
			},
		},
		// test rename tables
		{
			"rename_tables",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
					tables: []*model.TableInfo{
						{
							ID:   200,
							Name: ast.NewCIStr("t1"),
						},
						{
							ID:   201,
							Name: ast.NewCIStr("t2"),
						},
					},
				},
				{
					dbInfo: &model.DBInfo{
						ID:   105,
						Name: ast.NewCIStr("test2"),
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildRenameTablesJobForTest(
						[]int64{100, 100},
						[]int64{100, 105},
						[]int64{200, 201},
						[]string{"test", "test"},
						[]string{"t1", "t2"},
						[]string{"t101", "t102"},
						1010), // rename table 200, 201
				}
			}(),
			map[int64]*BasicTableInfo{
				200: {
					SchemaID: 100,
					Name:     "t101",
				},
				201: {
					SchemaID: 105,
					Name:     "t102",
				},
			},
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						200: true,
					},
				},
				105: {
					Name: "test2",
					Tables: map[int64]bool{
						201: true,
					},
				},
			},
			map[int64][]uint64{
				200: {1010},
				201: {1010},
			},
			[]uint64{1010},
			nil,
			[]FetchTableDDLEventsTestCase{
				{
					tableID: 200,
					startTs: 1000,
					endTs:   1010,
					result: []commonEvent.DDLEvent{
						{
							Type: byte(model.ActionRenameTables),
							// Query:      "RENAME TABLE `test`.`t1` TO `test`.`t101`;RENAME TABLE `test`.`t2` TO `test2`.`t102`;",
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 200, 201},
							},
							UpdatedSchemas: []commonEvent.SchemaIDChange{
								{
									TableID:     201,
									OldSchemaID: 100,
									NewSchemaID: 105,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t101",
									},
									{
										SchemaName: "test2",
										TableName:  "t102",
									},
								},
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
									{
										SchemaName: "test",
										TableName:  "t2",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
								{SchemaName: "test", TableName: "t2"},
							},
						},
					},
				},
				// test filter: after rename, t102 is filtered out
				{
					tableID:     200,
					tableFilter: buildTableFilterByNameForTest("test", "*"),
					startTs:     1000,
					endTs:       1010,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTables),
							Query:      "RENAME TABLE `test`.`t1` TO `test`.`t101`;RENAME TABLE `test`.`t2` TO `test2`.`t102`;",
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 200, 201},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{201},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t101",
									},
								},
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
									{
										SchemaName: "test",
										TableName:  "t2",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
								{SchemaName: "test", TableName: "t2"},
							},
						},
					},
				},
				// test filter: after rename, t102 is filtered out
				{
					tableID:     200,
					tableFilter: buildTableFilterByNameForTest("test", "*"),
					startTs:     1000,
					endTs:       1010,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTables),
							Query:      "RENAME TABLE `test`.`t1` TO `test`.`t101`;RENAME TABLE `test`.`t2` TO `test2`.`t102`;",
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 200, 201},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{201},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t101",
									},
								},
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
									{
										SchemaName: "test",
										TableName:  "t2",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
								{SchemaName: "test", TableName: "t2"},
							},
						},
					},
				},
				// test filter: only test.t1 is qualified and is filtered out after rename
				// {
				// 	tableID:     200,
				// 	tableFilter: buildTableFilterByNameForTest("test", "t1"),
				// 	startTs:     1000,
				// 	endTs:       1010,
				// 	result: []commonEvent.DDLEvent{
				// 		{
				// 			Type:       byte(model.ActionRenameTables),
				// 			Query:      "RENAME TABLE `test`.`t1` TO `test`.`t101`;",
				// 			FinishedTs: 1010,
				// 			BlockedTables: &commonEvent.InfluencedTables{
				// 				InfluenceType: commonEvent.InfluenceTypeNormal,
				// 				TableIDs:      []int64{0, 200},
				// 			},
				// 			NeedDroppedTables: &commonEvent.InfluencedTables{
				// 				InfluenceType: commonEvent.InfluenceTypeNormal,
				// 				TableIDs:      []int64{200},
				// 			},
				// 			TableNameChange: &commonEvent.TableNameChange{
				// 				DropName: []commonEvent.SchemaTableName{
				// 					{
				// 						SchemaName: "test",
				// 						TableName:  "t1",
				// 					},
				// 				},
				// 			},
				// 		},
				// 	},
				// },
			},
			nil,
		},
		// test rename tables to swap names
		{
			"rename_tables_to_swap_names",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
					tables: []*model.TableInfo{
						{
							ID:   200,
							Name: ast.NewCIStr("t1"),
						},
						{
							ID:   201,
							Name: ast.NewCIStr("t2"),
						},
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildRenameTablesJobForTest(
						[]int64{100, 100},
						[]int64{100, 100},
						[]int64{200, 201},
						[]string{"test", "test"},
						[]string{"t1", "t2"},
						[]string{"t2", "t1"},
						1010), // rename table 200 to t2, 201 to t1
				}
			}(),
			map[int64]*BasicTableInfo{
				200: {
					SchemaID: 100,
					Name:     "t2",
				},
				201: {
					SchemaID: 100,
					Name:     "t1",
				},
			},
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						200: true,
						201: true,
					},
				},
			},
			map[int64][]uint64{
				200: {1010},
				201: {1010},
			},
			[]uint64{1010},
			nil,
			[]FetchTableDDLEventsTestCase{
				{
					tableID: 200,
					startTs: 1000,
					endTs:   1010,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionRenameTables),
							FinishedTs: 1010,
							// Query:      "RENAME TABLE `test`.`t1` TO `test`.`t2`;RENAME TABLE `test`.`t2` TO `test`.`t1`;",
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 200, 201},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
									{
										SchemaName: "test",
										TableName:  "t2",
									},
								},
								DropName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
									{
										SchemaName: "test",
										TableName:  "t2",
									},
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
								{SchemaName: "test", TableName: "t2"},
							},
						},
					},
				},
			},
			nil,
		},
		// test complex rename tables and ignore-ts filter
		// TODO: this DDL is not supported now, add it later
		// {
		// 	"complex rename and ignore-ts filter",
		// 	[]mockDBInfo{
		// 		{
		// 			dbInfo: &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")},
		// 			tables: []*model.TableInfo{
		// 				{ID: 200, Name: ast.NewCIStr("a")},
		// 				{ID: 201, Name: ast.NewCIStr("b")},
		// 			},
		// 		},
		// 	},
		// 	func() []*model.Job {
		// 		return []*model.Job{
		// 			// This job simulates `RENAME TABLE a to c, b to a, c to b`
		// 			// which is effectively swapping table a and b's names.
		// 			buildRenameTablesJobForTest(
		// 				[]int64{100, 100},        // oldSchemaIDs
		// 				[]int64{100, 100},        // newSchemaIDs
		// 				[]int64{200, 201},        // tableIDs
		// 				[]string{"test", "test"}, // oldSchemaNames
		// 				[]string{"a", "b"},       // oldTableNames
		// 				[]string{"b", "a"},       // newTableNames
		// 				1010,
		// 			),
		// 		}
		// 	}(),
		// 	map[int64]*BasicTableInfo{
		// 		200: {SchemaID: 100, Name: "b"},
		// 		201: {SchemaID: 100, Name: "a"},
		// 	},
		// 	nil, // partitionMap
		// 	map[int64]*BasicDatabaseInfo{
		// 		100: {
		// 			Name:   "test",
		// 			Tables: map[int64]bool{200: true, 201: true},
		// 		},
		// 	},
		// 	map[int64][]uint64{
		// 		200: {1010},
		// 		201: {1010},
		// 	},
		// 	[]uint64{1010},
		// 	nil, // physicalTableQueryTestCases
		// 	nil, // fetchTableDDLEventsTestCase
		// 	[]FetchTableTriggerDDLEventsTestCase{
		// 		// Case 1: Without filter, DDL event should be fetched.
		// 		{
		// 			startTs: 1000,
		// 			limit:   10,
		// 			result: []commonEvent.DDLEvent{
		// 				{
		// 					Type:       byte(model.ActionRenameTables),
		// 					FinishedTs: 1010,
		// 					BlockedTables: &commonEvent.InfluencedTables{
		// 						InfluenceType: commonEvent.InfluenceTypeNormal,
		// 						TableIDs:      []int64{0, 200, 201},
		// 					},
		// 					TableNameChange: &commonEvent.TableNameChange{
		// 						AddName: []commonEvent.SchemaTableName{
		// 							{SchemaName: "test", TableName: "a"},
		// 							{SchemaName: "test", TableName: "b"},
		// 						},
		// 						DropName: []commonEvent.SchemaTableName{
		// 							{SchemaName: "test", TableName: "a"},
		// 							{SchemaName: "test", TableName: "b"},
		// 						},
		// 					},
		// 				},
		// 			},
		// 		},
		// 		// Case 2: With ignore-txn-start-ts filter, DDL event should be ignored.
		// 		{
		// 			tableFilter: func() filter.Filter {
		// 				cfg := config.GetDefaultReplicaConfig()
		// 				cfg.Filter.IgnoreTxnStartTs = []uint64{1010}
		// 				f, err := filter.NewFilter(cfg.Filter, "UTC", false, false)
		// 				if err != nil {
		// 					panic("failed to create filter for test")
		// 				}
		// 				return f
		// 			}(),
		// 			startTs: 1000,
		// 			limit:   10,
		// 			result:  []commonEvent.DDLEvent{},
		// 		},
		// 	},
		// },
		// test create tables
		{
			"create_tables",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildCreateTablesJobForTest(100, []int64{301, 302, 303}, []string{"t1", "t2", "t3"}, 1010), // create table 301, 302, 303
					buildCreateTablesJobWithQueryForTest(
						100,
						[]int64{304, 305},
						[]string{"t4", "t5"},
						[]string{"CREATE TABLE t4 (COL1 VARBINARY(10) NOT NULL, PRIMARY KEY(COL1));", "CREATE TABLE t5 (COL2 ENUM('ABC','IRG','KT;J'), COL3 TINYINT(50) NOT NULL, PRIMARY KEY(COL3));"},
						1020), // create table 304, 305, 306 with query
				}
			}(),
			map[int64]*BasicTableInfo{
				301: {
					SchemaID: 100,
					Name:     "t1",
				},
				302: {
					SchemaID: 100,
					Name:     "t2",
				},
				303: {
					SchemaID: 100,
					Name:     "t3",
				},
				304: {
					SchemaID: 100,
					Name:     "t4",
				},
				305: {
					SchemaID: 100,
					Name:     "t5",
				},
			},
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						301: true,
						302: true,
						303: true,
						304: true,
						305: true,
					},
				},
			},
			map[int64][]uint64{
				301: {1010},
				302: {1010},
				303: {1010},
				304: {1020},
				305: {1020},
			},
			[]uint64{1010, 1020},
			nil,
			nil,
			[]FetchTableTriggerDDLEventsTestCase{
				{
					startTs: 1000,
					limit:   10,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionCreateTables),
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   301,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   302,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   303,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
									{
										SchemaName: "test",
										TableName:  "t2",
									},
									{
										SchemaName: "test",
										TableName:  "t3",
									},
								},
							},
						},
						{
							Type:       byte(model.ActionCreateTables),
							FinishedTs: 1020,
							Query:      "CREATE TABLE `t4` (`COL1` VARBINARY(10) NOT NULL,PRIMARY KEY(`COL1`));CREATE TABLE `t5` (`COL2` ENUM('ABC','IRG','KT;J'),`COL3` TINYINT(50) NOT NULL,PRIMARY KEY(`COL3`));",
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   304,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   305,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t4",
									},
									{
										SchemaName: "test",
										TableName:  "t5",
									},
								},
							},
						},
					},
				},
				// filter t2 and t3
				{
					tableFilter: buildTableFilterByNameForTest("test", "t1"),
					startTs:     1000,
					limit:       1,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionCreateTables),
							FinishedTs: 1010,
							Query:      "CREATE TABLE `t1` (`a` INT PRIMARY KEY);",
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   301,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
						},
					},
				},
			},
		},
		// test create tables for partition table
		{
			"create_partition_tables",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildCreatePartitionTablesJobForTest(100,
						[]int64{300, 400, 500},
						[]string{"t1", "t2", "t3"},
						[][]int64{{301, 302, 303}, {401, 402, 403}, {501, 502, 503}},
						1010), // create table 301, 302, 303
				}
			}(),
			map[int64]*BasicTableInfo{
				300: {
					SchemaID: 100,
					Name:     "t1",
				},
				400: {
					SchemaID: 100,
					Name:     "t2",
				},
				500: {
					SchemaID: 100,
					Name:     "t3",
				},
			},
			map[int64]BasicPartitionInfo{
				300: {
					301: nil,
					302: nil,
					303: nil,
				},
				400: {
					401: nil,
					402: nil,
					403: nil,
				},
				500: {
					501: nil,
					502: nil,
					503: nil,
				},
			},
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						300: true,
						400: true,
						500: true,
					},
				},
			},
			map[int64][]uint64{
				301: {1010},
				302: {1010},
				303: {1010},
				401: {1010},
				402: {1010},
				403: {1010},
				501: {1010},
				502: {1010},
				503: {1010},
			},
			[]uint64{1010},
			nil,
			nil,
			[]FetchTableTriggerDDLEventsTestCase{
				{
					startTs: 1000,
					limit:   10,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionCreateTables),
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   301,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   302,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   303,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   401,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   402,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   403,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   501,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   502,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   503,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
									{
										SchemaName: "test",
										TableName:  "t2",
									},
									{
										SchemaName: "test",
										TableName:  "t3",
									},
								},
							},
						},
					},
				},
				// filter t2 and t3
				{
					tableFilter: buildTableFilterByNameForTest("test", "t1"),
					startTs:     1000,
					limit:       10,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionCreateTables),
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   301,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   302,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   303,
									Splitable: true,
								},
							},
							TableNameChange: &commonEvent.TableNameChange{
								AddName: []commonEvent.SchemaTableName{
									{
										SchemaName: "test",
										TableName:  "t1",
									},
								},
							},
						},
					},
				},
			},
		},
		// test alter/remove partitioning
		{
			"alter_remove_partitioning",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
					tables: []*model.TableInfo{
						{
							ID:   300,
							Name: ast.NewCIStr("t1"),
						},
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildAlterTablePartitioningJobForTest(100, 300, 301, []int64{501, 502, 503}, "t1", 1010), // alter table 300 partition
					buildAlterTablePartitioningJobForTest(100, 301, 302, []int64{504, 505, 506}, "t1", 1020), // alter table 301 partition
					buildRemovePartitioningJobForTest(100, 302, 303, "t1", 1030),                             // remove partition
				}
			}(),
			map[int64]*BasicTableInfo{
				303: {
					SchemaID: 100,
					Name:     "t1",
				},
			},
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						303: true,
					},
				},
			},
			map[int64][]uint64{
				300: {1010},
				303: {1030},
				501: {1010, 1020},
				502: {1010, 1020},
				503: {1010, 1020},
				504: {1020, 1030},
				505: {1020, 1030},
				506: {1020, 1030},
			},
			[]uint64{1010, 1020, 1030},
			nil,
			nil,
			[]FetchTableTriggerDDLEventsTestCase{
				{
					startTs: 1000,
					limit:   10,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionAlterTablePartitioning),
							FinishedTs: 1010,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 300},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{300},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   501,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   502,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   503,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(model.ActionAlterTablePartitioning),
							FinishedTs: 1020,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 501, 502, 503},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{501, 502, 503},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   504,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   505,
									Splitable: true,
								},
								{
									SchemaID:  100,
									TableID:   506,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(model.ActionRemovePartitioning),
							FinishedTs: 1030,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{0, 504, 505, 506},
							},
							NeedDroppedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{504, 505, 506},
							},
							NeedAddedTables: []commonEvent.Table{
								{
									SchemaID:  100,
									TableID:   303,
									Splitable: true,
								},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
			},
		},
		// trivial ddls
		// test add/drop primary key and alter index visibility for table
		// test modify table charset
		// test alter table ttl/remove ttl
		// test multi schema change
		// test add/drop column
		{
			"trivial_ddls",
			[]mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   100,
						Name: ast.NewCIStr("test"),
					},
					tables: []*model.TableInfo{
						{
							ID:   300,
							Name: ast.NewCIStr("t1"),
						},
					},
				},
			},
			func() []*model.Job {
				return []*model.Job{
					buildAddPrimaryKeyJobForTest(100, 300, 1010, &model.IndexInfo{
						ID:        500,
						Name:      ast.NewCIStr("idx1"),
						Table:     ast.NewCIStr("t1"),
						Primary:   true,
						Invisible: true,
					}),
					buildAlterIndexVisibilityJobForTest(100, 300, 1020, &model.IndexInfo{
						ID:        500,
						Name:      ast.NewCIStr("idx1"),
						Table:     ast.NewCIStr("t1"),
						Primary:   true,
						Invisible: false,
					}),
					buildDropPrimaryKeyJobForTest(100, 300, 1030),
					buildModifyTableCharsetJobForTest(100, 300, 1040, charset.CharsetUTF8MB4),
					buildAlterTTLJobForTest(100, 300, 1050),
					buildRemoveTTLJobForTest(100, 300, 1060),
					buildMultiSchemaChangeJobForTest(100, 300, 1080),
					buildAddColumnJobForTest(100, 300, 1090),
					buildDropColumnJobForTest(100, 300, 1100),
					buildCreateViewJobForTest(100, 1110),
					buildDropViewJobForTest(100, 1120),
					buildAddForeignKeyJobForTest(100, 300, 1130),
					buildAddFulltextIndexJobForTest(100, 300, 1140),
					buildCreateHybridIndexJobForTest(100, 300, 1150),
				}
			}(),
			map[int64]*BasicTableInfo{
				300: {
					SchemaID: 100,
					Name:     "t1",
				},
			},
			nil,
			map[int64]*BasicDatabaseInfo{
				100: {
					Name: "test",
					Tables: map[int64]bool{
						300: true,
					},
				},
			},
			map[int64][]uint64{
				300: {1010, 1020, 1030, 1040, 1050, 1060, 1080, 1090, 1100, 1110, 1130, 1140, 1150},
			},
			[]uint64{1010, 1110, 1120},
			nil,
			[]FetchTableDDLEventsTestCase{
				{
					tableID: 300,
					startTs: 1120,
					endTs:   1180,
					result: []commonEvent.DDLEvent{
						{
							Type:       byte(model.ActionAddForeignKey),
							FinishedTs: 1130,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{300},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(filter.ActionAddFullTextIndex),
							FinishedTs: 1140,
							TiDBOnly:   true,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{300},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
						{
							Type:       byte(filter.ActionCreateHybridIndex),
							FinishedTs: 1150,
							TiDBOnly:   true,
							BlockedTables: &commonEvent.InfluencedTables{
								InfluenceType: commonEvent.InfluenceTypeNormal,
								TableIDs:      []int64{300},
							},
							BlockedTableNames: []commonEvent.SchemaTableName{
								{SchemaName: "test", TableName: "t1"},
							},
						},
					},
				},
			},
			nil,
		},
	}

	for _, tt := range testCases {
		t.Run(tt.testName, func(t *testing.T) {
			t.Parallel()

			dbPath := fmt.Sprintf("/tmp/testdb-%s", t.Name())
			pStorage := newPersistentStorageForTest(dbPath, tt.initailDBInfos)
			checkState := func(fromDisk bool) {
				if (tt.tableMap != nil && !reflect.DeepEqual(tt.tableMap, pStorage.tableMap)) ||
					(tt.tableMap == nil && len(pStorage.tableMap) != 0) {
					log.Warn("tableMap not equal",
						zap.String("ddlJobs", formatDDLJobsForTest(tt.ddlJobs)), zap.Any("expected", tt.tableMap), zap.Any("actual", pStorage.tableMap), zap.Bool("fromDisk", fromDisk))
					t.Fatalf("tableMap not equal")
				}
				if (tt.partitionMap != nil && !reflect.DeepEqual(tt.partitionMap, pStorage.partitionMap)) ||
					(tt.partitionMap == nil && len(pStorage.partitionMap) != 0) {
					log.Warn("partitionMap not equal", zap.String("ddlJobs", formatDDLJobsForTest(tt.ddlJobs)), zap.Any("expected", tt.partitionMap), zap.Any("actual", pStorage.partitionMap), zap.Bool("fromDisk", fromDisk))
					t.Fatalf("partitionMap not equal")
				}
				if (tt.databaseMap != nil && !reflect.DeepEqual(tt.databaseMap, pStorage.databaseMap)) ||
					(tt.databaseMap == nil && len(pStorage.databaseMap) != 0) {
					log.Warn("databaseMap not equal", zap.String("ddlJobs", formatDDLJobsForTest(tt.ddlJobs)), zap.Any("expected", tt.databaseMap), zap.Any("actual", pStorage.databaseMap), zap.Bool("fromDisk", fromDisk))
					t.Fatalf("databaseMap not equal")
				}
				if (tt.tablesDDLHistory != nil && !reflect.DeepEqual(tt.tablesDDLHistory, pStorage.tablesDDLHistory)) ||
					(tt.tablesDDLHistory == nil && len(pStorage.tablesDDLHistory) != 0) {
					log.Warn("tablesDDLHistory not equal", zap.String("ddlJobs", formatDDLJobsForTest(tt.ddlJobs)), zap.Any("expected", tt.tablesDDLHistory), zap.Any("actual", pStorage.tablesDDLHistory), zap.Bool("fromDisk", fromDisk))
					t.Fatalf("tablesDDLHistory not equal")
				}
				if (tt.tableTriggerDDLHistory != nil && !reflect.DeepEqual(tt.tableTriggerDDLHistory, pStorage.tableTriggerDDLHistory)) ||
					(tt.tableTriggerDDLHistory == nil && len(pStorage.tableTriggerDDLHistory) != 0) {
					log.Warn("tableTriggerDDLHistory not equal", zap.String("ddlJobs", formatDDLJobsForTest(tt.ddlJobs)), zap.Any("expected", tt.tableTriggerDDLHistory), zap.Any("actual", pStorage.tableTriggerDDLHistory), zap.Bool("fromDisk", fromDisk))
					t.Fatalf("tableTriggerDDLHistory not equal")
				}
				for _, testCase := range tt.physicalTableQueryTestCases {
					allPhysicalTables, err := pStorage.getAllPhysicalTables(testCase.snapTs, testCase.tableFilter, nil)
					require.Nil(t, err)
					sort.Slice(allPhysicalTables, func(i, j int) bool {
						// SchemaID and TableID should be enough?
						if allPhysicalTables[i].SchemaID != allPhysicalTables[j].SchemaID {
							return allPhysicalTables[i].SchemaID < allPhysicalTables[j].SchemaID
						} else {
							return allPhysicalTables[i].TableID < allPhysicalTables[j].TableID
						}
					})
					sort.Slice(testCase.result, func(i, j int) bool {
						// SchemaID and TableID should be enough?
						if testCase.result[i].SchemaID != testCase.result[j].SchemaID {
							return testCase.result[i].SchemaID < testCase.result[j].SchemaID
						} else {
							return testCase.result[i].TableID < testCase.result[j].TableID
						}
					})
					if !reflect.DeepEqual(testCase.result, allPhysicalTables) {
						log.Warn("getAllPhysicalTables result wrong",
							zap.String("ddlJobs", formatDDLJobsForTest(tt.ddlJobs)),
							zap.Uint64("snapTs", testCase.snapTs),
							zap.Any("tableFilter", testCase.tableFilter),
							zap.Any("expected", testCase.result),
							zap.Any("actual", allPhysicalTables),
							zap.Bool("fromDisk", fromDisk))
						t.Fatalf("getAllPhysicalTables result wrong")
					}
				}
				checkDDLEvents := func(expected []commonEvent.DDLEvent, actual []commonEvent.DDLEvent) bool {
					if len(expected) != len(actual) {
						return false
					}
					for i := range expected {
						expectedDDLEvent := expected[i]
						actualDDLEvent := actual[i]
						if expectedDDLEvent.Type != actualDDLEvent.Type || expectedDDLEvent.FinishedTs != actualDDLEvent.FinishedTs {
							return false
						}
						// check query
						if expectedDDLEvent.Query != "" && expectedDDLEvent.Query != actualDDLEvent.Query {
							return false
						}
						// check BlockedTables
						if expectedDDLEvent.BlockedTables == nil && actualDDLEvent.BlockedTables != nil {
							return false
						}
						if expectedDDLEvent.BlockedTables != nil {
							if actualDDLEvent.BlockedTables == nil {
								return false
							}
							sort.Slice(expectedDDLEvent.BlockedTables.TableIDs, func(i, j int) bool {
								return expectedDDLEvent.BlockedTables.TableIDs[i] < expectedDDLEvent.BlockedTables.TableIDs[j]
							})
							sort.Slice(actualDDLEvent.BlockedTables.TableIDs, func(i, j int) bool {
								return actualDDLEvent.BlockedTables.TableIDs[i] < actualDDLEvent.BlockedTables.TableIDs[j]
							})
							if !reflect.DeepEqual(expectedDDLEvent.BlockedTables, actualDDLEvent.BlockedTables) {
								return false
							}
						}
						// check BlockedTableNames
						sort.Slice(expectedDDLEvent.BlockedTableNames, func(i, j int) bool {
							if expectedDDLEvent.BlockedTableNames[i].TableName != expectedDDLEvent.BlockedTableNames[j].TableName {
								return expectedDDLEvent.BlockedTableNames[i].TableName < expectedDDLEvent.BlockedTableNames[j].TableName
							}
							return expectedDDLEvent.BlockedTableNames[i].SchemaName < expectedDDLEvent.BlockedTableNames[j].SchemaName
						})
						sort.Slice(actualDDLEvent.BlockedTableNames, func(i, j int) bool {
							if actualDDLEvent.BlockedTableNames[i].TableName != actualDDLEvent.BlockedTableNames[j].TableName {
								return actualDDLEvent.BlockedTableNames[i].TableName < actualDDLEvent.BlockedTableNames[j].TableName
							}
							return actualDDLEvent.BlockedTableNames[i].SchemaName < actualDDLEvent.BlockedTableNames[j].SchemaName
						})
						if !reflect.DeepEqual(expectedDDLEvent.BlockedTableNames, actualDDLEvent.BlockedTableNames) {
							log.Warn("BlockedTableNames not equal",
								zap.String("DDLType", model.ActionType(expectedDDLEvent.Type).String()),
								zap.Uint64("TS", expectedDDLEvent.FinishedTs),
								zap.Any("expectedBlockedTableNames", expectedDDLEvent.BlockedTableNames),
								zap.Any("actualBlockedTableNames", actualDDLEvent.BlockedTableNames))
							return false
						}
						// check UpdatedSchemas
						sort.Slice(expectedDDLEvent.UpdatedSchemas, func(i, j int) bool {
							// TableID should be unique, so it is enough
							return expectedDDLEvent.UpdatedSchemas[i].TableID < expectedDDLEvent.UpdatedSchemas[j].TableID
						})
						sort.Slice(actualDDLEvent.UpdatedSchemas, func(i, j int) bool {
							// TableID should be unique, so it is enough
							return actualDDLEvent.UpdatedSchemas[i].TableID < actualDDLEvent.UpdatedSchemas[j].TableID
						})
						if !reflect.DeepEqual(expectedDDLEvent.UpdatedSchemas, actualDDLEvent.UpdatedSchemas) {
							return false
						}
						// check NeedDroppedTables
						if expectedDDLEvent.NeedDroppedTables == nil && actualDDLEvent.NeedDroppedTables != nil {
							return false
						}
						if expectedDDLEvent.NeedDroppedTables != nil {
							if actualDDLEvent.NeedDroppedTables == nil {
								return false
							}
							sort.Slice(expectedDDLEvent.NeedDroppedTables.TableIDs, func(i, j int) bool {
								return expectedDDLEvent.NeedDroppedTables.TableIDs[i] < expectedDDLEvent.NeedDroppedTables.TableIDs[j]
							})
							sort.Slice(actualDDLEvent.NeedDroppedTables.TableIDs, func(i, j int) bool {
								return actualDDLEvent.NeedDroppedTables.TableIDs[i] < actualDDLEvent.NeedDroppedTables.TableIDs[j]
							})
							if !reflect.DeepEqual(expectedDDLEvent.NeedDroppedTables, actualDDLEvent.NeedDroppedTables) {
								return false
							}
						}
						// check NeedAddedTables
						sort.Slice(expectedDDLEvent.NeedAddedTables, func(i, j int) bool {
							// TableID should be unique, so it is enough
							return expectedDDLEvent.NeedAddedTables[i].TableID < expectedDDLEvent.NeedAddedTables[j].TableID
						})
						sort.Slice(actualDDLEvent.NeedAddedTables, func(i, j int) bool {
							// TableID should be unique, so it is enough
							return actualDDLEvent.NeedAddedTables[i].TableID < actualDDLEvent.NeedAddedTables[j].TableID
						})
						if !reflect.DeepEqual(expectedDDLEvent.NeedAddedTables, actualDDLEvent.NeedAddedTables) {
							return false
						}
						// check TableNameChange
						if expectedDDLEvent.TableNameChange == nil && actualDDLEvent.TableNameChange != nil {
							return false
						}
						if expectedDDLEvent.TableNameChange != nil {
							if actualDDLEvent.TableNameChange == nil {
								return false
							}
							sort.Slice(expectedDDLEvent.TableNameChange.AddName, func(i, j int) bool {
								if expectedDDLEvent.TableNameChange.AddName[i].TableName < expectedDDLEvent.TableNameChange.AddName[j].TableName {
									return true
								} else if expectedDDLEvent.TableNameChange.AddName[i].TableName > expectedDDLEvent.TableNameChange.AddName[j].TableName {
									return false
								} else {
									return expectedDDLEvent.TableNameChange.AddName[i].SchemaName < expectedDDLEvent.TableNameChange.AddName[j].SchemaName
								}
							})
							sort.Slice(expectedDDLEvent.TableNameChange.DropName, func(i, j int) bool {
								if expectedDDLEvent.TableNameChange.DropName[i].TableName < expectedDDLEvent.TableNameChange.DropName[j].TableName {
									return true
								} else if expectedDDLEvent.TableNameChange.DropName[i].TableName > expectedDDLEvent.TableNameChange.DropName[j].TableName {
									return false
								} else {
									return expectedDDLEvent.TableNameChange.DropName[i].SchemaName < expectedDDLEvent.TableNameChange.DropName[j].SchemaName
								}
							})
							sort.Slice(actualDDLEvent.TableNameChange.AddName, func(i, j int) bool {
								if actualDDLEvent.TableNameChange.AddName[i].TableName < actualDDLEvent.TableNameChange.AddName[j].TableName {
									return true
								} else if actualDDLEvent.TableNameChange.AddName[i].TableName > actualDDLEvent.TableNameChange.AddName[j].TableName {
									return false
								} else {
									return actualDDLEvent.TableNameChange.AddName[i].SchemaName < actualDDLEvent.TableNameChange.AddName[j].SchemaName
								}
							})
							sort.Slice(actualDDLEvent.TableNameChange.DropName, func(i, j int) bool {
								if actualDDLEvent.TableNameChange.DropName[i].TableName < actualDDLEvent.TableNameChange.DropName[j].TableName {
									return true
								} else if actualDDLEvent.TableNameChange.DropName[i].TableName > actualDDLEvent.TableNameChange.DropName[j].TableName {
									return false
								} else {
									return actualDDLEvent.TableNameChange.DropName[i].SchemaName < actualDDLEvent.TableNameChange.DropName[j].SchemaName
								}
							})
							if !reflect.DeepEqual(expectedDDLEvent.TableNameChange, actualDDLEvent.TableNameChange) {
								return false
							}
						}
					}
					return true
				}
				for _, testCase := range tt.fetchTableDDLEventsTestCase {
					events, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), testCase.tableID, testCase.tableFilter, nil, testCase.startTs, testCase.endTs)
					require.Nil(t, err)
					if !checkDDLEvents(testCase.result, events) {
						log.Warn("fetchTableDDLEvents result wrong",
							zap.Int64("tableID", testCase.tableID),
							zap.Any("tableFilter", testCase.tableFilter),
							zap.Uint64("startTs", testCase.startTs),
							zap.Uint64("endTs", testCase.endTs),
							zap.String("ddlJobs", formatDDLJobsForTest(tt.ddlJobs)),
							zap.String("expectedEvents", formatDDLEventsForTest(testCase.result)),
							zap.String("actualEvents", formatDDLEventsForTest(events)))
						t.Fatalf("fetchTableDDLEvents result wrong")
					}
				}
				for _, testCase := range tt.fetchTableTriggerDDLEvents {
					events, err := pStorage.fetchTableTriggerDDLEvents(testCase.tableFilter, nil, testCase.startTs, 0, testCase.limit)
					require.Nil(t, err)
					if !checkDDLEvents(testCase.result, events) {
						log.Warn("fetchTableTriggerDDLEvents result wrong",
							zap.Any("tableFilter", testCase.tableFilter),
							zap.Uint64("startTs", testCase.startTs),
							zap.Int("limit", testCase.limit),
							zap.String("ddlJobs", formatDDLJobsForTest(tt.ddlJobs)),
							zap.String("expectedEvents", formatDDLEventsForTest(testCase.result)),
							zap.String("actualEvents", formatDDLEventsForTest(events)))
						t.Fatalf("fetchTableTriggerDDLEvents result wrong")
					}
				}
			}
			for _, job := range tt.ddlJobs {
				err := pStorage.handleDDLJob(job)
				require.Nil(t, err)
			}
			checkState(false)
			pStorage.close()
			// load from disk and check again
			pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
			checkState(true)
			pStorage.close()
		})
	}
}

func TestPrepareRecoverSchemaJob(t *testing.T) {
	tikvStore, err := mockstore.NewMockStore()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tikvStore.Close()) })

	dbInfo := &model.DBInfo{ID: 100, Name: ast.NewCIStr("test")}
	tableInfo := newEligibleTableInfoForTest(200, "t1")
	txn, err := tikvStore.Begin()
	require.NoError(t, err)
	metaMutator := meta.NewMutator(txn)
	require.NoError(t, metaMutator.CreateDatabase(dbInfo))
	require.NoError(t, metaMutator.CreateTableOrView(dbInfo.ID, tableInfo))
	require.NoError(t, txn.Commit(context.Background()))

	job := buildRecoverSchemaJobForTest(100, "test", nil, math.MaxUint64)
	args, err := model.GetRecoverArgs(job)
	require.NoError(t, err)
	args.RecoverInfo.LoadTablesOnExecute = true

	storage := &persistentStorage{
		ctx:       context.Background(),
		kvStorage: tikvStore,
	}
	require.NoError(t, prepareRecoverSchemaJob(storage, job))
	require.Len(t, args.RecoverInfo.RecoverTableInfos, 1)
	require.Equal(t, tableInfo.ID, args.RecoverInfo.RecoverTableInfos[0].TableInfo.ID)

	jobV1 := &model.Job{
		Version:  model.JobVersion1,
		Type:     model.ActionRecoverSchema,
		SchemaID: dbInfo.ID,
		BinlogInfo: &model.HistoryInfo{
			FinishedTS: math.MaxUint64,
		},
	}
	jobV1.FillArgs(&model.RecoverArgs{
		RecoverInfo: &model.RecoverSchemaInfo{
			DBInfo:              dbInfo,
			LoadTablesOnExecute: true,
			SnapshotTS:          math.MaxUint64,
			OldSchemaName:       dbInfo.Name,
		},
	})
	rawJob, err := jobV1.Encode(true)
	require.NoError(t, err)
	decodedJobV1 := &model.Job{}
	require.NoError(t, decodedJobV1.Decode(rawJob))
	require.NoError(t, prepareRecoverSchemaJob(storage, decodedJobV1))
	argsV1, err := model.GetRecoverArgs(decodedJobV1)
	require.NoError(t, err)
	require.Len(t, argsV1.RecoverInfo.RecoverTableInfos, 1)
	require.Equal(t, tableInfo.ID, argsV1.RecoverInfo.RecoverTableInfos[0].TableInfo.ID)
}

func readDDLEventForTest(t *testing.T, storage *persistentStorage, ts uint64) PersistedDDLEvent {
	t.Helper()
	snap := storage.db.NewSnapshot()
	defer snap.Close()
	return readPersistedDDLEvent(snap, ts)
}

func assertPhysicalTableNames(t *testing.T, storage *persistentStorage, ts uint64, expected map[int64]string) {
	t.Helper()
	tables, err := storage.getAllPhysicalTables(ts, nil, nil)
	require.NoError(t, err)
	actual := make(map[int64]string, len(tables))
	for _, table := range tables {
		require.NotNil(t, table.SchemaTableName)
		actual[table.TableID] = table.TableName
	}
	require.Equal(t, expected, actual)
}

func roundTripDDLJob(t *testing.T, job *model.Job) *model.Job {
	t.Helper()
	data, err := job.Encode(true)
	require.NoError(t, err)
	decoded := &model.Job{}
	require.NoError(t, decoded.Decode(data))
	return decoded
}

func TestActionCreateMaterializedViewDDL(t *testing.T) {
	dbPath := t.TempDir()

	const (
		schemaID                 int64  = 100
		schemaName               string = "test"
		baseTableID              int64  = 150
		mviewID                  int64  = 200
		mviewName                string = "mv1"
		expectedCreateTableQuery string = "CREATE TABLE `test`.`mv1` (`a` int(11) unsigned NOT NULL, `b` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, PRIMARY KEY (`a`), UNIQUE KEY `uk_a_b` (`a`, `b`))"
		expectedDropTableQuery   string = "DROP TABLE `test`.`mv1`"
	)

	checkCreatedState := func(t *testing.T, pStorage *persistentStorage) {
		t.Helper()

		require.Equal(t, map[int64]*BasicTableInfo{
			mviewID: {
				SchemaID: schemaID,
				Name:     mviewName,
				Kind:     TableKindMaterializedView,
			},
		}, pStorage.tableMap)
		require.Equal(t, map[int64]*BasicDatabaseInfo{
			schemaID: {
				Name: schemaName,
				Tables: map[int64]bool{
					mviewID: true,
				},
			},
		}, pStorage.databaseMap)
		require.Equal(t, map[int64][]uint64{
			mviewID: {1010},
		}, pStorage.tablesDDLHistory)
		require.Equal(t, []uint64{1000, 1010}, pStorage.tableTriggerDDLHistory)

		assertPhysicalTableNames(t, pStorage, 1005, map[int64]string{})
		assertPhysicalTableNames(t, pStorage, 1015, map[int64]string{
			mviewID: mviewName,
		})

		createMVDDL := readDDLEventForTest(t, pStorage, 1010)
		require.Equal(t, byte(model.ActionCreateMaterializedView), createMVDDL.Type)
		require.Equal(t, schemaName, createMVDDL.SchemaName)
		require.Equal(t, mviewName, createMVDDL.TableName)
		require.NotNil(t, createMVDDL.TableInfo.MaterializedView)
		require.Nil(t, createMVDDL.TableInfo.MaterializedViewShadow)
		require.Equal(t, []int64{baseTableID}, createMVDDL.TableInfo.MaterializedView.BaseTableIDs)

		tableInfo, err := pStorage.getTableInfoAtTs(mviewID, 1010)
		require.NoError(t, err)
		require.NotNil(t, tableInfo)
		require.Equal(t, mviewID, tableInfo.TableName.TableID)
		require.Equal(t, mviewName, tableInfo.TableName.Table)

		events, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), mviewID, nil, nil, 1000, 2000)
		require.NoError(t, err)
		require.Len(t, events, 1)
		require.Equal(t, byte(model.ActionCreateTable), events[0].Type)
		require.Equal(t, expectedCreateTableQuery, events[0].Query)
		require.True(t, events[0].TableInfo.IsMaterializedView())
		require.Equal(t, []commonEvent.Table{
			{
				SchemaID:  schemaID,
				TableID:   mviewID,
				Splitable: false,
			},
		}, events[0].NeedAddedTables)
		require.Equal(t, &commonEvent.TableNameChange{
			AddName: []commonEvent.SchemaTableName{
				{
					SchemaName: schemaName,
					TableName:  mviewName,
				},
			},
		}, events[0].TableNameChange)

		triggerEvents, err := pStorage.fetchTableTriggerDDLEvents(nil, nil, 999, 0, 10)
		require.NoError(t, err)
		require.Len(t, triggerEvents, 2)
		require.Equal(t, byte(model.ActionCreateSchema), triggerEvents[0].Type)
		require.Equal(t, byte(model.ActionCreateTable), triggerEvents[1].Type)
		require.Equal(t, expectedCreateTableQuery, triggerEvents[1].Query)
		require.True(t, triggerEvents[1].TableInfo.IsMaterializedView())
	}

	checkDroppedState := func(t *testing.T, pStorage *persistentStorage) {
		t.Helper()

		require.Empty(t, pStorage.tableMap)
		require.Equal(t, map[int64]*BasicDatabaseInfo{
			schemaID: {
				Name:   schemaName,
				Tables: map[int64]bool{},
			},
		}, pStorage.databaseMap)
		require.Equal(t, map[int64][]uint64{
			mviewID: {1010, 1020},
		}, pStorage.tablesDDLHistory)
		require.Equal(t, []uint64{1000, 1010, 1020}, pStorage.tableTriggerDDLHistory)

		assertPhysicalTableNames(t, pStorage, 1025, map[int64]string{})

		dropMVDDL := readDDLEventForTest(t, pStorage, 1020)
		require.Equal(t, byte(model.ActionDropMaterializedView), dropMVDDL.Type)
		require.Equal(t, schemaName, dropMVDDL.SchemaName)
		require.Equal(t, mviewName, dropMVDDL.TableName)
		require.Equal(t, expectedDropTableQuery, dropMVDDL.Query)

		tableFilter := buildTableFilterByNameForTest(schemaName, mviewName)
		events, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), mviewID, tableFilter, nil, 1000, 2000)
		require.NoError(t, err)
		require.Len(t, events, 2)
		require.Equal(t, byte(model.ActionCreateTable), events[0].Type)
		require.Equal(t, expectedCreateTableQuery, events[0].Query)
		require.Equal(t, byte(model.ActionDropTable), events[1].Type)
		require.Equal(t, expectedDropTableQuery, events[1].Query)
		require.True(t, events[1].TableInfo.IsMaterializedView())
		require.NotNil(t, events[1].NeedDroppedTables)
		require.Equal(t, []int64{mviewID}, events[1].NeedDroppedTables.TableIDs)
		require.Equal(t, &commonEvent.TableNameChange{
			DropName: []commonEvent.SchemaTableName{
				{
					SchemaName: schemaName,
					TableName:  mviewName,
				},
			},
		}, events[1].TableNameChange)

		triggerEvents, err := pStorage.fetchTableTriggerDDLEvents(nil, nil, 999, 0, 10)
		require.NoError(t, err)
		require.Len(t, triggerEvents, 3)
		require.Equal(t, byte(model.ActionCreateSchema), triggerEvents[0].Type)
		require.Equal(t, byte(model.ActionCreateTable), triggerEvents[1].Type)
		require.Equal(t, expectedCreateTableQuery, triggerEvents[1].Query)
		require.Equal(t, byte(model.ActionDropTable), triggerEvents[2].Type)
		require.Equal(t, expectedDropTableQuery, triggerEvents[2].Query)
		require.True(t, triggerEvents[2].TableInfo.IsMaterializedView())
	}

	createMVJob := buildCreateMaterializedViewJobForTest(
		schemaID, mviewID, mviewName, []int64{baseTableID}, "select * from t_base", 1010)
	// Older versions can leave the base table in BinlogInfo.TableInfo.
	createMVJob.BinlogInfo.TableInfo = createMVJob.BinlogInfo.MultipleTableInfos[0]
	createMVArgs, err := model.GetCreateMaterializedViewArgs(createMVJob)
	require.NoError(t, err)
	createMVArgs.TableInfo.Columns[0].AddFlag(mysql.UnsignedFlag)
	createMVArgs.TableInfo.Columns[1].FieldType = *types.NewFieldType(mysql.TypeVarchar)
	createMVArgs.TableInfo.Columns[1].SetFlen(20)
	createMVArgs.TableInfo.Columns[1].SetCharset(charset.CharsetUTF8MB4)
	createMVArgs.TableInfo.Columns[1].SetCollate(charset.CollationUTF8MB4)
	createMVArgs.TableInfo.Columns[1].AddFlag(mysql.NotNullFlag)
	createMVArgs.TableInfo.Indices = append(createMVArgs.TableInfo.Indices, &model.IndexInfo{
		Name:   ast.NewCIStr("uk_a_b"),
		Unique: true,
		Columns: []*model.IndexColumn{
			{Name: ast.NewCIStr("a"), Offset: 0},
			{Name: ast.NewCIStr("b"), Offset: 1},
		},
	})

	pStorage := newPersistentStorageForTest(dbPath, nil)
	for _, job := range []*model.Job{
		buildCreateSchemaJobForTest(schemaID, schemaName, 1000),
		roundTripDDLJob(t, createMVJob),
	} {
		require.NoError(t, pStorage.handleDDLJob(job))
	}
	checkCreatedState(t, pStorage)

	pStorage.close()
	pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
	// A replayed CREATE can be skipped by MV ID without decoding its arguments.
	duplicate := buildCreateMaterializedViewJobForTest(
		schemaID, mviewID, mviewName, []int64{baseTableID}, "select * from t_base", 1015)
	duplicate.ClearDecodedArgs()
	duplicate.RawArgs = nil
	require.NoError(t, pStorage.handleDDLJob(duplicate))
	checkCreatedState(t, pStorage)

	require.NoError(t, pStorage.handleDDLJob(buildDropMaterializedViewJobForTest(schemaID, mviewID, 1020)))
	checkDroppedState(t, pStorage)
	pStorage.close()

	pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
	defer pStorage.close()
	checkDroppedState(t, pStorage)
}

func TestModifyBaseColumnUpdatesMaterializedViews(t *testing.T) {
	const (
		baseID  int64 = 150
		mvID    int64 = 200
		childID int64 = 300
	)
	path := t.TempDir()
	storage := newPersistentStorageForTest(path, nil)
	base := buildCreateTableJobForTest(1, baseID, "src", 1005)
	base.BinlogInfo.TableInfo.Columns[1].AddFlag(mysql.NotNullFlag)
	// The base column b becomes the group key a in both MVs.
	mv := buildCreateMaterializedViewJobForTest(1, mvID, "mv", []int64{baseID}, "SELECT b, COUNT(*) FROM src GROUP BY b", 1010)
	child := buildCreateMaterializedViewJobForTest(1, childID, "child", []int64{mvID}, "SELECT a, COUNT(*) FROM mv GROUP BY a", 1020)
	for _, job := range []*model.Job{buildCreateSchemaJobForTest(1, "test", 1000), base, mv, child} {
		require.NoError(t, storage.handleDDLJob(job))
	}
	require.NoError(t, storage.registerTable(mvID, 1020))

	widen := func(job *model.Job, offset int) *model.TableInfo {
		info := job.BinlogInfo.TableInfo.Clone()
		info.Columns[offset].SetType(mysql.TypeLonglong)
		info.Columns[offset].SetFlen(20)
		info.UpdateTS = 1029
		return info
	}
	alter := &model.Job{
		Type:       model.ActionModifyColumn,
		SchemaID:   1,
		TableID:    baseID,
		Query:      "ALTER TABLE src MODIFY COLUMN b BIGINT NOT NULL",
		BinlogInfo: &model.HistoryInfo{FinishedTS: 1030},
	}
	alter.FinishMultipleTableJob(model.JobStateDone, model.StatePublic, 2, []*model.TableInfo{
		newEligibleMaterializedViewLogTableInfoForTest(151, "$mlog$src", baseID),
		widen(mv, 0), widen(child, 0), widen(base, 1),
	})
	require.NoError(t, storage.handleDDLJob(alter))
	require.NotContains(t, storage.tablesDDLHistory, int64(151))

	// The registered MV uses the in-memory store. The child reads from disk.
	for _, id := range []int64{mvID, childID} {
		before, err := storage.getTableInfoAtTs(id, 1029)
		require.NoError(t, err)
		require.Equal(t, mysql.TypeLong, before.GetColumns()[0].GetType())
		after, err := storage.getTableInfoAtTs(id, 1030)
		require.NoError(t, err)
		require.Equal(t, mysql.TypeLonglong, after.GetColumns()[0].GetType())
		require.Equal(t, uint64(1029), after.GetUpdateTS())
	}
	require.NoError(t, storage.unregisterTable(mvID))
	require.NoError(t, storage.close())
	storage = loadPersistentStorageFromPathForTest(path, math.MaxUint64)
	defer storage.close()

	fetch := func(id int64, f filter.Filter) commonEvent.DDLEvent {
		t.Helper()
		events, err := storage.fetchTableDDLEvents(common.NewDispatcherID(), id, f, nil, 1020, 1030)
		require.NoError(t, err)
		require.Len(t, events, 1)
		require.Equal(t, id, events[0].GetTableID())
		require.Equal(t, commonEvent.TableStateUpdated, events[0].TableStateChange.Kind)
		return events[0]
	}
	mvOnly := fetch(mvID, buildTableFilterByNameForTest("test", "mv"))
	require.Equal(t, []int64{mvID}, mvOnly.BlockedTables.TableIDs)
	require.Equal(t, "ALTER TABLE `test`.`mv` MODIFY COLUMN `a` bigint(20) NOT NULL", mvOnly.Query)
	require.Equal(t, mysql.TypeLonglong, mvOnly.TableInfo.GetColumns()[0].GetType())

	all := buildTableFilterByNameForTest("test", "*")
	for _, id := range []int64{baseID, mvID, childID} {
		ddl := fetch(id, all)
		require.Equal(t, []int64{baseID, mvID, childID}, ddl.BlockedTables.TableIDs)
		output, err := ddl.GetEvents()
		require.NoError(t, err)
		require.Len(t, output, 3)
		for i, want := range []int64{baseID, mvID, childID} {
			require.Equal(t, want, output[i].GetTableID())
			require.Equal(t, uint64(1030), output[i].FinishedTs)
		}
		require.Contains(t, output[0].Query, "`b`")
		require.Contains(t, output[1].Query, "`a`")
		require.Contains(t, output[2].Query, "`child`")
	}
	baseOnly := fetch(baseID, filter.ExcludeMaterializedViews(all))
	require.Equal(t, []int64{baseID}, baseOnly.BlockedTables.TableIDs)
	require.Empty(t, baseOnly.MultipleTableInfos)
	require.NotContains(t, baseOnly.Query, "`mv`")

	ignoreMV, err := filter.NewFilter(&config.FilterConfig{
		Rules: []string{"test.src", "test.mv"},
		EventFilters: []*config.EventFilterRule{{
			Matcher:   []string{"test.mv"},
			IgnoreSQL: []string{"^ALTER TABLE src "},
		}},
	}, "UTC", false, false)
	require.NoError(t, err)
	ddl := fetch(mvID, ignoreMV)
	require.Equal(t, []int64{baseID, mvID}, ddl.BlockedTables.TableIDs)
	require.False(t, ddl.NotSync)
	output, err := ddl.GetEvents()
	require.NoError(t, err)
	require.Len(t, output, 1)
	require.Equal(t, baseID, output[0].GetTableID())
}

func TestMultiSchemaChangeUpdatesMaterializedViewColumns(t *testing.T) {
	storage := newPersistentStorageForTest(t.TempDir(), nil)
	defer storage.close()
	base := buildCreateTableJobForTest(1, 150, "src", 1005)
	const selectSQL = "SELECT a, MAX(b), COUNT(*) FROM src GROUP BY a"
	mv := buildCreateMaterializedViewJobForTest(1, 200, "mv", []int64{150}, selectSQL, 1010)
	mv.Query = "CREATE MATERIALIZED VIEW mv (a, b, n) AS " + selectSQL
	mvInfo := mv.BinlogInfo.TableInfo
	mvInfo.Columns = append(mvInfo.Columns, &model.ColumnInfo{
		ID: 3, Name: ast.NewCIStr("n"), Offset: 2, FieldType: *types.NewFieldType(mysql.TypeLonglong),
	})
	for _, job := range []*model.Job{buildCreateSchemaJobForTest(1, "test", 1000), base, mv} {
		require.NoError(t, storage.handleDDLJob(job))
	}
	infos := []*model.TableInfo{mvInfo.Clone(), base.BinlogInfo.TableInfo.Clone()}
	for _, info := range infos {
		for _, col := range info.Columns[:2] {
			col.SetType(mysql.TypeLonglong)
			col.SetFlen(20)
		}
	}
	alter := &model.Job{
		Type:       model.ActionMultiSchemaChange,
		SchemaID:   1,
		TableID:    150,
		Query:      "ALTER TABLE src MODIFY a BIGINT NOT NULL, MODIFY b BIGINT",
		BinlogInfo: &model.HistoryInfo{FinishedTS: 1020},
	}
	alter.FinishMultipleTableJob(model.JobStateDone, model.StatePublic, 2, infos)
	require.NoError(t, storage.handleDDLJob(alter))
	events, err := storage.fetchTableDDLEvents(common.NewDispatcherID(), 200, buildTableFilterByNameForTest("test", "mv"), nil, 1010, 1020)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, "ALTER TABLE `test`.`mv` MODIFY COLUMN `a` bigint(20) NOT NULL, MODIFY COLUMN `b` bigint(20)", events[0].Query)
}

func TestCreateMaterializedViewAndLogRejectInvalidArgs(t *testing.T) {
	storage := newPersistentStorageForTest(t.TempDir(), nil)
	defer storage.close()
	require.NoError(t, storage.handleDDLJob(buildCreateSchemaJobForTest(100, "test", 1000)))
	require.NoError(t, storage.handleDDLJob(buildCreateTableJobForTest(100, 150, "base_150", 1005)))

	for _, tc := range []struct {
		name    string
		version model.JobVersion
		rawArgs string
	}{
		{"malformed", model.JobVersion2, `{`},
		{"missing table info", model.JobVersion2, `{}`},
		{"null arguments", model.JobVersion2, `null`},
		{"empty positional args", model.JobVersion1, `[]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, job := range []*model.Job{
				buildCreateMaterializedViewJobForTest(100, 200, "mv", []int64{150}, "select * from base_150", 1010),
				buildCreateMaterializedViewLogJobForTest(100, 201, "$mlog$base_150", 150, 1010),
			} {
				// The existing base table cannot substitute for the new MV or MLog.
				job.BinlogInfo.TableInfo = job.BinlogInfo.MultipleTableInfos[0]
				job.ClearDecodedArgs()
				job.Version = tc.version
				job.RawArgs = json.RawMessage(tc.rawArgs)
				require.ErrorIs(t, storage.handleDDLJob(job), errors.ErrInvalidDDLJob, "job type %s", job.Type)
			}
			require.Equal(t, []uint64{1000, 1005}, storage.tableTriggerDDLHistory)
			require.Len(t, storage.tableMap, 1)
		})
	}
}

func TestBuildCreateTableQueryForMaterializedViewPrimaryKey(t *testing.T) {
	col := &model.ColumnInfo{Name: ast.NewCIStr("payload"), FieldType: *types.NewFieldType(mysql.TypeBlob)}
	col.SetCharset(charset.CharsetBin)
	col.AddFlag(mysql.PriKeyFlag)
	key := &model.IndexColumn{Name: col.Name, Offset: 0, Length: 16}
	info := &model.TableInfo{
		Columns: []*model.ColumnInfo{col},
		Indices: []*model.IndexInfo{{Primary: true, Unique: true, Columns: []*model.IndexColumn{key}}},
	}
	event := &PersistedDDLEvent{SchemaName: "test", TableName: "mv", TableInfo: info}
	require.Contains(t, buildCreateTableQueryForMaterializedView(event), "PRIMARY KEY (`payload`(16))")

	col.Hidden = true
	require.NotContains(t, buildCreateTableQueryForMaterializedView(event), "PRIMARY KEY")
	col.Hidden = false
	key.Offset = 1
	require.NotContains(t, buildCreateTableQueryForMaterializedView(event), "PRIMARY KEY")

	handle := newEligibleTableInfoForTest(200, "mv")
	handle.Indices = nil
	require.Equal(t, []string{"`a`"}, getPrimaryKeyColumnNames(handle))
}

func TestBuildCreateTableQueryForMaterializedViewComment(t *testing.T) {
	info := newEligibleMaterializedViewTableInfoForTest(200, "mv", []int64{150}, "SELECT a, COUNT(*) FROM t GROUP BY a")
	info.Comment = `owner's \notes\`
	query := buildCreateTableQueryForMaterializedView(&PersistedDDLEvent{
		SchemaName: "test", TableName: "mv", TableInfo: info,
	})
	stmt, err := parser.New().ParseOneStmt(query, "", "")
	require.NoError(t, err)
	create := stmt.(*ast.CreateTableStmt)
	require.Len(t, create.Options, 1)
	require.Equal(t, ast.TableOptionComment, create.Options[0].Tp)
	require.Equal(t, info.Comment, create.Options[0].StrValue)
}

func TestBuildCreateTableQueryForMaterializedViewColumnTypes(t *testing.T) {
	newColumn := func(name string, tp byte, configure func(*types.FieldType)) *model.ColumnInfo {
		fieldType := types.NewFieldType(tp)
		configure(fieldType)
		return &model.ColumnInfo{
			Name:      ast.NewCIStr(name),
			FieldType: *fieldType,
		}
	}

	tableInfo := &model.TableInfo{
		Columns: []*model.ColumnInfo{
			newColumn("cnt", mysql.TypeLonglong, func(fieldType *types.FieldType) {
				fieldType.SetFlen(21)
				fieldType.AddFlag(mysql.BinaryFlag | mysql.NotNullFlag)
			}),
			newColumn("sum", mysql.TypeNewDecimal, func(fieldType *types.FieldType) {
				fieldType.SetFlen(41)
				fieldType.SetDecimal(0)
				fieldType.AddFlag(mysql.BinaryFlag)
			}),
			newColumn("label", mysql.TypeVarchar, func(fieldType *types.FieldType) {
				fieldType.SetFlen(20)
				fieldType.SetCharset(charset.CharsetUTF8MB4)
				fieldType.SetCollate(charset.CollationUTF8MB4)
				fieldType.AddFlag(mysql.BinaryFlag)
			}),
			newColumn("kind", mysql.TypeEnum, func(fieldType *types.FieldType) {
				fieldType.SetElems([]string{"a", "b"})
				fieldType.SetCharset(charset.CharsetUTF8MB4)
				fieldType.SetCollate(charset.CollationUTF8MB4)
			}),
			newColumn("payload", mysql.TypeVarchar, func(fieldType *types.FieldType) {
				fieldType.SetFlen(16)
				fieldType.SetCharset(charset.CharsetBin)
				fieldType.SetCollate(charset.CollationBin)
				fieldType.AddFlag(mysql.BinaryFlag)
			}),
		},
	}

	query := buildCreateTableQueryForMaterializedView(&PersistedDDLEvent{
		SchemaName: "test",
		TableName:  "mv_agg",
		TableInfo:  tableInfo,
	})
	require.Equal(t, "CREATE TABLE `test`.`mv_agg` (`cnt` bigint(21) NOT NULL, `sum` decimal(41,0), `label` varchar(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, `kind` enum('a','b') CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, `payload` varbinary(16))", query)

	_, err := parser.New().ParseOneStmt(query, "", "")
	require.NoError(t, err)
}

func TestActionCreateMaterializedViewLogDDL(t *testing.T) {
	dbPath := t.TempDir()

	const (
		schemaID               int64  = 100
		schemaName             string = "test"
		baseTableID            int64  = 150
		baseTableName          string = "t_base"
		mlogTableID            int64  = 200
		mlogTableName          string = "$mlog$t_base"
		expectedDropTableQuery string = "DROP TABLE `test`.`$mlog$t_base`"
	)

	checkCreatedState := func(t *testing.T, pStorage *persistentStorage) {
		t.Helper()

		require.Equal(t, map[int64]*BasicTableInfo{
			baseTableID: {
				SchemaID: schemaID,
				Name:     baseTableName,
			},
			mlogTableID: {
				SchemaID: schemaID,
				Name:     mlogTableName,
				Kind:     TableKindMaterializedViewLog,
			},
		}, pStorage.tableMap)
		require.Equal(t, map[int64]*BasicDatabaseInfo{
			schemaID: {
				Name: schemaName,
				Tables: map[int64]bool{
					baseTableID: true,
					mlogTableID: true,
				},
			},
		}, pStorage.databaseMap)
		require.Equal(t, map[int64][]uint64{
			baseTableID: {1010},
			mlogTableID: {1020},
		}, pStorage.tablesDDLHistory)
		require.Equal(t, []uint64{1000, 1010}, pStorage.tableTriggerDDLHistory)

		assertPhysicalTableNames(t, pStorage, 1025, map[int64]string{
			baseTableID: baseTableName,
		})

		createMLogDDL := readDDLEventForTest(t, pStorage, 1020)
		require.Equal(t, byte(model.ActionCreateMaterializedViewLog), createMLogDDL.Type)
		require.Equal(t, schemaName, createMLogDDL.SchemaName)
		require.Equal(t, mlogTableID, createMLogDDL.TableID)
		require.Equal(t, mlogTableName, createMLogDDL.TableName)
		require.NotNil(t, createMLogDDL.TableInfo)
		require.NotNil(t, createMLogDDL.TableInfo.MaterializedViewLog)
		require.Equal(t, baseTableID, createMLogDDL.TableInfo.MaterializedViewLog.BaseTableID)

		tableInfo, err := pStorage.getTableInfoAtTs(mlogTableID, 1025)
		require.NoError(t, err)
		require.NotNil(t, tableInfo)
		require.Equal(t, mlogTableID, tableInfo.TableName.TableID)
		require.Equal(t, mlogTableName, tableInfo.TableName.Table)

		tableEvents, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), mlogTableID, nil, nil, 0, 1029)
		require.NoError(t, err)
		require.Empty(t, tableEvents)
	}

	checkDroppedState := func(t *testing.T, pStorage *persistentStorage) {
		t.Helper()

		require.Equal(t, map[int64]*BasicTableInfo{
			baseTableID: {
				SchemaID: schemaID,
				Name:     baseTableName,
			},
		}, pStorage.tableMap)
		require.Equal(t, map[int64]*BasicDatabaseInfo{
			schemaID: {
				Name: schemaName,
				Tables: map[int64]bool{
					baseTableID: true,
				},
			},
		}, pStorage.databaseMap)
		require.Equal(t, map[int64][]uint64{
			baseTableID: {1010},
			mlogTableID: {1020, 1030},
		}, pStorage.tablesDDLHistory)
		require.Equal(t, []uint64{1000, 1010}, pStorage.tableTriggerDDLHistory)

		assertPhysicalTableNames(t, pStorage, 1035, map[int64]string{
			baseTableID: baseTableName,
		})

		dropMLogDDL := readDDLEventForTest(t, pStorage, 1030)
		require.Equal(t, byte(model.ActionDropMaterializedViewLog), dropMLogDDL.Type)
		require.Equal(t, schemaName, dropMLogDDL.SchemaName)
		require.Equal(t, mlogTableID, dropMLogDDL.TableID)
		require.Equal(t, mlogTableName, dropMLogDDL.TableName)
		require.Equal(t, expectedDropTableQuery, dropMLogDDL.Query)

		var deletedErr *TableDeletedError
		_, err := pStorage.getTableInfoAtTs(mlogTableID, 1030)
		require.ErrorAs(t, err, &deletedErr)

		tableEvents, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), mlogTableID, nil, nil, 0, 2000)
		require.NoError(t, err)
		require.Empty(t, tableEvents)

		triggerEvents, err := pStorage.fetchTableTriggerDDLEvents(nil, nil, 999, 0, 10)
		require.NoError(t, err)
		require.Len(t, triggerEvents, 2)
		require.Equal(t, byte(model.ActionCreateSchema), triggerEvents[0].Type)
		require.Equal(t, byte(model.ActionCreateTable), triggerEvents[1].Type)
	}

	createLog := buildCreateMaterializedViewLogJobForTest(schemaID, mlogTableID, mlogTableName, baseTableID, 1020)
	createLog.Version = model.JobVersion1
	createLog.FillArgs(&model.CreateMaterializedViewLogArgs{TableInfo: createLog.BinlogInfo.TableInfo})
	createLog.BinlogInfo.TableInfo = nil

	pStorage := newPersistentStorageForTest(dbPath, nil)
	for _, job := range []*model.Job{
		buildCreateSchemaJobForTest(schemaID, schemaName, 1000),
		buildCreateTableJobForTest(schemaID, baseTableID, baseTableName, 1010),
		roundTripDDLJob(t, createLog),
	} {
		require.NoError(t, pStorage.handleDDLJob(job))
	}
	checkCreatedState(t, pStorage)

	pStorage.close()
	pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
	duplicate := buildCreateMaterializedViewLogJobForTest(schemaID, mlogTableID, mlogTableName, baseTableID, 1025)
	duplicate.ClearDecodedArgs()
	duplicate.BinlogInfo.TableInfo = nil
	require.NoError(t, pStorage.handleDDLJob(duplicate))
	checkCreatedState(t, pStorage)

	require.NoError(t, pStorage.handleDDLJob(buildDropMaterializedViewLogJobForTest(schemaID, mlogTableID, 1030)))
	checkDroppedState(t, pStorage)
	pStorage.close()

	pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
	defer pStorage.close()
	checkDroppedState(t, pStorage)
}

func TestActionMViewRefreshOutOfPlaceCutoverDDL(t *testing.T) {
	dbPath := t.TempDir()

	const (
		schemaID      int64  = 100
		schemaName    string = "test"
		baseTableID   int64  = 150
		oldMViewID    int64  = 200
		shadowTableID int64  = 300
		mviewName     string = "mv1"
	)

	checkState := func(t *testing.T, pStorage *persistentStorage) {
		t.Helper()

		require.Equal(t, []uint64{1000, 1010, 1030}, pStorage.tableTriggerDDLHistory)
		require.Equal(t, []uint64{1010, 1030}, pStorage.tablesDDLHistory[oldMViewID])
		require.Equal(t, []uint64{1020, 1030}, pStorage.tablesDDLHistory[shadowTableID])

		assertPhysicalTableNames(t, pStorage, 1015, map[int64]string{
			oldMViewID: mviewName,
		})
		assertPhysicalTableNames(t, pStorage, 1025, map[int64]string{
			oldMViewID: mviewName,
		})
		assertPhysicalTableNames(t, pStorage, 1035, map[int64]string{
			shadowTableID: mviewName,
		})
		require.Equal(t, TableKindMaterializedView, pStorage.tableMap[shadowTableID].Kind)

		createShadowDDL := readDDLEventForTest(t, pStorage, 1020)
		require.NotNil(t, createShadowDDL.TableInfo.MaterializedViewShadow)
		require.Equal(t, oldMViewID, createShadowDDL.TableInfo.MaterializedViewShadow.SourceMViewID)

		cutoverDDL := readDDLEventForTest(t, pStorage, 1030)
		require.Equal(t, shadowTableID, cutoverDDL.ExtraTableID)
		require.NotNil(t, cutoverDDL.TableInfo.MaterializedView)
		require.Nil(t, cutoverDDL.TableInfo.MaterializedViewShadow)
		require.Empty(t, cutoverDDL.MultipleTableInfos)

		tableInfo, err := pStorage.getTableInfoAtTs(shadowTableID, 1030)
		require.NoError(t, err)
		require.NotNil(t, tableInfo)
		require.Equal(t, shadowTableID, tableInfo.TableName.TableID)
		require.Equal(t, mviewName, tableInfo.TableName.Table)

		tableInfo, err = pStorage.getTableInfoAtTs(oldMViewID, 1029)
		require.NoError(t, err)
		require.NotNil(t, tableInfo)
		require.Equal(t, oldMViewID, tableInfo.TableName.TableID)
		require.Equal(t, mviewName, tableInfo.TableName.Table)

		var deletedErr *TableDeletedError
		_, err = pStorage.getTableInfoAtTs(oldMViewID, 1030)
		require.ErrorAs(t, err, &deletedErr)

		tableFilter := buildTableFilterByNameForTest(schemaName, mviewName)
		events, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), oldMViewID, tableFilter, nil, 1000, 1035)
		require.NoError(t, err)
		require.Len(t, events, 2)
		require.Equal(t, byte(model.ActionCreateTable), events[0].Type)

		ddl := events[1]
		require.Equal(t, byte(model.ActionMViewRefreshOutOfPlaceCutover), ddl.Type)
		require.Equal(t, uint64(1030), ddl.FinishedTs)
		require.True(t, ddl.NotSync)
		require.False(t, ddl.TiDBOnly)
		require.Equal(t, &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{oldMViewID, common.DDLSpanTableID},
		}, ddl.BlockedTables)
		require.Equal(t, &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{oldMViewID},
		}, ddl.NeedDroppedTables)
		require.Equal(t, []commonEvent.Table{
			{
				SchemaID:  schemaID,
				TableID:   shadowTableID,
				Splitable: true,
			},
		}, ddl.NeedAddedTables)
		require.Equal(t, []commonEvent.SchemaTableName{
			{SchemaName: schemaName, TableName: mviewName},
		}, ddl.BlockedTableNames)
		require.NotNil(t, ddl.TableInfo)
		require.Equal(t, shadowTableID, ddl.TableInfo.TableName.TableID)
		require.Equal(t, mviewName, ddl.TableInfo.TableName.Table)
		require.Equal(t, &commonEvent.TableStateChange{
			PhysicalTableID: oldMViewID,
			Kind:            commonEvent.TableStateUnchanged,
		}, ddl.TableStateChange)

		newTableEvents, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), shadowTableID, nil, nil, 0, 2000)
		require.NoError(t, err)
		require.Len(t, newTableEvents, 1)
		require.NotNil(t, newTableEvents[0].TableInfo)
		require.Equal(t, shadowTableID, newTableEvents[0].TableInfo.TableName.TableID)
		require.Equal(t, mviewName, newTableEvents[0].TableInfo.TableName.Table)
		require.Equal(t, &commonEvent.TableStateChange{
			PhysicalTableID: shadowTableID,
			Kind:            commonEvent.TableStateUpdated,
		}, newTableEvents[0].TableStateChange)

		filtered, err := pStorage.fetchTableTriggerDDLEvents(tableFilter, nil, 1000, 0, 10)
		require.NoError(t, err)
		require.Len(t, filtered, 2)
		require.Equal(t, byte(model.ActionCreateTable), filtered[0].Type)
		require.Equal(t, ddl.Type, filtered[1].Type)
		require.True(t, filtered[1].NotSync)

		// Cutover must check table selection without consulting event rules.
		f := mock.NewMockFilter(gomock.NewController(t))
		f.EXPECT().ShouldDiscardDDL(schemaName, mviewName, model.ActionMViewRefreshOutOfPlaceCutover, gomock.Any()).Return(false)
		triggerEvents, err := pStorage.fetchTableTriggerDDLEvents(f, nil, 1010, 0, 10)
		require.NoError(t, err)
		require.Len(t, triggerEvents, 1)
		require.Equal(t, byte(model.ActionMViewRefreshOutOfPlaceCutover), triggerEvents[0].Type)
		require.Equal(t, uint64(1030), triggerEvents[0].FinishedTs)
		require.True(t, triggerEvents[0].NotSync)
		require.NotNil(t, triggerEvents[0].TableInfo)
		require.Equal(t, shadowTableID, triggerEvents[0].TableInfo.TableName.TableID)
		require.Nil(t, triggerEvents[0].TableStateChange)
	}

	pStorage := newPersistentStorageForTest(dbPath, nil)
	for _, job := range []*model.Job{
		buildCreateSchemaJobForTest(schemaID, schemaName, 1000),
		buildCreateMaterializedViewJobForTest(schemaID, oldMViewID, mviewName, []int64{baseTableID}, "select * from t_base", 1010),
		buildCreateMaterializedViewShadowJobForTest(schemaID, shadowTableID, oldMViewID, 1020),
	} {
		require.NoError(t, pStorage.handleDDLJob(job))
	}
	require.Equal(t, TableKindMaterializedView, pStorage.tableMap[oldMViewID].Kind)
	require.Equal(t, TableKindMaterializedViewShadow, pStorage.tableMap[shadowTableID].Kind)
	require.NoError(t, pStorage.registerTable(oldMViewID, 1010))
	cutover := buildMViewCutoverJobForTest(schemaID, oldMViewID, shadowTableID, mviewName, baseTableID, 1030)
	require.NoError(t, pStorage.handleDDLJob(roundTripDDLJob(t, cutover)))
	require.NoError(t, pStorage.registerTable(shadowTableID, 1030))
	checkState(t, pStorage)
	require.NoError(t, pStorage.unregisterTable(oldMViewID))
	require.NoError(t, pStorage.unregisterTable(shadowTableID))
	pStorage.close()

	pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
	defer pStorage.close()
	checkState(t, pStorage)
}

func TestMViewCutoverRejectsInvalidJobs(t *testing.T) {
	storage := newPersistentStorageForTest(t.TempDir(), nil)
	defer storage.close()
	for _, job := range []*model.Job{
		buildCreateSchemaJobForTest(100, "test", 1000),
		buildCreateMaterializedViewJobForTest(100, 200, "mv", []int64{150}, "select * from t_base", 1010),
		buildCreateMaterializedViewLogJobForTest(100, 201, "$mlog$mv", 200, 1015),
		buildCreateMaterializedViewShadowJobForTest(100, 300, 200, 1020),
	} {
		require.NoError(t, storage.handleDDLJob(job))
	}

	for _, tc := range []struct {
		name     string
		args     string
		newLogID int64
	}{
		{"null arguments", `null`, 0},
		{"wrong MV", `{"old_mview_id":201,"shadow_table_id":300}`, 0},
		{"wrong shadow", `{"old_mview_id":200,"shadow_table_id":301}`, 0},
		{"missing new log", `{"old_mview_id":200,"shadow_table_id":300,"old_mlog_id":201}`, 301},
		{"unknown old log", `{"old_mview_id":200,"shadow_table_id":300,"old_mlog_id":202,"new_mlog_id":301}`, 301},
		{"wrong new log", `{"old_mview_id":200,"shadow_table_id":300,"old_mlog_id":201,"new_mlog_id":302}`, 301},
		{"log ID in use", `{"old_mview_id":200,"shadow_table_id":300,"old_mlog_id":201,"new_mlog_id":300}`, 300},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := buildMViewCutoverJobForTest(100, 200, 300, "mv", 150, 1030)
			if tc.newLogID != 0 {
				job.BinlogInfo.TableInfo.MaterializedViewBase = &model.MaterializedViewBaseInfo{MLogID: tc.newLogID}
			}
			job.ClearDecodedArgs()
			job.RawArgs = json.RawMessage(tc.args)
			require.ErrorIs(t, storage.handleDDLJob(job), errors.ErrInvalidDDLJob)
		})
	}
	job := buildMViewCutoverJobForTest(100, 200, 300, "mv", 150, 1030)
	job.BinlogInfo.TableInfo = nil
	require.ErrorIs(t, storage.handleDDLJob(job), errors.ErrInvalidDDLJob)
	require.Equal(t, []uint64{1000, 1010}, storage.tableTriggerDDLHistory)
	require.Equal(t, TableKindMaterializedView, storage.tableMap[200].Kind)
	require.Equal(t, TableKindMaterializedViewLog, storage.tableMap[201].Kind)
	require.Equal(t, TableKindMaterializedViewShadow, storage.tableMap[300].Kind)
}

func TestActionMViewRefreshOutOfPlaceCutoverDDLReplacesOutputMLog(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version model.JobVersion
		args    string
	}{
		{"v1", model.JobVersion1, `[200,300,1039,0,false,null,false,null,null,201,301]`},
		{"v2", model.JobVersion2, `{"old_mview_id":200,"shadow_table_id":300,"build_read_tso":1039,"old_mlog_id":201,"new_mlog_id":301}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testMViewCutoverReplacesOutputMLog(t, tc.version, json.RawMessage(tc.args))
		})
	}
}

func testMViewCutoverReplacesOutputMLog(t *testing.T, version model.JobVersion, rawArgs json.RawMessage) {
	dbPath := t.TempDir()

	const (
		schemaID      int64  = 100
		schemaName    string = "test"
		baseTableID   int64  = 150
		oldMViewID    int64  = 200
		oldMLogID     int64  = 201
		newMViewID    int64  = 300
		newMLogID     int64  = 301
		mviewName     string = "mv_parent"
		mlogTableName string = "$mlog$mv_parent"
	)

	createMViewJob := buildCreateMaterializedViewJobForTest(
		schemaID, oldMViewID, mviewName, []int64{baseTableID}, "select * from t_base", 1010,
	)
	createMViewJob.BinlogInfo.TableInfo.MaterializedViewBase = &model.MaterializedViewBaseInfo{MLogID: oldMLogID}

	cutoverJob := buildMViewCutoverJobForTest(schemaID, oldMViewID, newMViewID, mviewName, baseTableID, 1040)
	cutoverJob.BinlogInfo.TableInfo.MaterializedViewBase = &model.MaterializedViewBaseInfo{MLogID: newMLogID}
	cutoverJob.ClearDecodedArgs()
	cutoverJob.Version = version
	cutoverJob.RawArgs = rawArgs

	checkCutoverState := func(t *testing.T, pStorage *persistentStorage) {
		t.Helper()

		require.NotContains(t, pStorage.tableMap, oldMViewID)
		require.NotContains(t, pStorage.tableMap, oldMLogID)
		require.Equal(t, TableKindMaterializedView, pStorage.tableMap[newMViewID].Kind)
		require.Equal(t, &BasicTableInfo{
			SchemaID: schemaID,
			Name:     mlogTableName,
			Kind:     TableKindMaterializedViewLog,
		}, pStorage.tableMap[newMLogID])
		require.NotContains(t, pStorage.databaseMap[schemaID].Tables, oldMViewID)
		require.NotContains(t, pStorage.databaseMap[schemaID].Tables, oldMLogID)
		require.Contains(t, pStorage.databaseMap[schemaID].Tables, newMViewID)
		require.Contains(t, pStorage.databaseMap[schemaID].Tables, newMLogID)

		newMLogInfo, err := pStorage.getTableInfoAtTs(newMLogID, 1040)
		require.NoError(t, err)
		require.Equal(t, newMLogID, newMLogInfo.TableName.TableID)
		require.Equal(t, mlogTableName, newMLogInfo.TableName.Table)

		var deletedErr *TableDeletedError
		_, err = pStorage.getTableInfoAtTs(oldMLogID, 1040)
		require.ErrorAs(t, err, &deletedErr)

		assertPhysicalTableIDs(t, pStorage, 1040, []int64{baseTableID, newMViewID})

		for _, id := range []int64{oldMLogID, newMLogID} {
			mlogEvents, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), id, nil, nil, 0, 1040)
			require.NoError(t, err)
			require.Empty(t, mlogEvents)
		}

		triggerEvents, err := pStorage.fetchTableTriggerDDLEvents(nil, nil, 1030, 1040, 1)
		require.NoError(t, err)
		require.Len(t, triggerEvents, 1)
		require.Equal(t, newMViewID, triggerEvents[0].GetTableID())
	}

	pStorage := newPersistentStorageForTest(dbPath, nil)
	for _, job := range []*model.Job{
		buildCreateSchemaJobForTest(schemaID, schemaName, 1000),
		buildCreateTableJobForTest(schemaID, baseTableID, "t_base", 1005),
		createMViewJob,
		buildCreateMaterializedViewLogJobForTest(schemaID, oldMLogID, mlogTableName, oldMViewID, 1020),
		buildCreateMaterializedViewShadowJobForTest(schemaID, newMViewID, oldMViewID, 1030),
		cutoverJob,
	} {
		require.NoError(t, pStorage.handleDDLJob(job))
	}
	checkCutoverState(t, pStorage)
	cutoverEvent := readDDLEventForTest(t, pStorage, 1040)
	require.Equal(t, oldMLogID, cutoverEvent.OldMLogID)
	require.Equal(t, newMLogID, cutoverEvent.NewMLogID)
	require.Equal(t, mlogTableName, cutoverEvent.MLogTableName)

	pStorage.close()
	pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
	checkCutoverState(t, pStorage)

	require.NoError(t, pStorage.handleDDLJob(buildDropMaterializedViewLogJobForTest(schemaID, newMLogID, 1050)))
	require.NotContains(t, pStorage.tableMap, newMLogID)
	pStorage.close()

	pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
	defer pStorage.close()
	require.NotContains(t, pStorage.tableMap, newMLogID)
}

func TestActionMViewRefreshOutOfPlaceCutoverDDLFilteredByTableFilter(t *testing.T) {
	dbPath := t.TempDir()

	const (
		schemaID      int64  = 100
		schemaName    string = "test"
		baseTableID   int64  = 150
		snapshotMVID  int64  = 160
		oldMViewID    int64  = 200
		shadowTableID int64  = 300
		newTableID    int64  = 400
		mviewName     string = "mv1"
	)

	pStorage := newPersistentStorageForTest(dbPath, []mockDBInfo{{
		dbInfo: &model.DBInfo{ID: schemaID, Name: ast.NewCIStr(schemaName)},
		tables: []*model.TableInfo{
			newEligibleTableInfoForTest(baseTableID, "t_base"),
			newEligibleMaterializedViewTableInfoForTest(snapshotMVID, "mv_snapshot", []int64{baseTableID}, "select * from t_base"),
		},
	}})
	defer pStorage.close()

	for _, job := range []*model.Job{
		buildCreateMaterializedViewJobForTest(schemaID, oldMViewID, mviewName, []int64{baseTableID}, "select * from t_base", 1010),
		buildCreateMaterializedViewShadowJobForTest(schemaID, shadowTableID, oldMViewID, 1020),
		buildMViewCutoverJobForTest(schemaID, oldMViewID, shadowTableID, mviewName, baseTableID, 1030),
		buildDropMaterializedViewJobForTest(schemaID, shadowTableID, 1040),
		buildCreateTableJobForTest(schemaID, newTableID, mviewName, 1050),
	} {
		require.NoError(t, pStorage.handleDDLJob(job))
	}

	triggerEvents, err := pStorage.fetchTableTriggerDDLEvents(buildTableFilterByNameForTest(schemaName, "other_mv"), nil, 1000, 0, 10)
	require.NoError(t, err)
	require.Empty(t, triggerEvents)

	// A non-Kafka feed excludes both the MV in the snapshot and the MV
	// reconstructed from DDL history, including its replacement table.
	nonKafka := filter.ExcludeMaterializedViews(buildTableFilterByNameForTest(schemaName, "*"))
	for _, ts := range []uint64{1010, 1030} {
		tables, err := pStorage.getAllPhysicalTables(ts, nonKafka, nil)
		require.NoError(t, err)
		require.Len(t, tables, 1)
		require.Equal(t, baseTableID, tables[0].TableID)
	}
	assertPhysicalTableIDs(t, pStorage, 1030, []int64{baseTableID, snapshotMVID, shadowTableID})

	// Only the ordinary table that reuses the dropped MV's name is scheduled.
	triggerEvents, err = pStorage.fetchTableTriggerDDLEvents(nonKafka, nil, 1000, 0, 10)
	require.NoError(t, err)
	require.Len(t, triggerEvents, 1)
	require.Len(t, triggerEvents[0].NeedAddedTables, 1)
	require.Equal(t, newTableID, triggerEvents[0].NeedAddedTables[0].TableID)
}

func TestActionMViewRefreshOutOfPlaceCutoverDDLReturnsConsecutiveCutovers(t *testing.T) {
	dbPath := t.TempDir()

	const (
		schemaID       int64  = 100
		schemaName     string = "test"
		baseTableID    int64  = 150
		oldMViewID     int64  = 200
		shadowTableID1 int64  = 300
		shadowTableID2 int64  = 400
		mviewName      string = "mv1"
	)

	pStorage := newPersistentStorageForTest(dbPath, nil)
	defer pStorage.close()

	// V1 jobs without an output log end after the original eight arguments.
	first := buildMViewCutoverJobForTest(schemaID, oldMViewID, shadowTableID1, mviewName, baseTableID, 1030)
	first.ClearDecodedArgs()
	first.Version = model.JobVersion1
	first.RawArgs = json.RawMessage(`[200,300,1029,0,false,null,false,null]`)
	for _, job := range []*model.Job{
		buildCreateSchemaJobForTest(schemaID, schemaName, 1000),
		buildCreateMaterializedViewJobForTest(schemaID, oldMViewID, mviewName, []int64{baseTableID}, "select * from t_base", 1010),
		buildCreateMaterializedViewShadowJobForTest(schemaID, shadowTableID1, oldMViewID, 1020),
		first,
		buildCreateMaterializedViewShadowJobForTest(schemaID, shadowTableID2, shadowTableID1, 1040),
		buildMViewCutoverJobForTest(schemaID, shadowTableID1, shadowTableID2, mviewName, baseTableID, 1050),
	} {
		require.NoError(t, pStorage.handleDDLJob(job))
	}

	triggerEvents, err := pStorage.fetchTableTriggerDDLEvents(nil, nil, 1000, 0, 10)
	require.NoError(t, err)
	require.Len(t, triggerEvents, 3)
	require.Equal(t, byte(model.ActionCreateTable), triggerEvents[0].Type)
	require.Equal(t, uint64(1030), triggerEvents[1].FinishedTs)
	require.Equal(t, uint64(1050), triggerEvents[2].FinishedTs)
	ids := []int64{oldMViewID, shadowTableID1, shadowTableID2}
	for i, event := range triggerEvents[1:] {
		require.Equal(t, byte(model.ActionMViewRefreshOutOfPlaceCutover), event.Type)
		require.True(t, event.NotSync)
		require.NotNil(t, event.NeedDroppedTables)
		require.Equal(t, []int64{ids[i]}, event.NeedDroppedTables.TableIDs)
		require.Len(t, event.NeedAddedTables, 1)
		require.Equal(t, ids[i+1], event.NeedAddedTables[0].TableID)
	}
	assertPhysicalTableIDs(t, pStorage, 1050, []int64{shadowTableID2})
}

func TestActionCreateMaterializedViewShadowDDL(t *testing.T) {
	dbPath := t.TempDir()

	const (
		schemaID        int64  = 100
		schemaName      string = "test"
		sourceMViewID   int64  = 200
		shadowTableID   int64  = 300
		shadowTableName string = "__mv_shadow_200_1"
	)

	checkState := func(t *testing.T, pStorage *persistentStorage) {
		t.Helper()

		require.Equal(t, []uint64{1000}, pStorage.tableTriggerDDLHistory)
		require.Equal(t, []uint64{1020, 1030}, pStorage.tablesDDLHistory[shadowTableID])

		assertPhysicalTableNames(t, pStorage, 1025, map[int64]string{})
		assertPhysicalTableNames(t, pStorage, 1035, map[int64]string{})

		createShadowDDL := readDDLEventForTest(t, pStorage, 1020)
		require.Equal(t, byte(model.ActionCreateMaterializedViewShadow), createShadowDDL.Type)
		require.Equal(t, shadowTableName, createShadowDDL.TableName)
		require.NotNil(t, createShadowDDL.TableInfo)
		require.NotNil(t, createShadowDDL.TableInfo.MaterializedViewShadow)
		require.Equal(t, sourceMViewID, createShadowDDL.TableInfo.MaterializedViewShadow.SourceMViewID)

		tableInfo, err := pStorage.getTableInfoAtTs(shadowTableID, 1025)
		require.NoError(t, err)
		require.NotNil(t, tableInfo)
		require.Equal(t, shadowTableID, tableInfo.TableName.TableID)
		require.Equal(t, shadowTableName, tableInfo.TableName.Table)

		var deletedErr *TableDeletedError
		_, err = pStorage.getTableInfoAtTs(shadowTableID, 1030)
		require.ErrorAs(t, err, &deletedErr)

		dropShadowDDL := readDDLEventForTest(t, pStorage, 1030)
		require.Equal(t, byte(model.ActionDropMaterializedViewShadow), dropShadowDDL.Type)
		require.Equal(t, shadowTableName, dropShadowDDL.TableName)

		tableEvents, err := pStorage.fetchTableDDLEvents(common.NewDispatcherID(), shadowTableID, nil, nil, 0, 2000)
		require.NoError(t, err)
		require.Empty(t, tableEvents)

		triggerEvents, err := pStorage.fetchTableTriggerDDLEvents(nil, nil, 1000, 0, 10)
		require.NoError(t, err)
		require.Empty(t, triggerEvents)
	}

	pStorage := newPersistentStorageForTest(dbPath, nil)
	for _, job := range []*model.Job{
		buildCreateSchemaJobForTest(schemaID, schemaName, 1000),
		buildCreateMaterializedViewShadowJobForTest(schemaID, shadowTableID, sourceMViewID, 1020),
		buildDropMaterializedViewShadowJobForTest(schemaID, shadowTableID, 1030),
	} {
		require.NoError(t, pStorage.handleDDLJob(job))
	}
	checkState(t, pStorage)
	pStorage.close()

	pStorage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
	defer pStorage.close()
	checkState(t, pStorage)
}

func TestRecoverMaterializedViewShadow(t *testing.T) {
	storage := newPersistentStorageForTest(t.TempDir(), nil)
	t.Cleanup(func() { require.NoError(t, storage.close()) })

	// An expired shadow can be dropped with DROP TABLE and recovered by job ID.
	// A regular table with the same name prefix must still be replicated.
	shadow := buildCreateMaterializedViewShadowJobForTest(100, 300, 200, 1010)
	regular := buildCreateTableJobForTest(100, 400, "__mv_shadow_200_2", 1020)
	dropShadow := buildDropTableJobForTest(100, 300, 1030)
	dropShadow.ID = 1
	dropRegular := buildDropTableJobForTest(100, 400, 1040)
	dropRegular.ID = 2
	for _, job := range []*model.Job{
		buildCreateSchemaJobForTest(100, "test", 1000),
		shadow, regular, dropShadow, dropRegular,
	} {
		require.NoError(t, storage.handleDDLJob(job))
	}

	recoverTable := func(create, drop *model.Job, ts uint64) {
		t.Helper()
		require.NoError(t, storage.handleDDLJob(&model.Job{
			Type:       model.ActionRecoverTable,
			SchemaID:   create.SchemaID,
			TableID:    create.TableID,
			Query:      fmt.Sprintf("RECOVER TABLE BY JOB %d", drop.ID),
			BinlogInfo: &model.HistoryInfo{TableInfo: create.BinlogInfo.TableInfo, FinishedTS: ts},
		}))
	}
	recoverTable(shadow, dropShadow, 1050)
	recoverTable(regular, dropRegular, 1060)
	require.Equal(t, TableKindMaterializedViewShadow, storage.tableMap[300].Kind)
	assertPhysicalTableIDs(t, storage, 1060, []int64{400})

	require.NoError(t, storage.handleDDLJob(buildDropTableJobForTest(100, 300, 1070)))
	require.NotContains(t, storage.tableMap, int64(300))
	require.Equal(t, []uint64{1010, 1030, 1050, 1070}, storage.tablesDDLHistory[300])
	require.Equal(t, []uint64{1000, 1020, 1040, 1060}, storage.tableTriggerDDLHistory)

	f := buildTableFilterByNameForTest("test", "*")
	events, err := storage.fetchTableDDLEvents(common.NewDispatcherID(), 300, f, nil, 1000, 1070)
	require.NoError(t, err)
	require.Empty(t, events)
	events, err = storage.fetchTableTriggerDDLEvents(f, nil, 1040, 0, 10)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, byte(model.ActionRecoverTable), events[0].Type)
	require.Equal(t, []commonEvent.Table{{SchemaID: 100, TableID: 400, Splitable: true}}, events[0].NeedAddedTables)
}

func TestReadWriteMeta(t *testing.T) {
	dbPath := fmt.Sprintf("/tmp/testdb-%s", t.Name())
	err := os.RemoveAll(dbPath)
	require.Nil(t, err)
	db, err := pebble.Open(dbPath, &pebble.Options{})
	require.Nil(t, err)
	defer db.Close()

	{
		gcTS := uint64(1000)
		upperBound := UpperBoundMeta{
			FinishedDDLTs: 3000,
			SchemaVersion: 4000,
			ResolvedTs:    1000,
		}

		writeGcTs(db, gcTS)
		writeUpperBoundMeta(db, upperBound)

		gcTSRead, err := readGcTs(db)
		require.Nil(t, err)
		require.Equal(t, gcTS, gcTSRead)

		upperBoundRead, err := readUpperBoundMeta(db)
		require.Nil(t, err)
		require.Equal(t, upperBound, upperBoundRead)
	}

	// update gcTs
	{
		gcTS := uint64(2000)

		writeGcTs(db, gcTS)

		gcTSRead, err := readGcTs(db)
		require.Nil(t, err)
		require.Equal(t, gcTS, gcTSRead)
	}

	// update upperbound
	{
		upperBound := UpperBoundMeta{
			FinishedDDLTs: 5000,
			SchemaVersion: 5000,
			ResolvedTs:    1000,
		}

		writeUpperBoundMeta(db, upperBound)

		upperBoundRead, err := readUpperBoundMeta(db)
		require.Nil(t, err)
		require.Equal(t, upperBound, upperBoundRead)
	}
}

func TestRegisterTable(t *testing.T) {
	type QueryTableInfoTestCase struct {
		tableID int64
		snapTs  uint64
		name    string
		deleted bool
	}
	testCases := []struct {
		name           string
		initialDBInfos []mockDBInfo
		ddlJobs        []*model.Job
		// tables registered before apply ddl
		// used for test to apply online ddl jobs
		preDDLTables []int64
		// tables registered after apply ddl
		// used for test to load and apply ddls from disk
		postDDLTables []int64
		queryCases    []QueryTableInfoTestCase
	}{
		{
			name: "create table registered before DDL",
			initialDBInfos: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   50,
						Name: ast.NewCIStr("test"),
					},
				},
			},
			ddlJobs: []*model.Job{
				buildCreateTableJobForTest(50, 99, "t1", 1000),
			},
			preDDLTables: []int64{99},
			queryCases: []QueryTableInfoTestCase{
				{
					tableID: 99,
					snapTs:  1000,
					name:    "t1",
				},
			},
		},
		{
			name: "create tables registered before DDL",
			initialDBInfos: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   50,
						Name: ast.NewCIStr("test"),
					},
				},
			},
			ddlJobs: []*model.Job{
				buildCreateTablesJobForTest(50, []int64{99, 100}, []string{"t1", "t2"}, 1000),
			},
			preDDLTables: []int64{99, 100},
			queryCases: []QueryTableInfoTestCase{
				{
					tableID: 99,
					snapTs:  1000,
					name:    "t1",
				},
				{
					tableID: 100,
					snapTs:  1000,
					name:    "t2",
				},
			},
		},
		{
			name: "rename table",
			initialDBInfos: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   50,
						Name: ast.NewCIStr("test"),
					},
					tables: []*model.TableInfo{
						{
							ID:   99,
							Name: ast.NewCIStr("t1"),
						},
					},
				},
			},
			ddlJobs: func() []*model.Job {
				return []*model.Job{
					buildRenameTableJobForTest(50, 99, "t2", 1000, nil), // rename table 99 to t2
				}
			}(),
			postDDLTables: []int64{99},
			queryCases: []QueryTableInfoTestCase{
				{
					tableID: 99,
					snapTs:  990,
					name:    "t1",
				},
				{
					tableID: 99,
					snapTs:  1000,
					name:    "t2",
				},
			},
		},
		{
			name: "truncate table",
			initialDBInfos: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   50,
						Name: ast.NewCIStr("test"),
					},
				},
			},
			ddlJobs: func() []*model.Job {
				return []*model.Job{
					buildCreateTableJobForTest(50, 100, "t3", 1010),        // create table 100
					buildTruncateTableJobForTest(50, 100, 101, "t3", 1020), // truncate table 100 to 101
				}
			}(),
			postDDLTables: []int64{100, 101},
			queryCases: []QueryTableInfoTestCase{
				{
					tableID: 100,
					snapTs:  1010,
					name:    "t3",
				},
				{
					tableID: 101,
					snapTs:  1020,
					name:    "t3",
				},
			},
		},
		{
			name: "create partition table",
			initialDBInfos: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   50,
						Name: ast.NewCIStr("test"),
					},
				},
			},
			ddlJobs: func() []*model.Job {
				return []*model.Job{
					buildCreatePartitionTableJobForTest(50, 102, "t4", []int64{201, 202, 203}, 1030), // create partition table 102
				}
			}(),
			postDDLTables: []int64{201, 202, 203},
			queryCases: []QueryTableInfoTestCase{
				{
					tableID: 201,
					snapTs:  1030,
					name:    "t4",
				},
				{
					tableID: 202,
					snapTs:  1030,
					name:    "t4",
				},
				{
					tableID: 203,
					snapTs:  1030,
					name:    "t4",
				},
			},
		},
		{
			name: "drop partition table",
			initialDBInfos: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   50,
						Name: ast.NewCIStr("test"),
					},
					tables: []*model.TableInfo{
						{
							ID:        102,
							Name:      ast.NewCIStr("t1"),
							Partition: buildPartitionDefinitionsForTest([]int64{201, 202, 203}),
						},
					},
				},
			},
			preDDLTables: []int64{201, 202, 203},
			ddlJobs: func() []*model.Job {
				return []*model.Job{
					buildDropPartitionTableJobForTest(50, 102, "t4", []int64{201, 202, 203}, 1030), // drop partition table 102
				}
			}(),
			queryCases: []QueryTableInfoTestCase{
				{
					tableID: 201,
					snapTs:  1029,
					name:    "t1",
				},
				{
					tableID: 202,
					snapTs:  1029,
					name:    "t1",
				},
				{
					tableID: 203,
					snapTs:  1029,
					name:    "t1",
				},
				{
					tableID: 201,
					snapTs:  1030,
					deleted: true,
				},
			},
		},
		{
			name: "drop schema",
			initialDBInfos: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{
						ID:   50,
						Name: ast.NewCIStr("test"),
					},
					tables: []*model.TableInfo{
						newEligibleTableInfoForTest(99, "t1"),
						newEligibleTableInfoForTest(100, "t2"),
						{
							ID:        102,
							Name:      ast.NewCIStr("pt"),
							Partition: buildPartitionDefinitionsForTest([]int64{201, 202}),
						},
					},
				},
			},
			preDDLTables:  []int64{99, 201},
			postDDLTables: []int64{100, 202},
			ddlJobs: []*model.Job{
				buildDropSchemaJobForTest(50, 1030),
			},
			queryCases: []QueryTableInfoTestCase{
				{
					tableID: 99,
					snapTs:  1029,
					name:    "t1",
				},
				{
					tableID: 99,
					snapTs:  1030,
					deleted: true,
				},
				{
					tableID: 100,
					snapTs:  1030,
					deleted: true,
				},
				{
					tableID: 201,
					snapTs:  1030,
					deleted: true,
				},
				{
					tableID: 202,
					snapTs:  1030,
					deleted: true,
				},
			},
		},
	}
	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			dbPath := fmt.Sprintf("/tmp/testdb-%s", t.Name())
			pStorage := newPersistentStorageForTest(dbPath, tt.initialDBInfos)
			for _, tableID := range tt.preDDLTables {
				err := pStorage.registerTable(tableID, 0) // second arguments is not important
				require.Nil(t, err)
			}
			for _, job := range tt.ddlJobs {
				err := pStorage.handleDDLJob(job)
				require.Nil(t, err)
			}
			for _, tableID := range tt.postDDLTables {
				err := pStorage.registerTable(tableID, 0) // second arguments is not important
				require.Nil(t, err)
			}
			for _, testCase := range tt.queryCases {
				tableInfo, err := pStorage.getTableInfo(testCase.tableID, testCase.snapTs)
				if testCase.deleted {
					require.Nil(t, tableInfo)
					if _, ok := err.(*TableDeletedError); !ok {
						t.Error("expect TableDeletedError, but got", err)
					}
				} else {
					require.Nil(t, err)
					require.Equal(t, testCase.name, tableInfo.TableName.Table)
				}
			}
			pStorage.close()
		})
	}
}

func TestRegisterTableBuildsConsistentVersionStoreSnapshot(t *testing.T) {
	const (
		schemaID = int64(50)
		tableID  = int64(99)
		ddlTs    = uint64(1000)
	)

	pStorage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
		{
			dbInfo: &model.DBInfo{
				ID:   schemaID,
				Name: ast.NewCIStr("test"),
			},
			tables: []*model.TableInfo{
				{
					ID:   tableID,
					Name: ast.NewCIStr("t1"),
				},
			},
		},
	})
	t.Cleanup(func() {
		require.NoError(t, pStorage.close())
	})

	ddlReadyToPersist := make(chan struct{})
	continuePersistDDL := make(chan struct{})
	ddlPersisted := make(chan struct{})
	continueDDL := make(chan struct{})
	versionStoreSnapshotCreated := make(chan bool, 1)
	continueRegisterTable := make(chan struct{})
	var releasePersistDDLOnce, releaseDDLOnce, releaseRegisterTableOnce sync.Once
	releasePersistDDL := func() {
		releasePersistDDLOnce.Do(func() { close(continuePersistDDL) })
	}
	releaseDDL := func() {
		releaseDDLOnce.Do(func() { close(continueDDL) })
	}
	releaseRegisterTable := func() {
		releaseRegisterTableOnce.Do(func() { close(continueRegisterTable) })
	}
	t.Cleanup(func() {
		releaseRegisterTable()
		releaseDDL()
		releasePersistDDL()
	})

	const failpointPrefix = "github.com/pingcap/ticdc/logservice/schemastore/"
	require.NoError(t, failpoint.EnableCall(failpointPrefix+"beforePersistingDDL", func() {
		close(ddlReadyToPersist)
		<-continuePersistDDL
	}))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable(failpointPrefix+"beforePersistingDDL"))
	})
	require.NoError(t, failpoint.EnableCall(failpointPrefix+"afterPersistingDDL", func() {
		close(ddlPersisted)
		<-continueDDL
	}))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable(failpointPrefix+"afterPersistingDDL"))
	})
	require.NoError(t, failpoint.EnableCall(failpointPrefix+"afterCreatingVersionStoreSnapshot", func(storage *persistentStorage) {
		lockProtected := !storage.mu.TryLock()
		if !lockProtected {
			storage.mu.Unlock()
		}
		versionStoreSnapshotCreated <- lockProtected
		<-continueRegisterTable
	}))
	t.Cleanup(func() {
		require.NoError(t, failpoint.Disable(failpointPrefix+"afterCreatingVersionStoreSnapshot"))
	})

	ddlDone := make(chan error, 1)
	go func() {
		ddlDone <- pStorage.handleDDLJob(buildRenameTableJobForTest(schemaID, tableID, "t2", ddlTs, nil))
	}()
	<-ddlReadyToPersist

	registerDone := make(chan error, 1)
	go func() {
		registerDone <- pStorage.registerTable(tableID, 0)
	}()
	lockProtected := <-versionStoreSnapshotCreated

	releasePersistDDL()
	<-ddlPersisted

	// The DDL is now on disk but cannot publish its history while registration
	// holds the read lock. Registration captures the old disk/history view, and
	// the DDL is subsequently added through the normal online apply path.
	releaseDDL()
	if !lockProtected {
		// Force the original inconsistent view when the read lock is absent:
		// the history is published before registration resumes from its old snapshot.
		require.NoError(t, <-ddlDone)
	}
	releaseRegisterTable()
	require.NoError(t, <-registerDone)
	if lockProtected {
		require.NoError(t, <-ddlDone)
	}
	require.True(t, lockProtected,
		"the Pebble snapshot and DDL history must be captured under the same read lock")
	tableInfo, err := pStorage.getTableInfo(tableID, ddlTs)
	require.NoError(t, err)
	require.Equal(t, "t2", tableInfo.TableName.Table)
}

func TestGCPersistStorage(t *testing.T) {
	dbPath := fmt.Sprintf("/tmp/testdb-%s", t.Name())
	err := os.RemoveAll(dbPath)
	require.Nil(t, err)

	schemaID := int64(300)
	tableID1 := int64(100)
	tableID2 := int64(200)

	initialDBInfos := []mockDBInfo{
		{
			dbInfo: &model.DBInfo{
				ID:   schemaID,
				Name: ast.NewCIStr("test"),
			},
			tables: []*model.TableInfo{
				{
					ID:   tableID1,
					Name: ast.NewCIStr("t1"),
				},
				{
					ID:   tableID2,
					Name: ast.NewCIStr("t2"),
				},
			},
		},
	}

	pStorage := newPersistentStorageForTest(dbPath, initialDBInfos)

	// create table t3
	tableID3 := int64(500)
	{
		ddlEvent := &model.Job{
			Type:     model.ActionCreateTable,
			SchemaID: schemaID,
			TableID:  tableID3,
			BinlogInfo: &model.HistoryInfo{
				SchemaVersion: 501,
				TableInfo: &model.TableInfo{
					ID:   tableID3,
					Name: ast.NewCIStr("t3"),
				},
				FinishedTS: 602,
			},
		}
		pStorage.handleDDLJob(ddlEvent)
	}

	// drop table t2
	{
		ddlEvent := &model.Job{
			Type:     model.ActionDropTable,
			SchemaID: schemaID,
			TableID:  tableID2,
			BinlogInfo: &model.HistoryInfo{
				SchemaVersion: 503,
				TableInfo:     nil,
				FinishedTS:    603,
			},
		}
		pStorage.handleDDLJob(ddlEvent)
	}

	// rename table t1
	{
		ddlEvent := &model.Job{
			Type:     model.ActionRenameTable,
			SchemaID: schemaID,
			TableID:  tableID1,
			BinlogInfo: &model.HistoryInfo{
				SchemaVersion: 505,
				TableInfo: &model.TableInfo{
					ID:   tableID1,
					Name: ast.NewCIStr("t1_r"),
				},
				FinishedTS: 605,
			},
		}
		pStorage.handleDDLJob(ddlEvent)
	}

	// write upper bound
	newUpperBound := UpperBoundMeta{
		FinishedDDLTs: 700,
		SchemaVersion: 509,
		ResolvedTs:    705,
	}
	{
		writeUpperBoundMeta(pStorage.db, newUpperBound)
	}

	// mock gc
	newGcTs1 := uint64(601)
	{
		databaseInfo := []mockDBInfo{
			{
				dbInfo: &model.DBInfo{
					ID:   schemaID,
					Name: ast.NewCIStr("test"),
				},
				tables: []*model.TableInfo{
					{
						ID:   tableID1,
						Name: ast.NewCIStr("t1"),
					},
					{
						ID:   tableID2,
						Name: ast.NewCIStr("t2"),
					},
				},
			},
		}
		mockWriteKVSnapOnDisk(pStorage.db, newGcTs1, databaseInfo)

		require.Equal(t, 3, len(pStorage.tableTriggerDDLHistory))
		require.Equal(t, 3, len(pStorage.tablesDDLHistory))
		pStorage.cleanObsoleteDataInMemory(newGcTs1)
		require.Equal(t, 3, len(pStorage.tableTriggerDDLHistory))
		require.Equal(t, 3, len(pStorage.tablesDDLHistory))
	}

	// mock gc again with a register table
	pStorage.registerTable(tableID1, newGcTs1+1)
	newGcTs2 := uint64(603)
	{
		databaseInfo := []mockDBInfo{
			{
				dbInfo: &model.DBInfo{
					ID:   schemaID,
					Name: ast.NewCIStr("test"),
				},
				tables: []*model.TableInfo{
					{
						ID:   tableID1,
						Name: ast.NewCIStr("t1"),
					},
					{
						ID:   tableID2,
						Name: ast.NewCIStr("t3"),
					},
				},
			},
		}
		mockWriteKVSnapOnDisk(pStorage.db, newGcTs2, databaseInfo)

		require.Equal(t, 3, len(pStorage.tableTriggerDDLHistory))
		require.Equal(t, 3, len(pStorage.tablesDDLHistory))
		pStorage.cleanObsoleteDataInMemory(newGcTs2)
		require.Equal(t, 1, len(pStorage.tableTriggerDDLHistory))
		require.Equal(t, uint64(605), pStorage.tableTriggerDDLHistory[0])
		require.Equal(t, 1, len(pStorage.tablesDDLHistory))
		require.Equal(t, 1, len(pStorage.tablesDDLHistory[tableID1]))
		tableInfoT1, err := pStorage.getTableInfo(tableID1, newGcTs2)
		require.Nil(t, err)
		require.Equal(t, "t1", tableInfoT1.TableName.Table)
		tableInfoT1, err = pStorage.getTableInfo(tableID1, 606)
		require.Nil(t, err)
		require.Equal(t, "t1_r", tableInfoT1.TableName.Table)
	}

	pStorage = loadPersistentStorageForTest(pStorage.db, newGcTs2, newUpperBound)
	{
		require.Equal(t, newGcTs2, pStorage.gcTs)
		require.Equal(t, newUpperBound, pStorage.upperBound)
		require.Equal(t, 1, len(pStorage.tableTriggerDDLHistory))
		require.Equal(t, uint64(605), pStorage.tableTriggerDDLHistory[0])
		require.Equal(t, 1, len(pStorage.tablesDDLHistory))
		require.Equal(t, 1, len(pStorage.tablesDDLHistory[tableID1]))
	}

	// TODO: test obsolete data can be removed
}

func TestRenameTable(t *testing.T) {
	// Case: query specifies both old and new schema; use query for old schema/table.
	// use t;
	job := buildRenameTableJobForTest(100, 101, "t1", 101, &model.InvolvingSchemaInfo{
		Database: "t",
		Table:    "t3",
	})
	job.Query = "RENAME TABLE t3 TO test.t1"
	ddl, _ := buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "test", Tables: map[int64]bool{101: true, 102: true}},
			200: {Name: "t", Tables: map[int64]bool{103: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			101: {SchemaID: 100, Name: "t1"},
			102: {SchemaID: 100, Name: "t2"},
			103: {SchemaID: 200, Name: "t3"},
		},
	})
	assert.Equal(t, "RENAME TABLE `t`.`t3` TO `test`.`t1`", ddl.Query)

	// Case: same-schema rename, query omits schema; fallback to InvolvingSchemaInfo.
	// use test;
	job = buildRenameTableJobForTest(100, 101, "t2", 100, &model.InvolvingSchemaInfo{
		Database: "test",
		Table:    "t1",
	})
	job.Query = "RENAME TABLE t1 TO t2"
	ddl, _ = buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "test", Tables: map[int64]bool{101: true, 102: true}},
			200: {Name: "t", Tables: map[int64]bool{103: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			101: {SchemaID: 100, Name: "t1"},
			102: {SchemaID: 100, Name: "t2"},
			103: {SchemaID: 200, Name: "t3"},
		},
	})
	assert.Equal(t, "RENAME TABLE `test`.`t1` TO `test`.`t2`", ddl.Query)

	// Case: ALTER TABLE ... RENAME TO, same-schema rename; fallback to InvolvingSchemaInfo.
	// use test;
	job = buildRenameTableJobForTest(100, 101, "t2", 100, &model.InvolvingSchemaInfo{
		Database: "test",
		Table:    "t1",
	})
	job.Query = "ALTER TABLE t1 RENAME TO t2"
	ddl, _ = buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "test", Tables: map[int64]bool{101: true, 102: true}},
			200: {Name: "t", Tables: map[int64]bool{103: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			101: {SchemaID: 100, Name: "t1"},
			102: {SchemaID: 100, Name: "t2"},
			103: {SchemaID: 200, Name: "t3"},
		},
	})
	assert.Equal(t, "RENAME TABLE `test`.`t1` TO `test`.`t2`", ddl.Query)

	// Case: args provide old schema name, should override InvolvingSchemaInfo (ExtraSchemaID == SchemaID).
	// use SalesDB;
	job = buildRenameTableJobForTest(100, 101, "t1", 100, &model.InvolvingSchemaInfo{
		Database: "salesdb",
		Table:    "t1",
	})
	job.Version = model.JobVersion2
	job.FillArgs(&model.RenameTableArgs{
		OldSchemaID:   200,
		OldSchemaName: ast.NewCIStr("SalesDB"),
		NewTableName:  ast.NewCIStr("t1"),
	})
	job.Query = "RENAME TABLE t1 TO ArchiveDB.t1"
	ddl, _ = buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "ArchiveDB", Tables: map[int64]bool{101: true}},
			200: {Name: "SalesDB", Tables: map[int64]bool{101: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			101: {SchemaID: 100, Name: "t1"},
		},
	})
	assert.Equal(t, "RENAME TABLE `SalesDB`.`t1` TO `ArchiveDB`.`t1`", ddl.Query)

	// Case: query omits old schema; ExtraSchemaID overwrites normalized InvolvingSchemaInfo to recover case.
	job = buildRenameTableJobForTest(100, 101, "t1", 100, &model.InvolvingSchemaInfo{
		Database: "salesdb",
		Table:    "t1",
	})
	job.Query = "RENAME TABLE t1 TO ArchiveDB.t1"
	ddl, _ = buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "ArchiveDB", Tables: map[int64]bool{101: true}},
			200: {Name: "SalesDB", Tables: map[int64]bool{101: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			101: {SchemaID: 200, Name: "t1"},
		},
	})
	assert.Equal(t, "RENAME TABLE `SalesDB`.`t1` TO `ArchiveDB`.`t1`", ddl.Query)

	// Case: args provide old schema name, no InvolvingSchemaInfo.
	job = buildRenameTableJobForTest(100, 101, "t1", 100, nil)
	job.Version = model.JobVersion2
	job.FillArgs(&model.RenameTableArgs{
		OldSchemaID:   200,
		OldSchemaName: ast.NewCIStr("SalesDB"),
		NewTableName:  ast.NewCIStr("t1"),
	})
	job.Query = "RENAME TABLE t1 TO ArchiveDB.t1"
	ddl, _ = buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "ArchiveDB", Tables: map[int64]bool{101: true}},
			200: {Name: "SalesDB", Tables: map[int64]bool{101: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			101: {SchemaID: 200, Name: "t1"},
		},
	})
	assert.Equal(t, "RENAME TABLE `SalesDB`.`t1` TO `ArchiveDB`.`t1`", ddl.Query)
}

func TestRenameTableRepairsOldTableMetadata(t *testing.T) {
	t.Run("same schema", func(t *testing.T) {
		job := buildRenameTableJobForTest(100, 101, "t2", 100, &model.InvolvingSchemaInfo{
			Database: "test",
			Table:    "t1",
		})
		job.Query = "RENAME TABLE t1 TO t2"
		rawEvent, _ := buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "test", Tables: map[int64]bool{101: true}},
			},
			// Simulate a snapshot that already contains the post-rename table name.
			tableMap: map[int64]*BasicTableInfo{
				101: {SchemaID: 100, Name: "t2"},
			},
		})

		require.Equal(t, "RENAME TABLE `test`.`t1` TO `test`.`t2`", rawEvent.Query)
		require.Equal(t, int64(100), rawEvent.ExtraSchemaID)
		require.Equal(t, "test", rawEvent.ExtraSchemaName)
		require.Equal(t, "t1", rawEvent.ExtraTableName)

		ddlEvent, ok, err := buildDDLEventForRenameTable(&rawEvent, nil, 0)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []commonEvent.SchemaTableName{{SchemaName: "test", TableName: "t1"}}, ddlEvent.BlockedTableNames)
		require.Equal(t, &commonEvent.TableNameChange{
			AddName:  []commonEvent.SchemaTableName{{SchemaName: "test", TableName: "t2"}},
			DropName: []commonEvent.SchemaTableName{{SchemaName: "test", TableName: "t1"}},
		}, ddlEvent.TableNameChange)
	})

	t.Run("cross schema with old TiDB job args", func(t *testing.T) {
		job := buildRenameTableJobForTest(100, 101, "t1", 100, nil)
		job.Version = model.JobVersion1
		job.FillArgs(&model.RenameTableArgs{
			OldSchemaID:  200,
			NewTableName: ast.NewCIStr("t1"),
		})
		_, err := job.Encode(true)
		require.NoError(t, err)
		job.Query = "RENAME TABLE t1 TO target_db.t1"
		rawEvent, _ := buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "target_db", Tables: map[int64]bool{101: true}},
				200: {Name: "source_db", Tables: map[int64]bool{}},
			},
			// Simulate a snapshot that has already moved the table to the new schema.
			tableMap: map[int64]*BasicTableInfo{
				101: {SchemaID: 100, Name: "t1"},
			},
		})

		require.Equal(t, "RENAME TABLE `source_db`.`t1` TO `target_db`.`t1`", rawEvent.Query)
		require.Equal(t, int64(200), rawEvent.ExtraSchemaID)
		require.Equal(t, "source_db", rawEvent.ExtraSchemaName)
		require.Equal(t, "t1", rawEvent.ExtraTableName)

		ddlEvent, ok, err := buildDDLEventForRenameTable(&rawEvent, nil, 0)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []commonEvent.SchemaIDChange{{
			TableID:     101,
			OldSchemaID: 200,
			NewSchemaID: 100,
		}}, ddlEvent.UpdatedSchemas)
		require.Equal(t, &commonEvent.TableNameChange{
			AddName:  []commonEvent.SchemaTableName{{SchemaName: "target_db", TableName: "t1"}},
			DropName: []commonEvent.SchemaTableName{{SchemaName: "source_db", TableName: "t1"}},
		}, ddlEvent.TableNameChange)

		ddlEvent, ok, err = buildDDLEventForRenameTable(
			&rawEvent, buildTableFilterByNameForTest("source_db", "*"), 0)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, &commonEvent.InfluencedTables{
			InfluenceType: commonEvent.InfluenceTypeNormal,
			TableIDs:      []int64{101},
		}, ddlEvent.NeedDroppedTables)
		require.Equal(t, &commonEvent.TableNameChange{
			DropName: []commonEvent.SchemaTableName{{SchemaName: "source_db", TableName: "t1"}},
		}, ddlEvent.TableNameChange)
	})

	t.Run("parse normalized query with ANSI quotes", func(t *testing.T) {
		job := buildRenameTableJobForTest(100, 101, "NewTable", 100, &model.InvolvingSchemaInfo{
			Database: "sourcedb",
			Table:    "oldtable",
		})
		job.Version = model.JobVersion2
		job.SQLMode = mysql.ModeANSIQuotes
		job.FillArgs(&model.RenameTableArgs{
			OldSchemaID:   200,
			OldSchemaName: ast.NewCIStr("SourceDB"),
			NewTableName:  ast.NewCIStr("NewTable"),
		})
		job.Query = `RENAME TABLE "SourceDB"."OldTable" TO "TargetDB"."NewTable"`

		rawEvent, _ := buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "TargetDB", Tables: map[int64]bool{101: true}},
				200: {Name: "SourceDB", Tables: map[int64]bool{}},
			},
			tableMap: map[int64]*BasicTableInfo{
				101: {SchemaID: 100, Name: "NewTable"},
			},
		})

		require.Equal(t, int64(200), rawEvent.ExtraSchemaID)
		require.Equal(t, "SourceDB", rawEvent.ExtraSchemaName)
		require.Equal(t, "OldTable", rawEvent.ExtraTableName)
		require.Equal(t, "RENAME TABLE `SourceDB`.`OldTable` TO `TargetDB`.`NewTable`", rawEvent.Query)
	})

	t.Run("prefer job args when query schema ID is inconsistent", func(t *testing.T) {
		job := buildRenameTableJobForTest(100, 101, "target_t", 100, nil)
		job.Version = model.JobVersion2
		job.FillArgs(&model.RenameTableArgs{
			OldSchemaID:   200,
			OldSchemaName: ast.NewCIStr("source_db"),
			NewTableName:  ast.NewCIStr("target_t"),
		})
		job.Query = "RENAME TABLE wrong_db.source_t TO target_db.target_t"

		rawEvent, _ := buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "target_db", Tables: map[int64]bool{101: true}},
				200: {Name: "source_db", Tables: map[int64]bool{}},
				300: {Name: "wrong_db", Tables: map[int64]bool{}},
			},
			// The snapshot contains the post-rename identity and must not be mixed in.
			tableMap: map[int64]*BasicTableInfo{
				101: {SchemaID: 100, Name: "target_t"},
			},
		})

		require.Equal(t, int64(200), rawEvent.ExtraSchemaID)
		require.Equal(t, "source_db", rawEvent.ExtraSchemaName)
		require.Equal(t, "source_t", rawEvent.ExtraTableName)
		require.Equal(t, "RENAME TABLE `source_db`.`source_t` TO `target_db`.`target_t`", rawEvent.Query)
	})

	t.Run("fall back to complete snapshot identity", func(t *testing.T) {
		job := buildRenameTableJobForTest(100, 101, "target_t", 100, nil)

		rawEvent, _ := buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "snapshot_db", Tables: map[int64]bool{101: true}},
			},
			tableMap: map[int64]*BasicTableInfo{
				101: {SchemaID: 100, Name: "snapshot_t"},
			},
		})

		require.Equal(t, int64(100), rawEvent.ExtraSchemaID)
		require.Equal(t, "snapshot_db", rawEvent.ExtraSchemaName)
		require.Equal(t, "snapshot_t", rawEvent.ExtraTableName)
	})
}

func TestBuildPersistedDDLEventForRenameTablesFallbackOldTableName(t *testing.T) {
	job := buildRenameTablesJobForTest(
		[]int64{100, 100},
		[]int64{105, 105},
		[]int64{200, 201},
		[]string{"source_db", "source_db"},
		[]string{"", ""},
		[]string{"target_t1", "target_t2"},
		1010,
	)
	job.Query = "RENAME TABLE `source_db`.`source_t1` TO `target_db`.`target_t1`, `source_db`.`source_t2` TO `target_db`.`target_t2`"

	ddl, _ := buildPersistedDDLEventForRenameTables(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "source_db", Tables: map[int64]bool{200: true, 201: true}},
			105: {Name: "target_db", Tables: map[int64]bool{200: true, 201: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			200: {SchemaID: 100, Name: "source_t1"},
		},
	})

	assert.Equal(t,
		"RENAME TABLE `source_db`.`source_t1` TO `target_db`.`target_t1`;"+
			"RENAME TABLE `source_db`.`source_t2` TO `target_db`.`target_t2`;",
		ddl.Query)
	assert.Equal(t, []string{"source_t1", "source_t2"}, ddl.ExtraTableNames)
	assert.Equal(t, []string{"source_db", "source_db"}, ddl.ExtraSchemaNames)
	assert.Equal(t, []string{"target_db", "target_db"}, ddl.SchemaNames)
}

func TestBuildPersistedDDLEventForRenameTablesCyclicRename(t *testing.T) {
	// Simulate: rename table a to c, b to a, c to b.
	// Table c only exists as a temporary name inside this statement.
	job := buildRenameTablesJobForTest(
		[]int64{100, 100, 100},
		[]int64{100, 100, 100},
		[]int64{200, 201, 201},
		[]string{"test", "test", "test"},
		[]string{"", "", ""},
		[]string{"c", "a", "b"},
		1010,
	)
	job.Query = "RENAME TABLE `test`.`a` TO `test`.`c`, `test`.`b` TO `test`.`a`, `test`.`c` TO `test`.`b`"

	ddl, _ := buildPersistedDDLEventForRenameTables(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "test", Tables: map[int64]bool{200: true, 201: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			200: {SchemaID: 100, Name: "a"},
			201: {SchemaID: 100, Name: "b"},
		},
	})

	assert.Equal(t,
		"RENAME TABLE `test`.`a` TO `test`.`c`;"+
			"RENAME TABLE `test`.`b` TO `test`.`a`;"+
			"RENAME TABLE `test`.`c` TO `test`.`b`;",
		ddl.Query)
	assert.Equal(t, []string{"a", "b", "c"}, ddl.ExtraTableNames)
}

func TestBuildPersistedDDLEventForRenameTablesPreferQueryNames(t *testing.T) {
	job := buildRenameTablesJobForTest(
		[]int64{100, 100},
		[]int64{105, 105},
		[]int64{200, 201},
		[]string{"source_db", "source_db"},
		[]string{"source_t1_from_args", "source_t2_from_args"},
		[]string{"target_t1", "target_t2"},
		1010,
	)
	job.Query = "RENAME TABLE `source_db`.`source_t1_from_query` TO `target_db`.`target_t1`, `source_db`.`source_t2_from_query` TO `target_db`.`target_t2`"

	ddl, _ := buildPersistedDDLEventForRenameTables(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "source_db", Tables: map[int64]bool{200: true, 201: true}},
			105: {Name: "target_db", Tables: map[int64]bool{200: true, 201: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			200: {SchemaID: 100, Name: "source_t1_from_store"},
			201: {SchemaID: 100, Name: "source_t2_from_store"},
		},
	})

	assert.Equal(t, []string{"source_t1_from_query", "source_t2_from_query"}, ddl.ExtraTableNames)
	assert.Equal(t, []string{"source_db", "source_db"}, ddl.ExtraSchemaNames)
	assert.Equal(t,
		"RENAME TABLE `source_db`.`source_t1_from_query` TO `target_db`.`target_t1`;"+
			"RENAME TABLE `source_db`.`source_t2_from_query` TO `target_db`.`target_t2`;",
		ddl.Query)
}

func TestBuildPersistedDDLEventForRenameTablesKeepArgsWhenQueryUnavailable(t *testing.T) {
	job := buildRenameTablesJobForTest(
		[]int64{100, 100},
		[]int64{105, 105},
		[]int64{200, 201},
		[]string{"source_db", "source_db"},
		[]string{"source_t1_from_args", "source_t2_from_args"},
		[]string{"target_t1", "target_t2"},
		1010,
	)
	job.Query = "RENAME TABLE"

	require.NotPanics(t, func() {
		ddl, _ := buildPersistedDDLEventForRenameTables(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "source_db", Tables: map[int64]bool{200: true, 201: true}},
				105: {Name: "target_db", Tables: map[int64]bool{200: true, 201: true}},
			},
			tableMap: map[int64]*BasicTableInfo{
				200: {SchemaID: 100, Name: "source_t1_from_store"},
				201: {SchemaID: 100, Name: "source_t2_from_store"},
			},
		})

		assert.Equal(t, []string{"source_t1_from_args", "source_t2_from_args"}, ddl.ExtraTableNames)
		assert.Equal(t, []string{"source_db", "source_db"}, ddl.ExtraSchemaNames)
		assert.Equal(t,
			"RENAME TABLE `source_db`.`source_t1_from_args` TO `target_db`.`target_t1`;"+
				"RENAME TABLE `source_db`.`source_t2_from_args` TO `target_db`.`target_t2`;",
			ddl.Query)
	})
}

func TestBuildPersistedDDLEventForRenameTablesPanicOnQueryInfoLengthMismatch(t *testing.T) {
	job := buildRenameTablesJobForTest(
		[]int64{100, 100},
		[]int64{105, 105},
		[]int64{200, 201},
		[]string{"source_db", "source_db"},
		[]string{"source_t1", "source_t2"},
		[]string{"target_t1", "target_t2"},
		1010,
	)
	job.Query = "RENAME TABLE `source_db`.`source_t1` TO `target_db`.`target_t1`, `source_db`.`source_t2` TO `target_db`.`target_t2`, `source_db`.`source_t3` TO `target_db`.`target_t3`"

	require.Panics(t, func() {
		_, _ = buildPersistedDDLEventForRenameTables(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "source_db", Tables: map[int64]bool{200: true, 201: true}},
				105: {Name: "target_db", Tables: map[int64]bool{200: true, 201: true}},
			},
			tableMap: map[int64]*BasicTableInfo{
				200: {SchemaID: 100, Name: "source_t1"},
				201: {SchemaID: 100, Name: "source_t2"},
			},
		})
	})
}

func TestBuildPersistedDDLEventEscapesIdentifiers(t *testing.T) {
	t.Run("rename tables", func(t *testing.T) {
		job := buildRenameTablesJobForTest(
			[]int64{100, 100},
			[]int64{105, 105},
			[]int64{200, 201},
			[]string{"source`db", "source`db"},
			[]string{"source`t1", "source`t2"},
			[]string{"target`t1", "target`t2"},
			1010,
		)

		ddl, _ := buildPersistedDDLEventForRenameTables(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "source`db", Tables: map[int64]bool{200: true, 201: true}},
				105: {Name: "target`db", Tables: map[int64]bool{200: true, 201: true}},
			},
			tableMap: map[int64]*BasicTableInfo{
				200: {SchemaID: 100, Name: "source`t1"},
				201: {SchemaID: 100, Name: "source`t2"},
			},
		})

		assert.Equal(t,
			"RENAME TABLE `source``db`.`source``t1` TO `target``db`.`target``t1`;"+
				"RENAME TABLE `source``db`.`source``t2` TO `target``db`.`target``t2`;",
			ddl.Query)
	})

	t.Run("rename table", func(t *testing.T) {
		job := buildRenameTableJobForTest(100, 101, "target`t", 100, &model.InvolvingSchemaInfo{
			Database: "source`db",
			Table:    "source`t",
		})
		// Keep empty to force using InvolvingSchemaInfo as source name.
		job.Query = ""

		ddl, _ := buildPersistedDDLEventForRenameTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "target`db", Tables: map[int64]bool{101: true}},
				200: {Name: "source`db", Tables: map[int64]bool{}},
			},
			tableMap: map[int64]*BasicTableInfo{
				101: {SchemaID: 200, Name: "source`t"},
			},
		})

		assert.Equal(t, "RENAME TABLE `source``db`.`source``t` TO `target``db`.`target``t`", ddl.Query)
	})

	t.Run("drop table", func(t *testing.T) {
		job := buildDropTableJobForTest(100, 200, 1000)
		ddl, _ := buildPersistedDDLEventForDropTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "schema`x", Tables: map[int64]bool{200: true}},
			},
			tableMap: map[int64]*BasicTableInfo{
				200: {SchemaID: 100, Name: "table`x"},
			},
		})
		assert.Equal(t, "DROP TABLE `schema``x`.`table``x`", ddl.Query)
	})

	t.Run("drop view", func(t *testing.T) {
		job := buildDropViewJobForTest(100, 1000)
		job.TableName = "view`x"
		ddl, _ := buildPersistedDDLEventForDropView(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "schema`x", Tables: map[int64]bool{}},
			},
		})
		assert.Equal(t, "DROP VIEW `schema``x`.`view``x`", ddl.Query)
	})

	t.Run("exchange partition", func(t *testing.T) {
		job := buildExchangePartitionJobForTest(100, 200, 300, "pt`x", []int64{301}, 1000)
		job.Query = "ALTER TABLE `with table` EXCHANGE PARTITION `p``0` WITH TABLE `ignored2`.`ignored2` WITHOUT VALIDATION"

		ddl, err := buildPersistedDDLEventForExchangePartition(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "normal`db", Tables: map[int64]bool{200: true}},
				101: {Name: "part`db", Tables: map[int64]bool{300: true}},
			},
			tableMap: map[int64]*BasicTableInfo{
				200: {SchemaID: 100, Name: "normal`t"},
				300: {SchemaID: 101, Name: "pt`x"},
			},
			partitionMap: map[int64]BasicPartitionInfo{
				300: {
					301: nil,
				},
			},
		})
		require.NoError(t, err)

		assert.Equal(t,
			"ALTER TABLE `part``db`.`pt``x` EXCHANGE PARTITION `p``0` WITH TABLE `normal``db`.`normal``t` WITHOUT VALIDATION",
			ddl.Query)
	})
}

func TestBuildDDLEventForRenameTablesForPartitionTable(t *testing.T) {
	normalInfo := newEligibleTableInfoForTest(200, "normal_new")
	partitionInfo := newEligiblePartitionTableInfoForTest(300, "partition_new", []model.PartitionDefinition{
		{ID: 301},
		{ID: 302},
	})
	partitionInfo2 := newEligiblePartitionTableInfoForTest(400, "partition_new_2", []model.PartitionDefinition{
		{ID: 401},
		{ID: 402},
	})

	t.Run("normal table then partition table", func(t *testing.T) {
		rawEvent := &PersistedDDLEvent{
			Type:       byte(model.ActionRenameTables),
			SchemaID:   110,
			SchemaName: "target_normal",
			TableName:  normalInfo.Name.O,
			TableInfo:  normalInfo,
			Query: "RENAME TABLE `source_normal`.`normal_old` TO `target_normal`.`normal_new`;" +
				"RENAME TABLE `source_partition`.`partition_old` TO `target_partition`.`partition_new`;",
			FinishedTs:       1010,
			SchemaIDs:        []int64{110, 111},
			SchemaNames:      []string{"target_normal", "target_partition"},
			ExtraSchemaIDs:   []int64{100, 101},
			ExtraSchemaNames: []string{"source_normal", "source_partition"},
			ExtraTableNames:  []string{"normal_old", "partition_old"},
			MultipleTableInfos: []*model.TableInfo{
				normalInfo,
				partitionInfo,
			},
		}

		ddlEvent, ok, err := buildDDLEventForRenameTables(rawEvent, nil, 301)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []int64{common.DDLSpanTableID, 200, 301, 302}, ddlEvent.BlockedTables.TableIDs)
		require.Equal(t, []commonEvent.SchemaIDChange{
			{TableID: 200, OldSchemaID: 100, NewSchemaID: 110},
			{TableID: 301, OldSchemaID: 101, NewSchemaID: 111},
			{TableID: 302, OldSchemaID: 101, NewSchemaID: 111},
		}, ddlEvent.UpdatedSchemas)
		require.NotNil(t, ddlEvent.TableInfo)
		require.Equal(t, int64(300), ddlEvent.GetTableID())
		require.Equal(t, "target_partition", ddlEvent.TableInfo.GetSchemaName())
		require.Equal(t, "partition_new", ddlEvent.TableInfo.GetTableName())
	})

	t.Run("partition table then normal table", func(t *testing.T) {
		rawEvent := &PersistedDDLEvent{
			Type:       byte(model.ActionRenameTables),
			SchemaID:   111,
			SchemaName: "target_partition",
			TableName:  partitionInfo.Name.O,
			TableInfo:  partitionInfo,
			Query: "RENAME TABLE `source_partition`.`partition_old` TO `target_partition`.`partition_new`;" +
				"RENAME TABLE `source_normal`.`normal_old` TO `target_normal`.`normal_new`;",
			FinishedTs:       1010,
			SchemaIDs:        []int64{111, 110},
			SchemaNames:      []string{"target_partition", "target_normal"},
			ExtraSchemaIDs:   []int64{101, 100},
			ExtraSchemaNames: []string{"source_partition", "source_normal"},
			ExtraTableNames:  []string{"partition_old", "normal_old"},
			MultipleTableInfos: []*model.TableInfo{
				partitionInfo,
				normalInfo,
			},
		}

		ddlEvent, ok, err := buildDDLEventForRenameTables(rawEvent, nil, 200)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []int64{common.DDLSpanTableID, 301, 302, 200}, ddlEvent.BlockedTables.TableIDs)
		require.Equal(t, []commonEvent.SchemaIDChange{
			{TableID: 301, OldSchemaID: 101, NewSchemaID: 111},
			{TableID: 302, OldSchemaID: 101, NewSchemaID: 111},
			{TableID: 200, OldSchemaID: 100, NewSchemaID: 110},
		}, ddlEvent.UpdatedSchemas)
		require.NotNil(t, ddlEvent.TableInfo)
		require.Equal(t, int64(200), ddlEvent.GetTableID())
		require.Equal(t, "target_normal", ddlEvent.TableInfo.GetSchemaName())
		require.Equal(t, "normal_new", ddlEvent.TableInfo.GetTableName())
	})

	t.Run("multiple partition tables", func(t *testing.T) {
		rawEvent := &PersistedDDLEvent{
			Type:       byte(model.ActionRenameTables),
			SchemaID:   111,
			SchemaName: "target_partition",
			TableName:  partitionInfo.Name.O,
			TableInfo:  partitionInfo,
			Query: "RENAME TABLE `source_partition`.`partition_old` TO `target_partition`.`partition_new`;" +
				"RENAME TABLE `source_partition_2`.`partition_old_2` TO `target_partition_2`.`partition_new_2`;",
			FinishedTs:       1010,
			SchemaIDs:        []int64{111, 121},
			SchemaNames:      []string{"target_partition", "target_partition_2"},
			ExtraSchemaIDs:   []int64{101, 120},
			ExtraSchemaNames: []string{"source_partition", "source_partition_2"},
			ExtraTableNames:  []string{"partition_old", "partition_old_2"},
			MultipleTableInfos: []*model.TableInfo{
				partitionInfo,
				partitionInfo2,
			},
		}

		ddlEvent, ok, err := buildDDLEventForRenameTables(rawEvent, nil, 402)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []int64{common.DDLSpanTableID, 301, 302, 401, 402}, ddlEvent.BlockedTables.TableIDs)
		require.Equal(t, []commonEvent.SchemaIDChange{
			{TableID: 301, OldSchemaID: 101, NewSchemaID: 111},
			{TableID: 302, OldSchemaID: 101, NewSchemaID: 111},
			{TableID: 401, OldSchemaID: 120, NewSchemaID: 121},
			{TableID: 402, OldSchemaID: 120, NewSchemaID: 121},
		}, ddlEvent.UpdatedSchemas)
		require.NotNil(t, ddlEvent.TableInfo)
		require.Equal(t, int64(400), ddlEvent.GetTableID())
		require.Equal(t, "target_partition_2", ddlEvent.TableInfo.GetSchemaName())
		require.Equal(t, "partition_new_2", ddlEvent.TableInfo.GetTableName())
	})
}

func TestParseRenameTablesQueryInfos(t *testing.T) {
	cases := []struct {
		name     string
		query    string
		parsed   bool
		expected []renameTableQueryInfo
	}{
		{
			name:   "multiple tables with schema",
			query:  "RENAME TABLE `db1`.`t1` TO `db2`.`t2`, `db1`.`t3` TO `db2`.`t4`",
			parsed: true,
			expected: []renameTableQueryInfo{
				{
					oldSchemaName: "db1",
					oldTableName:  "t1",
					newSchemaName: "db2",
					newTableName:  "t2",
				},
				{
					oldSchemaName: "db1",
					oldTableName:  "t3",
					newSchemaName: "db2",
					newTableName:  "t4",
				},
			},
		},
		{
			name:   "without schema names",
			query:  "RENAME TABLE `t1` TO `t2`",
			parsed: true,
			expected: []renameTableQueryInfo{
				{
					oldSchemaName: "",
					oldTableName:  "t1",
					newSchemaName: "",
					newTableName:  "t2",
				},
			},
		},
		{
			name:     "empty query",
			query:    "",
			parsed:   false,
			expected: nil,
		},
		{
			name:     "non rename statement",
			query:    "CREATE TABLE t(a INT)",
			parsed:   false,
			expected: nil,
		},
		{
			name:     "invalid sql",
			query:    "RENAME TABLE",
			parsed:   false,
			expected: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, parsed := parseRenameTablesQueryInfos(tc.query)
			assert.Equal(t, tc.parsed, parsed)
			assert.Equal(t, tc.expected, got)
		})
	}
}

func TestBuildPersistedDDLEventForCreateViewUsesStoredSelectStmt(t *testing.T) {
	job := buildCreateViewJobForTest(101, 100)
	job.TableName = "v"
	job.Query = "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `id` FROM `users`"
	job.BinlogInfo.TableInfo = &model.TableInfo{
		Name: ast.NewCIStr("v"),
		View: &model.ViewInfo{
			SelectStmt: "SELECT `id` FROM `source_db`.`users`",
		},
	}

	ddl, _ := buildPersistedDDLEventForCreateView(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			101: {Name: "target_db", Tables: map[int64]bool{}},
		},
	})

	require.NoError(t, normalizeCreateViewQueryWithStoredSelect(&ddl, nil))

	require.Equal(t,
		"CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `id` FROM `source_db`.`users`",
		ddl.Query)
	require.Equal(t, "target_db", ddl.SchemaName)
	require.Equal(t, "v", ddl.TableName)
}

func TestBuildPersistedDDLEventForCreateViewKeepsOriginalQueryForSameSchemaSelect(t *testing.T) {
	job := buildCreateViewJobForTest(101, 100)
	job.TableName = "v"
	job.Query = "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `id` FROM `users`"
	job.BinlogInfo.TableInfo = &model.TableInfo{
		Name: ast.NewCIStr("v"),
		View: &model.ViewInfo{
			SelectStmt: "SELECT `id` FROM `target_db`.`users`",
		},
	}

	ddl, _ := buildPersistedDDLEventForCreateView(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			101: {Name: "target_db", Tables: map[int64]bool{}},
		},
	})

	require.NoError(t, normalizeCreateViewQueryWithStoredSelect(&ddl, nil))

	require.Equal(t,
		"CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `id` FROM `users`",
		ddl.Query)
	require.Equal(t, "target_db", ddl.SchemaName)
	require.Equal(t, "v", ddl.TableName)
}

func TestBuildPersistedDDLEventForCreateViewQualifiesTableColumnReferences(t *testing.T) {
	cases := []struct {
		name       string
		query      string
		selectStmt string
		expected   string
	}{
		{
			name:       "cross schema unaliased table qualifier",
			query:      "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `orders`.`id` FROM `orders`",
			selectStmt: "SELECT `orders`.`id` AS `id` FROM `source_db`.`orders`",
			expected:   "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `source_db`.`orders`.`id` AS `id` FROM `source_db`.`orders`",
		},
		{
			name:       "same schema unaliased table qualifier",
			query:      "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `users`.`id` FROM `users`",
			selectStmt: "SELECT `users`.`id` AS `id` FROM `target_db`.`users`",
			expected:   "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `target_db`.`users`.`id` AS `id` FROM `target_db`.`users`",
		},
		{
			name:       "alias is preserved",
			query:      "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `orders`.`id` FROM `orders` AS `orders`",
			selectStmt: "SELECT `orders`.`id` AS `id` FROM `source_db`.`orders` AS `orders`",
			expected:   "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `orders`.`id` AS `id` FROM `source_db`.`orders` AS `orders`",
		},
		{
			name:       "ambiguous table qualifier is preserved",
			query:      "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `t`.`id` FROM `t`",
			selectStmt: "SELECT `t`.`id` AS `id` FROM `db1`.`t`, `db2`.`t`",
			expected:   "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `t`.`id` AS `id` FROM (`db1`.`t`) JOIN `db2`.`t`",
		},
		{
			name:       "subquery scopes are independent",
			query:      "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `q`.`id` FROM (SELECT `t`.`id` FROM `t`) AS `q`",
			selectStmt: "SELECT `q`.`id` AS `id` FROM (SELECT `t`.`id` AS `id` FROM `source_db`.`t`) AS `q`",
			expected:   "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `q`.`id` AS `id` FROM (SELECT `source_db`.`t`.`id` AS `id` FROM `source_db`.`t`) AS `q`",
		},
		{
			name:       "join table qualifier",
			query:      "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `orders`.`id`, `customers`.`name` FROM `orders` JOIN `customers` ON `orders`.`customer_id` = `customers`.`id`",
			selectStmt: "SELECT `orders`.`id` AS `id`, `customers`.`name` AS `name` FROM `source_db`.`orders` JOIN `crm_db`.`customers` ON `orders`.`customer_id` = `customers`.`id`",
			expected:   "CREATE ALGORITHM = UNDEFINED DEFINER = CURRENT_USER SQL SECURITY DEFINER VIEW `target_db`.`v` AS SELECT `source_db`.`orders`.`id` AS `id`,`crm_db`.`customers`.`name` AS `name` FROM `source_db`.`orders` JOIN `crm_db`.`customers` ON `source_db`.`orders`.`customer_id`=`crm_db`.`customers`.`id`",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := buildCreateViewJobForTest(101, 100)
			job.TableName = "v"
			job.Query = tc.query
			job.BinlogInfo.TableInfo = &model.TableInfo{
				Name: ast.NewCIStr("v"),
				View: &model.ViewInfo{
					SelectStmt: tc.selectStmt,
				},
			}

			ddl, _ := buildPersistedDDLEventForCreateView(buildPersistedDDLEventFuncArgs{
				job: job,
				databaseMap: map[int64]*BasicDatabaseInfo{
					101: {Name: "target_db", Tables: map[int64]bool{}},
				},
			})

			require.NoError(t, normalizeCreateViewQueryWithStoredSelect(&ddl, nil))
			require.Equal(t, tc.expected, ddl.Query)
			require.Equal(t, "target_db", ddl.SchemaName)
			require.Equal(t, "v", ddl.TableName)
		})
	}
}

func TestBuildDDLEventForNewTableDDL_CreateTableLikeBlockedTableNames(t *testing.T) {
	cases := []struct {
		name       string
		query      string
		schemaName string
		expected   []commonEvent.SchemaTableName
	}{
		{
			name:       "default schema",
			query:      "CREATE TABLE `b` LIKE `a`",
			schemaName: "test",
			expected: []commonEvent.SchemaTableName{
				{SchemaName: "test", TableName: "a"},
			},
		},
		{
			name:       "explicit schema",
			query:      "CREATE TABLE `b` LIKE `other`.`a`",
			schemaName: "test",
			expected: []commonEvent.SchemaTableName{
				{SchemaName: "other", TableName: "a"},
			},
		},
		{
			name:       "explicit target schema with persisted refer table",
			query:      "CREATE TABLE `extra`.`b` LIKE `test`.`a`",
			schemaName: "extra",
			expected: []commonEvent.SchemaTableName{
				{SchemaName: "test", TableName: "a"},
			},
		},
		{
			name:       "explicit target schema in same schema",
			query:      "CREATE TABLE `test`.`b` LIKE `a`",
			schemaName: "test",
			expected: []commonEvent.SchemaTableName{
				{SchemaName: "test", TableName: "a"},
			},
		},
	}

	for _, tc := range cases {
		rawEvent := &PersistedDDLEvent{
			Type:       byte(model.ActionCreateTable),
			SchemaID:   1,
			TableID:    2,
			SchemaName: tc.schemaName,
			TableName:  "b",
			Query:      tc.query,
			TableInfo:  &model.TableInfo{},
		}

		ddlEvent, ok, err := buildDDLEventForNewTableDDL(rawEvent, nil, 0)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, tc.expected, ddlEvent.BlockedTableNames)
	}
}

func TestBuildPersistedDDLEventForCreateTableLikeSetsReferTableID(t *testing.T) {
	cases := []struct {
		name            string
		query           string
		partitionIDs    []int64
		expectedReferID int64
		expectedQuery   string
	}{
		{
			name:            "non partition refer table",
			query:           "CREATE TABLE `b` LIKE `a`",
			partitionIDs:    nil,
			expectedReferID: 101,
		},
		{
			name:            "partition refer table",
			query:           "CREATE TABLE `b` LIKE `a`",
			partitionIDs:    []int64{111, 112},
			expectedReferID: 101,
		},
		{
			name:            "refer table name with different case",
			query:           "CREATE TABLE `b` LIKE `A`",
			partitionIDs:    nil,
			expectedReferID: 101,
		},
		{
			name:            "refer schema and table names with different case",
			query:           "CREATE TABLE `b` LIKE `TeSt`.`A`",
			partitionIDs:    nil,
			expectedReferID: 101,
			expectedQuery:   "CREATE TABLE `b` LIKE `TeSt`.`A`",
		},
	}

	for _, tc := range cases {
		job := buildCreateTableJobForTest(100, 200, "b", 1010)
		job.Query = tc.query
		partitionMap := map[int64]BasicPartitionInfo{}
		if len(tc.partitionIDs) > 0 {
			partitionInfo := make(BasicPartitionInfo)
			for _, id := range tc.partitionIDs {
				partitionInfo[id] = nil
			}
			partitionMap[tc.expectedReferID] = partitionInfo
		}
		ddl, _ := buildPersistedDDLEventForCreateTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "test", Tables: map[int64]bool{101: true, 200: true}},
			},
			tableMap: map[int64]*BasicTableInfo{
				101: {SchemaID: 100, Name: "a"},
				200: {SchemaID: 100, Name: "b"},
			},
			partitionMap: partitionMap,
		})
		require.Equal(t, tc.expectedReferID, ddl.ExtraTableID, tc.name)
		if tc.expectedQuery != "" {
			require.Equal(t, tc.expectedQuery, ddl.Query, tc.name)
		}
		if len(tc.partitionIDs) > 0 {
			require.ElementsMatch(t, tc.partitionIDs, ddl.ReferTablePartitionIDs, tc.name)
		} else {
			require.Empty(t, ddl.ReferTablePartitionIDs, tc.name)
		}
	}

	job := buildCreateTableJobForTest(200, 300, "b", 1010)
	job.Query = "CREATE TABLE `extra`.`b` LIKE `a`"
	job.InvolvingSchemaInfo = []model.InvolvingSchemaInfo{
		{Database: "extra", Table: "b"},
		{Database: "test", Table: "a", Mode: model.SharedInvolving},
	}
	ddl, _ := buildPersistedDDLEventForCreateTable(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "test", Tables: map[int64]bool{101: true}},
			200: {Name: "extra", Tables: map[int64]bool{300: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			101: {SchemaID: 100, Name: "a"},
			300: {SchemaID: 200, Name: "b"},
		},
	})
	require.Equal(t, int64(101), ddl.ExtraTableID)
}

func TestBuildPersistedDDLEventForCreateTableLikeUsesInvolvingReferSchema(t *testing.T) {
	job := buildCreateTableJobForTest(100, 200, "t", 1010)
	job.Query = "CREATE TABLE `dst_db`.`t` LIKE `t`"
	job.InvolvingSchemaInfo = []model.InvolvingSchemaInfo{
		{Database: "dst_db", Table: "t"},
		{Database: "src_db", Table: "t", Mode: model.SharedInvolving},
	}

	ddl, _ := buildPersistedDDLEventForCreateTable(buildPersistedDDLEventFuncArgs{
		job: job,
		databaseMap: map[int64]*BasicDatabaseInfo{
			100: {Name: "dst_db", Tables: map[int64]bool{200: true}},
			101: {Name: "src_db", Tables: map[int64]bool{201: true}},
		},
		tableMap: map[int64]*BasicTableInfo{
			200: {SchemaID: 100, Name: "t"},
			201: {SchemaID: 101, Name: "t"},
		},
	})

	require.Equal(t, int64(201), ddl.ExtraTableID)
	require.Equal(t, "CREATE TABLE `dst_db`.`t` LIKE `src_db`.`t`", ddl.Query)
}

func TestBuildPersistedDDLEventForCreateTableLikeKeepsOriginalQueryInSameSchema(t *testing.T) {
	cases := []struct {
		name  string
		query string
	}{
		{
			name:  "unqualified target table",
			query: "CREATE TABLE `dst` LIKE `src`",
		},
		{
			name:  "explicit target schema",
			query: "CREATE TABLE `test`.`dst` LIKE `src`",
		},
	}

	for _, tc := range cases {
		job := buildCreateTableJobForTest(100, 200, "dst", 1010)
		job.Query = tc.query
		job.InvolvingSchemaInfo = []model.InvolvingSchemaInfo{
			{Database: "test", Table: "dst"},
			{Database: "test", Table: "src", Mode: model.SharedInvolving},
		}

		ddl, _ := buildPersistedDDLEventForCreateTable(buildPersistedDDLEventFuncArgs{
			job: job,
			databaseMap: map[int64]*BasicDatabaseInfo{
				100: {Name: "test", Tables: map[int64]bool{101: true, 200: true}},
			},
			tableMap: map[int64]*BasicTableInfo{
				101: {SchemaID: 100, Name: "src"},
				200: {SchemaID: 100, Name: "dst"},
			},
		})

		require.Equal(t, int64(101), ddl.ExtraTableID, tc.name)
		require.Equal(t, tc.query, ddl.Query, tc.name)
	}
}

func TestBuildDDLEventForNewTableDDL_CreateTableLikeBlockedTables(t *testing.T) {
	rawEvent := &PersistedDDLEvent{
		Type:         byte(model.ActionCreateTable),
		SchemaID:     1,
		TableID:      2,
		SchemaName:   "test",
		TableName:    "b",
		Query:        "CREATE TABLE `b` LIKE `a`",
		TableInfo:    &model.TableInfo{},
		ExtraTableID: 101,
	}
	ddlEvent, ok, err := buildDDLEventForNewTableDDL(rawEvent, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.ElementsMatch(t, []int64{common.DDLSpanTableID, 101}, ddlEvent.BlockedTables.TableIDs)

	rawEvent.ReferTablePartitionIDs = []int64{111, 112}
	ddlEvent, ok, err = buildDDLEventForNewTableDDL(rawEvent, nil, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.ElementsMatch(t, []int64{common.DDLSpanTableID, 111, 112}, ddlEvent.BlockedTables.TableIDs)
}

func TestBuildDDLEventForNewTableDDL_CreateTableLikeBlockedTablesRespectFilter(t *testing.T) {
	rawEvent := &PersistedDDLEvent{
		Type:         byte(model.ActionCreateTable),
		SchemaID:     1,
		TableID:      2,
		SchemaName:   "test",
		TableName:    "t_new",
		Query:        "CREATE TABLE `t_new` LIKE `t_ref`",
		TableInfo:    newEligibleTableInfoForTest(2, "t_new"),
		ExtraTableID: 101,
	}

	ddlEvent, ok, err := buildDDLEventForNewTableDDL(rawEvent, buildTableFilterByNameForTest("test", "t_new"), 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.ElementsMatch(t, []int64{common.DDLSpanTableID}, ddlEvent.BlockedTables.TableIDs)

	rawEvent.ReferTablePartitionIDs = []int64{111, 112}
	ddlEvent, ok, err = buildDDLEventForNewTableDDL(rawEvent, buildTableFilterByNameForTest("test", "t_new"), 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.ElementsMatch(t, []int64{common.DDLSpanTableID}, ddlEvent.BlockedTables.TableIDs)

	ddlEvent, ok, err = buildDDLEventForNewTableDDL(rawEvent, buildTableFilterByNameForTest("test", "t_ref"), 0)
	require.NoError(t, err)
	require.False(t, ok)
	require.Empty(t, ddlEvent.BlockedTables)
}

func TestUpdateDDLHistoryForAddDropTable_CreateTableLikeAddsReferTable(t *testing.T) {
	args := updateDDLHistoryFuncArgs{
		ddlEvent: &PersistedDDLEvent{
			Type:         byte(model.ActionCreateTable),
			TableID:      200,
			ExtraTableID: 101,
			FinishedTs:   10,
			TableInfo:    &model.TableInfo{},
		},
		tablesDDLHistory:       map[int64][]uint64{},
		tableTriggerDDLHistory: []uint64{},
	}
	updateDDLHistoryForAddDropTable(args)
	require.Equal(t, []uint64{10}, args.tablesDDLHistory[200])
	require.Equal(t, []uint64{10}, args.tablesDDLHistory[101])

	args.ddlEvent.ReferTablePartitionIDs = []int64{111, 112}
	args.tablesDDLHistory = map[int64][]uint64{}
	args.tableTriggerDDLHistory = []uint64{}
	updateDDLHistoryForAddDropTable(args)
	require.Equal(t, []uint64{10}, args.tablesDDLHistory[200])
	require.Equal(t, []uint64{10}, args.tablesDDLHistory[111])
	require.Equal(t, []uint64{10}, args.tablesDDLHistory[112])
	require.Empty(t, args.tablesDDLHistory[101])
}

func TestExtractTableInfoFuncForSingleTableDDL_CreateTableLikeReferTableIgnored(t *testing.T) {
	rawEvent := &PersistedDDLEvent{
		Type:         byte(model.ActionCreateTable),
		TableID:      140,
		ExtraTableID: 138,
		Query:        "CREATE TABLE `b` LIKE `a`",
	}

	require.NotPanics(t, func() {
		tableInfo, deleted := extractTableInfoFuncForSingleTableDDL(rawEvent, 138)
		require.Nil(t, tableInfo)
		require.False(t, deleted)
	})

	rawEvent.ReferTablePartitionIDs = []int64{111, 112}
	require.NotPanics(t, func() {
		tableInfo, deleted := extractTableInfoFuncForSingleTableDDL(rawEvent, 111)
		require.Nil(t, tableInfo)
		require.False(t, deleted)
	})
	require.NotPanics(t, func() {
		tableInfo, deleted := extractTableInfoFuncForSingleTableDDL(rawEvent, 112)
		require.Nil(t, tableInfo)
		require.False(t, deleted)
	})
}

func TestGetAllPhysicalTablesReplaysTopologyChangingDDL(t *testing.T) {
	testCases := []struct {
		name        string
		initial     []mockDBInfo
		jobs        []*model.Job
		snapshotTs  uint64
		expectedIDs []int64
	}{
		{
			name: "drop schema",
			initial: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")},
					tables: []*model.TableInfo{
						newEligibleTableInfoForTest(100, "t"),
						newEligiblePartitionTableInfoForTest(200, "pt", []model.PartitionDefinition{{ID: 201}, {ID: 202}}),
					},
				},
			},
			jobs:        []*model.Job{buildDropSchemaJobForTest(10, 1000)},
			snapshotTs:  1000,
			expectedIDs: nil,
		},
		{
			name: "exchange partition",
			initial: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")},
					tables: []*model.TableInfo{
						newEligiblePartitionTableInfoForTest(200, "pt", []model.PartitionDefinition{{ID: 201}, {ID: 202}, {ID: 203}}),
					},
				},
				{
					dbInfo: &model.DBInfo{ID: 20, Name: ast.NewCIStr("test2")},
					tables: []*model.TableInfo{newEligibleTableInfoForTest(300, "t")},
				},
			},
			jobs: []*model.Job{
				buildExchangePartitionJobForTest(20, 300, 200, "pt", []int64{201, 202, 300}, 1000),
			},
			snapshotTs:  1000,
			expectedIDs: []int64{201, 202, 203, 300},
		},
		{
			name: "rename tables",
			initial: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")},
					tables: []*model.TableInfo{
						newEligibleTableInfoForTest(100, "t1"),
						newEligibleTableInfoForTest(101, "t2"),
					},
				},
			},
			jobs: []*model.Job{
				buildRenameTablesJobForTest(
					[]int64{10, 10}, []int64{10, 10}, []int64{100, 101},
					[]string{"test", "test"}, []string{"t1", "t2"}, []string{"t1_new", "t2_new"}, 1000),
			},
			snapshotTs:  1000,
			expectedIDs: []int64{100, 101},
		},
		{
			name: "create tables",
			initial: []mockDBInfo{
				{dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")}},
			},
			jobs: []*model.Job{
				buildCreateTablesJobForTest(10, []int64{100, 101}, []string{"t1", "t2"}, 1000),
			},
			snapshotTs:  1000,
			expectedIDs: []int64{100, 101},
		},
		{
			name: "reorganize partition",
			initial: []mockDBInfo{
				{
					dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")},
					tables: []*model.TableInfo{
						newEligiblePartitionTableInfoForTest(200, "pt", []model.PartitionDefinition{{ID: 201}, {ID: 202}, {ID: 203}}),
					},
				},
			},
			jobs: []*model.Job{
				buildPartitionTableRelatedJobForTest(
					model.ActionReorganizePartition, 10, 200, "pt", []int64{201, 204, 205}, 1000),
			},
			snapshotTs:  1000,
			expectedIDs: []int64{201, 204, 205},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			dbPath := t.TempDir()
			storage := newPersistentStorageForTest(dbPath, tc.initial)
			for _, job := range tc.jobs {
				require.NoError(t, storage.handleDDLJob(job))
			}

			assertPhysicalTableIDs(t, storage, tc.snapshotTs, tc.expectedIDs)
			require.NoError(t, storage.close())

			storage = loadPersistentStorageFromPathForTest(dbPath, math.MaxUint64)
			t.Cleanup(func() { require.NoError(t, storage.close()) })
			assertPhysicalTableIDs(t, storage, tc.snapshotTs, tc.expectedIDs)
		})
	}
}

func TestUpdateFullTableInfoForPartitioningDDL(t *testing.T) {
	for _, action := range []model.ActionType{
		model.ActionAlterTablePartitioning,
		model.ActionRemovePartitioning,
	} {
		t.Run(action.String(), func(t *testing.T) {
			const oldTableID int64 = 100
			const newTableID int64 = 200
			newTableInfo := newEligibleTableInfoForTest(newTableID, "t")
			tableInfoMap := map[int64]*model.TableInfo{
				oldTableID: newEligibleTableInfoForTest(oldTableID, "t"),
			}

			handler, ok := allDDLHandlers[action]
			require.True(t, ok)
			handler.updateFullTableInfoFunc(updateFullTableInfoFuncArgs{
				event: &PersistedDDLEvent{
					Type:         byte(action),
					TableID:      newTableID,
					ExtraTableID: oldTableID,
					TableInfo:    newTableInfo,
				},
				tableInfoMap: tableInfoMap,
			})

			require.NotContains(t, tableInfoMap, oldTableID)
			require.Same(t, newTableInfo, tableInfoMap[newTableID])
			require.Len(t, tableInfoMap, 1)
		})
	}
}

func TestUpdateFullTableInfoForEmptyRecoveredSchema(t *testing.T) {
	handler, ok := allDDLHandlers[model.ActionRecoverSchema]
	require.True(t, ok)
	tableInfoMap := make(map[int64]*model.TableInfo)

	require.NotPanics(t, func() {
		handler.updateFullTableInfoFunc(updateFullTableInfoFuncArgs{
			event: &PersistedDDLEvent{
				Type: byte(model.ActionRecoverSchema),
			},
			tableInfoMap: tableInfoMap,
		})
	})
	require.Empty(t, tableInfoMap)
}

func TestRegisteredTableInfoForComplexDDL(t *testing.T) {
	t.Run("rename tables", func(t *testing.T) {
		storage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
			{
				dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")},
				tables: []*model.TableInfo{
					newEligibleTableInfoForTest(100, "t1"),
					newEligiblePartitionTableInfoForTest(200, "pt", []model.PartitionDefinition{{ID: 201}, {ID: 202}}),
				},
			},
		})
		t.Cleanup(func() { require.NoError(t, storage.close()) })

		require.NoError(t, storage.registerTable(100, 0))
		require.NoError(t, storage.registerTable(201, 0))
		job := buildRenameTablesJobForTest(
			[]int64{10, 10}, []int64{10, 10}, []int64{100, 200},
			[]string{"test", "test"}, []string{"t1", "pt"}, []string{"t1_new", "pt_new"}, 1000)
		job.BinlogInfo.MultipleTableInfos[1] = newEligiblePartitionTableInfoForTest(
			200, "pt_new", []model.PartitionDefinition{{ID: 201}, {ID: 202}})
		require.NoError(t, storage.handleDDLJob(job))

		assertTableInfoName(t, storage, 100, 1000, "t1_new")
		assertTableInfoName(t, storage, 201, 1000, "pt_new")
		require.NoError(t, storage.registerTable(202, 1000))
		assertTableInfoName(t, storage, 202, 1000, "pt_new")
	})

	t.Run("alter table partitioning", func(t *testing.T) {
		storage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
			{
				dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")},
				tables: []*model.TableInfo{newEligibleTableInfoForTest(100, "t")},
			},
		})
		t.Cleanup(func() { require.NoError(t, storage.close()) })

		require.NoError(t, storage.registerTable(100, 0))
		require.NoError(t, storage.handleDDLJob(
			buildAlterTablePartitioningJobForTest(10, 100, 200, []int64{201, 202}, "t", 1000)))
		assertTableDeleted(t, storage, 100, 1000)
		require.NoError(t, storage.registerTable(201, 1000))
		assertTableInfoName(t, storage, 201, 1000, "t")
	})

	t.Run("remove partitioning", func(t *testing.T) {
		storage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
			{
				dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")},
				tables: []*model.TableInfo{
					newEligiblePartitionTableInfoForTest(200, "pt", []model.PartitionDefinition{{ID: 201}, {ID: 202}}),
				},
			},
		})
		t.Cleanup(func() { require.NoError(t, storage.close()) })

		require.NoError(t, storage.registerTable(201, 0))
		require.NoError(t, storage.handleDDLJob(buildRemovePartitioningJobForTest(10, 200, 300, "pt", 1000)))
		assertTableDeleted(t, storage, 201, 1000)
		require.NoError(t, storage.registerTable(300, 1000))
		assertTableInfoName(t, storage, 300, 1000, "pt")
	})
}

func TestBuildSchemaAndViewDDLEvents(t *testing.T) {
	t.Run("drop snapshot view and reuse name", func(t *testing.T) {
		view := newEligibleTableInfoForTest(500, "v")
		view.View = &model.ViewInfo{}
		storage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{{
			dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")},
			tables: []*model.TableInfo{view},
		}})
		t.Cleanup(func() { require.NoError(t, storage.close()) })
		drop := buildDropViewJobForTest(10, 1000)
		drop.TableID, drop.TableName = view.ID, "v"
		require.NoError(t, storage.handleDDLJob(drop))
		require.NotContains(t, storage.tableMap, view.ID)
		require.NotContains(t, storage.databaseMap[10].Tables, view.ID)
		require.NoError(t, storage.handleDDLJob(buildCreateTableJobForTest(10, 600, "v", 1100)))
		job := buildCreateTableJobForTest(10, 700, "copy", 1200)
		job.Query = "CREATE TABLE `test`.`copy` LIKE `test`.`v`"
		event, err := buildPersistedDDLEventForCreateTable(buildPersistedDDLEventFuncArgs{
			job: job, databaseMap: storage.databaseMap, tableMap: storage.tableMap,
		})
		require.NoError(t, err)
		require.Equal(t, int64(600), event.ExtraTableID)
	})
	t.Run("replace snapshot view", func(t *testing.T) {
		helper := commonEvent.NewEventTestHelper(t)
		t.Cleanup(helper.Close)
		helper.DDL2Job("CREATE DATABASE view_lifecycle")
		create := helper.DDL2Job("CREATE VIEW view_lifecycle.v AS SELECT 1 AS id")
		replace := helper.DDL2Job("CREATE OR REPLACE VIEW view_lifecycle.v AS SELECT 2 AS id")
		path := t.TempDir()
		storage := newPersistentStorageForTest(path, []mockDBInfo{{
			dbInfo: &model.DBInfo{ID: create.SchemaID, Name: ast.NewCIStr("view_lifecycle")},
			tables: []*model.TableInfo{create.BinlogInfo.TableInfo},
		}})
		t.Cleanup(func() { require.NoError(t, storage.close()) })
		storage.kvStorage = helper.Storage()
		require.NoError(t, storage.handleDDLJob(replace))
		require.NotContains(t, storage.tableMap, create.TableID)
		require.NotContains(t, storage.databaseMap[create.SchemaID].Tables, create.TableID)
		require.NoError(t, storage.close())
		storage = loadPersistentStorageFromPathForTest(path, replace.BinlogInfo.FinishedTS+1)
		require.NotContains(t, storage.tableMap, create.TableID)
		assertPhysicalTableIDs(t, storage, replace.BinlogInfo.FinishedTS, nil)
	})
	t.Run("recover schema with view", func(t *testing.T) {
		view := newEligibleTableInfoForTest(500, "v")
		view.View = &model.ViewInfo{}
		storage := newPersistentStorageForTest(t.TempDir(), nil)
		t.Cleanup(func() { require.NoError(t, storage.close()) })
		job := buildRecoverSchemaJobForTest(10, "test", []*model.TableInfo{
			newEligibleTableInfoForTest(200, "t"), view,
		}, 1000)
		require.NoError(t, storage.handleDDLJob(job))
		events, err := storage.fetchTableTriggerDDLEvents(nil, nil, 999, 0, 10)
		require.NoError(t, err)
		require.Len(t, events, 1)
		require.Len(t, events[0].MultipleTableInfos, 2)
		require.Equal(t, []commonEvent.Table{{SchemaID: 10, TableID: 200, Splitable: true}}, events[0].NeedAddedTables)
		require.Equal(t, []commonEvent.SchemaTableName{{SchemaName: "test", TableName: "t"}}, events[0].TableNameChange.AddName)
		assertPhysicalTableIDs(t, storage, 1000, []int64{200})
	})
	t.Run("recover schema with materialized view", func(t *testing.T) {
		storage := newPersistentStorageForTest(t.TempDir(), nil)
		t.Cleanup(func() { require.NoError(t, storage.close()) })
		shadow := newEligibleTableInfoForTest(400, "__mv_shadow_300_1")
		shadow.MaterializedViewShadow = &model.MaterializedViewShadowInfo{SourceMViewID: 300}
		job := buildRecoverSchemaJobForTest(10, "test", []*model.TableInfo{
			newEligibleTableInfoForTest(200, "t"),
			newEligibleMaterializedViewLogTableInfoForTest(201, "$mlog$t", 200),
			newEligibleMaterializedViewTableInfoForTest(300, "mv", []int64{200}, "select * from t"),
			shadow,
		}, 1000)
		require.NoError(t, storage.handleDDLJob(job))
		require.Equal(t, TableKindRegular, storage.tableMap[200].Kind)
		require.Equal(t, TableKindMaterializedViewLog, storage.tableMap[201].Kind)
		require.Equal(t, TableKindMaterializedView, storage.tableMap[300].Kind)
		require.Equal(t, TableKindMaterializedViewShadow, storage.tableMap[400].Kind)
		assertPhysicalTableIDs(t, storage, 1000, []int64{200, 300})

		f := buildTableFilterByNameForTest("test", "*")
		events, err := storage.fetchTableTriggerDDLEvents(f, nil, 999, 0, 10)
		require.NoError(t, err)
		require.Len(t, events, 1)
		require.Len(t, events[0].MultipleTableInfos, 2)
		require.Equal(t, []commonEvent.Table{
			{SchemaID: 10, TableID: 200, Splitable: true},
			{SchemaID: 10, TableID: 300, Splitable: true},
		}, events[0].NeedAddedTables)

		events, err = storage.fetchTableTriggerDDLEvents(filter.ExcludeMaterializedViews(f), nil, 999, 0, 10)
		require.NoError(t, err)
		require.Len(t, events, 1)
		require.Len(t, events[0].MultipleTableInfos, 1)
		require.Equal(t, []commonEvent.Table{{SchemaID: 10, TableID: 200, Splitable: true}}, events[0].NeedAddedTables)
		require.Equal(t, []commonEvent.SchemaTableName{{SchemaName: "test", TableName: "t"}}, events[0].TableNameChange.AddName)
	})
	testCases := []struct {
		name                 string
		raw                  PersistedDDLEvent
		expectedInfluence    commonEvent.InfluenceType
		expectedSchemaID     int64
		expectedDropDatabase string
		expectDroppedTables  bool
	}{
		{
			name: "drop schema",
			raw: PersistedDDLEvent{
				Type: byte(model.ActionDropSchema), SchemaID: 10, SchemaName: "test", FinishedTs: 1000,
			},
			expectedInfluence:    commonEvent.InfluenceTypeDB,
			expectedSchemaID:     10,
			expectedDropDatabase: "test",
			expectDroppedTables:  true,
		},
		{
			name: "modify schema charset",
			raw: PersistedDDLEvent{
				Type: byte(model.ActionModifySchemaCharsetAndCollate), SchemaID: 10, SchemaName: "test", FinishedTs: 1000,
			},
			expectedInfluence: commonEvent.InfluenceTypeDB,
			expectedSchemaID:  10,
		},
		{
			name: "create view",
			raw: PersistedDDLEvent{
				Type: byte(model.ActionCreateView), SchemaID: 10, SchemaName: "test", TableName: "v", FinishedTs: 1000,
			},
			expectedInfluence: commonEvent.InfluenceTypeAll,
		},
		{
			name: "drop view",
			raw: PersistedDDLEvent{
				Type: byte(model.ActionDropView), SchemaID: 10, SchemaName: "test", TableName: "v", FinishedTs: 1000,
			},
			expectedInfluence: commonEvent.InfluenceTypeNormal,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ddlEvent, ok, err := buildDDLEvent(&tc.raw, nil, nil, 0)
			require.NoError(t, err)
			require.True(t, ok)
			require.NotNil(t, ddlEvent.BlockedTables)
			require.Equal(t, tc.expectedInfluence, ddlEvent.BlockedTables.InfluenceType)
			require.Equal(t, tc.expectedSchemaID, ddlEvent.BlockedTables.SchemaID)
			if tc.name == "drop view" {
				require.Equal(t, []int64{common.DDLSpanTableID}, ddlEvent.BlockedTables.TableIDs)
			}
			if tc.expectDroppedTables {
				require.NotNil(t, ddlEvent.NeedDroppedTables)
				require.Equal(t, commonEvent.InfluenceTypeDB, ddlEvent.NeedDroppedTables.InfluenceType)
				require.Equal(t, tc.expectedSchemaID, ddlEvent.NeedDroppedTables.SchemaID)
			}
			if tc.expectedDropDatabase != "" {
				require.NotNil(t, ddlEvent.TableNameChange)
				require.Equal(t, tc.expectedDropDatabase, ddlEvent.TableNameChange.DropDatabaseName)
			}

			_, ok, err = buildDDLEvent(
				&tc.raw, buildTableFilterByNameForTest("unrelated", "table"), nil, 0)
			require.NoError(t, err)
			require.False(t, ok)
		})
	}
}

func TestAddIndexPersistsIndexIDsInDDLEvent(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	t.Cleanup(helper.Close)
	helper.Tk().MustExec("use test")
	helper.DDL2Event("create table t (id int primary key, c1 int)")
	job := helper.DDL2Job("alter table t add index (c1)")
	expectedIndexIDs := getIndexIDs(job)
	require.Len(t, expectedIndexIDs, 1)

	storage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
		{
			dbInfo: &model.DBInfo{ID: job.SchemaID, Name: ast.NewCIStr("test")},
			tables: []*model.TableInfo{newEligibleTableInfoForTest(job.TableID, "t")},
		},
	})
	t.Cleanup(func() { require.NoError(t, storage.close()) })
	require.NoError(t, storage.handleDDLJob(job))

	events, err := storage.fetchTableDDLEvents(
		common.NewDispatcherID(), job.TableID, nil,
		nil, job.BinlogInfo.FinishedTS-1, job.BinlogInfo.FinishedTS)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.Equal(t, byte(model.ActionAddIndex), events[0].Type)
	require.Equal(t, expectedIndexIDs, events[0].IndexIDs)
}

func TestIsAddFullTextIndexDDL(t *testing.T) {
	tests := []struct {
		name    string
		query   string
		sqlMode mysql.SQLMode
		want    bool
	}{
		{
			name:  "add fulltext index",
			query: "ALTER TABLE t ADD FULLTEXT INDEX (c) WITH PARSER standard",
			want:  true,
		},
		{
			name:  "add fulltext key with quoted table",
			query: "alter table `add fulltext index` add fulltext key idx (c)",
			want:  true,
		},
		{
			name:    "ANSI quoted table",
			query:   `ALTER TABLE "t" ADD FULLTEXT INDEX idx (c)`,
			sqlMode: mysql.ModeANSIQuotes,
			want:    true,
		},
		{
			name:  "phrase in table name",
			query: "CREATE TABLE `x add fulltext index` (id INT)",
		},
		{
			name:  "phrase in column name",
			query: "ALTER TABLE t ADD COLUMN `add fulltext index` INT",
		},
		{
			name:  "phrase in string literal",
			query: "ALTER TABLE t COMMENT = 'add fulltext index'",
		},
		{
			name:  "phrase in comment",
			query: "ALTER TABLE t /* ADD FULLTEXT INDEX idx (c) */ ADD COLUMN c INT",
		},
		{
			name:  "invalid query",
			query: "not ddl ADD FULLTEXT INDEX",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			job := &model.Job{Query: test.query, SQLMode: test.sqlMode}
			require.Equal(t, test.want, isAddFullTextIndexDDL(job))
		})
	}
}

func TestHandleDDLJobDoesNotReclassifyFullTextPhraseInIdentifier(t *testing.T) {
	storage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
		{dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")}},
	})
	t.Cleanup(func() { require.NoError(t, storage.close()) })

	job := buildCreateTableJobForTest(10, 100, "x add fulltext index", 1000)
	job.Query = "CREATE TABLE `x add fulltext index` (id INT)"
	require.NoError(t, storage.handleDDLJob(job))
	require.Equal(t, model.ActionCreateTable, job.Type)
	require.Contains(t, storage.tableMap, int64(100))
}

func TestHandleDDLJobSkipRules(t *testing.T) {
	t.Run("duplicate create table", func(t *testing.T) {
		storage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
			{dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")}},
		})
		t.Cleanup(func() { require.NoError(t, storage.close()) })

		require.NoError(t, storage.handleDDLJob(buildCreateTableJobForTest(10, 100, "t", 1000)))
		require.NoError(t, storage.handleDDLJob(buildCreateTableJobForTest(10, 100, "t", 1010)))
		require.Equal(t, []uint64{1000}, storage.tableTriggerDDLHistory)
		require.Equal(t, []uint64{1000}, storage.tablesDDLHistory[100])
		require.Len(t, storage.tableMap, 1)
	})

	t.Run("duplicate create tables", func(t *testing.T) {
		storage := newPersistentStorageForTest(t.TempDir(), []mockDBInfo{
			{dbInfo: &model.DBInfo{ID: 10, Name: ast.NewCIStr("test")}},
		})
		t.Cleanup(func() { require.NoError(t, storage.close()) })

		first := buildCreateTablesJobForTest(10, []int64{100, 101}, []string{"t1", "t2"}, 1000)
		duplicate := buildCreateTablesJobForTest(10, []int64{100, 101}, []string{"t1", "t2"}, 1010)
		require.NoError(t, storage.handleDDLJob(first))
		require.NoError(t, storage.handleDDLJob(duplicate))
		require.Equal(t, []uint64{1000}, storage.tableTriggerDDLHistory)
		require.Equal(t, []uint64{1000}, storage.tablesDDLHistory[100])
		require.Equal(t, []uint64{1000}, storage.tablesDDLHistory[101])
		require.Len(t, storage.tableMap, 2)
	})

	t.Run("ignored action", func(t *testing.T) {
		storage := newPersistentStorageForTest(t.TempDir(), nil)
		t.Cleanup(func() { require.NoError(t, storage.close()) })

		require.NoError(t, storage.handleDDLJob(&model.Job{
			Type: model.ActionLockTable,
			BinlogInfo: &model.HistoryInfo{
				FinishedTS: 1000,
			},
		}))
		require.Empty(t, storage.tableTriggerDDLHistory)
		require.Empty(t, storage.tablesDDLHistory)
		require.Empty(t, storage.databaseMap)
		require.Empty(t, storage.tableMap)
	})
}

func assertPhysicalTableIDs(t *testing.T, storage *persistentStorage, ts uint64, expected []int64) {
	t.Helper()
	tables, err := storage.getAllPhysicalTables(ts, nil, nil)
	require.NoError(t, err)
	actual := make([]int64, 0, len(tables))
	for _, table := range tables {
		actual = append(actual, table.TableID)
	}
	require.ElementsMatch(t, expected, actual)
}

func assertTableInfoName(t *testing.T, storage *persistentStorage, tableID int64, ts uint64, expected string) {
	t.Helper()
	info, err := storage.getTableInfo(tableID, ts)
	require.NoError(t, err)
	require.Equal(t, expected, info.GetTableName())
}

func assertTableDeleted(t *testing.T, storage *persistentStorage, tableID int64, ts uint64) {
	t.Helper()
	info, err := storage.getTableInfo(tableID, ts)
	require.Nil(t, info)
	require.IsType(t, &TableDeletedError{}, err)
}

func TestExchangeTableInfo(t *testing.T) {
	for _, partitionSchema := range []string{"normal_db", "partition_db"} {
		t.Run(partitionSchema, func(t *testing.T) {
			normal := common.WrapTableInfo("normal_db", newEligibleTableInfoForTest(200, "nt"))
			partition := newEligiblePartitionTableInfoForTest(100, "pt", []model.PartitionDefinition{{ID: 200}, {ID: 102}})
			raw := &PersistedDDLEvent{
				Type: byte(model.ActionExchangeTablePartition), SchemaName: "normal_db", TableName: "nt", TableID: 200,
				ExtraSchemaName: partitionSchema, ExtraTableName: "pt", ExtraTableID: 100,
				TableInfo: partition, ExtraTableInfo: normal, PrevPartitions: []int64{101, 102},
			}
			// The event fetched by a physical table dispatcher describes the state
			// of that physical table after the exchange.
			for _, tc := range []struct {
				physical, logical int64
				schema, table     string
				partition         bool
			}{
				{200, 100, partitionSchema, "pt", true},
				{101, 101, "normal_db", "nt", false},
			} {
				ddl, ok, err := buildTableDDLEvent(raw, nil, nil, tc.physical)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, &commonEvent.TableStateChange{
					PhysicalTableID: tc.physical,
					Kind:            commonEvent.TableStateUpdated,
				}, ddl.TableStateChange)
				require.Equal(t, tc.schema, ddl.TableInfo.GetSchemaName())
				require.Equal(t, tc.table, ddl.TableInfo.GetTableName())
				require.Equal(t, tc.logical, ddl.TableInfo.TableName.TableID)
				require.Equal(t, tc.partition, ddl.TableInfo.TableName.IsPartition)
				require.Equal(t, partitionSchema, ddl.MultipleTableInfos[0].GetSchemaName())
				require.Same(t, normal, ddl.MultipleTableInfos[1])
				stored, deleted := extractTableInfoFuncForExchangeTablePartition(raw, tc.physical)
				require.False(t, deleted)
				require.Equal(t, stored.TableName, ddl.TableInfo.TableName)
				require.Equal(t, stored.GetColumns(), ddl.TableInfo.GetColumns())
			}

			// The table trigger event has no physical table, so it keeps the
			// event-level table info and carries no state change.
			trigger, ok, err := buildDDLEvent(raw, nil, nil, 0)
			require.NoError(t, err)
			require.True(t, ok)
			require.Nil(t, trigger.TableStateChange)
			require.Equal(t, partitionSchema, trigger.TableInfo.GetSchemaName())
			require.Equal(t, "pt", trigger.TableInfo.GetTableName())
			require.Equal(t, int64(100), trigger.TableInfo.TableName.TableID)
			require.Equal(t, int64(200), normal.TableName.TableID)
		})
	}
}

func TestBuildTableDDLEventTableStateChange(t *testing.T) {
	tableInfo := newEligibleTableInfoForTest(300, "t1")
	truncateTable := func() *PersistedDDLEvent {
		return &PersistedDDLEvent{
			Type: byte(model.ActionTruncateTable), SchemaID: 100, SchemaName: "test", TableName: "t1",
			TableID: 300, ExtraTableID: 301,
			TableInfo: newEligibleTableInfoForTest(301, "t1"),
		}
	}

	for _, tc := range []struct {
		name             string
		rawEvent         *PersistedDDLEvent
		physicalTableID  int64
		kind             commonEvent.TableStateChangeKind
		eventTableInfoID int64
	}{
		{
			name: "alter table updates the table state",
			rawEvent: &PersistedDDLEvent{
				Type: byte(model.ActionAddColumn), SchemaID: 100, SchemaName: "test", TableName: "t1", TableID: 300,
				TableInfo: tableInfo,
			},
			physicalTableID:  300,
			kind:             commonEvent.TableStateUpdated,
			eventTableInfoID: 300,
		},
		{
			name: "create view received by another table keeps the table state",
			rawEvent: &PersistedDDLEvent{
				Type: byte(model.ActionCreateView), SchemaID: 100, SchemaName: "test", TableName: "v1", TableID: 500,
				TableInfo: newEligibleTableInfoForTest(500, "v1"),
			},
			// The view event is tracked in every table's DDL history for barrier
			// coordination, but it does not change another table's schema.
			physicalTableID:  300,
			kind:             commonEvent.TableStateUnchanged,
			eventTableInfoID: 500,
		},
		{
			name: "create table like keeps the referenced table state",
			rawEvent: &PersistedDDLEvent{
				Type: byte(model.ActionCreateTable), SchemaID: 100, SchemaName: "test", TableName: "b", TableID: 140,
				ExtraTableID: 138, Query: "CREATE TABLE `b` LIKE `a`",
				TableInfo: newEligibleTableInfoForTest(140, "b"),
			},
			physicalTableID:  138,
			kind:             commonEvent.TableStateUnchanged,
			eventTableInfoID: 140,
		},
		{
			name:             "truncate table updates the new physical table",
			rawEvent:         truncateTable(),
			physicalTableID:  301,
			kind:             commonEvent.TableStateUpdated,
			eventTableInfoID: 301,
		},
		{
			name:             "truncate table does not update the old physical table",
			rawEvent:         truncateTable(),
			physicalTableID:  300,
			kind:             commonEvent.TableStateUnchanged,
			eventTableInfoID: 301,
		},
		{
			name: "drop table does not update the table state",
			rawEvent: &PersistedDDLEvent{
				Type: byte(model.ActionDropTable), SchemaID: 100, SchemaName: "test", TableName: "t1", TableID: 300,
				TableInfo: tableInfo,
			},
			physicalTableID:  300,
			kind:             commonEvent.TableStateUnchanged,
			eventTableInfoID: 300,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ddl, ok, err := buildTableDDLEvent(tc.rawEvent, nil, nil, tc.physicalTableID)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, &commonEvent.TableStateChange{
				PhysicalTableID: tc.physicalTableID,
				Kind:            tc.kind,
			}, ddl.TableStateChange)
			// The event still carries its own table info for routing and sinks.
			require.NotNil(t, ddl.TableInfo)
			require.Equal(t, tc.eventTableInfoID, ddl.TableInfo.TableName.TableID)
			if tc.kind == commonEvent.TableStateUpdated {
				require.Equal(t, tc.physicalTableID, ddl.TableInfo.TableName.TableID)
			}
		})
	}
}
