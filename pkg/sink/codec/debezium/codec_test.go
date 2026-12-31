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

package debezium

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/util"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
	"github.com/thanhpk/randstr"
)

func TestBigintSchemaDefaultPrecision(t *testing.T) {
	for _, tc := range []struct {
		value      string
		unsigned   bool
		stringMode bool
		expected   string
	}{
		{value: "9007199254740993", expected: "9007199254740993"},
		{value: "9223372036854775807", expected: "9223372036854775807"},
		{value: "-9223372036854775808", expected: "-9223372036854775808"},
		{value: "9007199254740993", unsigned: true, expected: "9007199254740993"},
		{value: "18446744073709551615", unsigned: true, expected: "-1"},
		{value: "18446744073709551615", unsigned: true, stringMode: true, expected: "18446744073709551615"},
	} {
		t.Run(tc.value, func(t *testing.T) {
			col := &timodel.ColumnInfo{FieldType: *types.NewFieldType(mysql.TypeLonglong)}
			if tc.unsigned {
				col.AddFlag(mysql.UnsignedFlag)
			}
			require.NoError(t, col.SetDefaultValue(tc.value))
			codec := &dbzCodec{config: common.NewConfig(config.ProtocolDebezium)}
			var expected any = json.Number(tc.expected)
			if tc.stringMode {
				codec.config.DebeziumBigintUnsignedHandlingMode = common.BigintUnsignedHandlingModeString
				expected = tc.expected
			}
			buf := new(bytes.Buffer)
			writer := util.BorrowJSONWriter(buf)
			codec.writeDebeziumFieldSchema(writer, col)
			util.ReturnJSONWriter(writer)

			dec := json.NewDecoder(buf)
			dec.UseNumber()
			var schema map[string]any
			require.NoError(t, dec.Decode(&schema))
			require.Equal(t, expected, schema["default"])

			// Missing row values use the column default and must preserve it too.
			rows := chunk.NewChunkWithCapacity([]*types.FieldType{&col.FieldType}, 1)
			rows.AppendNull(0)
			row := rows.GetRow(0)
			buf.Reset()
			writer = util.BorrowJSONWriter(buf)
			writer.WriteObject(func() {
				require.NoError(t, codec.writeDebeziumFieldValue(writer, &row, 0, col))
			})
			util.ReturnJSONWriter(writer)
			dec = json.NewDecoder(buf)
			dec.UseNumber()
			var payload map[string]any
			require.NoError(t, dec.Decode(&payload))
			require.Equal(t, expected, payload[col.Name.O])
		})
	}
}

func TestTableRouteDDLRenameUsesTargetNames(t *testing.T) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")
	helper.DDL2Job(`create table test.table1(id int primary key)`)
	sourceDDL := helper.DDL2Event(`rename table test.table1 to test.table2`)
	require.NotNil(t, sourceDDL)

	routedDDL := commonEvent.NewRoutedDDLEvent(
		sourceDDL,
		"RENAME TABLE `target_db`.`old_target_table` TO `target_db`.`new_target_table`",
		"target_db",
		"new_target_table",
		"target_db",
		"old_target_table",
		sourceDDL.TableInfo.CloneWithRouting("target_db", "new_target_table"),
		nil,
		nil,
	)

	keyBuf := bytes.NewBuffer(nil)
	valueBuf := bytes.NewBuffer(nil)
	err := codec.EncodeDDLEvent(routedDDL, keyBuf, valueBuf)
	require.NoError(t, err)

	require.Contains(t, keyBuf.String(), "\"databaseName\":\"target_db\"")
	require.Contains(t, valueBuf.String(), "\"db\":\"target_db\"")
	require.Contains(t, valueBuf.String(), "\"table\":\"new_target_table\"")
	require.Contains(t, valueBuf.String(), "\"id\":\"\\\"target_db\\\".\\\"old_target_table\\\",\\\"target_db\\\".\\\"new_target_table\\\"\"")
}

func TestDropIndexTableChange(t *testing.T) {
	encoder := NewBatchEncoder(common.NewConfig(config.ProtocolDebezium), "test_cluster")
	for _, query := range []string{
		"DROP INDEX idx ON target_db.target_table",
		"ALTER TABLE target_db.target_table DROP INDEX idx",
		"ALTER TABLE target_db.target_table DROP KEY idx",
	} {
		t.Run(query, func(t *testing.T) {
			event := common.NewRoutedDDLEvent4Test()
			event.Type = byte(timodel.ActionDropIndex)
			event.Query = query
			msg, err := encoder.EncodeDDLEvent(event)
			require.NoError(t, err)
			require.NotNil(t, msg)

			var result struct {
				Payload struct {
					DDL          string
					TableChanges []struct {
						Type  string
						ID    string
						Table *struct{ Columns []json.RawMessage }
					}
				}
			}
			require.NoError(t, json.Unmarshal(msg.Value, &result))
			require.Equal(t, query, result.Payload.DDL)
			require.Len(t, result.Payload.TableChanges, 1)
			change := result.Payload.TableChanges[0]
			require.Equal(t, "ALTER", change.Type)
			require.Equal(t, `"target_db"."target_table"`, change.ID)
			require.NotNil(t, change.Table)
			require.Len(t, change.Table.Columns, len(event.TableInfo.GetColumns()))
		})
	}
}

func TestDDLEvent(t *testing.T) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	helper.DDL2Job(`create table test.table1(id int(10) primary key)`)
	job := helper.DDL2Job(`RENAME TABLE test.table1 to test.table2`)
	tableInfo := helper.GetTableInfo(job)

	e := &commonEvent.DDLEvent{
		FinishedTs:      1,
		TableInfo:       tableInfo,
		SchemaName:      "test",
		TableName:       "table2",
		ExtraSchemaName: "test",
		ExtraTableName:  "table1",
		Type:            byte(timodel.ActionNone),
		Query:           job.Query,
	}
	keyBuf := bytes.NewBuffer(nil)
	buf := bytes.NewBuffer(nil)
	err := codec.EncodeDDLEvent(e, keyBuf, buf)
	require.ErrorIs(t, err, errors.ErrDDLUnsupportType)

	e = &commonEvent.DDLEvent{
		FinishedTs:      1,
		TableInfo:       tableInfo,
		SchemaName:      "test",
		TableName:       "table2",
		ExtraSchemaName: "test",
		ExtraTableName:  "table1",
		Query:           job.Query,
		Type:            byte(timodel.ActionRenameTable),
	}
	keyBuf.Reset()
	buf.Reset()
	codec.config.DebeziumDisableSchema = false
	err = codec.EncodeDDLEvent(e, keyBuf, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"databaseName": "test"
		},
		"schema": {
			"type": "struct",
			"name": "io.debezium.connector.mysql.SchemaChangeKey",
			"optional": false,
			"version": 1,
			"fields": [
				{
					"field": "databaseName",
					"optional": false,
					"type": "string"
				}
			]
		}
	}`, keyBuf.String())
	require.JSONEq(t, `
	{
		"payload": {
			"source": {
				"version": "2.4.0.Final",
				"connector": "TiCDC",
				"name": "test_cluster",
				"ts_ms": 0,
				"snapshot": "false",
				"db": "test",
				"table": "table2",
				"server_id": 0,
				"gtid": null,
				"file": "",
				"pos": 0,
				"row": 0,
				"thread": 0,
				"query": null,
				"commit_ts": 1,
				"cluster_id": "test_cluster"
			},
			"ts_ms": 1701326309000,
			"databaseName": "test", 
      		"schemaName": null,
    		"ddl": "RENAME TABLE test.table1 to test.table2", 
      		"tableChanges": [
				{
					"type": "ALTER", 
					"id": "\"test\".\"table1\",\"test\".\"table2\"", 
					"table": {    
						"defaultCharsetName": "utf8mb4",
						"primaryKeyColumnNames": ["id"],
						"columns": [
						    {
								"name": "id",
								"jdbcType": 4,
								"nativeType": null,
                           		"comment": null,
                            	"defaultValueExpression": null,
                            	"enumValues": null,
								"typeName": "INT",
								"typeExpression": "INT",
								"charsetName": null,
								"length": 10,
								"scale": null,
								"position": 1,
								"optional": false,
								"autoIncremented": false,
								"generated": false
							}
						],
                    	"comment": null
					}
				}
			]
		},
		"schema": {
			"optional": false,
			"type": "struct",
			"version": 1,
			"name": "io.debezium.connector.mysql.SchemaChangeValue",
			"fields": [
				{
					"field": "source",
					"name": "io.debezium.connector.mysql.Source",
					"optional": false,
					"type": "struct",
					"fields": [
						{
							"field": "version",
							"optional": false,
							"type": "string"
						},
						{
							"field": "connector",
							"optional": false,
							"type": "string"
						},
						{
							"field": "name",
							"optional": false,
							"type": "string"
						},
						{
							"field": "ts_ms",
							"optional": false,
							"type": "int64"
						},
						{
							"field": "snapshot",
							"optional": true,
							"type": "string",
							"parameters": {
								"allowed": "true,last,false,incremental"
							},
							"default": "false",
							"name": "io.debezium.data.Enum",
							"version": 1
						},
						{
							"field": "db",
							"optional": false,
							"type": "string"
						},
						{
							"field": "sequence",
							"optional": true,
							"type": "string"
						},
						{
							"field": "table",
							"optional": true,
							"type": "string"
						},
						{
							"field": "server_id",
							"optional": false,
							"type": "int64"
						},
						{
							"field": "gtid",
							"optional": true,
							"type": "string"
						},
						{
							"field": "file",
							"optional": false,
							"type": "string"
						},
						{
							"field": "pos",
							"optional": false,
							"type": "int64"
						},
						{
							"field": "row",
							"optional": false,
							"type": "int32"
						},
						{
							"field": "thread",
							"optional": true,
							"type": "int64"
						},
						{
							"field": "query",
							"optional": true,
							"type": "string"
						}
					]
				},
				{
					"field": "ts_ms",
					"optional": false,
					"type": "int64"
				},
				{
					"field": "databaseName",
					"optional": true,
					"type": "string"
				},
				{
					"field": "schemaName",
					"optional": true,
					"type": "string"
				},
				{
					"field": "ddl",
					"optional": true,
					"type": "string"
				},
				{
					"field": "tableChanges",
					"optional": false,
					"type": "array",
					"items": {
						"name": "io.debezium.connector.schema.Change",
						"optional": false,
						"type": "struct",
						"version": 1,
						"fields": [
							{
								"field": "type",
								"optional": false,
								"type": "string"
							},
							{
								"field": "id",
								"optional": false,
								"type": "string"
							},
							{
								"field": "table",
								"optional": true,
								"type": "struct",
								"name": "io.debezium.connector.schema.Table",
								"version": 1,
								"fields": [
									{
										"field": "defaultCharsetName",
										"optional": true,
										"type": "string"
									},
									{
										"field": "primaryKeyColumnNames",
										"optional": true,
										"type": "array",
										"items": {
											"type": "string",
											"optional": false
										}
									},
									{
										"field": "columns",
										"optional": false,
										"type": "array",
										"items": {
											"name": "io.debezium.connector.schema.Column",
											"optional": false,
											"type": "struct",
											"version": 1,
											"fields": [
												{
													"field": "name",
													"optional": false,
													"type": "string"
												},
												{
													"field": "jdbcType",
													"optional": false,
													"type": "int32"
												},
												{
													"field": "nativeType",
													"optional": true,
													"type": "int32"
												},
												{
													"field": "typeName",
													"optional": false,
													"type": "string"
												},
												{
													"field": "typeExpression",
													"optional": true,
													"type": "string"
												},
												{
													"field": "charsetName",
													"optional": true,
													"type": "string"
												},
												{
													"field": "length",
													"optional": true,
													"type": "int32"
												},
												{
													"field": "scale",
													"optional": true,
													"type": "int32"
												},
												{
													"field": "position",
													"optional": false,
													"type": "int32"
												},
												{
													"field": "optional",
													"optional": true,
													"type": "boolean"
												},
												{
													"field": "autoIncremented",
													"optional": true,
													"type": "boolean"
												},
												{
													"field": "generated",
													"optional": true,
													"type": "boolean"
												},
												{
													"field": "comment",
													"optional": true,
													"type": "string"
												},
												{
													"field": "defaultValueExpression",
													"optional": true,
													"type": "string"
												},
												{
													"field": "enumValues",
													"optional": true,
													"type": "array",
													"items": {
														"type": "string",
														"optional": false
													}
												}
											]
										}
									},
									{
										"field": "comment",
										"optional": true,
										"type": "string"
									}
								]
							}
						]
					}
				}
			]
		}
	}`, buf.String())

	codec.config.DebeziumDisableSchema = true

	job = helper.DDL2Job("CREATE TABLE test.table1(id int(10) primary key)")
	tableInfo = helper.GetTableInfo(job)
	e = &commonEvent.DDLEvent{
		FinishedTs: 1,
		TableInfo:  tableInfo,
		SchemaName: job.SchemaName,
		TableName:  job.TableName,
		Query:      job.Query,
		Type:       byte(timodel.ActionCreateTable),
	}
	keyBuf.Reset()
	buf.Reset()
	err = codec.EncodeDDLEvent(e, keyBuf, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"databaseName": "test"
		}
	}`, keyBuf.String())
	require.JSONEq(t, `
	{
		"payload": {
			"source": {
				"version": "2.4.0.Final",
				"connector": "TiCDC",
				"name": "test_cluster",
				"ts_ms": 0,
				"snapshot": "false",
				"db": "test",
				"table": "table1",
				"server_id": 0,
				"gtid": null,
				"file": "",
				"pos": 0,
				"row": 0,
				"thread": 0,
				"query": null,
				"commit_ts": 1,
				"cluster_id": "test_cluster"
			},
			"ts_ms": 1701326309000,
			"databaseName": "test", 
      		"schemaName": null,
    		"ddl": "CREATE TABLE test.table1(id int(10) primary key)", 
      		"tableChanges": [
				{
					"type": "CREATE", 
					"id": "\"test\".\"table1\"", 
					"table": {    
						"defaultCharsetName": "utf8mb4",
						"primaryKeyColumnNames": ["id"],
						"columns": [
						    {
								"name": "id",
								"jdbcType": 4,
								"nativeType": null,
								"comment": null,
								"defaultValueExpression": null,
								"enumValues": null,
								"typeName": "INT",
								"typeExpression": "INT",
								"charsetName": null,
								"length": 10,
								"scale": null,
								"position": 1,
								"optional": false,
								"autoIncremented": false,
								"generated": false
							}
						],
						"comment": null
					}
				}
			]
		}
	}`, buf.String())

	job = helper.DDL2Job("DROP TABLE test.table2")
	tableInfo = helper.GetTableInfo(job)
	e = &commonEvent.DDLEvent{
		FinishedTs: 1,
		TableInfo:  tableInfo,
		SchemaName: job.SchemaName,
		TableName:  job.TableName,
		Query:      job.Query,
		Type:       byte(timodel.ActionDropTable),
	}
	keyBuf.Reset()
	buf.Reset()
	err = codec.EncodeDDLEvent(e, keyBuf, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"databaseName": "test"
		}
	}`, keyBuf.String())
	require.JSONEq(t, `
	{
		"payload": {
			"source": {
				"version": "2.4.0.Final",
				"connector": "TiCDC",
				"name": "test_cluster",
				"ts_ms": 0,
				"snapshot": "false",
				"db": "test",
				"table": "table2",
				"server_id": 0,
				"gtid": null,
				"file": "",
				"pos": 0,
				"row": 0,
				"thread": 0,
				"query": null,
				"commit_ts": 1,
				"cluster_id": "test_cluster"
			},
			"ts_ms": 1701326309000,
			"databaseName": "test", 
      		"schemaName": null,
    		"ddl": "DROP TABLE test.table2",
			"tableChanges": [
				{
					"type": "DROP", 
					"id": "\"test\".\"table2\"", 
					"table": null
				}
			]
		}
	}`, buf.String())
}

func TestCheckPointEvent(t *testing.T) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}
	codec.config.DebeziumDisableSchema = false

	var ts uint64 = 3
	keyBuf := bytes.NewBuffer(nil)
	buf := bytes.NewBuffer(nil)
	err := codec.EncodeCheckpointEvent(ts, keyBuf, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {},
		"schema": {
			"fields": [],
			"optional": false,
			"name": "test_cluster.watermark.Key",
			"type": "struct"
		}
	}`, keyBuf.String())
	require.JSONEq(t, `
	{
		"payload": {
			"source": {
				"version": "2.4.0.Final",
				"connector": "TiCDC",
				"name": "test_cluster",
				"ts_ms": 0,
				"snapshot": "false",
				"db": "",
				"table": "",
				"server_id": 0,
				"gtid": null,
				"file": "",
				"pos": 0,
				"row": 0,
				"thread": 0,
				"query": null,
				"commit_ts": 3,
				"cluster_id": "test_cluster"
			},
			"op":"m",
			"ts_ms": 1701326309000,
			"transaction": null
		},
		"schema": {
			"type": "struct",
			"optional": false,
			"name": "test_cluster.watermark.Envelope",
			"version": 1,
			"fields": [
				{
					"type": "struct",
					"fields": [
						{
							"type": "string",
							"optional": false,
							"field": "version"
						},
						{
							"type": "string",
							"optional": false,
							"field": "connector"
						},
						{
							"type": "string",
							"optional": false,
							"field": "name"
						},
						{
							"type": "int64",
							"optional": false,
							"field": "ts_ms"
						},
						{
							"type": "string",
							"optional": true,
							"name": "io.debezium.data.Enum",
							"version": 1,
							"parameters": {
								"allowed": "true,last,false,incremental"
							},
							"default": "false",
							"field": "snapshot"
						},
						{
							"type": "string",
							"optional": false,
							"field": "db"
						},
						{
							"type": "string",
							"optional": true,
							"field": "sequence"
						},
						{
							"type": "string",
							"optional": true,
							"field": "table"
						},
						{
							"type": "int64",
							"optional": false,
							"field": "server_id"
						},
						{
							"type": "string",
							"optional": true,
							"field": "gtid"
						},
						{
							"type": "string",
							"optional": false,
							"field": "file"
						},
						{
							"type": "int64",
							"optional": false,
							"field": "pos"
						},
						{
							"type": "int32",
							"optional": false,
							"field": "row"
						},
						{
							"type": "int64",
							"optional": true,
							"field": "thread"
						},
						{
							"type": "string",
							"optional": true,
							"field": "query"
						}
					],
					"optional": false,
					"name": "io.debezium.connector.mysql.Source",
					"field": "source"
				},
				{
					"type": "string",
					"optional": false,
					"field": "op"
				},
				{
					"type": "int64",
					"optional": true,
					"field": "ts_ms"
				},
				{
					"type": "struct",
					"fields": [
						{
							"type": "string",
							"optional": false,
							"field": "id"
						},
						{
							"type": "int64",
							"optional": false,
							"field": "total_order"
						},
						{
							"type": "int64",
							"optional": false,
							"field": "data_collection_order"
						}
					],
					"optional": true,
					"name": "event.block",
					"version": 1,
					"field": "transaction"
				}
			]
		}
	}`, buf.String())
}

func TestEncodeInsert(t *testing.T) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}
	codec.config.DebeziumDisableSchema = true
	codec.config.DebeziumOutputOldValue = false

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	job := helper.DDL2Job(`create table test.table1(tiny tinyint primary key)`)
	dmlEvent := helper.DML2Event("test", "table1", `insert into test.table1 values (1)`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	tableInfo := helper.GetTableInfo(job)

	e := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	buf := bytes.NewBuffer(nil)
	keyBuf := bytes.NewBuffer(nil)
	err := codec.EncodeKey(e, keyBuf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"tiny": 1
		}
	}
	`, keyBuf.String())
	err = codec.EncodeValue(e, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"before": null,
			"after": {
				"tiny": 1
			},
			"op": "c",
			"source": {
				"cluster_id": "test_cluster",
				"name": "test_cluster",
				"commit_ts": 1,
				"connector": "TiCDC",
				"db": "test",
				"table": "table1",
				"ts_ms": 0,
				"file": "",
				"gtid": null,
				"pos": 0,
				"query": null,
				"row": 0,
				"server_id": 0,
				"snapshot": "false",
				"thread": 0,
				"version": "2.4.0.Final"
			},
			"ts_ms": 1701326309000,
			"transaction": null
		}
	}
	`, buf.String())

	codec.config.DebeziumDisableSchema = false
	keyBuf.Reset()
	err = codec.EncodeKey(e, keyBuf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"tiny": 1
		},
		"schema": {
			"fields": [
			{
				"field":"tiny",
				"optional":false,
				"type":"int16"
			}
			],
			"name": "test_cluster.test.table1.Key",
			"optional": false,
			"type":"struct"
		}
	}
	`, keyBuf.String())
	buf.Reset()
	err = codec.EncodeValue(e, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"source": {
				"version": "2.4.0.Final",
				"connector": "TiCDC",
				"name": "test_cluster",
				"ts_ms": 0,
				"snapshot": "false",
				"db": "test",
				"table": "table1",
				"server_id": 0,
				"gtid": null,
				"file": "",
				"pos": 0,
				"row": 0,
				"thread": 0,
				"query": null,
				"commit_ts": 1,
				"cluster_id": "test_cluster"
			},
			"ts_ms": 1701326309000,
			"transaction": null,
			"op": "c",
			"before": null,
			"after": { "tiny": 1 }
		},
		"schema": {
			"type": "struct",
			"optional": false,
			"name": "test_cluster.test.table1.Envelope",
			"version": 1,
			"fields": [
				{
					"type": "struct",
					"optional": true,
					"name": "test_cluster.test.table1.Value",
					"field": "before",
					"fields": [{ "type": "int16", "optional": false, "field": "tiny" }]
				},
				{
					"type": "struct",
					"optional": true,
					"name": "test_cluster.test.table1.Value",
					"field": "after",
					"fields": [{ "type": "int16", "optional": false, "field": "tiny" }]
				},
				{
					"type": "struct",
					"fields": [
						{ "type": "string", "optional": false, "field": "version" },
						{ "type": "string", "optional": false, "field": "connector" },
						{ "type": "string", "optional": false, "field": "name" },
						{ "type": "int64", "optional": false, "field": "ts_ms" },
						{
							"type": "string",
							"optional": true,
							"name": "io.debezium.data.Enum",
							"version": 1,
							"parameters": { "allowed": "true,last,false,incremental" },
							"default": "false",
							"field": "snapshot"
						},
						{ "type": "string", "optional": false, "field": "db" },
						{ "type": "string", "optional": true, "field": "sequence" },
						{ "type": "string", "optional": true, "field": "table" },
						{ "type": "int64", "optional": false, "field": "server_id" },
						{ "type": "string", "optional": true, "field": "gtid" },
						{ "type": "string", "optional": false, "field": "file" },
						{ "type": "int64", "optional": false, "field": "pos" },
						{ "type": "int32", "optional": false, "field": "row" },
						{ "type": "int64", "optional": true, "field": "thread" },
						{ "type": "string", "optional": true, "field": "query" }
					],
					"optional": false,
					"name": "io.debezium.connector.mysql.Source",
					"field": "source"
				},
				{ "type": "string", "optional": false, "field": "op" },
				{ "type": "int64", "optional": true, "field": "ts_ms" },
				{
					"type": "struct",
					"fields": [
						{ "type": "string", "optional": false, "field": "id" },
						{ "type": "int64", "optional": false, "field": "total_order" },
						{
							"type": "int64",
							"optional": false,
							"field": "data_collection_order"
						}
					],
					"optional": true,
					"name": "event.block",
					"version": 1,
					"field": "transaction"
				}
			]
		}
	}
	`, buf.String())
}

func TestEncodeUpdate(t *testing.T) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}
	codec.config.DebeziumDisableSchema = true

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	job := helper.DDL2Job(`create table test.table1(tiny tinyint primary key)`)
	dmlEvent := helper.DML2Event("test", "table1", `insert into test.table1 values (2)`)
	require.NotNil(t, dmlEvent)
	insertRow, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	dmlEvent = helper.DML2Event("test", "table1", `update test.table1 set tiny=1 where tiny=2`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	row.PreRow = insertRow.Row
	require.True(t, ok)
	tableInfo := helper.GetTableInfo(job)

	e := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	buf := bytes.NewBuffer(nil)
	keyBuf := bytes.NewBuffer(nil)
	err := codec.EncodeKey(e, keyBuf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"tiny": 1
		}
	}
	`, keyBuf.String())

	err = codec.EncodeValue(e, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"before": {
				"tiny": 2
			},
			"after": {
				"tiny": 1
			},
			"op": "u",
			"source": {
				"cluster_id": "test_cluster",
				"name": "test_cluster",
				"commit_ts": 1,
				"connector": "TiCDC",
				"db": "test",
				"table": "table1",
				"ts_ms": 0,
				"file": "",
				"gtid": null,
				"pos": 0,
				"query": null,
				"row": 0,
				"server_id": 0,
				"snapshot": "false",
				"thread": 0,
				"version": "2.4.0.Final"
			},
			"ts_ms": 1701326309000,
			"transaction": null
		}
	}
	`, buf.String())

	codec.config.DebeziumDisableSchema = false
	keyBuf.Reset()
	err = codec.EncodeKey(e, keyBuf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"tiny": 1
		},
		"schema": {
			"fields": [
			{
				"field":"tiny",
				"optional":false,
				"type":"int16"
			}
			],
			"name": "test_cluster.test.table1.Key",
			"optional": false,
			"type":"struct"
		}
	}
	`, keyBuf.String())

	buf.Reset()
	err = codec.EncodeValue(e, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"source": {
				"version": "2.4.0.Final",
				"connector": "TiCDC",
				"name": "test_cluster",
				"ts_ms": 0,
				"snapshot": "false",
				"db": "test",
				"table": "table1",
				"server_id": 0,
				"gtid": null,
				"file": "",
				"pos": 0,
				"row": 0,
				"thread": 0,
				"query": null,
				"commit_ts": 1,
				"cluster_id": "test_cluster"
			},
			"ts_ms": 1701326309000,
			"transaction": null,
			"op": "u",
			"before": { "tiny": 2 },
			"after": { "tiny": 1 }
		},
		"schema": {
			"type": "struct",
			"optional": false,
			"name": "test_cluster.test.table1.Envelope",
			"version": 1,
			"fields": [
				{
					"type": "struct",
					"optional": true,
					"name": "test_cluster.test.table1.Value",
					"field": "before",
					"fields": [{ "type": "int16", "optional": false, "field": "tiny" }]
				},
				{
					"type": "struct",
					"optional": true,
					"name": "test_cluster.test.table1.Value",
					"field": "after",
					"fields": [{ "type": "int16", "optional": false, "field": "tiny" }]
				},
				{
					"type": "struct",
					"fields": [
						{ "type": "string", "optional": false, "field": "version" },
						{ "type": "string", "optional": false, "field": "connector" },
						{ "type": "string", "optional": false, "field": "name" },
						{ "type": "int64", "optional": false, "field": "ts_ms" },
						{
							"type": "string",
							"optional": true,
							"name": "io.debezium.data.Enum",
							"version": 1,
							"parameters": { "allowed": "true,last,false,incremental" },
							"default": "false",
							"field": "snapshot"
						},
						{ "type": "string", "optional": false, "field": "db" },
						{ "type": "string", "optional": true, "field": "sequence" },
						{ "type": "string", "optional": true, "field": "table" },
						{ "type": "int64", "optional": false, "field": "server_id" },
						{ "type": "string", "optional": true, "field": "gtid" },
						{ "type": "string", "optional": false, "field": "file" },
						{ "type": "int64", "optional": false, "field": "pos" },
						{ "type": "int32", "optional": false, "field": "row" },
						{ "type": "int64", "optional": true, "field": "thread" },
						{ "type": "string", "optional": true, "field": "query" }
					],
					"optional": false,
					"name": "io.debezium.connector.mysql.Source",
					"field": "source"
				},
				{ "type": "string", "optional": false, "field": "op" },
				{ "type": "int64", "optional": true, "field": "ts_ms" },
				{
					"type": "struct",
					"fields": [
						{ "type": "string", "optional": false, "field": "id" },
						{ "type": "int64", "optional": false, "field": "total_order" },
						{
							"type": "int64",
							"optional": false,
							"field": "data_collection_order"
						}
					],
					"optional": true,
					"name": "event.block",
					"version": 1,
					"field": "transaction"
				}
			]
		}
	}
	`, buf.String())

	codec.config.DebeziumOutputOldValue = false
	codec.config.DebeziumDisableSchema = true

	keyBuf.Reset()
	err = codec.EncodeKey(e, keyBuf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"tiny": 1
		}
	}
	`, keyBuf.String())

	buf.Reset()
	err = codec.EncodeValue(e, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"source": {
				"version": "2.4.0.Final",
				"connector": "TiCDC",
				"name": "test_cluster",
				"ts_ms": 0,
				"snapshot": "false",
				"db": "test",
				"table": "table1",
				"server_id": 0,
				"gtid": null,
				"file": "",
				"pos": 0,
				"row": 0,
				"thread": 0,
				"query": null,
				"commit_ts": 1,
				"cluster_id": "test_cluster"
			},
			"ts_ms": 1701326309000,
			"transaction": null,
			"op": "u",
			"after": { "tiny": 1 }
		}
	}
	`, buf.String())
}

func TestEncodeVirtualColumnSchema(t *testing.T) {
	helper := NewSQLTestHelper(t, "t", `create table test.t (
		a bigint primary key,
		b bigint not null,
		c bigint generated always as (b) virtual,
		d bigint generated always as (b) stored
	)`)
	defer helper.Close()

	dml := helper.helper.DML2Event("test", "t", `insert into test.t (a, b) values (1, 2)`)
	insert, ok := dml.GetNextRow()
	require.True(t, ok)
	dml = helper.helper.DML2Event("test", "t", `update test.t set b = 3 where a = 1`)
	update, ok := dml.GetNextRow()
	require.True(t, ok)
	update.PreRow = insert.Row

	selectors, err := columnselector.New(&config.SinkConfig{
		ColumnSelectors: []*config.ColumnSelector{{
			Matcher: []string{"test.t"},
			Columns: []string{"*", "!c"},
		}},
	}, true)
	require.NoError(t, err)

	for _, tc := range []struct {
		name     string
		selector commonEvent.Selector
		fields   []string
	}{
		{
			name:     "default selector",
			selector: columnselector.NewDefaultColumnSelector(),
			fields:   []string{"a", "b", "c", "d"},
		},
		{
			name:     "exclude virtual column",
			selector: selectors.Get("test", "t"),
			fields:   []string{"a", "b", "d"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			codec := &dbzCodec{
				config:    common.NewConfig(config.ProtocolDebezium),
				clusterID: "test_cluster",
				nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
			}
			buf := new(bytes.Buffer)
			require.NoError(t, codec.EncodeValue(&commonEvent.RowEvent{
				TableInfo:      helper.tableInfo,
				CommitTs:       1,
				Event:          update,
				ColumnSelector: tc.selector,
			}, buf))

			var message struct {
				Payload struct {
					Before json.RawMessage
					After  json.RawMessage
				}
				Schema map[string]any
			}
			require.NoError(t, json.Unmarshal(buf.Bytes(), &message))
			require.JSONEq(t, `{"a":1,"b":2,"d":2}`, string(message.Payload.Before))
			require.JSONEq(t, `{"a":1,"b":3,"d":3}`, string(message.Payload.After))
			for _, name := range []string{"before", "after"} {
				schema := schemaFieldsByName(t, message.Schema, name)
				var fields []string
				for _, field := range schema["fields"].([]any) {
					fields = append(fields, field.(map[string]any)["field"].(string))
				}
				require.Equal(t, tc.fields, fields, name)
			}
		})
	}
}

func TestEncodeDelete(t *testing.T) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}
	codec.config.DebeziumOutputOldValue = false
	codec.config.DebeziumDisableSchema = true

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	job := helper.DDL2Job(`create table test.table1(tiny tinyint primary key)`)
	dmlEvent := helper.DML2Event("test", "table1", `insert into test.table1 values (2)`)
	require.NotNil(t, dmlEvent)
	row, ok := dmlEvent.GetNextRow()
	require.True(t, ok)
	tableInfo := helper.GetTableInfo(job)
	tmpRow := row.Row
	row.Row = row.PreRow
	row.PreRow = tmpRow

	e := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}
	buf := bytes.NewBuffer(nil)
	keyBuf := bytes.NewBuffer(nil)
	err := codec.EncodeKey(e, keyBuf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"tiny": 2
		}
	}
	`, keyBuf.String())

	err = codec.EncodeValue(e, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"before": {
				"tiny": 2
			},
			"after": null,
			"op": "d",
			"source": {
				"cluster_id": "test_cluster",
				"name": "test_cluster",
				"commit_ts": 1,
				"connector": "TiCDC",
				"db": "test",
				"table": "table1",
				"ts_ms": 0,
				"file": "",
				"gtid": null,
				"pos": 0,
				"query": null,
				"row": 0,
				"server_id": 0,
				"snapshot": "false",
				"thread": 0,
				"version": "2.4.0.Final"
			},
			"ts_ms": 1701326309000,
			"transaction": null
		}
	}
	`, buf.String())

	codec.config.DebeziumDisableSchema = false

	keyBuf.Reset()
	err = codec.EncodeKey(e, keyBuf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"tiny": 2
		},
		"schema": {
			"fields": [
			{
				"field":"tiny",
				"optional":false,
				"type":"int16"
			}
			],
			"name": "test_cluster.test.table1.Key",
			"optional": false,
			"type":"struct"
		}
	}
	`, keyBuf.String())

	buf.Reset()
	err = codec.EncodeValue(e, buf)
	require.Nil(t, err)
	require.JSONEq(t, `
	{
		"payload": {
			"source": {
				"version": "2.4.0.Final",
				"connector": "TiCDC",
				"name": "test_cluster",
				"ts_ms": 0,
				"snapshot": "false",
				"db": "test",
				"table": "table1",
				"server_id": 0,
				"gtid": null,
				"file": "",
				"pos": 0,
				"row": 0,
				"thread": 0,
				"query": null,
				"commit_ts": 1,
				"cluster_id": "test_cluster"
			},
			"ts_ms": 1701326309000,
			"transaction": null,
			"op": "d",
			"after": null,
			"before": { "tiny": 2 }
		},
		"schema": {
			"type": "struct",
			"optional": false,
			"name": "test_cluster.test.table1.Envelope",
			"version": 1,
			"fields": [
				{
					"type": "struct",
					"optional": true,
					"name": "test_cluster.test.table1.Value",
					"field": "before",
					"fields": [{ "type": "int16", "optional": false, "field": "tiny" }]
				},
				{
					"type": "struct",
					"optional": true,
					"name": "test_cluster.test.table1.Value",
					"field": "after",
					"fields": [{ "type": "int16", "optional": false, "field": "tiny" }]
				},
				{
					"type": "struct",
					"fields": [
						{ "type": "string", "optional": false, "field": "version" },
						{ "type": "string", "optional": false, "field": "connector" },
						{ "type": "string", "optional": false, "field": "name" },
						{ "type": "int64", "optional": false, "field": "ts_ms" },
						{
							"type": "string",
							"optional": true,
							"name": "io.debezium.data.Enum",
							"version": 1,
							"parameters": { "allowed": "true,last,false,incremental" },
							"default": "false",
							"field": "snapshot"
						},
						{ "type": "string", "optional": false, "field": "db" },
						{ "type": "string", "optional": true, "field": "sequence" },
						{ "type": "string", "optional": true, "field": "table" },
						{ "type": "int64", "optional": false, "field": "server_id" },
						{ "type": "string", "optional": true, "field": "gtid" },
						{ "type": "string", "optional": false, "field": "file" },
						{ "type": "int64", "optional": false, "field": "pos" },
						{ "type": "int32", "optional": false, "field": "row" },
						{ "type": "int64", "optional": true, "field": "thread" },
						{ "type": "string", "optional": true, "field": "query" }
					],
					"optional": false,
					"name": "io.debezium.connector.mysql.Source",
					"field": "source"
				},
				{ "type": "string", "optional": false, "field": "op" },
				{ "type": "int64", "optional": true, "field": "ts_ms" },
				{
					"type": "struct",
					"fields": [
						{ "type": "string", "optional": false, "field": "id" },
						{ "type": "int64", "optional": false, "field": "total_order" },
						{
							"type": "int64",
							"optional": false,
							"field": "data_collection_order"
						}
					],
					"optional": true,
					"name": "event.block",
					"version": 1,
					"field": "transaction"
				}
			]
		}
	}
	`, buf.String())
}

func BenchmarkEncodeOneTinyColumn(b *testing.B) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}
	codec.config.DebeziumDisableSchema = true

	helper := commonEvent.NewEventTestHelper(b)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	job := helper.DDL2Job(`create table test.table1(tiny tinyint primary key)`)
	dmlEvent := helper.DML2Event("test", "table1", `insert into test.table1 values (10)`)
	row, _ := dmlEvent.GetNextRow()
	tableInfo := helper.GetTableInfo(job)

	e := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	keyBuf := bytes.NewBuffer(nil)
	buf := bytes.NewBuffer(nil)

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		keyBuf.Reset()
		buf.Reset()
		codec.EncodeKey(e, keyBuf)
		codec.EncodeValue(e, buf)
	}
}

func BenchmarkEncodeLargeText(b *testing.B) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}
	codec.config.DebeziumDisableSchema = true

	helper := commonEvent.NewEventTestHelper(b)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	job := helper.DDL2Job(`create table test.table1(str varchar(1024))`)
	dmlEvent := helper.DML2Event("test", "table1", `insert into test.table1 values ("`+randstr.String(1024)+`")`)
	row, _ := dmlEvent.GetNextRow()
	tableInfo := helper.GetTableInfo(job)

	e := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}
	keyBuf := bytes.NewBuffer(nil)
	buf := bytes.NewBuffer(nil)

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		keyBuf.Reset()
		buf.Reset()
		codec.EncodeKey(e, keyBuf)
		codec.EncodeValue(e, buf)
	}
}

func BenchmarkEncodeLargeBinary(b *testing.B) {
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}
	codec.config.DebeziumDisableSchema = true

	helper := commonEvent.NewEventTestHelper(b)
	defer helper.Close()

	helper.Tk().MustExec("use test")

	job := helper.DDL2Job(`create table test.table1(tiny varbinary(1024))`)
	dmlEvent := helper.DML2Event("test", "table1", `insert into test.table1 values ("`+randstr.String(1024)+`")`)
	row, _ := dmlEvent.GetNextRow()
	tableInfo := helper.GetTableInfo(job)

	e := &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       1,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}

	keyBuf := bytes.NewBuffer(nil)
	buf := bytes.NewBuffer(nil)

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		keyBuf.Reset()
		buf.Reset()
		codec.EncodeKey(e, keyBuf)
		codec.EncodeValue(e, buf)
	}
}

func TestStartTsNotInDDLAndCheckpointEvents(t *testing.T) {
	// Even with debezium-include-start-ts enabled, DDL and checkpoint
	// (watermark) messages must not declare start_ts in their schemas:
	// their payloads never carry the field (no per-row transaction), and a
	// declared-but-absent non-optional field breaks schema-validating consumers.
	codec := &dbzCodec{
		config:    common.NewConfig(config.ProtocolDebezium),
		clusterID: "test_cluster",
		nowFunc:   func() time.Time { return time.Unix(1701326309, 0) },
	}
	codec.config.DebeziumIncludeStartTs = true
	codec.config.DebeziumDisableSchema = false

	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	helper.Tk().MustExec("use test")
	helper.DDL2Job(`create table test.table1(id int(10) primary key)`)
	job := helper.DDL2Job(`RENAME TABLE test.table1 to test.table2`)
	tableInfo := helper.GetTableInfo(job)

	e := &commonEvent.DDLEvent{
		FinishedTs:      1,
		TableInfo:       tableInfo,
		SchemaName:      "test",
		TableName:       "table2",
		ExtraSchemaName: "test",
		ExtraTableName:  "table1",
		Type:            byte(timodel.ActionRenameTable),
		Query:           job.Query,
	}
	keyBuf := bytes.NewBuffer(nil)
	buf := bytes.NewBuffer(nil)
	require.NoError(t, codec.EncodeDDLEvent(e, keyBuf, buf))
	require.NotContains(t, buf.String(), "start_ts")

	keyBuf.Reset()
	buf.Reset()
	require.NoError(t, codec.EncodeCheckpointEvent(3, keyBuf, buf))
	require.NotContains(t, buf.String(), "start_ts")
}
