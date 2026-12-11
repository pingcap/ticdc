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
	"context"
	"encoding/json"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type SQLTestHelper struct {
	t *testing.T

	helper  *commonEvent.EventTestHelper
	mounter commonEvent.Mounter

	tableInfo *commonType.TableInfo
}

func NewSQLTestHelper(t *testing.T, tableName, initialCreateTableDDL string) *SQLTestHelper {
	helper := commonEvent.NewEventTestHelperWithTimeZone(t, time.UTC)
	helper.Tk().MustExec("set @@tidb_enable_clustered_index=1;")
	helper.Tk().MustExec("use test;")

	job := helper.DDL2Job(initialCreateTableDDL)
	require.NotNil(t, job)

	mounter := commonEvent.NewMounter(time.UTC, config.GetDefaultReplicaConfig().Integrity)

	tableInfo := helper.GetTableInfo(job)

	return &SQLTestHelper{
		t:         t,
		helper:    helper,
		mounter:   mounter,
		tableInfo: tableInfo,
	}
}

func (h *SQLTestHelper) Close() {
	h.helper.Close()
}

func (h *SQLTestHelper) MustExec(query string, args ...interface{}) {
	h.helper.Tk().MustExec(query, args...)
}

type debeziumSuite struct {
	suite.Suite
	disableSchema bool
}

func (s *debeziumSuite) requireDebeziumJSONEq(dbzOutput []byte, tiCDCOutput []byte) {
	var (
		ignoredRecordPaths = map[string]bool{
			`{map[string]any}["schema"]`:                             s.disableSchema,
			`{map[string]any}["payload"].(map[string]any)["source"]`: true,
			`{map[string]any}["payload"].(map[string]any)["ts_ms"]`:  true,
		}

		compareOpt = cmp.FilterPath(
			func(p cmp.Path) bool {
				path := p.GoString()
				_, shouldIgnore := ignoredRecordPaths[path]
				return shouldIgnore
			},
			cmp.Ignore(),
		)
	)

	var objDbzOutput map[string]any
	s.Require().Nil(json.Unmarshal(dbzOutput, &objDbzOutput), "Failed to unmarshal Debezium JSON")

	var objTiCDCOutput map[string]any
	s.Require().Nil(json.Unmarshal(tiCDCOutput, &objTiCDCOutput), "Failed to unmarshal TiCDC JSON")

	if diff := cmp.Diff(objDbzOutput, objTiCDCOutput, compareOpt); diff != "" {
		s.Failf("JSON is not equal", "Diff (-debezium, +ticdc):\n%s", diff)
	}
}

func TestEncodeRoutedDMLEventUsesTargetNames(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.EnableTiDBExtension = true
	cfg.TimeZone = time.UTC

	encoder := NewBatchEncoder(cfg, "dbserver1")
	rowEvent := common.NewRoutedRowEvent4Test()
	require.NoError(t, encoder.AppendRowChangedEvent(context.Background(), "", rowEvent))

	messages := encoder.Build()
	require.Len(t, messages, 1)

	decoder := NewDecoder(cfg, nil)
	decoder.AddKeyValue(messages[0].Key, messages[0].Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	decoded := decoder.NextDMLEvent()
	require.Equal(t, "target_db", decoded.TableInfo.GetSchemaName())
	require.Equal(t, "target_table", decoded.TableInfo.GetTableName())

	change, ok := decoded.GetNextRow()
	require.True(t, ok)
	common.CompareRow(t, rowEvent.Event, rowEvent.TableInfo, change, decoded.TableInfo)
}

func TestDebeziumNumericStringHandling(t *testing.T) {
	const decimalValue = "12345678901234567890123456789012345.123456789012345678901234567890"
	helper := NewSQLTestHelper(t, "numeric_precision", `create table numeric_precision (
		id bigint unsigned primary key default 18446744073709551615,
		signed_value bigint default 9223372036854775807,
		amount decimal(65,30) default `+decimalValue+`,
		nullable_amount decimal(65,30)
	)`)
	defer helper.Close()

	insert := helper.helper.DML2Event("test", "numeric_precision", "insert into numeric_precision () values ()")
	update, _ := helper.helper.DML2UpdateEvent("test", "numeric_precision",
		"insert into numeric_precision (id) values (18446744073709551614)",
		"update numeric_precision set signed_value = -9223372036854775808, amount = -"+decimalValue+" where id = 18446744073709551614")
	deleted := helper.helper.DML2DeleteEvent("test", "numeric_precision",
		"insert into numeric_precision (id) values (18446744073709551613)",
		"delete from numeric_precision where id = 18446744073709551613")

	for _, event := range []*commonEvent.DMLEvent{insert, update, deleted} {
		row, ok := event.GetNextRow()
		require.True(t, ok)
		for _, disableSchema := range []bool{false, true} {
			cfg := common.NewConfig(config.ProtocolDebezium)
			cfg.EnableTiDBExtension = true
			cfg.TimeZone = time.UTC
			cfg.DebeziumDisableSchema = disableSchema
			cfg.DebeziumDecimalHandlingMode = common.DecimalHandlingModeString
			cfg.DebeziumBigintUnsignedHandlingMode = common.BigintUnsignedHandlingModeString
			encoder := NewBatchEncoder(cfg, "dbserver1")
			require.NoError(t, encoder.AppendRowChangedEvent(t.Context(), "", &commonEvent.RowEvent{
				TableInfo:      helper.tableInfo,
				CommitTs:       1,
				Event:          row,
				ColumnSelector: columnselector.NewDefaultColumnSelector(),
			}))
			messages := encoder.Build()
			require.Len(t, messages, 1)

			var key, value map[string]any
			dec := json.NewDecoder(bytes.NewReader(messages[0].Key))
			dec.UseNumber()
			require.NoError(t, dec.Decode(&key))
			dec = json.NewDecoder(bytes.NewReader(messages[0].Value))
			dec.UseNumber()
			require.NoError(t, dec.Decode(&value))
			payload := value["payload"].(map[string]any)
			for _, field := range []string{"before", "after"} {
				data, ok := payload[field].(map[string]any)
				if !ok {
					continue
				}
				expectedRow := row.Row
				if field == "before" {
					expectedRow = row.PreRow
				}
				require.Equal(t, strconv.FormatUint(expectedRow.GetUint64(0), 10), data["id"])
				require.Equal(t, key["payload"].(map[string]any)["id"], data["id"])
				require.Equal(t, json.Number(strconv.FormatInt(expectedRow.GetInt64(1), 10)), data["signed_value"])
				require.Equal(t, expectedRow.GetMyDecimal(2).String(), data["amount"])
				require.Nil(t, data["nullable_amount"])
			}
			if disableSchema {
				require.NotContains(t, key, "schema")
				require.NotContains(t, value, "schema")
				continue
			}

			keyField := schemaFieldsByName(t, key["schema"].(map[string]any), "id")
			require.Equal(t, "string", keyField["type"])
			require.Equal(t, "18446744073709551615", keyField["default"])
			afterSchema := schemaFieldsByName(t, value["schema"].(map[string]any), "after")
			amountField := schemaFieldsByName(t, afterSchema, "amount")
			require.Equal(t, "string", amountField["type"])
			require.Equal(t, decimalValue, amountField["default"])
			signedField := schemaFieldsByName(t, afterSchema, "signed_value")
			require.Equal(t, "int64", signedField["type"])
			require.Equal(t, json.Number("9223372036854775807"), signedField["default"])

			decoder := NewDecoder(cfg, nil)
			decoder.AddKeyValue(messages[0].Key, messages[0].Value)
			decoded := decoder.NextDMLEvent()
			change, ok := decoded.GetNextRow()
			require.True(t, ok)
			common.CompareRow(t, row, helper.tableInfo, change, decoded.TableInfo)
			decoded.PostFlush()
		}
	}
}

func TestEncodeRoutedDDLEventUsesTargetNames(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.EnableTiDBExtension = true
	cfg.TimeZone = time.UTC

	encoder := NewBatchEncoder(cfg, "dbserver1")
	routedDDL := common.NewRoutedDDLEvent4Test()
	message, err := encoder.EncodeDDLEvent(routedDDL)
	require.NoError(t, err)
	require.NotNil(t, message)

	decoder := NewDecoder(cfg, nil)
	decoder.AddKeyValue(message.Key, message.Value)

	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, messageType)

	decoded := decoder.NextDDLEvent()
	require.Equal(t, "target_db", decoded.SchemaName)
	require.Equal(t, "target_table", decoded.TableName)
	require.Equal(t, routedDDL.Query, decoded.Query)
}

func TestDebeziumNextDDLEventInvalidatesSharedCache(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.EnableTiDBExtension = true
	cfg.TimeZone = time.UTC

	encoder := NewBatchEncoder(cfg, "dbserver1")
	provider := common.NewTableInfoProvider()
	dec := NewDecoder(cfg, nil).(*decoder)
	dec.ShareTableInfo(provider)

	t1 := commonType.WrapTableInfo("test", &model.TableInfo{ID: 1, Name: ast.NewCIStr("t1"), UpdateTS: 100})
	t2 := commonType.WrapTableInfo("other", &model.TableInfo{ID: 2, Name: ast.NewCIStr("t2"), UpdateTS: 100})
	provider.WriteTableInfo(t1, 0)
	provider.WriteTableInfo(t2, 0)

	msg, err := encoder.EncodeDDLEvent(&commonEvent.DDLEvent{
		FinishedTs:      120,
		Type:            byte(model.ActionExchangeTablePartition),
		SchemaName:      "test",
		TableName:       "t1",
		ExtraSchemaName: "test",
		ExtraTableName:  "t_normal",
		TableInfo:       t1,
		Query:           "ALTER TABLE test.t1 EXCHANGE PARTITION p0 WITH TABLE test.t_normal",
	})
	require.NoError(t, err)
	dec.AddKeyValue(msg.Key, msg.Value)
	tp, hasNext := dec.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeDDL, tp)
	_ = dec.NextDDLEvent()

	_, before := provider.ReadAt("other", "t2", 120)
	require.Same(t, t2, before)
	_, afterT1 := provider.ReadAt("test", "t1", 121)
	require.Nil(t, afterT1)
	_, afterT2 := provider.ReadAt("other", "t2", 121)
	require.Nil(t, afterT2)
}

func TestDebeziumLayoutMismatchAcrossUnrecordedDDL(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.EnableTiDBExtension = true
	dec := NewDecoder(cfg, nil).(*decoder)

	makeKey := func(id int64) map[string]any {
		return map[string]any{"id": id}
	}
	makeVal := func(commitTs uint64) map[string]any {
		return map[string]any{
			"source": map[string]any{
				"db":        "test",
				"table":     "t1",
				"commit_ts": json.Number(strconv.FormatUint(commitTs, 10)),
			},
		}
	}
	makeSchema := func(cols ...map[string]any) map[string]any {
		fields := make([]any, len(cols))
		for i, col := range cols {
			fields[i] = col
		}
		return map[string]any{
			"fields": []any{
				map[string]any{"field": "before"},
				map[string]any{"field": "after", "fields": fields},
			},
		}
	}

	colID := map[string]any{"field": "id", "tidb_type": "int", "optional": false}
	colA := map[string]any{"field": "a", "tidb_type": "varchar", "optional": true}
	colC := map[string]any{"field": "c", "tidb_type": "bigint", "optional": true}

	base := dec.queryTableInfoFromPayload(makeKey(1), makeVal(100), makeSchema(colID, colA), 100)
	require.Len(t, base.GetColumns(), 2)
	require.Same(t, base, dec.queryTableInfoFromPayload(makeKey(2), makeVal(120), makeSchema(colID, colA), 120))

	// Post-DDL ADD COLUMN arriving concurrently before RecordDDL rebuilds without overwriting ts=150.
	added := dec.queryTableInfoFromPayload(makeKey(3), makeVal(180), makeSchema(colID, colA, colC), 180)
	require.Len(t, added.GetColumns(), 3)
	require.NotSame(t, base, added)
	_, lagging := dec.cache.ReadAt("test", "t1", 150)
	require.Same(t, base, lagging)

	// DROP COLUMN also rebuilds cleanly.
	dropped := dec.queryTableInfoFromPayload(makeKey(4), makeVal(190), makeSchema(colID), 190)
	require.Len(t, dropped.GetColumns(), 1)

	// MODIFY COLUMN (type change with same column count) also rebuilds cleanly.
	colIDBig := map[string]any{"field": "id", "tidb_type": "bigint", "optional": false}
	modified := dec.queryTableInfoFromPayload(makeKey(5), makeVal(200), makeSchema(colIDBig), 200)
	require.Equal(t, mysql.TypeLonglong, modified.GetColumns()[0].GetType())
}

func TestDebeziumSuiteEnableSchema(t *testing.T) {
	suite.Run(t, &debeziumSuite{
		disableSchema: false,
	})
}

func TestDebeziumSuiteDisableSchema(t *testing.T) {
	suite.Run(t, &debeziumSuite{
		disableSchema: true,
	})
}

func (s *debeziumSuite) TestDataTypes() {
	dataDDL, err := os.ReadFile("testdata/datatype.ddl.sql")
	s.Require().Nil(err)

	dataDML, err := os.ReadFile("testdata/datatype.dml.sql")
	s.Require().Nil(err)

	dataDbzOutput, err := os.ReadFile("testdata/datatype.dbz.json")
	s.Require().Nil(err)
	keyDbzOutput, err := os.ReadFile("testdata/datatype.dbz.key.json")
	s.Require().Nil(err)

	helper := NewSQLTestHelper(s.T(), "foo", string(dataDDL))
	defer helper.Close()

	helper.MustExec(`SET sql_mode='';`)
	helper.MustExec(`SET time_zone='UTC';`)
	dmls := helper.helper.DML2Event("test", "foo", string(dataDML))

	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.TimeZone = time.UTC
	cfg.DebeziumDisableSchema = s.disableSchema
	encoder := NewBatchEncoder(cfg, "dbserver1")
	for {
		row, ok := dmls.GetNextRow()
		if !ok {
			break
		}
		err := encoder.AppendRowChangedEvent(context.Background(), "", &commonEvent.RowEvent{
			TableInfo:      helper.tableInfo,
			CommitTs:       1,
			Event:          row,
			ColumnSelector: columnselector.NewDefaultColumnSelector(),
			Callback:       func() {},
		})
		s.Require().Nil(err)
	}

	messages := encoder.Build()
	s.Require().Len(messages, 1)
	s.requireDebeziumJSONEq(dataDbzOutput, messages[0].Value)
	s.requireDebeziumJSONEq(keyDbzOutput, messages[0].Key)
}

func TestEncodeStartTsInSource(t *testing.T) {
	// The field is emitted when debezium-include-start-ts is enabled,
	// independent of enable-tidb-extension.
	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.DebeziumIncludeStartTs = true
	cfg.TimeZone = time.UTC

	encoder := NewBatchEncoder(cfg, "dbserver1")
	rowEvent := common.NewRoutedRowEvent4Test()
	rowEvent.StartTs = 5
	require.NoError(t, encoder.AppendRowChangedEvent(context.Background(), "", rowEvent))

	messages := encoder.Build()
	require.Len(t, messages, 1)

	dec := json.NewDecoder(bytes.NewReader(messages[0].Value))
	dec.UseNumber()
	var value map[string]any
	require.NoError(t, dec.Decode(&value))
	payload := value["payload"].(map[string]any)
	source := payload["source"].(map[string]any)
	startTs, err := source["start_ts"].(json.Number).Int64()
	require.NoError(t, err)
	require.Equal(t, int64(5), startTs)

	// The source schema declares start_ts under the same switch, so
	// schema-validated consumers can see it without enable-tidb-extension.
	schema := value["schema"].(map[string]any)
	sourceSchema := schemaFieldsByName(t, schema, "source")
	require.NotNil(t, sourceSchema)
	require.NotNil(t, schemaFieldsByName(t, sourceSchema, "start_ts"))

	// round-trip: decoding restores the true start ts. The TiCDC-side decoder
	// requires enable-tidb-extension: it relies on the per-column tidb_type in
	// the schema to reconstruct column types, so the encoded message must
	// carry the extension fields as well.
	cfg2 := common.NewConfig(config.ProtocolDebezium)
	cfg2.DebeziumIncludeStartTs = true
	cfg2.EnableTiDBExtension = true
	cfg2.TimeZone = time.UTC
	encoder2 := NewBatchEncoder(cfg2, "dbserver1")
	require.NoError(t, encoder2.AppendRowChangedEvent(context.Background(), "", rowEvent))
	messages2 := encoder2.Build()
	require.Len(t, messages2, 1)

	decoder := NewDecoder(cfg2, nil)
	decoder.AddKeyValue(messages2[0].Key, messages2[0].Value)
	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)
	decoded := decoder.NextDMLEvent()
	require.Equal(t, uint64(5), decoded.GetStartTs())
}

func TestDecodeStartTsFallbackToCommitTs(t *testing.T) {
	// A message produced without debezium-include-start-ts (the pre-feature
	// format) has no start_ts in the source block; decoding it must fall back
	// to commit_ts, keeping the old behavior.
	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.EnableTiDBExtension = true // required to decode the message back
	cfg.TimeZone = time.UTC

	encoder := NewBatchEncoder(cfg, "dbserver1")
	rowEvent := common.NewRoutedRowEvent4Test()
	rowEvent.StartTs = 5
	require.NoError(t, encoder.AppendRowChangedEvent(context.Background(), "", rowEvent))

	messages := encoder.Build()
	require.Len(t, messages, 1)

	dec := json.NewDecoder(bytes.NewReader(messages[0].Value))
	dec.UseNumber()
	var value map[string]any
	require.NoError(t, dec.Decode(&value))
	payload := value["payload"].(map[string]any)
	source := payload["source"].(map[string]any)
	require.NotContains(t, source, "start_ts")
	schema := value["schema"].(map[string]any)
	sourceSchema := schemaFieldsByName(t, schema, "source")
	require.NotNil(t, sourceSchema)
	require.Nil(t, schemaFieldsByName(t, sourceSchema, "start_ts"))

	decoder := NewDecoder(cfg, nil)
	decoder.AddKeyValue(messages[0].Key, messages[0].Value)
	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)
	decoded := decoder.NextDMLEvent()
	require.Equal(t, decoded.GetCommitTs(), decoded.GetStartTs())
	require.NotEqual(t, uint64(5), decoded.GetStartTs())
}

func TestDecodeNonPositiveStartTsFallbackToCommitTs(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.DebeziumIncludeStartTs = true
	cfg.EnableTiDBExtension = true
	cfg.TimeZone = time.UTC

	encoder := NewBatchEncoder(cfg, "dbserver1")
	rowEvent := common.NewRoutedRowEvent4Test()
	rowEvent.StartTs = 5
	require.NoError(t, encoder.AppendRowChangedEvent(context.Background(), "", rowEvent))

	messages := encoder.Build()
	require.Len(t, messages, 1)

	for _, tc := range []struct {
		name    string
		startTs json.Number
	}{
		{name: "zero", startTs: json.Number("0")},
		{name: "negative", startTs: json.Number("-1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dec := json.NewDecoder(bytes.NewReader(messages[0].Value))
			dec.UseNumber()
			var value map[string]any
			require.NoError(t, dec.Decode(&value))
			payload := value["payload"].(map[string]any)
			source := payload["source"].(map[string]any)
			source["start_ts"] = tc.startTs
			valueBytes, err := json.Marshal(value)
			require.NoError(t, err)

			decoder := NewDecoder(cfg, nil)
			decoder.AddKeyValue(messages[0].Key, valueBytes)
			messageType, hasNext := decoder.HasNext()
			require.True(t, hasNext)
			require.Equal(t, common.MessageTypeRow, messageType)
			decoded := decoder.NextDMLEvent()
			require.Equal(t, decoded.GetCommitTs(), decoded.GetStartTs())
		})
	}
}

// schemaFieldsByName returns the sub-schema object of a field inside a Debezium
// struct schema, or nil when the field is not declared.
func schemaFieldsByName(t *testing.T, schema map[string]any, name string) map[string]any {
	fields, ok := schema["fields"].([]any)
	require.True(t, ok)
	for _, f := range fields {
		fm := f.(map[string]any)
		if fm["field"] == name {
			return fm
		}
	}
	return nil
}

// TestDecodedTableInfoLocatesRowByPrimaryKey checks the table info this decoder
// builds from a payload: a composite primary key must stay the handle key, with
// the real column offsets, because that is what the MySQL sink locates rows by.
func TestDecodedTableInfoLocatesRowByPrimaryKey(t *testing.T) {
	cfg := common.NewConfig(config.ProtocolDebezium)
	cfg.EnableTiDBExtension = true
	cfg.TimeZone = time.UTC

	encoder := NewBatchEncoder(cfg, "dbserver1")
	require.NoError(t, encoder.AppendRowChangedEvent(t.Context(), "", compositeKeyRowEvent(t)))
	messages := encoder.Build()
	require.Len(t, messages, 1)

	decoder := NewDecoder(cfg, nil)
	decoder.AddKeyValue(messages[0].Key, messages[0].Value)
	messageType, hasNext := decoder.HasNext()
	require.True(t, hasNext)
	require.Equal(t, common.MessageTypeRow, messageType)

	event := decoder.NextDMLEvent()
	common.RequireRowLocatorByPrimaryKey(t, event.TableInfo, "a", "b")
}

// compositeKeyRowEvent builds an insert into test.t(a, b, c) with primary key
// (a, b), the shape a composite key arrives in from an upstream table.
func compositeKeyRowEvent(t *testing.T) *commonEvent.RowEvent {
	t.Helper()

	newColumn := func(id int64, offset int, name string, tp byte) *model.ColumnInfo {
		return &model.ColumnInfo{
			ID:        id,
			Name:      ast.NewCIStr(name),
			FieldType: *types.NewFieldType(tp),
			State:     model.StatePublic,
			Offset:    offset,
		}
	}
	tidbTableInfo := &model.TableInfo{
		Name: ast.NewCIStr("t"),
		Columns: []*model.ColumnInfo{
			newColumn(1, 0, "a", mysql.TypeLong),
			newColumn(2, 1, "b", mysql.TypeLong),
			newColumn(3, 2, "c", mysql.TypeVarchar),
		},
		Indices: []*model.IndexInfo{{
			Name:    ast.NewCIStr("primary"),
			Primary: true,
			Unique:  true,
			State:   model.StatePublic,
			Columns: []*model.IndexColumn{
				{Name: ast.NewCIStr("a"), Offset: 0},
				{Name: ast.NewCIStr("b"), Offset: 1},
			},
		}},
	}
	tableInfo := commonType.NewTableInfo4Decoder("test", tidbTableInfo)

	row := commonEvent.RowChange{
		RowType: commonType.RowTypeInsert,
		Row:     chunk.MutRowFromValues(int64(1), int64(2), "x").ToRow(),
	}
	return &commonEvent.RowEvent{
		TableInfo:      tableInfo,
		CommitTs:       2,
		Event:          row,
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
		Callback:       func() {},
	}
}
