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

package avro

import (
	"context"
	"strconv"
	"testing"

	"github.com/linkedin/goavro/v2"
	"github.com/pingcap/ticdc/downstreamadapter/sink/columnselector"
	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/integrity"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/ticdc/pkg/sink/codec/schemamanager"
	"github.com/pingcap/ticdc/pkg/uuid"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	parserTypes "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func lookupCodecForTest(
	t *testing.T,
	ctx context.Context,
	schemaM schemamanager.SchemaManager,
	schemaName string,
	schemaID schemamanager.SchemaID,
) *goavro.Codec {
	schemaDefinition, err := schemaM.Lookup(ctx, schemaName, schemaID)
	require.NoError(t, err)
	codec, err := GenCodec(schemaDefinition)
	require.NoError(t, err)
	return codec
}

func newAvroRowEventForTest(
	tableInfo *commonType.TableInfo,
	commitTs uint64,
	preRow chunk.Row,
	row chunk.Row,
) *commonEvent.RowEvent {
	return &commonEvent.RowEvent{
		PhysicalTableID: tableInfo.TableName.TableID,
		StartTs:         commitTs,
		CommitTs:        commitTs,
		TableInfo:       tableInfo,
		Event: commonEvent.RowChange{
			PreRow: preRow,
			Row:    row,
		},
		ColumnSelector: columnselector.NewDefaultColumnSelector(),
	}
}

func newAvroTableInfoForTest() *commonType.TableInfo {
	idFieldType := parserTypes.NewFieldType(mysql.TypeLong)
	idFieldType.SetFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	ageFieldType := parserTypes.NewFieldType(mysql.TypeLong)

	return commonType.WrapTableInfo("test", &timodel.TableInfo{
		ID:       20,
		Name:     ast.NewCIStr("person"),
		UpdateTS: 100,
		Columns: []*timodel.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				FieldType: *idFieldType,
				State:     timodel.StatePublic,
				Offset:    0,
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("age"),
				FieldType: *ageFieldType,
				State:     timodel.StatePublic,
				Offset:    1,
			},
		},
	})
}

func TestAvroSchemaCacheIncludesRoutedTableName(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	defer TeardownEncoderAndSchemaRegistry4Testing()
	require.NoError(t, err)

	baseTableInfo := newAvroTableInfoForTest()
	event := newAvroRowEventForTest(
		baseTableInfo.CloneWithRouting("target_db", "cross_move_source_routed"),
		1024,
		chunk.Row{},
		chunk.MutRowFromValues(int64(1), int64(18)).ToRow(),
	)

	const topic = "table-route"
	firstValue, err := encoder.encodeValue(ctx, topic, event)
	require.NoError(t, err)
	firstSchemaID, _, err := extractConfluentSchemaIDAndBinaryData(firstValue)
	require.NoError(t, err)

	event.TableInfo = baseTableInfo.CloneWithRouting("target_extra_db", "cross_move_target_routed")
	secondValue, err := encoder.encodeValue(ctx, topic, event)
	require.NoError(t, err)
	secondSchemaID, _, err := extractConfluentSchemaIDAndBinaryData(secondValue)
	require.NoError(t, err)
	require.NotEqual(t, firstSchemaID, secondSchemaID)

	secondCodec := lookupCodecForTest(
		t, ctx, encoder.schemaM, topic, schemamanager.NewConfluentSchemaID(secondSchemaID))
	require.Contains(t, secondCodec.Schema(), `"name":"cross_move_target_routed"`)
	require.Contains(t, secondCodec.Schema(), `"namespace":"default.target_extra_db"`)
}

func TestAvroEncode4EnableChecksum(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true
	codecConfig.EnableRowChecksum = true
	codecConfig.AvroDecimalHandlingMode = "string"
	codecConfig.AvroBigintUnsignedHandlingMode = "string"

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	defer TeardownEncoderAndSchemaRegistry4Testing()
	require.NoError(t, err)
	require.NotNil(t, encoder)

	_, event, _, _ := common.NewLargeEvent4Test(t)
	topic := "default"
	bin, err := encoder.encodeValue(ctx, "default", event)
	require.NoError(t, err)

	cid, data, err := extractConfluentSchemaIDAndBinaryData(bin)
	require.NoError(t, err)

	avroValueCodec := lookupCodecForTest(
		t, ctx, encoder.schemaM, topic, schemamanager.NewConfluentSchemaID(cid))

	res, _, err := avroValueCodec.NativeFromBinary(data)
	require.NoError(t, err)
	require.NotNil(t, res)

	m, ok := res.(map[string]any)
	require.True(t, ok)

	_, found := m[tidbRowLevelChecksum]
	require.True(t, found)

	_, found = m[tidbCorrupted]
	require.True(t, found)

	_, found = m[tidbChecksumVersion]
	require.True(t, found)
}

func TestAvroEncodeDeleteChecksum(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true
	codecConfig.EnableRowChecksum = true
	codecConfig.AvroIncludeBeforeValue = true

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	defer TeardownEncoderAndSchemaRegistry4Testing()
	require.NoError(t, err)
	require.NotNil(t, encoder)

	tableInfo := newAvroTableInfoForTest()
	event := newAvroRowEventForTest(
		tableInfo,
		1024,
		chunk.MutRowFromValues(int64(1), int64(18)).ToRow(),
		chunk.Row{},
	)
	event.Checksum = &integrity.Checksum{
		Current:  11,
		Previous: 22,
	}

	topic := "default"
	bin, err := encoder.encodeValue(ctx, topic, event)
	require.NoError(t, err)

	cid, data, err := extractConfluentSchemaIDAndBinaryData(bin)
	require.NoError(t, err)

	avroValueCodec := lookupCodecForTest(
		t, ctx, encoder.schemaM, topic, schemamanager.NewConfluentSchemaID(cid))

	res, _, err := avroValueCodec.NativeFromBinary(data)
	require.NoError(t, err)
	m, ok := res.(map[string]any)
	require.True(t, ok)
	require.Equal(t, deleteOperation, m[tidbOp])
	require.Equal(t, "22", m[tidbRowLevelChecksum])
}

func TestAvroEncode(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	defer TeardownEncoderAndSchemaRegistry4Testing()
	require.NoError(t, err)
	require.NotNil(t, encoder)

	_, event, _, _ := common.NewLargeEvent4Test(t)
	topic := "default"
	bin, err := encoder.encodeKey(ctx, topic, event)
	require.NoError(t, err)

	cid, data, err := extractConfluentSchemaIDAndBinaryData(bin)
	require.NoError(t, err)

	avroKeyCodec := lookupCodecForTest(
		t, ctx, encoder.schemaM, topic, schemamanager.NewConfluentSchemaID(cid))

	res, _, err := avroKeyCodec.NativeFromBinary(data)
	require.NoError(t, err)
	require.NotNil(t, res)
	for k := range res.(map[string]any) {
		if k == "_tidb_commit_ts" || k == "_tidb_op" || k == "_tidb_commit_physical_time" {
			require.Fail(t, "key shall not include extension fields")
		}
	}
	require.Equal(t, int32(127), res.(map[string]any)["tu1"])

	bin, err = encoder.encodeValue(ctx, topic, event)
	require.NoError(t, err)

	cid, data, err = extractConfluentSchemaIDAndBinaryData(bin)
	require.NoError(t, err)

	avroValueCodec := lookupCodecForTest(
		t, ctx, encoder.schemaM, topic, schemamanager.NewConfluentSchemaID(cid))

	res, _, err = avroValueCodec.NativeFromBinary(data)
	require.NoError(t, err)
	require.NotNil(t, res)

	for k, v := range res.(map[string]any) {
		if k == "_tidb_op" {
			require.Equal(t, "c", v.(string))
		}
		if k == "float" {
			require.Equal(t, float32(3.14), v)
		}
	}
}

func TestAvroEncodeIncludeBeforeValue(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true
	codecConfig.AvroIncludeBeforeValue = true

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	defer TeardownEncoderAndSchemaRegistry4Testing()
	require.NoError(t, err)
	require.NotNil(t, encoder)

	tableInfo := newAvroTableInfoForTest()
	beforeRow := chunk.MutRowFromValues(int64(1), int64(18)).ToRow()
	afterRow := chunk.MutRowFromValues(int64(1), int64(20)).ToRow()

	testCases := []struct {
		name      string
		event     *commonEvent.RowEvent
		op        string
		rowType   commonType.RowType
		hasBefore bool
	}{
		{
			name:    "insert",
			event:   newAvroRowEventForTest(tableInfo, 1024, chunk.Row{}, beforeRow),
			op:      insertOperation,
			rowType: commonType.RowTypeInsert,
		},
		{
			name:      "update",
			event:     newAvroRowEventForTest(tableInfo, 1025, beforeRow, afterRow),
			op:        updateOperation,
			rowType:   commonType.RowTypeUpdate,
			hasBefore: true,
		},
		{
			name:      "delete",
			event:     newAvroRowEventForTest(tableInfo, 1026, afterRow, chunk.Row{}),
			op:        deleteOperation,
			rowType:   commonType.RowTypeDelete,
			hasBefore: true,
		},
	}

	topic := "default"
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			bin, err := encoder.encodeValue(ctx, topic, tc.event)
			require.NoError(t, err)
			require.NotNil(t, bin)

			cid, data, err := extractConfluentSchemaIDAndBinaryData(bin)
			require.NoError(t, err)

			avroValueCodec := lookupCodecForTest(
				t, ctx, encoder.schemaM, topic, schemamanager.NewConfluentSchemaID(cid))

			res, _, err := avroValueCodec.NativeFromBinary(data)
			require.NoError(t, err)
			require.NotNil(t, res)

			m, ok := res.(map[string]any)
			require.True(t, ok)
			require.Equal(t, int64(tc.event.CommitTs), m[tidbCommitTs])
			require.Equal(t, tc.op, m[tidbOp])
			if tc.hasBefore {
				require.NotNil(t, m[ticdcBefore])
			} else {
				require.Nil(t, m[ticdcBefore])
			}

			key, err := encoder.encodeKey(ctx, topic, tc.event)
			require.NoError(t, err)
			decoderConfig := *codecConfig
			decoderConfig.AvroIncludeBeforeValue = false
			decoder := NewDecoder(&decoderConfig, encoder.schemaM, topic, nil)
			decoder.AddKeyValue(key, bin)

			messageType, exist := decoder.HasNext()
			require.True(t, exist)
			require.Equal(t, common.MessageTypeRow, messageType)

			decoded := decoder.NextDMLEvent()
			require.NotNil(t, decoded)
			require.Equal(t, tc.event.CommitTs, decoded.CommitTs)

			decodedRow, ok := decoded.GetNextRow()
			require.True(t, ok)
			common.CompareRow(t, tc.event.Event, tc.event.TableInfo, decodedRow, decoded.TableInfo)
		})
	}
}

func TestAvroEncodeIncludeBeforeValueWithoutTiDBExtension(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.AvroIncludeBeforeValue = true

	ctx := t.Context()
	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	defer TeardownEncoderAndSchemaRegistry4Testing()
	require.NoError(t, err)

	tableInfo := newAvroTableInfoForTest()
	beforeRow := chunk.MutRowFromValues(int64(1), int64(18)).ToRow()
	afterRow := chunk.MutRowFromValues(int64(1), int64(20)).ToRow()
	testCases := []struct {
		name  string
		event *commonEvent.RowEvent
		op    string
	}{
		{
			name:  "update",
			event: newAvroRowEventForTest(tableInfo, 1025, beforeRow, afterRow),
			op:    updateOperation,
		},
		{
			name:  "delete",
			event: newAvroRowEventForTest(tableInfo, 1026, afterRow, chunk.Row{}),
			op:    deleteOperation,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			bin, err := encoder.encodeValue(ctx, "default", tc.event)
			require.NoError(t, err)
			require.NotNil(t, bin)

			cid, data, err := extractConfluentSchemaIDAndBinaryData(bin)
			require.NoError(t, err)
			avroValueCodec := lookupCodecForTest(
				t, ctx, encoder.schemaM, "default", schemamanager.NewConfluentSchemaID(cid))
			res, _, err := avroValueCodec.NativeFromBinary(data)
			require.NoError(t, err)

			valueMap, ok := res.(map[string]any)
			require.True(t, ok)
			require.Equal(t, tc.op, valueMap[tidbOp])
			require.NotNil(t, valueMap[ticdcBefore])
			require.NotContains(t, valueMap, tidbCommitTs)
			require.NotContains(t, valueMap, tidbPhysicalTime)
		})
	}
}

func TestSchemaAndTableName(t *testing.T) {
	testCases := []struct {
		name       string
		namespace  string
		schemaName string
	}{
		{name: "keyspace and schema", namespace: "keyspace.schema", schemaName: "schema"},
		{name: "empty keyspace", namespace: ".schema", schemaName: "schema"},
		{name: "empty schema", namespace: "keyspace", schemaName: ""},
		{name: "empty namespace", namespace: "", schemaName: ""},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			schemaName, tableName := schemaAndTableName(map[string]any{
				"namespace": tc.namespace,
				"name":      "table",
			})
			require.Equal(t, tc.schemaName, schemaName)
			require.Equal(t, "table", tableName)
		})
	}
}

func TestAvroEncodeDeleteEventUsesPreRowForKey(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true

	ctx := t.Context()

	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	defer TeardownEncoderAndSchemaRegistry4Testing()
	require.NoError(t, err)
	require.NotNil(t, encoder)

	_, _, _, event := common.NewLargeEvent4Test(t)
	topic := "avro-delete-test-topic"
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic, event))

	messages := encoder.Build()
	require.Len(t, messages, 1)
	require.NotEmpty(t, messages[0].Key)
	require.Nil(t, messages[0].Value)

	cid, data, err := extractConfluentSchemaIDAndBinaryData(messages[0].Key)
	require.NoError(t, err)

	avroKeyCodec := lookupCodecForTest(t, ctx, encoder.schemaM,
		topicName2SchemaSubjects(topic, keySchemaSuffix),
		schemamanager.NewConfluentSchemaID(cid))

	res, _, err := avroKeyCodec.NativeFromBinary(data)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Equal(t, int32(127), res.(map[string]any)["tu1"])
}

func TestAvroEncodeDeleteEventWithWatermarkCarriesCommitTs(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true
	codecConfig.AvroEnableWatermark = true

	ctx := t.Context()

	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	defer TeardownEncoderAndSchemaRegistry4Testing()
	require.NoError(t, err)
	require.NotNil(t, encoder)

	_, _, _, event := common.NewLargeEvent4Test(t)
	topic := "avro-delete-with-watermark-test-topic"
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic, event))

	messages := encoder.Build()
	require.Len(t, messages, 1)
	require.NotEmpty(t, messages[0].Key)
	require.NotEmpty(t, messages[0].Value)
	require.Equal(t, deleteByte, messages[0].Value[0])

	decoder := NewDecoder(codecConfig, encoder.schemaM, topic, nil)
	decoder.AddKeyValue(messages[0].Key, messages[0].Value)

	messageType, exists := decoder.HasNext()
	require.True(t, exists)
	require.Equal(t, common.MessageTypeRow, messageType)

	decoded := decoder.NextDMLEvent()
	require.NotNil(t, decoded)
	require.Equal(t, event.CommitTs, decoded.GetCommitTs())
	require.Len(t, decoded.RowTypes, 1)
	require.Equal(t, commonType.RowTypeDelete, decoded.RowTypes[0])

	_, exists = decoder.HasNext()
	require.False(t, exists)
}

func TestAvroLegacyDeleteUsesCachedValueSchema(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true
	codecConfig.AvroEnableWatermark = true
	ctx := t.Context()
	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	require.NoError(t, err)
	t.Cleanup(TeardownEncoderAndSchemaRegistry4Testing)

	tableInfo := newAvroTableInfoForTest()
	row := chunk.MutRowFromValues(int64(1), int64(18)).ToRow()
	topic := "cached-value-schema"
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic,
		newAvroRowEventForTest(tableInfo, 1024, chunk.Row{}, row)))
	insert := encoder.Build()[0]
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic,
		newAvroRowEventForTest(tableInfo, 1025, row, chunk.Row{})))
	deleted := encoder.Build()[0]

	for _, withWatermark := range []bool{false, true} {
		t.Run("watermark="+strconv.FormatBool(withWatermark), func(t *testing.T) {
			decoder := NewDecoder(codecConfig, encoder.schemaM, topic, nil)
			decoder.AddKeyValue(insert.Key, insert.Value)
			insertEvent := decoder.NextDMLEvent()
			t.Cleanup(insertEvent.PostFlush)
			value := deleted.Value
			if !withWatermark {
				value = nil
			}
			decoder.AddKeyValue(deleted.Key, value)
			deleteEvent := decoder.NextDMLEvent()
			t.Cleanup(deleteEvent.PostFlush)

			require.Equal(t, insertEvent.TableInfo.GetColumns(), deleteEvent.TableInfo.GetColumns())
			require.Equal(t, []commonType.RowType{commonType.RowTypeDelete}, deleteEvent.RowTypes)
			require.Equal(t, 2, deleteEvent.Rows.NumCols())
			require.Equal(t, int64(1), deleteEvent.Rows.GetRow(0).GetInt64(0))
			require.True(t, deleteEvent.Rows.GetRow(0).IsNull(1))
			common.RequireRowLocatorByPrimaryKey(t, deleteEvent.TableInfo, "id")
			if withWatermark {
				require.Equal(t, uint64(1025), deleteEvent.CommitTs)
			}
		})
	}
}

func TestAvroDeleteSharesTableInfo(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true
	codecConfig.AvroEnableWatermark = true
	ctx := t.Context()
	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	require.NoError(t, err)
	t.Cleanup(TeardownEncoderAndSchemaRegistry4Testing)

	tableInfo := newAvroTableInfoForTest()
	row := chunk.MutRowFromValues(int64(1), int64(18)).ToRow()
	const topic = "shared-table-info"
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic,
		newAvroRowEventForTest(tableInfo, 1024, chunk.Row{}, row)))
	insert := encoder.Build()[0]
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic,
		newAvroRowEventForTest(tableInfo, 1025, row, chunk.Row{})))
	deleted := encoder.Build()[0]

	for _, withWatermark := range []bool{false, true} {
		t.Run("watermark="+strconv.FormatBool(withWatermark), func(t *testing.T) {
			provider := common.NewTableInfoProvider()
			d1 := NewDecoder(codecConfig, encoder.schemaM, topic, nil).(*decoder)
			d2 := NewDecoder(codecConfig, encoder.schemaM, topic, nil).(*decoder)
			d1.ShareTableInfo(provider)
			d2.ShareTableInfo(provider)

			d1.AddKeyValue(insert.Key, insert.Value)
			insertEvent := d1.NextDMLEvent()
			t.Cleanup(insertEvent.PostFlush)

			value := deleted.Value
			if !withWatermark {
				value = nil
			}
			d2.AddKeyValue(deleted.Key, value)
			deleteEvent := d2.NextDMLEvent()
			t.Cleanup(deleteEvent.PostFlush)

			require.Same(t, insertEvent.TableInfo, deleteEvent.TableInfo)
			require.Equal(t, []commonType.RowType{commonType.RowTypeDelete}, deleteEvent.RowTypes)
			require.Equal(t, 2, deleteEvent.Rows.NumCols())
			require.Equal(t, int64(1), deleteEvent.Rows.GetRow(0).GetInt64(0))
			require.True(t, deleteEvent.Rows.GetRow(0).IsNull(1))
			common.RequireRowLocatorByPrimaryKey(t, deleteEvent.TableInfo, "id")
		})
	}
}

func TestAvroDeleteAfterDDL(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true
	codecConfig.AvroEnableWatermark = true
	ctx := t.Context()
	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	require.NoError(t, err)
	t.Cleanup(TeardownEncoderAndSchemaRegistry4Testing)

	tableInfo := newAvroTableInfoForTest()
	row := chunk.MutRowFromValues(int64(1), int64(18)).ToRow()
	const topic = "ddl-invalidation"
	require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic,
		newAvroRowEventForTest(tableInfo, 1024, chunk.Row{}, row)))
	insert := encoder.Build()[0]

	encodeDelete := func(ts uint64) *common.Message {
		require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic,
			newAvroRowEventForTest(tableInfo, ts, row, chunk.Row{})))
		return encoder.Build()[0]
	}

	for _, tc := range []struct {
		name       string
		invalidate func(provider *common.TableInfoProvider)
	}{
		{
			name: "AddDDL",
			invalidate: func(provider *common.TableInfoProvider) {
				provider.AddDDL("test", "person", 1025)
			},
		},
		{
			name: "InvalidateAll",
			invalidate: func(provider *common.TableInfoProvider) {
				provider.InvalidateAll(1025)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := common.NewTableInfoProvider()
			d1 := NewDecoder(codecConfig, encoder.schemaM, topic, nil).(*decoder)
			d2 := NewDecoder(codecConfig, encoder.schemaM, topic, nil).(*decoder)
			d1.ShareTableInfo(provider)
			d2.ShareTableInfo(provider)

			d1.AddKeyValue(insert.Key, insert.Value)
			insertEvent := d1.NextDMLEvent()
			t.Cleanup(insertEvent.PostFlush)

			tc.invalidate(provider)

			// CommitTs == DDL ts still sees the pre-DDL full layout.
			beforeDDL := encodeDelete(1025)
			d2.AddKeyValue(beforeDDL.Key, beforeDDL.Value)
			beforeEvent := d2.NextDMLEvent()
			t.Cleanup(beforeEvent.PostFlush)
			require.Equal(t, 2, beforeEvent.Rows.NumCols())

			// CommitTs > DDL ts falls back to key-only layout without polluting cache.
			afterDDL := encodeDelete(1026)
			d2.AddKeyValue(afterDDL.Key, afterDDL.Value)
			afterEvent := d2.NextDMLEvent()
			t.Cleanup(afterEvent.PostFlush)
			require.Equal(t, 1, afterEvent.Rows.NumCols())

			// Tombstone without watermark also avoids stale layout after a DDL.
			d2.AddKeyValue(afterDDL.Key, nil)
			tombstoneEvent := d2.NextDMLEvent()
			t.Cleanup(tombstoneEvent.PostFlush)
			require.Equal(t, 1, tombstoneEvent.Rows.NumCols())

			_, cachedAfterDDL := provider.ReadAt("test", "person", 1026)
			require.Nil(t, cachedAfterDDL)
		})
	}
}

func TestAvroSharedTableInfoMismatchDoesNotDropColumns(t *testing.T) {
	codecConfig := common.NewConfig(config.ProtocolAvro)
	codecConfig.EnableTiDBExtension = true
	ctx := t.Context()
	encoder, err := SetupEncoderAndSchemaRegistry4Testing(ctx, codecConfig)
	require.NoError(t, err)
	t.Cleanup(TeardownEncoderAndSchemaRegistry4Testing)

	idFieldType := parserTypes.NewFieldType(mysql.TypeLong)
	idFieldType.SetFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	vFieldType := parserTypes.NewFieldType(mysql.TypeLong)

	oldTableInfo := commonType.WrapTableInfo("test", &timodel.TableInfo{
		ID:       20,
		Name:     ast.NewCIStr("person"),
		UpdateTS: 100,
		Columns: []*timodel.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				FieldType: *idFieldType,
				State:     timodel.StatePublic,
				Offset:    0,
			},
		},
	})
	newTableInfo := commonType.WrapTableInfo("test", &timodel.TableInfo{
		ID:       20,
		Name:     ast.NewCIStr("person"),
		UpdateTS: 101,
		Columns: []*timodel.ColumnInfo{
			{
				ID:        1,
				Name:      ast.NewCIStr("id"),
				FieldType: *idFieldType,
				State:     timodel.StatePublic,
				Offset:    0,
			},
			{
				ID:        2,
				Name:      ast.NewCIStr("v"),
				FieldType: *vFieldType,
				State:     timodel.StatePublic,
				Offset:    1,
			},
		},
	})

	const topic = "shared-table-info-mismatch"
	oldRow := chunk.MutRowFromValues(int64(1)).ToRow()
	newRow := chunk.MutRowFromValues(int64(2), int64(42)).ToRow()

	encodeInsert := func(tableInfo *commonType.TableInfo, commitTs uint64, row chunk.Row) *common.Message {
		require.NoError(t, encoder.AppendRowChangedEvent(ctx, topic,
			newAvroRowEventForTest(tableInfo, commitTs, chunk.Row{}, row)))
		return encoder.Build()[0]
	}

	t.Run("new column after old cached layout", func(t *testing.T) {
		provider := common.NewTableInfoProvider()
		d1 := NewDecoder(codecConfig, encoder.schemaM, topic, nil).(*decoder)
		d2 := NewDecoder(codecConfig, encoder.schemaM, topic, nil).(*decoder)
		d1.ShareTableInfo(provider)
		d2.ShareTableInfo(provider)

		oldMsg1 := encodeInsert(oldTableInfo, 1024, oldRow)
		d1.AddKeyValue(oldMsg1.Key, oldMsg1.Value)
		oldEvent1 := d1.NextDMLMessage().ToDMLEvent()
		t.Cleanup(oldEvent1.PostFlush)
		require.Equal(t, 1, oldEvent1.Rows.NumCols())

		newMsg := encodeInsert(newTableInfo, 1025, newRow)
		d2.AddKeyValue(newMsg.Key, newMsg.Value)
		newEvent := d2.NextDMLMessage().ToDMLEvent()
		t.Cleanup(newEvent.PostFlush)
		require.Len(t, newEvent.TableInfo.GetColumns(), 2)
		require.Equal(t, "id", newEvent.TableInfo.GetColumns()[0].Name.O)
		require.Equal(t, "v", newEvent.TableInfo.GetColumns()[1].Name.O)
		require.Equal(t, 2, newEvent.Rows.NumCols())
		require.Equal(t, int64(2), newEvent.Rows.GetRow(0).GetInt64(0))
		require.Equal(t, int64(42), newEvent.Rows.GetRow(0).GetInt64(1))

		oldMsg2 := encodeInsert(oldTableInfo, 1026, oldRow)
		d1.AddKeyValue(oldMsg2.Key, oldMsg2.Value)
		oldEvent2 := d1.NextDMLMessage().ToDMLEvent()
		t.Cleanup(oldEvent2.PostFlush)
		require.Same(t, oldEvent1.TableInfo, oldEvent2.TableInfo)
	})

	t.Run("old layout after new cached layout", func(t *testing.T) {
		provider := common.NewTableInfoProvider()
		d1 := NewDecoder(codecConfig, encoder.schemaM, topic, nil).(*decoder)
		d2 := NewDecoder(codecConfig, encoder.schemaM, topic, nil).(*decoder)
		d1.ShareTableInfo(provider)
		d2.ShareTableInfo(provider)

		newMsg1 := encodeInsert(newTableInfo, 1024, newRow)
		d2.AddKeyValue(newMsg1.Key, newMsg1.Value)
		newEvent1 := d2.NextDMLMessage().ToDMLEvent()
		t.Cleanup(newEvent1.PostFlush)
		require.Equal(t, 2, newEvent1.Rows.NumCols())

		oldMsg := encodeInsert(oldTableInfo, 1025, oldRow)
		d1.AddKeyValue(oldMsg.Key, oldMsg.Value)
		oldEvent := d1.NextDMLMessage().ToDMLEvent()
		t.Cleanup(oldEvent.PostFlush)
		require.Len(t, oldEvent.TableInfo.GetColumns(), 1)
		require.Equal(t, "id", oldEvent.TableInfo.GetColumns()[0].Name.O)
		require.Equal(t, 1, oldEvent.Rows.NumCols())
		require.Equal(t, int64(1), oldEvent.Rows.GetRow(0).GetInt64(0))

		newMsg2 := encodeInsert(newTableInfo, 1026, newRow)
		d2.AddKeyValue(newMsg2.Key, newMsg2.Value)
		newEvent2 := d2.NextDMLMessage().ToDMLEvent()
		t.Cleanup(newEvent2.PostFlush)
		require.Same(t, newEvent1.TableInfo, newEvent2.TableInfo)
	})
}

func TestAvroEnvelope(t *testing.T) {
	t.Parallel()
	avroCodec, err := GenCodec(`
       {
         "type": "record",
         "name": "testdb.avroenvelope",
         "fields" : [
           {"name": "id", "type": "int", "default": 0}
         ]
       }`)

	require.NoError(t, err)

	testNativeData := make(map[string]any)
	testNativeData["id"] = 7

	bin, err := avroCodec.BinaryFromNative(nil, testNativeData)
	require.NoError(t, err)

	// test confluent schema message
	header, err := schemamanager.BuildConfluentWireHeader(8)
	require.NoError(t, err)
	res := avroEncodeResult{
		data:   bin,
		header: header,
	}

	evlp, err := res.toEnvelope()
	require.NoError(t, err)
	require.Equal(t, header, evlp[0:5])

	parsed, _, err := avroCodec.NativeFromBinary(evlp[5:])
	require.NoError(t, err)
	require.NotNil(t, parsed)

	id, exists := parsed.(map[string]any)["id"]
	require.True(t, exists)
	require.Equal(t, int32(7), id)

	// test glue schema message
	uuidGenerator := uuid.NewGenerator()
	uuidS := uuidGenerator.NewString()
	header, err = schemamanager.BuildGlueWireHeader(uuidS)
	require.NoError(t, err)
	res = avroEncodeResult{
		data:   bin,
		header: header,
	}
	evlp, err = res.toEnvelope()
	require.NoError(t, err)
	require.Equal(t, header, evlp[0:18])

	parsed, _, err = avroCodec.NativeFromBinary(evlp[18:])
	require.NoError(t, err)
	require.NotNil(t, parsed)
	id, exists = parsed.(map[string]any)["id"]
	require.True(t, exists)
	require.Equal(t, int32(7), id)
}

func TestStringNull(t *testing.T) {
	_, err := goavro.NewCodecWithOptions(`{
		"type": "record",
		"name": "test",
		"fields":
		  [
			{
			 "type": [
				 "string",
				 "null"
			 ],
			 "default": "null",
			 "name": "field"
			}
		   ]
	  }`, &goavro.CodecOption{EnableStringNull: true})
	require.Error(t, err)
	_, err = goavro.NewCodecWithOptions(`{
		"type": "record",
		"name": "test",
		"fields":
		  [
			{
			 "type": [
				 "string",
				 "null"
			 ],
			 "default": "null",
			 "name": "field"
			}
		   ]
	  }`, &goavro.CodecOption{EnableStringNull: false})
	require.NoError(t, err)
}
