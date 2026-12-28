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

package simple

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"testing"
	"time"

	commonType "github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestChecksumTimestampLocations(t *testing.T) {
	helper := commonEvent.NewEventTestHelperWithTimeZone(t, time.UTC)
	defer helper.Close()
	ddl := helper.DDL2Event(`create table test.checksum_locations (
		id int primary key, ts timestamp(6), ts2 timestamp(6), nullable_ts timestamp null)`)
	const (
		utc      = "2020-02-19 18:20:20.123456"
		shanghai = "2020-02-20 02:20:20.123456"
	)
	current := map[string]any{
		"id":          int64(1),
		"ts":          map[string]any{"value": shanghai, "location": "Asia/Shanghai"},
		"ts2":         map[string]any{"value": utc, "location": "UTC"},
		"nullable_ts": nil,
	}
	previous := map[string]any{
		"id":          int64(1),
		"ts":          map[string]any{"value": utc, "location": "UTC"},
		"ts2":         map[string]any{"value": shanghai, "location": "Asia/Shanghai"},
		"nullable_ts": nil,
	}
	// Both images represent the same instants, with different locations per
	// column and per image. NULL contributes no bytes to the checksum.
	data := binary.LittleEndian.AppendUint64(nil, 1)
	for range 2 {
		data = binary.LittleEndian.AppendUint32(data, uint32(len(utc)))
		data = append(data, utc...)
	}
	expected := crc32.ChecksumIEEE(data)
	for _, eventType := range []MessageType{DMLTypeInsert, DMLTypeUpdate, DMLTypeDelete} {
		t.Run(string(eventType), func(t *testing.T) {
			msg := &message{Type: eventType, Checksum: &checksum{}}
			if eventType != DMLTypeDelete {
				msg.Data = current
				msg.Checksum.Current = expected
			}
			if eventType != DMLTypeInsert {
				msg.Old = previous
				msg.Checksum.Previous = expected
			}
			event := buildDMLEvent(msg, ddl.TableInfo, true, nil)
			require.NotNil(t, event)
			t.Cleanup(event.PostFlush)
			row, ok := event.GetNextRow()
			require.True(t, ok)
			if msg.Data != nil {
				require.Equal(t, expected, row.Checksum.Current)
				require.Equal(t, shanghai, row.Row.GetTime(1).String())
				require.Equal(t, utc, row.Row.GetTime(2).String())
				require.True(t, row.Row.IsNull(3))
			}
			if msg.Old != nil {
				require.Equal(t, expected, row.Checksum.Previous)
				require.Equal(t, utc, row.PreRow.GetTime(1).String())
				require.Equal(t, shanghai, row.PreRow.GetTime(2).String())
				require.True(t, row.PreRow.IsNull(3))
			}
		})
	}
}

func TestChecksumFailureStopsDecode(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()
	ddl := helper.DDL2Event("create table test.checksum_failure (id int primary key)")
	expected := crc32.ChecksumIEEE(binary.LittleEndian.AppendUint64(nil, 1))
	for name, value := range map[string]checksum{
		"current mismatch":  {Current: expected + 1, Previous: expected},
		"previous mismatch": {Current: expected, Previous: expected + 1},
		"corrupted flag":    {Current: expected, Previous: expected, Corrupted: true},
	} {
		t.Run(name, func(t *testing.T) {
			msg := &message{
				Schema: "test", Table: "checksum_failure", CommitTs: 100,
				Type: DMLTypeUpdate, Data: map[string]any{"id": int64(1)},
				Old: map[string]any{"id": int64(1)}, Checksum: &value,
			}
			decoder := &Decoder{config: common.NewConfig(config.ProtocolSimple), memo: common.NewTableInfoProvider()}
			decoder.config.EnableRowChecksum = true
			require.PanicsWithValue(t, "consumer detect checksum corrupted", func() {
				decoder.assembleDMLEvent(msg, ddl.TableInfo)
			})
		})
	}
}

func TestCachedDMLReturnsMessage(t *testing.T) {
	const (
		schema          = "test"
		table           = "t"
		logicalTableID  = int64(1)
		physicalTableID = int64(2)
		schemaVersion   = uint64(100)
		commitTs        = uint64(90)
	)

	decoder := &Decoder{
		config: common.NewConfig(config.ProtocolSimple),
		memo:   common.NewTableInfoProvider(),
	}
	decoder.msg = &message{
		Version:       defaultVersion,
		Schema:        schema,
		Table:         table,
		TableID:       physicalTableID,
		Type:          DMLTypeInsert,
		CommitTs:      commitTs,
		SchemaVersion: schemaVersion,
		Data:          map[string]any{"id": int64(1)},
	}

	pending := decoder.TakePendingDML()
	require.NotNil(t, pending)

	decoder.msg = &message{
		Version:  defaultVersion,
		Type:     DDLTypeCreate,
		CommitTs: schemaVersion,
		TableSchema: &TableSchema{
			Schema:  schema,
			Table:   table,
			TableID: logicalTableID,
			Version: schemaVersion,
			Columns: []*columnSchema{
				{
					Name: "id",
					DataType: dataType{
						MySQLType: "bigint",
						Charset:   "binary",
						Collate:   "binary",
						Length:    20,
					},
				},
			},
		},
	}
	ddl := decoder.NextDDLEvent()
	require.NotNil(t, ddl)

	tableInfo := decoder.memo.Read(pending.Schema, pending.Table, pending.SchemaVersion)
	require.NotNil(t, tableInfo)
	expectedTableID := decoder.memo.AllocateTableID(schema, table)
	dmlEvent := decoder.DecodeDMLWithInfo(pending, tableInfo)
	require.Equal(t, expectedTableID, dmlEvent.PhysicalTableID)
	require.Equal(t, schema, dmlEvent.TableInfo.GetSchemaName())
	require.Equal(t, table, dmlEvent.TableInfo.GetTableName())
	require.Equal(t, commitTs, dmlEvent.CommitTs)
	require.Equal(t, []commonType.RowType{commonType.RowTypeInsert}, dmlEvent.RowTypes)
	require.Equal(t, []int64{expectedTableID}, decoder.memo.GetBlockedTables(schema, table))

	require.Equal(t, expectedTableID, dmlEvent.GetTableID())
	require.Equal(t, schema, dmlEvent.TableInfo.GetSchemaName())
	require.Equal(t, table, dmlEvent.TableInfo.GetTableName())
}

// TestDecodedTableInfoLocatesRowByPrimaryKey checks the table info this decoder
// rebuilds from a table schema: a composite primary key must stay the handle key,
// with the real column offsets, because that is what the MySQL sink locates rows
// by.
func TestDecodedTableInfoLocatesRowByPrimaryKey(t *testing.T) {
	schema := &TableSchema{
		Schema: "test",
		Table:  "t",
		Columns: []*columnSchema{
			{Name: "a", DataType: dataType{MySQLType: "INT"}},
			{Name: "b", DataType: dataType{MySQLType: "INT"}},
			{Name: "c", DataType: dataType{MySQLType: "VARCHAR"}},
		},
		Indexes: []*IndexSchema{
			{Name: "PRIMARY", Unique: true, Primary: true, Columns: []string{"a", "b"}},
			{Name: "c_unique", Unique: true, Columns: []string{"c"}},
			{Name: "b_idx", Columns: []string{"b"}},
		},
	}

	tableInfo := (&Decoder{}).newTableInfo(schema)
	common.RequireRowLocatorByPrimaryKey(t, tableInfo, "a", "b")
	require.Len(t, tableInfo.GetIndices(), 3)
	indexIDs := make(map[int64]struct{})
	for _, index := range tableInfo.GetIndices() {
		require.NotContains(t, indexIDs, index.ID)
		indexIDs[index.ID] = struct{}{}
	}
}

func TestPrefixIndexColumnLengthsRoundTrip(t *testing.T) {
	helper := commonEvent.NewEventTestHelper(t)
	defer helper.Close()

	ddl := helper.DDL2Event(`CREATE TABLE test.prefix_uk (
		id INT PRIMARY KEY,
		a INT NOT NULL,
		v VARCHAR(32) NOT NULL,
		UNIQUE KEY uk_v (v(4)),
		UNIQUE KEY uk_av (a, v(6))
	)`)

	schema := newTableSchema(ddl.TableInfo)
	gotSchemaLengths := make(map[string][]int, len(schema.Indexes))
	for _, idx := range schema.Indexes {
		gotSchemaLengths[idx.Name] = idx.ColumnLengths
	}
	require.Nil(t, gotSchemaLengths["primary"])
	require.Equal(t, []int{4}, gotSchemaLengths["uk_v"])
	require.Equal(t, []int{types.UnspecifiedLength, 6}, gotSchemaLengths["uk_av"])

	for _, format := range []common.EncodingFormatType{
		common.EncodingFormatJSON,
		common.EncodingFormatAvro,
	} {
		t.Run(string(format), func(t *testing.T) {
			cfg := common.NewConfig(config.ProtocolSimple)
			cfg.EncodingFormat = format
			enc, err := NewEncoder(cfg, nil)
			require.NoError(t, err)
			dec, err := NewDecoder(context.Background(), cfg, nil, nil)
			require.NoError(t, err)

			for _, isBootstrap := range []bool{false, true} {
				event := *ddl
				event.IsBootstrap = isBootstrap
				msg, err := enc.EncodeDDLEvent(&event)
				require.NoError(t, err)

				dec.AddKeyValue(msg.Key, msg.Value)
				msgType, hasNext := dec.HasNext()
				require.True(t, hasNext)
				require.Equal(t, common.MessageTypeDDL, msgType)

				decoded := dec.NextDDLEvent()
				require.NotNil(t, decoded)
				gotLengths := make(map[string][]int, len(decoded.TableInfo.GetIndices()))
				for _, idx := range decoded.TableInfo.GetIndices() {
					lengths := make([]int, len(idx.Columns))
					for i, col := range idx.Columns {
						lengths[i] = col.Length
					}
					gotLengths[idx.Name.L] = lengths
				}
				require.Equal(t, []int{types.UnspecifiedLength}, gotLengths["primary"])
				require.Equal(t, []int{4}, gotLengths["uk_v"])
				require.Equal(t, []int{types.UnspecifiedLength, 6}, gotLengths["uk_av"])
			}
		})
	}
}
