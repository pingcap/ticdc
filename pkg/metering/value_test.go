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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package metering

import (
	"testing"

	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestMeasureColumnV1(t *testing.T) {
	jsonValue, err := types.ParseBinaryJSONFromString(`{"a":1}`)
	require.NoError(t, err)
	vector, err := types.ParseVectorFloat32("[1,2,3]")
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		tp    byte
		value any
		bytes uint64
	}{
		{"tiny", mysql.TypeTiny, int64(127), 1},
		{"short", mysql.TypeShort, int64(-32768), 2},
		{"medium", mysql.TypeInt24, int64(0), 3},
		{"int", mysql.TypeLong, int64(0), 4},
		{"bigint", mysql.TypeLonglong, ^uint64(0), 8},
		{"float", mysql.TypeFloat, float32(1), 4},
		{"double", mysql.TypeDouble, float64(1), 8},
		{"date", mysql.TypeDate, types.ZeroDate, 4},
		{"new date", mysql.TypeNewDate, types.ZeroDate, 4},
		{"datetime", mysql.TypeDatetime, types.ZeroDatetime, 8},
		{"timestamp", mysql.TypeTimestamp, types.ZeroTimestamp, 8},
		{"time", mysql.TypeDuration, types.Duration{}, 8},
		{"year", mysql.TypeYear, int64(2026), 2},
		{"char spaces", mysql.TypeString, "a  ", 3},
		{"varchar utf8", mysql.TypeVarchar, "你好", 6},
		{"varstring", mysql.TypeVarString, "abc", 3},
		{"tinyblob empty", mysql.TypeTinyBlob, []byte{}, 0},
		{"blob trailing zero", mysql.TypeBlob, []byte{65, 0, 0, 0}, 4},
		{"mediumblob", mysql.TypeMediumBlob, []byte{1}, 1},
		{"longblob", mysql.TypeLongBlob, []byte{1, 2}, 2},
		{"bit zero", mysql.TypeBit, []byte{0, 0}, 1},
		{"bit leading zero", mysql.TypeBit, []byte{0, 1}, 1},
		{"bit two bytes", mysql.TypeBit, []byte{0, 1, 0}, 2},
		{"enum", mysql.TypeEnum, types.Enum{Name: "large", Value: 2}, 5},
		{"set", mysql.TypeSet, types.Set{Name: "a,ccc", Value: 5}, 5},
		{"empty enum", mysql.TypeEnum, types.Enum{}, 0},
		{"empty set", mysql.TypeSet, types.Set{}, 0},
		// The expected JSON size is fixed by rule v1, not computed by the
		// dependency API in the assertion. A dependency format change must fail.
		// Object header 8 + key entry 6 + value entry 5 + key 1 + int64 8.
		{"json object", mysql.TypeJSON, jsonValue, 28},
		{"vector", mysql.TypeTiDBVectorFloat32, vector, 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			colTP := tc.tp
			if colTP == mysql.TypeNewDate {
				colTP = mysql.TypeDate
			}
			chk := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(colTP)}, 2)
			chk.AppendRow(chunk.MutRowFromValues(tc.value).ToRow())
			chk.AppendNull(0)
			col := chk.Column(0)
			require.Equal(t, tc.bytes, MeasureColumnV1(col, 0, 1, tc.tp))
			require.Equal(t, uint64(1), MeasureColumnV1(col, 1, 2, tc.tp))
			require.Equal(t, tc.bytes+1, MeasureColumnV1(col, 0, 2, tc.tp))
		})
	}
	for _, fallbackTC := range []struct {
		name  string
		colTP byte
		value any
		bytes uint64
	}{
		{"geometry fixed fallback", mysql.TypeLonglong, int64(1), 8},
		{"geometry varlen fallback", mysql.TypeBlob, []byte{1, 2, 3}, 3},
		{"geometry null fallback", mysql.TypeGeometry, nil, 1},
	} {
		t.Run(fallbackTC.name, func(t *testing.T) {
			chk := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(fallbackTC.colTP)}, 1)
			switch fallbackTC.value {
			case nil:
				chk.AppendNull(0)
			default:
				chk.AppendRow(chunk.MutRowFromValues(fallbackTC.value).ToRow())
			}
			col := chk.Column(0)
			require.Equal(t, fallbackTC.bytes, MeasureColumnV1(col, 0, 1, mysql.TypeGeometry))
			if _, ok := fallbackTC.value.([]byte); ok {
				require.Zero(t, testing.AllocsPerRun(10, func() {
					if MeasureColumnV1(col, 0, 1, mysql.TypeGeometry) != fallbackTC.bytes {
						panic("unexpected fallback result")
					}
				}))
			}
		})
	}
}

func TestMeasureDecimalV1(t *testing.T) {
	for _, tc := range []struct {
		value string
		bytes uint64
	}{
		{"0", 2},
		{"0.0000", 2},
		{"-0.0", 2},
		{"1.1", 3},
		{"1.1000", 3},
		{"01.100", 3},
		{"-1.1000", 3},
		{"12", 2},
		{"1.2", 3},
		{"0.001", 3},
		{"123456789", 5},
		{"1234567890", 6},
		{"99999999999999999999999999999999999999999999999999999999999999999", 30},
	} {
		t.Run(tc.value, func(t *testing.T) {
			decimal := new(types.MyDecimal)
			require.NoError(t, decimal.FromString([]byte(tc.value)))
			chk := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeNewDecimal)}, 1)
			chk.AppendMyDecimal(0, decimal)
			col := chk.Column(0)
			require.Equal(t, tc.bytes, MeasureColumnV1(col, 0, 1, mysql.TypeNewDecimal))
		})
	}
	decimal := new(types.MyDecimal)
	require.NoError(t, decimal.FromString([]byte("1234567890")))
	chk := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeNewDecimal)}, 1)
	chk.AppendMyDecimal(0, decimal)
	col := chk.Column(0)
	require.Zero(t, testing.AllocsPerRun(10, func() {
		if MeasureColumnV1(col, 0, 1, mysql.TypeNewDecimal) != 6 {
			panic("unexpected decimal size")
		}
	}))
}

func TestMeasureColumnV1Subranges(t *testing.T) {
	jsonValue, err := types.ParseBinaryJSONFromString(`{"a":1,"b":"xyz"}`)
	require.NoError(t, err)
	dec := new(types.MyDecimal)
	require.NoError(t, dec.FromString([]byte("12345.6789")))

	for _, tc := range []struct {
		name string
		tp   byte
		vals []any
	}{
		{"fixed nullable", mysql.TypeLong, []any{int64(1), nil, int64(2)}},
		{"varchar non-null", mysql.TypeVarchar, []any{"a", "hello", "你好", ""}},
		{"varchar nullable", mysql.TypeVarchar, []any{"a", nil, "world"}},
		{"decimal", mysql.TypeNewDecimal, []any{dec, nil, dec}},
		{"bit", mysql.TypeBit, []any{[]byte{0, 0}, []byte{0, 1, 2}, nil}},
		{"json", mysql.TypeJSON, []any{jsonValue, nil, jsonValue}},
		{"fallback geometry", mysql.TypeGeometry, []any{[]byte{1, 2, 3, 4}, nil, []byte{9, 8}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ft := types.NewFieldType(tc.tp)
			chk := chunk.NewChunkWithCapacity([]*types.FieldType{ft}, len(tc.vals))
			for _, v := range tc.vals {
				if v == nil {
					chk.AppendNull(0)
					continue
				}
				chk.AppendRow(chunk.MutRowFromValues(v).ToRow())
			}
			col := chk.Column(0)
			for start := 0; start <= len(tc.vals); start++ {
				for end := start; end <= len(tc.vals); end++ {
					var expected uint64
					for r := start; r < end; r++ {
						expected += MeasureColumnV1(col, r, r+1, tc.tp)
					}
					require.Equal(t, expected, MeasureColumnV1(col, start, end, tc.tp), "range [%d,%d)", start, end)
				}
			}
		})
	}
}

func BenchmarkMeasureColumnV1(b *testing.B) {
	const rows = 1000
	jsonValue, err := types.ParseBinaryJSONFromString(`{"a":1,"b":"xyz"}`)
	require.NoError(b, err)

	makeCol := func(tp byte, nullable bool, appendVal func(*chunk.Chunk, int)) *chunk.Column {
		chk := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(tp)}, rows)
		for r := range rows {
			if nullable && r%10 == 0 {
				chk.AppendNull(0)
				continue
			}
			appendVal(chk, r)
		}
		return chk.Column(0)
	}

	cases := []struct {
		name string
		tp   byte
		col  *chunk.Column
	}{
		{"fixed_nonnull", mysql.TypeLong, makeCol(mysql.TypeLong, false, func(c *chunk.Chunk, r int) { c.AppendInt64(0, int64(r)) })},
		{"fixed_nullable", mysql.TypeLong, makeCol(mysql.TypeLong, true, func(c *chunk.Chunk, r int) { c.AppendInt64(0, int64(r)) })},
		{"varchar_nonnull", mysql.TypeVarchar, makeCol(mysql.TypeVarchar, false, func(c *chunk.Chunk, _ int) { c.AppendString(0, "hello world") })},
		{"json_nonnull", mysql.TypeJSON, makeCol(mysql.TypeJSON, false, func(c *chunk.Chunk, _ int) { c.AppendJSON(0, jsonValue) })},
		{"enum_nonnull", mysql.TypeEnum, makeCol(mysql.TypeEnum, false, func(c *chunk.Chunk, _ int) { c.AppendEnum(0, types.Enum{Name: "large", Value: 2}) })},
	}

	for _, tc := range cases {
		b.Run(tc.name+"/shared_chunk_1row_slices", func(b *testing.B) {
			var sink uint64
			for b.Loop() {
				for r := range rows {
					sink += MeasureColumnV1(tc.col, r, r+1, tc.tp)
				}
			}
			_ = sink
		})
	}
}
