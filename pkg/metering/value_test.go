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
			if fallbackTC.value == nil {
				chk.AppendNull(0)
			} else {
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
			require.Zero(t, testing.AllocsPerRun(10, func() {
				if MeasureColumnV1(col, 0, 1, mysql.TypeNewDecimal) != tc.bytes {
					panic("unexpected decimal size")
				}
			}))
		})
	}
}

func TestMeasureColumnV1Subranges(t *testing.T) {
	jsonValue, err := types.ParseBinaryJSONFromString(`{"a":1,"b":"xyz"}`)
	require.NoError(t, err)
	vector, err := types.ParseVectorFloat32("[1,2,3]")
	require.NoError(t, err)
	dec := new(types.MyDecimal)
	require.NoError(t, dec.FromString([]byte("12345.6789")))

	for _, tc := range []struct {
		name string
		tp   byte
		vals []any
	}{
		{"tiny", mysql.TypeTiny, []any{int64(1), nil, int64(-5), int64(0)}},
		{"short", mysql.TypeShort, []any{int64(1), int64(2), int64(3)}},
		{"medium", mysql.TypeInt24, []any{int64(7), nil, int64(9)}},
		{"long", mysql.TypeLong, []any{int64(1), int64(2), nil}},
		{"bigint", mysql.TypeLonglong, []any{int64(1), int64(2), int64(3)}},
		{"float", mysql.TypeFloat, []any{float32(1.5), nil, float32(2.5)}},
		{"double", mysql.TypeDouble, []any{float64(1.5), float64(2.5), nil}},
		{"date", mysql.TypeDate, []any{types.ZeroDate, nil, types.ZeroDate}},
		{"datetime", mysql.TypeDatetime, []any{types.ZeroDatetime, nil}},
		{"timestamp", mysql.TypeTimestamp, []any{types.ZeroTimestamp, types.ZeroTimestamp}},
		{"duration", mysql.TypeDuration, []any{types.Duration{}, nil}},
		{"year", mysql.TypeYear, []any{int64(2026), nil}},
		{"varchar non-null", mysql.TypeVarchar, []any{"a", "hello", "你好", ""}},
		{"varchar nullable", mysql.TypeVarchar, []any{"a", nil, "world"}},
		{"blob", mysql.TypeBlob, []any{[]byte{1, 2, 0}, nil, []byte{}}},
		{"json", mysql.TypeJSON, []any{jsonValue, nil, jsonValue}},
		{"decimal", mysql.TypeNewDecimal, []any{dec, nil, dec}},
		{"bit", mysql.TypeBit, []any{[]byte{0, 0}, []byte{0, 1, 2}, nil}},
		{"enum", mysql.TypeEnum, []any{types.Enum{Name: "a", Value: 1}, nil, types.Enum{}}},
		{"set", mysql.TypeSet, []any{types.Set{Name: "a,b", Value: 3}, nil, types.Set{}}},
		{"vector", mysql.TypeTiDBVectorFloat32, []any{vector, nil, vector}},
		{"fallback geometry", mysql.TypeGeometry, []any{[]byte{1, 2, 3, 4}, nil, []byte{9, 8}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ft := types.NewFieldType(tc.tp)
			chk := chunk.NewChunkWithCapacity([]*types.FieldType{ft}, len(tc.vals))
			for _, v := range tc.vals {
				if v == nil {
					chk.AppendNull(0)
				} else {
					chk.AppendRow(chunk.MutRowFromValues(v).ToRow())
				}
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
