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
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

// fixedValueWidthV1 returns the fixed canonical byte width for scalar SQL types,
// or 0 for variable-width types.
func fixedValueWidthV1(typeCode byte) uint64 {
	switch typeCode {
	case mysql.TypeTiny:
		return 1
	case mysql.TypeShort, mysql.TypeYear:
		return 2
	case mysql.TypeInt24:
		return 3
	case mysql.TypeLong, mysql.TypeFloat, mysql.TypeDate, mysql.TypeNewDate:
		return 4
	case mysql.TypeLonglong, mysql.TypeDouble, mysql.TypeDuration, mysql.TypeDatetime, mysql.TypeTimestamp:
		return 8
	default:
		return 0
	}
}

// MeasureColumnV1 returns the canonical byte count across rows [start, end) of col.
func MeasureColumnV1(col *chunk.Column, start, end int, typeCode byte) uint64 {
	if col == nil || start >= end {
		return 0
	}
	if width := fixedValueWidthV1(typeCode); width > 0 {
		if width == 1 || !col.HasNull() {
			return uint64(end-start) * width
		}
		var total uint64
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
			} else {
				total += width
			}
		}
		return total
	}

	var total uint64
	switch typeCode {
	case mysql.TypeString, mysql.TypeVarString, mysql.TypeVarchar,
		mysql.TypeTinyBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob, mysql.TypeBlob:
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
			} else {
				total += uint64(len(col.GetBytes(r)))
			}
		}
	case mysql.TypeJSON:
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
			} else {
				total += uint64(len(col.GetJSON(r).Value))
			}
		}
	case mysql.TypeNewDecimal:
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
				continue
			}
			size, err := col.GetDecimal(r).HashKeySize()
			if err == nil {
				total += uint64(size)
			}
		}
	case mysql.TypeBit:
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
				continue
			}
			value := col.GetBytes(r)
			for len(value) > 1 && value[0] == 0 {
				value = value[1:]
			}
			total += uint64(max(1, len(value)))
		}
	case mysql.TypeEnum:
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
			} else {
				total += uint64(len(col.GetEnum(r).Name))
			}
		}
	case mysql.TypeSet:
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
			} else {
				total += uint64(len(col.GetSet(r).Name))
			}
		}
	case mysql.TypeTiDBVectorFloat32:
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
			} else {
				total += 4 * uint64(col.GetVectorFloat32(r).Len())
			}
		}
	default:
		for r := start; r < end; r++ {
			if col.IsNull(r) {
				total++
			} else {
				total += uint64(max(0, col.GetRawLength(r)))
			}
		}
	}
	return total
}
