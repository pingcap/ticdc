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

package mysql

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"strings"

	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"go.uber.org/zap"
)

func compareKeys(firstKey, secondKey []byte) bool {
	return bytes.Equal(firstKey, secondKey)
}

func fnv32aBytes(b []byte) uint64 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for _, c := range b {
		h ^= uint32(c)
		h *= prime32
	}
	return uint64(h)
}

func genKeyAndHash(row *chunk.Row, tableInfo *common.TableInfo) (uint64, []byte) {
	key := genKeyList(row, tableInfo)
	if len(key) == 0 {
		log.Panic("the table has no primary key or not-null unique key", zap.Any("tableInfo", tableInfo))
	}

	return fnv32aBytes(key), key
}

func genKeyList(row *chunk.Row, tableInfo *common.TableInfo) []byte {
	key, ok := appendKeyList(nil, row, tableInfo)
	if !ok {
		return nil
	}
	return key
}

func appendKeyList(dst []byte, row *chunk.Row, tableInfo *common.TableInfo) ([]byte, bool) {
	start := len(dst)
	keyColumns := tableInfo.GetOrderedHandleKeyColumnIDs()
	if len(keyColumns) == 0 {
		return dst[:start], false
	}
	cols := tableInfo.GetColumns()
	var numBuf [32]byte
	for _, colID := range keyColumns {
		// chunk.Row is laid out in schema column order (TableInfo.GetColumns()).
		// RowColumnsOffset is based on CDC-visible columns and may skip virtual generated columns,
		// which would cause extracting a different column value and break row identity.
		// Thus, we should not use RowColumnsOffset here.
		schemaIdx := tableInfo.MustGetColumnOffsetByID(colID)
		info := cols[schemaIdx]
		if info == nil || info.ID != colID || row.IsNull(schemaIdx) {
			return dst[:start], false
		}

		switch info.GetType() {
		case mysql.TypeTiny, mysql.TypeShort, mysql.TypeInt24, mysql.TypeLong, mysql.TypeLonglong:
			var num []byte
			if mysql.HasUnsignedFlag(info.GetFlag()) {
				num = strconv.AppendUint(numBuf[:0], row.GetUint64(schemaIdx), 10)
			} else {
				num = strconv.AppendInt(numBuf[:0], row.GetInt64(schemaIdx), 10)
			}
			dst = binary.AppendUvarint(dst, uint64(len(num)))
			dst = append(dst, num...)
		default:
			value := common.ExtractColVal(row, info, schemaIdx)
			// if a column value is null, we can ignore this index
			if value == nil {
				return dst[:start], false
			}

			val := common.ColumnValueString(value)
			if columnNeeds2LowerCase(info.GetType(), info.GetCollate()) {
				val = strings.ToLower(val)
			}

			// Length-prefix each value so embedded NUL bytes cannot obscure column boundaries.
			dst = binary.AppendUvarint(dst, uint64(len(val)))
			dst = append(dst, val...)
		}
	}
	return dst, true
}

func columnNeeds2LowerCase(mysqlType byte, collation string) bool {
	switch mysqlType {
	case mysql.TypeVarchar, mysql.TypeString, mysql.TypeVarString, mysql.TypeTinyBlob,
		mysql.TypeMediumBlob, mysql.TypeBlob, mysql.TypeLongBlob:
		return collationNeeds2LowerCase(collation)
	}
	return false
}

func collationNeeds2LowerCase(collation string) bool {
	return strings.HasSuffix(collation, "_ci")
}
