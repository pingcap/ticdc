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

package mysql

import (
	"encoding/binary"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestGenKeyListUsesSchemaIndexWithVirtualGeneratedColumn(t *testing.T) {
	t.Parallel()

	idFieldType := types.NewFieldType(mysql.TypeLong)
	idFieldType.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)

	tableInfo := common.WrapTableInfo("test", &timodel.TableInfo{
		ID:         100,
		Name:       ast.NewCIStr("t"),
		PKIsHandle: true,
		Columns: []*timodel.ColumnInfo{
			{
				ID:        1,
				Offset:    0,
				Name:      ast.NewCIStr("a"),
				State:     timodel.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeLong),
			},
			{
				ID:                  2,
				Offset:              1,
				Name:                ast.NewCIStr("v"),
				State:               timodel.StatePublic,
				GeneratedExprString: "a + 1",
				FieldType:           *types.NewFieldType(mysql.TypeLong),
			},
			{
				ID:        3,
				Offset:    2,
				Name:      ast.NewCIStr("b"),
				State:     timodel.StatePublic,
				FieldType: *types.NewFieldType(mysql.TypeLong),
			},
			{
				ID:        4,
				Offset:    3,
				Name:      ast.NewCIStr("id"),
				State:     timodel.StatePublic,
				FieldType: *idFieldType,
			},
		},
	})
	require.NotNil(t, tableInfo)

	chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1)
	chk.AppendInt64(0, 1)
	chk.AppendNull(1)
	chk.AppendNull(2) // b = NULL
	chk.AppendInt64(3, 1)

	row := chk.GetRow(0)
	key, ok := appendKeyList(nil, &row, tableInfo)
	require.True(t, ok)
	require.Equal(t, []byte{1, '1'}, key)
}

func TestAppendKeyList(t *testing.T) {
	t.Parallel()

	signedFT := types.NewFieldType(mysql.TypeLonglong)
	signedFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	unsignedFT := types.NewFieldType(mysql.TypeLonglong)
	unsignedFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag | mysql.UnsignedFlag)
	ciStrFT := types.NewFieldType(mysql.TypeVarchar)
	ciStrFT.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	ciStrFT.SetCharset("utf8mb4")
	ciStrFT.SetCollate("utf8mb4_general_ci")

	tableInfo := common.WrapTableInfo("test", &timodel.TableInfo{
		ID:             200,
		Name:           ast.NewCIStr("comp_pk"),
		IsCommonHandle: true,
		Columns: []*timodel.ColumnInfo{
			{ID: 1, Offset: 0, Name: ast.NewCIStr("s64"), State: timodel.StatePublic, FieldType: *signedFT},
			{ID: 2, Offset: 1, Name: ast.NewCIStr("u64"), State: timodel.StatePublic, FieldType: *unsignedFT},
			{ID: 3, Offset: 2, Name: ast.NewCIStr("kci"), State: timodel.StatePublic, FieldType: *ciStrFT},
		},
		Indices: []*timodel.IndexInfo{{
			ID:      1,
			Name:    ast.NewCIStr("PRIMARY"),
			Primary: true,
			Unique:  true,
			State:   timodel.StatePublic,
			Columns: []*timodel.IndexColumn{
				{Name: ast.NewCIStr("s64"), Offset: 0, Length: types.UnspecifiedLength},
				{Name: ast.NewCIStr("u64"), Offset: 1, Length: types.UnspecifiedLength},
				{Name: ast.NewCIStr("kci"), Offset: 2, Length: types.UnspecifiedLength},
			},
		}},
	})

	const bigU64 = (uint64(1) << 63) + 424242
	chk := chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 2)
	chk.AppendInt64(0, -123456789)
	chk.AppendUint64(1, bigU64)
	chk.AppendString(2, "AbCd")

	chk.AppendInt64(0, 1)
	chk.AppendUint64(1, 2)
	chk.AppendNull(2)

	row0 := chk.GetRow(0)
	var expectedKey []byte
	for _, tok := range []string{"-123456789", "9223372036855200050", "abcd"} {
		expectedKey = binary.AppendUvarint(expectedKey, uint64(len(tok)))
		expectedKey = append(expectedKey, tok...)
	}

	var scratch [128]byte
	keyBytes, ok := appendKeyList(scratch[:0], &row0, tableInfo)
	require.True(t, ok)
	require.Equal(t, expectedKey, keyBytes)

	gotHash, gotKey := genKeyAndHash(nil, &row0, tableInfo)
	require.NotZero(t, gotHash)
	require.Equal(t, expectedKey, gotKey)

	row1 := chk.GetRow(1)
	prefixed := append(scratch[:0], "pre"...)
	nullKey, ok := appendKeyList(prefixed, &row1, tableInfo)
	require.False(t, ok)
	require.Equal(t, []byte("pre"), nullKey)
}
