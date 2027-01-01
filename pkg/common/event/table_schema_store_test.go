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

package event

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	"github.com/stretchr/testify/require"
)

func TestTableNamesAcrossDropAndRecreate(t *testing.T) {
	name := SchemaTableName{SchemaName: "shop", TableName: "orders"}
	store := NewTableSchemaStore(nil, common.KafkaSinkType)
	add := &TableNameChange{AddName: []SchemaTableName{name}}
	drop := &TableNameChange{DropName: []SchemaTableName{name}}
	store.AddEvent(&DDLEvent{FinishedTs: 10, TableNameChange: add})
	require.Equal(t, []*SchemaTableName{&name}, store.GetAllTableNames(10))

	// Both transitions are pending when the next checkpoint arrives.
	store.AddEvent(&DDLEvent{FinishedTs: 30, TableNameChange: add})
	store.AddEvent(&DDLEvent{FinishedTs: 20, TableNameChange: drop})
	store.AddEvent(&DDLEvent{FinishedTs: 40, TableNameChange: drop})
	store.GetAllTableNames(30)
	require.Equal(t, []*SchemaTableName{&name}, store.GetAllTableNames(31))
	require.Equal(t, []*SchemaTableName{&name}, store.GetAllTableNames(40))
	require.Empty(t, store.GetAllTableNames(40))
}
