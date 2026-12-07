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

// Package ddl holds DDL identity shared by the decode group and the writer.
package ddl

import (
	"github.com/pingcap/ticdc/pkg/common/event"
)

// Key identifies one DDL independently of the connection that delivered it.
// Split DDLs can share a timestamp and table, so Query is part of the identity.
type Key struct {
	CommitTs uint64
	Schema   string
	Table    string
	Query    string
}

// KeyOf returns the replay identity of a DDL event.
func KeyOf(ddl *event.DDLEvent) Key {
	return Key{
		CommitTs: ddl.GetCommitTs(),
		Schema:   ddl.SchemaName,
		Table:    ddl.TableName,
		Query:    ddl.Query,
	}
}
