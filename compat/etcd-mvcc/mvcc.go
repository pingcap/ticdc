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

// Package mvcc keeps the old import path used by TiDB's stream helper tests.
package mvcc

import "go.etcd.io/etcd/server/v3/storage/mvcc"

// RangeOptions moved to the storage package in etcd 3.6.
type RangeOptions = mvcc.RangeOptions
