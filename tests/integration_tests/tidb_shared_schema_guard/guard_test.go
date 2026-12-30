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

//go:build integration

package guard

import (
	"debug/dwarf"
	"debug/elf"
	"debug/macho"
	"os"
	"runtime"
	"slices"
	"testing"
)

// Review new fields for their impact on hashTableInfo and sameColumnsAndIndices
// before updating the list. The binary reflects the kernel's actual build tags.
func TestTiDBTableInfoSharedSchemaGuard(t *testing.T) {
	const (
		model = "github.com/pingcap/tidb/pkg/meta/model."
		types = "github.com/pingcap/tidb/pkg/parser/types."
	)
	expected := map[string][]string{
		model + "TableInfo": {
			"ID", "Name", "Charset", "Collate", "Columns", "Indices", "Constraints", "ForeignKeys", "State",
			"PKIsHandle", "IsCommonHandle", "CommonHandleVersion",
			"Comment", "AutoIncID", "AutoIncIDExtra", "AutoIDCache", "AutoRandID",
			"MaxColumnID", "MaxIndexID", "MaxForeignKeyID", "MaxConstraintID", "UpdateTS", "AutoIDSchemaID",
			"ShardRowIDBits", "MaxShardRowIDBits", "AutoRandomBits", "AutoRandomRangeBits", "PreSplitRegions", "TableSplitPolicy",
			"Partition", "Compression", "View", "Sequence", "Lock", "Version", "TiFlashReplica", "IsColumnar",
			"TempTableType", "TableCacheStatusType", "PlacementPolicyRef", "StatsOptions",
			"ExchangePartitionInfo", "TTLInfo", "IsActiveActive", "SoftdeleteInfo", "Affinity",
			"Revision", "DBID",
			// Materialized-view metadata is table-level and does not affect the shared column schema.
			"MaterializedViewBase", "MaterializedView", "MaterializedViewShadow", "MaterializedViewLog",
			// These table-level storage settings do not affect the shared column schema.
			"EngineAttribute", "StorageClassTier", "StorageClassTransitions", "Mode",
		},
		model + "ColumnInfo": {
			"ID", "Name", "Offset", "OriginDefaultValue", "OriginDefaultValueBit", "DefaultValue", "DefaultValueBit",
			"DefaultIsExpr", "GeneratedExprString", "GeneratedStored", "Dependences", "FieldType", "ChangingFieldType",
			"State", "Comment", "Hidden", "ChangeStateInfo", "Version", "HasSRID", "SRID",
		},
		model + "IndexInfo": {
			"ID", "Name", "Table", "Columns", "State", "BackfillState", "Comment", "Tp", "Unique", "Primary",
			"Invisible", "Global", "MVIndex", "VectorInfo", "InvertedInfo", "FullTextInfo",
			"ConditionExprString", "AffectColumn", "RegionSplitPolicy", "GlobalIndexVersion",
		},
		model + "IndexColumn": {"Name", "Offset", "Length", "UseChangingType"},
		types + "FieldType": {
			"tp", "flag", "flen", "decimal", "charset", "collate", "elems", "elemsIsBinaryLit", "array", "subtype",
		},
	}

	binary := os.Getenv("TIDB_BINARY")
	if binary == "" {
		t.Fatal("TIDB_BINARY is unset. Run make integration_test_mysql CASE=tidb_shared_schema_guard from the repository root.")
	}
	data := readDWARF(t, binary)
	reader := data.Reader()
	for len(expected) > 0 {
		entry, err := reader.Next()
		if err != nil {
			t.Fatalf("read TiDB DWARF entry: %v", err)
		}
		if entry == nil {
			break
		}
		if entry.Tag == dwarf.TagCompileUnit {
			continue
		}
		if entry.Tag != dwarf.TagStructType {
			reader.SkipChildren()
			continue
		}
		name, _ := entry.Val(dwarf.AttrName).(string)
		fields, ok := expected[name]
		if !ok || !entry.Children {
			reader.SkipChildren()
			continue
		}
		actual := readFields(t, reader)
		missing := difference(fields, actual)
		extra := difference(actual, fields)
		if len(missing) != 0 || len(extra) != 0 {
			t.Errorf("%s changed: missing=%v extra=%v\n"+
				"Before updating the guard, check whether sameColumnsAndIndices should compare new fields "+
				"and whether hashTableInfo needs to change in pkg/common/table_info_helper.go.",
				name, missing, extra)
		}
		delete(expected, name)
	}
	for name := range expected {
		t.Errorf("missing struct %s in TiDB DWARF. Check that the binary includes debug information", name)
	}
}

func readDWARF(t *testing.T, path string) *dwarf.Data {
	t.Helper()
	var data *dwarf.Data
	var err error
	if runtime.GOOS == "darwin" {
		f, openErr := macho.Open(path)
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer f.Close()
		data, err = f.DWARF()
	} else {
		f, openErr := elf.Open(path)
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer f.Close()
		data, err = f.DWARF()
	}
	if err != nil {
		t.Fatalf("cannot read DWARF from %s: %v. Use a TiDB build with debug information", path, err)
	}
	return data
}

// readFields consumes the direct children of a DW_TAG_structure_type entry.
func readFields(t *testing.T, reader *dwarf.Reader) []string {
	t.Helper()
	var fields []string
	for {
		entry, err := reader.Next()
		if err != nil {
			t.Fatalf("read TiDB DWARF member: %v", err)
		}
		if entry == nil {
			t.Fatal("unexpected end of TiDB DWARF while reading struct members")
		}
		if entry.Tag == 0 {
			return fields
		}
		if entry.Tag == dwarf.TagMember {
			name, ok := entry.Val(dwarf.AttrName).(string)
			if !ok || name == "" {
				t.Fatal("missing field name in TiDB DWARF")
			}
			fields = append(fields, name)
		}
		reader.SkipChildren()
	}
}

func difference(a, b []string) []string {
	var diff []string
	for _, field := range a {
		if !slices.Contains(b, field) {
			diff = append(diff, field)
		}
	}
	return diff
}
