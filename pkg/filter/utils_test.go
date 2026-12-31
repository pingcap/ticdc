// Copyright 2022 PingCAP, Inc.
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

package filter

import (
	"testing"

	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/metadef"
	tifilter "github.com/pingcap/tidb/pkg/util/filter"
	"github.com/stretchr/testify/require"
)

func TestIsSchema(t *testing.T) {
	t.Parallel()
	cases := []struct {
		schema string
		result bool
	}{
		{"", false},
		{"test", false},
		{"__TiDB_BR_Temporary_Snapshot_Restore_Checkpoint_1", true},
		{"__tidb_br_temporary_mysql", true},
		{"__TiDB_BR_Temporary_sys", true},
		{"__TiDB_BR_Temporary_workload_schema", true},
		{"__TiDB_BR_Temporary_Log_Restore_Checkpoint", true},
		{"__TiDB_BR_Temporary_Custom_SST_Restore_Checkpoint_42", true},
		{"__tidb_br_temporary_log_restore_checkpoint_archive", false},
		{"__tidb_br_temporary_test", false},
		{"business_br_temporary_records", false},
		{"SYS", true},
		{"MYSQL", true},
		{metadef.InformationSchemaName.O, true},
		{tifilter.InspectionSchemaName, true},
		{metadef.PerformanceSchemaName.O, true},
		{metadef.MetricSchemaName.O, true},
		{metadef.InformationSchemaName.L, true},
		{metadef.PerformanceSchemaName.L, true},
		{metadef.MetricSchemaName.L, true},
		{TiCDCSystemSchema, true},
	}
	for _, c := range cases {
		require.Equal(t, c.result, IsSysSchema(c.schema), "case +%v", c)
	}
}

func TestBRTemporarySchemaFilter(t *testing.T) {
	for _, rule := range []string{"*.*", "__tidb_br_temporary_*.*"} {
		f, err := NewFilter(&config.FilterConfig{Rules: []string{rule}}, "", false, false)
		require.NoError(t, err)
		require.False(t, f.ShouldIgnoreTable("__tidb_br_temporary_test", "t"))
		require.True(t, f.ShouldIgnoreTable("__tidb_br_temporary_log_restore_checkpoint_12", "t"))
	}
}

func BenchmarkIsSysSchemaInputLower(b *testing.B) {
	for i := 0; i < b.N; i++ {
		IsSysSchema("mysql")
	}
}

func BenchmarkIsSysSchemaInputUpper(b *testing.B) {
	for i := 0; i < b.N; i++ {
		IsSysSchema("MYSQL")
	}
}

func TestVerifyTableRules(t *testing.T) {
	t.Parallel()
	cases := []struct {
		cfg      *config.FilterConfig
		hasError bool
	}{
		{&config.FilterConfig{}, false},
		{&config.FilterConfig{Rules: []string{""}}, false},
		{&config.FilterConfig{Rules: []string{"*.*"}}, false},
		{&config.FilterConfig{Rules: []string{"test.*ms"}}, false},
		{&config.FilterConfig{Rules: []string{"*.889"}}, false},
		{&config.FilterConfig{Rules: []string{"test-a.*", "*.*.*"}}, true},
		{&config.FilterConfig{Rules: []string{"*.*", "*.*.*", "*.*.*.*"}}, true},
	}
	for _, c := range cases {
		f, err := VerifyTableRules(c.cfg)
		require.Equal(t, c.hasError, err != nil, "case: %s", c.cfg.Rules)
		if !c.hasError {
			require.True(t, f != nil)
		}
	}
}
