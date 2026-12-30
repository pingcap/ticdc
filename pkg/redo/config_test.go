// Copyright 2023 PingCAP, Inc.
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

package redo

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/stretchr/testify/require"
)

func TestParseLogFileIdentity(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		path     string
		keyspace string
	}{
		{"capture_cf-1_row_150_uuid.log", ""},
		{"cdc_0:8300_default_cf-1_ddl_150_uuid.log", "default"},
		{"prefix_with_underscores/cdc_0:8300__tenant__a__cf-1_row_150_uuid.log.tmp", "_tenant__a_"},
		{"[::1]:8300_tenant_a_cf-1_ddl_150_uuid.log.sort", "tenant_a"},
	} {
		keyspace, name, ts, ok := ParseLogFileIdentity(tc.path)
		require.True(t, ok, tc.path)
		require.Equal(t, tc.keyspace, keyspace)
		require.Equal(t, "cf-1", name)
		require.Equal(t, uint64(150), ts)
	}

	for _, path := range []string{
		"delete_tenant_a_cf-1",
		"capture_tenant_a_cf-1_row_150_uuid.log.bak",
		"capture_tenant_a_cf-1_other_150_uuid.log",
		"capture_tenant_a_cf-1_row_bad-ts_uuid.log",
		"capture_tenant_a_cf-1_row_150_.log",
		"capture__cf-1_ddl_150_uuid.log",
		"capture_tenant_a__ddl_150_uuid.log",
		"prefix_tenant_a_/unrelated.log",
	} {
		_, _, _, ok := ParseLogFileIdentity(path)
		require.False(t, ok, path)
	}
}

func TestParseLogFileName(t *testing.T) {
	t.Parallel()

	type arg struct {
		name string
	}
	tests := []struct {
		name         string
		args         arg
		wantTs       uint64
		wantFileType string
		wantErr      string
	}{
		{
			name: "happy row .log",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV1, "cp",
					"test",
					RedoRowLogFileType, 1, uuid.NewString(), LogEXT),
			},
			wantTs:       1,
			wantFileType: RedoRowLogFileType,
		},
		{
			name: "happy row v2 .log",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV2, "cp",
					"keyspace", "test",
					RedoRowLogFileType, 1, uuid.NewString(), LogEXT),
			},
			wantTs:       1,
			wantFileType: RedoRowLogFileType,
		},
		{
			name: "happy row v2 .log keyspace with underscores",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV2, "cp",
					"keyspace_with_underscores", "test",
					RedoRowLogFileType, 1, uuid.NewString(), LogEXT),
			},
			wantTs:       1,
			wantFileType: RedoRowLogFileType,
		},
		{
			name: "happy row .tmp",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV1, "cp",
					"test",
					RedoRowLogFileType, 1, uuid.NewString(), LogEXT) + TmpEXT,
			},
			wantTs:       1,
			wantFileType: RedoRowLogFileType,
		},
		{
			name: "happy row .tmp",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV2, "cp",
					"keyspace", "test",
					RedoRowLogFileType, 1, uuid.NewString(), LogEXT) + TmpEXT,
			},
			wantTs:       1,
			wantFileType: RedoRowLogFileType,
		},
		{
			name: "happy ddl .log",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV1, "cp",
					"test",
					RedoDDLLogFileType, 1, uuid.NewString(), LogEXT),
			},
			wantTs:       1,
			wantFileType: RedoDDLLogFileType,
		},
		{
			name: "happy ddl .log",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV2, "cp",
					"keyspace", "test",
					RedoDDLLogFileType, 1, uuid.NewString(), LogEXT),
			},
			wantTs:       1,
			wantFileType: RedoDDLLogFileType,
		},
		{
			name: "happy ddl .sort",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV2, "cp",
					"default", "test",
					RedoDDLLogFileType, 1, uuid.NewString(), LogEXT) + SortLogEXT,
			},
			wantTs:       1,
			wantFileType: RedoDDLLogFileType,
		},
		{
			name: "happy ddl .sort",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV2, "cp",
					"keyspace", "test",
					RedoDDLLogFileType, 1, uuid.NewString(), LogEXT) + SortLogEXT,
			},
			wantTs:       1,
			wantFileType: RedoDDLLogFileType,
		},
		{
			name: "happy ddl .tmp",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV1, "cp",
					"test",
					RedoDDLLogFileType, 1, uuid.NewString(), LogEXT) + TmpEXT,
			},
			wantTs:       1,
			wantFileType: RedoDDLLogFileType,
		},
		{
			name: "happy ddl .tmp",
			args: arg{
				name: fmt.Sprintf(RedoLogFileFormatV2, "cp",
					"keyspace", "test",
					RedoDDLLogFileType, 1, uuid.NewString(), LogEXT) + TmpEXT,
			},
			wantTs:       1,
			wantFileType: RedoDDLLogFileType,
		},
		{
			name: "happy .meta",
			args: arg{
				name: "sdfsdfsf" + MetaEXT,
			},
			wantTs:       0,
			wantFileType: RedoMetaFileType,
		},
		{
			name: "not supported fileType",
			args: arg{
				name: "sdfsdfsf.sfsf",
			},
		},
		{
			name: "err wrong format ddl .tmp",
			args: arg{
				name: fmt.Sprintf("%s_%s_%s_%s_%d%s%s", /* a wrong format */
					"cp", "default", "test",
					RedoDDLLogFileType, 1, uuid.NewString(), LogEXT) + TmpEXT,
			},
			wantErr: ".*bad log name*.",
		},
	}
	for _, tt := range tests {
		ts, fileType, err := ParseLogFileName(tt.args.name)
		if tt.wantErr != "" {
			require.Regexp(t, tt.wantErr, err, tt.name)
		} else {
			require.Nil(t, err, tt.name)
			require.EqualValues(t, tt.wantTs, ts, tt.name)
			require.Equal(t, tt.wantFileType, fileType, tt.name)
		}
	}
}

func TestInitExternalStorage(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	urls := []string{
		fmt.Sprintf("file://%s/test", dir),
	}

	for _, urlStr := range urls {
		url, err := objstore.ParseRawURL(urlStr)
		require.NoError(t, err)
		_, err = InitExternalStorage(context.Background(), *url)
		require.NoError(t, err)
	}
}

func TestValidateStorageWithOptionsSkipIOCheck(t *testing.T) {
	t.Parallel()

	uri, err := objstore.ParseRawURL("s3:///redo-test-no-bucket?secret-access-key=redo-secret-sentinel")
	require.NoError(t, err)

	err = ValidateStorageWithOptions(uri, StorageValidationOptions{EnableIOCheck: false})
	require.NoError(t, err)

	err = ValidateStorageWithOptions(uri, StorageValidationOptions{EnableIOCheck: true})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "redo-secret-sentinel")
}

func TestLocalStorageUsesPrivatePermissions(t *testing.T) {
	t.Parallel()

	require.Equal(t, os.FileMode(0o600), os.FileMode(DefaultFileMode))
	require.Equal(t, os.FileMode(0o700), os.FileMode(DefaultDirMode))
}
