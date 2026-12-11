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

package source

import (
	"encoding/json"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/pingcap/ticdc/pkg/cloudstorage"
	"github.com/pingcap/ticdc/pkg/config"
	codecCommon "github.com/pingcap/ticdc/pkg/sink/codec/common"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/stretchr/testify/require"
)

func writeStorageFixtureFile(t *testing.T, root, relPath string, data []byte) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(relPath))
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o755))
	require.NoError(t, os.WriteFile(full, data, 0o644))
}

func TestStorageReaderMultiDispatcher(t *testing.T) {
	cases := []struct {
		name      string
		indexKeys []cloudstorage.FileIndexKey
		wantMulti []bool
	}{
		{
			name: "single dispatcher",
			indexKeys: []cloudstorage.FileIndexKey{
				{EnableTableAcrossNodes: false},
			},
			wantMulti: []bool{false},
		},
		{
			name: "single dispatcher with enable-table-across-nodes",
			indexKeys: []cloudstorage.FileIndexKey{
				{DispatcherID: "d1", EnableTableAcrossNodes: true},
			},
			wantMulti: []bool{false},
		},
		{
			name: "multiple dispatchers",
			indexKeys: []cloudstorage.FileIndexKey{
				{DispatcherID: "d1", EnableTableAcrossNodes: true},
				{DispatcherID: "d2", EnableTableAcrossNodes: true},
			},
			wantMulti: []bool{true, true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeStorageFixtureFile(t, dir, "metadata", []byte(`{"checkpoint-ts":200}`))

			sf := cloudstorage.SchemaFile{
				Table:        "t1",
				Schema:       "db",
				Version:      1,
				TableVersion: 100,
				Query:        "CREATE TABLE db.t1 (id INT PRIMARY KEY)",
				Type:         byte(model.ActionCreateTable),
				Columns: []cloudstorage.TableCol{{
					ID:       "1",
					Name:     "id",
					Tp:       "INT",
					Nullable: "false",
					IsPK:     "true",
				}},
				TotalColumns: 1,
			}
			sfBytes, err := json.Marshal(sf)
			require.NoError(t, err)
			writeStorageFixtureFile(t, dir, sf.Path(false, 1), sfBytes)

			dmlKey := cloudstorage.DMLPathKey{
				Schema:       "db",
				Table:        "t1",
				TableVersion: 100,
			}
			for _, indexKey := range tc.indexKeys {
				fileIdx := cloudstorage.FileIndex{FileIndexKey: indexKey, Idx: 1}
				dataPath := dmlKey.GenerateDMLFilePath(&fileIdx, ".json", 6)
				writeStorageFixtureFile(t, dir, dataPath, []byte("{}\n"))
				writeStorageFixtureFile(t, dir, dmlKey.GenerateIndexFilePath(indexKey), []byte(path.Base(dataPath)+"\n"))
			}

			replicaCfg := config.GetDefaultReplicaConfig()
			replicaCfg.Sink.DateSeparator = new(config.DateSeparatorNone)
			replicaCfg.Sink.FileIndexWidth = new(6)

			uri, err := url.Parse("file://" + dir)
			require.NoError(t, err)
			reader := newStorageReader(t.Context(), Options{
				UpstreamURI:   uri,
				ReplicaConfig: replicaCfg,
				CodecConfig:   codecCommon.NewConfig(config.ProtocolCanalJSON),
			})
			defer reader.Close()

			require.NoError(t, reader.scanInputs(t.Context()))
			var rangeMulti []bool
			for _, r := range reader.ranges {
				if !r.key.IsSchemaFileDMLPathKey() {
					rangeMulti = append(rangeMulti, r.multiDispatcher)
				}
			}
			require.Equal(t, tc.wantMulti, rangeMulti)

			var gotMulti []bool
			for {
				payloads, err := reader.Read(t.Context())
				require.NoError(t, err)
				var reachedEnd bool
				for _, p := range payloads {
					if p.File != nil && len(p.Value) > 0 {
						gotMulti = append(gotMulti, p.File.MultiDispatcher)
					}
					if p.Watermark >= 200 {
						reachedEnd = true
					}
				}
				if reachedEnd {
					break
				}
			}
			require.Equal(t, tc.wantMulti, gotMulti)
		})
	}
}
