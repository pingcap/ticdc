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

package schemastore

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	tiddl "github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/stretchr/testify/require"
)

// Keep the SQL generator independent of SchemaStore. A slot always names a
// live table, even after its name or physical IDs have been reused.
func randomCatalogSQL(seed uint64) []string {
	r := rand.New(rand.NewPCG(seed, 1))
	dbs := []string{"cdc_shop", "cdc_archive", "cdc_stage"}
	var sql, tables []string
	create := func(name string, partitioned bool) string {
		stmt := "CREATE TABLE " + name + " (id BIGINT PRIMARY KEY)"
		if partitioned {
			stmt += " PARTITION BY HASH(id) PARTITIONS 2"
		}
		return stmt
	}
	for i, db := range dbs {
		name := fmt.Sprintf("%s.t%d", db, i)
		sql = append(sql, "CREATE DATABASE "+db, create(name, i == 0))
		tables = append(tables, name)
	}
	// Shuffle the operations so even short runs exercise every transition.
	for step, op := range r.Perm(6) {
		i := r.IntN(len(tables))
		j := (i + 1 + r.IntN(len(tables)-1)) % len(tables)
		a, b := tables[i], tables[j]
		dbIndex := r.IntN(len(dbs))
		if strings.HasPrefix(a, dbs[dbIndex]+".") {
			dbIndex = (dbIndex + 1) % len(dbs)
		}
		db := dbs[dbIndex]
		dest := fmt.Sprintf("%s.m%d", db, step)
		switch op {
		case 0, 1:
			// Finish in the intermediate schema or cross a second boundary.
			via := db + ".tmp"
			if op == 1 {
				via = dbs[(dbIndex+1)%len(dbs)] + ".tmp"
			}
			sql = append(sql, fmt.Sprintf("RENAME TABLE %s TO %s, %s TO %s", a, via, via, dest))
			tables[i] = dest
		case 2:
			sql = append(sql, fmt.Sprintf("RENAME TABLE %s TO %s.tmp, %s TO %s, %s.tmp TO %s", a, db, b, a, db, b))
		case 3:
			sql = append(sql, "TRUNCATE TABLE "+a)
		case 4:
			sql = append(sql, "DROP TABLE "+a, create(a, r.IntN(2) == 0))
		case 5:
			sql = append(sql, fmt.Sprintf("RENAME TABLE %s TO %s", a, dest))
			tables[i] = dest
		}
	}
	for _, i := range r.Perm(len(dbs)) {
		sql = append(sql, "DROP DATABASE "+dbs[i])
	}
	return sql
}

// DDL2Job reconstructs multi-rename arguments assuming a single schema.
// Read the Done row at its commit instead, before TiDB moves it to history.
func executeCatalogSQL(t *testing.T, h *commonEvent.EventTestHelper, fetcher *ddlJobFetcher, sql string) *model.Job {
	t.Helper()
	t.Log(sql)
	h.Tk().MustExec(sql)
	jobs, err := tiddl.GetLastNHistoryDDLJobs(h.GetCurrentMeta(), 1)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	history := jobs[0]
	ts := history.BinlogInfo.FinishedTS
	key := tablecodec.EncodeRowKeyWithHandle(common.JobTableID, kv.IntHandle(history.ID))
	value, err := kv.GetValue(t.Context(), h.Storage().GetSnapshot(kv.NewVersion(ts)), key)
	require.NoError(t, err)
	job, err := fetcher.unmarshalDDL(&common.RawKVEntry{
		OpType: common.OpTypePut, Key: key, Value: value, StartTs: history.StartTS, CRTs: ts,
	})
	require.NoError(t, err)
	require.NotNil(t, job)
	return job
}

// Apply the Table Trigger's schedule and check the individual dispatchers
// that must move with it. Only the trigger has the full catalog schedule.
func replayCatalogSchedule(t *testing.T, p *persistentStorage, sink *commonEvent.TableSchemaStore, ts uint64) {
	t.Helper()
	events, err := p.fetchTableTriggerDDLEvents(nil, nil, ts-1, ts, 2)
	require.NoError(t, err)
	for _, event := range events {
		require.NoError(t, event.GetError())
		for _, change := range event.UpdatedSchemas {
			require.Equal(t, sink.TableIDStore.TableIDToSchemaID[change.TableID], change.OldSchemaID)
			local, err := p.fetchTableDDLEvents(common.NewDispatcherID(), change.TableID, nil, nil, ts-1, ts)
			require.NoError(t, err)
			require.Len(t, local, 1)
			require.Contains(t, local[0].UpdatedSchemas, change)
		}
		sink.AddEvent(&event)
	}
}

// Use TiDB's current catalog as the oracle, independently of how TiCDC
// reconstructs physical partitions, historical metadata and name changes.
func checkCatalogSQL(t *testing.T, h *commonEvent.EventTestHelper, ts uint64, p *persistentStorage,
	sink *commonEvent.TableSchemaStore, checkpoint bool,
) {
	t.Helper()
	reader := h.GetCurrentMeta()
	dbs, err := reader.ListDatabases()
	require.NoError(t, err)
	want := make(map[int64]int64)
	var names []*commonEvent.SchemaTableName
	for _, db := range dbs {
		if !strings.HasPrefix(db.Name.O, "cdc_") {
			continue
		}
		tables, err := reader.ListTables(t.Context(), db.ID)
		require.NoError(t, err)
		for _, info := range tables {
			names = append(names, &commonEvent.SchemaTableName{SchemaName: db.Name.O, TableName: info.Name.O})
			if info.Partition == nil {
				want[info.ID] = db.ID
			} else {
				for _, def := range info.Partition.Definitions {
					want[def.ID] = db.ID
				}
			}
		}
	}
	require.Equal(t, want, sink.TableIDStore.TableIDToSchemaID)
	if checkpoint {
		tables, err := p.getAllPhysicalTables(ts, nil, nil)
		require.NoError(t, err)
		got := make(map[int64]int64)
		for _, table := range tables {
			got[table.TableID] = table.SchemaID
		}
		require.Equal(t, want, got)
		require.ElementsMatch(t, names, sink.GetAllTableNames(ts, false))
	}
}

// Regular go test replays these seeds. Use -fuzz=FuzzPitrCatalogDDL
// -parallel=1 to explore more sequences with a private TiDB per input.
func FuzzPitrCatalogDDL(f *testing.F) {
	for _, seed := range []uint64{7036, 7006, 63710} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed uint64) {
		t.Logf("SQL seed %d", seed)
		h := commonEvent.NewEventTestHelperWithPrivateStore(t)
		defer h.Close()
		fetcher := &ddlJobFetcher{ctx: t.Context(), kvStorage: h.Storage()}
		live := newPersistentStorageForTest(t.TempDir(), nil)
		defer live.close()
		refresh := newPersistentStorageForTest(t.TempDir(), nil)
		defer refresh.close()
		refresh.kvStorage = h.Storage()
		liveSink := commonEvent.NewTableSchemaStore(nil, common.MysqlSinkType, true)
		refreshSink := commonEvent.NewTableSchemaStore(nil, common.MysqlSinkType, true)
		for i, sql := range randomCatalogSQL(seed) {
			job := executeCatalogSQL(t, h, fetcher, sql)
			ts := job.BinlogInfo.FinishedTS
			require.NoError(t, live.handleDDLJob(job))
			replayCatalogSchedule(t, live, liveSink, ts)

			// Let multiple DDLs accumulate between checkpoints. The second
			// store sees just the final snapshot of each batch, as in PiTR.
			checkpoint := i%3 == 2 || job.Type == model.ActionDropSchema
			checkCatalogSQL(t, h, ts, live, liveSink, checkpoint)
			if checkpoint {
				_, err := refresh.reloadCatalog(t.Context(), ts, job.BinlogInfo.SchemaVersion, 0, 0)
				require.NoError(t, err)
				replayCatalogSchedule(t, refresh, refreshSink, ts)
				checkCatalogSQL(t, h, ts, refresh, refreshSink, true)
			}
		}
	})
}
