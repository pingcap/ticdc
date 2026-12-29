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
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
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
func lastCatalogJob(t *testing.T, h *commonEvent.EventTestHelper, fetcher *ddlJobFetcher) *model.Job {
	t.Helper()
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
	require.LessOrEqual(t, len(events), 1, "duplicate trigger event at %d", ts)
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
	owners := make(map[int64]commonEvent.SchemaTableName)
	var names []*commonEvent.SchemaTableName
	for _, db := range dbs {
		if !strings.HasPrefix(db.Name.O, "cdc_") {
			continue
		}
		tables, err := reader.ListTables(t.Context(), db.ID)
		require.NoError(t, err)
		var ids []int64
		for _, info := range tables {
			if info.Mode == model.TableModeRestore {
				continue
			}
			name := commonEvent.SchemaTableName{SchemaName: db.Name.O, TableName: info.Name.O}
			names = append(names, &name)
			if info.Partition == nil {
				ids = append(ids, info.ID)
				want[info.ID], owners[info.ID] = db.ID, name
			} else {
				for _, def := range info.Partition.Definitions {
					ids = append(ids, def.ID)
					want[def.ID], owners[def.ID] = db.ID, name
				}
			}
		}
		require.ElementsMatch(t, ids, sink.GetNormalTableIdsByDB(db.ID), db.Name.O)
	}
	require.Equal(t, want, sink.TableIDStore.TableIDToSchemaID)
	if checkpoint {
		tables, err := p.getAllPhysicalTables(ts, nil, nil)
		require.NoError(t, err)
		require.Len(t, tables, len(want))
		got := make(map[int64]int64)
		for _, table := range tables {
			got[table.TableID] = table.SchemaID
			require.NotNil(t, table.SchemaTableName)
			require.Equal(t, owners[table.TableID], *table.SchemaTableName, "physical table %d", table.TableID)
			info, err := p.getTableInfoAtTs(table.TableID, ts)
			require.NoError(t, err)
			require.Equal(t, table.SchemaName, info.GetSchemaName())
			require.Equal(t, table.TableName, info.GetTableName())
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
		runCatalogSQL(t, randomCatalogSQL(seed))
	})
}

// Each byte selects one valid operation on the current pair of tables.
// The fuzzer can delete or repeat individual steps while shrinking a failure.
// Use -fuzzminimizetime=1x for short local runs with this mock store.
func FuzzPitrPartitionDDL(f *testing.F) {
	f.Add([]byte{2, 0, 1, 3, 4, 0, 2, 3, 5, 6, 7, 0})
	f.Add([]byte{7, 4, 6, 0, 0, 5, 3, 2, 2, 1, 3, 4})
	f.Fuzz(func(t *testing.T, steps []byte) {
		if len(steps) == 0 || len(steps) > 24 {
			t.Skip()
		}
		t.Logf("partition steps %v", steps)
		part, normal := "cdc_shop.p", "cdc_archive.n"
		const columns = " (id BIGINT PRIMARY KEY)"
		const upper = "PARTITION p1 VALUES LESS THAN (100)"
		const halves = "PARTITION lo VALUES LESS THAN (50), PARTITION hi VALUES LESS THAN (100)"
		sql := []string{
			"CREATE DATABASE cdc_shop", "CREATE DATABASE cdc_archive",
			"CREATE TABLE " + part + columns + " PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (0), " + upper + ")",
			"CREATE TABLE " + normal + columns,
		}
		var extra, split bool
		for _, step := range steps {
			alter := "ALTER TABLE " + part
			switch step % 8 {
			case 0:
				sql = append(sql, alter+" EXCHANGE PARTITION p0 WITH TABLE "+normal)
			case 1:
				sql = append(sql, alter+" TRUNCATE PARTITION p0")
			case 2:
				if extra {
					sql = append(sql, alter+" DROP PARTITION p2")
				} else {
					sql = append(sql, alter+" ADD PARTITION (PARTITION p2 VALUES LESS THAN (200))")
				}
				extra = !extra
			case 3:
				if split {
					sql = append(sql, alter+" REORGANIZE PARTITION lo, hi INTO ("+upper+")")
				} else {
					sql = append(sql, alter+" REORGANIZE PARTITION p1 INTO ("+halves+")")
				}
				split = !split
			case 4:
				sql = append(sql, fmt.Sprintf("RENAME TABLE %s TO cdc_shop.tmp, %s TO %s, cdc_shop.tmp TO %s", part, normal, part, normal))
				part, normal = normal, part
			case 5:
				sql = append(sql, "TRUNCATE TABLE "+part)
			case 6:
				db, _, _ := strings.Cut(normal, ".")
				sql = append(sql, "DROP DATABASE "+db, "CREATE DATABASE "+db, "CREATE TABLE "+normal+columns)
			case 7:
				sql = append(sql,
					"ALTER TABLE "+normal+" PARTITION BY HASH(id) PARTITIONS 2",
					"ALTER TABLE "+normal+" REMOVE PARTITIONING")
			}
		}
		runCatalogSQL(t, sql)
	})
}

func runCatalogSQL(t *testing.T, queries []string) {
	t.Helper()
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	// NextGen mockstore has no distributed task nodes for reorganization.
	h.Tk().Session().SetValue(sessionctx.Initing, true)
	defer h.Tk().Session().ClearValue(sessionctx.Initing)
	fetcher := &ddlJobFetcher{ctx: t.Context(), kvStorage: h.Storage()}
	live := newPersistentStorageForTest(t.TempDir(), nil)
	defer live.close()
	path := t.TempDir()
	refresh := newPersistentStorageForTest(path, nil)
	defer func() { require.NoError(t, refresh.close()) }()
	refresh.kvStorage = h.Storage()
	liveSink := commonEvent.NewTableSchemaStore(nil, common.MysqlSinkType, true)
	refreshSink := commonEvent.NewTableSchemaStore(nil, common.MysqlSinkType, true)
	for i, sql := range queries {
		t.Log(sql)
		h.Tk().MustExec(sql)
		job := lastCatalogJob(t, h, fetcher)
		ts := job.BinlogInfo.FinishedTS
		require.NoError(t, live.handleDDLJob(job))
		replayCatalogSchedule(t, live, liveSink, ts)

		// Let multiple DDLs accumulate between checkpoints. The second
		// store sees just the final snapshot of each batch, as in PiTR.
		restart := i == len(queries)/2
		checkpoint := restart || i%3 == 2 || i == len(queries)-1 || job.Type == model.ActionDropSchema
		checkCatalogSQL(t, h, ts, live, liveSink, checkpoint)
		if !checkpoint {
			continue
		}
		_, err := refresh.reloadCatalog(t.Context(), ts, job.BinlogInfo.SchemaVersion, 0, 0)
		require.NoError(t, err)
		if restart {
			// Reopen after persistence and redeliver the same marker before
			// reading the schedule. It must retain the original transition.
			require.NoError(t, refresh.close())
			refresh = loadPersistentStorageFromPathForTest(path, ts)
			refresh.kvStorage = h.Storage()
			_, err = refresh.reloadCatalog(t.Context(), ts, job.BinlogInfo.SchemaVersion, 0, 0)
			require.NoError(t, err)
		}
		replayCatalogSchedule(t, refresh, refreshSink, ts)
		checkCatalogSQL(t, h, ts, refresh, refreshSink, true)
		if restart {
			checkRestoreUnlock(t, h, fetcher, refresh, refreshSink)
		}
	}
}

// Drive the mode changes through TiDB's DDL API. A scoped refresh sees
// the locked table. Its physical IDs and name must be active again at
// the first downstream checkpoint after unlock.
func checkRestoreUnlock(t *testing.T, h *commonEvent.EventTestHelper, fetcher *ddlJobFetcher,
	p *persistentStorage, sink *commonEvent.TableSchemaStore,
) {
	t.Helper()
	var id int64
	for candidate := range p.tableMap {
		if id == 0 || candidate < id {
			id = candidate
		}
	}
	require.NotZero(t, id)
	db := p.tableMap[id].SchemaID
	session := h.Tk().Session()
	for _, mode := range []model.TableMode{model.TableModeRestore, model.TableModeNormal} {
		t.Logf("set table %d mode to %s", id, mode)
		require.NoError(t, tiddl.AlterTableMode(domain.GetDomain(session).DDLExecutor(), session, mode, db, id))
		job := lastCatalogJob(t, h, fetcher)
		require.Equal(t, model.ActionAlterTableMode, job.Type)
		ts := job.BinlogInfo.FinishedTS
		if mode == model.TableModeRestore {
			_, err := p.reloadCatalog(t.Context(), ts, job.BinlogInfo.SchemaVersion, db, id)
			require.NoError(t, err)
		} else {
			require.True(t, p.isRestoreUnlock(job))
			_, err := p.refreshCatalog(t.Context(), ts, job)
			require.NoError(t, err)
		}
		replayCatalogSchedule(t, p, sink, ts)
		checkCatalogSQL(t, h, ts, p, sink, mode == model.TableModeNormal)
	}
}
