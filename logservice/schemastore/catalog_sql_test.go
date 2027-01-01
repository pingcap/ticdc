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
	"slices"
	"strings"
	"testing"

	"github.com/pingcap/ticdc/heartbeatpb"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/filter"
	"github.com/pingcap/ticdc/pkg/pdutil"
	tiddl "github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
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

// MySQL tracks IDs and Kafka tracks names in release-8.5.
type catalogTestSink struct {
	*commonEvent.TableSchemaStore
	names *commonEvent.TableSchemaStore
}

func newCatalogTestSink(schemas []*heartbeatpb.SchemaInfo) *catalogTestSink {
	return &catalogTestSink{
		TableSchemaStore: commonEvent.NewTableSchemaStore(schemas, common.MysqlSinkType),
		names:            commonEvent.NewTableSchemaStore(schemas, common.KafkaSinkType),
	}
}

func (s *catalogTestSink) AddEvent(event *commonEvent.DDLEvent) {
	s.TableSchemaStore.AddEvent(event)
	s.names.AddEvent(event)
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
// that must move with it. Each participant reports the same schedule.
func replayCatalogSchedule(t *testing.T, p *persistentStorage, sink *catalogTestSink, ts uint64) {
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
	sink *catalogTestSink, checkpoint bool,
) {
	t.Helper()
	reader := h.GetCurrentMeta()
	dbs, err := reader.ListDatabases()
	require.NoError(t, err)
	want := make(map[int64]int64)
	owners := make(map[int64]commonEvent.SchemaTableName)
	logical := make(map[int64]int64)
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
				want[info.ID], owners[info.ID], logical[info.ID] = db.ID, name, info.ID
			} else {
				for _, def := range info.Partition.Definitions {
					ids = append(ids, def.ID)
					want[def.ID], owners[def.ID], logical[def.ID] = db.ID, name, info.ID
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
			require.Equal(t, logical[table.TableID], info.TableName.TableID, "physical table %d", table.TableID)
			require.Equal(t, table.SchemaName, info.GetSchemaName())
			require.Equal(t, table.TableName, info.GetTableName())
		}
		require.Equal(t, want, got)
		// The first checkpoint also emits names dropped since the last one.
		sink.names.GetAllTableNames(ts)
		require.ElementsMatch(t, names, sink.names.GetAllTableNames(ts))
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
	liveSink := newCatalogTestSink(nil)
	refreshSink := newCatalogTestSink(nil)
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
	p *persistentStorage, sink *catalogTestSink,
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
		require.NoError(t, domain.GetDomain(session).DDLExecutor().AlterTableMode(session, &model.AlterTableModeArgs{TableMode: mode, SchemaID: db, TableID: id}))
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

// Include the ingestion filter: applying jobs directly to persistentStorage
// would hide the case where the last rename pair suppresses the entire job.
func catalogDDLExecutor(t *testing.T, h *commonEvent.EventTestHelper, p *persistentStorage) func(string) *model.Job {
	fetcher := &ddlJobFetcher{ctx: t.Context(), kvStorage: h.Storage()}
	store := &keyspaceSchemaStore{ctx: t.Context(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
	return func(sql string) *model.Job {
		t.Helper()
		h.Tk().MustExec(sql)
		job := lastCatalogJob(t, h, fetcher)
		ts := job.BinlogInfo.FinishedTS
		store.writeDDLEvent(DDLJobWithCommitTs{Job: job, CommitTs: ts})
		store.pendingResolvedTs.Store(ts)
		store.tryUpdateResolvedTs()
		if failure := store.failure.Load(); failure != nil {
			t.Fatalf("%s: %v", sql, failure.err)
		}
		require.Equal(t, ts, store.resolvedTs.Load(), sql)
		return job
	}
}

// Each byte chooses a schema. Deleting a byte removes a hop without making
// the SQL invalid. The independent BR rename can appear between any two hops.
func FuzzPitrRenameDDL(f *testing.F) {
	f.Add([]byte{0, 1, 1}, byte(0)) // shop.a -> archive.tmp -> archive.b
	f.Add([]byte{0, 2}, byte(0))    // single rename into a BR schema
	f.Add([]byte{0, 1, 2}, byte(1)) // multi-hop retirement
	f.Add([]byte{0, 0}, byte(2))    // BR first
	f.Add([]byte{0, 0}, byte(5))    // BR last, partitioned
	f.Add([]byte{0, 2, 0}, byte(0))
	f.Add([]byte{2, 0, 0}, byte(1))
	f.Add([]byte{0, 1, 0}, byte(5))
	f.Add([]byte{0, 2, 1, 0, 2}, byte(7))
	f.Add([]byte{2, 0, 2}, byte(3))
	f.Fuzz(func(t *testing.T, path []byte, options byte) {
		if len(path) < 2 || len(path) > 10 {
			t.Skip()
		}
		const br = "__tidb_br_temporary_mysql"
		dbs := []string{"cdc_shop", "cdc_archive", br}
		src, dst := dbs[int(path[0])%3], dbs[int(path[len(path)-1])%3]
		var pairs []string
		prev := src + ".a"
		for i, step := range path[1:] {
			next := fmt.Sprintf("%s.tmp%d", dbs[int(step)%3], i)
			if i == len(path)-2 {
				next = dst + ".b"
			}
			pairs = append(pairs, prev+" TO "+next)
			prev = next
		}
		if pos := int(options >> 1); pos > 0 {
			pairs = slices.Insert(pairs, max(0, pos-1)%len(path), br+".z TO "+br+".zz")
		}
		query := "RENAME TABLE " + strings.Join(pairs, ", ")
		t.Log(query, "partitioned", options&1 != 0)
		h := commonEvent.NewEventTestHelperWithPrivateStore(t)
		defer h.Close()
		dir := t.TempDir()
		p := newPersistentStorageForTest(dir, nil)
		defer func() { require.NoError(t, p.close()) }()
		exec := catalogDDLExecutor(t, h, p)
		dbIDs := make(map[string]int64)
		for _, db := range dbs {
			dbIDs[db] = exec("CREATE DATABASE " + db).SchemaID
		}
		exec("CREATE TABLE " + br + ".z (id BIGINT PRIMARY KEY)")
		create := "CREATE TABLE " + src + ".a (id BIGINT PRIMARY KEY)"
		if options&1 != 0 {
			create += " PARTITION BY HASH(id) PARTITIONS 2"
		}
		before := exec(create)
		ts := exec(query).BinlogInfo.FinishedTS
		// TiDB's committed catalog is independent of the encoded DDL arguments.
		info, err := h.GetCurrentMeta().GetTable(dbIDs[dst], before.TableID)
		require.NoError(t, err)
		require.NotNil(t, info)
		require.Equal(t, "b", info.Name.O)
		ids := catalogPhysicalIDs(info)
		drop := exec("DROP DATABASE cdc_shop").BinlogInfo.FinishedTS
		require.NoError(t, p.close())
		p = loadPersistentStorageFromPathForTest(dir, drop)

		// Replay the same commit for several independent changefeeds.
		for _, rule := range [][2]string{{"*", "*"}, {"cdc_shop", "*"}, {"*", "a"}, {"*", "b"}, {"*", "tmp*"}} {
			t.Log("filter", rule)
			filter := buildTableFilterByNameForTest(rule[0], rule[1])
			oldVisible := !filter.ShouldIgnoreTable(src, "a")
			newVisible := !filter.ShouldIgnoreTable(dst, "b")
			snapshot, err := p.getAllPhysicalTables(ts, filter, nil)
			require.NoError(t, err)
			want := make(map[int64]int64)
			if newVisible {
				for _, id := range ids {
					want[id] = dbIDs[dst]
				}
			}
			got := make(map[int64]int64)
			for _, table := range snapshot {
				got[table.TableID] = table.SchemaID
				require.Equal(t, "b", table.TableName)
			}
			require.Equal(t, want, got)
			events, err := p.fetchTableTriggerDDLEvents(filter, nil, ts-1, ts, 2)
			require.NoError(t, err)
			// A filtered source cannot enter the replication set, even via
			// a temporary name. System sources only expose their final hop.
			visible := oldVisible
			reentered := false
			emitted := 0
			for i, step := range path[1:] {
				if src == br && i < len(path)-2 {
					continue
				}
				next := newVisible
				if i < len(path)-2 {
					next = !filter.ShouldIgnoreTable(dbs[int(step)%3], fmt.Sprintf("tmp%d", i))
				}
				if visible {
					emitted++
				} else if next {
					reentered = true
				}
				visible = next
			}
			if reentered {
				require.Len(t, events, 1)
				require.Contains(t, events[0].Err, "ErrSyncRenameTableFailed")
				continue
			}
			if !oldVisible {
				require.Empty(t, events)
				continue
			}
			require.Len(t, events, 1)
			e := &events[0]
			require.NoError(t, e.GetError())
			require.Equal(t, dst == br, e.NotSync)
			pairs := e.GetEvents()
			require.Len(t, pairs, emitted)
			require.Equal(t, "a", pairs[0].ExtraTableName)
			if emitted == len(path)-1 {
				require.Equal(t, "b", pairs[len(pairs)-1].TableName)
			}
			for i := 1; i < len(pairs); i++ {
				require.Equal(t, pairs[i-1].SchemaName, pairs[i].ExtraSchemaName)
				require.Equal(t, pairs[i-1].TableName, pairs[i].ExtraTableName)
			}
			require.ElementsMatch(t, append([]int64{common.DDLSpanTableID}, ids...), e.BlockedTables.TableIDs)
			if !newVisible {
				require.NotNil(t, e.NeedDroppedTables)
				require.ElementsMatch(t, ids, e.NeedDroppedTables.TableIDs)
			}
			sink := newCatalogTestSink(nil)
			for _, id := range ids {
				sink.TableIDStore.Add(before.SchemaID, id)
				local, err := p.fetchTableDDLEvents(common.NewDispatcherID(), id, filter, nil, ts-1, drop)
				require.NoError(t, err)
				require.NotEmpty(t, local)
				require.Equal(t, ts, local[0].FinishedTs)
				require.Equal(t, e.NeedDroppedTables, local[0].NeedDroppedTables)
				require.Equal(t, e.UpdatedSchemas, local[0].UpdatedSchemas)
				// A retired dispatcher stops at the rename. Surviving
				// dispatchers must cover exactly the next DB barrier.
				if newVisible {
					require.Equal(t, dst == "cdc_shop", len(local) == 2)
				}
			}
			sink.AddEvent(e)
			require.Equal(t, want, sink.TableIDStore.TableIDToSchemaID)
		}
	})
}

func TestRenameSwapThroughFilteredName(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	p := newPersistentStorageForTest(t.TempDir(), nil)
	defer p.close()
	exec := catalogDDLExecutor(t, h, p)
	exec("CREATE DATABASE shop")
	exec("CREATE TABLE shop.a (id BIGINT PRIMARY KEY)")
	exec("CREATE TABLE shop.b (id BIGINT PRIMARY KEY)")
	exec("CREATE TABLE shop.retired (id BIGINT PRIMARY KEY)")
	h.Tk().MustExec("INSERT INTO shop.a VALUES (1)")
	h.Tk().MustExec("INSERT INTO shop.b VALUES (2)")
	f, err := filter.NewFilter(&config.FilterConfig{Rules: []string{"shop.*", "!shop.tmp"}}, "", false, false)
	require.NoError(t, err)
	run := func(sql string) []commonEvent.DDLEvent {
		t.Helper()
		ts := exec(sql).BinlogInfo.FinishedTS
		events, err := p.fetchTableTriggerDDLEvents(f, nil, ts-1, ts, 2)
		require.NoError(t, err)
		return events
	}
	// The first rename leaves shop.tmp downstream because its DROP is filtered.
	events := run("RENAME TABLE shop.retired TO shop.tmp")
	require.Len(t, events, 1)
	require.NoError(t, events[0].GetError())
	require.False(t, events[0].NotSync)
	require.Empty(t, run("DROP TABLE shop.tmp"))
	events = run("RENAME TABLE shop.a TO shop.tmp, shop.b TO shop.a, shop.tmp TO shop.b")
	require.Len(t, events, 1)
	require.ErrorContains(t, events[0].GetError(), "ErrSyncRenameTableFailed")

	// The same swap is safe when every name is included.
	ts := events[0].FinishedTs
	events, err = p.fetchTableTriggerDDLEvents(buildTableFilterByNameForTest("shop", "*"), nil, ts-1, ts, 2)
	require.NoError(t, err)
	require.Len(t, events, 1)
	event := &events[0]
	require.NoError(t, event.GetError())
	require.Nil(t, event.NeedDroppedTables)
	require.Empty(t, event.UpdatedSchemas)
	require.Len(t, event.BlockedTables.TableIDs, 3)
	renames := event.GetEvents()
	require.Len(t, renames, 3)
	for _, rename := range renames {
		exec(rename.Query)
	}
	h.Tk().MustQuery("SELECT id FROM shop.a").Check(testkit.Rows("1"))
	h.Tk().MustQuery("SELECT id FROM shop.b").Check(testkit.Rows("2"))
}
