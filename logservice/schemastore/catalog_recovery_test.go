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
	"github.com/pingcap/ticdc/pkg/pdutil"
	tiddl "github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/stretchr/testify/require"
)

// Mutate the history and the fault schedule independently. Deleting a byte
// always leaves a valid operation on the current partitioned or plain table.
func FuzzPitrRecovery(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}, uint64(7036))
	f.Add([]byte{11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 4, 0, 1, 7}, uint64(7006))
	f.Add([]byte{12, 13, 4, 14, 0, 15, 6}, uint64(1))
	// Keep one long mixed history in the ordinary unit test suite.
	f.Add([]byte{
		7, 2, 12, 13, 9, 11, 14, 8, 5, 12, 7, 1, 2, 4, 6, 5, 1, 7,
		0, 2, 10, 12, 11, 14, 11, 7, 3, 0, 5, 5, 15, 1, 1, 5, 2, 6,
	}, uint64(4))
	f.Fuzz(func(t *testing.T, steps []byte, seed uint64) {
		if len(steps) == 0 || len(steps) > 48 {
			t.Skip()
		}
		t.Logf("operations %v, faults %d", steps, seed)
		runRecoveryHistory(t, steps, seed)
	})
}

func runRecoveryHistory(t *testing.T, steps []byte, seed uint64) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	session := h.Tk().Session()
	session.SetValue(sessionctx.Initing, true)
	defer session.ClearValue(sessionctx.Initing)
	fetcher := &ddlJobFetcher{ctx: t.Context(), kvStorage: h.Storage()}
	r := rand.New(rand.NewPCG(seed, 1))
	cfg := config.GetGlobalServerConfig()
	testConfig := cfg.Clone()
	testConfig.Debug.SchemaStore.EnableGC = true
	config.StoreGlobalServerConfig(testConfig)
	defer config.StoreGlobalServerConfig(cfg)
	initial, err := h.Storage().CurrentVersion(kv.GlobalTxnScope)
	require.NoError(t, err)
	live := newPersistentStorage(t.Context(), t.TempDir(), 0, nil, h.Storage())
	defer live.close()
	require.NoError(t, live.initialize(t.Context(), initial.Ver))
	stream := &keyspaceSchemaStore{ctx: t.Context(), pdClock: pdutil.NewClock4Test(), dataStorage: live, unsortedCache: newDDLCache()}
	liveSink := commonEvent.NewTableSchemaStore(nil, common.MysqlSinkType, true)
	path := t.TempDir()
	markers := newPersistentStorageForTest(path, nil)
	defer func() { require.NoError(t, markers.close()) }()
	markers.kvStorage = h.Storage()
	markerSink := commonEvent.NewTableSchemaStore(nil, common.MysqlSinkType, true)
	var history []recoveryJob
	var lastMarker uint64

	// Capture independent wire images before the live handler decodes the args.
	apply := func(job *model.Job) {
		t.Helper()
		ts := job.BinlogInfo.FinishedTS
		encoded, err := job.Encode(false)
		require.NoError(t, err)
		history = append(history, recoveryJob{ts, encoded})
		stream.writeDDLEvent(DDLJobWithCommitTs{Job: job, CommitTs: ts})
		advanceRecovery(t, stream, ts)
		replayCatalogSchedule(t, live, liveSink, ts)
		for id := range liveSink.TableIDStore.TableIDToSchemaID {
			if live.tableInfoStoreMap[id] == nil {
				require.NoError(t, live.registerTable(id, ts))
			}
		}
		checkCatalogSQL(t, h, ts, live, liveSink, true)
	}
	exec := func(query string) {
		t.Helper()
		t.Log(query)
		h.Tk().MustExec(query)
		apply(lastCatalogJob(t, h, fetcher))
	}
	checkpoint := func(restart bool) {
		t.Helper()
		ts := stream.finishedDDLTs
		refresh := func() {
			_, err := markers.reloadCatalog(t.Context(), ts, stream.schemaVersion, 0, 0)
			require.NoError(t, err)
		}
		refresh()
		if restart {
			// Crash with the marker persisted but its upper bound still behind.
			require.NoError(t, markers.close())
			markers = loadPersistentStorageFromPathForTest(path, lastMarker)
			markers.kvStorage = h.Storage()
			refresh()
		}
		refresh()
		replayCatalogSchedule(t, markers, markerSink, ts)
		checkCatalogSQL(t, h, ts, markers, markerSink, true)
		lastMarker = ts
	}
	mode := func(name string, mode model.TableMode) {
		t.Helper()
		t.Log("mode", name, mode)
		db, tbl, _ := strings.Cut(name, ".")
		dom := domain.GetDomain(session)
		info, err := dom.InfoSchema().TableByName(t.Context(), ast.NewCIStr(db), ast.NewCIStr(tbl))
		require.NoError(t, err)
		database, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr(db))
		require.True(t, ok)
		require.NoError(t, tiddl.AlterTableMode(dom.DDLExecutor(), session, mode, database.ID, info.Meta().ID))
		job := lastCatalogJob(t, h, fetcher)
		require.Equal(t, model.ActionAlterTableMode, job.Type)
		if mode == model.TableModeRestore {
			// Inject the scoped refresh BR would publish while the table
			// is protected. On unlock, consume the actual Done job.
			job.Type = model.ActionRefreshMeta
		}
		apply(job)
		checkpoint(r.IntN(2) == 0)
		if mode == model.TableModeNormal {
			ids := catalogPhysicalIDs(info.Meta())
			for _, storage := range []*persistentStorage{live, markers} {
				tables, err := storage.getAllPhysicalTables(lastMarker, nil, nil)
				require.NoError(t, err)
				for _, table := range tables {
					if slices.Contains(ids, table.TableID) {
						require.Equal(t, lastMarker, table.RestoreTs)
					}
				}
			}
		}
	}
	part, normal := "cdc_shop.Orders", "cdc_archive.n"
	const columns = " (id BIGINT PRIMARY KEY)"
	const partitions = " PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (0), PARTITION p1 VALUES LESS THAN (100))"
	exec("CREATE DATABASE cdc_shop")
	exec("CREATE DATABASE cdc_archive")
	exec("CREATE TABLE " + part + columns + partitions)
	exec("CREATE TABLE " + normal + columns)
	checkpoint(false)
	for i, step := range steps {
		switch step % 16 {
		case 0:
			exec("ALTER TABLE " + part + " EXCHANGE PARTITION p0 WITH TABLE " + normal)
		case 1:
			exec("ALTER TABLE " + part + " TRUNCATE PARTITION p0")
		case 2:
			exec("TRUNCATE TABLE " + part)
		case 3:
			exec("DROP TABLE " + normal)
			exec("CREATE TABLE " + normal + columns)
		case 4:
			exec(fmt.Sprintf("RENAME TABLE %s TO cdc_shop.tmp, %s TO %s, cdc_shop.tmp TO %s", part, normal, part, normal))
			part, normal = normal, part
		case 5:
			exec("ALTER TABLE " + normal + " PARTITION BY HASH(id) PARTITIONS 2")
			exec("ALTER TABLE " + normal + " REMOVE PARTITIONING")
		case 6:
			db, _, _ := strings.Cut(normal, ".")
			exec("DROP DATABASE " + db)
			exec("CREATE DATABASE " + db)
			exec("CREATE TABLE " + normal + columns)
		case 7:
			mode(part, model.TableModeRestore)
			mode(part, model.TableModeNormal)
		case 8:
			mode(normal, model.TableModeRestore)
			mode(normal, model.TableModeNormal)
		case 9:
			exec("CREATE TABLE cdc_shop.copy LIKE " + part)
			exec("DROP TABLE cdc_shop.copy")
		case 10:
			exec("ALTER TABLE " + part + " REMOVE PARTITIONING")
			exec("ALTER TABLE " + part + partitions)
		case 11:
			exec("TRUNCATE TABLE " + normal)
		case 12:
			exec("RENAME TABLE " + strings.ToLower(part) + " TO cdc_archive.tmp")
			exec("RENAME TABLE cdc_archive.tmp TO " + part)
		case 13:
			exec(fmt.Sprintf("RENAME TABLE %s TO CDC_SHOP.tmp, cdc_shop.tmp TO %s", normal, strings.ToUpper(normal)))
			db, name, _ := strings.Cut(normal, ".")
			normal = db + "." + strings.ToUpper(name)
		case 14:
			mode(part, model.TableModeRestore)
			mode(normal, model.TableModeRestore)
			mode(part, model.TableModeNormal)
			mode(normal, model.TableModeNormal)
		case 15:
			exec("ALTER TABLE " + normal + " ADD UNIQUE INDEX uk(id)")
			exec("ALTER TABLE " + normal + " DROP INDEX uk")
		}
		last := i == len(steps)-1
		if stream.finishedDDLTs != lastMarker && (last || r.IntN(3) == 0) {
			checkpoint(true)
		}
		if !last && r.IntN(4) != 0 {
			continue
		}
		cut := r.IntN(len(history))
		t.Logf("GC after %d of %d jobs", cut+1, len(history))
		live.doGc(t.Context(), history[cut].ts)
		require.Equal(t, history[cut].ts, live.gcTs)
		history = history[cut+1:]
		checkCatalogSQL(t, h, stream.finishedDDLTs, live, liveSink, true)
		replayRecovery(t, h, live, history)
	}
}

func advanceRecovery(t *testing.T, s *keyspaceSchemaStore, ts uint64) {
	t.Helper()
	s.pendingResolvedTs.Store(ts)
	s.tryUpdateResolvedTs()
	if failure := s.failure.Load(); failure != nil {
		t.Fatal(failure.err)
	}
	require.Equal(t, ts, s.resolvedTs.Load())
}

type recoveryJob struct {
	ts   uint64
	data []byte
}

// Rebuild from the GC snapshot. Deliver the suffix backwards
// with duplicates before publishing its resolved timestamp.
func replayRecovery(t *testing.T, h *commonEvent.EventTestHelper, live *persistentStorage, history []recoveryJob) {
	t.Helper()
	p := newPersistentStorage(t.Context(), t.TempDir(), 0, nil, h.Storage())
	defer p.close()
	require.NoError(t, p.initialize(t.Context(), live.gcTs))
	s := &keyspaceSchemaStore{ctx: t.Context(), pdClock: pdutil.NewClock4Test(), dataStorage: p, unsortedCache: newDDLCache()}
	initial, err := p.getAllPhysicalTables(live.gcTs, nil, nil)
	require.NoError(t, err)
	var schemas []*heartbeatpb.SchemaInfo
	for _, table := range initial {
		schemas = append(schemas, &heartbeatpb.SchemaInfo{
			SchemaID: table.SchemaID, SchemaName: table.SchemaName,
			Tables: []*heartbeatpb.TableInfo{{TableID: table.TableID, TableName: table.TableName}},
		})
	}
	sink := commonEvent.NewTableSchemaStore(schemas, common.MysqlSinkType, true)
	for _, record := range slices.Backward(history) {
		job := &model.Job{}
		require.NoError(t, job.Decode(record.data))
		event := DDLJobWithCommitTs{Job: job, CommitTs: job.BinlogInfo.FinishedTS}
		s.writeDDLEvent(event)
		s.writeDDLEvent(event)
	}
	ts := live.getUpperBound().ResolvedTs
	if len(history) > 1 {
		// Deliver a stale retry after the first watermark, not just
		// duplicate entries that the unsorted cache can coalesce.
		advanceRecovery(t, s, history[0].ts)
		first := &model.Job{}
		require.NoError(t, first.Decode(history[0].data))
		s.writeDDLEvent(DDLJobWithCommitTs{Job: first, CommitTs: history[0].ts})
	}
	advanceRecovery(t, s, ts)
	for _, record := range history {
		replayCatalogSchedule(t, p, sink, record.ts)
	}
	require.Equal(t, live.tableMap, p.tableMap)
	require.Equal(t, live.partitionMap, p.partitionMap)
	require.Equal(t, live.tablesDDLHistory, p.tablesDDLHistory)
	require.Equal(t, live.tableTriggerDDLHistory, p.tableTriggerDDLHistory)
	checkCatalogSQL(t, h, ts, p, sink, true)
	// The two paths share a GC boundary, so restored start timestamps
	// and split eligibility must agree as well as physical ownership.
	want, err := live.getAllPhysicalTables(ts, nil, nil)
	require.NoError(t, err)
	got, err := p.getAllPhysicalTables(ts, nil, nil)
	require.NoError(t, err)
	require.ElementsMatch(t, want, got)
}

// A table can leave the catalog for a BR schema and return under the
// same physical ID. A lagging reader must still see the deleted interval.
func TestRenameThroughSystemSchema(t *testing.T) {
	h := commonEvent.NewEventTestHelperWithPrivateStore(t)
	defer h.Close()
	dir := t.TempDir()
	p := newPersistentStorageForTest(dir, nil)
	defer func() { require.NoError(t, p.close()) }()
	exec := catalogDDLExecutor(t, h, p)
	exec("CREATE DATABASE cdc_shop")
	exec("CREATE DATABASE __tidb_br_temporary_mysql")
	create := exec("CREATE TABLE cdc_shop.a(id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2")
	ids := catalogPhysicalIDs(create.BinlogInfo.TableInfo)
	for _, id := range ids {
		require.NoError(t, p.registerTable(id, create.BinlogInfo.FinishedTS))
	}
	removed := exec("RENAME TABLE cdc_shop.a TO __tidb_br_temporary_mysql.tmp").BinlogInfo.FinishedTS
	f := buildTableFilterByNameForTest("*", "*")
	tables, err := p.getAllPhysicalTables(removed, f, nil)
	require.NoError(t, err)
	require.Empty(t, tables)
	events, err := p.fetchTableTriggerDDLEvents(f, nil, removed-1, removed, 2)
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.NoError(t, events[0].GetError())
	require.True(t, events[0].NotSync)
	require.NotNil(t, events[0].NeedDroppedTables)
	require.ElementsMatch(t, ids, events[0].NeedDroppedTables.TableIDs)
	returned := exec("RENAME TABLE __tidb_br_temporary_mysql.tmp TO cdc_shop.b").BinlogInfo.FinishedTS
	check := func() {
		t.Helper()
		for _, id := range ids {
			previous, err := p.getTableInfoAtTs(id, removed-1)
			require.NoError(t, err)
			require.Equal(t, "a", previous.GetTableName())
			_, err = p.getTableInfoAtTs(id, removed)
			require.ErrorAs(t, err, new(*TableDeletedError))
			current, err := p.getTableInfoAtTs(id, returned)
			require.NoError(t, err)
			require.Equal(t, "b", current.GetTableName())
		}
	}
	check()
	require.NoError(t, p.close())
	p = loadPersistentStorageFromPathForTest(dir, returned)
	for _, id := range ids {
		require.NoError(t, p.registerTable(id, create.BinlogInfo.FinishedTS))
	}
	check()
}
