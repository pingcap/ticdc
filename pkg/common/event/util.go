// Copyright 2021 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	 http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package event

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/log"
	"github.com/pingcap/ticdc/pkg/common"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/filter"
	ticonfig "github.com/pingcap/tidb/pkg/config"
	tiddl "github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/domain"
	tidbexecutor "github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	timodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	// NOTE: Do not remove the `test_driver` import.
	// For details, refer to: https://github.com/pingcap/parser/issues/43
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/oracle"
	"go.uber.org/zap"
)

const disableTiDBDistTaskFailpoint = "github.com/pingcap/tidb/pkg/domain/MockDisableDistTask"

// CAUTION:
// ALL METHODS IN THIS FILE ARE FOR TESTING ONLY!!!
// DO NOT USE THEM IN OTHER PLACES.

// EventTestHelper is a test helper for generating test events
type EventTestHelper struct {
	t       testing.TB
	tk      *testkit.TestKit
	storage kv.Storage
	domain  *domain.Domain
	mounter Mounter

	originalEnableDistTask bool

	// privateStore reports that the helper owns its store instead of using the
	// store shared by the helpers of this test binary.
	privateStore bool

	tableInfos map[string]*common.TableInfo
	// each partition table's partition ID, Name -> ID.
	partitionIDs map[string]map[string]int64
}

// Bootstrapping a mockstore (session.BootstrapSession) is what makes this helper
// expensive: it creates and populates the TiDB system tables, which takes
// seconds. A test binary creates hundreds of helpers, so they share one
// bootstrapped store. That domain has to stay alive while the helpers are: it
// owns the DDL worker, and closing it while later helpers still run DDL ends up
// waiting for a DDL owner that never comes back. Helpers that are alive at the
// same time (a test that keeps a helper while a subtest creates another one, or
// parallel tests) get a store of their own instead, because sharing the store
// means sharing the schemas.
var (
	sharedStoreMu sync.Mutex
	sharedStore   kv.Storage
	sharedDomain  *domain.Domain
	// liveHelpers counts the helpers that are not closed yet.
	liveHelpers int
)

// takeHelperStore bootstraps the store for a new helper and counts the helper as
// live. private reports that the store and the domain belong to this helper
// alone and have to be closed by it.
func takeHelperStore(t testing.TB, forcePrivate bool) (store kv.Storage, dom *domain.Domain, private bool) {
	sharedStoreMu.Lock()
	if forcePrivate && liveHelpers == 0 {
		// Starting a TiDB domain replaces global system variable callbacks.
		// Stop the idle domain first so its background refresh cannot read
		// the callbacks while the new domain replaces them.
		closeSharedEventTestStoreLocked()
	}
	liveHelpers++
	first := liveHelpers == 1 && !forcePrivate
	sharedStoreMu.Unlock()

	if !first {
		privateStore, err := mockstore.NewMockStore()
		require.NoError(t, err)
		privateDomain, err := session.BootstrapSession(privateStore)
		require.NoError(t, err)
		return privateStore, privateDomain, true
	}

	sharedStoreMu.Lock()
	defer sharedStoreMu.Unlock()
	if sharedStore == nil {
		store, err := mockstore.NewMockStore()
		require.NoError(t, err)
		sharedStore = store
	}
	if sharedDomain == nil {
		dom, err := session.BootstrapSession(sharedStore)
		require.NoError(t, err)
		sharedDomain = dom
	}
	return sharedStore, sharedDomain, false
}

// NewEventTestHelperWithTimeZone creates a SchemaTestHelper with time zone
func NewEventTestHelperWithTimeZone(t testing.TB, tz *time.Location) *EventTestHelper {
	return newEventTestHelper(t, tz, false)
}

// NewEventTestHelperWithPrivateStore creates a SchemaTestHelper with a store of
// its own. Use it for a test that writes to the system tables or that breaks the
// store in a way the next helper would notice, because the helpers of a test
// binary otherwise share one store.
func NewEventTestHelperWithPrivateStore(t testing.TB) *EventTestHelper {
	return newEventTestHelper(t, time.Local, true)
}

func newEventTestHelper(t testing.TB, tz *time.Location, privateStore bool) *EventTestHelper {
	store, dom, private := takeHelperStore(t, privateStore)
	ticonfig.UpdateGlobal(func(conf *ticonfig.Config) {
		conf.AlterPrimaryKey = true
	})
	vardef.SetSchemaLease(time.Second)
	session.DisableStats4Test()

	// EventTestHelper executes TiDB DDL only to synthesize CDC test events.
	// mockstore does not provide managed dist task nodes, so keep reorg DDLs
	// off the dist task path and skip the bootstrap DXF loop when failpoints are active.
	originalEnableDistTask := vardef.EnableDistTask.Load()
	vardef.EnableDistTask.Store(false)
	require.NoError(t, failpoint.Enable(disableTiDBDistTaskFailpoint, "return(true)"))
	defer func() {
		require.NoError(t, failpoint.Disable(disableTiDBDistTaskFailpoint))
	}()

	dom.SetStatsUpdating(true)
	tk := testkit.NewTestKit(t, store)

	helper := &EventTestHelper{
		t:                      t,
		tk:                     tk,
		storage:                store,
		privateStore:           private,
		domain:                 dom,
		mounter:                NewMounter(tz, config.GetDefaultReplicaConfig().Integrity),
		originalEnableDistTask: originalEnableDistTask,
		tableInfos:             make(map[string]*common.TableInfo),
		partitionIDs:           make(map[string]map[string]int64),
	}
	if !private {
		// A previous helper may have left schemas behind in the shared store,
		// so start from the schemas a freshly bootstrapped store has.
		helper.dropUserSchemas()
	}
	return helper
}

// CloseSharedEventTestStore releases the shared domain and mock store before
// the test binary checks for leaked goroutines.
func CloseSharedEventTestStore() {
	sharedStoreMu.Lock()
	defer sharedStoreMu.Unlock()
	closeSharedEventTestStoreLocked()
}

func closeSharedEventTestStoreLocked() {
	if sharedDomain != nil {
		sharedDomain.Close()
		sharedDomain = nil
	}
	if sharedStore != nil {
		sharedStore.Close() //nolint:errcheck
		sharedStore = nil
	}
}

// NewEventTestHelper creates a SchemaTestHelper
func NewEventTestHelper(t testing.TB) *EventTestHelper {
	return NewEventTestHelperWithTimeZone(t, time.Local)
}

func (s *EventTestHelper) ApplyJob(job *timodel.Job) {
	if job.BinlogInfo != nil && len(job.BinlogInfo.MultipleTableInfos) > 0 {
		for _, tableInfo := range job.BinlogInfo.MultipleTableInfos {
			s.storeTableInfo(job.SchemaName, tableInfo)
		}
		if job.BinlogInfo.TableInfo == nil {
			return
		}
	}

	var tableInfo *timodel.TableInfo
	if job.BinlogInfo != nil && job.BinlogInfo.TableInfo != nil {
		tableInfo = job.BinlogInfo.TableInfo
	} else {
		// Just retrieve the schema name for a DDL job that does not contain TableInfo.
		// Currently supported by cdc are: ActionCreateSchema, ActionDropSchema,
		// and ActionModifySchemaCharsetAndCollate.
		tableInfo = &timodel.TableInfo{
			Version: uint16(job.BinlogInfo.FinishedTS),
		}
	}

	s.storeTableInfo(job.SchemaName, tableInfo)
}

func (s *EventTestHelper) storeTableInfo(schemaName string, tableInfo *timodel.TableInfo) {
	info := common.WrapTableInfo(schemaName, tableInfo)
	if info == nil {
		return
	}
	key := toTableInfosKey(info.GetSchemaName(), info.GetTableName())
	if tableInfo.Partition != nil {
		if _, ok := s.partitionIDs[key]; !ok {
			s.partitionIDs[key] = make(map[string]int64)
		}
		for _, partition := range tableInfo.Partition.Definitions {
			s.partitionIDs[key][partition.Name.O] = partition.ID
		}
	}
	log.Info("store table info", zap.String("jobKey", key))
	s.tableInfos[key] = info
}

func (s *EventTestHelper) GetModelTableInfo(job *timodel.Job) *timodel.TableInfo {
	return job.BinlogInfo.TableInfo
}

func (s *EventTestHelper) GetTableInfo(job *timodel.Job) *common.TableInfo {
	table := ""
	if job.BinlogInfo != nil && job.BinlogInfo.TableInfo != nil {
		table = job.BinlogInfo.TableInfo.Name.O
	}
	key := toTableInfosKey(job.SchemaName, table)
	log.Info("apply job", zap.String("jobKey", key), zap.Any("job", job))
	return s.tableInfos[key]
}

// DDL2Job executes the DDL stmt and returns the DDL job
func (s *EventTestHelper) DDL2Job(ddl string) *timodel.Job {
	requireSingleDDLStmt(s.t, ddl)

	// EventTestHelper uses mockstore only to synthesize CDC test events from TiDB DDL jobs.
	// In TiDB NextGen, reorg DDLs such as ADD INDEX and REORGANIZE PARTITION calculate
	// DXF resources through managed dist task nodes. mockstore has no such nodes, so run
	// the helper DDL in TiDB's bootstrap/upgrade test mode. TiDB upstream uses the same
	// sessionctx.Initing marker in bootstrap tests to avoid NextGen resource calculation.
	s.tk.Session().SetValue(sessionctx.Initing, true)
	defer s.tk.Session().ClearValue(sessionctx.Initing)
	vardef.EnableDistTask.Store(false)
	s.tk.MustExec(ddl)
	jobs, err := tiddl.GetLastNHistoryDDLJobs(s.GetCurrentMeta(), 1)
	require.Nil(s.t, err)
	require.Len(s.t, jobs, 1)
	// Set State from Synced to Done.
	// Because jobs are put to history queue after TiDB alter its state from
	// Done to Synced.
	jobs[0].State = timodel.JobStateDone
	res := jobs[0]

	if res.Type == timodel.ActionExchangeTablePartition {
		upperQuery := strings.ToUpper(res.Query)
		idx1 := strings.Index(upperQuery, "EXCHANGE PARTITION") + len("EXCHANGE PARTITION")
		idx2 := strings.Index(upperQuery, "WITH TABLE")

		// Note that partition name should be parsed from original query, not the upperQuery.
		partName := strings.TrimSpace(res.Query[idx1:idx2])
		partName = common.UnquoteName(partName)
		res.Query = fmt.Sprintf("ALTER TABLE `%s`.`%s` EXCHANGE PARTITION `%s` WITH TABLE `%s`.`%s`",
			res.InvolvingSchemaInfo[0].Database, res.InvolvingSchemaInfo[0].Table, partName, res.SchemaName, res.TableName)

		if strings.HasSuffix(upperQuery, "WITHOUT VALIDATION") {
			res.Query += " WITHOUT VALIDATION"
		}
	}

	s.ApplyJob(res)
	if res.Type != timodel.ActionRenameTables {
		return res
	}

	// the RawArgs field in job fetched from tidb snapshot meta is incorrent,
	// so we manually construct `job.RawArgs` to do the workaround.
	// we assume the old schema name is same as the new schema name here.
	// for example, "ALTER TABLE RENAME test.t1 TO test.t1, test.t2 to test.t22", schema name is "test"
	schema := strings.Split(strings.Split(strings.Split(res.Query, ",")[1], " ")[1], ".")[0]
	tableNum := len(res.BinlogInfo.MultipleTableInfos)
	oldSchemaIDs := make([]int64, tableNum)
	for i := 0; i < tableNum; i++ {
		oldSchemaIDs[i] = res.SchemaID
	}
	oldTableIDs := make([]int64, tableNum)
	for i := 0; i < tableNum; i++ {
		oldTableIDs[i] = res.BinlogInfo.MultipleTableInfos[i].ID
	}
	newTableNames := make([]ast.CIStr, tableNum)
	for i := 0; i < tableNum; i++ {
		newTableNames[i] = res.BinlogInfo.MultipleTableInfos[i].Name
	}
	oldSchemaNames := make([]ast.CIStr, tableNum)
	for i := 0; i < tableNum; i++ {
		oldSchemaNames[i] = ast.NewCIStr(schema)
	}
	newSchemaIDs := oldSchemaIDs

	args := []interface{}{
		oldSchemaIDs, newSchemaIDs,
		newTableNames, oldTableIDs, oldSchemaNames,
	}
	rawArgs, err := json.Marshal(args)
	require.NoError(s.t, err)
	res.RawArgs = rawArgs
	return res
}

func (s *EventTestHelper) DDL2Event(ddl string) *DDLEvent {
	job := s.DDL2Job(ddl)
	return s.job2Event(job)
}

// BatchCreateTableDDLs2Event executes CREATE TABLE DDLs through TiDB's batch
// create table path and returns the resulting ActionCreateTables event.
// TiDB only merges CREATE TABLE jobs in the same schema:
// https://github.com/pingcap/tidb/blob/8f2630e53d5d/pkg/ddl/job_submitter.go#L152-L159
func (s *EventTestHelper) BatchCreateTableDDLs2Event(schema string, ddls ...string) *DDLEvent {
	require.NotEmpty(s.t, ddls)

	tableInfos := make([]*timodel.TableInfo, 0, len(ddls))
	queries, err := SplitQueries(strings.Join(ddls, ";"))
	require.NoError(s.t, err)
	for _, ddl := range ddls {
		requireSingleDDLStmt(s.t, ddl)

		stmt, err := parser.New().ParseOneStmt(ddl, "", "")
		require.NoError(s.t, err)
		createStmt, ok := stmt.(*ast.CreateTableStmt)
		require.True(s.t, ok)

		tableSchema := createStmt.Table.Schema.O
		if tableSchema != "" {
			require.Equal(s.t, schema, tableSchema)
		}
		tableInfo, err := tiddl.MockTableInfo(s.tk.Session(), createStmt, 0)
		require.NoError(s.t, err)
		tableInfos = append(tableInfos, tableInfo)
	}

	s.tk.Session().SetValue(sessionctx.Initing, true)
	defer s.tk.Session().ClearValue(sessionctx.Initing)
	err = tidbexecutor.BRIECreateTables(s.tk.Session(), map[string][]*timodel.TableInfo{
		schema: tableInfos,
	}, "")
	require.NoError(s.t, err)

	jobs, err := tiddl.GetLastNHistoryDDLJobs(s.GetCurrentMeta(), 1)
	require.Nil(s.t, err)
	require.Len(s.t, jobs, 1)
	jobs[0].State = timodel.JobStateDone
	require.Equal(s.t, timodel.ActionCreateTables, jobs[0].Type)
	jobs[0].Query = strings.Join(queries, "")

	s.ApplyJob(jobs[0])
	return s.job2Event(jobs[0])
}

func (s *EventTestHelper) job2Event(job *timodel.Job) *DDLEvent {
	var info *common.TableInfo
	if job.BinlogInfo != nil && job.BinlogInfo.TableInfo != nil {
		info = s.GetTableInfo(job)
	}
	ddlEvent := &DDLEvent{
		Version:    DDLEventVersion1,
		SchemaID:   job.SchemaID,
		SchemaName: job.SchemaName,
		TableName:  job.TableName,
		Query:      job.Query,
		Type:       byte(job.Type),
		TableInfo:  info,
		StartTs:    job.StartTS,
		FinishedTs: job.BinlogInfo.FinishedTS,
	}
	s.fillDDLEventMetadata(ddlEvent, job)
	return ddlEvent
}

func requireSingleDDLStmt(t testing.TB, ddl string) {
	stmts, _, err := parser.New().Parse(ddl, "", "")
	require.NoError(t, err)
	require.Len(t, stmts, 1)
}

func (s *EventTestHelper) fillDDLEventMetadata(ddlEvent *DDLEvent, job *timodel.Job) {
	switch job.Type {
	case timodel.ActionDropSchema:
		ddlEvent.TableNameChange = &TableNameChange{DropDatabaseName: ddlEvent.SchemaName}
	case timodel.ActionCreateTable:
		ddlEvent.TableNameChange = &TableNameChange{
			AddName: []SchemaTableName{{SchemaName: ddlEvent.SchemaName, TableName: ddlEvent.TableName}},
		}
		s.fillCreateTableLikeBlockedTableNames(ddlEvent, job)
	case timodel.ActionRecoverTable:
		ddlEvent.TableNameChange = &TableNameChange{
			AddName: []SchemaTableName{{SchemaName: ddlEvent.SchemaName, TableName: ddlEvent.TableName}},
		}
	case timodel.ActionCreateTables:
		s.fillCreateTablesEventMetadata(ddlEvent, job)
	case timodel.ActionDropTable:
		ddlEvent.TableNameChange = &TableNameChange{
			DropName: []SchemaTableName{{SchemaName: ddlEvent.SchemaName, TableName: ddlEvent.TableName}},
		}
		ddlEvent.BlockedTableNames = []SchemaTableName{{SchemaName: ddlEvent.SchemaName, TableName: ddlEvent.TableName}}
	case timodel.ActionRenameTable:
		s.fillRenameTableEventMetadata(ddlEvent)
	case timodel.ActionRenameTables:
		s.fillRenameTablesEventMetadata(ddlEvent, job)
	case timodel.ActionCreateView:
		s.normalizeCreateViewQueryWithStoredSelect(ddlEvent)
	case timodel.ActionCreateSchema, timodel.ActionModifySchemaCharsetAndCollate,
		timodel.ActionDropView:
	default:
		if ddlEvent.SchemaName != "" && ddlEvent.TableName != "" {
			ddlEvent.BlockedTableNames = []SchemaTableName{{SchemaName: ddlEvent.SchemaName, TableName: ddlEvent.TableName}}
		}
	}
}

// fillCreateTableLikeBlockedTableNames populates BlockedTableNames for a
// CREATE TABLE ... LIKE event. It first checks the query for an explicit
// refer schema, then falls back to job.InvolvingSchemaInfo, and finally to
// the event SchemaName. When the refer schema differs from the event schema,
// it rewrites the query to include the qualified schema name so that
// downstream routing can correctly resolve the cross-schema reference.
func (s *EventTestHelper) fillCreateTableLikeBlockedTableNames(ddlEvent *DDLEvent, job *timodel.Job) {
	stmt, err := parser.New().ParseOneStmt(ddlEvent.Query, "", "")
	require.NoError(s.t, err)

	createStmt, ok := stmt.(*ast.CreateTableStmt)
	if !ok || createStmt.ReferTable == nil {
		return
	}

	refSchema := createStmt.ReferTable.Schema.O
	if refSchema == "" {
		refSchema = findCreateTableLikeReferSchema(job, ddlEvent.SchemaName, ddlEvent.TableName, createStmt.ReferTable.Name.O)
	}
	if refSchema == "" && createStmt.Table != nil && createStmt.Table.Schema.O == "" {
		refSchema = ddlEvent.SchemaName
	}
	if refSchema == "" {
		return
	}
	if createStmt.ReferTable.Schema.O == "" && !strings.EqualFold(refSchema, ddlEvent.SchemaName) {
		createStmt.ReferTable.Schema = ast.NewCIStr(refSchema)
		query, err := Restore(createStmt)
		require.NoError(s.t, err)
		ddlEvent.Query = query
	}
	ddlEvent.BlockedTableNames = []SchemaTableName{{
		SchemaName: refSchema,
		TableName:  createStmt.ReferTable.Name.O,
	}}
}

func (s *EventTestHelper) normalizeCreateViewQueryWithStoredSelect(ddlEvent *DDLEvent) {
	if ddlEvent.TableInfo == nil || ddlEvent.TableInfo.View == nil {
		return
	}

	query, err := NormalizeCreateViewQueryWithStoredSelect(
		ddlEvent.Query,
		ddlEvent.TableInfo.View.SelectStmt,
		ddlEvent.SchemaName,
		nil,
	)
	require.NoError(s.t, err)
	ddlEvent.Query = query
}

// findCreateTableLikeReferSchema resolves the source schema for CREATE TABLE
// ... LIKE by inspecting job.InvolvingSchemaInfo.
//
// Example — "CREATE TABLE extra.t2 LIKE t1" with session in db1:
//
//	InvolvingSchemaInfo = [
//	    {Database: "extra", Table: "t2"},               // target (exclusive)
//	    {Database: "db1",   Table: "t1", SharedInvolving}, // refer source
//	]
//	→ returns "db1" (SharedInvolving match on table "t1")
//
// SharedInvolving entries are preferred because TiDB marks the LIKE source
// table with this mode. Without the mode check, the DDL target table may be
// mistaken for the refer table when both happen to share the same name.
func findCreateTableLikeReferSchema(job *timodel.Job, targetSchema, targetTable, referTable string) string {
	for _, info := range job.InvolvingSchemaInfo {
		if info.Mode == timodel.SharedInvolving && strings.EqualFold(info.Table, referTable) {
			return info.Database
		}
	}
	for _, info := range job.InvolvingSchemaInfo {
		if !strings.EqualFold(info.Table, referTable) {
			continue
		}
		if strings.EqualFold(info.Database, targetSchema) && strings.EqualFold(info.Table, targetTable) {
			continue
		}
		return info.Database
	}
	return ""
}

func (s *EventTestHelper) fillCreateTablesEventMetadata(ddlEvent *DDLEvent, job *timodel.Job) {
	tableInfos := wrapMultipleTableInfos(job.SchemaName, job.BinlogInfo.MultipleTableInfos)
	ddlEvent.MultipleTableInfos = tableInfos
	ddlEvent.TableNameChange = &TableNameChange{
		AddName: make([]SchemaTableName, 0, len(tableInfos)),
	}
	for _, tableInfo := range tableInfos {
		ddlEvent.TableNameChange.AddName = append(ddlEvent.TableNameChange.AddName, SchemaTableName{
			SchemaName: tableInfo.GetSchemaName(),
			TableName:  tableInfo.GetTableName(),
		})
	}
}

func (s *EventTestHelper) fillRenameTableEventMetadata(ddlEvent *DDLEvent) {
	pairs := s.parseRenameTablePairs(ddlEvent.Query, ddlEvent.SchemaName)
	require.Len(s.t, pairs, 1)

	pair := pairs[0]
	ddlEvent.ExtraSchemaName = pair.oldSchemaName
	ddlEvent.ExtraTableName = pair.oldTableName
	ddlEvent.SchemaName = pair.newSchemaName
	ddlEvent.TableName = pair.newTableName
	ddlEvent.BlockedTableNames = []SchemaTableName{{SchemaName: pair.oldSchemaName, TableName: pair.oldTableName}}
	ddlEvent.TableNameChange = &TableNameChange{
		AddName:  []SchemaTableName{{SchemaName: pair.newSchemaName, TableName: pair.newTableName}},
		DropName: []SchemaTableName{{SchemaName: pair.oldSchemaName, TableName: pair.oldTableName}},
	}
}

func (s *EventTestHelper) fillRenameTablesEventMetadata(ddlEvent *DDLEvent, job *timodel.Job) {
	pairs := s.parseRenameTablePairs(ddlEvent.Query, ddlEvent.SchemaName)
	require.Len(s.t, pairs, len(job.BinlogInfo.MultipleTableInfos))

	ddlEvent.MultipleTableInfos = make([]*common.TableInfo, 0, len(job.BinlogInfo.MultipleTableInfos))
	ddlEvent.BlockedTableNames = make([]SchemaTableName, 0, len(pairs))
	ddlEvent.TableNameChange = &TableNameChange{
		AddName:  make([]SchemaTableName, 0, len(pairs)),
		DropName: make([]SchemaTableName, 0, len(pairs)),
	}
	for i, pair := range pairs {
		ddlEvent.MultipleTableInfos = append(
			ddlEvent.MultipleTableInfos,
			common.WrapTableInfo(pair.newSchemaName, job.BinlogInfo.MultipleTableInfos[i]),
		)
		ddlEvent.BlockedTableNames = append(ddlEvent.BlockedTableNames, SchemaTableName{
			SchemaName: pair.oldSchemaName,
			TableName:  pair.oldTableName,
		})
		ddlEvent.TableNameChange.AddName = append(ddlEvent.TableNameChange.AddName, SchemaTableName{
			SchemaName: pair.newSchemaName,
			TableName:  pair.newTableName,
		})
		ddlEvent.TableNameChange.DropName = append(ddlEvent.TableNameChange.DropName, SchemaTableName{
			SchemaName: pair.oldSchemaName,
			TableName:  pair.oldTableName,
		})
	}
}

type renameTableNamePair struct {
	oldSchemaName string
	oldTableName  string
	newSchemaName string
	newTableName  string
}

func (s *EventTestHelper) parseRenameTablePairs(query string, defaultSchema string) []renameTableNamePair {
	stmt, err := parser.New().ParseOneStmt(query, "", "")
	require.NoError(s.t, err)

	switch renameStmt := stmt.(type) {
	case *ast.RenameTableStmt:
		pairs := make([]renameTableNamePair, 0, len(renameStmt.TableToTables))
		for _, tableToTable := range renameStmt.TableToTables {
			pairs = append(pairs, buildRenameTableNamePair(
				tableToTable.OldTable,
				tableToTable.NewTable,
				defaultSchema,
			))
		}
		return pairs
	case *ast.AlterTableStmt:
		pairs := make([]renameTableNamePair, 0, 1)
		for _, spec := range renameStmt.Specs {
			if spec.Tp != ast.AlterTableRenameTable {
				continue
			}
			pairs = append(pairs, buildRenameTableNamePair(renameStmt.Table, spec.NewTable, defaultSchema))
		}
		require.NotEmpty(s.t, pairs)
		return pairs
	default:
		require.Failf(s.t, "unexpected rename table statement", "query: %s, stmt: %T", query, stmt)
		return nil
	}
}

func buildRenameTableNamePair(oldTable, newTable *ast.TableName, defaultSchema string) renameTableNamePair {
	oldSchemaName := oldTable.Schema.O
	if oldSchemaName == "" {
		oldSchemaName = defaultSchema
	}
	newSchemaName := newTable.Schema.O
	if newSchemaName == "" {
		newSchemaName = oldSchemaName
	}
	return renameTableNamePair{
		oldSchemaName: oldSchemaName,
		oldTableName:  oldTable.Name.O,
		newSchemaName: newSchemaName,
		newTableName:  newTable.Name.O,
	}
}

func wrapMultipleTableInfos(schemaName string, tableInfos []*timodel.TableInfo) []*common.TableInfo {
	if len(tableInfos) == 0 {
		return nil
	}

	wrapped := make([]*common.TableInfo, 0, len(tableInfos))
	for _, tableInfo := range tableInfos {
		wrapped = append(wrapped, common.WrapTableInfo(schemaName, tableInfo))
	}
	return wrapped
}

func (s *EventTestHelper) DML2BatchEvent(schema, table string, dmls ...string) *BatchDMLEvent {
	key := toTableInfosKey(schema, table)
	log.Info("dml2batchEvent", zap.String("key", key))
	tableInfo, ok := s.tableInfos[key]
	require.True(s.t, ok)
	batchDMLEvent := NewBatchDMLEvent()
	did := common.NewDispatcherID()
	ts := tableInfo.GetUpdateTS()
	physicalTableID := tableInfo.TableName.TableID
	for _, dml := range dmls {
		dmlEvent := NewDMLEvent(did, physicalTableID, ts-1, ts+1, tableInfo)
		_ = batchDMLEvent.AppendDMLEvent(dmlEvent)
		rawKvs := s.DML2RawKv(physicalTableID, ts, dml)
		for _, rawKV := range rawKvs {
			err := dmlEvent.AppendRow(rawKV, s.mounter.DecodeToChunk, nil, filter.DMLFilterContext{})
			require.NoError(s.t, err)
		}
	}
	return batchDMLEvent
}

func (s *EventTestHelper) DML2Event4PartitionTable(schema, table, partition, dml string) *DMLEvent {
	key := toTableInfosKey(schema, table)
	tableInfo, ok := s.tableInfos[key]
	require.True(s.t, ok)

	did := common.NewDispatcherID()
	ts := tableInfo.GetUpdateTS()
	physicalTableID := s.partitionIDs[key][partition]
	dmlEvent := NewDMLEvent(did, physicalTableID, ts-1, ts+1, tableInfo)
	dmlEvent.SetRows(chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1))
	rawKvs := s.DML2RawKv(physicalTableID, ts, dml)
	for _, rawKV := range rawKvs {
		err := dmlEvent.AppendRow(rawKV, s.mounter.DecodeToChunk, nil, filter.DMLFilterContext{})
		require.NoError(s.t, err)
	}
	return dmlEvent
}

// DML2Event execute the dml(s) and return the corresponding DMLEvent.
// Note:
// 1. It dose not support `delete` since the key value cannot be found
// after the query executed.
// 2. You must execute create table statement before calling this function.
// 3. You must set the preRow of the DMLEvent by yourself, since we can not get it from TiDB.
func (s *EventTestHelper) DML2Event(schema, table string, dmls ...string) *DMLEvent {
	key := toTableInfosKey(schema, table)
	tableInfo, ok := s.tableInfos[key]
	require.True(s.t, ok)
	did := common.NewDispatcherID()
	ts := tableInfo.GetUpdateTS()
	physicalTableID := tableInfo.TableName.TableID
	dmlEvent := NewDMLEvent(did, physicalTableID, ts-1, ts+1, tableInfo)
	dmlEvent.SetRows(chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1))

	rawKvs := s.DML2RawKv(physicalTableID, ts, dmls...)
	for _, rawKV := range rawKvs {
		err := dmlEvent.AppendRow(rawKV, s.mounter.DecodeToChunk, nil, filter.DMLFilterContext{})
		require.NoError(s.t, err)
	}
	return dmlEvent
}

func (s *EventTestHelper) DML2UpdateEvent(schema, table string, dml ...string) (*DMLEvent, *common.RawKVEntry) {
	if len(dml) != 2 {
		log.Fatal("DML2UpdateEvent must have 2 dml statements, the first one is insert, the second one is update", zap.Any("dml", dml))
	}

	lowerInsert := strings.ToLower(dml[0])
	lowerUpdate := strings.ToLower(dml[1])

	if !strings.Contains(lowerInsert, "insert") || !strings.Contains(lowerUpdate, "update") {
		log.Fatal("DML2UpdateEvent must have 2 dml statements, the first one is insert, the second one is update", zap.Any("dml", dml))
	}

	key := toTableInfosKey(schema, table)
	tableInfo, ok := s.tableInfos[key]
	require.True(s.t, ok)
	did := common.NewDispatcherID()
	ts := tableInfo.GetUpdateTS()
	physicalTableID := tableInfo.TableName.TableID
	dmlEvent := NewDMLEvent(did, physicalTableID, ts-1, ts+1, tableInfo)
	dmlEvent.SetRows(chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1))

	rawKvs := s.DML2RawKv(physicalTableID, ts, dml...)

	raw := &common.RawKVEntry{
		OpType:      common.OpTypePut,
		KeyLen:      uint32(len(rawKvs[1].Key)),
		ValueLen:    uint32(len(rawKvs[1].Value)),
		OldValueLen: uint32(len(rawKvs[0].Value)),
		Key:         rawKvs[1].Key,
		Value:       rawKvs[1].Value,
		OldValue:    rawKvs[0].Value,
		StartTs:     rawKvs[0].StartTs,
		CRTs:        rawKvs[1].CRTs,
	}

	err := dmlEvent.AppendRow(raw, s.mounter.DecodeToChunk, nil, filter.DMLFilterContext{})
	require.NoError(s.t, err)

	return dmlEvent, raw
}

// DML2DeleteEvent use a insert event to generate the delete event for this event
func (s *EventTestHelper) DML2DeleteEvent(schema, table string, dml string, deleteDml string) *DMLEvent {
	if !strings.Contains(strings.ToLower(dml), "insert") {
		log.Fatal("event for DML2DeleteEvent must be insert", zap.Any("dml", dml))
	}

	if !strings.Contains(strings.ToLower(deleteDml), "delete") {
		log.Fatal("the 'deleteDml' parameter for DML2DeleteEvent must be a DELETE statement", zap.Any("deleteDml", deleteDml))
	}

	key := toTableInfosKey(schema, table)
	log.Info("dml2event", zap.String("key", key))
	tableInfo, ok := s.tableInfos[key]
	require.True(s.t, ok)
	did := common.NewDispatcherID()
	ts := tableInfo.GetUpdateTS()
	physicalTableID := tableInfo.TableName.TableID
	dmlEvent := NewDMLEvent(did, physicalTableID, ts-1, ts+1, tableInfo)
	dmlEvent.SetRows(chunk.NewChunkWithCapacity(tableInfo.GetFieldSlice(), 1))

	rawKv := s.DML2RawKv(physicalTableID, ts, dml)

	raw := &common.RawKVEntry{
		OpType:   common.OpTypeDelete,
		Key:      rawKv[0].Key,
		Value:    nil,
		OldValue: rawKv[0].Value,
		StartTs:  rawKv[0].StartTs,
		CRTs:     rawKv[0].CRTs,
	}
	err := dmlEvent.AppendRow(raw, s.mounter.DecodeToChunk, nil, filter.DMLFilterContext{})
	require.NoError(s.t, err)

	_ = s.DML2RawKv(physicalTableID, ts, deleteDml)

	return dmlEvent
}

// execute delete dml to clear the data record
func (s *EventTestHelper) ExecuteDeleteDml(schema, table string, dml string) {
	if !strings.Contains(strings.ToLower(dml), "delete") {
		log.Fatal("dml for ExecuteDeleteDml must be a DELETE statement", zap.Any("deleteDml", dml))
	}

	key := toTableInfosKey(schema, table)
	tableInfo, ok := s.tableInfos[key]
	require.True(s.t, ok)
	ts := tableInfo.GetUpdateTS()
	physicalTableID := tableInfo.TableName.TableID

	_ = s.DML2RawKv(physicalTableID, ts, dml)
}

func (s *EventTestHelper) DML2RawKv(physicalTableID int64, ddlFinishedTs uint64, dmls ...string) []*common.RawKVEntry {
	var rawKVs []*common.RawKVEntry
	for i, dml := range dmls {
		s.tk.MustExec(dml)
		key, value := s.getLastKeyValue(physicalTableID)
		rawKV := &common.RawKVEntry{
			OpType:   common.OpTypePut,
			Key:      key,
			Value:    value,
			OldValue: nil,
			StartTs:  ddlFinishedTs + uint64(i),
			CRTs:     ddlFinishedTs + uint64(i+1),
		}
		rawKVs = append(rawKVs, rawKV)
	}
	return rawKVs
}

func (s *EventTestHelper) getLastKeyValue(tableID int64) (key, value []byte) {
	txn, err := s.storage.Begin()
	require.NoError(s.t, err)
	defer txn.Rollback() //nolint:errcheck

	start, end, _ := common.GetKeyspaceTableRange(common.DefaultKeyspaceID, tableID)
	iter, err := txn.Iter(start, end)
	require.NoError(s.t, err)
	defer iter.Close()
	for iter.Valid() {
		key = iter.Key()
		value = iter.Value()
		err = iter.Next()
		require.NoError(s.t, err)
	}
	return key, value
}

// Storage returns the tikv storage
func (s *EventTestHelper) Storage() kv.Storage {
	return s.storage
}

// Tk returns the TestKit
func (s *EventTestHelper) Tk() *testkit.TestKit {
	return s.tk
}

// GetCurrentMeta return the current meta snapshot
func (s *EventTestHelper) GetCurrentMeta() meta.Reader {
	ver, err := s.storage.CurrentVersion(oracle.GlobalTxnScope)
	require.Nil(s.t, err)
	return meta.NewReader(s.storage.GetSnapshot(ver))
}

// Close closes the helper
func (s *EventTestHelper) Close() {
	sharedStoreMu.Lock()
	liveHelpers--
	sharedStoreMu.Unlock()
	if s.privateStore {
		s.domain.Close()
		s.storage.Close() //nolint:errcheck
	}
	// The domain of the shared store outlives the helpers, see takeHelperStore.
	vardef.EnableDistTask.Store(s.originalEnableDistTask)
}

// dropUserSchemas removes every schema that a test may have created, so that a
// helper taking over the shared store sees the schemas of a freshly
// bootstrapped store.
func (s *EventTestHelper) dropUserSchemas() {
	// The session of a fresh helper does not see the schemas yet (its schema
	// version is not loaded), so enumerate them through the domain infoschema.
	// A table in one schema may be referenced by a foreign key in another.
	// All user schemas are discarded here, so allow dropping either one first.
	s.tk.MustExec("set @@session.foreign_key_checks = 0")
	defer s.tk.MustExec("set @@session.foreign_key_checks = 1")
	for _, dbInfo := range s.domain.InfoSchema().AllSchemas() {
		name := dbInfo.Name.L
		if isSystemSchema(name) {
			continue
		}
		s.tk.MustExec("drop database if exists " + common.QuoteName(name))
	}
	s.tk.MustExec("create database if not exists test")
}

func isSystemSchema(name string) bool {
	switch strings.ToLower(name) {
	case "information_schema", "performance_schema", "metrics_schema", "mysql", "sys":
		return true
	}
	return false
}

func toTableInfosKey(schema, table string) string {
	return schema + "." + table
}

func Restore(stmt ast.StmtNode) (string, error) {
	if create, ok := stmt.(*ast.CreateTableStmt); ok {
		stmt = escapeCreateTableOptions(create)
	}
	var sb strings.Builder
	// translate TiDB feature to special comment
	restoreFlags := format.RestoreTiDBSpecialComment
	// escape the keyword
	restoreFlags |= format.RestoreNameBackQuotes
	// upper case keyword
	restoreFlags |= format.RestoreKeyWordUppercase
	// wrap string with single quote
	restoreFlags |= format.RestoreStringSingleQuotes
	// remove placement rule
	restoreFlags |= format.SkipPlacementRuleForRestore
	// force disable ttl
	restoreFlags |= format.RestoreWithTTLEnableOff
	err := stmt.Restore(format.NewRestoreCtx(restoreFlags, &sb))
	if err != nil {
		return "", errors.Trace(err)
	}
	return sb.String(), nil
}

// escapeCreateTableOptions escapes strings not handled by TiDB's ValueExpr
// driver. Copy the affected nodes so restoring a statement never mutates it.
func escapeCreateTableOptions(stmt *ast.CreateTableStmt) *ast.CreateTableStmt {
	result := *stmt
	result.Options = escapeTableOptions(stmt.Options)
	result.Cols = make([]*ast.ColumnDef, len(stmt.Cols))
	for i, column := range stmt.Cols {
		cloned := *column
		if column.Tp != nil && len(column.Tp.GetElems()) > 0 {
			cloned.Tp = column.Tp.Clone()
			elems := make([]string, len(column.Tp.GetElems()))
			for j, elem := range column.Tp.GetElems() {
				elems[j] = strings.ReplaceAll(elem, `\`, `\\`)
			}
			cloned.Tp.SetElems(elems)
		}
		result.Cols[i] = &cloned
	}
	result.Constraints = make([]*ast.Constraint, len(stmt.Constraints))
	for i, constraint := range stmt.Constraints {
		cloned := *constraint
		if constraint.Option != nil {
			option := *constraint.Option
			option.Comment = strings.ReplaceAll(option.Comment, `\`, `\\`)
			option.SecondaryEngineAttr = strings.ReplaceAll(option.SecondaryEngineAttr, `\`, `\\`)
			cloned.Option = &option
		}
		result.Constraints[i] = &cloned
	}
	if stmt.Partition != nil {
		partition := *stmt.Partition
		partition.Definitions = make([]*ast.PartitionDefinition, len(stmt.Partition.Definitions))
		for i, definition := range stmt.Partition.Definitions {
			cloned := *definition
			cloned.Options = escapeTableOptions(definition.Options)
			partition.Definitions[i] = &cloned
		}
		result.Partition = &partition
	}
	return &result
}

func escapeTableOptions(options []*ast.TableOption) []*ast.TableOption {
	result := make([]*ast.TableOption, len(options))
	for i, option := range options {
		cloned := *option
		switch option.Tp {
		case ast.TableOptionComment, ast.TableOptionCompression, ast.TableOptionConnection,
			ast.TableOptionPassword, ast.TableOptionDataDirectory, ast.TableOptionIndexDirectory,
			ast.TableOptionEncryption, ast.TableOptionEngineAttribute, ast.TableOptionStorageClass,
			ast.TableOptionSecondaryEngine, ast.TableOptionSecondaryEngineAttribute:
			cloned.StrValue = strings.ReplaceAll(cloned.StrValue, `\`, `\\`)
		}
		result[i] = &cloned
	}
	return result
}

// SplitQueries takes a string containing multiple SQL statements and splits them into individual SQL statements.
// This function is designed for scenarios like batch creation of tables, where multiple `CREATE TABLE` statements
// might be combined into a single query string.
func SplitQueries(queries string) ([]string, error) {
	// Note: The parser is not thread-safe, so we create a new instance of the parser for each use.
	// However, the overhead of creating a new parser is minimal, so there is no need to worry about performance.
	p := parser.New()
	stmts, warns, err := p.ParseSQL(queries)
	for _, w := range warns {
		log.Warn("parse sql warnning", zap.Error(w))
	}
	if err != nil {
		return nil, errors.WrapError(errors.ErrTiDBUnexpectedJobMeta, err)
	}

	var res []string
	for _, stmt := range stmts {
		query, err := Restore(stmt)
		if err != nil {
			return nil, errors.WrapError(errors.ErrTiDBUnexpectedJobMeta, err)
		}
		// The (ast.Node).Restore function generates a SQL string representation of the AST (Abstract Syntax Tree) node.
		// By default, the resulting SQL string does not include a trailing semicolon ";".
		// Therefore, we explicitly append a semicolon here to ensure the SQL statement is complete.
		res = append(res, fmt.Sprintf("%s;", query))
	}

	return res, nil
}

// IsSplitable returns whether the table is eligible for split in all sinks
// Only tables with a clustered primary key and no other unique key can be split in all sinks.
func IsSplitable(tableInfo *common.TableInfo) bool {
	// some ddl jobs do not have table info, such as drop database, we just ignore checking these jobs
	if tableInfo == nil {
		return true
	}

	return common.IsSplitable(tableInfo.HasClusteredPrimaryKey(), tableInfo.GetIndices())
}

// BuildAtomicRenameTablesQuery takes a multi-statement rename query, and converts it into
// a single statement, for atomicity.
//
// A DDLEvent may have a blank query in two cases: (1) every renaming table is
// discarded by the table filter, or (2) every rename SQL is ignored by the
// event filter. The first case never reaches here because schema storage
// suppresses the event. The second case still reaches here, executing it will
// cause ER_EMPTY_QUERY(1065), so we return skip=true tells the caller to skip it.
func BuildAtomicRenameTablesQuery(d *DDLEvent) (string, bool, error) {
	if timodel.ActionType(d.Type) != timodel.ActionRenameTables {
		return d.Query, false, nil
	}

	if strings.TrimSpace(d.Query) == "" {
		return "", true, nil
	}

	p := parser.New()
	stmts, _, err := p.ParseSQL(d.Query)
	if err != nil {
		return "", false, err
	}

	rename := &ast.RenameTableStmt{}
	for _, stmt := range stmts {
		current, ok := stmt.(*ast.RenameTableStmt)
		if !ok {
			return "", false, errors.New("unexpected statement in rename-tables event")
		}
		rename.TableToTables = append(
			rename.TableToTables,
			current.TableToTables...,
		)
	}

	query, err := Restore(rename)
	return query, false, err
}
