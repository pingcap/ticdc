// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"context"
	"database/sql"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/pingcap/ticdc/downstreamadapter/sink/statistics"
	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/config"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/metrics"
	"github.com/pingcap/ticdc/pkg/sink/mysql"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/ticdc/pkg/writelease"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	parsermysql "github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/types"
)

const (
	snapshotSQLQueueSize  = 4
	snapshotSQLFlushBytes = 2 << 20
)

type mysqlOutput struct {
	writer     *mysql.Writer
	cancel     context.CancelFunc
	queue      chan *commonEvent.DMLEvent
	mu         sync.RWMutex
	stopped    bool
	done       chan struct{}
	statistics *metrics.SnapshotStatistics
}

func (o *mysqlOutput) Write(ctx context.Context, event *commonEvent.DMLEvent) error {
	started := time.Now()
	defer func() { o.statistics.Observe("sql_enqueue_wait", time.Since(started)) }()
	o.mu.RLock()
	defer o.mu.RUnlock()
	if o.stopped {
		return protocol.Invalid("snapshot SQL output stopped")
	}
	if err := ctx.Err(); err != nil {
		return protocol.Wrap(err)
	}
	select {
	case <-o.done:
		return protocol.Invalid("snapshot SQL output stopped")
	case <-ctx.Done():
		return protocol.Wrap(ctx.Err())
	case o.queue <- event:
		return nil
	}
}

func (o *mysqlOutput) Run(ctx context.Context) error {
	// The SQL writer was constructed before Writer's child context. Bind its
	// cancellation explicitly so shutdown interrupts an executing SQL, too.
	stop := context.AfterFunc(ctx, o.cancel)
	defer stop()
	defer o.cancel()
	defer func() {
		// Wake blocked senders before taking the lock. Once it is acquired,
		// no sender can race an enqueue after the final queue drain.
		close(o.done)
		o.mu.Lock()
		defer o.mu.Unlock()
		o.stopped = true
		// Quota is released by ApplySnapshot after all outputs have stopped.
		for {
			select {
			case <-o.queue:
			default:
				return
			}
		}
	}()
	var pending *commonEvent.DMLEvent
	for {
		if pending == nil {
			select {
			case <-ctx.Done():
				return protocol.Wrap(ctx.Err())
			case pending = <-o.queue:
			}
		}
		events := []*commonEvent.DMLEvent{pending}
		size := pending.ApproximateSize
		pending = nil
	collect:
		for len(events) < snapshotSQLQueueSize && size < snapshotSQLFlushBytes {
			select {
			case next := <-o.queue:
				// Each range has its own dispatcher identity. Never merge ranges
				// or tables, even when a worker is reused.
				if next.DispatcherID != events[0].DispatcherID || next.TableInfo != events[0].TableInfo {
					pending = next
					break collect
				}
				events = append(events, next)
				size += next.ApproximateSize
			default:
				break collect
			}
		}
		if err := ctx.Err(); err != nil {
			return protocol.Wrap(err)
		}
		// One goroutine owns the writer. Flush acknowledges every constituent
		// event only after the entire transaction succeeds; never wait to fill.
		started := time.Now()
		o.statistics.Add("sql_active_flushes", 1)
		err := o.writer.Flush(events)
		o.statistics.Add("sql_active_flushes", -1)
		o.statistics.Observe("sql_flush", time.Since(started))
		if err != nil {
			return protocol.Invalid("snapshot SQL write failed (%T)", err)
		}
	}
}
func (o *mysqlOutput) Close() { o.writer.Close() }

type mysqlTarget struct {
	db   *sql.DB
	gate *writelease.Gate
}

func newMySQLWriter(ctx context.Context, cfg *config.ChangefeedConfig, uri *url.URL,
	gate *writelease.Gate, stats *metrics.SnapshotStatistics,
) (*Writer, *mysqlTarget, error) {
	// Mounted rows and generated TIMESTAMP defaults use UTC. Override only this
	// private URI/config, never the incremental sink configuration.
	privateURI := *uri
	query := privateURI.Query()
	query.Set("time-zone", "UTC")
	query.Del("worker-count")
	privateURI.RawQuery = query.Encode()
	privateCfg := *cfg
	privateCfg.TimeZone = "UTC"
	if cfg.SinkConfig == nil {
		return nil, nil, protocol.Invalid("missing snapshot sink configuration")
	}
	sinkCfg := *cfg.SinkConfig
	var sqlCfg config.MySQLConfig
	if sinkCfg.MySQLConfig != nil {
		sqlCfg = *sinkCfg.MySQLConfig
	}
	workers := cfg.Snapshot.ApplyConcurrency()
	sqlCfg.WorkerCount = &workers
	sinkCfg.MySQLConfig = &sqlCfg
	privateCfg.SinkConfig = &sinkCfg
	effective, dmlDB, controlDB, asyncDB, err := mysql.NewMysqlConfigAndDBs(ctx, cfg.ChangefeedID, &privateURI, &privateCfg)
	if err != nil {
		return nil, nil, protocol.Invalid("cannot initialize snapshot SQL connection (%T)", err)
	}
	closeDBs := func() {
		_ = dmlDB.Close()
		_ = controlDB.Close()
		if asyncDB != nil {
			_ = asyncDB.Close()
		}
	}
	if !effective.IsTiDB {
		closeDBs()
		return nil, nil, protocol.Invalid("snapshot SQL target must be TiDB")
	}
	effective.WorkerCount = workers
	effective.SafeMode = true // Idempotent replay without changing incremental safe mode.
	effective.BatchDMLEnable = true
	effective.MaxTxnRow = 1024 // Snapshot-only; the SQL writer also bounds parameters.
	dmlDB.SetMaxOpenConns(workers + 4)
	sinkStatistics := statistics.New(cfg.ChangefeedID, 0)
	outputs := make([]snapshotOutput, 0, workers)
	for i := range workers {
		workerCtx, cancel := context.WithCancel(ctx)
		writer := mysql.NewWriter(workerCtx, i, dmlDB, effective, cfg.ChangefeedID, sinkStatistics, nil)
		writer.EnableSnapshotMode(stats)
		writer.SetWriteGate(gate)
		outputs = append(outputs, &mysqlOutput{
			writer: writer, cancel: cancel,
			queue: make(chan *commonEvent.DMLEvent, snapshotSQLQueueSize), done: make(chan struct{}), statistics: stats,
		})
	}
	writer := newWriter(ctx, outputs, cfg.Snapshot, cfg.Epoch, stats)
	writer.cleanup = func() { closeDBs(); sinkStatistics.Close() }
	return writer, &mysqlTarget{db: controlDB, gate: gate}, nil
}

func (t *mysqlTarget) exists(ctx context.Context, table bootstrap.TableSchema) (bool, error) {
	var exists bool
	err := t.db.QueryRowContext(ctx,
		"SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_schema = ? AND table_name = ?)",
		table.Schema, table.Name).Scan(&exists)
	if err != nil {
		return false, protocol.Invalid("snapshot target metadata query failed (%T)", err)
	}
	return exists, nil
}

func (t *mysqlTarget) checkEmpty(ctx context.Context, bundle bootstrap.SchemaBundle) error {
	if bundle.SQL == nil {
		return protocol.Invalid("missing frozen SQL schema")
	}
	for _, table := range bundle.SQL.Tables {
		exists, err := t.exists(ctx, table)
		if err != nil {
			return err
		}
		if exists {
			return protocol.Invalid("snapshot target table already exists: %s", common.QuoteSchema(table.Schema, table.Name))
		}
	}
	return nil
}

func (t *mysqlTarget) exec(ctx context.Context, query string) error {
	if t.gate != nil {
		if err := t.gate.WaitUntilWritable(ctx); err != nil {
			return protocol.Wrap(err)
		}
		if !t.gate.IsWritable() {
			return protocol.Invalid("snapshot target write fenced")
		}
	}
	if _, err := t.db.ExecContext(ctx, query); err != nil {
		return protocol.Invalid("snapshot target DDL failed (%T)", err)
	}
	return nil
}

func tableDigest(previous string, id int64) string {
	return protocol.Digest([]byte(previous + "/" + strconv.FormatInt(id, 10)))
}

// A snapshot-specific name makes CREATE retryable even if its result or the
// subsequent etcd write is lost. Only RENAME may claim the final name.
func stagedCreate(table bootstrap.TableSchema, name string) (string, error) {
	stmt, err := parser.New().ParseOneStmt(table.Query, "", "")
	if err != nil {
		return "", protocol.Invalid("cannot parse frozen snapshot table (%T)", err)
	}
	create, ok := stmt.(*ast.CreateTableStmt)
	if !ok {
		return "", protocol.Invalid("invalid frozen snapshot table")
	}
	create.Table.Name = ast.NewCIStr(name)
	create.IfNotExists = true
	query, err := commonEvent.Restore(create)
	if err != nil {
		return "", protocol.Invalid("cannot render snapshot staging table (%T)", err)
	}
	return query, nil
}

func (t *mysqlTarget) tableID(ctx context.Context, schema, name string) (int64, error) {
	var id int64
	err := t.db.QueryRowContext(ctx,
		"SELECT TIDB_TABLE_ID FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
		schema, name).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil || id <= 0 {
		return 0, protocol.Invalid("cannot verify snapshot target table identity (%T)", err)
	}
	return id, nil
}

func (t *mysqlTarget) prepare(ctx context.Context, bundle bootstrap.SchemaBundle, state *protocol.State, save func() error) error {
	if bundle.SQL == nil {
		return protocol.Invalid("missing frozen SQL schema")
	}
	for _, db := range bundle.SQL.Databases {
		if err := t.exec(ctx, db.Query); err != nil {
			return err
		}
	}
	if state.SnapshotID == "" || state.PreparedTables < 0 || state.PreparedTables > len(bundle.SQL.Tables) {
		return protocol.Invalid("invalid snapshot target receipt")
	}
	var digest string
	for i, table := range bundle.SQL.Tables {
		stage := "_ticdc_" + protocol.Digest([]byte(state.SnapshotID + "/" + strconv.Itoa(i)))[:32]
		fresh := i >= state.PreparedTables
		var id int64
		var err error
		if fresh {
			query, err := stagedCreate(table, stage)
			if err != nil {
				return err
			}
			if err := t.exec(ctx, query); err != nil {
				return err
			}
		} else {
			id, err = t.tableID(ctx, table.Schema, table.Name)
			if err != nil {
				return err
			}
		}
		// Only the last receipt may have been persisted before RENAME.
		publish := id == 0
		if publish {
			if !fresh && i+1 != state.PreparedTables {
				return protocol.Invalid("snapshot target table missing")
			}
			id, err = t.tableID(ctx, table.Schema, stage)
			if err != nil {
				return err
			}
			if id == 0 {
				return protocol.Invalid("snapshot staging table missing")
			}
		}
		digest = tableDigest(digest, id)
		if fresh {
			state.PreparedTables = i + 1
			state.TargetTableDigest = digest
			if err = save(); err != nil {
				return err
			}
		} else if i+1 == state.PreparedTables && digest != state.TargetTableDigest {
			return protocol.Invalid("snapshot target table identity changed")
		}
		if publish {
			query := "RENAME TABLE " + common.QuoteSchema(table.Schema, stage) + " TO " + common.QuoteSchema(table.Schema, table.Name)
			if err := t.exec(ctx, query); err != nil {
				return err
			}
			actualID, err := t.tableID(ctx, table.Schema, table.Name)
			if err != nil {
				return err
			}
			if actualID != id {
				return protocol.Invalid("snapshot target table identity changed")
			}
		}
		var name, query string
		err = t.db.QueryRowContext(ctx, "SHOW CREATE TABLE "+common.QuoteSchema(table.Schema, table.Name)).Scan(&name, &query)
		if err != nil {
			return protocol.Invalid("snapshot target schema verification failed (%T)", err)
		}
		actual, err := canonicalTableDDL(query, table.Schema)
		if err != nil {
			return err
		}
		expected, err := canonicalTableDDL(table.Query, table.Schema)
		if err != nil {
			return err
		}
		if actual != expected {
			return protocol.Invalid("snapshot target table definition differs: %s", common.QuoteSchema(table.Schema, table.Name))
		}
	}
	return nil
}

func canonicalTableDDL(query, schema string) (string, error) {
	stmt, err := parser.New().ParseOneStmt(query, "", "")
	if err != nil {
		return "", protocol.Invalid("cannot parse snapshot target definition (%T)", err)
	}
	table, ok := stmt.(*ast.CreateTableStmt)
	if !ok {
		return "", protocol.Invalid("snapshot target object is not a base table")
	}
	table.IfNotExists = false
	table.Table.Schema = ast.NewCIStr(schema)
	options := table.Options[:0]
	for _, option := range table.Options {
		switch option.Tp {
		case ast.TableOptionAutoIncrement, ast.TableOptionAutoRandomBase:
			continue // Runtime allocators advance during our own inserts.
		case ast.TableOptionTTLEnable:
			if option.BoolValue {
				return "", protocol.Invalid("snapshot target TTL must remain disabled")
			}
		}
		options = append(options, option)
	}
	table.Options = options
	table.Accept(canonicalDDLVisitor{})
	value, err := commonEvent.Restore(table)
	if err != nil {
		return "", protocol.Invalid("cannot normalize snapshot target definition (%T)", err)
	}
	return value, nil
}

// SHOW CREATE across TiDB versions can omit integer display widths and the
// default charset introducer. Neither changes the stored value or definition.
type canonicalDDLVisitor struct{}

func (canonicalDDLVisitor) Enter(node ast.Node) (ast.Node, bool) {
	switch n := node.(type) {
	case *ast.ColumnDef:
		if parsermysql.IsIntegerType(n.Tp.GetType()) && !parsermysql.HasZerofillFlag(n.Tp.GetFlag()) &&
			(n.Tp.GetType() != parsermysql.TypeTiny || n.Tp.GetFlen() != 1) {
			n.Tp.SetFlen(types.UnspecifiedLength)
		}
	case ast.ValueExpr:
		if n.GetType().GetCharset() == parsermysql.DefaultCharset {
			n.GetType().SetCharset("")
		}
	}
	return node, false
}

func (canonicalDDLVisitor) Leave(node ast.Node) (ast.Node, bool) { return node, true }
