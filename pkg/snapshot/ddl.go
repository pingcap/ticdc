// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
package snapshot

import (
	"bytes"
	"encoding/json"
	"time"

	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/snapshot/bootstrap"
	"github.com/pingcap/ticdc/pkg/snapshot/protocol"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/expression/exprctx"
	"github.com/pingcap/tidb/pkg/expression/exprstatic"
	infoschemactx "github.com/pingcap/tidb/pkg/infoschema/context"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
)

// ddlContext only supports offline schema formatting, never SQL execution. The
// embedded interface intentionally has no implementation. renderDDL guards this
// boundary: a TiDB upgrade requesting another session operation fails closed.
// This avoids starting a TiDB domain or depending on its testing mock context.
type ddlContext struct {
	sessionctx.Context
	vars *variable.SessionVars
	expr exprctx.ExprContext
}

func (c *ddlContext) GetSessionVars() *variable.SessionVars { return c.vars }
func (c *ddlContext) GetExprCtx() exprctx.ExprContext       { return c.expr }

// SHOW CREATE uses the live InfoSchema for masking policy comments only.
// Render executable DDL from the frozen table without consulting a live domain.
func (*ddlContext) GetInfoSchema() infoschemactx.MetaOnlyInfoSchema { return nil }

func renderDDL(db *model.DBInfo, table *model.TableInfo) (query string, err error) {
	defer func() {
		if recover() != nil {
			query = ""
			err = protocol.Invalid("snapshot schema renderer requested unsupported context or metadata")
		}
	}()
	mode, err := mysql.GetSQLMode(mysql.DefaultSQLMode)
	if err != nil {
		return "", protocol.Wrap(err)
	}
	vars := variable.NewSessionVars(nil)
	vars.SQLMode, vars.TimeZone = mode, time.UTC
	vars.StmtCtx.SetTimeZone(time.UTC)
	ctx := &ddlContext{vars: vars, expr: exprstatic.NewExprContext(exprstatic.WithEvalCtx(
		exprstatic.NewEvalContext(exprstatic.WithSQLMode(mode), exprstatic.WithLocation(time.UTC)),
	))}
	var buf bytes.Buffer
	if table == nil {
		err = executor.ConstructResultOfShowCreateDatabase(ctx, db, true, &buf)
	} else {
		err = executor.ConstructResultOfShowCreateTable(ctx, db.Name, table, autoid.Allocators{}, &buf)
	}
	if err != nil {
		return "", protocol.Invalid("cannot render frozen snapshot schema (%T)", err)
	}
	p := parser.New()
	p.SetSQLMode(mode)
	stmt, err := p.ParseOneStmt(buf.String(), "", "")
	if err != nil {
		return "", protocol.Invalid("cannot parse rendered snapshot schema (%T)", err)
	}
	if create, ok := stmt.(*ast.CreateTableStmt); ok {
		create.Table.Schema = db.Name
		create.IfNotExists = false
	}
	query, err = commonEvent.Restore(stmt)
	if err != nil {
		return "", protocol.Invalid("cannot normalize snapshot schema (%T)", err)
	}
	return query, nil
}

func freezeSQLTable(db *model.DBInfo, table *model.TableInfo) (bootstrap.TableSchema, error) {
	if len(table.ForeignKeys) != 0 || table.TempTableType != model.TempTableNone || table.IsView() || table.IsSequence() {
		return bootstrap.TableSchema{}, protocol.Invalid("snapshot SQL requires base tables without foreign keys")
	}
	query, err := renderDDL(db, table)
	if err != nil {
		return bootstrap.TableSchema{}, err
	}
	data, err := json.Marshal(table)
	if err != nil {
		return bootstrap.TableSchema{}, protocol.Wrap(err)
	}
	return bootstrap.TableSchema{Schema: db.Name.O, Name: table.Name.O, TableID: table.ID, Data: data, Query: query}, nil
}
