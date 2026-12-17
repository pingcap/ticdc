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

package mysql

import (
	"slices"
	"strconv"
	"strings"

	"github.com/pingcap/ticdc/pkg/common"
	commonEvent "github.com/pingcap/ticdc/pkg/common/event"
	"github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/format"
	parsermysql "github.com/pingcap/tidb/pkg/parser/mysql"
)

// An ignorable error does not distinguish a replay from an unapplied batch.
// Inspect the actual target after the failed transaction has been rolled back.
func (w *Writer) isRepairDDLComplete(event *commonEvent.DDLEvent) (bool, error) {
	query := "SHOW CREATE TABLE " + common.QuoteName(event.GetTargetSchemaName()) + "." + common.QuoteName(event.GetTargetTableName())
	var name, definition string
	if err := w.db.QueryRowContext(w.ctx, query).Scan(&name, &definition); err != nil {
		return false, errors.WrapError(errors.ErrMySQLQueryError, err)
	}
	return repairDDLComplete(event.GetDDLQuery(), definition, event.GetTargetSchemaName())
}

func repairDDLComplete(query, definition, schema string) (bool, error) {
	p := parser.New()
	stmt, err := p.ParseOneStmt(query, "", "")
	if err != nil {
		return false, errors.WrapError(errors.ErrDDLEventError, err)
	}
	alter, ok := stmt.(*ast.AlterTableStmt)
	if !ok || len(alter.Specs) == 0 {
		return false, nil
	}
	stmt, err = p.ParseOneStmt(definition, "", "")
	if err != nil {
		return false, errors.WrapError(errors.ErrDDLEventError, err)
	}
	table, ok := stmt.(*ast.CreateTableStmt)
	if !ok {
		return false, nil
	}
	// The last operation on a name determines its final state, e.g. DROP idx,
	// ADD idx(v). Checking each clause independently would reject that replay.
	constraints := make(map[string]*ast.Constraint)
	columns := make(map[string]*ast.ColumnDef)
	for _, spec := range alter.Specs {
		switch spec.Tp {
		case ast.AlterTableDropIndex:
			constraints["index/"+strings.ToLower(spec.Name)] = nil
		case ast.AlterTableDropPrimaryKey:
			constraints["index/primary"] = nil
		case ast.AlterTableDropForeignKey:
			constraints["foreign/"+strings.ToLower(spec.Name)] = nil
		case ast.AlterTableAddConstraint:
			if spec.Constraint == nil || (spec.Constraint.Name == "" && spec.Constraint.Tp != ast.ConstraintPrimaryKey) {
				return false, nil
			}
			constraints[repairConstraintKey(spec.Constraint)] = spec.Constraint
		case ast.AlterTableAddColumns, ast.AlterTableModifyColumn, ast.AlterTableChangeColumn:
			if len(spec.NewConstraints) != 0 || !repairColumnPositionMatches(spec, table.Cols) {
				return false, nil
			}
			if spec.Tp == ast.AlterTableChangeColumn {
				columns[spec.OldColumnName.Name.L] = nil
			}
			for _, column := range spec.NewColumns {
				if !verifyInlineKeys(column, table.Constraints) {
					return false, nil
				}
				columns[column.Name.Name.L] = column
			}
		case ast.AlterTableDropColumn:
			columns[spec.OldColumnName.Name.L] = nil
		case ast.AlterTableLock, ast.AlterTableAlgorithm:
			// These clauses impose no persistent schema postcondition.
		default:
			return false, nil // Never infer completion for an unverified operation.
		}
	}
	for key, expected := range constraints {
		var actual *ast.Constraint
		for _, candidate := range table.Constraints {
			if repairConstraintKey(candidate) == key {
				actual = candidate
				break
			}
		}
		if expected == nil {
			if actual != nil {
				return false, nil
			}
			continue
		}
		if actual == nil {
			return false, nil
		}
		want, err := repairConstraintDefinition(expected, schema)
		if err != nil {
			return false, err
		}
		got, err := repairConstraintDefinition(actual, schema)
		if err != nil || want != got {
			return false, err
		}
	}
	for name, expected := range columns {
		var actual *ast.ColumnDef
		for _, column := range table.Cols {
			if column.Name.Name.L == name {
				actual = column
				break
			}
		}
		if expected == nil {
			if actual != nil {
				return false, nil
			}
			continue
		}
		if actual == nil {
			return false, nil
		}
		want, err := repairColumnDefinition(expected)
		if err != nil {
			return false, err
		}
		got, err := repairColumnDefinition(actual)
		if err != nil || want != got {
			return false, err
		}
	}
	return len(constraints)+len(columns) > 0, nil
}

// SHOW CREATE moves inline keys into the table constraint list. Verify the
// entire key before removing the inline option from the column comparison.
func verifyInlineKeys(column *ast.ColumnDef, constraints []*ast.Constraint) bool {
	options := column.Options[:0]
	primary, notNull := false, false
	for _, opt := range column.Options {
		if opt.Tp != ast.ColumnOptionPrimaryKey && opt.Tp != ast.ColumnOptionUniqKey {
			notNull = notNull || opt.Tp == ast.ColumnOptionNotNull
			options = append(options, opt)
			continue
		}
		pk := opt.Tp == ast.ColumnOptionPrimaryKey
		primary = primary || pk
		if !slices.ContainsFunc(constraints, func(c *ast.Constraint) bool {
			if pk {
				if c.Tp != ast.ConstraintPrimaryKey {
					return false
				}
			} else if c.Tp != ast.ConstraintUniq && c.Tp != ast.ConstraintUniqKey && c.Tp != ast.ConstraintUniqIndex {
				return false
			}
			return len(c.Keys) == 1 && c.Keys[0].Column != nil && c.Keys[0].Column.Name.L == column.Name.Name.L &&
				c.Keys[0].Length <= 0 && !c.Keys[0].Desc && (c.Option == nil || c.Option.Visibility != ast.IndexVisibilityInvisible)
		}) {
			return false
		}
	}
	if primary && !notNull {
		options = append(options, &ast.ColumnOption{Tp: ast.ColumnOptionNotNull})
	}
	column.Options = options
	return true
}

func repairColumnPositionMatches(spec *ast.AlterTableSpec, cols []*ast.ColumnDef) bool {
	pos := spec.Position
	if pos == nil || pos.Tp == ast.ColumnPositionNone {
		return true
	}
	start := 0
	if pos.Tp == ast.ColumnPositionAfter && pos.RelativeColumn != nil {
		start = 1 + slices.IndexFunc(cols, func(c *ast.ColumnDef) bool { return c.Name.Name.L == pos.RelativeColumn.Name.L })
		if start == 0 {
			return false
		}
	} else if pos.Tp != ast.ColumnPositionFirst {
		return false
	}
	for i, c := range spec.NewColumns {
		if start+i >= len(cols) || cols[start+i].Name.Name.L != c.Name.Name.L {
			return false
		}
	}
	return true
}

func repairConstraintKey(c *ast.Constraint) string {
	if c.Tp == ast.ConstraintPrimaryKey {
		return "index/primary"
	}
	if c.Tp == ast.ConstraintForeignKey {
		return "foreign/" + strings.ToLower(c.Name)
	}
	return "index/" + strings.ToLower(c.Name)
}

func repairConstraintDefinition(c *ast.Constraint, schema string) (string, error) {
	normalized := *c
	normalized.IfNotExists = false
	switch normalized.Tp {
	case ast.ConstraintKey:
		normalized.Tp = ast.ConstraintIndex
	case ast.ConstraintUniq, ast.ConstraintUniqKey:
		normalized.Tp = ast.ConstraintUniqIndex
	}
	option := ast.IndexOption{}
	if c.Option != nil {
		option = *c.Option
	}
	if option.Tp == ast.IndexTypeInvalid {
		option.Tp = ast.IndexTypeBtree
	}
	if option.Visibility == ast.IndexVisibilityDefault {
		option.Visibility = ast.IndexVisibilityVisible
	}
	// Clustered layout is a TiDB execution hint, not a logical key difference.
	option.PrimaryKeyTp = ast.PrimaryKeyTypeDefault
	normalized.Option = &option
	if c.Refer != nil {
		reference := *c.Refer
		table := *reference.Table
		if table.Schema.L == "" {
			table.Schema = ast.NewCIStr(schema)
		}
		reference.Table = &table
		if reference.OnDelete != nil &&
			(reference.OnDelete.ReferOpt == ast.ReferOptionRestrict || reference.OnDelete.ReferOpt == ast.ReferOptionNoAction) {
			reference.OnDelete = &ast.OnDeleteOpt{}
		}
		if reference.OnUpdate != nil &&
			(reference.OnUpdate.ReferOpt == ast.ReferOptionRestrict || reference.OnUpdate.ReferOpt == ast.ReferOptionNoAction) {
			reference.OnUpdate = &ast.OnUpdateOpt{}
		}
		normalized.Refer = &reference
	}
	return restoreRepairDefinition(&normalized)
}

func repairColumnDefinition(c *ast.ColumnDef) (string, error) {
	normalized := *c
	normalized.Tp = c.Tp.Clone()
	// Integer display width and explicit NULL/DEFAULT NULL are SHOW CREATE
	// presentation defaults, not evidence of a different column definition.
	if parsermysql.IsIntegerType(normalized.Tp.GetType()) {
		normalized.Tp.SetFlen(-1)
	}
	// SHOW CREATE expands omitted dimensions. Fill semantic defaults only;
	// explicitly declared lengths, precision and scale must still match.
	switch normalized.Tp.GetType() {
	case parsermysql.TypeNewDecimal, parsermysql.TypeString, parsermysql.TypeBit, parsermysql.TypeYear:
		length, scale := parsermysql.GetDefaultFieldLengthAndDecimal(normalized.Tp.GetType())
		if normalized.Tp.GetFlen() < 0 {
			normalized.Tp.SetFlen(length)
		}
		if normalized.Tp.GetDecimal() < 0 {
			normalized.Tp.SetDecimal(scale)
		}
	case parsermysql.TypeDatetime, parsermysql.TypeTimestamp, parsermysql.TypeDuration:
		if normalized.Tp.GetDecimal() < 0 {
			normalized.Tp.SetDecimal(0)
		}
	}
	normalized.Options = nil
	var options []string
	for _, option := range c.Options {
		if option.Tp == ast.ColumnOptionNull ||
			(option.Tp == ast.ColumnOptionDefaultValue && option.Expr != nil && option.Expr.GetType().GetType() == parsermysql.TypeNull) {
			continue
		}
		// TiDB quotes integer defaults in SHOW CREATE. Normalize only exact
		// integer literals, never string columns or arbitrary SQL expressions.
		if option.Tp == ast.ColumnOptionDefaultValue && parsermysql.IsIntegerType(c.Tp.GetType()) {
			if literal, ok := option.Expr.(ast.ValueExpr); ok {
				if str, ok := literal.GetValue().(string); ok {
					if n, err := strconv.ParseInt(str, 10, 64); err == nil {
						options = append(options, "DEFAULT "+strconv.FormatInt(n, 10))
						continue
					}
					if n, err := strconv.ParseUint(str, 10, 64); err == nil {
						options = append(options, "DEFAULT "+strconv.FormatUint(n, 10))
						continue
					}
				}
			}
		}
		value, err := restoreRepairDefinition(option)
		if err != nil {
			return "", err
		}
		options = append(options, value)
	}
	slices.Sort(options)
	value, err := restoreRepairDefinition(&normalized)
	return value + strings.Join(options, " "), err
}

func restoreRepairDefinition(node ast.Node) (string, error) {
	var result strings.Builder
	ctx := format.NewRestoreCtx(format.DefaultRestoreFlags|format.RestoreNameLowercase, &result)
	if err := node.Restore(ctx); err != nil {
		return "", errors.WrapError(errors.ErrDDLEventError, err)
	}
	return result.String(), nil
}
