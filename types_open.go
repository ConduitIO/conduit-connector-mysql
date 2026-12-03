// Copyright © 2026 Meroxa, Inc.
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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jmoiron/sqlx"
)

// varRowImage is a server variable name; typeDecimalName an information_schema DATA_TYPE.
const (
	varRowImage     = "binlog_row_image"
	typeDecimalName = "decimal"
	typeNumericName = "numeric"
)

// binlogProblem is a server setting that can make a row event leave columns out.
type binlogProblem struct {
	code     string
	variable string
	value    string
	fix      string
}

func (p binlogProblem) err() *Error {
	return newError(ErrBinlogConfig, p.code, p.variable, p.fix,
		"the server's %s is %q, which can log rows without every column", p.variable, p.value)
}

// globalVariable reads one global server variable. SHOW GLOBAL VARIABLES LIKE
// returns no row, and no error, for a name the server does not have (5.7 has no
// binlog_row_value_options), which is read as unset.
func globalVariable(ctx context.Context, db *sqlx.DB, name string) (value string, exists bool, err error) {
	var n, v string
	// name is one of this file's constants: SHOW does not take a placeholder.
	err = db.QueryRowxContext(ctx, "SHOW GLOBAL VARIABLES LIKE '"+name+"'").Scan(&n, &v)
	switch {
	case err == nil:
		return v, true, nil
	case errors.Is(err, sql.ErrNoRows):
		return "", false, nil
	default:
		return "", false, fmt.Errorf("failed to read %s: %w", name, err)
	}
}

// binlogProblems reads binlog_format, binlog_row_image and
// binlog_row_value_options and returns what is unsafe. A row image that is not
// FULL omits the primary key and every unchanged column; a format other than ROW
// is not what the connector reads; PARTIAL_JSON logs JSON updates as diffs.
//
// Invariant 6: with a non-FULL row image a nil in a row may be "not logged", not
// NULL.
//
// guard: binlog-settings tests=TestSource_BinlogSettings
func binlogProblems(ctx context.Context, db *sqlx.DB) ([]binlogProblem, error) {
	var out []binlogProblem

	format, ok, err := globalVariable(ctx, db, "binlog_format")
	if err != nil {
		return nil, err
	}
	if ok && !strings.EqualFold(format, "ROW") {
		out = append(out, binlogProblem{
			CodeBinlogFormat, "binlog_format", format,
			"SET PERSIST binlog_format = 'ROW' (on a managed service, in the parameter group), and reconnect every writer",
		})
	}

	image, ok, err := globalVariable(ctx, db, varRowImage)
	if err != nil {
		return nil, err
	}
	if ok && !strings.EqualFold(image, "FULL") {
		out = append(out, binlogProblem{
			CodeBinlogRowImage, varRowImage, image,
			"SET PERSIST binlog_row_image = 'FULL' (SET GLOBAL alone does not survive a restart; on a managed service, in the " +
				"parameter group), and reconnect every writer: existing sessions keep their value",
		})
	}

	opts, ok, err := globalVariable(ctx, db, "binlog_row_value_options")
	if err != nil {
		return nil, err
	}
	if ok && strings.TrimSpace(opts) != "" {
		out = append(out, binlogProblem{
			CodeBinlogRowValueOptions, "binlog_row_value_options", opts,
			"SET PERSIST binlog_row_value_options = '' (on a managed service, in the parameter group); PARTIAL_JSON logs JSON " +
				"updates as partial diffs",
		})
	}

	return out, nil
}

// checkBinlogSettings applies the staging of the binlog checks: strict refuses at
// Open; legacy warns in release N and refuses from N+1 (the design's Row images).
func checkBinlogSettings(ctx context.Context, db *sqlx.DB, cfg typesConfig, stage releaseStage) error {
	problems, err := binlogProblems(ctx, db)
	if err != nil {
		return err
	}
	for _, p := range problems {
		if cfg.strict() || stage >= stageN1 {
			return p.err()
		}
		sdk.Logger(ctx).Warn().Str("code", p.code).Msg(p.err().Error() +
			" This is refused in the next release; fix it before upgrading")
	}
	return nil
}

// loadNullability reads IS_NULLABLE for every column of a table. It also lists the
// table's columns with SHOW COLUMNS, which does not depend on information_schema
// privileges, and fails when information_schema shows fewer: it only shows
// columns the user has a privilege on, and returns zero rows, not an error, for a
// table the user cannot read.
func loadNullability(ctx context.Context, db *sqlx.DB, database, table string) (map[string]bool, error) {
	var rows []struct {
		Name     string `db:"COLUMN_NAME"`
		Nullable string `db:"IS_NULLABLE"`
	}
	if err := db.SelectContext(ctx, &rows, `
		SELECT COLUMN_NAME, IS_NULLABLE FROM information_schema.columns
		WHERE table_schema = ? AND table_name = ?`, database, table); err != nil {
		return nil, fmt.Errorf("query information_schema.columns: %w", err)
	}
	out := make(map[string]bool, len(rows))
	for _, r := range rows {
		out[strings.ToLower(r.Name)] = !strings.EqualFold(r.Nullable, "NO")
	}

	cols, err := showColumns(ctx, db, database, table)
	if err != nil {
		return nil, err
	}
	for _, c := range cols {
		if _, ok := out[strings.ToLower(c)]; !ok {
			return nil, fmt.Errorf("information_schema has no row for column %q", c)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("information_schema has no columns for the table")
	}
	return out, nil
}

// showColumns lists a table's columns the way the binlog reader's schema does.
func showColumns(ctx context.Context, db *sqlx.DB, database, table string) ([]string, error) {
	rows, err := db.QueryxContext(ctx, "SHOW COLUMNS FROM "+quoteIdent(database)+"."+quoteIdent(table))
	if err != nil {
		return nil, fmt.Errorf("SHOW COLUMNS: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var field string
		var rest [5]sql.NullString
		if err := rows.Scan(&field, &rest[0], &rest[1], &rest[2], &rest[3], &rest[4]); err != nil {
			return nil, fmt.Errorf("SHOW COLUMNS: %w", err)
		}
		out = append(out, field)
	}
	return out, rows.Err() //nolint:wrapcheck // plain
}

// legacyColumnWarnings is one warning per column that legacy mode changes: a
// nullable column (NULL becomes zero) and a DECIMAL (becomes double).
func legacyColumnWarnings(ctx context.Context, db *sqlx.DB, database string, tables []string) ([]string, error) {
	var out []string
	for _, table := range tables {
		var cols []struct {
			Name     string `db:"COLUMN_NAME"`
			Nullable string `db:"IS_NULLABLE"`
			DataType string `db:"DATA_TYPE"`
		}
		if err := db.SelectContext(ctx, &cols, `
			SELECT COLUMN_NAME, IS_NULLABLE, DATA_TYPE FROM information_schema.columns
			WHERE table_schema = ? AND table_name = ? ORDER BY ORDINAL_POSITION`, database, table); err != nil {
			return nil, fmt.Errorf("failed to list the columns of table %q: %w", table, err)
		}
		for _, c := range cols {
			if strings.EqualFold(c.Nullable, "YES") {
				out = append(out, fmt.Sprintf("legacy mode: %s.%s is nullable and a NULL is delivered as the zero value of its type", table, c.Name))
			}
			if dt := strings.ToLower(c.DataType); dt == typeDecimalName || dt == typeNumericName {
				out = append(out, fmt.Sprintf("legacy mode: %s.%s is a DECIMAL and is delivered as a double, losing digits beyond about 15 significant ones", table, c.Name))
			}
		}
	}
	return out, nil
}

// newTypesStateForOpen builds the state Open hands to the iterators, backed by
// the database.
func newTypesStateForOpen(cfg typesConfig, phase typesPhase, db *sqlx.DB, database string) *typesState {
	t := newTypesState(cfg, phase)
	t.loadNullable = func(ctx context.Context, table string) (map[string]bool, error) {
		return loadNullability(ctx, db, database, table)
	}
	return t
}
