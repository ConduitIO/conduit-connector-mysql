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
	"fmt"
	"strconv"
	"strings"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jmoiron/sqlx"
)

// ordinalColumn is the alias of the computed column that carries a key's number
// next to the row, see selectOrdinals. It is removed before the row is built.
const ordinalColumn = "__conduit_key_ordinal"

// An ENUM, SET or BIT key cannot be bounded and paged by the value the driver
// returns for it. MySQL sorts an ENUM by definition index, a SET and a BIT by
// number, but compares them with a string or binary argument by its text, so
// "k >= 'a' AND k <= 'c'" over ENUM('c','a','b') matches nothing, and a BIT
// compared with the bytes the driver returns matches nothing either. The
// snapshot then finished the table with no rows and no error (#209, #210).
//
// Such a key is bounded and paged by its number, which sorts and compares the
// same way: MIN/MAX and the last row's key are read as "col+0", the bounds and
// the saved position hold that number (an unsigned integer), and the comparison
// is against a number. The position of a table written before this change holds
// the label or the bytes, which cannot seek here; see checkKeyClass, which
// restarts such a table (duplicates, never a gap, invariant 3).

// ordinalKeyType reports whether a column of this information_schema DATA_TYPE
// is bounded and paged by its number.
func ordinalKeyType(dataType string) bool {
	switch strings.ToLower(dataType) {
	case classEnum, classSet, dataTypeBit:
		return true
	default:
		return false
	}
}

// ordinalKeys returns which of the key columns are bounded and paged by their
// number. The type comes from information_schema, not from the driver, which
// reports an ENUM as CHAR in some versions.
func ordinalKeys(ctx context.Context, db *sqlx.DB, table string, columns []string) (map[string]bool, error) {
	out := make(map[string]bool, len(columns))
	for _, col := range columns {
		var dataType string
		err := db.GetContext(ctx, &dataType, `
			SELECT DATA_TYPE FROM information_schema.columns
			WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`, table, col)
		if err != nil {
			return nil, fmt.Errorf("failed to read the type of key column %q of table %q: %w", col, table, err)
		}
		out[col] = ordinalKeyType(dataType)
		if out[col] {
			sdk.Logger(ctx).Debug().Str("table", table).Str("column", col).Str("type", dataType).
				Msg("paging the snapshot by the key's number")
		}
	}
	return out, nil
}

// keyColumnDefinitions returns the COLUMN_TYPE of each ordinal key column.
func keyColumnDefinitions(
	ctx context.Context, db *sqlx.DB, table string, columns []string, ordinal map[string]bool,
) (map[string]string, error) {
	out := make(map[string]string, len(columns))
	for _, col := range columns {
		if !ordinal[col] {
			continue
		}
		var def string
		err := db.GetContext(ctx, &def, `
			SELECT COLUMN_TYPE FROM information_schema.columns
			WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`, table, col)
		if err != nil {
			return nil, fmt.Errorf("failed to read the definition of key column %q of table %q: %w", col, table, err)
		}
		out[col] = def
	}
	return out, nil
}

// testHookBeforeChunkSelect is called by the fetch workers after the definition
// check and before the chunk's SELECT, so a test can land an ALTER exactly there.
// nil outside tests.
var testHookBeforeChunkSelect func()

// checkKeyDefinitions fails when an ordinal key column's definition is not the
// one the saved number was taken under. saved is the definition recorded in the
// position; "" means a position that did not record one.
//
// Invariant 3: an ENUM or SET number is a place in the column definition.
// Redefining the column (reordering, inserting a value mid-list) gives the saved
// number another meaning, and the resume then skips the rows between the two. It
// also guards a snapshot that is already running: the bounds and every chunk
// were computed under one definition.
//
// guard: key-definition-bound tests=TestSnapshotResume_EnumRedefinedFailsClosed
func checkKeyDefinitions(table string, saved, current map[string]string) error {
	for col, cur := range current {
		if saved[col] == cur {
			continue
		}
		return newError(ErrKeyDefinitionChanged, CodeKeyDefinitionChanged, "tables",
			"restore the column definition and restart to continue the snapshot, or clear the pipeline's position to "+
				"snapshot every table again (expect duplicates); do not ALTER the key column of a table while its "+
				"snapshot is in progress",
			"key column %q of table %q is %s now and was %s when the snapshot position was saved; the position holds the "+
				"key as its place in the definition, so a resume would skip rows",
			col, table, cur, orNone(saved[col]))
	}
	return nil
}

// recheckKeyDefinitions re-reads the ordinal key columns' definitions and fails
// when one changed since the worker read them, so a redefinition while a
// snapshot runs stops it at the next chunk. A table with no ordinal key costs
// nothing.
func recheckKeyDefinitions(
	ctx context.Context, db *sqlx.DB, table string, columns []string, ordinal map[string]bool, want map[string]string,
) error {
	if len(want) == 0 {
		return nil
	}
	now, err := keyColumnDefinitions(ctx, db, table, columns, ordinal)
	if err != nil {
		return err
	}
	return checkKeyDefinitions(table, want, now)
}

func orNone(def string) string {
	if def == "" {
		return "not recorded"
	}
	return def
}

// unsignedBigintKeys returns which of the key columns are BIGINT UNSIGNED.
func unsignedBigintKeys(ctx context.Context, db *sqlx.DB, table string, columns []string) (map[string]bool, error) {
	out := make(map[string]bool, len(columns))
	for _, col := range columns {
		var def string
		err := db.GetContext(ctx, &def, `
			SELECT COLUMN_TYPE FROM information_schema.columns
			WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?`, table, col)
		if err != nil {
			return nil, fmt.Errorf("failed to read the type of key column %q of table %q: %w", col, table, err)
		}
		d := strings.ToLower(def)
		out[col] = strings.HasPrefix(d, "bigint") && strings.Contains(d, "unsigned")
	}
	return out, nil
}

// bindKeyValue is the value a key is bound as in the paging query. A BIGINT
// UNSIGNED key above 2^63-1 comes from the driver as its decimal digits (it has no
// Go integer type for it) and is bound as a uint64, never as an untyped string and
// never inside CAST(? AS UNSIGNED) over a prepared string, which MySQL evaluates
// as a signed 64-bit value and which loses every row above 2^63-1 (observed in the
// design's resume spike).
//
// guard: unsigned-key-typed-bind tests=TestSnapshotResume_UnsignedKeysAbove2Pow63
func bindKeyValue(unsigned bool, v any) (any, error) {
	if !unsigned {
		return v, nil
	}
	switch x := v.(type) {
	case []byte:
		return parseUnsignedKey(string(x))
	case string:
		return parseUnsignedKey(x)
	default:
		return v, nil
	}
}

func parseUnsignedKey(s string) (any, error) {
	u, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("the key of a BIGINT UNSIGNED column is not an unsigned integer: %w", numberCause(err))
	}
	return u, nil
}

// asOrdinal converts a key number as the driver returns it, or as a position
// stores it, to uint64. ok is false for anything else, such as the label of an
// ENUM saved by an earlier version.
func asOrdinal(v any) (uint64, bool) {
	switch x := v.(type) {
	case uint64:
		return x, true
	case int64:
		if x < 0 {
			return 0, false
		}
		return uint64(x), true
	case []byte:
		u, err := strconv.ParseUint(string(x), 10, 64)
		return u, err == nil
	default:
		return 0, false
	}
}

// ordinalExpr is the number of an ordinal key column as an unsigned integer. The
// cast matters: "col+0" is a DOUBLE under MIN and MAX, which cannot hold a BIT(64)
// above 2^53.
func ordinalExpr(col string) string {
	return "CAST(" + quoteIdent(col) + "+0 AS UNSIGNED)"
}

// ordinalSelect is the select list that adds each ordinal key's number to the row.
func ordinalSelect(columns []string, ordinal map[string]bool) []string {
	list := []string{"*"}
	for _, col := range columns {
		if ordinal[col] {
			list = append(list, ordinalExpr(col)+" AS "+quoteIdent(ordinalColumn+"_"+col))
		}
	}
	return list
}

// takeOrdinals removes the computed columns from row and returns their numbers.
func takeOrdinals(row map[string]any, columns []string, ordinal map[string]bool) (map[string]uint64, error) {
	var out map[string]uint64
	for _, col := range columns {
		if !ordinal[col] {
			continue
		}
		name := ordinalColumn + "_" + col
		n, ok := asOrdinal(row[name])
		if !ok {
			return nil, fmt.Errorf("the number of key column %q is %T, not an unsigned integer", col, row[name])
		}
		delete(row, name)
		if out == nil {
			out = make(map[string]uint64)
		}
		out[col] = n
	}
	return out, nil
}

// stripOrdinalColumns drops the computed columns from the column list.
func stripOrdinalColumns(cols []*avroNamedType) []*avroNamedType {
	out := cols[:0:0]
	for _, c := range cols {
		if !strings.HasPrefix(c.Name, ordinalColumn+"_") {
			out = append(out, c)
		}
	}
	return out
}

// errFirstChunkEmpty is returned when a table has rows (its MIN and MAX key
// exist) and the first chunk of the snapshot returned none.
//
// Invariant 3: this is the backstop for any key whose bounds and comparison
// disagree, for a type this code does not know about. Without it the worker
// finishes the table normally and nothing says that its rows were never sent.
// The table may also have been emptied since MIN/MAX were read; a restart then
// finds it empty and moves on.
//
// guard: snapshot-first-chunk-nonempty tests=TestFetchWorker_FirstChunkEmptyFails
func errFirstChunkEmpty(table string, gotRows int, resumed bool) error {
	if gotRows > 0 || resumed {
		return nil
	}
	return newError(ErrSnapshotChunkEmpty, CodeSnapshotChunkEmpty, "tables",
		"exclude the table, or set tableConfig.<table>.sortingColumn to a column of a plain type (an integer, "+
			"text or date type); if rows were being deleted, restart the pipeline",
		"table %q has rows (its MIN and MAX key exist) but the first chunk of the snapshot returned none, so the "+
			"key bounds and the comparison in the paging query disagree", table)
}
