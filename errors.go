// Copyright © 2024 Meroxa, Inc.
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
	"errors"
	"fmt"
)

// Error codes are public API: tooling and agents match on them. Never change
// or reuse a code; add a new one.
const (
	// CodeTablesUnverified: a position written by an older version could not say
	// whether the tables were snapshotted. Warning only.
	CodeTablesUnverified = "mysql.snapshot.tables_unverified"

	// CodeTablesAddedAfterCDC: tables were added to the connector's table list
	// after it entered CDC, and a snapshot would be needed to cover them.
	CodeTablesAddedAfterCDC = "mysql.snapshot.tables_added_after_cdc"

	// CodeUnsafeSnapshotRemoved: the removed snapshot.unsafe setting is true.
	CodeUnsafeSnapshotRemoved = "mysql.config.unsafe_snapshot_removed"

	// CodeTableWithoutKey: a snapshot is required for a table with neither a
	// primary key nor a sorting column.
	CodeTableWithoutKey = "mysql.snapshot.table_without_key"

	// CodeSortingColumnInvalid: a tableConfig sortingColumn is nullable or not
	// unique, so a snapshot ordered by it could skip rows.
	CodeSortingColumnInvalid = "mysql.snapshot.sorting_column_invalid"

	// CodeRowColumnsMismatch: a binlog row image has a different number of
	// values than the table has columns now, so its values cannot be mapped
	// to columns. The table's schema changed after the event was written, or
	// the connector's user cannot see every column.
	CodeRowColumnsMismatch = "mysql.cdc.row_columns_mismatch"

	// CodeResumeEventNotFound: on a restart, the binlog event the saved
	// position names was not where the position says. Nothing after it is
	// delivered, because what was delivered before is unknown.
	CodeResumeEventNotFound = "mysql.cdc.resume_event_not_found"

	// CodeSnapshotChunkEmpty: the snapshot found rows in a table (its MIN and
	// MAX key exist) but the first chunk of rows returned none, so the key
	// bounds and the comparison in the paging query disagree. The source stops
	// instead of finishing the table with no rows.
	CodeSnapshotChunkEmpty = "mysql.snapshot.first_chunk_empty"

	// CodeKeyDefinitionChanged: an ENUM, SET or BIT key column was redefined
	// since the snapshot position was saved (or while it ran). The position holds
	// the key as a number, which is the place of a label in the definition, so
	// the same number now names another value and a resume would skip rows. The
	// source stops instead of resuming.
	CodeKeyDefinitionChanged = "mysql.snapshot.key_definition_changed"
	// CodeLossyDecimal: a DECIMAL value reached the source as a floating-point
	// number, which has already lost digits. The source stops instead of
	// emitting a rounded value.
	CodeLossyDecimal = "mysql.types.lossy_decimal"

	// CodeDeleteWithoutPrimaryKey: a delete record targets a table without a
	// primary key, so it cannot be matched to a row. The write fails instead of
	// deleting every row.
	CodeDeleteWithoutPrimaryKey = "mysql.destination.delete_without_primary_key"

	// CodeUnsupportedOperation: a record carries an operation the destination
	// does not apply. The write fails instead of dropping the record.
	CodeUnsupportedOperation = "mysql.destination.unsupported_operation"

	// CodeUnknownColumn: a record has a field the target table has no column
	// for. The write fails; the destination does not alter tables and does not
	// drop fields.
	CodeUnknownColumn = "mysql.destination.unknown_column"

	// CodePayloadNotStructured: a create, update or snapshot record does not
	// carry structured data in .Payload.After.
	CodePayloadNotStructured = "mysql.destination.payload_not_structured"

	// CodePayloadEmpty: a create, update or snapshot record has no fields.
	CodePayloadEmpty = "mysql.destination.payload_empty"

	// CodeKeyColumnMissing: a delete record's key does not hold a value for a
	// primary-key column of the table, or is not a JSON object.
	CodeKeyColumnMissing = "mysql.destination.key_column_missing"

	// CodeUnsafeCharset: the destination connection uses a multibyte
	// character set (sjis, cp932, gbk, gb18030, big5) under which identifiers
	// cannot be quoted safely.
	CodeUnsafeCharset = "mysql.destination.unsafe_charset"

	// CodeKeyValueNotScalar: a record key holds a list or an object for a
	// primary-key column.
	CodeKeyValueNotScalar = "mysql.destination.key_value_not_scalar"

	// CodeKeyValueTypeMismatch: a record key holds a value for an integer
	// primary-key column that is not a whole number.
	CodeKeyValueTypeMismatch = "mysql.destination.key_value_type_mismatch"

	// CodeTableNotFound: a delete record's collection names a table that does
	// not exist.
	CodeTableNotFound = "mysql.destination.table_not_found"

	// CodeDuplicateColumn: a record has two fields that name the same column
	// (column names are case-insensitive).
	CodeDuplicateColumn = "mysql.destination.duplicate_column"
	// CodeUnsignedOverflow: a BIGINT UNSIGNED value is above the largest Avro
	// long (2^63-1). The source stops instead of emitting a wrong value.
	CodeUnsignedOverflow = "mysql.types.unsigned_overflow"
)

// Error is a user-facing configuration or state error with a stable code, the
// configuration path at fault and a suggested fix. Match it with errors.Is
// against its sentinel, or errors.As to read the fields.
type Error struct {
	// Code is the stable, machine-readable error code.
	Code string
	// ConfigPath is the connector configuration parameter at fault, or
	// "position" when the persisted pipeline position is.
	ConfigPath string
	// Message says what is wrong, naming the offending values.
	Message string
	// Fix says what to do about it.
	Fix string

	sentinel error
}

func newError(sentinel error, code, configPath, fix, format string, args ...any) *Error {
	return &Error{
		Code:       code,
		ConfigPath: configPath,
		Message:    fmt.Sprintf(format, args...),
		Fix:        fix,
		sentinel:   sentinel,
	}
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s (config: %s). Fix: %s", e.Code, e.Message, e.ConfigPath, e.Fix)
}

// Is reports whether target is this error's sentinel.
func (e *Error) Is(target error) bool {
	return e.sentinel != nil && errors.Is(e.sentinel, target)
}

// ErrTablesAddedAfterCDC is the sentinel for CodeTablesAddedAfterCDC.
var ErrTablesAddedAfterCDC = errors.New("tables added after cdc")

// ErrUnsafeSnapshotRemoved is the sentinel for CodeUnsafeSnapshotRemoved.
var ErrUnsafeSnapshotRemoved = errors.New("snapshot.unsafe has been removed")

// ErrTableWithoutKey is the sentinel for CodeTableWithoutKey.
var ErrTableWithoutKey = errors.New("table has no primary key and no sorting column")

// ErrRowColumnsMismatch is the sentinel for CodeRowColumnsMismatch.
var ErrRowColumnsMismatch = errors.New("binlog row image does not match the table's columns")

// ErrResumeEventNotFound is the sentinel for CodeResumeEventNotFound.
var ErrResumeEventNotFound = errors.New("saved binlog event not found on resume")

// resumeFix is the suggested fix for CodeResumeEventNotFound.
const resumeFix = "this is a connector bug; please report it with the position from the log. To continue, reset the " +
	"pipeline's position, which snapshots every table again (expect duplicates)"

func errResumeEventNotFound(format string, args ...any) *Error {
	return newError(ErrResumeEventNotFound, CodeResumeEventNotFound, "position", resumeFix, format, args...)
}

// ErrSnapshotChunkEmpty is the sentinel for CodeSnapshotChunkEmpty.
var ErrSnapshotChunkEmpty = errors.New("snapshot of a non-empty table returned no rows")

// ErrKeyDefinitionChanged is the sentinel for CodeKeyDefinitionChanged.
var ErrKeyDefinitionChanged = errors.New("snapshot key column definition changed")

// ErrLossyDecimal is the sentinel for CodeLossyDecimal.
var ErrLossyDecimal = errors.New("decimal value is not exact")

// ErrDeleteWithoutPrimaryKey is the sentinel for CodeDeleteWithoutPrimaryKey.
var ErrDeleteWithoutPrimaryKey = errors.New("delete from a table without a primary key")

// ErrUnsupportedOperation is the sentinel for CodeUnsupportedOperation.
var ErrUnsupportedOperation = errors.New("unsupported operation")

// ErrUnknownColumn is the sentinel for CodeUnknownColumn.
var ErrUnknownColumn = errors.New("unknown column")

// ErrPayloadNotStructured is the sentinel for CodePayloadNotStructured.
var ErrPayloadNotStructured = errors.New("payload is not structured data")

// ErrPayloadEmpty is the sentinel for CodePayloadEmpty.
var ErrPayloadEmpty = errors.New("payload has no fields")

// ErrKeyColumnMissing is the sentinel for CodeKeyColumnMissing.
var ErrKeyColumnMissing = errors.New("record key is missing a primary-key column")

// ErrUnsafeCharset is the sentinel for CodeUnsafeCharset.
var ErrUnsafeCharset = errors.New("unsafe connection character set")

// ErrKeyValueNotScalar is the sentinel for CodeKeyValueNotScalar.
var ErrKeyValueNotScalar = errors.New("record key value is not a scalar")

// ErrKeyValueTypeMismatch is the sentinel for CodeKeyValueTypeMismatch.
var ErrKeyValueTypeMismatch = errors.New("record key value does not fit the key column type")

// ErrTableNotFound is the sentinel for CodeTableNotFound.
var ErrTableNotFound = errors.New("table not found")

// ErrDuplicateColumn is the sentinel for CodeDuplicateColumn.
var (
	ErrDuplicateColumn = errors.New("two fields name the same column")
	// ErrUnsignedOverflow is the sentinel for CodeUnsignedOverflow.
	ErrUnsignedOverflow = errors.New("unsigned value does not fit the column's schema type")
)
