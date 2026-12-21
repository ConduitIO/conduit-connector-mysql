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

	// CodeCDCKeyColumnMissing: a binlog event's table has no column of the key
	// the source resolved when it opened (the primary key, or the table's
	// sortingColumn): it was dropped or renamed while the source ran. The source
	// can neither build the record's key nor tell whether an update changed it,
	// so it stops (#282).
	CodeCDCKeyColumnMissing = "mysql.cdc.key_column_missing"

	// CodeKeyChangeResumeMismatch: on a restart from the position of the delete
	// a key-changing update was split into, the row after the skipped ones is
	// not a key change (or is not there). The usual cause is a table whose
	// primary key or sortingColumn changed while the pipeline was stopped: the
	// row is then compared under other key columns. Nothing is delivered (#282).
	CodeKeyChangeResumeMismatch = "mysql.cdc.key_change_resume_mismatch"

	// CodeStreamLost: the binlog stream ended (a network drop, the server closed
	// it) and the source stopped instead of reconnecting by itself. The restart
	// verifies the server and resumes from the last acked position; nothing is
	// skipped.
	CodeStreamLost = "mysql.cdc.stream_lost"

	// CodePositionOtherServer: the saved CDC position was read from another
	// server than the one the DSN reaches now, so its binlog file and offset
	// mean nothing here. The source stops instead of resuming at an unrelated
	// point and skipping or repeating records.
	CodePositionOtherServer = "mysql.cdc.position_other_server"

	// CodePositionNotInServerHistory: the saved CDC position names a GTID the
	// server has not executed (GTID_SUBSET against @@gtid_executed is false), or
	// the server no longer runs with GTIDs. The server is the one the position was
	// read from by UUID, but it was restored from a backup older than the
	// position, so the binlog file and offset name a different history.
	CodePositionNotInServerHistory = "mysql.cdc.position_not_in_server_history"

	// CodeServerVersionUnsupported: the server is a MySQL older than 8.0.1 (5.7 is
	// end of life and does not write the commit timestamp the position check uses),
	// or its version cannot be read. The source does not run against it, and there is
	// no opt-in.
	CodeServerVersionUnsupported = "mysql.server.version_unsupported"

	// CodeServerIdentityUnavailable: the server has no @@server_uuid (MariaDB), so
	// a position cannot be bound to it. Refused at every Open unless
	// cdc.allowUnverifiedServer is set.
	CodeServerIdentityUnavailable = "mysql.server.identity_unavailable"

	// CodePositionEventMismatch: the event at the saved file and offset is not the
	// event the position was written for (a server restored from an older backup
	// under the same UUID, or a replaced binlog). The source stops instead of
	// resuming in another history and skipping events.
	CodePositionEventMismatch = "mysql.cdc.position_event_mismatch"

	// CodePositionUnanchored: the saved CDC position does not name the event it
	// points at, so it cannot be checked against the binlog. Refused unless
	// cdc.allowUnverifiedServer is set.
	CodePositionUnanchored = "mysql.cdc.position_unanchored"

	// CodePositionServerUnverified: the saved CDC position does not say which
	// server it was read from (written by a version before server identity, or
	// the server has no @@server_uuid), so the source cannot tell whether
	// resuming is safe. It stops unless cdc.allowUnverifiedServer is set.
	CodePositionServerUnverified = "mysql.cdc.position_server_unverified"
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

// ErrCDCKeyColumnMissing is the sentinel for CodeCDCKeyColumnMissing.
var ErrCDCKeyColumnMissing = errors.New("binlog event has no value for a key column")

// errCDCKeyColumnMissing reports that column, a column of the table's key, is
// not in the table's columns as of a binlog event.
func errCDCKeyColumnMissing(schema, table, column, binlogFile string, endPos uint32) *Error {
	return newError(ErrCDCKeyColumnMissing, CodeCDCKeyColumnMissing, sortingColumnPath(table),
		"a column of the table's key was dropped or renamed while the source ran. Restart the pipeline: the "+
			"connector reads the table's key again when it opens. Records after that carry the new key, so check "+
			"that the destination's key matches it; rows written under the old key are not removed by the source",
		"the binlog event for table %s.%s in %s (event end offset %d) has no column %q, which is part of the key the "+
			"source uses for the table, so the record's key cannot be built and an update cannot be told to change it or not",
		schema, table, binlogFile, endPos, column)
}

// ErrKeyChangeResumeMismatch is the sentinel for CodeKeyChangeResumeMismatch.
var ErrKeyChangeResumeMismatch = errors.New("saved key-change position does not match its binlog row")

// errKeyChangeResumeMismatch reports a restart from a key-change delete
// position whose row is not a key change under the table's current key.
func errKeyChangeResumeMismatch(schema, table, binlogFile string, endPos uint32, row int, why string) *Error {
	return newError(ErrKeyChangeResumeMismatch, CodeKeyChangeResumeMismatch, "position",
		"if the table's primary key or tableConfig.<table>.sortingColumn changed while the pipeline was stopped, the "+
			"saved position was written under the old key and cannot be resumed under the new one: reset the pipeline's "+
			"position, which snapshots every table again (expect duplicates; see the README on recovery). If the key did "+
			"not change, this is a connector bug; please report it with the position from the log",
		"the saved CDC position is the delete of a key-changing update at row %d of the binlog event for table %s.%s "+
			"ending at %s:%d, but %s. Either the table's key columns changed since the position was written, or the "+
			"position does not describe this binlog",
		row, schema, table, binlogFile, endPos, why)
}

// ErrPositionOtherServer is the sentinel for CodePositionOtherServer.
var ErrPositionOtherServer = errors.New("cdc position was read from another server")

// ErrPositionNotInServerHistory is the sentinel for CodePositionNotInServerHistory.
var ErrPositionNotInServerHistory = errors.New("cdc position is not in the server's executed history")

// ErrServerVersionUnsupported is the sentinel for CodeServerVersionUnsupported.
var ErrServerVersionUnsupported = errors.New("server version not supported")

// ErrServerIdentityUnavailable is the sentinel for CodeServerIdentityUnavailable.
var ErrServerIdentityUnavailable = errors.New("server has no identity to bind positions to")

// ErrPositionEventMismatch is the sentinel for CodePositionEventMismatch.
var ErrPositionEventMismatch = errors.New("cdc position does not point at its event")

// ErrPositionUnanchored is the sentinel for CodePositionUnanchored.
var ErrPositionUnanchored = errors.New("cdc position does not name its event")

// ErrPositionServerUnverified is the sentinel for CodePositionServerUnverified.
var ErrPositionServerUnverified = errors.New("cdc position does not identify its server")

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
