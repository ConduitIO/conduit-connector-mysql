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

import "errors"

// Error codes of the type semantics (ConduitIO/conduit
// docs/design-documents/20261012-mysql-type-semantics.md). Public API, like the
// codes in errors.go.
const (
	// CodeTypesInvalid: a types.* setting has an unknown value or a combination
	// legacy mode does not allow.
	CodeTypesInvalid = "mysql.config.types_invalid"

	// CodeTypesValueUnsupported: types.decimal or types.bigintUnsigned is set to
	// "decimal" (the Avro decimal logical type), which this release does not
	// offer (decision 10 of the design).
	CodeTypesValueUnsupported = "mysql.config.types_value_unsupported"

	// CodeTypesModeRequired: a pipeline with no position and no types.mode is
	// refused (the release after the one that introduced types.mode).
	CodeTypesModeRequired = "mysql.config.types_mode_required"

	// CodeLegacyRemoved: types.mode=legacy was asked for after legacy mode was
	// removed (two releases after types.mode was introduced).
	CodeLegacyRemoved = "mysql.config.legacy_removed"

	// CodeLegacySnapshotRemoved: a legacy position still in its snapshot phase
	// was read after legacy mode was removed. There is no in-place switch.
	CodeLegacySnapshotRemoved = "mysql.config.legacy_snapshot_removed"

	// CodeSwitchInSnapshot: the configuration differs from the position's type
	// stamp while the position is in the snapshot phase. Switching would mix two
	// schemas inside one table scan; there is no override.
	CodeSwitchInSnapshot = "mysql.types.switch_in_snapshot"

	// CodeStampMismatch: the configuration differs from the position's type
	// stamp, and types.acceptChangeFrom does not name the stamp being replaced.
	CodeStampMismatch = "mysql.types.stamp_mismatch"

	// CodeUnsignedOverflowLegacySnapshot: a BIGINT UNSIGNED value above 2^63-1
	// was hit by a legacy pipeline in its snapshot phase, where no in-place
	// switch exists.
	CodeUnsignedOverflowLegacySnapshot = "mysql.types.unsigned_overflow_legacy_snapshot"

	// CodeNullInNotNull: a NULL arrived for a NOT NULL column, which only
	// happens when the row image did not carry the column.
	CodeNullInNotNull = "mysql.types.null_in_not_null"

	// CodeNullabilityUnavailable: information_schema has no nullability for a
	// column of a captured table (no privilege on it, the table was dropped), or
	// the query failed. There is no fallback to NOT NULL.
	CodeNullabilityUnavailable = "mysql.schema.nullability_unavailable"

	// CodeBinlogRowImage, CodeBinlogFormat and CodeBinlogRowValueOptions: the
	// server's binlog settings can log rows without every column. Refused at
	// Open in strict mode; a warning in legacy mode until the release after the
	// one that introduced types.mode.
	CodeBinlogRowImage        = "mysql.config.binlog_row_image"
	CodeBinlogFormat          = "mysql.config.binlog_format"
	CodeBinlogRowValueOptions = "mysql.config.binlog_row_value_options"
)

var (
	// ErrTypesInvalid is the sentinel for CodeTypesInvalid.
	ErrTypesInvalid = errors.New("invalid types configuration")
	// ErrTypesValueUnsupported is the sentinel for CodeTypesValueUnsupported.
	ErrTypesValueUnsupported = errors.New("types value not supported")
	// ErrTypesModeRequired is the sentinel for CodeTypesModeRequired.
	ErrTypesModeRequired = errors.New("types.mode is required")
	// ErrLegacyRemoved is the sentinel for CodeLegacyRemoved.
	ErrLegacyRemoved = errors.New("legacy types mode has been removed")
	// ErrLegacySnapshotRemoved is the sentinel for CodeLegacySnapshotRemoved.
	ErrLegacySnapshotRemoved = errors.New("legacy snapshot-phase position cannot be resumed")
	// ErrSwitchInSnapshot is the sentinel for CodeSwitchInSnapshot.
	ErrSwitchInSnapshot = errors.New("types configuration changed during the snapshot")
	// ErrStampMismatch is the sentinel for CodeStampMismatch.
	ErrStampMismatch = errors.New("types configuration differs from the position's stamp")
	// ErrNullInNotNull is the sentinel for CodeNullInNotNull.
	ErrNullInNotNull = errors.New("null in a NOT NULL column")
	// ErrNullabilityUnavailable is the sentinel for CodeNullabilityUnavailable.
	ErrNullabilityUnavailable = errors.New("column nullability unavailable")
	// ErrBinlogConfig matches the three binlog setting errors.
	ErrBinlogConfig = errors.New("unsafe binlog configuration")
)
