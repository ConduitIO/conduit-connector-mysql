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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

func setRelease(t *testing.T, stage releaseStage) {
	t.Helper()
	old := typesRelease
	typesRelease = stage
	t.Cleanup(func() { typesRelease = old })
}

func wantCode(is *is.I, err error, code string) {
	is.Helper()
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, code)
}

// TestSource_TypesUpgradeFromLegacy is the upgrade test: a pipeline written by the
// previous release (an unstamped position, envelope version 1 for CDC) starts in
// legacy, resumes without losing or repeating a row and keeps writing version 1
// positions; strict is refused without the token, and with it (row 6) the first
// record under the new stamp carries version 4 and a new schema version; once
// stamped, strict resumes with or without the token.
func TestSource_TypesUpgradeFromLegacy(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	table := testutils.TableName(is, db, &crashRow{})
	is.NoErr(db.Create(&crashRow{ID: 1, Val: "a"}).Error)

	base := map[string]string{"tables": table}

	// Release N-1: nothing but defaults. Its CDC position is envelope version 1.
	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, withCfg(base, nil), nil)
	is.NoErr(db.Create(&crashRow{ID: 2, Val: "b"}).Error)
	recs := drainRecords(ctx, is, source)
	last := recs[len(recs)-1]
	killSource(cancel, source)
	p := parseTestPosition(is, last.Position)
	is.True(p.CdcPosition != nil && p.Types == nil)
	is.Equal(p.Version, common.CDCPositionVersion)
	oldSchemaVersion, err := last.Metadata.GetPayloadSchemaVersion()
	is.NoErr(err)

	// This release, no settings: legacy, no duplicates, version 1 positions.
	is.NoErr(db.Create(&crashRow{ID: 3, Val: "c"}).Error)
	runCtx, cancel = context.WithCancel(ctx)
	source = testSourceOpen(runCtx, is, withCfg(base, nil), last.Position)
	got := drainRecords(ctx, is, source)
	is.Equal(len(got), 1)
	is.True(hasRecordFor(got, opencdc.OperationCreate, 3))
	p = parseTestPosition(is, got[0].Position)
	is.True(p.Types == nil)
	is.Equal(p.Version, common.CDCPositionVersion)
	pos := got[0].Position
	killSource(cancel, source)

	// Strict without the token: row 5.
	is.NoErr(db.Create(&crashRow{ID: 4, Val: "d"}).Error)
	_, err = openSource(ctx, is, withCfg(base, map[string]string{"types.mode": "strict"}), pos)
	wantCode(is, err, CodeStampMismatch)

	// Row 6: strict with the token. The next records carry the new schema version
	// and a version 4 stamp.
	runCtx, cancel = context.WithCancel(ctx)
	strict := withCfg(base, map[string]string{"types.mode": "strict", "types.acceptChangeFrom": "legacy"})
	source = testSourceOpen(runCtx, is, strict, pos)
	got = drainRecords(ctx, is, source)
	is.Equal(len(got), 1)
	is.True(hasRecordFor(got, opencdc.OperationCreate, 4))
	p = parseTestPosition(is, got[0].Position)
	is.Equal(p.Version, common.StrictPositionVersion)
	is.Equal(p.Types.Name(), "strict/string/long")
	newSchemaVersion, err := got[0].Metadata.GetPayloadSchemaVersion()
	is.NoErr(err)
	is.True(newSchemaVersion != oldSchemaVersion) // the first record under the new stamp registers a new version
	pos = got[0].Position
	killSource(cancel, source)

	// Stamped: strict resumes without the token (row 7), and with the token left in
	// (row 8, the stamp equals the configuration).
	for _, accept := range []string{"", "legacy"} {
		is.NoErr(db.Create(&crashRow{ID: int64(10 + len(accept)), Val: "z"}).Error)
		cfg := map[string]string{"types.mode": "strict"}
		if accept != "" {
			cfg["types.acceptChangeFrom"] = accept
		}
		runCtx, cancel = context.WithCancel(ctx)
		source = testSourceOpen(runCtx, is, withCfg(base, cfg), pos)
		got = drainRecords(ctx, is, source)
		is.Equal(len(got), 1)
		pos = got[0].Position
		is.Equal(parseTestPosition(is, pos).Types.Name(), "strict/string/long")
		killSource(cancel, source)
	}

	// A change of a setting needs the stamp's name as the token (row 10, row 11).
	_, err = openSource(ctx, is, withCfg(base, map[string]string{"types.mode": "strict", "types.bigintUnsigned": "string"}), pos)
	wantCode(is, err, CodeStampMismatch)
	runCtx, cancel = context.WithCancel(ctx)
	source = testSourceOpen(runCtx, is, withCfg(base, map[string]string{
		"types.mode": "strict", "types.bigintUnsigned": "string", "types.acceptChangeFrom": "strict/string/long",
	}), pos)
	killSource(cancel, source)
}

// A legacy pipeline in its snapshot phase: the callout warning, no switch (row 4),
// and the lifecycle after legacy is removed.
func TestSource_TypesLegacySnapshotPhase(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	table := testutils.TableName(is, db, &crashRow{})
	for id := int64(1); id <= 4; id++ {
		is.NoErr(db.Create(&crashRow{ID: id, Val: "a"}).Error)
	}
	base := map[string]string{"tables": table, "snapshot.fetchSize": "2"}

	// Release N-1 stopped in the middle of its snapshot.
	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, withCfg(base, nil), nil)
	var pos opencdc.Position
	for i := 0; i < 2; i++ {
		r := readOne(ctx, is, source)
		is.NoErr(source.Ack(ctx, r[0].Position))
		pos = r[0].Position
	}
	killSource(cancel, source)
	is.True(parseTestPosition(is, pos).SnapshotPosition != nil)

	t.Run("N: legacy resumes, with the callout", func(t *testing.T) {
		is := is.New(t)
		logCtx, logs := capturedLogContext()
		src, err := openSource(logCtx, is, withCfg(base, nil), pos)
		is.NoErr(err)
		t.Cleanup(func() { teardownForCleanup(src) })
		is.True(strings.Contains(logs.String(), "still in its snapshot phase"))
		is.True(strings.Contains(logs.String(), "legacy mode"))
	})
	t.Run("row 4: strict is refused with no override", func(t *testing.T) {
		is := is.New(t)
		for _, accept := range []string{"", "legacy"} {
			cfg := map[string]string{"types.mode": "strict"}
			if accept != "" {
				cfg["types.acceptChangeFrom"] = accept
			}
			_, err := openSource(ctx, is, withCfg(base, cfg), pos)
			wantCode(is, err, CodeSwitchInSnapshot)
		}
	})
	t.Run("N+2: legacy_snapshot_removed", func(t *testing.T) {
		is := is.New(t)
		setRelease(t, stageN2)
		_, err := openSource(ctx, is, withCfg(base, nil), pos)
		wantCode(is, err, CodeLegacySnapshotRemoved)
	})
}

// After one acked change event the position is a cdc position: N+2 refuses legacy
// pointing at row 6, and row 6 then succeeds.
func TestSource_TypesLegacyCDCAfterRemoval(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	table := testutils.TableName(is, db, &crashRow{})
	is.NoErr(db.Create(&crashRow{ID: 1, Val: "a"}).Error)
	pos := cdcPositionAfterOneChange(ctx, is, db, map[string]string{"tables": table})

	setRelease(t, stageN2)
	_, err := openSource(ctx, is, map[string]string{"tables": table}, pos)
	wantCode(is, err, CodeLegacyRemoved)
	var coded *Error
	is.True(errors.As(err, &coded))
	is.True(strings.Contains(coded.Fix, "types.acceptChangeFrom=legacy")) // points at row 6

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	src, err := openSource(runCtx, is, map[string]string{"tables": table, "types.mode": "strict", "types.acceptChangeFrom": "legacy"}, pos)
	is.NoErr(err)
	t.Cleanup(func() { teardownForCleanup(src) })
}

// A pipeline that has acked nothing has no position, so it is not told apart from
// a new one: legacy with a warning in N, refused from N+1, and no stamped position
// exists to disagree.
func TestSource_TypesUnstampedNeverEmitted(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	table := testutils.TableName(is, db, &crashRow{})
	cfg := func() map[string]string { return map[string]string{"tables": table, "snapshot.enabled": "false"} }

	t.Run("N", func(t *testing.T) {
		is := is.New(t)
		logCtx, logs := capturedLogContext()
		src, err := openSource(logCtx, is, cfg(), nil)
		is.NoErr(err)
		t.Cleanup(func() { teardownForCleanup(src) })
		is.True(strings.Contains(logs.String(), "types.mode=strict"))
	})
	t.Run("N+1 refuses", func(t *testing.T) {
		is := is.New(t)
		setRelease(t, stageN1)
		_, err := openSource(ctx, is, cfg(), nil)
		wantCode(is, err, CodeTypesModeRequired)
	})
}

// A user with no privilege on a captured table: information_schema returns no row
// for its columns, and Open fails with a code, not with zero columns and not with
// NOT NULL.
func TestSource_NullabilityUnavailable(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	table := testutils.TableName(is, db, &crashRow{})

	is.NoErr(db.Exec("DROP TABLE IF EXISTS nullability_other").Error)
	is.NoErr(db.Exec("CREATE TABLE nullability_other (id INT PRIMARY KEY)").Error)
	is.NoErr(db.Exec("DROP USER IF EXISTS 'lowpriv'@'%'").Error)
	is.NoErr(db.Exec("CREATE USER 'lowpriv'@'%' IDENTIFIED BY 'lowpw'").Error)
	is.NoErr(db.Exec("GRANT SELECT ON nullability_other TO 'lowpriv'@'%'").Error)
	t.Cleanup(func() {
		db.Exec("DROP USER IF EXISTS 'lowpriv'@'%'")
		db.Exec("DROP TABLE IF EXISTS nullability_other")
	})

	// The lookup itself, as that user sees the table.
	low, err := common.OpenDSN(ctx, strings.Replace(testutils.DSN, "root:meroxaadmin", "lowpriv:lowpw", 1))
	is.NoErr(err)
	defer low.Close()
	_, err = loadNullability(ctx, low, "meroxadb", table)
	is.True(err != nil)

	types := newTypesStateForOpen(strictTypes().cfg, phaseNone, low, "meroxadb")
	_, err = types.columnNullability(ctx, table, []string{"id", "val"})
	wantCode(is, err, CodeNullabilityUnavailable)

	// And Open, strict, as that user (it stops before any iterator exists).
	_, err = openSourceDSN(ctx, is, strings.Replace(testutils.DSN, "root:meroxaadmin", "lowpriv:lowpw", 1),
		map[string]string{"tables": table, "types.mode": "strict"}, nil)
	is.True(err != nil)
}

// setGlobal sets a global server variable for one test.
func setGlobal(t *testing.T, db testutils.DB, name, value string) {
	t.Helper()
	var old string
	is := is.New(t)
	is.NoErr(db.Raw("SELECT @@GLOBAL." + name).Scan(&old).Error)
	is.NoErr(db.Exec(fmt.Sprintf("SET GLOBAL %s = '%s'", name, value)).Error)
	t.Cleanup(func() { db.Exec(fmt.Sprintf("SET GLOBAL %s = '%s'", name, old)) })
}

// TestSource_BinlogSettings: binlog_format, binlog_row_image and
// binlog_row_value_options each fail Open in strict with their code. In legacy the
// same inputs warn and start in N, and fail Open from N+1. An absent variable is
// treated as unset.
func TestSource_BinlogSettings(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	table := testutils.TableName(is, db, &crashRow{})

	cases := []struct{ variable, value, code string }{
		{"binlog_row_image", "MINIMAL", CodeBinlogRowImage},
		{"binlog_row_image", "NOBLOB", CodeBinlogRowImage},
		{"binlog_format", "MIXED", CodeBinlogFormat},
		{"binlog_row_value_options", "PARTIAL_JSON", CodeBinlogRowValueOptions},
	}
	for _, tc := range cases {
		t.Run(tc.variable+"="+tc.value, func(t *testing.T) {
			is := is.New(t)
			setGlobal(t, db, tc.variable, tc.value)
			cfg := func(mode string) map[string]string {
				return map[string]string{"tables": table, "snapshot.enabled": "false", "types.mode": mode}
			}

			_, err := openSource(ctx, is, cfg("strict"), nil)
			wantCode(is, err, tc.code)
			var coded *Error
			is.True(errors.As(err, &coded))
			is.True(strings.Contains(coded.Message, tc.value) && strings.Contains(coded.Fix, "SET PERSIST"))

			logCtx, logs := capturedLogContext()
			//nolint:contextcheck // a capture context
			src, err := openSource(logCtx, is, cfg("legacy"), nil) // N: a warning
			if tc.code == CodeBinlogFormat {
				// canal itself refuses a binlog that is not ROW, after the warning.
				is.True(err != nil)
			} else {
				is.NoErr(err)
				teardownForCleanup(src)
			}
			is.True(strings.Contains(logs.String(), tc.code))

			setRelease(t, stageN1) // N+1: refused
			_, err = openSource(ctx, is, cfg("legacy"), nil)
			wantCode(is, err, tc.code)
		})
	}

	t.Run("an absent variable is unset", func(t *testing.T) {
		is := is.New(t)
		_, exists, err := globalVariable(ctx, db.SqlxDB, "no_such_variable_here")
		is.NoErr(err)
		is.True(!exists)
	})
}

// MySQL source to MySQL destination in strict mode: the target rows equal the source
// rows, NULLs and unsigned values above 2^63-1 included.
func TestSource_TypesStrictToDestination(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	const src, dst = "rt_src", "rt_dst"
	ddl := " (id INT PRIMARY KEY, n INT NULL, s VARCHAR(8) NULL, d DECIMAL(30,10) NULL, u BIGINT UNSIGNED NOT NULL)"
	for _, tbl := range []string{src, dst} {
		is.NoErr(db.Exec("DROP TABLE IF EXISTS " + tbl).Error)
		is.NoErr(db.Exec("CREATE TABLE " + tbl + ddl).Error)
		table := tbl
		t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
	}
	is.NoErr(db.Exec("INSERT INTO " + src + " VALUES (1, NULL, NULL, " +
		"12345678901234567890.1234567891, 18446744073709551615), " +
		"(2, 0, '', 0, 0)").Error)

	source := testSourceOpen(ctx, is, map[string]string{
		"tables": "^" + src + "$", "types.mode": "strict", "types.bigintUnsigned": "string",
	}, nil)
	t.Cleanup(func() { teardownForCleanup(source) })
	is.NoErr(db.Exec("INSERT INTO " + src + " VALUES (3, NULL, 'cdc', 1.5, 9223372036854775808)").Error)
	recs, err := collect(ctx, is, source)
	is.NoErr(err)
	is.Equal(len(recs), 3)

	dest, cleanup := testDestination(ctx, is)
	defer cleanup()
	for i := range recs {
		recs[i].Metadata.SetCollection(dst)
	}
	n, err := dest.Write(ctx, recs)
	is.NoErr(err)
	is.Equal(n, 3)

	type row struct {
		ID int
		N  *int
		S  *string
		D  *string
		U  string
	}
	dump := func(table string) []row {
		var out []row
		is.NoErr(db.Raw("SELECT id AS id, n AS n, s AS s, CAST(d AS CHAR) AS d, CAST(u AS CHAR) AS u FROM " + table + " ORDER BY id").Scan(&out).Error)
		return out
	}
	is.Equal(dump(dst), dump(src)) // the target equals the source, a NULL for a NULL and digit for digit
}
