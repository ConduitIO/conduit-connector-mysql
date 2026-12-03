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
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// Regression for #209 and #210, composite keys: a BIT or ENUM column inside a
// primary key must be bounded and paged by its number as well. The literals are
// in key order, which is the definition order of the ENUM, not its label order.
func TestSnapshotResume_CompositeOrdinalKey(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	const table = "kt_composite_ordinal"
	is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
	is.NoErr(db.Exec("CREATE TABLE " + table +
		" (e ENUM('c','a','b') NOT NULL, b BIT(8) NOT NULL, v INT NOT NULL, PRIMARY KEY (e, b))").Error)
	rows := []string{"('c', b'00000001')", "('c', b'00000010')", "('a', b'00000001')", "('a', b'10000000')", "('b', b'00000001')", "('b', b'00000011')"}
	for i, r := range rows {
		is.NoErr(db.Exec(fmt.Sprintf("INSERT INTO %s (e, b, v) VALUES %s", table, r[:len(r)-1]+fmt.Sprintf(", %d)", i+1))).Error)
	}
	cfg := func() map[string]string {
		return map[string]string{"tables": "^" + table + "$", "snapshot.fetchSize": "2"}
	}

	for k := 0; k < len(rows); k++ {
		t.Run(fmt.Sprintf("resume_after_%d", k), func(t *testing.T) {
			is := is.New(t)
			runCtx, cancel := context.WithCancel(ctx)
			source := testSourceOpen(runCtx, is, cfg(), nil)
			var pos opencdc.Position
			for i := 1; i <= k; i++ {
				recs := readOne(ctx, is, source)
				is.Equal(payloadInt(recs[0]), int64(i))
				is.NoErr(source.Ack(ctx, recs[0].Position))
				pos = recs[0].Position
			}
			killSource(cancel, source)

			restartCtx, restartCancel := context.WithCancel(ctx)
			defer restartCancel()
			source2 := testSourceOpen(restartCtx, is, cfg(), pos)
			t.Cleanup(func() { teardownForCleanup(source2) })
			for want := k + 1; want <= len(rows); want++ {
				recs := readOne(ctx, is, source2)
				is.Equal(payloadInt(recs[0]), int64(want)) // no row skipped or repeated
				is.NoErr(source2.Ack(ctx, recs[0].Position))
			}
		})
	}
}

// Upgrade tests: the positions below are the literal bytes v0.6.0 wrote (envelope
// version 2), produced by its own encoder, not by this build's.
//
// An ENUM key was saved as its label, which cannot seek in a column paged by
// number: the table restarts from its first row (duplicates, never a gap) and the
// positions written then hold the number and the column definition. A key of any
// other type resumes exactly as before.
func TestSnapshotResume_FromV060Position(t *testing.T) {
	tests := []struct {
		name string
		// ddl and rows build the table; position is the v0.6.0 snapshot position
		// after row 2 was delivered, with %s for the table name.
		ddl      string
		position string
		// first is the v of the first record delivered after the resume.
		first int64
	}{
		{
			name:     "enum label restarts the table",
			ddl:      "k ENUM('a','b','c','d') NOT NULL PRIMARY KEY",
			position: `{"version":2,"snapshot_position":{"snapshots":{"%s":{"SingleKey":{"last_read":{"t":"bytes","v":"Yg=="},"snapshot_end":{"t":"bytes","v":"ZA=="},"key_type":"enum"},"MultipleKey":null}}}}`,
			first:    1,
		},
		{
			name:     "int key resumes after the saved row",
			ddl:      "k INT NOT NULL PRIMARY KEY",
			position: `{"version":2,"snapshot_position":{"snapshots":{"%s":{"SingleKey":{"last_read":{"t":"int64","v":"2"},"snapshot_end":{"t":"int64","v":"4"},"key_type":"int"},"MultipleKey":null}}}}`,
			first:    3,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testutils.TestContext(t)
			is := is.New(t)
			db := testutils.NewDB(t)

			const table = "kt_v060_upgrade"
			is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
			is.NoErr(db.Exec("CREATE TABLE " + table + " (" + tc.ddl + ", v INT NOT NULL)").Error)
			if strings.Contains(tc.ddl, "ENUM") {
				is.NoErr(db.Exec("INSERT INTO " + table + " VALUES ('a',1),('b',2),('c',3),('d',4)").Error)
			} else {
				is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1,1),(2,2),(3,3),(4,4)").Error)
			}
			pos := opencdc.Position(fmt.Sprintf(tc.position, table))
			is.Equal(parseTestPosition(is, pos).Version, 2) // a real v2 envelope

			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			source := testSourceOpen(runCtx, is, map[string]string{"tables": "^" + table + "$", "snapshot.fetchSize": "2"}, pos)
			t.Cleanup(func() { teardownForCleanup(source) })
			for want := tc.first; want <= 4; want++ {
				recs := readOne(ctx, is, source)
				is.Equal(payloadInt(recs[0]), want)
				is.NoErr(source.Ack(ctx, recs[0].Position))
			}
		})
	}
}

// The same for a composite key holding an ENUM and a BIT.
func TestSnapshotResume_CompositeFromV060Position(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	const table = "kt_v060_composite"
	is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
	is.NoErr(db.Exec("CREATE TABLE " + table + " (e ENUM('c','a','b') NOT NULL, b BIT(8) NOT NULL, v INT NOT NULL, PRIMARY KEY (e, b))").Error)
	is.NoErr(db.Exec("INSERT INTO " + table + " VALUES ('c',b'1',1),('c',b'10',2),('a',b'1',3),('a',b'11',4)").Error)
	// v0.6.0's bytes for last_read ('c', b'10') (labels and bit bytes as bytes).
	pos := opencdc.Position(fmt.Sprintf(`{"version":2,"snapshot_position":{"snapshots":{"%s":{"SingleKey":null,"MultipleKey":[{"key_name":"e","last_read":{"t":"bytes","v":"Yw=="},"snapshot_end":{"t":"bytes","v":"Yg=="},"key_type":"enum"},{"key_name":"b","last_read":{"t":"bytes","v":"Ag=="},"snapshot_end":{"t":"bytes","v":"Aw=="},"key_type":"bit"}]}}}}`, table))

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	source := testSourceOpen(runCtx, is, map[string]string{"tables": "^" + table + "$", "snapshot.fetchSize": "2"}, pos)
	t.Cleanup(func() { teardownForCleanup(source) })
	for want := int64(1); want <= 4; want++ { // restarted from the first row
		recs := readOne(ctx, is, source)
		is.Equal(payloadInt(recs[0]), want)
		is.NoErr(source.Ack(ctx, recs[0].Position))
	}
}

// Regression for the review of #263: an ENUM redefined while the pipeline was
// down gave the saved number another meaning, and the resume delivered b and a
// again and never c and d. It now stops with a coded error, and so does a
// redefinition while the snapshot runs.
func TestSnapshotResume_EnumRedefinedFailsClosed(t *testing.T) {
	setup := func(t *testing.T, is *is.I) testutils.DB {
		db := testutils.NewDB(t)
		const table = "kt_enum_redefined"
		is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
		is.NoErr(db.Exec("CREATE TABLE " + table + " (k ENUM('a','b','c','d') NOT NULL PRIMARY KEY, v INT NOT NULL)").Error)
		is.NoErr(db.Exec("INSERT INTO " + table + " VALUES ('a',1),('b',2),('c',3),('d',4)").Error)
		t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
		return db
	}
	const table = "kt_enum_redefined"
	cfg := func() map[string]string {
		return map[string]string{"tables": "^" + table + "$", "snapshot.fetchSize": "2"}
	}
	wantCoded := func(is *is.I, err error) {
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodeKeyDefinitionChanged)
	}

	t.Run("while the pipeline is down", func(t *testing.T) {
		ctx := testutils.TestContext(t)
		is := is.New(t)
		db := setup(t, is)

		runCtx, cancel := context.WithCancel(ctx)
		source := testSourceOpen(runCtx, is, cfg(), nil)
		var pos opencdc.Position
		for i := 1; i <= 2; i++ {
			recs := readOne(ctx, is, source)
			is.NoErr(source.Ack(ctx, recs[0].Position))
			pos = recs[0].Position
		}
		killSource(cancel, source)

		is.NoErr(db.Exec("ALTER TABLE " + table + " MODIFY k ENUM('d','c','b','a') NOT NULL").Error)

		src2, err := openSnapshotSource(ctx, is, cfg(), pos)
		if err == nil {
			teardownForCleanup(src2)
		}
		wantCoded(is, err)
	})

	t.Run("a value inserted mid-list", func(t *testing.T) {
		ctx := testutils.TestContext(t)
		is := is.New(t)
		db := setup(t, is)

		runCtx, cancel := context.WithCancel(ctx)
		source := testSourceOpen(runCtx, is, cfg(), nil)
		var pos opencdc.Position
		for i := 1; i <= 2; i++ {
			recs := readOne(ctx, is, source)
			is.NoErr(source.Ack(ctx, recs[0].Position))
			pos = recs[0].Position
		}
		killSource(cancel, source)

		is.NoErr(db.Exec("ALTER TABLE " + table + " MODIFY k ENUM('a','x','b','c','d') NOT NULL").Error)

		src2, err := openSnapshotSource(ctx, is, cfg(), pos)
		if err == nil {
			teardownForCleanup(src2)
		}
		wantCoded(is, err)
	})

	t.Run("while the snapshot runs", func(t *testing.T) {
		ctx := testutils.TestContext(t)
		is := is.New(t)
		db := setup(t, is)

		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		source := testSourceOpen(runCtx, is, cfg(), nil)
		t.Cleanup(func() { teardownForCleanup(source) })
		recs := readOne(ctx, is, source)
		is.NoErr(source.Ack(ctx, recs[0].Position))

		is.NoErr(db.Exec("ALTER TABLE " + table + " MODIFY k ENUM('d','c','b','a') NOT NULL").Error)

		var err error
		for i := 0; i < 10 && err == nil; i++ {
			readCtx, c := context.WithTimeout(ctx, 20*time.Second)
			var got []opencdc.Record
			got, err = source.ReadN(readCtx, 1)
			c()
			for _, r := range got {
				is.NoErr(source.Ack(ctx, r.Position))
			}
		}
		wantCoded(is, err)
	})

	t.Run("an unchanged definition resumes", func(t *testing.T) {
		ctx := testutils.TestContext(t)
		is := is.New(t)
		setup(t, is)

		runCtx, cancel := context.WithCancel(ctx)
		source := testSourceOpen(runCtx, is, cfg(), nil)
		var pos opencdc.Position
		for i := 1; i <= 2; i++ {
			recs := readOne(ctx, is, source)
			is.NoErr(source.Ack(ctx, recs[0].Position))
			pos = recs[0].Position
		}
		killSource(cancel, source)

		restartCtx, restartCancel := context.WithCancel(ctx)
		defer restartCancel()
		source2 := testSourceOpen(restartCtx, is, cfg(), pos)
		t.Cleanup(func() { teardownForCleanup(source2) })
		for want := int64(3); want <= 4; want++ {
			recs := readOne(ctx, is, source2)
			is.Equal(payloadInt(recs[0]), want)
			is.NoErr(source2.Ack(ctx, recs[0].Position))
		}
	})
}

// The backstop: a table that has rows whose first chunk returns none fails with
// a coded error, whatever the key type.
func TestFetchWorker_FirstChunkEmptyFails(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	const table = "kt_first_chunk_empty"
	is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
	is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, v INT)").Error)
	is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1,1),(2,2),(3,3)").Error)

	w := newFetchWorkerByKey("id", common.TablePositionSingleKey{}, fetchWorkerConfig{
		db: db.SqlxDB, data: make(chan fetchData, 10), table: table, fetchSize: 10,
	}).(*fetchWorkerSingleKey)
	empty, err := w.fetchStartEnd(ctx)
	is.NoErr(err)
	is.True(!empty)

	// Bounds that match no row, as a type mismatch would produce.
	w.start, w.end = int64(100), int64(200)
	runCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = w.run(runCtx)
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodeSnapshotChunkEmpty)

	t.Run("a resumed worker may find nothing", func(t *testing.T) {
		is := is.New(t)
		is.NoErr(errFirstChunkEmpty(table, 0, true))
		is.NoErr(errFirstChunkEmpty(table, 1, false))
	})
}

// openSnapshotSource opens a source on the test server and returns Open's error.
func openSnapshotSource(ctx context.Context, is *is.I, cfg map[string]string, pos opencdc.Position) (*Source, error) {
	source := &Source{}
	cfg["dsn"] = testutils.DSN
	cfg["cdc.disableLogs"] = "true"
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams))
	return source, source.Open(ctx, pos)
}

// Regression for the second review of #263: the definition check ran before the
// chunk's SELECT, so an ALTER committed between the two paged and numbered the
// chunk under the new definition, stamped its positions with the old one, and a
// resume after restoring the definition skipped rows. The hook lands the ALTER
// exactly between the check and the SELECT; the chunk must be discarded.
func TestSnapshotResume_EnumRedefinedBetweenCheckAndSelect(t *testing.T) {
	for name, composite := range map[string]bool{"single key": false, "composite key": true} {
		t.Run(name, func(t *testing.T) {
			ctx := testutils.TestContext(t)
			is := is.New(t)
			db := testutils.NewDB(t)

			const table = "kt_enum_race"
			is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
			if composite {
				is.NoErr(db.Exec("CREATE TABLE " + table + " (k ENUM('a','b','c','d') NOT NULL, n INT NOT NULL, v INT NOT NULL, PRIMARY KEY (k, n))").Error)
				is.NoErr(db.Exec("INSERT INTO " + table + " VALUES ('a',1,1),('b',1,2),('c',1,3),('d',1,4)").Error)
			} else {
				is.NoErr(db.Exec("CREATE TABLE " + table + " (k ENUM('a','b','c','d') NOT NULL PRIMARY KEY, v INT NOT NULL)").Error)
				is.NoErr(db.Exec("INSERT INTO " + table + " VALUES ('a',1),('b',2),('c',3),('d',4)").Error)
			}
			t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })

			calls := 0
			testHookBeforeChunkSelect = func() {
				calls++
				if calls == 1 { // the first chunk: after its check, before its SELECT
					is.NoErr(db.Exec("ALTER TABLE " + table + " MODIFY k ENUM('d','c','b','a') NOT NULL").Error)
				}
			}
			t.Cleanup(func() { testHookBeforeChunkSelect = nil })

			runCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			source := testSourceOpen(runCtx, is, map[string]string{"tables": "^" + table + "$", "snapshot.fetchSize": "2"}, nil)
			t.Cleanup(func() { teardownForCleanup(source) })

			var delivered int
			var err error
			for i := 0; i < 6 && err == nil; i++ {
				readCtx, c := context.WithTimeout(ctx, 20*time.Second)
				var got []opencdc.Record
				got, err = source.ReadN(readCtx, 1)
				c()
				delivered += len(got)
			}
			var coded *Error
			is.True(errors.As(err, &coded))
			is.Equal(coded.Code, CodeKeyDefinitionChanged)
			is.Equal(delivered, 0) // the chunk read under the new definition was discarded
		})
	}
}
