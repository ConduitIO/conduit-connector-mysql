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
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

// The tests in this file cover updates that change a row's key (#282). A
// record's key is built from the row after the change, so before the fix such
// an update was one update record keyed by the new key: a destination that
// upserts and deletes by key wrote the new row and kept the row under the old
// key for ever.

const (
	keyChangeSrc = "key_change_src"
	keyChangeDst = "key_change_dst"
)

// createKeyChangeTables creates the source and destination tables, with an
// id BIGINT primary key and a val column.
func createKeyChangeTables(ctx context.Context, is *is.I, db testutils.DB) {
	const keyDDL = "id BIGINT NOT NULL PRIMARY KEY, val VARCHAR(20) NOT NULL"
	is.Helper()
	for _, table := range []string{keyChangeSrc, keyChangeDst} {
		is.NoErr(db.WithContext(ctx).Exec("DROP TABLE IF EXISTS " + table).Error)
		is.NoErr(db.WithContext(ctx).Exec("CREATE TABLE " + table + " (" + keyDDL + ")").Error)
	}
}

func execAll(ctx context.Context, is *is.I, db testutils.DB, stmts ...string) {
	is.Helper()
	for _, s := range stmts {
		is.NoErr(db.WithContext(ctx).Exec(s).Error)
	}
}

// tableRows returns the rows of a key_change table as "id=val" strings, sorted.
func tableRows(ctx context.Context, is *is.I, db testutils.DB, table string) []string {
	is.Helper()
	rows, err := db.SqlxDB.QueryContext(ctx, "SELECT id, val FROM "+table+" ORDER BY id")
	is.NoErr(err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id int64
		var val string
		is.NoErr(rows.Scan(&id, &val))
		out = append(out, fmt.Sprintf("%d=%s", id, val))
	}
	is.NoErr(rows.Err())
	return out
}

// describe renders a record as "op key", for logs and comparisons.
func describe(rec opencdc.Record) string {
	return fmt.Sprintf("%s %v", rec.Operation, rec.Key)
}

func describeAll(recs []opencdc.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = describe(r)
	}
	return out
}

// applyToDst writes records to the destination table, one at a time, the way
// the engine hands them over in order.
func applyToDst(ctx context.Context, is *is.I, recs []opencdc.Record) {
	is.Helper()
	dest, closeDest := testDestination(ctx, is)
	defer closeDest()
	for _, rec := range recs {
		rec.Metadata = maps.Clone(rec.Metadata)
		rec.Metadata.SetCollection(keyChangeDst)
		n, err := dest.Write(ctx, []opencdc.Record{rec})
		is.NoErr(err)
		is.Equal(n, 1)
	}
}

// TestSource_CDC_KeyChangeRemovesTheOldRow runs a source over a table, applies
// what it delivers to a second table through the MySQL destination, and checks
// that the two tables end up with the same rows after updates that change the
// key: one row, several rows in one binlog event, and an update that keeps the
// key.
func TestSource_CDC_KeyChangeRemovesTheOldRow(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	createKeyChangeTables(ctx, is, db)
	execAll(ctx, is, db, "INSERT INTO "+keyChangeSrc+" (id, val) VALUES (1, 'a'), (2, 'b'), (3, 'c')")

	source := testSourceOpen(ctx, is, map[string]string{"tables": keyChangeSrc}, nil)
	t.Cleanup(func() { teardownForCleanup(source) })

	snapshot := drainRecords(ctx, is, source)
	is.Equal(len(snapshot), 3)

	execAll(
		ctx, is, db,
		// One row changes its key.
		"UPDATE "+keyChangeSrc+" SET id = 10 WHERE id = 1",
		// Two rows change their key in one statement: one binlog event, two rows.
		"UPDATE "+keyChangeSrc+" SET id = id + 100 WHERE id IN (2, 3)",
		// The key stays: still one update record.
		"UPDATE "+keyChangeSrc+" SET val = 'z' WHERE id = 10",
	)

	cdc := drainRecords(ctx, is, source)
	t.Logf("CDC records: %q", describeAll(cdc))
	for _, rec := range cdc {
		t.Logf("  %s position=%s", describe(rec), rec.Position)
	}

	// Checks guard key-change-emits-delete-of-old-key.
	is.Equal(describeAll(cdc), []string{
		"delete map[id:1]",
		"create map[id:10]",
		"delete map[id:2]",
		"create map[id:102]",
		"delete map[id:3]",
		"create map[id:103]",
		"update map[id:10]",
	})

	// Every position is distinct and the order of the positions is the order
	// of the records (invariant 2): the engine matches acks to positions.
	seen := map[string]bool{}
	for _, rec := range cdc {
		is.True(!seen[string(rec.Position)])
		seen[string(rec.Position)] = true
	}

	applyToDst(ctx, is, append(snapshot, cdc...))
	is.Equal(tableRows(ctx, is, db, keyChangeDst), tableRows(ctx, is, db, keyChangeSrc))
}

// TestSource_CDC_KeyChangeCompositeKey: changing one column of a composite key
// is a key change.
func TestSource_CDC_KeyChangeCompositeKey(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	for _, table := range []string{keyChangeSrc, keyChangeDst} {
		execAll(
			ctx, is, db,
			"DROP TABLE IF EXISTS "+table,
			"CREATE TABLE "+table+" (id BIGINT NOT NULL, region VARCHAR(10) NOT NULL, val VARCHAR(20) NOT NULL, PRIMARY KEY (id, region))",
		)
	}
	execAll(ctx, is, db, "INSERT INTO "+keyChangeSrc+" VALUES (1, 'eu', 'a')")

	source := testSourceOpen(ctx, is, map[string]string{"tables": keyChangeSrc}, nil)
	t.Cleanup(func() { teardownForCleanup(source) })
	snapshot := drainRecords(ctx, is, source)

	execAll(ctx, is, db, "UPDATE "+keyChangeSrc+" SET region = 'us' WHERE id = 1")
	cdc := drainRecords(ctx, is, source)
	t.Logf("CDC records: %q", describeAll(cdc))
	is.Equal(describeAll(cdc), []string{"delete map[id:1 region:eu]", "create map[id:1 region:us]"})

	applyToDst(ctx, is, append(snapshot, cdc...))
	var n int
	is.NoErr(db.SqlxDB.GetContext(ctx, &n, "SELECT COUNT(*) FROM "+keyChangeDst+" WHERE region = 'eu'"))
	is.Equal(n, 0)
}

// TestSource_CDC_KeyChangeResumeAfterTheDelete kills the source after the
// delete of a key change was acked and its position stored, but before the
// create was, and restarts it there. The restart must deliver the create
// (invariant 3: a lost create is a lost row, the old one is already deleted),
// and nothing before it (the delete was delivered). It does so for the first
// row of a binlog event (Index 0) and for a later one, with and without
// binlog_transaction_compression (an event inside a compressed transaction has
// no offset and is found again by counting, see planResume).
func TestSource_CDC_KeyChangeResumeAfterTheDelete(t *testing.T) {
	for _, tc := range []struct {
		name       string
		deleteKey  int64
		compressed bool
		want       []string
	}{
		{"first row of the event", 2, false, []string{"create map[id:102]", "delete map[id:3]", "create map[id:103]"}},
		{"second row of the event", 3, false, []string{"create map[id:103]"}},
		{"first row, compressed transaction", 2, true, []string{"create map[id:102]", "delete map[id:3]", "create map[id:103]"}},
		{"second row, compressed transaction", 3, true, []string{"create map[id:103]"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testutils.TestContext(t)
			is := is.New(t)
			db := testutils.NewDB(t)

			createKeyChangeTables(ctx, is, db)
			execAll(ctx, is, db, "INSERT INTO "+keyChangeSrc+" (id, val) VALUES (2, 'b'), (3, 'c')")

			cfg := map[string]string{"tables": keyChangeSrc}
			runCtx, cancel := context.WithCancel(ctx)
			source := testSourceOpen(runCtx, is, cfg, nil)
			snapshot := drainRecords(ctx, is, source)

			exec := newSession(ctx, t, is)
			exec.compression(tc.compressed)
			exec("UPDATE " + keyChangeSrc + " SET id = id + 100 WHERE id IN (2, 3)")
			cdc := drainRecords(ctx, is, source)
			t.Logf("CDC records: %q", describeAll(cdc))
			is.Equal(len(cdc), 4)

			// The position stored before the kill: the delete of tc.deleteKey.
			at := slices.IndexFunc(cdc, func(r opencdc.Record) bool {
				return describe(r) == fmt.Sprintf("delete map[id:%d]", tc.deleteKey)
			})
			is.True(at >= 0)
			stored := cdc[at].Position
			t.Logf("stored position: %s", stored)
			is.Equal(parseTestPosition(is, stored).CdcPosition.Pos == 0, tc.compressed)
			killSource(cancel, source)

			restarted := testSourceOpen(ctx, is, cfg, stored)
			t.Cleanup(func() { teardownForCleanup(restarted) })
			again := drainRecords(ctx, is, restarted)
			t.Logf("after the restart: %q", describeAll(again))
			// Checks guards key-change-delete-resumes-before-row and
			// key-change-resume-skips-delivered-delete.
			is.Equal(describeAll(again), tc.want)

			delivered := append(append(snapshot, cdc[:at+1]...), again...)
			applyToDst(ctx, is, delivered)
			is.Equal(tableRows(ctx, is, db, keyChangeDst), tableRows(ctx, is, db, keyChangeSrc))
		})
	}
}

// TestSource_CDC_KeyChangeDuringSnapshot changes a key after the snapshot read
// the row and before CDC started streaming. The snapshot delivers the old key;
// CDC, which starts at the position the snapshot captured, must delete it.
func TestSource_CDC_KeyChangeDuringSnapshot(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	createKeyChangeTables(ctx, is, db)
	execAll(ctx, is, db, "INSERT INTO "+keyChangeSrc+" (id, val) VALUES (1, 'a'), (2, 'b'), (3, 'c')")

	cfg := map[string]string{"tables": keyChangeSrc, "snapshot.fetchSize": "1"}
	source := testSourceOpen(ctx, is, cfg, nil)
	t.Cleanup(func() { teardownForCleanup(source) })

	// Read the first snapshot record, then change its key while the snapshot
	// still runs: the change is after the snapshot's start position, so CDC
	// delivers it.
	first, err := source.ReadN(ctx, 1)
	is.NoErr(err)
	is.Equal(describeAll(first), []string{"snapshot map[id:1]"})
	is.NoErr(source.Ack(ctx, first[0].Position))
	execAll(ctx, is, db, "UPDATE "+keyChangeSrc+" SET id = 50 WHERE id = 1")

	rest := drainRecords(ctx, is, source)
	t.Logf("records: %q", describeAll(rest))

	applyToDst(ctx, is, append(first, rest...))
	is.Equal(tableRows(ctx, is, db, keyChangeDst), tableRows(ctx, is, db, keyChangeSrc))
}

// TestSource_CDC_KeyColumnDroppedFailsClosed drops a key column while the
// source runs. The source cannot build a record's key, nor tell whether an
// update changed it, so it must stop with a coded error rather than deliver.
func TestSource_CDC_KeyColumnDroppedFailsClosed(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	execAll(
		ctx, is, db,
		"DROP TABLE IF EXISTS "+keyChangeSrc,
		"CREATE TABLE "+keyChangeSrc+" (id BIGINT NOT NULL, region VARCHAR(10) NOT NULL, val VARCHAR(20) NOT NULL, PRIMARY KEY (id, region))",
		"INSERT INTO "+keyChangeSrc+" VALUES (1, 'eu', 'a'), (2, 'eu', 'b')",
	)

	source := testSourceOpen(ctx, is, map[string]string{"tables": keyChangeSrc}, nil)
	t.Cleanup(func() { teardownForCleanup(source) })
	_ = drainRecords(ctx, is, source)

	execAll(
		ctx, is, db,
		"ALTER TABLE "+keyChangeSrc+" DROP COLUMN region",
		"UPDATE "+keyChangeSrc+" SET id = 10 WHERE id = 1",
	)

	got, readErr := readKeyChangeSource(ctx, source)
	t.Logf("records: %q, error: %v", describeAll(got), readErr)
	is.Equal(len(got), 0)
	// Checks guard cdc-key-column-present.
	is.True(readErr != nil)
	var coded *Error
	is.True(errors.As(readErr, &coded))
	is.Equal(coded.Code, CodeCDCKeyColumnMissing)
}

// readUntilError reads from source until it returns an error other than a
// timeout or a backoff retry, or for 15 seconds.
func readKeyChangeSource(ctx context.Context, source *Source) ([]opencdc.Record, error) {
	deadline := time.Now().Add(15 * time.Second)
	var got []opencdc.Record
	for time.Now().Before(deadline) {
		readCtx, cancel := context.WithTimeout(ctx, time.Second)
		recs, err := source.ReadN(readCtx, 10)
		cancel()
		got = append(got, recs...)
		if err != nil && !errors.Is(err, context.DeadlineExceeded) && !strings.Contains(err.Error(), "backoff retry") {
			return got, err
		}
	}
	return got, nil
}

// rewritePosition returns pos with its CDC position changed by edit, in the
// same envelope.
func rewritePosition(is *is.I, pos opencdc.Position, edit func(*common.CdcPosition)) opencdc.Position {
	is.Helper()
	parsed := parseTestPosition(is, pos)
	is.True(parsed.CdcPosition != nil)
	edit(parsed.CdcPosition)
	return parsed.CdcPosition.ToSDKPositionStamped(parsed.Types)
}

// requireKeyChangeResumeMismatch restarts the source at pos and requires it to
// stop with CodeKeyChangeResumeMismatch before delivering anything.
func requireKeyChangeResumeMismatch(ctx context.Context, t *testing.T, is *is.I, cfg map[string]string, pos opencdc.Position) {
	t.Helper()
	restarted := testSourceOpen(ctx, is, cfg, pos)
	t.Cleanup(func() { teardownForCleanup(restarted) })
	got, err := readKeyChangeSource(ctx, restarted)
	t.Logf("after the restart: records %q, error: %v", describeAll(got), err)
	is.Equal(len(got), 0)
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodeKeyChangeResumeMismatch)
}

// TestSource_CDC_KeyChangeDeleteOnPlainUpdateFailsClosed: a position that says
// "the delete of a key change of row 0" on an update that kept its key does not
// describe the binlog. The source must stop, not deliver the row as a plain
// update (its delete would be lost if the position were right).
func TestSource_CDC_KeyChangeDeleteOnPlainUpdateFailsClosed(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	createKeyChangeTables(ctx, is, db)
	execAll(ctx, is, db, "INSERT INTO "+keyChangeSrc+" (id, val) VALUES (1, 'a')")

	cfg := map[string]string{"tables": keyChangeSrc}
	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, cfg, nil)
	_ = drainRecords(ctx, is, source)
	execAll(ctx, is, db, "UPDATE "+keyChangeSrc+" SET val = 'b' WHERE id = 1")
	cdc := drainRecords(ctx, is, source)
	is.Equal(describeAll(cdc), []string{"update map[id:1]"})
	killSource(cancel, source)

	tampered := rewritePosition(is, cdc[0].Position, func(p *common.CdcPosition) {
		p.Index, p.KeyChangeDelete = p.Index-1, true
	})
	t.Logf("tampered position: %s", tampered)
	requireKeyChangeResumeMismatch(ctx, t, is, cfg, tampered)
}

// TestSource_CDC_KeyChangeDeletePastEventFailsClosed: a key-change delete
// position whose row is past the end of its event does not describe the binlog.
func TestSource_CDC_KeyChangeDeletePastEventFailsClosed(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	createKeyChangeTables(ctx, is, db)
	execAll(ctx, is, db, "INSERT INTO "+keyChangeSrc+" (id, val) VALUES (2, 'b'), (3, 'c')")

	cfg := map[string]string{"tables": keyChangeSrc}
	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, cfg, nil)
	_ = drainRecords(ctx, is, source)
	execAll(ctx, is, db, "UPDATE "+keyChangeSrc+" SET id = id + 100 WHERE id IN (2, 3)")
	// A later event, which a source that ignored the mismatch would deliver.
	execAll(ctx, is, db, "INSERT INTO "+keyChangeSrc+" (id, val) VALUES (7, 'g')")
	cdc := drainRecords(ctx, is, source)
	is.Equal(len(cdc), 5)
	killSource(cancel, source)

	// The create of the event's last row (idx 1), marked as a delete: a
	// restart would look for row 2 of a two-row event.
	last := cdc[3]
	is.Equal(describe(last), "create map[id:103]")
	tampered := rewritePosition(is, last.Position, func(p *common.CdcPosition) { p.KeyChangeDelete = true })
	t.Logf("tampered position: %s", tampered)
	requireKeyChangeResumeMismatch(ctx, t, is, cfg, tampered)
}

// TestSource_CDC_KeyChangeResumeAfterKeyRedefinedFailsClosed: the pipeline
// stops right after the delete of a key change, and the table's primary key is
// redefined before it restarts. Under the new key the replayed row is not a key
// change, so the source cannot tell what its delete position meant; it stops
// with an error that names this cause, instead of blaming the binlog.
func TestSource_CDC_KeyChangeResumeAfterKeyRedefinedFailsClosed(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	createKeyChangeTables(ctx, is, db)
	execAll(ctx, is, db, "INSERT INTO "+keyChangeSrc+" (id, val) VALUES (1, 'a')")

	cfg := map[string]string{"tables": keyChangeSrc}
	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, cfg, nil)
	_ = drainRecords(ctx, is, source)
	execAll(ctx, is, db, "UPDATE "+keyChangeSrc+" SET id = 10 WHERE id = 1")
	cdc := drainRecords(ctx, is, source)
	is.Equal(describeAll(cdc), []string{"delete map[id:1]", "create map[id:10]"})
	killSource(cancel, source)

	execAll(ctx, is, db, "ALTER TABLE "+keyChangeSrc+" DROP PRIMARY KEY, ADD PRIMARY KEY (val)")
	requireKeyChangeResumeMismatch(ctx, t, is, cfg, cdc[0].Position)
}
