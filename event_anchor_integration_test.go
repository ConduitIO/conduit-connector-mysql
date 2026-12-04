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
	"github.com/matryer/is"
)

// TestSource_Open_RefusesPositionAfterBackupRestore is the regression test for
// #266. A server is restored from a backup older than the saved position: it keeps
// its @@server_uuid and its binlog file names, and, when the workload is the same
// shape, writes events of the same sizes at the same offsets, so the saved offset
// is an event boundary in the new history. The restore is modelled the way a
// restore looks to the binlog: the same statements up to the backup point, then
// different rows of the same size, a second later. Before the anchor the source
// resumed there and skipped the new history's events with no error (also with
// gtid_mode=ON, where the same GNOs are executed again and GTID_SUBSET passes).
func TestSource_Open_RefusesPositionAfterBackupRestore(t *testing.T) {
	for _, tc := range []struct {
		name string
		dsn  func(t *testing.T) string
	}{
		{"gtid_mode=OFF", func(*testing.T) string { return testutils.DSN }},
		{"gtid_mode=ON", gtidServerDSN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dsn := tc.dsn(t)
			onServer(dsn, func() {
				ctx := testutils.TestContext(t)
				is := is.New(t)
				db := testutils.NewDB(t)
				const table = "restore_anchor"
				t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })

				// The same statements, in the same order, from the same empty state: the
				// backup point.
				toBackupPoint := func() {
					is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
					is.NoErr(db.Exec("RESET MASTER").Error)
					is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, v CHAR(4))").Error)
					is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1,'base'),(2,'base'),(3,'base')").Error)
				}
				cfg := func() map[string]string {
					return map[string]string{"tables": "^" + table + "$", "snapshot.enabled": "false"}
				}

				// The history the position was written in.
				toBackupPoint()
				runCtx, cancel := context.WithCancel(ctx)
				source, err := openOn(runCtx, is, dsn, cfg(), nil)
				is.NoErr(err)
				is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (4,'aaaa'),(5,'aaaa')").Error)
				recs := drainRecords(ctx, is, source)
				is.True(len(recs) >= 2)
				pos := recs[len(recs)-1].Position
				saved := parseTestPosition(is, pos).CdcPosition
				is.True(saved.Anchor.Anchored())
				killSource(cancel, source)

				// The restore: the same history up to the backup point, then other rows
				// of the same size, written later. The UUID and the file name are the same.
				time.Sleep(1200 * time.Millisecond)
				var uuidBefore, uuidAfter string
				is.NoErr(db.Raw("SELECT @@server_uuid").Scan(&uuidBefore).Error)
				toBackupPoint()
				is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (6,'bbbb'),(7,'bbbb')").Error)
				is.NoErr(db.Raw("SELECT @@server_uuid").Scan(&uuidAfter).Error)
				is.Equal(uuidBefore, uuidAfter)
				var file string
				var offset uint64
				var ignore any
				is.NoErr(db.Raw("SHOW MASTER STATUS").Row().Scan(&file, &offset, &ignore, &ignore, &ignore))
				is.Equal(file, saved.Name)           // the same file name
				is.True(uint32(offset) >= saved.Pos) // the log reaches the saved offset, which is a boundary here too (same sizes)

				src2, err := openOn(ctx, is, dsn, cfg(), pos)
				if err == nil {
					teardownForCleanup(src2)
				}
				var coded *Error
				is.True(errors.As(err, &coded))
				is.Equal(coded.Code, CodePositionEventMismatch)
				// refused for the right reason: the event it reads is a rows event (or the
				// GTID event) of the new history, not a format description
				is.True(!strings.Contains(coded.Message, "(type 15,"))
			})
		})
	}
}

// The same server, not restored: the anchor passes and the resume works.
func TestSource_Open_AnchoredPositionResumes(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	table := testutils.TableName(is, db, &crashRow{})
	is.NoErr(db.Create(&crashRow{ID: 1, Val: "a"}).Error)

	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, map[string]string{"tables": table}, nil)
	is.NoErr(db.Create(&crashRow{ID: 2, Val: "b"}).Error)
	recs := drainRecords(ctx, is, source)
	pos := recs[len(recs)-1].Position
	is.True(parseTestPosition(is, pos).CdcPosition.Anchor.Anchored())
	killSource(cancel, source)

	is.NoErr(db.Create(&crashRow{ID: 3, Val: "c"}).Error)
	runCtx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	src2, err := openOn(runCtx2, is, testutils.DSN, map[string]string{"tables": table}, pos)
	is.NoErr(err)
	t.Cleanup(func() { teardownForCleanup(src2) })
	got := drainRecords(ctx, is, src2)
	is.Equal(len(got), 1)
	is.True(hasRecordFor(got, opencdc.OperationCreate, 3))
}

// TestSource_Open_RefusesPositionAfterRestoreSameSecond closes the two cases the
// first version left open. In both the restored history writes events that agree
// with the saved ones in everything a rows event header says: offset, size, type,
// server_id and timestamp (the session's TIMESTAMP is pinned, which is what an
// identical event in the same second looks like). What differs is the commit time
// of the transaction's GTID event, which MySQL writes before every transaction, an
// anonymous one with gtid_mode=OFF, in microseconds.
//
// With binlog_transaction_compression=ON the rows events of a transaction have no
// offset at all, so the position is anchored by the GTID event alone; before, such
// a position was unanchored and needed cdc.allowUnverifiedServer for good.
func TestSource_Open_RefusesPositionAfterRestoreSameSecond(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dsn        func(t *testing.T) string
		compressed bool
	}{
		{"gtid_mode=OFF", func(*testing.T) string { return testutils.DSN }, false},
		{"gtid_mode=ON", gtidServerDSN, false},
		{"gtid_mode=OFF, compressed", func(*testing.T) string { return testutils.DSN }, true},
		{"gtid_mode=ON, compressed", gtidServerDSN, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dsn := tc.dsn(t)
			onServer(dsn, func() {
				ctx := testutils.TestContext(t)
				is := is.New(t)
				db := testutils.NewDB(t)
				const table = "restore_same_second"
				t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })

				toBackupPoint := func() {
					is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
					is.NoErr(db.Exec("RESET MASTER").Error)
					is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, v CHAR(4))").Error)
					is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1,'base'),(2,'base'),(3,'base')").Error)
				}
				// write inserts two rows on a session whose clock is pinned to ts.
				write := func(ts int64, v string) {
					conn, err := db.SqlxDB.Conn(ctx)
					is.NoErr(err)
					defer func() {
						// the connection goes back to the pool: undo the session settings
						execOn(ctx, is, conn, "SET SESSION TIMESTAMP = DEFAULT")
						execOn(ctx, is, conn, "SET SESSION binlog_transaction_compression = OFF")
						conn.Close()
					}()
					execOn(ctx, is, conn, fmt.Sprintf("SET SESSION TIMESTAMP = %d", ts))
					if tc.compressed {
						execOn(ctx, is, conn, "SET SESSION binlog_transaction_compression = ON")
					}
					execOn(ctx, is, conn, "INSERT INTO "+table+" VALUES (4,'"+v+"'),(5,'"+v+"')")
				}
				cfg := func() map[string]string {
					return map[string]string{"tables": "^" + table + "$", "snapshot.enabled": "false"}
				}

				masterPos := func() (string, uint64) {
					var f string
					var o uint64
					var ignore any
					is.NoErr(db.Raw("SHOW MASTER STATUS").Row().Scan(&f, &o, &ignore, &ignore, &ignore))
					return f, o
				}
				pinned := time.Now().Unix()
				toBackupPoint()
				fileA, offA := masterPos()
				runCtx, cancel := context.WithCancel(ctx)
				source, err := openOn(runCtx, is, dsn, cfg(), nil)
				is.NoErr(err)
				write(pinned, "aaaa")
				recs := drainRecords(ctx, is, source)
				is.True(len(recs) >= 2)
				pos := recs[len(recs)-1].Position
				saved := parseTestPosition(is, pos).CdcPosition
				is.True(saved.Anchor.Anchored())
				is.True(saved.Anchor.GTIDStart != 0)    // every transaction has a GTID event, anonymous or not
				is.True(saved.Anchor.GTIDCommitUs != 0) // with a commit time
				if tc.compressed {
					is.Equal(saved.Anchor.Start, uint32(0)) // the rows event has no offset: the GTID event is the anchor
				}
				killSource(cancel, source)

				toBackupPoint()
				fileB, offB := masterPos()
				is.Equal(fileB, fileA) // the same history up to the backup point
				is.Equal(offB, offA)
				write(pinned, "bbbb") // the same header, a different commit time

				src2, err := openOn(ctx, is, dsn, cfg(), pos)
				if err == nil {
					teardownForCleanup(src2)
				}
				var coded *Error
				is.True(errors.As(err, &coded))
				is.Equal(coded.Code, CodePositionEventMismatch)
				is.True(strings.Contains(coded.Message, "committed at") || strings.Contains(coded.Message, "transaction at offset"))
			})
		})
	}
}

// TestSource_Open_RefusesMidSnapshotPositionAfterRestore: a restart in the middle of
// a snapshot resumes CDC from the snapshot's start position (P0). P0 used to be the
// end of the log and named no event, so a same-UUID restore between the snapshot's
// start and the restart, followed by new writes past P0's offset, resumed CDC in
// another history and never delivered the changes to the rows already copied. P0 is
// now in a binlog file the snapshot created, anchored by that file's first event.
// The restore is modelled the way it looks in the binlog: the binlog starts over
// (RESET MASTER) and reaches the same file name a second later.
func TestSource_Open_RefusesMidSnapshotPositionAfterRestore(t *testing.T) {
	for _, tc := range []struct {
		name string
		dsn  func(t *testing.T) string
	}{
		{"gtid_mode=OFF", func(*testing.T) string { return testutils.DSN }},
		{"gtid_mode=ON", gtidServerDSN},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dsn := tc.dsn(t)
			onServer(dsn, func() {
				ctx := testutils.TestContext(t)
				is := is.New(t)
				db := testutils.NewDB(t)
				const table = "restore_mid_snapshot"
				t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })
				cfg := func() map[string]string {
					return map[string]string{"tables": "^" + table + "$", "snapshot.fetchSize": "2"}
				}

				toBackupPoint := func() {
					is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
					is.NoErr(db.Exec("RESET MASTER").Error)
					is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, v CHAR(4))").Error)
					is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1,'base'),(2,'base'),(3,'base'),(4,'base'),(5,'base')").Error)
				}
				toBackupPoint()

				runCtx, cancel := context.WithCancel(ctx)
				source, err := openOn(runCtx, is, dsn, cfg(), nil)
				is.NoErr(err)
				var pos opencdc.Position
				for i := 0; i < 2; i++ { // part of the snapshot
					r := readOne(ctx, is, source)
					is.NoErr(source.Ack(ctx, r[0].Position))
					pos = r[0].Position
				}
				killSource(cancel, source)
				p := parseTestPosition(is, pos)
				is.True(p.SnapshotPosition != nil && p.SnapshotPosition.CDCStart != nil)
				start := p.SnapshotPosition.CDCStart
				is.True(start.Anchor != nil && start.Anchor.File) // the snapshot's start is anchored to its binlog file

				// The restore: the binlog starts over and reaches the same file name later.
				time.Sleep(1200 * time.Millisecond)
				toBackupPoint() // the same history up to the backup point (the same executed GTIDs)
				is.NoErr(db.Exec("FLUSH BINARY LOGS").Error)
				var file string
				var offset uint64
				var ignore any
				is.NoErr(db.Raw("SHOW MASTER STATUS").Row().Scan(&file, &offset, &ignore, &ignore, &ignore))
				is.Equal(file, start.Name)          // the same file name
				is.Equal(uint32(offset), start.Pos) // and the same offset, a boundary in the new history too

				src2, err := openOn(ctx, is, dsn, cfg(), pos)
				if err == nil {
					teardownForCleanup(src2)
				}
				var coded *Error
				is.True(errors.As(err, &coded))
				is.Equal(coded.Code, CodePositionEventMismatch)
			})
		})
	}

	t.Run("a snapshot start from before anchors is refused unless allowed", func(t *testing.T) {
		is := is.New(t)
		// A mid-snapshot position written by #262: a start position with no anchor.
		_, err := requireAnchorFor(&common.CdcPosition{ReplicationEventPosition: common.ReplicationEventPosition{Name: "binlog.000002", Pos: 157}})
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodePositionUnanchored)
	})
}

func requireAnchorFor(pos *common.CdcPosition) (bool, error) {
	err := requireAnchor(pos, false)
	return err == nil, err
}
