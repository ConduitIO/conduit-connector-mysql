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
	"strings"
	"testing"
	"time"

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
