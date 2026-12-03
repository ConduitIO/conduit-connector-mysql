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
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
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

// Upgrade test: a snapshot position an earlier build wrote for an ENUM key holds
// the label, which cannot seek in a column paged by its number. The table
// restarts from its first row (duplicates, never a gap); the positions written
// then hold the number and resume exactly.
func TestSnapshotResume_EnumKeyPositionFromPreviousBuild(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)
	db := testutils.NewDB(t)

	const table = "kt_enum_upgrade"
	is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
	// Alphabetical definition order: the one case the earlier build could read.
	is.NoErr(db.Exec("CREATE TABLE " + table + " (k ENUM('a','b','c','d') NOT NULL PRIMARY KEY, v INT NOT NULL)").Error)
	is.NoErr(db.Exec("INSERT INTO " + table + " VALUES ('a',1),('b',2),('c',3),('d',4)").Error)
	cfg := map[string]string{"tables": "^" + table + "$", "snapshot.fetchSize": "2"}

	// Build the position the same way the earlier build did: through the encoder
	// with a []byte value.
	pos, err := common.SnapshotPosition{Snapshots: common.SnapshotPositions{
		table: {SingleKey: &common.TablePositionSingleKey{LastRead: []byte("b"), SnapshotEnd: []byte("d"), KeyType: "enum"}},
	}}.ToSDKPosition()
	is.NoErr(err)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	source := testSourceOpen(runCtx, is, cfg, pos)
	t.Cleanup(func() { teardownForCleanup(source) })
	for want := int64(1); want <= 4; want++ {
		recs := readOne(ctx, is, source)
		is.Equal(payloadInt(recs[0]), want) // restarted from the first row
		is.NoErr(source.Ack(ctx, recs[0].Position))
		if want == 2 {
			// the position now holds the key's number
			sp := parseTestPosition(is, recs[0].Position).SnapshotPosition
			is.Equal(sp.Snapshots[table].SingleKey.LastRead, uint64(2))
		}
	}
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
