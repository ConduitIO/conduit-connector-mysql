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
	"encoding/json"
	"errors"
	"os"
	"testing"

	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// secondServerDSN is the second server of test/docker-compose.yml (service
// db2): same image and binlog file names as the first, another @@server_uuid.
func secondServerDSN() string {
	if v := os.Getenv("MYSQL_TEST_DSN2"); v != "" {
		return v
	}
	return "root:meroxaadmin@tcp(127.0.0.1:3307)/meroxadb"
}

// openOn opens a source on dsn. Unlike testSourceOpen it returns the error.
func openOn(ctx context.Context, is *is.I, dsn string, cfg map[string]string, pos opencdc.Position) (*Source, error) {
	source := &Source{}
	cfg["dsn"] = dsn
	cfg["cdc.disableLogs"] = "true"
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, source.Config(), Connector.NewSpecification().SourceParams))
	return source, source.Open(ctx, pos)
}

// legacyPosition rewrites a position into the form v0.6.0 wrote: no server_uuid
// in the CDC position, nor in a snapshot position's cdc_start.
func legacyPosition(is *is.I, pos opencdc.Position) opencdc.Position {
	is.Helper()
	var m map[string]any
	is.NoErr(json.Unmarshal(pos, &m))
	if cdc, ok := m["cdc_position"].(map[string]any); ok {
		delete(cdc, "server_uuid")
	}
	if snap, ok := m["snapshot_position"].(map[string]any); ok {
		if start, ok := snap["cdc_start"].(map[string]any); ok {
			delete(start, "server_uuid")
		}
	}
	out, err := json.Marshal(m)
	is.NoErr(err)
	return out
}

// TestSource_Open_RefusesPositionFromOtherServer is the regression test for
// #220 and #240. A CDC position read from one server is resumed against a second
// server that has a binlog file of the same name. Before the fix the source
// started reading that file at the saved offset, dropping whatever the second
// server wrote below it, and reported nothing.
func TestSource_Open_RefusesPositionFromOtherServer(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	tableName := testutils.TableName(is, db, &crashRow{})
	is.NoErr(db.Create(&crashRow{ID: 1, Val: "a"}).Error)

	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, map[string]string{"tables": tableName}, nil)
	is.NoErr(db.Create(&crashRow{ID: 2, Val: "b"}).Error)
	recs := drainRecords(ctx, is, source)
	is.True(len(recs) >= 2)
	pos := recs[len(recs)-1].Position
	cdc := parseTestPosition(is, pos).CdcPosition
	is.True(cdc != nil)
	is.True(cdc.ServerUUID != "") // the position names its server
	killSource(cancel, source)

	// The second server writes its own binlog, which has a file of the same name.
	oldDSN := testutils.DSN
	testutils.DSN = secondServerDSN()
	db2 := testutils.NewDB(t)
	testutils.DSN = oldDSN
	is.NoErr(db2.Exec("DROP TABLE IF EXISTS " + tableName).Error)
	testutils.CreateTables(is, db2, &crashRow{})
	for id := int64(1); id <= 5; id++ {
		is.NoErr(db2.Create(&crashRow{ID: id, Val: "other"}).Error)
	}
	var uuid2 string
	is.NoErr(db2.Raw("SELECT @@server_uuid").Scan(&uuid2).Error)
	is.True(uuid2 != cdc.ServerUUID)

	src2, err := openOn(ctx, is, secondServerDSN(), map[string]string{"tables": tableName}, pos)
	if err == nil {
		teardownForCleanup(src2)
	}
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodePositionOtherServer)
	is.True(errors.Is(err, ErrPositionOtherServer))
}

// TestSource_Open_ResumesPositionWrittenBeforeServerIdentity is the upgrade test.
// A position in the v0.6.0 form (no server_uuid) is refused with a coded error;
// with cdc.allowUnverifiedServer it resumes without losing or repeating a record
// and every position written from then on names the server.
func TestSource_Open_ResumesPositionWrittenBeforeServerIdentity(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	tableName := testutils.TableName(is, db, &crashRow{})
	is.NoErr(db.Create(&crashRow{ID: 1, Val: "a"}).Error)

	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, map[string]string{"tables": tableName}, nil)
	is.NoErr(db.Create(&crashRow{ID: 2, Val: "b"}).Error)
	recs := drainRecords(ctx, is, source)
	is.True(len(recs) >= 2)
	last := recs[len(recs)-1].Position
	killSource(cancel, source)

	old := legacyPosition(is, last)
	is.True(parseTestPosition(is, old).CdcPosition.ServerUUID == "")
	is.NoErr(db.Create(&crashRow{ID: 3, Val: "c"}).Error)

	t.Run("refused by default", func(t *testing.T) {
		is := is.New(t)
		src, err := openOn(ctx, is, testutils.DSN, map[string]string{"tables": tableName}, old)
		if err == nil {
			teardownForCleanup(src)
		}
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodePositionServerUnverified)
		is.Equal(coded.ConfigPath, "cdc.allowUnverifiedServer")
	})

	t.Run("resumes when allowed", func(t *testing.T) {
		is := is.New(t)
		runCtx, cancel := context.WithCancel(ctx)
		src, err := openOn(runCtx, is, testutils.DSN,
			map[string]string{"tables": tableName, "cdc.allowUnverifiedServer": "true"}, old)
		is.NoErr(err)
		t.Cleanup(func() { teardownForCleanup(src) })

		got := drainRecords(ctx, is, src)
		is.Equal(len(got), 1)
		is.True(hasRecordFor(got, opencdc.OperationCreate, 3))
		is.Equal(countSnapshots(got), 0)
		next := parseTestPosition(is, got[0].Position).CdcPosition
		is.True(next.ServerUUID != "") // the migration: from here on the position names its server
		killSource(cancel, src)

		// The migrated position resumes with no flag.
		is.NoErr(db.Create(&crashRow{ID: 4, Val: "d"}).Error)
		runCtx2, cancel2 := context.WithCancel(ctx)
		src2, err := openOn(runCtx2, is, testutils.DSN, map[string]string{"tables": tableName}, got[0].Position)
		is.NoErr(err)
		t.Cleanup(func() { teardownForCleanup(src2) })
		got2 := drainRecords(ctx, is, src2)
		is.Equal(len(got2), 1)
		is.True(hasRecordFor(got2, opencdc.OperationCreate, 4))
		killSource(cancel2, src2)
	})
}

// TestSource_Open_ServerIdentityStamping: positions of a fresh run name the
// server, in both phases (a snapshot position's cdc_start, then the CDC position).
func TestSource_Open_ServerIdentityStamping(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	db := testutils.NewDB(t)
	testutils.CreateTables(is, db, &crashRow{})
	tableName := testutils.TableName(is, db, &crashRow{})
	is.NoErr(db.Create(&crashRow{ID: 1, Val: "a"}).Error)

	var want string
	is.NoErr(db.Raw("SELECT @@server_uuid").Scan(&want).Error)

	runCtx, cancel := context.WithCancel(ctx)
	source := testSourceOpen(runCtx, is, map[string]string{"tables": tableName}, nil)
	is.NoErr(db.Create(&crashRow{ID: 2, Val: "b"}).Error)
	recs := drainRecords(ctx, is, source)
	killSource(cancel, source)

	var sawSnapshot, sawCDC bool
	for _, rec := range recs {
		p := parseTestPosition(is, rec.Position)
		switch {
		case p.SnapshotPosition != nil:
			sawSnapshot = true
			is.True(p.SnapshotPosition.CDCStart != nil)
			is.Equal(p.SnapshotPosition.CDCStart.ServerUUID, want)
		case p.CdcPosition != nil:
			sawCDC = true
			is.Equal(p.CdcPosition.ServerUUID, want)
		}
	}
	is.True(sawSnapshot && sawCDC)
}
