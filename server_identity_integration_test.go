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
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	mysqldriver "github.com/go-sql-driver/mysql"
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

// failoverProxy is a TCP endpoint whose target can be switched, standing in for a
// DNS name or VIP that moves to another server. Connections already open stay
// with the target they were dialled to, as they do after a real failover.
type failoverProxy struct {
	ln     net.Listener
	mu     sync.Mutex
	target string
	conns  []net.Conn
}

func newFailoverProxy(t *testing.T, target string) *failoverProxy {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &failoverProxy{ln: ln, target: target}
	t.Cleanup(func() {
		ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, c := range p.conns {
			c.Close()
		}
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			target := p.target
			p.mu.Unlock()
			up, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", target)
			if err != nil {
				c.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, c, up)
			p.mu.Unlock()
			go func() { _, _ = io.Copy(up, c); up.Close() }()
			go func() { _, _ = io.Copy(c, up); c.Close() }()
		}
	}()
	return p
}

func (p *failoverProxy) addr() string { return p.ln.Addr().String() }

// closeAll drops every open connection through the proxy, as a failover does.
func (p *failoverProxy) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
}

func (p *failoverProxy) switchTo(target string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.target = target
}

// TestFreshServerUUID_SeesFailoverThroughStalePool is the regression test for the
// review of #262. The pool holds a connection dialled before the failover; it
// keeps answering with the old server's UUID. The reconnect check must read the
// UUID on a connection dialled after, and refuse.
func TestFreshServerUUID_SeesFailoverThroughStalePool(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	cfgA, err := mysqldriver.ParseDSN(testutils.DSN)
	is.NoErr(err)
	cfgB, err := mysqldriver.ParseDSN(secondServerDSN())
	is.NoErr(err)

	proxy := newFailoverProxy(t, cfgA.Addr)
	viaProxy := cfgA.Clone()
	viaProxy.Addr = proxy.addr()

	pool, err := common.OpenConfig(ctx, viaProxy)
	is.NoErr(err)
	defer pool.Close()
	pool.SetMaxIdleConns(1)

	uuidA, err := common.GetServerUUID(ctx, pool) // the pool now holds a connection to A
	is.NoErr(err)

	proxy.switchTo(cfgB.Addr) // the failover

	stale, err := common.GetServerUUID(ctx, pool)
	is.NoErr(err)
	is.Equal(stale, uuidA) // the pool still reaches A: what the old check asked

	fresh, err := common.FreshServerUUID(ctx, viaProxy)
	is.NoErr(err)
	is.True(fresh != uuidA) // a connection dialled now reaches B

	uuidOf := func(ctx context.Context) (string, error) { return common.FreshServerUUID(ctx, viaProxy) }
	err = checkServerUnchanged(ctx, uuidOf, uuidA)
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodePositionOtherServer)

	// What the old check did: ask the pool. It passed.
	poolUUIDOf := func(ctx context.Context) (string, error) { return common.GetServerUUID(ctx, pool) }
	is.NoErr(checkServerUnchanged(ctx, poolUUIDOf, uuidA))
}

// gtidServerDSN is a server running with gtid_mode=ON (test/docker-compose.yml,
// service db3). The tests that need one are skipped without it.
func gtidServerDSN(t *testing.T) string {
	t.Helper()
	v := os.Getenv("MYSQL_TEST_DSN_GTID")
	if v == "" {
		t.Skip("MYSQL_TEST_DSN_GTID is not set (a server with gtid_mode=ON)")
	}
	return v
}

// onServer runs fn with the test helpers pointed at dsn.
func onServer(dsn string, fn func()) {
	old := testutils.DSN
	testutils.DSN = dsn
	defer func() { testutils.DSN = old }()
	fn()
}

// TestSource_Open_GTIDPositionsResume: with gtid_mode=ON the positions carry the
// GTID set, and a position resumes against the same server.
func TestSource_Open_GTIDPositionsResume(t *testing.T) {
	dsn := gtidServerDSN(t)
	onServer(dsn, func() {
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
		var snapGTID, cdcGTID bool
		for _, rec := range recs {
			p := parseTestPosition(is, rec.Position)
			if p.SnapshotPosition != nil && p.SnapshotPosition.CDCStart != nil && p.SnapshotPosition.CDCStart.GTIDSet != "" {
				snapGTID = true
			}
			if p.CdcPosition != nil && p.CdcPosition.GTIDSet != "" {
				cdcGTID = true
			}
		}
		is.True(snapGTID) // the position a snapshot starts CDC from
		is.True(cdcGTID)
		pos := recs[len(recs)-1].Position
		killSource(cancel, source)

		is.NoErr(db.Create(&crashRow{ID: 3, Val: "c"}).Error)
		runCtx2, cancel2 := context.WithCancel(ctx)
		src2, err := openOn(runCtx2, is, dsn, map[string]string{"tables": tableName}, pos)
		is.NoErr(err)
		t.Cleanup(func() { teardownForCleanup(src2) })
		got := drainRecords(ctx, is, src2)
		is.Equal(len(got), 1)
		is.True(hasRecordFor(got, opencdc.OperationCreate, 3))
		killSource(cancel2, src2)
	})
}

// TestSource_Open_RefusesPositionAheadOfRestoredServer is the regression test for
// the backup-restore case of the review of #262. A server restored from a backup
// older than the position keeps its @@server_uuid and its binlog file names.
// RESET MASTER models it: the UUID stays, the executed GTIDs and the binlog start
// over, and fewer transactions are executed than the position names. Before the
// GTID check the source resumed there; now it refuses.
func TestSource_Open_RefusesPositionAheadOfRestoredServer(t *testing.T) {
	dsn := gtidServerDSN(t)
	onServer(dsn, func() {
		ctx := testutils.TestContext(t)
		is := is.New(t)
		db := testutils.NewDB(t)
		testutils.CreateTables(is, db, &crashRow{})
		tableName := testutils.TableName(is, db, &crashRow{})
		for id := int64(1); id <= 6; id++ {
			is.NoErr(db.Create(&crashRow{ID: id, Val: "a"}).Error)
		}

		runCtx, cancel := context.WithCancel(ctx)
		source := testSourceOpen(runCtx, is, map[string]string{"tables": tableName}, nil)
		is.NoErr(db.Create(&crashRow{ID: 7, Val: "b"}).Error)
		recs := drainRecords(ctx, is, source)
		pos := recs[len(recs)-1].Position
		saved := parseTestPosition(is, pos).CdcPosition
		is.True(saved != nil && saved.GTIDSet != "")
		killSource(cancel, source)

		var uuidBefore, uuidAfter string
		is.NoErr(db.Raw("SELECT @@server_uuid").Scan(&uuidBefore).Error)
		is.NoErr(db.Exec("RESET MASTER").Error) // the restore: same UUID, older history
		is.NoErr(db.Raw("SELECT @@server_uuid").Scan(&uuidAfter).Error)
		is.Equal(uuidBefore, uuidAfter)
		testutils.CreateTables(is, db, &crashRow{})
		is.NoErr(db.Create(&crashRow{ID: 1, Val: "restored"}).Error)

		src2, err := openOn(ctx, is, dsn, map[string]string{"tables": tableName}, pos)
		if err == nil {
			teardownForCleanup(src2)
		}
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodePositionNotInServerHistory)
	})
}

// TestSource_FailoverThroughProxyDoesNotDeliverFromTheNewServer is the regression
// test for the second review of #262. Two servers have the same binlog file name
// and offsets; a source reads A through a proxy; the proxy is switched to B and
// the connections dropped, as a DNS or VIP failover does. go-mysql used to
// reconnect by itself to the same file and offset, skip the rotate event that
// would have run the identity check (canal ignores a fake rotate naming the
// current file), and deliver B's next row under A's server_uuid at B's offset,
// losing B's own row 7. The source must stop and deliver nothing from B, and a
// restart against B must refuse the position.
func TestSource_FailoverThroughProxyDoesNotDeliverFromTheNewServer(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	cfgA, err := mysqldriver.ParseDSN(testutils.DSN)
	is.NoErr(err)
	cfgB, err := mysqldriver.ParseDSN(secondServerDSN())
	is.NoErr(err)

	dbA := testutils.NewDB(t)
	var dbB testutils.DB
	onServer(secondServerDSN(), func() { dbB = testutils.NewDB(t) })

	const table = "fo_failover"
	for _, db := range []testutils.DB{dbA, dbB} {
		is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
		is.NoErr(db.Exec("RESET MASTER").Error) // the same binlog file name and offsets on both
		is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, v VARCHAR(6))").Error)
	}
	t.Cleanup(func() {
		dbA.Exec("DROP TABLE IF EXISTS " + table)
		dbB.Exec("DROP TABLE IF EXISTS " + table)
	})

	proxy := newFailoverProxy(t, cfgA.Addr)
	viaProxy := cfgA.Clone()
	viaProxy.Addr = proxy.addr()

	source, err := openOn(ctx, is, viaProxy.FormatDSN(),
		map[string]string{"tables": "^" + table + "$", "snapshot.enabled": "false"}, nil)
	is.NoErr(err)
	t.Cleanup(func() { teardownForCleanup(source) })

	is.NoErr(dbA.Exec("INSERT INTO " + table + " VALUES (1, 'from A')").Error)
	recs := readOne(ctx, is, source)
	is.Equal(len(recs), 1)
	is.NoErr(source.Ack(ctx, recs[0].Position))
	saved := recs[0].Position
	savedCDC := parseTestPosition(is, saved).CdcPosition
	var uuidA, uuidB string
	is.NoErr(dbA.Raw("SELECT @@server_uuid").Scan(&uuidA).Error)
	is.NoErr(dbB.Raw("SELECT @@server_uuid").Scan(&uuidB).Error)
	is.True(uuidA != uuidB)
	is.Equal(savedCDC.ServerUUID, uuidA)

	// B has a row of its own, the same size as A's, so the offsets stay equal.
	is.NoErr(dbB.Exec("INSERT INTO " + table + " VALUES (7, 'B-only')").Error)
	var fileA, fileB string
	var posA, posB uint64
	var ignore any
	row := func(db testutils.DB) (string, uint64) {
		var f string
		var p uint64
		is.NoErr(db.Raw("SHOW MASTER STATUS").Row().Scan(&f, &p, &ignore, &ignore, &ignore))
		return f, p
	}
	fileA, posA = row(dbA)
	fileB, posB = row(dbB)
	is.Equal(fileA, fileB) // the precondition of the scenario
	is.Equal(posA, posB)

	proxy.switchTo(cfgB.Addr) // the failover
	proxy.closeAll()
	is.NoErr(dbB.Exec("INSERT INTO " + table + " VALUES (2, 'from B')").Error)

	var delivered []int64
	var readErr error
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && readErr == nil {
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		got, err := source.ReadN(readCtx, 1)
		cancel()
		for _, r := range got {
			delivered = append(delivered, keyID(r))
		}
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			readErr = err
		}
	}
	is.Equal(delivered, []int64(nil)) // nothing from B, under A's UUID or any other
	is.True(readErr != nil)           // the source stopped

	// The restart goes through Open's checks and refuses A's position on B.
	src2, err := openOn(ctx, is, viaProxy.FormatDSN(), map[string]string{"tables": "^" + table + "$"}, saved)
	if err == nil {
		teardownForCleanup(src2)
	}
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodePositionOtherServer)
}

// keyID is the id of a record of a table with an INT or BIGINT key named id.
func keyID(r opencdc.Record) int64 {
	switch v := r.Key.(opencdc.StructuredData)["id"].(type) {
	case int32:
		return int64(v)
	case int64:
		return v
	}
	return -1
}

// TestSource_NetworkBlipStopsAndRestartResumes is the regression test for the
// third blocker of the second review of #262. A drop of the binlog connection on
// the same server stops the source with a coded error (it no longer reconnects
// inside go-mysql), and the restart from the last acked position resumes without
// skipping anything; records after the acked one may come again, which
// at-least-once allows.
func TestSource_NetworkBlipStopsAndRestartResumes(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	cfgA, err := mysqldriver.ParseDSN(testutils.DSN)
	is.NoErr(err)
	db := testutils.NewDB(t)
	const table = "fo_blip"
	is.NoErr(db.Exec("DROP TABLE IF EXISTS " + table).Error)
	is.NoErr(db.Exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, v VARCHAR(6))").Error)
	t.Cleanup(func() { db.Exec("DROP TABLE IF EXISTS " + table) })

	proxy := newFailoverProxy(t, cfgA.Addr)
	viaProxy := cfgA.Clone()
	viaProxy.Addr = proxy.addr()
	cfg := func() map[string]string {
		return map[string]string{"tables": "^" + table + "$", "snapshot.enabled": "false"}
	}

	source, err := openOn(ctx, is, viaProxy.FormatDSN(), cfg(), nil)
	is.NoErr(err)
	t.Cleanup(func() { teardownForCleanup(source) })

	is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (1, 'a')").Error)
	recs := readOne(ctx, is, source)
	is.Equal(keyID(recs[0]), int64(1))
	is.NoErr(source.Ack(ctx, recs[0].Position))
	acked := recs[0].Position

	is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (2, 'b')").Error)
	recs = readOne(ctx, is, source) // read, not acked
	is.Equal(keyID(recs[0]), int64(2))

	proxy.closeAll() // the blip: the same server, the connections dropped
	is.NoErr(db.Exec("INSERT INTO " + table + " VALUES (3, 'c'), (4, 'd')").Error)

	var readErr error
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) && readErr == nil {
		readCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		_, err := source.ReadN(readCtx, 1)
		cancel()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			readErr = err
		}
	}
	var coded *Error
	is.True(errors.As(readErr, &coded))
	is.Equal(coded.Code, CodeStreamLost)
	is.True(coded.Fix != "" && coded.ConfigPath != "")
	is.True(errors.Is(readErr, ErrCDCStreamLost))

	// The restart resumes from the acked position: no id is missing, and the ones
	// after it may be delivered again.
	restartCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	src2, err := openOn(restartCtx, is, viaProxy.FormatDSN(), cfg(), acked)
	is.NoErr(err)
	t.Cleanup(func() { teardownForCleanup(src2) })
	got := drainRecords(restartCtx, is, src2)
	seen := map[int64]bool{}
	for _, r := range got {
		seen[keyID(r)] = true
	}
	for _, id := range []int64{2, 3, 4} {
		is.True(seen[id]) // nothing skipped
	}
	is.True(!seen[1]) // what was acked does not come again
}
