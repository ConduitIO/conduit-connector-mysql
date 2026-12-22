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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	testutils "github.com/conduitio-labs/conduit-connector-mysql/test"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/matryer/is"
	"gopkg.in/tomb.v2"
)

// teardownBound is how long the tests allow Teardown. The SDK allows 30 s
// before it reports sdk.source.reader_not_stopped and skips the connector's
// Teardown (SDK v0.18.4), which would leak the binlog connection, the fetch
// workers and the pool; a few seconds is the bound the connector must meet.
const teardownBound = 5 * time.Second

// openTeardownSource builds the source behind the SDK's real middleware (the
// stack the plugin adapter calls) and opens it. The Open ctx is never cancelled
// by the test: since SDK v0.18.4 the SDK cancels it at Teardown.
func openTeardownSource(ctx context.Context, is *is.I, cfg map[string]string) sdk.Source {
	cfg["dsn"] = testutils.DSN
	cfg["cdc.disableLogs"] = "true"
	cfg["tables"] = "users"

	src := NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(src.Open(ctx, nil))
	return src
}

// goroutineBlockedIn reports whether a goroutine whose stack contains fn is
// parked on a select or channel operation. The tests use it to prove the
// goroutine is blocked in the site under test before Teardown runs, so a test
// cannot pass because the call it is about already returned.
func goroutineBlockedIn(fn string) bool {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	for _, g := range strings.Split(string(buf), "\n\n") {
		header, _, _ := strings.Cut(g, "\n")
		if !strings.Contains(g, fn) {
			continue
		}
		if strings.Contains(header, "[select") || strings.Contains(header, "[chan") {
			return true
		}
	}
	return false
}

func waitBlockedIn(t *testing.T, fn string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if goroutineBlockedIn(fn) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	buf := make([]byte, 1<<20)
	t.Fatalf("no goroutine is blocked in %s; stacks:\n%s", fn, buf[:runtime.Stack(buf, true)])
}

// teardownAndCheck runs Teardown on a source with a Read in flight and checks
// the SDK contract: Teardown returns without error inside teardownBound, the
// blocked Read ends, and Open after Teardown errors.
func teardownAndCheck(ctx context.Context, is *is.I, src sdk.Source, readDone <-chan error) {
	start := time.Now()
	err := src.Teardown(ctx)
	is.NoErr(err)
	is.True(time.Since(start) < teardownBound)

	select {
	case <-readDone:
	case <-time.After(teardownBound):
		is.Fail() // Read still blocked after Teardown
	}

	is.True(src.Open(ctx, nil) != nil) // Open after Teardown must fail
}

// Steady-state CDC: the read-ahead goroutine is parked in cdcIterator.ReadN
// waiting for a binlog event. Teardown must stop canal and return.
func TestSource_Teardown_WhileCDCReadBlocked(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	testutils.CreateUserTable(is, testutils.NewDB(t))

	src := openTeardownSource(ctx, is, map[string]string{"snapshot.enabled": "false"})

	readDone := make(chan error, 1)
	go func() {
		_, err := src.Read(context.Background())
		readDone <- err
	}()
	waitBlockedIn(t, "(*cdcIterator).ReadN")

	teardownAndCheck(ctx, is, src, readDone)
}

// Mid-snapshot: the fetch worker is parked handing a row to a reader that is
// not taking it. The SDK cancels the Open ctx at Teardown, which ends the
// worker with a context error; that is the expected way for a stopped snapshot
// to end, so Teardown must not report it, and must still release the pool.
func TestSource_Teardown_MidSnapshot(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	// The record read below is never acked, so Teardown waits out its bounded
	// ack wait (10 s by default, inside the SDK's 30 s; covered by the
	// handoff tests). Shorten it so the test checks the worker path instead.
	prev := DefaultTeardownAckTimeout
	DefaultTeardownAckTimeout = time.Second
	t.Cleanup(func() { DefaultTeardownAckTimeout = prev })

	db := testutils.NewDB(t)
	testutils.CreateUserTable(is, db)
	for i := 1; i <= 50; i++ {
		testutils.InsertUser(is, db, i)
	}

	src := openTeardownSource(ctx, is, map[string]string{
		"snapshot.fetchSize": "10",
		"sdk.batch.size":     "1",
		"sdk.batch.delay":    "0s",
	})

	// Take one record, then stop reading: the worker blocks on the next row.
	_, err := src.Read(ctx)
	is.NoErr(err)
	waitBlockedIn(t, "(*fetchWorkerSingleKey).run")

	teardownAndCheck(ctx, is, src, closedChan())
}

func closedChan() <-chan error {
	c := make(chan error)
	close(c)
	return c
}

// Teardown without Open, and after an Open that failed before any iterator
// existed, must return nil and leave nothing for the SDK to wait on.
func TestSource_Teardown_WithoutOpenAndAfterFailedOpen(t *testing.T) {
	ctx := testutils.TestContext(t)
	is := is.New(t)

	is.NoErr(NewSource().Teardown(ctx))

	src := NewSource()
	cfg := map[string]string{
		"dsn":             "root:wrong@tcp(127.0.0.1:1)/nodb",
		"tables":          "users",
		"cdc.disableLogs": "true",
	}
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, src.Config(), Connector.NewSpecification().SourceParams))
	openCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	is.True(src.Open(openCtx, nil) != nil)

	is.NoErr(src.Teardown(ctx))
	is.True(src.Open(ctx, nil) != nil)
}

type failingIterator struct{ err error }

func (f failingIterator) ReadN(context.Context, int) ([]opencdc.Record, error) { return nil, f.err }
func (f failingIterator) Ack(context.Context, opencdc.Position) error          { return nil }
func (f failingIterator) Teardown(context.Context) error                       { return f.err }

var _ common.Iterator = failingIterator{}

// An error from the iterator's Teardown must not leave the connection pool
// open: with the Open ctx cancelled at Teardown, the iterators end with context
// errors and used to make Source.Teardown return before db.Close.
func TestSource_Teardown_ClosesDBWhenIteratorFails(t *testing.T) {
	is := is.New(t)

	db, err := sqlx.Open("mysql", "root:x@tcp(127.0.0.1:1)/nodb")
	is.NoErr(err)

	boom := errors.New("iterator teardown failed")
	s := &Source{db: db, iterator: failingIterator{err: boom}}

	err = s.Teardown(context.Background())
	is.True(errors.Is(err, boom)) // the iterator's error is still reported
	is.True(db.PingContext(context.Background()) != nil)
	is.Equal(db.Stats().OpenConnections, 0)
	_, err = db.Conn(context.Background())
	is.True(err != nil && strings.Contains(err.Error(), "closed")) // the pool is closed
}

// stubWorker is a fetch worker that blocks until its ctx is cancelled, which is
// how a real worker parked on its data channel ends when the Open ctx is
// cancelled.
type stubWorker struct{}

func (stubWorker) table() string                               { return "stub" }
func (stubWorker) fetchStartEnd(context.Context) (bool, error) { return false, nil }
func (stubWorker) run(ctx context.Context) error {
	<-ctx.Done()
	return fmt.Errorf("fetch worker context done: %w", ctx.Err())
}

// A worker that ended because the Open ctx was cancelled is the normal end of
// a stopped snapshot: Teardown reports no error and still waits for the
// outstanding acks (bounded) before it returns.
func TestSnapshotIterator_Teardown_OpenCtxCancelled(t *testing.T) {
	is := is.New(t)

	s := &snapshotIterator{t: &tomb.Tomb{}, data: make(chan fetchData), workers: []fetchWorker{stubWorker{}}}
	openCtx, cancelOpen := context.WithCancel(context.Background())
	s.start(openCtx)
	s.acks.add(1)

	cancelOpen()
	<-s.t.Dead()

	// The ack arrives while Teardown waits for it: the wait must happen.
	go func() {
		time.Sleep(200 * time.Millisecond)
		_ = s.acks.done(1)
	}()

	start := time.Now()
	is.NoErr(s.Teardown(context.Background()))
	is.True(time.Since(start) >= 150*time.Millisecond) // waited for the ack
	is.True(time.Since(start) < teardownBound)
}

// A worker that failed for another reason is still reported.
func TestSnapshotIterator_Teardown_WorkerFailureReported(t *testing.T) {
	is := is.New(t)

	boom := errors.New("select failed")
	s := &snapshotIterator{t: &tomb.Tomb{}, data: make(chan fetchData), workers: []fetchWorker{failingWorker{boom}}}
	s.start(context.Background())
	<-s.t.Dead()

	err := s.Teardown(context.Background())
	is.True(errors.Is(err, boom))
}

type failingWorker struct{ err error }

func (failingWorker) table() string                               { return "stub" }
func (failingWorker) fetchStartEnd(context.Context) (bool, error) { return false, nil }
func (f failingWorker) run(context.Context) error                 { return f.err }

// canal.RunFrom ending with a context error is how an in-flight event ends when
// the SDK cancels the Open ctx (the event handler's ctx) at Teardown. Teardown
// is stopping the stream anyway, so that is not a failure to stop it.
func TestCDCIterator_Teardown_RunEndedByCancelledCtx(t *testing.T) {
	is := is.New(t)

	cn, err := common.NewCanal(context.Background(), common.CanalConfig{
		Config:         mustParseDSN(is, testutils.DSN),
		DisableLogging: true,
	})
	is.NoErr(err)

	c := &cdcIterator{
		canal:         cn,
		canalDoneC:    make(chan struct{}),
		canalRunDoneC: make(chan struct{}),
		canalRunErr:   fmt.Errorf("unable to parse rows: %w", context.Canceled),
	}
	close(c.canalRunDoneC)

	is.NoErr(c.Teardown(context.Background()))
}

func mustParseDSN(is *is.I, dsn string) *mysqldriver.Config {
	cfg, err := mysqldriver.ParseDSN(dsn)
	is.NoErr(err)
	return cfg
}
