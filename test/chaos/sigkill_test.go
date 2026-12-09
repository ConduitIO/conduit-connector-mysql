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

//go:build chaos

package chaos

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	_ "github.com/go-sql-driver/mysql"
)

func TestMain(m *testing.M) {
	if os.Getenv(envChild) == "1" {
		os.Exit(RunChild())
	}
	os.Exit(m.Run())
}

func testDSN() string {
	if v := os.Getenv(envDSN); v != "" {
		return v
	}
	return "root:meroxaadmin@tcp(127.0.0.1:3306)/meroxadb"
}

type harness struct {
	t     *testing.T
	dir   string
	table string
	db    *sql.DB
	run   int
	// batch is the children's SDK batch size; "" for the default.
	batch string
	// typesMode and typesAccept are types.mode and types.acceptChangeFrom for
	// this build's children; "" leaves them unset.
	typesMode, typesAccept string
	// refuseUnverified starts this build's children without
	// cdc.allowUnverifiedServer.
	refuseUnverified bool
}

type childProc struct {
	cmd  *exec.Cmd
	done chan error
	log  *bytes.Buffer
}

// killLog kills a child that is still running and returns its log once its
// output is closed. Reading log while the child runs races with the copy into
// it, so every timeout path reads the log through here.
func (c *childProc) killLog() string {
	_ = c.cmd.Process.Kill()
	<-c.done
	return c.log.String()
}

// start launches the next child from this build, parking at park ("" for
// none).
func (h *harness) start(park string) *childProc {
	h.t.Helper()
	return h.startBinary("", park)
}

// startBinary launches the next child from the program at bin (a build of
// cmd/chaos-child), or from this test binary when bin is "".
func (h *harness) startBinary(bin, park string) *childProc {
	h.t.Helper()
	h.run++
	_ = os.Remove(filepath.Join(h.dir, parkedFile))
	_ = os.Remove(filepath.Join(h.dir, openedFile))

	cmd := exec.CommandContext(context.Background(), os.Args[0], "-test.run=^$")
	if bin != "" {
		cmd = exec.CommandContext(context.Background(), bin)
	}
	// A fixed environment: never the parent's, which can hold credentials.
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"TMPDIR=" + os.TempDir(),
		envChild + "=1",
		envDir + "=" + h.dir,
		envRun + "=" + strconv.Itoa(h.run),
		envTable + "=" + h.table,
		envPark + "=" + park,
		envDSN + "=" + testDSN(),
		envBatch + "=" + h.batch,
	}
	if bin == "" {
		// MYSQL_CHAOS_DEFAULT_TYPES_MODE runs the whole suite in a mode; a test that
		// sets typesMode itself overrides it.
		if mode := cmpOrStr(h.typesMode, os.Getenv("MYSQL_CHAOS_DEFAULT_TYPES_MODE")); mode != "" {
			cmd.Env = append(cmd.Env, envTypesMode+"="+mode)
		}
		if h.typesAccept != "" {
			cmd.Env = append(cmd.Env, envTypesAccept+"="+h.typesAccept)
		}
		if !h.refuseUnverified {
			// The upgrade sequences resume positions a release wrote, which do not
			// name their server. Only this build's children get the setting.
			cmd.Env = append(cmd.Env, envAllowUnverified+"=1")
		}
	}
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		h.t.Fatalf("start child: %v", err)
	}
	c := &childProc{cmd: cmd, done: make(chan error, 1), log: &out}
	go func() { c.done <- cmd.Wait() }()
	h.t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			<-c.done
		}
	})
	h.t.Logf("run %d: started child pid %d (%s), park %q", h.run, cmd.Process.Pid, cmp.Or(bin, "this build"), park)
	return c
}

// waitParked waits until the child reports that it parked, or fails if it
// exits first.
func (h *harness) waitParked(c *childProc) {
	h.t.Helper()
	h.waitMarker(c, parkedFile, "park")
}

// waitOpened waits until the child's source is open.
func (h *harness) waitOpened(c *childProc) {
	h.t.Helper()
	h.waitMarker(c, openedFile, "open its source")
}

// childExitError is a child that exited by itself before it reached a marker.
type childExitError struct {
	run  int
	what string
	err  error
	log  string
}

func (e *childExitError) Error() string {
	return fmt.Sprintf("run %d: child exited before it did %s: %v\n%s", e.run, e.what, e.err, e.log)
}

func (h *harness) waitMarker(c *childProc, file, what string) {
	h.t.Helper()
	if err := h.awaitMarker(c, file, what); err != nil {
		h.t.Fatal(err)
	}
}

// awaitMarker waits until the child wrote its run number to file. It returns
// a *childExitError if the child exits first, and another error if the marker
// does not appear within 90s.
func (h *harness) awaitMarker(c *childProc, file, what string) error {
	h.t.Helper()
	deadline := time.After(90 * time.Second)
	for {
		select {
		case err := <-c.done:
			return &childExitError{run: h.run, what: what, err: err, log: c.log.String()}
		case <-deadline:
			return fmt.Errorf("run %d: child did not %s within 90s\n%s", h.run, what, c.killLog())
		case <-time.After(20 * time.Millisecond):
		}
		b, err := os.ReadFile(filepath.Join(h.dir, file))
		if err == nil && string(b) == strconv.Itoa(h.run) {
			return nil
		}
	}
}

// kill sends SIGKILL and reaps the child.
func (h *harness) kill(c *childProc) {
	h.t.Helper()
	if err := c.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		h.t.Fatalf("SIGKILL: %v", err)
	}
	<-c.done
	h.t.Logf("run %d: killed (SIGKILL)", h.run)
}

func (h *harness) exec(q string) {
	h.t.Helper()
	if _, err := h.db.ExecContext(context.Background(), q); err != nil {
		h.t.Fatalf("%s: %v", q, err)
	}
}

// insertRange inserts ids [from, to] in one statement, which the binlog logs as
// one rows event.
func (h *harness) insertRange(from, to int64) {
	h.t.Helper()
	var b strings.Builder
	b.WriteString("INSERT INTO " + h.table + " (id, v) VALUES ")
	for id := from; id <= to; id++ {
		if id > from {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "(%d, 'v-%d')", id, id)
	}
	h.exec(b.String())
}

func (h *harness) ledger() []entry {
	h.t.Helper()
	l, err := readLog(filepath.Join(h.dir, ledgerFile))
	if err != nil {
		h.t.Fatal(err)
	}
	return l
}

// waitLedgerHas waits until the ledger holds every id in [1, n].
func (h *harness) waitLedgerHas(c *childProc, n int64) {
	h.t.Helper()
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-c.done:
			h.t.Fatalf("run %d: child exited early: %v\n%s", h.run, err, c.log.String())
		default:
		}
		seen := map[int64]bool{}
		for _, e := range h.ledger() {
			seen[e.ID] = true
		}
		missing := int64(0)
		for id := int64(1); id <= n; id++ {
			if !seen[id] {
				missing++
			}
		}
		if missing == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	h.t.Fatalf("run %d: ledger still misses rows after 120s", h.run)
}

// TestSIGKILL_ResumeWithoutLossOrRedelivery kills the source, as a process,
// mid-snapshot, mid-checkpoint, at the snapshot/CDC boundary, inside a
// multi-row binlog event and at a random instant, and checks invariants 2 and
// 3 and exact resume over the whole history. See doc.go.
func TestSIGKILL_ResumeWithoutLossOrRedelivery(t *testing.T) {
	db, err := sql.Open("mysql", testDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	dir := t.TempDir()
	if keep := os.Getenv("MYSQL_CHAOS_KEEP_DIR"); keep != "" {
		// For debugging: keep the ledger and position log.
		dir = keep
		_ = os.RemoveAll(dir)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	h := &harness{t: t, dir: dir, table: "chaos_sigkill", db: db}
	h.exec("DROP TABLE IF EXISTS " + h.table)
	h.exec("CREATE TABLE " + h.table + " (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(32) NOT NULL)")
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+h.table) })

	const snapshotRows = 300 // fetchSize is 50: six chunks
	h.insertRange(1, snapshotRows)

	// Snapshot: inside a chunk, before the batch is acked.
	c := h.start("append:120")
	h.waitParked(c)
	h.kill(c)

	// Snapshot, mid-checkpoint: acked, position not stored.
	c = h.start("ack:60")
	h.waitParked(c)
	h.kill(c)

	// The boundary: the last snapshot row's position is stored, no change yet.
	c = h.start("store_id:" + strconv.Itoa(snapshotRows))
	h.waitParked(c)
	h.kill(c)

	// Into change capture: a row written after Open is read by CDC, and
	// storing its position moves the pipeline to the CDC phase. (Rows
	// written while no source runs would be read by the resumed snapshot,
	// whose end is taken at Open.)
	const marker = snapshotRows + 1
	c = h.start("store_id:" + strconv.Itoa(marker))
	h.waitOpened(c)
	h.insertRange(marker, marker)
	h.waitParked(c)
	h.kill(c)

	// CDC: one 500-row statement (several rows events after one Table_map),
	// then single-row events.
	h.insertRange(marker+1, marker+500)
	for id := int64(marker + 501); id <= marker+550; id++ {
		h.insertRange(id, id)
	}
	const total = marker + 550

	// Inside the 500-row event, before the batch is acked.
	c = h.start("append:250")
	h.waitParked(c)
	h.kill(c)

	// Inside the event again, mid-checkpoint.
	c = h.start("ack:100")
	h.waitParked(c)
	h.kill(c)

	// A position stored in the middle of the event with nothing appended
	// after it: the next run must start at the very next row.
	c = h.start("store_id:" + strconv.Itoa(marker+400))
	h.waitParked(c)
	h.kill(c)

	// A kill at an instant nobody chose, once the child is delivering.
	before := len(h.ledger())
	c = h.start("")
	for len(h.ledger()) == before {
		select {
		case err := <-c.done:
			t.Fatalf("child exited: %v\n%s", err, c.log.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	time.Sleep(time.Duration(rand.Intn(40)) * time.Millisecond)
	h.kill(c)

	// More changes while nothing runs, then a final run that must deliver
	// everything and stop gracefully on SIGTERM.
	for id := int64(total + 1); id <= total+20; id++ {
		h.insertRange(id, id)
	}
	c = h.start("")
	h.waitLedgerHas(c, total+20)
	if err := c.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-c.done:
		if err != nil {
			t.Fatalf("final run did not stop cleanly on SIGTERM: %v\n%s", err, c.log.String())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("final run did not stop within 30s of SIGTERM (invariant 7)\n%s", c.killLog())
	}

	verify(t, h.dir, h.table, total+20)
}

// verify checks the whole history in dir. See doc.go for the properties.
func verify(t *testing.T, dir, table string, rows int64) {
	t.Helper()
	ledger, err := readLog(filepath.Join(dir, ledgerFile))
	if err != nil {
		t.Fatal(err)
	}
	positions, err := readLog(filepath.Join(dir, positionLogFile))
	if err != nil {
		t.Fatal(err)
	}

	// No gap (invariant 3).
	seen := map[int64]int{}
	for _, e := range ledger {
		seen[e.ID]++
	}
	for id := int64(1); id <= rows; id++ {
		if seen[id] == 0 {
			t.Errorf("row %d was never delivered (invariant 3)", id)
		}
	}
	for id := range seen {
		if id < 1 || id > rows {
			t.Errorf("row %d was delivered but never written", id)
		}
	}

	// Exact resume: nothing whose position was stored comes again.
	lastStored := map[int]string{}
	for _, p := range positions {
		lastStored[p.Run] = p.Pos
	}
	type rec struct {
		id int64
		op string
	}
	stored := map[rec]bool{}
	delivered := map[rec]int{}
	for _, e := range ledger {
		delivered[rec{e.ID, e.Op}]++
	}
	redelivered, run := 0, 0
	prefix := map[rec]bool{}
	reached := false
	flush := func() {
		if reached {
			for r := range prefix {
				stored[r] = true
			}
		}
		prefix, reached = map[rec]bool{}, false
	}
	for _, e := range ledger {
		if e.Run != run {
			flush()
			run = e.Run
		}
		r := rec{e.ID, e.Op}
		if stored[r] {
			t.Errorf("run %d delivered row %d (%s) again, although its position was stored by an earlier run", e.Run, e.ID, e.Op)
		}
		if delivered[r] > 1 {
			redelivered++
		}
		if !reached {
			prefix[r] = true
			if e.Pos == lastStored[e.Run] {
				reached = true
			}
		}
	}
	t.Logf("%d ledger entries for %d rows; %d entries are records delivered more than once (appended or acked, position not stored)", len(ledger), rows, redelivered)

	// Exact start: each run's first record is the one right after the
	// position it opened at (row 1 when it opened at none). The opened-at
	// position is the one the child loaded, not the last one in the position
	// log: the position file is written before the log, so a kill between the
	// two leaves the log one position behind. Rows are inserted in ascending
	// id order, and the snapshot reads by key, so "right after" is id+1. This
	// catches a source that drops rows on resume: the gap check alone does not,
	// because a later run can deliver a dropped row again.
	opens, err := readLog(filepath.Join(dir, opensLogFile))
	if err != nil {
		t.Fatal(err)
	}
	idOfPos := map[string]int64{}
	firstOfRun := map[int]int64{}
	for _, e := range ledger {
		if _, ok := idOfPos[e.Pos]; !ok {
			idOfPos[e.Pos] = e.ID
		}
		if _, ok := firstOfRun[e.Run]; !ok {
			firstOfRun[e.Run] = e.ID
		}
	}
	for _, o := range opens {
		first, ok := firstOfRun[o.Run]
		if !ok {
			continue // delivered nothing
		}
		want := int64(1)
		if o.Pos != "" {
			id, ok := idOfPos[o.Pos]
			if !ok {
				t.Errorf("run %d opened at a position that no record in the ledger carries", o.Run)
				continue
			}
			want = id + 1
		}
		if first != want {
			t.Errorf("run %d started at row %d, want row %d, the one after the position it opened at", o.Run, first, want)
		}
	}

	// Monotonic positions (invariant 2).
	inCDC := false
	var lastKey int64 = -1
	var lastCDC *common.CdcPosition
	for i, p := range positions {
		pos, err := common.ParseSDKPosition([]byte(p.Pos))
		if err != nil {
			t.Fatalf("position %d: %v", i, err)
		}
		switch {
		case pos.CdcPosition != nil:
			cp := pos.CdcPosition
			if lastCDC != nil && cdcLess(cp, lastCDC) {
				t.Errorf("position %d (run %d): CDC position %+v#%d is behind %+v#%d (invariant 2)",
					i, p.Run, cdcOrderKey(cp), cp.Index, cdcOrderKey(lastCDC), lastCDC.Index)
			}
			lastCDC, inCDC = cp, true
		case pos.SnapshotPosition != nil:
			if inCDC {
				t.Errorf("position %d (run %d): a snapshot position after the pipeline was in CDC (invariant 2, #158)", i, p.Run)
			}
			tp, ok := pos.SnapshotPosition.Snapshots[table]
			if !ok || tp.SingleKey == nil {
				t.Fatalf("position %d: no single-key snapshot position for %s", i, table)
			}
			key, ok := tp.SingleKey.LastRead.(int64)
			if !ok {
				t.Fatalf("position %d: last_read is %T", i, tp.SingleKey.LastRead)
			}
			if key < lastKey {
				t.Errorf("position %d (run %d): snapshot key %d is behind %d (invariant 2)", i, p.Run, key, lastKey)
			}
			lastKey = key
		default:
			t.Errorf("position %d: neither snapshot nor CDC", i)
		}
	}
	if !inCDC {
		t.Error("the history never reached CDC")
	}
}

// cdcLess orders CDC positions by where their row is in the binlog. A row
// inside a compressed transaction has no offset of its own (Pos is 0); it is
// placed at its transaction's start (ReplayFrom), then by its rows event's
// number after that point (Compressed.Ordinal), then by Index. A rows event
// with an offset never ends exactly at a transaction start, so the two kinds
// never tie.
func cdcLess(a, b *common.CdcPosition) bool {
	ka, kb := cdcOrderKey(a), cdcOrderKey(b)
	if ka.name != kb.name {
		return ka.name < kb.name
	}
	if ka.offset != kb.offset {
		return ka.offset < kb.offset
	}
	if ka.ordinal != kb.ordinal {
		return ka.ordinal < kb.ordinal
	}
	return a.Index < b.Index
}

type cdcKey struct {
	name    string
	offset  uint32
	ordinal int
}

func cdcOrderKey(p *common.CdcPosition) cdcKey {
	k := cdcKey{name: p.Name, offset: p.Pos}
	if p.Pos == 0 && p.ReplayFrom != nil && p.Compressed != nil {
		k.offset, k.ordinal = p.ReplayFrom.Pos, p.Compressed.Ordinal
	}
	return k
}

func cmpOrStr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
