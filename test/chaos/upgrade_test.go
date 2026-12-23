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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
)

// envBaseChild names a build of cmd/chaos-child from the last release of the
// connector. The nightly workflow (.github/workflows/chaos-upgrade.yml) builds
// it; without it the test is skipped.
const envBaseChild = "MYSQL_CHAOS_BASE_CHILD"

// envPreV4Child names a build of cmd/chaos-child from v0.6.0, the last release
// before position envelope version 4 (types.mode strict, #265) and before CDC
// positions named their server (#262). The tests of that format boundary need a
// release from before it. They used the latest release (envBaseChild) until
// v0.7.0, which contains both changes, became the latest release: from then on
// the release read the strict position and resumed it, and this build resumed the
// release's server-named position, so neither refusal could happen (#274).
const envPreV4Child = "MYSQL_CHAOS_PRE_V4_CHILD"

// preV4Child returns the envPreV4Child build. It skips the test when no base
// child is configured at all (a local run), and fails it when the latest
// release's child is configured without this one: in the workflow a missing
// build must not turn the refusal tests into skips that pass.
func preV4Child(t *testing.T) string {
	t.Helper()
	bin := os.Getenv(envPreV4Child)
	if bin == "" {
		if os.Getenv(envBaseChild) != "" {
			t.Fatalf("%s is set but %s is not; build v0.6.0's child as .github/workflows/chaos-upgrade.yml does", envBaseChild, envPreV4Child)
		}
		t.Skip(envPreV4Child + " is not set; the nightly chaos-upgrade workflow builds it")
	}
	return bin
}

// envPreKeySplitChild names a build of cmd/chaos-child from v0.7.1, the last
// release before #283 (dbc1a69), which delivers a key-changing update as a
// delete of the old key and a create of the new one. v0.7.1 delivers it as one
// update keyed by the new key, and its positions inside that event do not know
// the delete. The key-change sequences that cross this boundary (this build
// resumed from v0.7.1's positions and the other way round) need a release from
// before it. They used the latest release until v0.7.2, which contains #283,
// became the latest release: from then on the "crossing" was a restart of the
// same code, and the expectations written for v0.7.1 failed (#291).
const envPreKeySplitChild = "MYSQL_CHAOS_PRE_KEY_SPLIT_CHILD"

// preKeySplitChild returns the envPreKeySplitChild build. Its only caller runs
// after the base child was found, so a missing build fails the test: in the
// workflow the crossing sequences must not turn into skips that pass.
func preKeySplitChild(t *testing.T) string {
	t.Helper()
	bin := os.Getenv(envPreKeySplitChild)
	if bin == "" {
		t.Fatalf("%s is set but %s is not; build v0.7.1's child as .github/workflows/chaos-upgrade.yml does", envBaseChild, envPreKeySplitChild)
	}
	return bin
}

// maxBaseDefects is how many sequences may be skipped because a child built
// from the base crashed by itself before it parked. A base that crashes
// more often than that is too broken to test an upgrade from.
//
// Until a release contains #228, the base is 4676f45, whose source shares
// record metadata between goroutines: about one sequence in three dies with
// "fatal error: concurrent map read and map write" in the child. That is a
// defect of the base, not of this build; #228 fixed it. Once the base is a
// release that contains #228, no base child should crash, the allowance
// is dead weight, and it should be removed (set it to 0).
const maxBaseDefects = 2

// step is one child run: which build, and where it parks to be killed.
type step struct {
	base bool  // the released build; otherwise this one
	id   int64 // park right after storing the position of row id
	// park overrides the park point, for example "store_del:11" (right after
	// storing the position of the delete of key 11).
	park string
}

func (s step) parkPoint() string {
	if s.park != "" {
		return s.park
	}
	return "store_id:" + strconv.FormatInt(s.id, 10)
}

// TestSIGKILL_UpgradeDowngrade runs the released source and this one, as real
// processes, against the same stored positions, killing each right after it
// stored the position of a chosen row (one record per batch, so a kill can
// land after any row). A final run of this build must deliver every row.
//
// Workload: row 1 is read by change capture, then rows 2-9 in one statement
// (one rows event), row 10 alone, rows 11-13 in one statement, then one
// statement that changes the key of rows 11-13 to 111-113 (one rows event).
// This build delivers that as a delete of the old key and a create of the new
// one per row (#282), and so does every release from v0.7.2 (#283).
//
// The key-change sequences park inside that event twice. Against the latest
// release they expect what this build alone delivers, so a resume inside a
// key-change event in the same position format is checked exactly. The
// pre-key-split sequences run v0.7.1 (envPreKeySplitChild), which delivers the
// key change as one update keyed by the new key, and cross the release boundary
// at the new positions: v0.7.1 resumed from this build's position of a delete
// (idx -1 for the event's first row, 0 for its second) must deliver the row
// again in full, as its update, and this build resumed from v0.7.1's update of
// row 12 must deliver the delete and create of row 13. Their exact record
// sequences are known, so they are checked exactly too.
//
// Checked for every sequence: no gap (invariant 3) and no row that was never
// written. For an upgrade from positions the release wrote with a single
// restart, resume is also exact, each run starts right after the position it
// opened at, and positions are monotonic (verify), unless the release itself
// went back to the snapshot after CDC (#158, fixed after v0.3.0): then this
// build correctly continues the snapshot the release stored, rows come again,
// and only the no-gap check applies (logged, and a GitHub warning). If that
// happens to every exact sequence, the test fails: with no exact check left,
// a source that skips rows on resume would pass. The
// release replays a multi-row event from its first row when it resumes inside
// it, and the positions it writes after that cannot say which rows came
// before; those sequences may deliver rows again, which is counted, not
// failed.
func TestSIGKILL_UpgradeDowngrade(t *testing.T) {
	baseChild := os.Getenv(envBaseChild)
	if baseChild == "" {
		t.Skip(envBaseChild + " is not set; the nightly chaos-upgrade workflow builds it")
	}
	keySplitChild := preKeySplitChild(t)
	db, err := sql.Open("mysql", testDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	const total = 13
	seqs, thisOnly := upgradeSequences(total)
	exact, fellBack, baseDefects := 0, 0, 0
	for i, s := range seqs {
		t.Run(s.name, func(t *testing.T) {
			defer func() {
				if s.exact && !t.Skipped() {
					exact++ // the exact checks that actually ran
				}
			}()
			h := &harness{t: t, dir: t.TempDir(), table: "chaos_updown_" + strconv.Itoa(i), db: db, batch: "1"}
			h.exec("DROP TABLE IF EXISTS " + h.table)
			h.exec("CREATE TABLE " + h.table + " (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(32) NOT NULL)")
			t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+h.table) })

			baseRuns := map[int]bool{}
			binFor := func(base bool) string {
				if base {
					baseRuns[h.run+1] = true // the run startBinary is about to start
					if s.preKeySplit {
						return keySplitChild
					}
					return baseChild
				}
				return ""
			}

			// wait is h.waitMarker, except that a base child which exits by
			// itself ends the sequence as a base defect (see maxBaseDefects).
			wait := func(c *childProc, file, what string, base bool) {
				t.Helper()
				if !base {
					h.waitMarker(c, file, what)
					return
				}
				err := h.awaitMarker(c, file, what)
				var exited *childExitError
				switch {
				case err == nil:
				case errors.As(err, &exited):
					baseDefects++
					msg := fmt.Sprintf("the base child exited by itself before it did %s (base defect %d, at most %d allowed): %v\n%s",
						what, baseDefects, maxBaseDefects, exited.err, exited.log)
					t.Log(msg)
					if os.Getenv("GITHUB_ACTIONS") == "true" {
						fmt.Printf("::warning::%s: the base child crashed (base defect %d of at most %d); sequence skipped\n",
							t.Name(), baseDefects, maxBaseDefects)
					}
					t.Skip("the base child crashed by itself; counted as a base defect")
				default:
					t.Fatal(err)
				}
			}

			// Into change capture: row 1 is written after Open.
			c := h.startBinary(binFor(s.run0), "store_id:1")
			wait(c, openedFile, "open its source", s.run0)
			h.insertRange(1, 1)
			wait(c, parkedFile, "park", s.run0)
			h.kill(c)

			h.insertRange(2, 9)
			h.insertRange(10, 10)
			h.insertRange(11, 13)
			h.exec("UPDATE " + h.table + " SET id = id + 100 WHERE id BETWEEN 11 AND 13")

			for _, st := range s.steps {
				c := h.startBinary(binFor(st.base), st.parkPoint())
				wait(c, parkedFile, "park", st.base)
				h.kill(c)
			}

			want := s.want
			if want == nil {
				want = thisOnly
			}
			c = h.start("")
			// The ledger can already hold every id (a release delivered the key
			// change): wait until the run is open, so SIGTERM reaches its handler.
			h.waitOpened(c)
			h.waitLedgerHolds(c, want)
			if err := c.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-c.done:
				if err != nil {
					t.Fatalf("final run did not stop cleanly on SIGTERM: %v\n%s", err, c.log.String())
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("final run did not stop within 30s of SIGTERM\n%s", c.killLog())
			}

			if s.exact {
				if releaseResnapshotted(t, h, baseRuns) {
					fellBack++
					t.Log("the release went back to the snapshot after CDC (#158); checking for gaps only")
					if os.Getenv("GITHUB_ACTIONS") == "true" {
						fmt.Printf("::warning::%s: the base went back to the snapshot after CDC (#158); exact checks skipped\n", t.Name())
					}
				} else {
					verify(t, h.dir, h.table, want)
					return
				}
			}
			// Only ids: the key change is an update from the release and a
			// delete plus a create from this build, depending on who read it.
			dups := 0
			seen := map[int64]int{}
			for _, e := range h.ledger() {
				seen[e.ID]++
			}
			written := map[int64]bool{}
			for _, r := range want {
				written[r.id] = true
				if seen[r.id] == 0 {
					t.Errorf("row %d was never delivered (invariant 3)", r.id)
				}
			}
			for id, n := range seen {
				if !written[id] {
					t.Errorf("row %d was delivered but never written", id)
				}
				dups += n - 1
			}
			t.Logf("%d rows delivered more than once; allowed here, because a release resuming inside an event replays it from its first row", dups)
		})
	}
	if baseDefects > maxBaseDefects {
		t.Errorf("%d of %d sequences were skipped because the base child crashed by itself, more than the %d allowed. "+
			"The base is too broken to test an upgrade from; use a release that contains #228 as the base",
			baseDefects, len(seqs), maxBaseDefects)
	}
	if exact > 0 && fellBack == exact {
		t.Errorf("all %d exact sequences fell back to the gap check, because the base goes back to the snapshot after CDC "+
			"(#158): nothing here would catch a source that skips rows on resume. Use a base that has the #158 fix (f86aea9)", exact)
	}
}

// upgradeSequence is one sequence of TestSIGKILL_UpgradeDowngrade.
type upgradeSequence struct {
	name  string
	run0  bool // the run that stores row 1's position is the release
	steps []step
	exact bool
	// preKeySplit runs the release's steps with v0.7.1's child
	// (envPreKeySplitChild) instead of the latest release's.
	preKeySplit bool
	// want is every record, in order, for an exact sequence; nil means what
	// this build alone delivers.
	want []rec
}

// upgradeSequences returns the sequences of TestSIGKILL_UpgradeDowngrade over
// rows 1-total, and the records this build alone delivers for its workload.
func upgradeSequences(total int64) ([]upgradeSequence, []rec) {
	inserts := createsOf(1, total, "create")
	// What this build delivers for the key change of rows 11-13.
	thisKeyChange := []rec{{11, "delete"}, {111, "create"}, {12, "delete"}, {112, "create"}, {13, "delete"}, {113, "create"}}
	thisOnly := append(slices.Clone(inserts), thisKeyChange...)

	var seqs []upgradeSequence
	for _, a := range []int64{2, 5, 9, 10, 12} {
		seqs = append(seqs, upgradeSequence{name: fmt.Sprintf("upgrade/release-at-%d", a), run0: true, steps: []step{{base: true, id: a}}, exact: true})
	}
	for _, ab := range [][2]int64{{3, 6}, {4, 9}, {5, 11}} {
		a, b := ab[0], ab[1]
		seqs = append(
			seqs,
			upgradeSequence{name: fmt.Sprintf("upgrade-after-release-resumed/%d-%d", a, b), run0: true, steps: []step{{base: true, id: a}, {base: true, id: b}}},
			upgradeSequence{name: fmt.Sprintf("downgrade/this-%d-release-%d", a, b), steps: []step{{id: a}, {base: true, id: b}}},
		)
	}
	// The same park points inside the key change, once against the latest
	// release, which delivers what this build does (want nil, every exact check
	// against thisOnly), and once against v0.7.1, which delivers one update per
	// row keyed by the new key.
	keyChange := []struct {
		name  string
		run0  bool
		steps []step
		// what the sequence delivers when the release is v0.7.1
		preKeySplit []rec
	}{
		// v0.7.1 delivers rows 11 and 12 of the key change as updates and
		// stops; this build resumes at row 13: its delete, then its create.
		{
			"upgrade/release-at-key-change-112", true,
			[]step{{base: true, id: 112}},
			append(slices.Clone(inserts), rec{111, "update"}, rec{112, "update"}, rec{13, "delete"}, rec{113, "create"}),
		},
		// This build stops right after the delete of row 11 (idx -1); v0.7.1
		// delivers that row again in full, as an update, then the rest.
		{
			"downgrade/this-at-delete-11-release-113", false,
			[]step{{park: "store_del:11"}, {base: true, id: 113}},
			append(slices.Clone(inserts), rec{11, "delete"}, rec{111, "update"}, rec{112, "update"}, rec{113, "update"}),
		},
		// This build stops right after the delete of row 12 (idx 0, the event's
		// second row); v0.7.1 skips row 11 and delivers row 12 again.
		{
			"downgrade/this-at-delete-12-release-113", false,
			[]step{{park: "store_del:12"}, {base: true, id: 113}},
			append(slices.Clone(inserts), rec{11, "delete"}, rec{111, "create"}, rec{12, "delete"}, rec{112, "update"}, rec{113, "update"}),
		},
	}
	for _, k := range keyChange {
		seqs = append(seqs, upgradeSequence{name: k.name, run0: k.run0, steps: k.steps, exact: true})
	}
	for _, k := range keyChange {
		seqs = append(seqs, upgradeSequence{
			name: "pre-key-split/" + k.name, run0: k.run0, steps: k.steps, exact: true,
			preKeySplit: true, want: k.preKeySplit,
		})
	}
	return seqs, thisOnly
}

// releaseResnapshotted reports whether a run of the release stored a snapshot
// position after a CDC position had been stored.
func releaseResnapshotted(t *testing.T, h *harness, baseRuns map[int]bool) bool {
	t.Helper()
	positions, err := readLog(filepath.Join(h.dir, positionLogFile))
	if err != nil {
		t.Fatal(err)
	}
	inCDC := false
	for _, p := range positions {
		pos, err := common.ParseSDKPosition([]byte(p.Pos))
		if err != nil {
			t.Fatalf("position of run %d: %v", p.Run, err)
		}
		switch {
		case pos.CdcPosition != nil:
			inCDC = true
		case pos.SnapshotPosition != nil && inCDC && baseRuns[p.Run]:
			return true
		}
	}
	return false
}

// TestSIGKILL_UpgradeRefusesUnnamedPositionWithoutSetting: a position v0.6.0
// wrote does not name its server, so this build must stop at Open with
// mysql.cdc.position_server_unverified unless cdc.allowUnverifiedServer is set,
// and must not deliver a record. It is the other half of the upgrade sequences,
// which set the parameter for this build's children.
func TestSIGKILL_UpgradeRefusesUnnamedPositionWithoutSetting(t *testing.T) {
	baseChild := preV4Child(t)
	db, err := sql.Open("mysql", testDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	h := &harness{t: t, dir: t.TempDir(), table: "chaos_unnamed_pos", db: db, batch: "1"}
	h.exec("DROP TABLE IF EXISTS " + h.table)
	h.exec("CREATE TABLE " + h.table + " (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(32) NOT NULL)")
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+h.table) })

	// v0.6.0 stores the position of row 1 in change capture, then is killed.
	c := h.startBinary(baseChild, "store_id:1")
	h.waitMarker(c, openedFile, "open its source")
	h.insertRange(1, 1)
	h.waitMarker(c, parkedFile, "park")
	h.kill(c)
	h.insertRange(2, 3)
	before := len(h.ledger())

	// This build, without the setting, refuses the position.
	h.refuseUnverified = true
	c = h.start("")
	select {
	case err := <-c.done:
		if err == nil {
			t.Fatalf("this build resumed a position that names no server, without cdc.allowUnverifiedServer\n%s", c.log.String())
		}
	case <-time.After(60 * time.Second):
		t.Fatalf("this build neither started nor refused the position within 60s\n%s", c.killLog())
	}
	if !strings.Contains(c.log.String(), "mysql.cdc.position_server_unverified") {
		t.Fatalf("this build stopped, but not with mysql.cdc.position_server_unverified:\n%s", c.log.String())
	}
	if after := len(h.ledger()); after != before {
		t.Fatalf("this build delivered %d records before refusing the position", after-before)
	}

	// With the setting it resumes and delivers exactly the rows after row 1.
	h.refuseUnverified = false
	c = h.start("")
	h.waitLedgerHas(c, 3)
	h.kill(c)
}
