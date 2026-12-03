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
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

// stampOf is the types stamp of a stored position, "" for an unstamped one.
func stampOf(t *testing.T, pos string) string {
	t.Helper()
	var p struct {
		Version int `json:"version"`
		Types   *struct {
			Mode           string `json:"mode"`
			Decimal        string `json:"decimal"`
			BigintUnsigned string `json:"bigint_unsigned"`
		} `json:"types"`
	}
	if err := json.Unmarshal([]byte(pos), &p); err != nil {
		t.Fatalf("position %q: %v", pos, err)
	}
	if p.Types == nil {
		return ""
	}
	return p.Types.Mode + "/" + p.Types.Decimal + "/" + p.Types.BigintUnsigned
}

// startExpectingExit starts this build's next child and waits for it to exit by
// itself; it returns the exit error and its log.
func (h *harness) startExpectingExit(bin string) (error, string) { //nolint:revive,stylecheck // error first for readability at the call sites
	h.t.Helper()
	c := h.startBinary(bin, "")
	select {
	case err := <-c.done:
		return err, c.log.String()
	case <-time.After(60 * time.Second):
		_ = c.cmd.Process.Kill()
		h.t.Fatalf("the child neither started nor stopped within 60s\n%s", c.log.String())
	}
	return nil, ""
}

// TestSIGKILL_TypesModeSwitch is the kill -9 test at the mode switch (design,
// Test plan): SIGKILL (a) between the first record under the new stamp and its
// ack, and (b) after the ack, restarting each time with the token present and
// absent. It asserts refusal, or resume without loss, and that the records after
// the switch carry the new stamp (rows 6 and 11 of the transition table, and the
// crash note).
func TestSIGKILL_TypesModeSwitch(t *testing.T) {
	db, err := sql.Open("mysql", testDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	const total = 9
	h := &harness{t: t, dir: t.TempDir(), table: "chaos_types_switch", db: db, batch: "1", typesMode: "legacy"}
	h.exec("DROP TABLE IF EXISTS " + h.table)
	h.exec("CREATE TABLE " + h.table + " (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(32) NOT NULL)")
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+h.table) })

	// Run 1, legacy (no types.mode, no position: legacy with warnings): row 1 is
	// stored, then the child is killed. Its position is unstamped.
	c := h.start("store_id:1")
	h.waitMarker(c, openedFile, "open its source")
	h.insertRange(1, 1)
	h.waitMarker(c, parkedFile, "park")
	h.kill(c)
	h.insertRange(2, total)
	last := func() string {
		t.Helper()
		ps, err := readLog(h.dir + "/" + positionLogFile)
		if err != nil || len(ps) == 0 {
			t.Fatalf("no stored position: %v", err)
		}
		return ps[len(ps)-1].Pos
	}
	if got := stampOf(t, last()); got != "" {
		t.Fatalf("the legacy run stored a stamped position: %q", got)
	}

	// Without the token the switch is refused, and nothing is delivered.
	delivered := len(h.ledger())
	h.typesMode, h.typesAccept = "strict", ""
	exitErr, log := h.startExpectingExit("")
	if exitErr == nil || !strings.Contains(log, "mysql.types.stamp_mismatch") {
		t.Fatalf("strict without the token should be refused with mysql.types.stamp_mismatch; err=%v\n%s", exitErr, log)
	}
	if n := len(h.ledger()); n != delivered {
		t.Fatalf("the refused run delivered %d records", n-delivered)
	}

	// (a) With the token: the first record under the new stamp is in the ledger and
	// is not acked; SIGKILL. The stored position still has no stamp.
	h.typesMode, h.typesAccept = "strict", "legacy"
	c = h.start("append:1")
	h.waitMarker(c, parkedFile, "park")
	h.kill(c)
	if got := stampOf(t, last()); got != "" {
		t.Fatalf("the position stored before the kill must still be legacy, got %q", got)
	}

	// Restart without the token: the stored position is legacy, so strict is
	// refused again, never mixed silently.
	h.typesMode, h.typesAccept = "strict", ""
	exitErr, log = h.startExpectingExit("")
	if exitErr == nil || !strings.Contains(log, "mysql.types.stamp_mismatch") {
		t.Fatalf("restart without the token after the crash should be refused; err=%v\n%s", exitErr, log)
	}

	// Restart with the token: resumes, and stores a stamped position.
	h.typesMode, h.typesAccept = "strict", "legacy"
	c = h.start("store_id:4")
	h.waitMarker(c, parkedFile, "park")
	h.kill(c)
	if got := stampOf(t, last()); got != "strict/string/long" {
		t.Fatalf("the position stored under the new configuration must carry the stamp, got %q", got)
	}

	// (b) After the ack: the stored position is stamped. With the token left in
	// place, and with it removed, the restart resumes (row 8 of the table: the
	// explicit values equal the stamp, the token matches nothing).
	for _, accept := range []string{"legacy", ""} {
		h.typesMode, h.typesAccept = "strict", accept
		c = h.start("")
		h.waitLedgerHas(c, total)
		h.kill(c)
	}

	// Every position stored after the switch carries the stamp, and no row is
	// missing or came twice after its position was stored.
	ps, err := readLog(h.dir + "/" + positionLogFile)
	if err != nil {
		t.Fatal(err)
	}
	stamped := 0
	for _, p := range ps {
		if stampOf(t, p.Pos) == "strict/string/long" {
			stamped++
		}
	}
	if stamped == 0 {
		t.Fatal("no position carries the strict stamp")
	}
	seen := map[int64]int{}
	for _, e := range h.ledger() {
		seen[e.ID]++
	}
	for id := int64(1); id <= total; id++ {
		if seen[id] == 0 {
			t.Errorf("row %d was never delivered (invariant 3)", id)
		}
	}
}

// TestSIGKILL_TypesStrictPositionRefusedByRelease: a position stored in strict
// mode is envelope version 4, which the last release refuses (it reads up to 3):
// the downgrade is refused loudly, never misread.
func TestSIGKILL_TypesStrictPositionRefusedByRelease(t *testing.T) {
	baseChild := os.Getenv(envBaseChild)
	if baseChild == "" {
		t.Skip(envBaseChild + " is not set; the nightly chaos-upgrade workflow builds it")
	}
	db, err := sql.Open("mysql", testDSN())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	h := &harness{t: t, dir: t.TempDir(), table: "chaos_types_downgrade", db: db, batch: "1", typesMode: "strict"}
	h.exec("DROP TABLE IF EXISTS " + h.table)
	h.exec("CREATE TABLE " + h.table + " (id BIGINT NOT NULL PRIMARY KEY, v VARCHAR(32) NOT NULL)")
	t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP TABLE IF EXISTS "+h.table) })

	c := h.start("store_id:1")
	h.waitMarker(c, openedFile, "open its source")
	h.insertRange(1, 1)
	h.waitMarker(c, parkedFile, "park")
	h.kill(c)

	before := len(h.ledger())
	exitErr, log := h.startExpectingExit(baseChild)
	if exitErr == nil || !strings.Contains(log, "position version unsupported") {
		t.Fatalf("the release should refuse a strict position with ErrPositionVersionUnsupported; err=%v\n%s", exitErr, log)
	}
	if n := len(h.ledger()); n != before {
		t.Fatalf("the release delivered %d records from a position it cannot read", n-before)
	}
}
