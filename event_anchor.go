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
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	"github.com/conduitio/conduit-commons/dialer"
	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	mysqldriver "github.com/go-sql-driver/mysql"
)

// A position is a binlog file name and an offset, plus (since #262) the server it
// was read from. None of those says what the file holds: a server restored from a
// backup older than the position keeps its @@server_uuid and its file names, and
// once its file has grown past the saved offset with different writes, the offset
// can land on an event boundary of different content. The resume then drops every
// event between the real divergence point and the saved offset as already
// delivered, with no error (#266). With gtid_mode=ON the executed-set check of
// #262 catches the restore until the saved GTID number is executed again.
//
// The anchor closes both: the position names the event it ends at (its offset,
// timestamp, type, server_id and, with GTIDs, the transaction's GTID event), and a
// restart reads that event at the saved file and offset and compares.

// binlogFileStart is the offset of the first event of a binlog file (after the
// 4-byte magic number).
const binlogFileStart = 4

// fetchedEvent is what a one-event dump returns: the header, and, for a GTID event,
// the GTID.
type fetchedEvent struct {
	Header *replication.EventHeader
	// CommitUs is the immediate commit timestamp of a GTID event (anonymous or
	// not), in microseconds.
	CommitUs uint64
	// GTID is "uuid:gno" for a GTID event of a server with gtid_mode=ON; "" for
	// every other event and for an anonymous GTID event.
	GTID string
	// IsGTIDEvent is true for any GTID event, anonymous or not.
	IsGTIDEvent bool
}

// fetchEventFunc reads the first event the server sends from file at start that is
// not an artificial one (the format description and rotate events a dump opens
// with). The dump is raw: the events before the saved one (the table map) are not
// there to decode a rows event, and only its header is compared.
type fetchEventFunc func(ctx context.Context, file string, start uint32) (*fetchedEvent, error)

// newEventFetcher reads single events with a short-lived binlog dump on its own
// connection, dialled the way every connection of the connector is (host dialer
// included).
func newEventFetcher(cfg *mysqldriver.Config) fetchEventFunc {
	return func(ctx context.Context, file string, start uint32) (*fetchedEvent, error) {
		host, portText, err := net.SplitHostPort(cfg.Addr)
		if err != nil {
			return nil, fmt.Errorf("cannot read the event at the saved position: address %q: %w", cfg.Addr, err)
		}
		port, err := strconv.ParseUint(portText, 10, 16)
		if err != nil {
			return nil, fmt.Errorf("cannot read the event at the saved position: port %q: %w", portText, err)
		}
		var id [4]byte
		if _, err := rand.Read(id[:]); err != nil {
			return nil, fmt.Errorf("cannot read the event at the saved position: %w", err)
		}
		syncerCfg := replication.BinlogSyncerConfig{
			ServerID:         binary.BigEndian.Uint32(id[:])>>1 | 1, // not the canal's, with high probability
			Flavor:           "mysql",
			Host:             host,
			Port:             uint16(port),
			User:             cfg.User,
			Password:         cfg.Passwd,
			TLSConfig:        cfg.TLS,
			DisableRetrySync: true,
			RawModeEnabled:   true,
			Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		}
		if dial, ok := dialer.FromContext(ctx); ok {
			syncerCfg.Dialer = client.Dialer(dial)
		}
		syncer := replication.NewBinlogSyncer(syncerCfg)
		defer syncer.Close()

		streamer, err := syncer.StartSync(mysql.Position{Name: file, Pos: start})
		if err != nil {
			return nil, fmt.Errorf("cannot read the event at the saved position: %w", err)
		}
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		crc := false
		for {
			ev, err := streamer.GetEvent(ctx)
			if err != nil {
				return nil, fmt.Errorf("cannot read the event at the saved position: %w", err)
			}
			if fde, ok := ev.Event.(*replication.FormatDescriptionEvent); ok {
				crc = fde.ChecksumAlgorithm == replication.BINLOG_CHECKSUM_ALG_CRC32
			}
			if ev.Header.Flags&replication.LOG_EVENT_ARTIFICIAL_F != 0 {
				continue
			}
			if ev.Header.EventType == replication.FORMAT_DESCRIPTION_EVENT && start > binlogFileStart {
				// The server re-sends the file's format description before the first
				// event of a dump that starts inside the file.
				continue
			}
			out := &fetchedEvent{Header: ev.Header}
			if err := fillGTID(out, ev.RawData, crc); err != nil {
				return nil, err
			}
			return out, nil
		}
	}
}

// isOffsetRefused reports whether err is MySQL error 1236, which the server
// answers when the file is gone or the offset is not an event boundary.
func isOffsetRefused(err error) bool {
	return err != nil && (strings.Contains(err.Error(), "1236") || strings.Contains(err.Error(), "Could not find first log file"))
}

// verifyPositionAnchor reads the event the position is anchored to and refuses
// unless it is the event the position was written for.
//
// Invariant 3: this is the one check that reads the content of the binlog at the
// saved offset. A restore under the same UUID, and a GTID number executed again,
// are invisible to every other check.
//
// guard: position-event-anchor tests=TestSource_Open_RefusesPositionAfterBackupRestore|TestVerifyPositionAnchor
func verifyPositionAnchor(ctx context.Context, fetch fetchEventFunc, pos *common.CdcPosition) error {
	if pos == nil || !pos.Anchor.Anchored() {
		return nil
	}
	a := pos.Anchor

	mismatch := func(format string, args ...any) error {
		return newError(ErrPositionEventMismatch, CodePositionEventMismatch, "position", positionFixReset+
			"; the server was most likely restored from a backup older than the position, or its binlog was replaced",
			"the saved cdc position (binlog %s at %d) does not point at the event it was written for: "+format,
			append([]any{pos.Name, pos.Pos}, args...)...)
	}
	read := func(start uint32) (*fetchedEvent, error) {
		ev, err := fetch(ctx, pos.Name, start)
		switch {
		case err == nil:
			return ev, nil
		case strings.Contains(err.Error(), "Could not find first log file"):
			// The file is gone: the binlog was purged, which the resume reports on its own.
			return nil, fmt.Errorf("%w: the binlog file %q is not on the server: %w", ErrCDCStartPositionUnavailable, pos.Name, err)
		case isOffsetRefused(err):
			return nil, mismatch("the server does not have an event starting at offset %d: %v", start, err)
		default:
			return nil, fmt.Errorf("cannot verify the event of the saved cdc position: %w", err)
		}
	}

	if a.File {
		// The first event of the binlog file the position starts in is the file's
		// identity: its creation time and the server that wrote it.
		ev, err := read(a.Start)
		if err != nil {
			return err
		}
		h := ev.Header
		if uint8(h.EventType) != a.EventType || h.Timestamp != a.Timestamp || h.ServerID != a.ServerID {
			return mismatch("binlog file %s was created at %d by server_id %d (event type %d), not at %d by server_id %d (type %d): the file is "+
				"not the one the position was written in", pos.Name, h.Timestamp, h.ServerID, h.EventType, a.Timestamp, a.ServerID, a.EventType)
		}
		return nil
	}

	if a.GTIDStart != 0 {
		ev, err := read(a.GTIDStart)
		if err != nil {
			return err
		}
		if !ev.IsGTIDEvent {
			return mismatch("the event at offset %d is not the GTID event of the saved transaction", a.GTIDStart)
		}
		if ev.GTID != pos.GTIDSet {
			return mismatch("the transaction at offset %d is %q, not %q", a.GTIDStart, ev.GTID, pos.GTIDSet)
		}
		if a.GTIDCommitUs != 0 && ev.CommitUs != a.GTIDCommitUs {
			return mismatch("the transaction at offset %d was committed at %d, not at %d (microseconds)", a.GTIDStart, ev.CommitUs, a.GTIDCommitUs)
		}
	}

	if a.Start != 0 {
		ev, err := read(a.Start)
		if err != nil {
			return err
		}
		h := ev.Header
		if h.LogPos != pos.Pos || uint8(h.EventType) != a.EventType || h.Timestamp != a.Timestamp || h.ServerID != a.ServerID {
			return mismatch("the event at offset %d ends at %d (type %d, timestamp %d, server_id %d), not at %d (type %d, timestamp %d, server_id %d)",
				a.Start, h.LogPos, h.EventType, h.Timestamp, h.ServerID, pos.Pos, a.EventType, a.Timestamp, a.ServerID)
		}
	}
	return nil
}

// requireAnchor refuses a position that cannot be checked against the binlog: one
// written before anchors existed (a snapshot's start position included). It is the
// same explicit opt-in as a position that does not name its server.
//
// guard: position-anchor-required tests=TestRequireAnchor
func requireAnchor(pos *common.CdcPosition, allowUnverified bool) error {
	if pos == nil || pos.Anchor.Anchored() || allowUnverified {
		return nil
	}
	return newError(ErrPositionUnanchored, CodePositionUnanchored, "cdc.allowUnverifiedServer",
		"if the DSN reaches the server the position was read from and it was not restored from a backup, set "+
			"cdc.allowUnverifiedServer=true once: positions written from then on name their event. Otherwise "+positionFixReset+
			"",
		"the saved cdc position (binlog %s at %d) does not name the binlog event it points at, so it cannot be checked "+
			"against what the server holds at that offset", pos.Name, pos.Pos)
}

// fillGTID decodes the GTID of a raw GTID event into out. Anything else is left as
// it is.
func fillGTID(out *fetchedEvent, raw []byte, crc bool) error {
	if (out.Header.EventType != replication.GTID_EVENT && out.Header.EventType != replication.ANONYMOUS_GTID_EVENT) || len(raw) <= replication.EventHeaderSize {
		return nil
	}
	out.IsGTIDEvent = true
	body := raw[replication.EventHeaderSize:]
	if crc && len(body) >= replication.BinlogChecksumLength {
		body = body[:len(body)-replication.BinlogChecksumLength]
	}
	g := &replication.GTIDEvent{}
	if err := g.Decode(body); err != nil {
		return fmt.Errorf("cannot decode the GTID event at the saved position: %w", err)
	}
	out.CommitUs = g.ImmediateCommitTimestamp
	if g.GNO == 0 {
		return nil
	}
	next, err := g.GTIDNext()
	if err != nil {
		return fmt.Errorf("cannot read the GTID of the event at the saved position: %w", err)
	}
	out.GTID = strings.Join(strings.Fields(next.String()), "")
	return nil
}
