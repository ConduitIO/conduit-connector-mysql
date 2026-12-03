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
	"strconv"
	"time"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
)

const positionFixReset = "clear the pipeline's position to snapshot every table again from this server (expect " +
	"duplicates), or point the DSN back at the server the position was read from"

// verifyPositionServer decides whether a saved CDC position may be resumed on
// the server whose identity is current (currentErr is what reading it returned).
// It returns the position to resume from, stamped with current so every record
// written from here on carries it, or an error.
//
// Invariant 3: a binlog file name and offset are only meaningful on the server
// that wrote them. Resuming on another server's binlog treats offsets in
// someone else's file as already delivered and drops the events below them,
// with no error. This is the only check of a position against its server.
//
// guard: position-server-identity tests=TestVerifyPositionServer|TestSource_Open_RefusesPositionFromOtherServer
func verifyPositionServer(
	pos *common.CdcPosition, current string, currentErr error, allowUnverified bool,
) (*common.CdcPosition, error) {
	if pos == nil {
		return nil, nil //nolint:nilnil // no saved position: the iterator stamps the one it captures
	}
	if currentErr != nil && !errors.Is(currentErr, common.ErrNoServerUUID) {
		// Cannot tell, so do not continue.
		return nil, fmt.Errorf("cannot verify the server of the saved cdc position: %w", currentErr)
	}
	identified := currentErr == nil

	switch {
	case pos.ServerUUID != "" && !identified:
		return nil, newError(ErrPositionOtherServer, CodePositionOtherServer, "position", positionFixReset,
			"the saved cdc position was read from server %s, and the server the DSN reaches now has no @@server_uuid, "+
				"so it is another server", pos.ServerUUID)
	case pos.ServerUUID != "" && pos.ServerUUID != current:
		return nil, newError(ErrPositionOtherServer, CodePositionOtherServer, "position", positionFixReset,
			"the saved cdc position (binlog %s at %d) was read from server %s, but the DSN reaches server %s; "+
				"a binlog file and offset mean nothing on another server",
			pos.Name, pos.Pos, pos.ServerUUID, current)
	case pos.ServerUUID == "" && !allowUnverified:
		return nil, newError(ErrPositionServerUnverified, CodePositionServerUnverified, "cdc.allowUnverifiedServer",
			"if the DSN reaches the same server the position was read from, set cdc.allowUnverifiedServer=true once: "+
				"positions written from then on name the server and the setting can be removed. Otherwise "+positionFixReset,
			"the saved cdc position (binlog %s at %d) does not say which server it was read from, so the source "+
				"cannot tell whether resuming on this one is safe", pos.Name, pos.Pos)
	}

	stamped := *pos
	stamped.ServerUUID = current // empty on a server with no @@server_uuid
	return &stamped, nil
}

// verifyPositionGTID refuses a position whose GTID set the server has not
// executed. subset evaluates GTID_SUBSET(set, @@gtid_executed) on the server;
// gtidOn says whether the server runs with gtid_mode=ON now. A position with no
// GTID set (written without GTIDs, or by an earlier version) is not checked here;
// issue #266 covers those.
//
// Invariant 3: the same @@server_uuid and binlog file names say nothing about
// the content of the file. A server restored from a backup older than the
// position keeps both, and the resume then treats offsets in a different history
// as already delivered. The executed GTID set is the one thing the restore
// cannot keep.
//
// guard: position-gtid-subset tests=TestVerifyPositionGTID|TestSource_Open_RefusesPositionAheadOfRestoredServer
func verifyPositionGTID(pos *common.CdcPosition, gtidOn bool, subset func(set string) (bool, error)) error {
	if pos == nil || pos.GTIDSet == "" {
		return nil
	}
	if !gtidOn {
		return newError(ErrPositionNotInServerHistory, CodePositionNotInServerHistory, "position", positionFixReset,
			"the saved cdc position names GTID set %s, but the server no longer runs with gtid_mode=ON, so it cannot "+
				"be shown to be in this server's history", pos.GTIDSet)
	}
	ok, err := subset(pos.GTIDSet)
	if err != nil {
		return fmt.Errorf("cannot verify the GTID set of the saved cdc position: %w", err)
	}
	if !ok {
		return newError(ErrPositionNotInServerHistory, CodePositionNotInServerHistory, "position", positionFixReset+
			"; the server was most likely restored from a backup older than the position",
			"the saved cdc position (binlog %s at %d) names GTID set %s, which is not in this server's @@gtid_executed; "+
				"the server has the same @@server_uuid but not the history the position was read from",
			pos.Name, pos.Pos, pos.GTIDSet)
	}
	return nil
}

// parseServerID reads @@server_id as the binlog header carries it; 0 when it
// does not parse, which turns the stream check off.
func parseServerID(s string) uint32 {
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0
	}
	return uint32(n)
}

// checkStreamServer compares the server_id in an event header of the binlog
// stream (the server that sent it) with the @@server_id read at Open. want 0
// means unknown.
//
// Invariant 3: this is the one check made on the stream connection itself. A
// failover can leave the SQL pool talking to the old primary while the stream
// reconnects to the new one, and both the pool's UUID and its server_id then
// still say "same". Servers of one topology have distinct server_ids (a
// replica refuses to start otherwise).
//
// guard: stream-server-id tests=TestCDCEventHandler_OnRotate_StreamReachesAnotherServer
func checkStreamServer(got, want uint32) error {
	if want == 0 || got == want {
		return nil
	}
	return newError(ErrPositionOtherServer, CodePositionOtherServer, "position", positionFixReset,
		"the binlog stream is sent by server_id %d, but the connector was reading server_id %d: the DSN now reaches "+
			"another server (a failover or a changed address)", got, want)
}

// checkServerUnchanged is the connection-time half of verifyPositionServer. canal
// reconnects its binlog stream on its own, to whatever the DSN's address reaches
// then, and continues from the last file and offset it read; a failover between
// two connections would feed the same silent skip. Invariant 3.
//
// The UUID is read through uuidOf, which the caller backs with a connection
// dialled for the purpose (common.FreshServerUUID), not the pool.
//
// guard: reconnect-server-identity tests=TestCDCEventHandler_OnRotate_ServerChanged|TestFreshServerUUID_SeesFailoverThroughStalePool
func checkServerUnchanged(ctx context.Context, uuidOf func(context.Context) (string, error), want string) error {
	if want == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	got, err := uuidOf(ctx)
	switch {
	case err == nil && got == want:
		return nil
	case err != nil && !errors.Is(err, common.ErrNoServerUUID):
		return fmt.Errorf("cannot verify the server after the binlog stream connected: %w", err)
	}
	return newError(ErrPositionOtherServer, CodePositionOtherServer, "position", positionFixReset,
		"the binlog stream connected to a server that is not server %s (it reports %q); the connector was reading "+
			"that server's binlog", want, got)
}
