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

// checkServerUnchanged is the connection-time half of verifyPositionServer. canal
// reconnects its binlog stream on its own, to whatever the DSN's address reaches
// then, and continues from the last file and offset it read; a failover between
// two connections would feed the same silent skip. Invariant 3.
//
// guard: reconnect-server-identity tests=TestCDCEventHandler_OnRotate_ServerChanged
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
