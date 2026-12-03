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
	"testing"

	"github.com/conduitio-labs/conduit-connector-mysql/common"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/matryer/is"
)

func TestVerifyPositionServer(t *testing.T) {
	pos := func(uuid string) *common.CdcPosition {
		return &common.CdcPosition{
			ReplicationEventPosition: common.ReplicationEventPosition{Name: "binlog.000007", Pos: 4242},
			ServerUUID:               uuid,
		}
	}
	boom := errors.New("connection refused")

	for name, tc := range map[string]struct {
		pos      *common.CdcPosition
		current  string
		curErr   error
		allow    bool
		wantCode string // "" means success
		wantUUID string // stamped uuid on success
	}{
		"no saved position":             {pos: nil, current: "A", wantUUID: ""},
		"same server":                   {pos: pos("A"), current: "A", wantUUID: "A"},
		"other server":                  {pos: pos("A"), current: "B", wantCode: CodePositionOtherServer},
		"other server, allow is no way": {pos: pos("A"), current: "B", allow: true, wantCode: CodePositionOtherServer},
		"named, server has no uuid":     {pos: pos("A"), curErr: common.ErrNoServerUUID, allow: true, wantCode: CodePositionOtherServer},
		"legacy position refused":       {pos: pos(""), current: "A", wantCode: CodePositionServerUnverified},
		"legacy position allowed":       {pos: pos(""), current: "A", allow: true, wantUUID: "A"},
		"legacy, no uuid, refused":      {pos: pos(""), curErr: common.ErrNoServerUUID, wantCode: CodePositionServerUnverified},
		"legacy, no uuid, allowed":      {pos: pos(""), curErr: common.ErrNoServerUUID, allow: true, wantUUID: ""},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			var before common.CdcPosition
			if tc.pos != nil {
				before = *tc.pos
			}

			got, err := verifyPositionServer(tc.pos, tc.current, tc.curErr, tc.allow)
			if tc.wantCode != "" {
				var coded *Error
				is.True(errors.As(err, &coded))
				is.Equal(coded.Code, tc.wantCode)
				is.Equal(coded.ConfigPath != "", true)
				is.Equal(coded.Fix != "", true)
				is.True(got == nil)
				return
			}
			is.NoErr(err)
			if tc.pos == nil {
				is.True(got == nil)
				return
			}
			is.Equal(got.ServerUUID, tc.wantUUID)
			is.Equal(got.ReplicationEventPosition, before.ReplicationEventPosition)
			is.Equal(tc.pos.ServerUUID, before.ServerUUID) // the saved position is not modified
		})
	}

	t.Run("a failed identity read is not a pass", func(t *testing.T) {
		is := is.New(t)
		_, err := verifyPositionServer(pos("A"), "", boom, true)
		is.True(errors.Is(err, boom))
	})
}

func TestCDCEventHandler_OnRotate_ServerChanged(t *testing.T) {
	fake := &replication.EventHeader{Timestamp: 0}
	realRotate := &replication.EventHeader{Timestamp: 1700000000}
	uuid := "A"
	h := &cdcEventHandler{
		serverUUID: "A",
		logCtx:     context.Background(),
		uuidOf:     func(context.Context) (string, error) { return uuid, nil },
	}

	t.Run("same server", func(t *testing.T) {
		is.New(t).NoErr(h.OnRotate(fake, nil))
	})
	t.Run("a real rotate is not a connection", func(t *testing.T) {
		uuid = "B"
		defer func() { uuid = "A" }()
		is.New(t).NoErr(h.OnRotate(realRotate, nil))
	})
	t.Run("reconnect reached another server", func(t *testing.T) {
		is := is.New(t)
		uuid = "B"
		defer func() { uuid = "A" }()
		err := h.OnRotate(fake, nil)
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodePositionOtherServer)
	})
}

// The review of #262: the reconnect check read @@server_uuid over the SQL pool,
// whose connection stays open to the old primary after a failover, while the
// binlog stream reconnected to the new one. The pool said "same" and the check
// passed. The stream's own header names the server that sent it, and that is
// compared too: here the pool is stale (it still says A) and the stream is sent
// by server 2.
func TestCDCEventHandler_OnRotate_StreamReachesAnotherServer(t *testing.T) {
	is := is.New(t)
	staleUUID := func(context.Context) (string, error) { return "A", nil } // the stale pool
	h := &cdcEventHandler{
		serverUUID: "A",
		serverID:   1,
		logCtx:     context.Background(),
		uuidOf:     staleUUID,
	}

	is.NoErr(h.OnRotate(&replication.EventHeader{Timestamp: 0, ServerID: 1}, nil)) // the same server

	err := h.OnRotate(&replication.EventHeader{Timestamp: 0, ServerID: 2}, nil)
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodePositionOtherServer)

	// A rotate that is a real log rotation names the same server and is not a connection.
	is.NoErr(h.OnRotate(&replication.EventHeader{Timestamp: 1700000000, ServerID: 2}, nil))

	// Unknown server_id at Open turns the stream check off, not the UUID check.
	h.serverID = 0
	is.NoErr(h.OnRotate(&replication.EventHeader{Timestamp: 0, ServerID: 2}, nil))
}

func TestVerifyPositionGTID(t *testing.T) {
	pos := func(set string) *common.CdcPosition {
		return &common.CdcPosition{
			ReplicationEventPosition: common.ReplicationEventPosition{Name: "binlog.000001", Pos: 900},
			GTIDSet:                  set,
		}
	}
	subset := func(ok bool) func(string) (bool, error) {
		return func(string) (bool, error) { return ok, nil }
	}
	boom := errors.New("access denied")

	for name, tc := range map[string]struct {
		pos      *common.CdcPosition
		gtidOn   bool
		subset   func(string) (bool, error)
		wantCode string
		wantErr  error
	}{
		"no position":                                {pos: nil, gtidOn: true, subset: subset(false)},
		"position without a GTID set":                {pos: pos(""), gtidOn: true, subset: subset(false)},
		"position without set, no GTID":              {pos: pos(""), gtidOn: false, subset: subset(false)},
		"set in the server's history":                {pos: pos("u:1-7"), gtidOn: true, subset: subset(true)},
		"set not in the server's history (restored)": {pos: pos("u:1-7"), gtidOn: true, subset: subset(false), wantCode: CodePositionNotInServerHistory},
		"server no longer runs GTIDs":                {pos: pos("u:1-7"), gtidOn: false, subset: subset(true), wantCode: CodePositionNotInServerHistory},
		"the check itself fails":                     {pos: pos("u:1-7"), gtidOn: true, subset: func(string) (bool, error) { return false, boom }, wantErr: boom},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			err := verifyPositionGTID(tc.pos, tc.gtidOn, tc.subset)
			switch {
			case tc.wantCode != "":
				var coded *Error
				is.True(errors.As(err, &coded))
				is.Equal(coded.Code, tc.wantCode)
				is.True(coded.Fix != "" && coded.ConfigPath != "")
			case tc.wantErr != nil:
				is.True(errors.Is(err, tc.wantErr)) // never a pass
			default:
				is.NoErr(err)
			}
		})
	}
}

// The first event of a stream is verified before it is handled, once, without
// depending on a rotate event (canal drops the one a stream opens with when it
// names the file the run started in).
func TestCDCEventHandler_VerifyStream_FirstEvent(t *testing.T) {
	is := is.New(t)
	uuid := "B" // the DSN now reaches another server
	calls := 0
	streamed := 0
	h := &cdcEventHandler{
		serverUUID: "A",
		logCtx:     context.Background(),
		onStream:   func() { streamed++ },
		uuidOf:     func(context.Context) (string, error) { calls++; return uuid, nil },
	}
	hdr := &replication.EventHeader{Timestamp: 1700000000, LogPos: 500}

	// Canal.Close calls OnPosSynced with no header: not an event of the stream.
	is.NoErr(h.OnPosSynced(nil, mysql.Position{}, nil, false))
	is.Equal(streamed, 0)

	err := h.OnPosSynced(hdr, mysql.Position{Name: "binlog.000001", Pos: 500}, nil, false)
	var coded *Error
	is.True(errors.As(err, &coded))
	is.Equal(coded.Code, CodePositionOtherServer)
	is.Equal(streamed, 1)

	// Verified once per stream: the same server, later events do not ask again.
	uuid = "A"
	h2 := &cdcEventHandler{serverUUID: "A", logCtx: context.Background(), uuidOf: func(context.Context) (string, error) { calls++; return uuid, nil }}
	calls = 0
	is.NoErr(h2.OnPosSynced(hdr, mysql.Position{Name: "binlog.000001", Pos: 500}, nil, false))
	is.NoErr(h2.OnPosSynced(hdr, mysql.Position{Name: "binlog.000001", Pos: 600}, nil, false))
	is.Equal(calls, 1)
}

// A stream that ends is a lost stream with a stable code, whether it had delivered
// events or dropped before its first; a purged binlog is not.
func TestWrapCanalRunErr_StreamLostCode(t *testing.T) {
	pos := &common.CdcPosition{ReplicationEventPosition: common.ReplicationEventPosition{Name: "binlog.000002", Pos: 123}}
	for name, tc := range map[string]struct {
		streamed bool
		err      error
		wantLost bool
	}{
		"delivering, then dropped":       {streamed: true, err: errors.New("io.ReadFull(header) failed. err EOF"), wantLost: true},
		"dropped before the first event": {err: errors.New("read tcp 127.0.0.1:1->127.0.0.1:2: read: connection reset by peer"), wantLost: true},
		"purged binlog (1236)":           {err: errors.New("ERROR 1236 (HY000): Could not find first log file name in binary log index file")},
		"another failure":                {err: errors.New("some other canal failure")},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			c := &cdcIterator{position: pos, canalRunErr: tc.err}
			c.streamed.Store(tc.streamed)
			err := c.wrapCanalRunErr()
			if !tc.wantLost {
				is.True(errors.Is(err, ErrCDCStartPositionUnavailable))
				return
			}
			var coded *Error
			is.True(errors.As(err, &coded))
			is.Equal(coded.Code, CodeStreamLost)
			is.True(coded.Fix != "" && coded.ConfigPath != "")
			is.True(errors.Is(err, ErrCDCStreamLost))
		})
	}
}
