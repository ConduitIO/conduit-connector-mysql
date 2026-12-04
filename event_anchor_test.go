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
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/matryer/is"
)

func TestRequireAnchor(t *testing.T) {
	anchored := &common.CdcPosition{Anchor: &common.EventAnchor{Start: 100, Timestamp: 5}}
	gtidOnly := &common.CdcPosition{Anchor: &common.EventAnchor{GTIDStart: 90}}
	for name, tc := range map[string]struct {
		pos     *common.CdcPosition
		allow   bool
		wantErr bool
	}{
		"no position":                {pos: nil},
		"anchored":                   {pos: anchored},
		"anchored by its GTID alone": {pos: gtidOnly},
		"no anchor, refused":         {pos: &common.CdcPosition{}, wantErr: true},
		"anchor without an offset":   {pos: &common.CdcPosition{Anchor: &common.EventAnchor{Timestamp: 5}}, wantErr: true},
		"no anchor, allowed":         {pos: &common.CdcPosition{}, allow: true},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			err := requireAnchor(tc.pos, tc.allow)
			if !tc.wantErr {
				is.NoErr(err)
				return
			}
			var coded *Error
			is.True(errors.As(err, &coded))
			is.Equal(coded.Code, CodePositionUnanchored)
			is.True(coded.Fix != "" && coded.ConfigPath != "")
		})
	}
}

// verifyPositionAnchor compares the event the server holds at the saved offset
// with the one the position names.
func TestVerifyPositionAnchor(t *testing.T) {
	pos := &common.CdcPosition{
		ReplicationEventPosition: common.ReplicationEventPosition{Name: "binlog.000007", Pos: 600},
		Anchor:                   &common.EventAnchor{Start: 500, Timestamp: 1700000000, EventType: 30, ServerID: 1},
	}
	event := func(ts uint32, typ replication.EventType, server, logPos, size uint32) fetchEventFunc {
		return func(context.Context, string, uint32) (*fetchedEvent, error) {
			return &fetchedEvent{Header: &replication.EventHeader{Timestamp: ts, EventType: typ, ServerID: server, LogPos: logPos, EventSize: size}}, nil
		}
	}
	for name, tc := range map[string]struct {
		fetch    fetchEventFunc
		wantCode string // "" means the position is accepted
	}{
		"the same event":     {fetch: event(1700000000, 30, 1, 600, 100)},
		"a later timestamp":  {fetch: event(1700000005, 30, 1, 600, 100), wantCode: CodePositionEventMismatch},
		"another size":       {fetch: event(1700000000, 30, 1, 650, 150), wantCode: CodePositionEventMismatch},
		"another event type": {fetch: event(1700000000, 31, 1, 600, 100), wantCode: CodePositionEventMismatch},
		"another server_id":  {fetch: event(1700000000, 30, 2, 600, 100), wantCode: CodePositionEventMismatch},
		"not an event boundary": {fetch: func(context.Context, string, uint32) (*fetchedEvent, error) {
			return nil, errors.New("ERROR 1236 (HY000): log event entry exceeded max_allowed_packet")
		}, wantCode: CodePositionEventMismatch},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			err := verifyPositionAnchor(context.Background(), tc.fetch, pos)
			if tc.wantCode == "" {
				is.NoErr(err)
				return
			}
			var coded *Error
			is.True(errors.As(err, &coded))
			is.Equal(coded.Code, tc.wantCode)
		})
	}

	t.Run("a purged file is the start position error", func(t *testing.T) {
		is := is.New(t)
		err := verifyPositionAnchor(context.Background(), func(context.Context, string, uint32) (*fetchedEvent, error) {
			return nil, errors.New("Could not find first log file name in binary log index file")
		}, pos)
		is.True(errors.Is(err, ErrCDCStartPositionUnavailable))
	})
	t.Run("a failed read is not a pass", func(t *testing.T) {
		is := is.New(t)
		boom := errors.New("connection refused")
		err := verifyPositionAnchor(context.Background(), func(context.Context, string, uint32) (*fetchedEvent, error) {
			return nil, boom
		}, pos)
		is.True(errors.Is(err, boom))
	})
	t.Run("no anchor, nothing to verify", func(t *testing.T) {
		is.New(t).NoErr(verifyPositionAnchor(context.Background(), nil, &common.CdcPosition{}))
	})
}

// The anchor of a snapshot's start position is the identity of the binlog file it
// is in: the creation time and the server_id of its first event.
func TestVerifyPositionAnchor_File(t *testing.T) {
	pos := &common.CdcPosition{
		ReplicationEventPosition: common.ReplicationEventPosition{Name: "binlog.000002", Pos: 157},
		Anchor:                   &common.EventAnchor{File: true, Start: 4, Timestamp: 1700000000, EventType: 15, ServerID: 1},
	}
	first := func(ts uint32, server uint32) fetchEventFunc {
		return func(_ context.Context, _ string, start uint32) (*fetchedEvent, error) {
			if start != 4 {
				return nil, errors.New("not the first event")
			}
			return &fetchedEvent{Header: &replication.EventHeader{Timestamp: ts, EventType: 15, ServerID: server, LogPos: 126, EventSize: 122}}, nil
		}
	}
	is := is.New(t)
	is.NoErr(verifyPositionAnchor(context.Background(), first(1700000000, 1), pos))
	for _, f := range []fetchEventFunc{first(1700000001, 1), first(1700000000, 2)} {
		err := verifyPositionAnchor(context.Background(), f, pos)
		var coded *Error
		is.True(errors.As(err, &coded))
		is.Equal(coded.Code, CodePositionEventMismatch)
	}
}

// The GTID event of the transaction is checked by its offset and its commit time,
// anonymous or not: an event inside a compressed transaction has no offset of its
// own and is anchored by it alone.
func TestVerifyPositionAnchor_GTIDEvent(t *testing.T) {
	pos := func(gtid string, rows bool) *common.CdcPosition {
		a := &common.EventAnchor{GTIDStart: 200, GTIDCommitUs: 1700000000123456}
		if rows {
			a.Start, a.Timestamp, a.EventType, a.ServerID = 500, 1700000000, 30, 1
		}
		return &common.CdcPosition{
			ReplicationEventPosition: common.ReplicationEventPosition{Name: "binlog.000007", Pos: 600},
			GTIDSet:                  gtid, Anchor: a,
		}
	}
	gtidEvent := func(gtid string, us uint64) fetchEventFunc {
		return func(_ context.Context, _ string, start uint32) (*fetchedEvent, error) {
			if start == 200 {
				return &fetchedEvent{Header: &replication.EventHeader{}, IsGTIDEvent: true, GTID: gtid, CommitUs: us}, nil
			}
			return &fetchedEvent{Header: &replication.EventHeader{Timestamp: 1700000000, EventType: 30, ServerID: 1, LogPos: 600, EventSize: 100}}, nil
		}
	}
	notGTID := func(_ context.Context, _ string, _ uint32) (*fetchedEvent, error) {
		return &fetchedEvent{Header: &replication.EventHeader{}}, nil
	}
	for name, tc := range map[string]struct {
		pos      *common.CdcPosition
		fetch    fetchEventFunc
		wantCode string
	}{
		"anonymous GTID event, same commit time":   {pos: pos("", true), fetch: gtidEvent("", 1700000000123456)},
		"anonymous, a microsecond later":           {pos: pos("", true), fetch: gtidEvent("", 1700000000123457), wantCode: CodePositionEventMismatch},
		"compressed (no rows offset), same commit": {pos: pos("", false), fetch: gtidEvent("", 1700000000123456)},
		"compressed, another commit time":          {pos: pos("", false), fetch: gtidEvent("", 1700000000999999), wantCode: CodePositionEventMismatch},
		"GTID: same number, another commit time":   {pos: pos("u:6", true), fetch: gtidEvent("u:6", 1700000000555555), wantCode: CodePositionEventMismatch},
		"GTID: another number":                     {pos: pos("u:6", true), fetch: gtidEvent("u:7", 1700000000123456), wantCode: CodePositionEventMismatch},
		"GTID: the same":                           {pos: pos("u:6", true), fetch: gtidEvent("u:6", 1700000000123456)},
		"not a GTID event at that offset":          {pos: pos("", true), fetch: notGTID, wantCode: CodePositionEventMismatch},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			err := verifyPositionAnchor(context.Background(), tc.fetch, tc.pos)
			if tc.wantCode == "" {
				is.NoErr(err)
				return
			}
			var coded *Error
			is.True(errors.As(err, &coded))
			is.Equal(coded.Code, tc.wantCode)
		})
	}
}
