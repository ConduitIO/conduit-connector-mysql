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
