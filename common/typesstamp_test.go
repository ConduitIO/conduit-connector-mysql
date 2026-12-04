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

package common

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/matryer/is"
)

// Unstamped positions (version 0 and 1 CDC positions, version 2 and 3 snapshot
// positions) read as legacy; version 4 carries all three fields; a reader that
// meets an extra setting still reads the stamp.
func TestPosition_StampRoundTrip(t *testing.T) {
	is := is.New(t)

	for name, raw := range map[string]string{
		"v0 cdc":      `{"cdc_position":{"name":"binlog.000001","pos":4}}`,
		"v1 cdc":      `{"version":1,"cdc_position":{"name":"binlog.000001","pos":4}}`,
		"v2 snapshot": `{"version":2,"snapshot_position":{"snapshots":{}}}`,
		"v3 snapshot": `{"version":3,"snapshot_position":{"snapshots":{}}}`,
	} {
		p, err := ParseSDKPosition([]byte(raw))
		is.NoErr(err)
		is.True(p.Types == nil) // legacy
		_ = name
	}

	stamp := &TypesStamp{Mode: TypesModeStrict, Decimal: TypesDecimalString, BigintUnsigned: TypesBigintString}
	cdc := CdcPosition{ReplicationEventPosition: ReplicationEventPosition{Name: "binlog.000001", Pos: 4}}.ToSDKPositionStamped(stamp)
	p, err := ParseSDKPosition(cdc)
	is.NoErr(err)
	is.Equal(p.Version, StrictPositionVersion)
	is.Equal(*p.Types, *stamp)
	is.Equal(p.Types.Name(), "strict/string/string")

	snap, err := SnapshotPosition{Snapshots: SnapshotPositions{}}.ToSDKPositionStamped(stamp)
	is.NoErr(err)
	p, err = ParseSDKPosition(snap)
	is.NoErr(err)
	is.Equal(p.Version, StrictPositionVersion)
	is.Equal(*p.Types, *stamp)

	// Legacy writes what it always wrote.
	legacyCDC := CdcPosition{ReplicationEventPosition: ReplicationEventPosition{Name: "binlog.000001", Pos: 4}}.ToSDKPosition()
	p, err = ParseSDKPosition(legacyCDC)
	is.NoErr(err)
	is.Equal(p.Version, CDCPositionVersion)
	is.True(p.Types == nil)

	// A build that knows one more setting writes it; this reader still reads the stamp.
	extra := strings.Replace(string(cdc), `"bigint_unsigned":"string"`, `"bigint_unsigned":"string","some_future_setting":"x"`, 1)
	p, err = ParseSDKPosition([]byte(extra))
	is.NoErr(err)
	is.Equal(p.Types.Name(), "strict/string/string")
}

// A stamp with a value this build does not know, or the strict envelope without a
// stamp, is refused, never read as legacy.
func TestPosition_StampRefusals(t *testing.T) {
	is := is.New(t)
	for name, raw := range map[string]string{
		"unknown mode":     `{"version":4,"types":{"mode":"lenient","decimal":"string","bigint_unsigned":"long"},"cdc_position":{"name":"b.000001","pos":4}}`,
		"unknown decimal":  `{"version":4,"types":{"mode":"strict","decimal":"decimal","bigint_unsigned":"long"},"cdc_position":{"name":"b.000001","pos":4}}`,
		"unknown unsigned": `{"version":4,"types":{"mode":"strict","decimal":"string","bigint_unsigned":"decimal"},"cdc_position":{"name":"b.000001","pos":4}}`,
		"v4 without stamp": `{"version":4,"cdc_position":{"name":"b.000001","pos":4}}`,
	} {
		_, err := ParseSDKPosition([]byte(raw))
		is.True(err != nil)
		_ = name
	}
}

// The downgrade: the last release reads up to version 3, so a strict position is
// refused by it (ErrPositionVersionUnsupported), and a legacy position stays
// readable.
func TestPosition_StrictRefusedByTheLastRelease(t *testing.T) {
	is := is.New(t)
	const lastReleaseMax = 3
	stamp := &TypesStamp{Mode: TypesModeStrict, Decimal: TypesDecimalString, BigintUnsigned: TypesBigintLong}

	var env struct {
		Version int `json:"version"`
	}
	is.NoErr(json.Unmarshal(CdcPosition{}.ToSDKPositionStamped(stamp), &env))
	is.True(env.Version > lastReleaseMax)
	snap, err := SnapshotPosition{Snapshots: SnapshotPositions{}}.ToSDKPositionStamped(stamp)
	is.NoErr(err)
	is.NoErr(json.Unmarshal(snap, &env))
	is.True(env.Version > lastReleaseMax)

	is.NoErr(json.Unmarshal(CdcPosition{}.ToSDKPosition(), &env))
	is.True(env.Version <= lastReleaseMax)
	snapLegacy, err := SnapshotPosition{Snapshots: SnapshotPositions{}}.ToSDKPosition()
	is.NoErr(err)
	is.NoErr(json.Unmarshal(snapLegacy, &env))
	is.True(env.Version <= lastReleaseMax)

	// This build refuses a version above its own with the sentinel.
	_, err = ParseSDKPosition([]byte(`{"version":5,"types":{"mode":"strict","decimal":"string","bigint_unsigned":"long"}}`))
	is.True(errors.Is(err, ErrPositionVersionUnsupported))
}

func FuzzParseTypesStampName(f *testing.F) {
	for _, s := range []string{"legacy", "strict/string/long", "strict/double/string", "", "strict//", "a/b/c/d", "strict/decimal/long"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, name string) {
		stamp, err := ParseTypesStampName(name)
		if err != nil {
			return
		}
		// A name that parses names itself back.
		if stamp.Name() != name {
			t.Fatalf("%q parsed to a stamp named %q", name, stamp.Name())
		}
	})
}

func FuzzParseSDKPositionStamp(f *testing.F) {
	f.Add([]byte(`{"version":4,"types":{"mode":"strict","decimal":"string","bigint_unsigned":"long"},"cdc_position":{"name":"b.000001","pos":4}}`))
	f.Add([]byte(`{"version":1,"cdc_position":{"name":"b.000001","pos":4}}`))
	f.Add([]byte(`{"version":4,"types":null}`))
	f.Fuzz(func(t *testing.T, raw []byte) {
		p, err := ParseSDKPosition(raw)
		if err != nil {
			return
		}
		// A position that parses has a stamp this build knows, or none.
		if p.Types != nil {
			if verr := p.Types.Validate(); verr != nil {
				t.Fatalf("parsed a stamp that does not validate: %v", verr)
			}
		}
		if p.Version >= StrictPositionVersion && p.Types == nil {
			t.Fatal("parsed the strict envelope without a stamp")
		}
	})
}

// A strict position carries the type stamp, the server it was read from, the GTID
// set and the event anchor in one v4 envelope, in the CDC position and in a
// snapshot's start position, and they all come back.
func TestPosition_StampAndAnchorCoexist(t *testing.T) {
	is := is.New(t)
	stamp := &TypesStamp{Mode: TypesModeStrict, Decimal: TypesDecimalString, BigintUnsigned: TypesBigintString}
	anchor := &EventAnchor{Start: 500, Timestamp: 1700000000, EventType: 30, ServerID: 1, GTIDStart: 400, GTIDCommitUs: 1700000000123456}
	cdc := CdcPosition{
		ReplicationEventPosition: ReplicationEventPosition{Name: "binlog.000007", Pos: 600},
		ServerUUID:               "11111111-2222-3333-4444-555555555555",
		GTIDSet:                  "11111111-2222-3333-4444-555555555555:42",
		Anchor:                   anchor,
	}

	raw := cdc.ToSDKPositionStamped(stamp)
	p, err := ParseSDKPosition(raw)
	is.NoErr(err)
	is.Equal(p.Version, StrictPositionVersion)
	is.Equal(*p.Types, *stamp)
	is.Equal(p.CdcPosition.ServerUUID, cdc.ServerUUID)
	is.Equal(p.CdcPosition.GTIDSet, cdc.GTIDSet)
	is.Equal(*p.CdcPosition.Anchor, *anchor)

	start := cdc
	start.Anchor = &EventAnchor{File: true, Start: 4, Timestamp: 1700000000, EventType: 15, ServerID: 1}
	snap, err := SnapshotPosition{Snapshots: SnapshotPositions{}, CDCStart: &start}.ToSDKPositionStamped(stamp)
	is.NoErr(err)
	p, err = ParseSDKPosition(snap)
	is.NoErr(err)
	is.Equal(p.Version, StrictPositionVersion)
	is.Equal(*p.Types, *stamp)
	is.Equal(*p.SnapshotPosition.CDCStart.Anchor, *start.Anchor)
	is.Equal(p.SnapshotPosition.CDCStart.ServerUUID, cdc.ServerUUID)

	// Legacy mode: the same fields in the envelope the previous release writes.
	legacy := cdc.ToSDKPosition()
	p, err = ParseSDKPosition(legacy)
	is.NoErr(err)
	is.Equal(p.Version, CDCPositionVersion)
	is.True(p.Types == nil)
	is.Equal(*p.CdcPosition.Anchor, *anchor)
}
