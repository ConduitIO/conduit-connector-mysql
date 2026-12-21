// Copyright © 2024 Meroxa, Inc.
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
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/go-mysql-org/go-mysql/mysql"
)

type PositionType string

const (
	PositionTypeSnapshot PositionType = "snapshot"
	PositionTypeCDC      PositionType = "cdc"
)

const (
	// CDCPositionVersion is stamped on cdc_position envelopes.
	CDCPositionVersion = 1

	// SnapshotPositionVersion is stamped on snapshot_position envelopes. It is 2
	// because per-table keys are written type-exactly (see keyvalue.go), a form
	// version 1 readers cannot interpret: they refuse the position (see
	// ErrPositionVersionUnsupported) instead of seeking on a misread key. CDC
	// positions are unaffected, so a downgrade is refused only while a snapshot
	// is in progress. It is 3 because the key of an ENUM, SET or BIT column is
	// written as its number, not its label or bytes (see snapshot_ordinal.go in
	// the connector package): a version 2 reader would compare that number with
	// the column as text and skip rows.
	SnapshotPositionVersion = 3

	// StrictPositionVersion is stamped on every snapshot and CDC position written
	// under types.mode=strict, which also carries the "types" stamp. The design
	// (ConduitIO/conduit docs/design-documents/20261012-mysql-type-semantics.md)
	// numbered it 3, before mysql#263 took 3 for the number form of ENUM, SET and
	// BIT keys; the envelope history is therefore:
	//
	//	1  CDC positions (legacy mode keeps writing it)
	//	2  snapshot keys written type-exactly (mysql#206)
	//	3  ENUM/SET/BIT keys written as their number, with column_type (mysql#263);
	//	   legacy-mode snapshot positions
	//	4  the type stamp (strict mode, snapshot and CDC)
	//
	// A build that reads up to N refuses a position of a higher version with
	// ErrPositionVersionUnsupported; strict is the one-way door.
	StrictPositionVersion = 4

	// CurrentPositionVersion is the highest envelope version this build reads.
	// Bump it whenever a position-format change is not safely readable by the
	// previous reader. Absent/0 on read means a legacy pre-version position
	// (treat as readable, see ParseSDKPosition).
	CurrentPositionVersion = StrictPositionVersion
)

// ErrPositionVersionUnsupported is returned by ParseSDKPosition when a persisted
// position's envelope version is higher than the highest version this connector
// build knows how to read. This makes a downgrade (running an older connector
// build against a position written by a newer one) a loud, actionable failure
// instead of a silent mis-read. See docs/design-documents/20260724-snapshot-cdc-position-handoff.md.
var ErrPositionVersionUnsupported = errors.New("position version unsupported")

type Position struct {
	// Version is the position-envelope format version. 0/absent means a legacy
	// position written before this field existed; it is treated as readable. A
	// version greater than CurrentPositionVersion is refused by ParseSDKPosition
	// (see ErrPositionVersionUnsupported) rather than silently parsed, so that a
	// future downgrade is detectable.
	Version          int               `json:"version,omitempty"`
	SnapshotPosition *SnapshotPosition `json:"snapshot_position,omitempty"`
	CdcPosition      *CdcPosition      `json:"cdc_position,omitempty"`

	// Types is the type configuration the position was written under. It is
	// present on every position written in strict mode (envelope version 4) and
	// absent on positions of legacy mode and of every build before it, which are
	// therefore read as legacy. Additive: a reader that does not know the field
	// refuses version 4 first.
	Types *TypesStamp `json:"types,omitempty"`
}

type SnapshotPosition struct {
	Snapshots SnapshotPositions `json:"snapshots,omitempty"`

	// CDCStart is the server-wide binlog position (P0) captured under the read
	// lock at snapshot start. It is stamped on every snapshot record so that a
	// mid-snapshot restart resumes CDC from P0 rather than a fresh master
	// position, closing the (P0, P1] data-loss window described in
	// docs/design-documents/20260724-snapshot-cdc-position-handoff.md. It is nil
	// for positions written before this field existed and for steady-state CDC
	// positions.
	CDCStart *CdcPosition `json:"cdc_start,omitempty"`
}

// ToSDKPosition marshals the position. It fails, rather than writing a lossy
// position, when a table's last-read key has a Go type that cannot be encoded
// type-exactly (see keyvalue.go).
func (p SnapshotPosition) ToSDKPosition() (opencdc.Position, error) {
	return p.ToSDKPositionStamped(nil)
}

// ToSDKPositionStamped marshals the position under a type stamp: version 4 with
// the stamp for strict mode, or, for a nil stamp (legacy mode), the envelope this
// build always wrote (version 3).
func (p SnapshotPosition) ToSDKPositionStamped(stamp *TypesStamp) (opencdc.Position, error) {
	version := SnapshotPositionVersion
	if stamp != nil {
		version = StrictPositionVersion
	}
	v, err := json.Marshal(Position{Version: version, SnapshotPosition: &p, Types: stamp})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal snapshot position: %w", err)
	}
	return v, nil
}

// Clone deep-copies the position, including CDCStart. This is load-bearing: the
// resumed snapshot's lastPosition is derived from Clone() (see
// newSnapshotIterator, setupWorkers), and every record it emits carries
// lastPosition's CDCStart. If Clone dropped CDCStart, records emitted during a
// *resumed* snapshot would carry no cdc_start, and a second mid-snapshot crash
// would reintroduce the original data-loss bug (Invariant 3).
func (p SnapshotPosition) Clone() SnapshotPosition {
	var newPosition SnapshotPosition
	newPosition.Snapshots = make(SnapshotPositions)
	maps.Copy(newPosition.Snapshots, p.Snapshots)

	if p.CDCStart != nil {
		cdcStart := *p.CDCStart
		if p.CDCStart.PrevPosition != nil {
			prev := *p.CDCStart.PrevPosition
			cdcStart.PrevPosition = &prev
		}
		if p.CDCStart.ReplayFrom != nil {
			replay := *p.CDCStart.ReplayFrom
			cdcStart.ReplayFrom = &replay
		}
		if p.CDCStart.Compressed != nil {
			compressed := *p.CDCStart.Compressed
			cdcStart.Compressed = &compressed
		}
		newPosition.CDCStart = &cdcStart
	}

	return newPosition
}

// ParseSDKPosition is the single parse chokepoint for positions read back from
// Conduit. It enforces the Version envelope gate: a position written by a future,
// higher-versioned connector build is refused rather than silently parsed, since
// this build cannot know whether doing so is safe. See ErrPositionVersionUnsupported.
func ParseSDKPosition(p opencdc.Position) (Position, error) {
	var pos Position
	if err := json.Unmarshal(p, &pos); err != nil {
		return pos, fmt.Errorf("failed to parse position: %w", err)
	}

	if pos.Version > CurrentPositionVersion {
		return pos, fmt.Errorf(
			"%w: position was written with version %d, this connector build supports up to version %d; "+
				"upgrade the connector to read this position, or clear the connector's position to start a fresh snapshot",
			ErrPositionVersionUnsupported, pos.Version, CurrentPositionVersion,
		)
	}

	// A row index below -1, or -1 on anything but the delete of a key change
	// (CdcPosition.KeyChangeDelete), is no position this connector writes: a
	// restart from it would skip a negative number of rows.
	for _, cdc := range []*CdcPosition{pos.CdcPosition, snapshotCDCStart(pos.SnapshotPosition)} {
		if cdc != nil && (cdc.Index < -1 || (cdc.Index == -1 && !cdc.KeyChangeDelete)) {
			return pos, fmt.Errorf("invalid position: row index %d (key_change_delete %v)", cdc.Index, cdc.KeyChangeDelete)
		}
	}

	// A strict position carries its stamp, and only a strict position does. A
	// stamp with a value this build does not know, or version 4 without a stamp,
	// is refused rather than read as legacy.
	if pos.Types != nil {
		if err := pos.Types.Validate(); err != nil {
			return pos, fmt.Errorf("invalid position: %w", err)
		}
	} else if pos.Version >= StrictPositionVersion {
		return pos, fmt.Errorf("invalid position: version %d is the strict envelope but it carries no type stamp", pos.Version)
	}

	return pos, nil
}

func snapshotCDCStart(p *SnapshotPosition) *CdcPosition {
	if p == nil {
		return nil
	}
	return p.CDCStart
}

// SnapshotPositions represents the current snapshot status of every table
// that has been snapshotted.
type SnapshotPositions map[string]TablePosition

type TablePosition struct {
	SingleKey   *TablePositionSingleKey
	MultipleKey *TablePositionMultipleKey
}

type TablePositionSingleKey struct {
	LastRead    any `json:"last_read"`
	SnapshotEnd any `json:"snapshot_end"`

	// KeyType is the MySQL type of the key column when the position was
	// written, lowercase and without "unsigned" (for example "varchar",
	// "decimal"). It lets a resume tell that the column has since been retyped
	// to a type with a different ordering, which the key value alone cannot show
	// (the bytes "10" are both a VARCHAR and a DECIMAL key). Empty in positions
	// written without it; additive, ignored by readers that do not know it.
	KeyType string `json:"key_type,omitempty"`

	// ColumnType is the column definition (information_schema COLUMN_TYPE, for
	// example "enum('a','b')") of an ENUM, SET or BIT key, which is saved as a
	// number. The number of an ENUM label or SET member is its place in that
	// definition, so a changed definition gives the saved number another meaning;
	// a resume refuses when it differs (mysql.snapshot.key_definition_changed).
	// Empty for every other key type.
	ColumnType string `json:"column_type,omitempty"`
}

type TablePositionMultipleKey []TablePositionMultipleKeyItem

type TablePositionMultipleKeyItem struct {
	KeyName     string `json:"key_name"`
	LastRead    any    `json:"last_read"`
	SnapshotEnd any    `json:"snapshot_end"`

	// KeyType: see TablePositionSingleKey.KeyType.
	KeyType string `json:"key_type,omitempty"`

	// ColumnType: see TablePositionSingleKey.ColumnType.
	ColumnType string `json:"column_type,omitempty"`
}

type ReplicationEventPosition struct {
	// Name represents the mysql binlog filename.
	Name string `json:"name"`
	Pos  uint32 `json:"pos"`
}

type CdcPosition struct {
	ReplicationEventPosition

	// Index represents the row index in the mysql replication event: a restart
	// skips the rows of the event up to and including Index. It is -1 on the
	// delete of a key change of the event's first row; see KeyChangeDelete.
	Index int `json:"idx,omitempty"`

	// KeyChangeDelete marks the position of the delete record that an update
	// which changed the row's key is split into (#282): a delete of the old key,
	// then a create of the new one. The two records come from one row of the
	// event, row Index+1, and the delete's position says what is true when only
	// it was delivered: the rows up to Index are, row Index+1 is not. The
	// create's position is row Index+1's own (Index one higher, no mark).
	//
	// The mark makes the delete's position distinct from the record before it
	// (the engine refuses two records with one position) and orders it between
	// them. A restart from it skips the rows up to Index, then drops the delete
	// of row Index+1, which was delivered, and delivers the create.
	//
	// Additive, like TableCoverage: the position version is not bumped. A build
	// that does not know the field reads the position as "rows up to Index
	// delivered", which is true, and delivers row Index+1 again from its start:
	// the delete a second time, then the create. Nothing is skipped (invariant 3).
	KeyChangeDelete bool `json:"key_change_delete,omitempty"`

	// PrevPosition represents position of the mysql replication
	// event just before the current one.
	PrevPosition *ReplicationEventPosition `json:"prev,omitempty"`

	// ReplayFrom is where a restart starts reading the binlog: the position
	// canal had last synced when the event was handled (after the previous
	// transaction's commit, after a BEGIN, or a rotation), so the Table_map
	// events of the event's statement are read again and the event can be
	// decoded. A restart skips every event before ReplicationEventPosition and
	// the rows of that event up to Index. nil in positions written before this
	// field existed; see the cdc iterator for how those resume. Additive:
	// older builds ignore it and resume from PrevPosition as before.
	ReplayFrom *ReplicationEventPosition `json:"replay_from,omitempty"`

	// Compressed locates an event inside a compressed transaction
	// (binlog_transaction_compression=ON). The events of such a transaction
	// carry no offset of their own (ReplicationEventPosition.Pos is 0), so
	// the event is named by its place after ReplayFrom instead, which is then
	// the start of the compressed transaction. nil for events with an offset
	// and in positions written before this field existed; see the cdc
	// iterator for how those resume. Additive: older builds ignore it.
	Compressed *CompressedEventRef `json:"compressed,omitempty"`

	// TableCoverage records which tables' existing rows the pipeline has
	// covered; see TableCoverage. nil means a position written before this field
	// existed. Additive: the position version is intentionally not bumped, so
	// older builds ignore the field and drop it on their next write. See
	// docs/design-documents/20261012-cdc-snapshotted-tables.md.
	TableCoverage *TableCoverage `json:"table_coverage,omitempty"`

	// ServerUUID is @@server_uuid of the server the position was read from. A
	// binlog file name and offset mean something only on the server that wrote
	// them, so a restart against another server (a promoted replica, a restore,
	// a different host behind the same name) is refused instead of resuming at
	// an unrelated point (invariant 3). Empty means a position written before
	// this field existed, or against a server with no @@server_uuid (MariaDB);
	// such a position resumes only with cdc.allowUnverifiedServer. Additive,
	// like TableCoverage: the position version is not bumped, older builds
	// ignore the field and drop it on their next write. See
	// docs/design-documents/20261204-cdc-position-server-identity.md.
	ServerUUID string `json:"server_uuid,omitempty"`

	// GTIDSet is a GTID set the server had executed when the position was read:
	// the GTID of the event's transaction on a CDC record, @@gtid_executed for the
	// position a snapshot starts CDC from. Empty when the server runs without
	// GTIDs. A restart refuses the position unless GTID_SUBSET(GTIDSet,
	// @@gtid_executed) holds (mysql.cdc.position_not_in_server_history), which
	// catches a server restored from a backup older than the position: it keeps
	// its @@server_uuid and its binlog file names, so neither tells it apart.
	// Additive; see ServerUUID.
	GTIDSet string `json:"gtid_set,omitempty"`

	// Anchor names the binlog event the position points at, so a restart can read
	// that event at the saved file and offset and refuse when it is not the same
	// event. A binlog file name, an offset and a server_uuid say nothing about the
	// content of the file: a server restored from a backup older than the position
	// keeps all three. nil in positions written before this field existed, and in a
	// snapshot's start position (which points at the end of the log, not at an
	// event). Additive; see ServerUUID.
	Anchor *EventAnchor `json:"anchor,omitempty"`
}

// EventAnchor identifies the rows event a CDC position ends at, and, with
// gtid_mode=ON, the GTID event of its transaction.
type EventAnchor struct {
	// Start is the offset the rows event starts at; the position's Pos is where
	// it ends. 0 for an event inside a compressed transaction, which has no
	// offset.
	Start uint32 `json:"start,omitempty"`
	// Timestamp, EventType and ServerID are from the event's header. The timestamp
	// is what tells two histories apart that have events of the same size at the
	// same offsets: a restored server writes the same offsets later in time.
	Timestamp uint32 `json:"ts,omitempty"`
	EventType uint8  `json:"type,omitempty"`
	ServerID  uint32 `json:"server_id,omitempty"`
	// GTIDStart is the offset the transaction's GTID event starts at (gtid_mode=ON,
	// same file); the position's GTIDSet names the GTID it must hold.
	GTIDStart uint32 `json:"gtid_start,omitempty"`
	// GTIDCommitUs is the immediate commit timestamp of that GTID event, in
	// microseconds. MySQL writes a GTID event before every transaction, an
	// anonymous one when gtid_mode=OFF, and it carries this timestamp either way,
	// so it tells two histories apart down to the microsecond and anchors an event
	// inside a compressed transaction, which has no offset of its own. 0 when the
	// server does not write it.
	GTIDCommitUs uint64 `json:"gtid_commit_us,omitempty"`
	// File marks the anchor of a snapshot's start position: the position points at
	// the beginning of a binlog file the snapshot created (FLUSH BINARY LOGS), and
	// the anchor is that file's format description event (Start 4, its timestamp
	// and server_id), the file's identity. The position's Pos is not the end of
	// that event.
	File bool `json:"file,omitempty"`
}

// Anchored reports whether the anchor can be checked: it names an event offset.
func (a *EventAnchor) Anchored() bool {
	return a != nil && (a.File || a.Start != 0 || a.GTIDStart != 0)
}

// CompressedEventRef names a rows event inside a compressed transaction by
// counting from CdcPosition.ReplayFrom.
type CompressedEventRef struct {
	// Ordinal is the event's 1-based number among the rows events without an
	// offset that the connector received after ReplayFrom. Only events of
	// captured tables reach the connector, so the count depends on the table
	// set; see Tables.
	Ordinal int `json:"ordinal"`
	// Tables fingerprints the captured table set Ordinal was counted under. A
	// restart with another set cannot trust Ordinal and delivers the whole
	// transaction again.
	Tables string `json:"tables"`
}

// Compare orders two binlog positions the way the server writes them: by
// file, then by offset within the file.
//
// Files are ordered by base name, then by the number after the last ".",
// compared as a number. MySQL and MariaDB pad that number to at least six
// digits and keep counting past 999999 up to 2^31-1 (find_uniq_filename,
// "%06lu", MAX_LOG_UNIQUE_FN_EXT; mysql-server sql/binlog.cc, MariaDB
// sql/log.cc), so "mysql-bin.1000000" follows "mysql-bin.999999" although it
// sorts before it as text. Comparing names as text skipped records on a
// resume across that rotation (#238).
//
// Invariant 3: this ordering decides which re-read events a restart drops as
// already delivered (cdcEventHandler.onRows, passedTarget), so it must match
// the server's order.
//
// Names without a numeric suffix, which the server does not write, sort
// before every name with one, and in text order among themselves. That keeps
// the order total and transitive over any mix of names a stored position
// can hold. go-mysql's CompareBinlogFileName is not used because it panics
// on such a name, and a position is read from storage.
func (p ReplicationEventPosition) Compare(o ReplicationEventPosition) int {
	if c := compareBinlogFileNames(p.Name, o.Name); c != 0 {
		return c
	}
	return cmp.Compare(p.Pos, o.Pos)
}

// compareBinlogFileNames orders binlog file names: names without a numeric
// suffix first, in text order; then names with one, by base name, then by
// sequence number, then as text (the same number with other padding). Each
// step compares a key every name has, so the order is a lexicographic order
// on (has suffix, base, number, text) and therefore transitive.
func compareBinlogFileNames(a, b string) int {
	if a == b {
		return 0
	}
	aBase, aSeq, aOK := splitBinlogFileName(a)
	bBase, bSeq, bOK := splitBinlogFileName(b)
	switch {
	case !aOK && !bOK:
		return strings.Compare(a, b)
	case !aOK:
		return -1
	case !bOK:
		return 1
	}
	return cmp.Or(
		strings.Compare(aBase, bBase),
		cmp.Compare(aSeq, bSeq),
		strings.Compare(a, b),
	)
}

// splitBinlogFileName splits "base.000123" into "base" and 123. ok is false
// when the name has no all-digit suffix after its last ".".
func splitBinlogFileName(name string) (base string, seq uint64, ok bool) {
	i := strings.LastIndexByte(name, '.')
	if i < 0 || i == len(name)-1 {
		return "", 0, false
	}
	seq, err := strconv.ParseUint(name[i+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return name[:i], seq, true
}

func (p ReplicationEventPosition) ToMysqlPos() mysql.Position {
	return mysql.Position{
		Name: p.Name,
		Pos:  p.Pos,
	}
}

func (p CdcPosition) ToSDKPosition() opencdc.Position {
	return p.ToSDKPositionStamped(nil)
}

// ToSDKPositionStamped is like SnapshotPosition.ToSDKPositionStamped: version 4
// with the stamp in strict mode, version 1 for a nil stamp (legacy mode).
func (p CdcPosition) ToSDKPositionStamped(stamp *TypesStamp) opencdc.Position {
	version := CDCPositionVersion
	if stamp != nil {
		version = StrictPositionVersion
	}
	v, err := json.Marshal(Position{Version: version, CdcPosition: &p, Types: stamp})
	if err != nil {
		// This should never happen, all Position structs should be valid.
		panic(err)
	}
	return v
}
