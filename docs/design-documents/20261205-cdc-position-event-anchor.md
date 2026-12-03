# CDC position names the event it points at

## Summary

A CDC position is a binlog file name and an offset. #262 added the server it was read from (`server_uuid`) and, with
GTIDs, the executed set. None of those says what the file holds at the offset. A server restored from a backup older
than the position keeps its UUID and its file names, and once its file has grown past the saved offset with
different writes the offset can land on an event boundary of different content: the resume then drops every event
between the real divergence point and the saved offset as already delivered, with no error (#266). With
`gtid_mode=ON` the executed-set check closes the restore only until the saved GTID number is executed again.

Every CDC position now carries an **anchor**: the start offset, timestamp, type and `server_id` of the rows event it
ends at and, with GTIDs, the start offset of the transaction's GTID event. `Open` reads that event from the server at
the saved file and offset with a one-event binlog dump and refuses with `mysql.cdc.position_event_mismatch` unless it
is the same event. This is the fail-closed interim for the same-UUID restore with and without GTIDs.

## Context

Verified on MySQL 8.0.39 (`TestSource_Open_RefusesPositionAfterBackupRestore`, one server without GTIDs and one with
`gtid_mode=ON`): the restore is modelled the way it looks in the binlog, the same statements from an empty state up
to the backup point, then different rows of the same size a second later. The UUID and the file name are the same and
the saved offset is a boundary in the new history. At `main` and at #262's head the source opens with no error and
skips the new history's events; with `gtid_mode=ON` the same GNOs have been executed again, so `GTID_SUBSET` passes.
What the server refuses by itself (checked in the review of #262): an offset that is not an event boundary, a missing
file, an offset past the end (`ERROR 1236`).

## Decision

- `CdcPosition.Anchor` (`anchor`, additive): `start`, `ts`, `type`, `server_id` of the rows event; `gtid_start` and
  `gtid_commit_us` of the transaction's GTID event; `file` for a snapshot's start position. Taken from the event headers the handler already sees. The timestamp is what separates two
  histories that have events of the same size at the same offsets: the restored server writes them later.
- `verifyPositionAnchor` reads the event at `anchor.start` (and the GTID event at `anchor.gtid_start`) with a raw
  one-event dump on its own connection, dialled the way every connection of the connector is (host dialer included),
  skipping the artificial events a dump opens with. It refuses unless the end offset, type, timestamp and `server_id`
  match, and the GTID in the GTID event equals the position's. A purged file keeps its own error. A failed read is a
  failure to open, never a pass. The check runs on every `Open`, and since a dropped stream stops the source (#262)
  every reconnect is an `Open`.
- **The transaction's GTID event is always the second anchor, anonymous or not.** MySQL writes a GTID event before every
  transaction, an anonymous one with `gtid_mode=OFF`, and it carries the immediate commit timestamp in microseconds
  (confirmed on 8.0.39 in the review). `OnGTID` records its start offset and commit time; `Open` reads that event and
  compares both, and the GTID when there is one. This anchors an event inside a compressed transaction, which has no
  offset of its own, and shrinks "the same second" to "the same microsecond".
- **A snapshot's start position (P0) is anchored to the binlog file it is in.** At a fresh snapshot start the server is
  told to begin a new binlog file (`FLUSH NO_WRITE_TO_BINLOG BINARY LOGS`: not replicated, and it needs the RELOAD
  privilege the table lock already needs), P0 is read after it, and the anchor is that file's first event (the format
  description: creation time, `server_id`; `file: true`). The file was created at the snapshot's start, after any backup a
  restore could come from, so a restored server that reaches the same file name creates it later and `Open` refuses. The
  cost is one extra binlog file per fresh snapshot.
- A CDC or start position without an anchor that can be checked (written before this change) is refused with
  `mysql.cdc.position_unanchored` unless `cdc.allowUnverifiedServer` is set: one explicit opt-in per pipeline, the same as
  for a position that names no server. Positions written from then on are anchored, compressed transactions and snapshot
  starts included, so the opt-in is no longer permanent for anyone.

## Alternatives

1. **A CRC32 of the event.** go-mysql does not hand the checksum to the canal handler, and `binlog_checksum=NONE` would
   leave nothing. The header fields are available on both paths and the timestamp does the discriminating.
2. **`SHOW BINLOG EVENTS ... LIMIT 1`.** Gives the type, `server_id`, end offset and, for a GTID event, the GTID, but not
   the timestamp, and two histories with fixed-size inserts agree on all the rest. The dump gives the header.
3. **Refuse every topology without GTIDs.** Closes it, and stops every pipeline that has none. The opt-in already
   exists for the positions that cannot be checked; the anchor makes everything else checkable.

## Failure modes

| Event | Result |
| --- | --- |
| Restore under the same UUID, file grown past the offset, same sizes, `gtid_mode=OFF` | `mysql.cdc.position_event_mismatch`. `TestSource_Open_RefusesPositionAfterBackupRestore/gtid_mode=OFF` |
| The same with `gtid_mode=ON` and the saved GNO executed again | the same code. `.../gtid_mode=ON` |
| The same, rows events with the same header (same second, size, type, `server_id`), `gtid_mode` off or on, compressed or not | `mysql.cdc.position_event_mismatch` by the GTID event's commit time. `TestSource_Open_RefusesPositionAfterRestoreSameSecond` (four variants) |
| Restore between a snapshot's start and a restart in the middle of it (the binlog reaches the same file name later) | the same code, by the file anchor. `TestSource_Open_RefusesMidSnapshotPositionAfterRestore` (both GTID modes) |
| Position from #262 or before (no anchor), a snapshot's start included | `mysql.cdc.position_unanchored` unless `cdc.allowUnverifiedServer`. `TestRequireAnchor` |
| The one-event connection | goes through the host dialer: `TestHostDialer_EventFetcherUsesDialer`, `TestHostDialer_OpenWithAnchoredPosition` |
| The event at the saved offset is the saved one | resumes. `TestSource_Open_AnchoredPositionResumes` |
| Not a boundary, other size, type, server_id, timestamp | the code. `TestVerifyPositionAnchor` |
| The file was purged | `ErrCDCStartPositionUnavailable`, as before |
| The server cannot be reached for the check | `Open` fails; never a pass |
| Downgrade | the previous build ignores `anchor` and drops it on its next write. The check is lost, nothing else changes |

## Not covered

- **The same microsecond.** A restored server that writes the same offsets with the same header, and commits the
  transaction in the same microsecond as the saved one. Not reachable by a restore (which takes much longer than a
  microsecond), and not failable closed: it is the resolution of the commit time.
- **MySQL before 8.0.1 is refused** (`mysql.server.version_unsupported`, no opt-in; DeVaris, 2026-12-03): it does not write
  the commit timestamp, and the weaker check it would leave is not offered. 5.7 is end of life.
- **A file the restore carried whole.** The restored data directory contains the file P0 was created in, with the same
  creation time, and it grows past P0 with different writes. P0's file was created at the snapshot's start, after the
  backup the restore comes from, so a backup cannot contain it; a restore from a backup taken after P0 is not older than P0.
- **A restore between the snapshot's start and the first record**: the anchor is taken before any record is emitted, so
  there is no position to restart from.
- **MariaDB** has no `@@server_uuid` and the anchor's GTID format is MySQL's: it is refused at every `Open`
  (`mysql.server.identity_unavailable`) unless `cdc.allowUnverifiedServer` is set, and with the opt-in a restore can skip
  events silently. The native check is ConduitIO/conduit-connector-mysql#269.
