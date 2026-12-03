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

- `CdcPosition.Anchor` (`anchor`, additive): `start`, `ts`, `type`, `server_id` of the rows event, `gtid_start` of the
  transaction's GTID event. Taken from the event headers the handler already sees. The timestamp is what separates two
  histories that have events of the same size at the same offsets: the restored server writes them later.
- `verifyPositionAnchor` reads the event at `anchor.start` (and the GTID event at `anchor.gtid_start`) with a raw
  one-event dump on its own connection, dialled the way every connection of the connector is (host dialer included),
  skipping the artificial events a dump opens with. It refuses unless the end offset, type, timestamp and `server_id`
  match, and the GTID in the GTID event equals the position's. A purged file keeps its own error. A failed read is a
  failure to open, never a pass. The check runs on every `Open`, and since a dropped stream stops the source (#262)
  every reconnect is an `Open`.
- A CDC position without an anchor that can be checked is refused with `mysql.cdc.position_unanchored` unless
  `cdc.allowUnverifiedServer` is set: positions written before this change (one explicit opt-in per pipeline, the same
  one as for a position that names no server), and events inside a compressed transaction on a server without GTIDs
  (no offset to name: such a pipeline keeps the setting). With GTIDs such an event is anchored by its GTID event.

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
| Position from #262 or before (no anchor) | `mysql.cdc.position_unanchored` unless `cdc.allowUnverifiedServer`. `TestRequireAnchor` |
| The event at the saved offset is the saved one | resumes. `TestSource_Open_AnchoredPositionResumes` |
| Not a boundary, other size, type, server_id, timestamp | the code. `TestVerifyPositionAnchor` |
| The file was purged | `ErrCDCStartPositionUnavailable`, as before |
| The server cannot be reached for the check | `Open` fails; never a pass |
| Downgrade | the previous build ignores `anchor` and drops it on its next write. The check is lost, nothing else changes |

## Not covered

- **A mid-snapshot position** (a snapshot's start position, `snapshot_position.cdc_start`) points at the end of the log,
  not at an event, so it has no anchor. It keeps #262's checks (server UUID, the executed GTID set at that point).
  Closing it needs the last event before the start position, which cannot be found without reading the file.
- **Events inside a compressed transaction without GTIDs** have no offset (above): checked only by the opt-in.
- **Same second, same size, same type, same `server_id`, same offset**: a restored server writes an identical event
  header in the same second as the saved one. The timestamp has a one second resolution; with GTIDs the GTID event is
  checked as well.
- **The restore point is exactly the saved event**: then the history is the same up to it and nothing is skipped.
- MariaDB: no `@@server_uuid`; positions stay unnamed and need the opt-in. Its GTID event is not decoded here; the rows
  event header is.
