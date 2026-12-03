# CDC position names its server

## Summary

A CDC position was a binlog file name and an offset, which mean something only on the server that wrote them. A
restart against another server (a promoted replica, a restore, another host behind the same name) resumed at
whatever those two values pointed at there, and dropped or repeated records without an error (#220, #240). Every
CDC position now carries `server_uuid`, the `@@server_uuid` of the server it was read from. A restart refuses a
position whose server is not the one the DSN reaches, with `mysql.cdc.position_other_server`. A position that
names no server (written by an earlier version) is refused with `mysql.cdc.position_server_unverified` unless
`cdc.allowUnverifiedServer` is set once.

## Context

`cdcEventHandler.onRows` drops every rows event at an offset below the saved one as already delivered (the
`Compare == -1` branch), and `canal.RunFrom` starts in the saved event's own file. If the other server has a file
of that name, nothing fails: the events below the saved offset are lost, and the saved offset need not be an event
boundary. The case where the file does not exist already fails loudly (MySQL error 1236, reported as
`ErrCDCStartPositionUnavailable`); #240 measured it on 8.0.39. The silent case needs the same file name on both
servers, which is the norm (`binlog.000001` and up on every default install).

Constraints: no resume may skip records (invariant 3); the position format is additive and readable by the
previous release; a restart from every position a released version wrote must be possible; the October rules say
that where the code cannot tell whether continuing is safe, it stops with a coded error and the unsafe path is an
explicit, loudly named opt-in.

## Decision

- `CdcPosition.ServerUUID` (`server_uuid`, omitted when empty). Stamped on every CDC record, and on the CDC start
  position (P0) a snapshot records in `snapshot_position.cdc_start`, so a restart in the middle of a snapshot is
  checked the same way.
- `Source.Open` reads `@@server_uuid` and calls `verifyPositionServer` on the position it would resume. Same
  UUID: resume. A different UUID: `mysql.cdc.position_other_server`, always, with no setting that overrides it.
  No UUID in the position: `mysql.cdc.position_server_unverified` unless `cdc.allowUnverifiedServer=true`, in which
  case it resumes, logs the code as a warning, and the positions written from then on carry the UUID. That is the
  migration: one restart with the setting, after which it can be removed. A server with no `@@server_uuid`
  (MariaDB) cannot be identified, so its positions stay unnamed and the setting stays required.
- A failure to read the UUID stops `Open`. It is never treated as "same".
- The binlog stream reconnects by itself, to whatever the DSN's address reaches, and continues from the last file
  and offset it read. A failover between two connections is the same silent skip with no restart. The event
  handler checks `@@server_uuid` on every connection (the fake rotate event with no timestamp that starts each
  stream) and halts with `mysql.cdc.position_other_server` when it changed.
- The position version is not bumped: the field is additive like `replay_from`, `compressed` and `table_coverage`.
  A bump would only make the previous release refuse the new positions, and it would refuse them for no reason it
  could state.

## Alternatives

1. **Accept a position without a UUID and warn** (the first proposal in #240). Rejected: it is the "continue with a
   warning" the October rules forbid at a decision point, and for every existing pipeline it is the only case the
   check could ever matter in, because every position written before this change has no UUID.
2. **Bump the position version so the previous release refuses new positions.** Rejected, see Decision: it breaks
   rollback without protecting anything, since the previous release reads the field as unknown either way.
3. **Record the executed GTID set and check it with `GTID_SUBSET`.** Stronger (it also catches a restore of the
   same server from an older backup), but it needs `gtid_mode=ON`, which the connector does not require, and a
   GTID per record that canal only reports when it syncs by GTID. Not decided here; see Remaining.
4. **Compare `@@server_id`.** Rejected: it is configured, not generated, and replicas commonly keep a copy of the
   primary's value after a restore.

## Failure modes

| Event | Result |
| --- | --- |
| Restart against another server, same binlog file name | `mysql.cdc.position_other_server`, nothing read. Test: `TestSource_Open_RefusesPositionFromOtherServer` (two servers). |
| Restart against another server, file missing there | Same code (the check runs first; before it, error 1236). |
| Failover while running, canal reconnects | The new connection's first rotate event triggers the check; the source halts with the code. Test: `TestCDCEventHandler_OnRotate_ServerChanged`. |
| Network blip, same server | The check passes, the stream continues. |
| `@@server_uuid` cannot be read (connection error, privilege) | `Open` fails; on a reconnect the handler halts. |
| Managed service changes `server_uuid` on maintenance without a data change | Refused. The fix is to clear the position (snapshot again), the same as for any other server. A setting that accepted a changed UUID would stay on and disable the check for good, so there is none. |
| Position from an earlier version | Refused with the unverified code; resumes with `cdc.allowUnverifiedServer`. Test: `TestSource_Open_ResumesPositionWrittenBeforeServerIdentity`. |
| Same server restored from an older backup, same UUID | Not detected here, see Remaining. |
| Downgrade to the previous release | The position is read as before; the previous release ignores `server_uuid` and drops it on its next write. The check is lost, nothing else changes. |

## Upgrade and rollback

Upgrade: pipelines with a persisted CDC position stop at the first restart with
`mysql.cdc.position_server_unverified`, naming the setting. This is a deliberate stop, and it needs DeVaris's
approval as a default (CLAUDE.md, "Fail closed at decision points"): the alternative default, resuming with a
warning, is availability over safety. Rollback: run the previous release; positions stay readable.

## Observability

Both codes are stable error codes with the config path and a fix. The unverified resume logs
`mysql.cdc.position_server_unverified` as a warning once, on the restart that migrates the position.

## Remaining

A restore of the same server (same UUID) from a backup older than the saved position puts the server on an earlier
point of the same timeline. If the saved file still exists with a shorter content the resume fails with error 1236;
if the file has grown past the saved offset by different writes, it does not fail. Closing that needs the GTID set
(alternative 3) or a check that the saved offset is an event boundary (#240, check 3). It is not in this change.
