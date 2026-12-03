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
- **A dropped binlog stream stops the source; it is never reconnected inside go-mysql.** The syncer's own reconnect
  resumes at the last file and offset on whatever the address reaches now, and canal skips the rotate event of a
  reconnect (or of the first connection) that names the file the run is in, so no handler callback sees the new
  connection. Round 1 of this design checked on the rotate event and was found, end to end through a TCP proxy, not
  to run: after a failover a row of the new server was delivered under the old server's `server_uuid` and a row only
  the new server had was lost. `common.buildCanalConfig` now sets `DisableRetrySync`: a dropped stream ends `RunFrom`
  with an error, the source returns `ErrCDCStreamLost`, and the connector's restart runs every `Open` check again
  (`server_uuid`, the GTID subset, the position) before it reads. There is no reconnect to hook.
- The first stream of a run, and the window between `Open`'s checks and the stream's own connection, are covered
  by verifying the server on the first event the stream delivers, before it is handled, over a connection dialled for
  the purpose (`common.FreshServerUUID`, never the pool). Residual, stated: that connection is a second TCP
  connection to the same address, not the stream's own, so a failover between the stream's dial and the check (or
  DNS round-robin) is not seen. The header of an event cannot close it: events in a replica's binlog keep the
  `server_id` of the server that wrote them, so comparing `server_id` per event would refuse a replica source. The
  `server_id` of a rotate event, which names the sending server, is still compared where canal delivers it
  (`checkStreamServer`); it needs servers with distinct `server_id`s, and two independent servers left on the default
  `server_id` (the CI service containers) turn it off.
- **GTID check (backup restore, review of #262).** With `gtid_mode=ON`, positions carry `gtid_set`: the GTID of the
  record's transaction (the last GTID event the handler saw, or the saved position's until one arrives, because a
  resume can start after the transaction's GTID event), and `@@gtid_executed` for the position a snapshot starts CDC
  from. `Open` refuses unless `GTID_SUBSET(gtid_set, @@GLOBAL.gtid_executed)` holds, with
  `mysql.cdc.position_not_in_server_history`, and also when the saved position has a set and the server no longer
  runs with GTIDs. A server restored from a backup older than the position keeps its `@@server_uuid` and its binlog
  file names, but not the transactions it had executed. Anonymous GTID events (what `gtid_mode=OFF` writes) are not
  stamped. Positions without `gtid_set` are not checked by this.
- The position version is not bumped: the field is additive like `replay_from`, `compressed` and `table_coverage`.
  A bump would only make the previous release refuse the new positions, and it would refuse them for no reason it
  could state.

## Alternatives

1. **Accept a position without a UUID and warn** (the first proposal in #240). Rejected: it is the "continue with a
   warning" the October rules forbid at a decision point, and for every existing pipeline it is the only case the
   check could ever matter in, because every position written before this change has no UUID.
2. **Bump the position version so the previous release refuses new positions.** Rejected, see Decision: it breaks
   rollback without protecting anything, since the previous release reads the field as unknown either way.
3. **Record the executed GTID set for every record and check it with `GTID_SUBSET`.** The cumulative set per record
   needs canal to track it, which it does only when it syncs by GTID. Adopted in a lighter form: the GTID of the
   record's own transaction (from the GTID event the handler already sees) and `@@gtid_executed` at the position a
   snapshot starts CDC from; see Decision, the GTID check.
4. **Compare `@@server_id`.** Rejected: it is configured, not generated, and replicas commonly keep a copy of the
   primary's value after a restore.

## Failure modes

| Event | Result |
| --- | --- |
| Restart against another server, same binlog file name | `mysql.cdc.position_other_server`, nothing read. Test: `TestSource_Open_RefusesPositionFromOtherServer` (two servers). |
| Restart against another server, file missing there | Same code (the check runs first; before it, error 1236). |
| Failover while running, the stream drops | The source stops (`ErrCDCStreamLost`) and delivers nothing from the new server; the restart refuses the old server's position with `mysql.cdc.position_other_server`. Test: `TestSource_FailoverThroughProxyDoesNotDeliverFromTheNewServer` (a TCP proxy between a source and two servers with equal binlog file names and offsets; fails on the round-1 design, which delivered B's row under A's UUID and lost B's own). |
| First event of a stream comes from another server than `Open` saw | `mysql.cdc.position_other_server` before the event is handled. Test: `TestCDCEventHandler_VerifyStream_FirstEvent`. |
| Network blip, same server | The stream drops, the source stops, and the restart passes every check and resumes. Connector restarts instead of an in-process reconnect are the price of there being nothing to hook. |
| `@@server_uuid` cannot be read (connection error, privilege) | `Open` fails; on a reconnect the handler halts. |
| Managed service changes `server_uuid` on maintenance without a data change | Refused. The fix is to clear the position (snapshot again), the same as for any other server. A setting that accepted a changed UUID would stay on and disable the check for good, so there is none. |
| Position from an earlier version | Refused with the unverified code; resumes with `cdc.allowUnverifiedServer`. Test: `TestSource_Open_ResumesPositionWrittenBeforeServerIdentity`. |
| Same server restored from an older backup, same UUID, `gtid_mode=ON` | `mysql.cdc.position_not_in_server_history`. Test: `TestSource_Open_RefusesPositionAheadOfRestoredServer` (RESET MASTER keeps the UUID and empties the executed set). |
| Same, `gtid_mode=OFF` | Not detected yet: ConduitIO/conduit-connector-mysql#266 (event fingerprint at the saved offset). |
| Restore, then enough new writes that the saved GTID's number is executed again (`gtid_mode=ON`) | Not detected by the GTID check: the number is in the set but names a different transaction. Confirmed on 8.0.39: with `uuid:3` saved, `RESET MASTER` makes `GTID_SUBSET` return 0 and three writes later it returns 1. Covered by #266, widened to `gtid_mode=ON`. To be silent it needs the same UUID, the exact GNO re-executed, and the saved offset on an event boundary of the same file name. **Not failed closed; DeVaris is asked to accept it in writing on the PR.** |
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

- `gtid_mode=OFF`: a same-UUID restore from a backup older than the saved position, with the saved file grown past
  the offset by different writes and the offset on an event boundary, is not detected. ConduitIO/conduit-connector-mysql#266
  carries it (a fingerprint of the event that ends at the saved offset: its start, CRC32 and timestamp, checked on
  resume). The server itself already refuses an offset that is not an event boundary, a missing file and an offset
  past the end (`ERROR 1236`, checked on 8.0.39 in the review). Under the October rules this is not an accepted
  limitation; only DeVaris can defer it.
- With GTIDs, the same restore followed by enough writes to execute the saved GTID number again: #266 (widened to cover
  `gtid_mode=ON`). Needs DeVaris's written acceptance; the check is not failed closed here.
- MariaDB has no `@@server_uuid`; its positions stay unnamed and need `cdc.allowUnverifiedServer`, so the check is
  off there. The stream check (`server_id`) still applies. Binding MariaDB to `@@server_id` + `@@gtid_domain_id` is
  not done; MariaDB is not a verified platform for CDC here (README).
