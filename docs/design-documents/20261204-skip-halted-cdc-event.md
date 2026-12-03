# Skipping past a halted CDC event

## Summary

When the CDC source halts on an event it cannot deliver safely, the only way forward is to clear the connector's
position and snapshot every captured table again. This document proposes a narrower, explicit way past exactly the
one halted event, and lists what it must never do. It is a design for review, not an implementation (#212).

## Context

Events that halt today, each with a stable code and the event's binlog file and position in the message:
`mysql.cdc.skipped_columns` (a row image that left columns out, `binlog_row_image=MINIMAL` or `NOBLOB`, #211),
`mysql.cdc.row_columns_mismatch`, and the partial-JSON update. They halt because delivering them would write a
wrong value (invariant 6). The event is in the binlog, so every restart halts at it again.

The way out today is to clear the position. A snapshot carries no deletes, so before that the destination must be
truncated or reconciled for every captured table, even though one event on one table caused the halt. That is the
cost this design removes. The event cannot be repaired by the connector: the values it needs are not in the binlog.

Constraints:

- Invariant 3: nothing is dropped without delivery or a DLQ. A skip is a deliberate drop, so it must be explicit,
  narrow, loud, and leave what the operator needs to reconcile.
- Invariant 2 and CLAUDE.md "never change a serialized format without a versioned migration and an upgrade test":
  prefer a design that does not touch the position format.
- The October rules: no silent path, and the unsafe path is a loudly named opt-in. Only DeVaris accepts a
  deferral; this design is not one, the halt stays the default.

## Alternatives

1. **Skip by position: the operator supplies a position to resume from.** Any position the operator names skips
   every event between the halt and it, on every table, including events that were fine and events the connector
   cannot decode. The skipped range is unknown to the connector, so it cannot say what to reconcile. It also needs
   a serialized-position change (a position the operator wrote by hand), a versioned migration and an upgrade test.
   Rejected: the widest drop, the least information.
2. **Skip by table: force a re-snapshot of that table only.** Correct for inserts and updates, and the destination
   needs reconciling only for that table. But the snapshot does not carry deletes, the table's snapshot has to be
   handed over to CDC at its own P0 while the rest of the tables stream on (the handoff design,
   `20260724-snapshot-cdc-position-handoff.md`, covers one P0 for the whole pipeline), and the table coverage
   record (`20261012-cdc-snapshotted-tables.md`) must learn per-table re-snapshots. A subsystem, not a flag.
   Not rejected: it is the better second step, after the narrow skip exists.
3. **Route the halted event to a DLQ.** The Conduit source SDK has no way for a source to emit a failed record to
   the pipeline's DLQ (the DLQ takes destination and processor failures). Not available.
4. **Deliver a key-only record instead of dropping (evaluated below).** Emit a record for the halted event that
   carries the table, the action and the key columns, and no values, marked in metadata as unrepresentable, so the
   destination or a processor reconciles by key. Nothing is dropped silently.
5. **Skip exactly the event that halted, named by the operator (proposed).** Described after the comparison.

### Deliver, don't drop

Closer to invariant 3 than a drop: the event is accounted for in the stream. It loses to the skip for now, for
reasons that need checking, not assuming:

- The record must be one the destinations understand. A key-only `update` or `create` written by the MySQL
  destination would upsert NULLs (or defaults) over the real row, which is the corruption the halt prevents. It
  would need a new operation or a metadata marker every destination in the ecosystem honours, and a connector that
  ignores the marker writes wrong data. The halt protects against exactly that; a marker is an opt-in on the wrong
  side of the pipeline.
- The key is not always in the image. Under `binlog_row_image=MINIMAL` an update logs the key in the before image,
  and an insert logs only the columns it set; a table whose key is auto-generated has none to log. For the events
  that halt (#211) the key columns are usually present, but not guaranteed, and a record with no key is not a
  reconciliation handle.
- It does not stop the pipeline, so downstream state advances past an event nobody has reconciled. The halt is the
  forcing function; a delivered marker is easy to miss.

It could win as a follow-up if a destination-side contract exists (a marker the SDK enforces, a processor that turns
it into a delete-and-refetch). Open question 2 below asks DeVaris for that direction.

## Decision (proposed)

A one-shot source setting, `cdc.skipEvent`, naming the halted event by what the error prints: binlog file and end
offset, and its table and action, for example `binlog.000042:98817:orders:update`. Not a position: the saved
position, `Position` envelope and positions already written are untouched, so no migration is needed.

- The handler drops the rows event whose end offset, file, table and action all match, and nothing else. It
  halts as it does today on every other event, including another halting event right after it.
- It is checked, not trusted. A value that does not parse, or names an event the source reaches and finds to be a
  different table or action, fails `Open` or halts with a new code (`mysql.cdc.skip_event_mismatch`) and a fix. A
  skip for an event that does not halt is refused too: the setting skips halts, it does not drop deliverable
  data. The setting names a position, so it cannot be applied to an event inside a compressed transaction
  (offset 0, `compressed.ordinal` instead); that case is refused, and uses `ordinal` once designed.
- **Bound to its server.** The key includes the server: `server_uuid:binlog.000042:98817:orders:update`, the
  `@@server_uuid` the source read when it opened (the identity the position checks use, #262). A key whose UUID
  is not the server the source is connected to is refused at `Open` with `mysql.cdc.skip_event_mismatch`. A file
  name and offset name a different event after a failover, a `RESET BINARY LOGS AND GTIDS` or a restore, which is the
  #220 class; without the UUID a setting left in place would skip an unrelated event there. A server with no
  `@@server_uuid` (MariaDB) cannot take the setting.
- Loud. The skip logs at warning level with the code `mysql.cdc.event_skipped`, the file, offsets, table, action,
  the number of rows in the event and which columns were unknown. It never logs row values (log hygiene,
  `logsafe.go`). Whether later records also carry a metadata marker is an open question below: metadata is a
  contract; the log and a counter metric are the minimum.
- It leaves the operator what to reconcile: the table, the action and the offsets, which locate the event with
  `SHOW BINLOG EVENTS`. The operator then reconciles that table's affected rows by key at the destination
  (the key columns are in the event even when the other columns are not).
- The setting is removed once the source is past the event. Leaving it is harmless on the same server (it matches no
  other event) and refused on another (the UUID); the source warns once if it passes the named offset without
  meeting the event.

## Failure modes

| Event | Result |
| --- | --- |
| Crash after the skip, before the next ack | Restart: the saved position is before the event; the same setting skips it again. Same outcome. |
| Setting names an event that is not the halted one | The source halts at the real one as before, and says the setting did not match (`skip_event_mismatch`). Nothing is skipped. |
| Operator copies the wrong offset | As above; a wrong offset never matches a rows event. |
| The skipped event is one of several in one transaction | Only that rows event is dropped; the others in the transaction deliver. The destination then holds a partial transaction; the log says so. |
| Setting left in after the fix, same server | Warning once, no effect. |
| Setting left in after a failover, `RESET BINARY LOGS AND GTIDS` or a restore | `mysql.cdc.skip_event_mismatch` at `Open`: the UUID in the key is not the server's. Nothing skipped. |
| Compressed transaction | Refused, see above. |
| Downgrade | The older build does not know the setting and refuses the config (unknown parameter) or halts at the event. Nothing is skipped silently. |

## Upgrade and rollback

Additive configuration; no position, protocol or schema change. Rollback is removing the setting.

## Observability

Error codes `mysql.cdc.skip_event_mismatch` (refusal) and a warning code `mysql.cdc.event_skipped` (the drop),
documented in the runbook for `mysql.cdc.skipped_columns` under `docs/operations/` with the symptom, the diagnosis
(`SHOW BINLOG EVENTS`) and the reconciliation steps.

## Tests required before it ships

These are requirements, not questions. The implementation is Tier 1 (data path, ack and position behaviour on the
halt path) even though this document's PR is Tier 3.

- SIGKILL after the skip and before the next ack (`tests/chaos`): no gap beyond the one named event, positions
  monotonic.
- A key naming a different server (a second server, as in #262's test): refused at `Open`, nothing skipped.
- Mismatch cases: wrong offset, wrong table, wrong action, a non-halting event, a malformed key.
- An event inside a multi-event transaction: only that event is dropped, the log says the transaction is partial.
- The same event under `binlog_transaction_compression=ON`: refused.
- The setting left in after the source has passed the event: warning once, no other effect.

## Open questions for DeVaris

1. Is a deliberate, named, one-event drop acceptable at all under the October rules, or is the per-table
   re-snapshot (alternative 2) the only acceptable way past, with the full re-snapshot the interim?
2. Should the long-term direction be a destination-side contract for a delivered key-only marker ("Deliver, don't
   drop"), instead of the skip? If so the skip is the interim.
3. If the skip is acceptable: should the skipped event also be recorded in record metadata, or is a log line and a
   counter enough?
