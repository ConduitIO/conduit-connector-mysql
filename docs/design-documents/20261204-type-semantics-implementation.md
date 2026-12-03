# Type semantics: the implementation of ConduitIO/conduit #3040

## Summary

This implements the signed-off design `ConduitIO/conduit` `docs/design-documents/20261012-mysql-type-semantics.md`
(#3040, revision 6, signed 2026-10-15) as its PR C: `types.mode` (`strict` and `legacy`), the type stamp in the
position, the transition table, nullable unions and exact decimals in strict, `BIGINT UNSIGNED` with halt and string
opt-in, the Open checks, and the test plan. It supersedes the first version of this change (#191), which applied the
strict shapes unconditionally and was held for contradicting the design.

This document records what the code does where the design leaves a choice, and where it differs from the design.

## Envelope history (one history, with a migration for each step)

The design numbered the strict stamp envelope **3**, before mysql#263 took 3 for ENUM, SET and BIT keys. This change
is stacked on #263 and the stamp is **version 4**:

| Version | Written by | What changed | Migration |
| --- | --- | --- | --- |
| 1 | CDC positions (and CDC positions of legacy mode, still) | the first envelope | none |
| 2 | snapshot positions, since mysql#206 | keys written type-exactly (tagged) | v1 keys are resolved against the column type, or the table restarts |
| 3 | snapshot positions, since #263 (all modes) | ENUM/SET/BIT keys as their number, with `column_type` | a v2 label restarts the table (duplicates, never a gap); the v0.6.0 literal-bytes upgrade tests |
| 4 | every position in strict mode, snapshot and CDC | the `types` stamp (`mode`, `decimal`, `bigint_unsigned`) | an unstamped position is a legacy position; strict is the one-way door: the previous release refuses it with `ErrPositionVersionUnsupported` (chaos test against a real v0.6.0 child) |

Legacy mode writes version 1 CDC positions and version 3 snapshot positions (the design said version 2 for legacy
snapshots; #263 raised it for everyone, because an ENUM key's number cannot be read as a label by a version 2
reader). `CurrentPositionVersion` is 4. **Sequencing: #263 merges first; this PR is based on it.** If #263 changes
its number again, `StrictPositionVersion` follows it (it is one constant).

## Decisions where the design leaves room

- **`decimal` is not offered in this release.** Decision 10 of the design cut the Avro decimal logical type from N:
  `types.decimal` takes `string` and `double`, `types.bigintUnsigned` takes `long` and `string`, and `decimal` for
  either is the configuration error `mysql.config.types_value_unsupported` naming the setting. (The coordinator's
  summary listed the logical type; the signed design is followed, and the stamp can gain the value later without a
  format change.)
- **N, N+1, N+2** are `typesRelease` (a variable, `stageN` by default; a release sets it with the release train). The
  tests run every stage. The removal date of legacy is written into the warning when N is cut; it is a placeholder
  ("release N+2") until then.
- **Phase.** `snapshot` when the position has a `snapshot_position` (including a finished snapshot with no CDC ack),
  `cdc` only for a `cdc_position`. The overflow error uses the sticky phase: a run that starts with no position moves
  to `snapshot` at its first emitted record and to `cdc` at the first ack of a `cdc_position`
  (`typesState.noteEmitted`, `noteCDCAck`).
- **Nullability** is read from `information_schema` for the snapshot and CDC alike (`typesState.columnNullability`),
  cached per table, re-read when a requested column is missing. A column it has no row for fails with
  `mysql.schema.nullability_unavailable` at `Open` (strict) or when it is first met; there is no fallback.
- **Registration.** Strict registers `json.Marshal(recordSchema)` (field defaults and the `mysql.type` property);
  legacy keeps `String()`.
- **Unsigned keys.** A `BIGINT UNSIGNED` key above 2^63-1 is bound as a `uint64` in the paging query
  (`bindKeyValue`), never as an untyped string and never in `CAST(? AS UNSIGNED)`.
- **Legacy warnings** are one line per nullable column and per DECIMAL column at every start, one line naming the
  removal, and, for a snapshot-phase position, the callout.
- **Existing tests changed because of the design, not weakened:** `TestRestart_TableAddedAfterCDC_Pattern_WarnsOnly`
  asserted no warning at all on a restart, and legacy mode now warns at every start by design, so it asserts the
  absence of the coverage warnings; `requireOverflowHalt` accepts `mysql.types.unsigned_overflow_legacy_snapshot`
  where the design gives legacy-in-snapshot-phase its own code.

## JSON columns, ENUM/SET labels

- **`UseDecimal` stays off.** The first version of this change switched it on to get exact DECIMAL columns in CDC.
  go-mysql returns a DECIMAL column as its exact text with the column's scale when it is off (the lossy step in the base
  was the connector's `ParseFloat`), so it was never needed, and with it on the JSON binary decoder turns a JSON DECIMAL
  into a `decimal.Decimal` too, which changed a JSON column's text in CDC in both modes (`{"a":"1.50"}` became
  `{"a":"1.5"}`; review of #265). `TestSource_JSONColumnText` pins the text in legacy and in strict.
- **JSON is not changed by the type semantics in either mode** (the design lists JSON as unchanged on purpose). The
  snapshot delivers MySQL's text (`{"a": 1.50, "b": 2.5}`) and CDC re-marshals the decoded document and quotes its numbers
  (`{"a":"1.50","b":"2.5"}`): a pre-existing disagreement between the paths, tracked as
  ConduitIO/conduit-connector-mysql#267 and kept as an expected failure in the same test.
- **ENUM and SET as labels in CDC** is not gated by `types.mode`. On the base, CDC delivered `int64` for a column whose
  registered Avro type is `string`, which the encoding middleware rejects, so those pipelines halted and nothing wrong
  reached a destination; both paths now deliver the label.

## Not done here, tracked

Two items of the design's test plan need other repositories: the **processor path**
(ConduitIO/conduit#3524) and the **Postgres destination case** (ConduitIO/conduit-connector-postgres#497). The MySQL
destination round trip is here. The migrate harness (#3506) pins the legacy shapes and is updated in the conduit PR that
bumps the built-in connector.

## Failure modes

See the design's Failure modes table; each row has a test named in the PR body. The ones this implementation adds:
a type stamp value this build does not know is refused when the position is read; version 4 without a stamp is
refused; a DECIMAL that arrives as a float in strict string mode halts with `mysql.types.lossy_decimal`
(`binlog_transaction_compression=ON` until ConduitIO/go-mysql#1 is released).
