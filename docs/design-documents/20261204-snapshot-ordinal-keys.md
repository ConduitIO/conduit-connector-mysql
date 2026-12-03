# Snapshot of BIT, ENUM and SET keys

## Summary

A snapshot of a table whose primary key (or sorting column) is `BIT`, `ENUM` or `SET` delivered no rows, or skipped
rows, and reported nothing (#209, #210). Such a key is now bounded and paged by its number, and the position holds
that number. A snapshot whose first chunk returns no rows from a table that has rows now stops with
`mysql.snapshot.first_chunk_empty`, for any key type.

## Context

The snapshot bounds a table with `SELECT MIN(k), MAX(k)` and pages with `WHERE k >= ? AND k <= ? ORDER BY k`,
binding the values the driver returned. For these three types that does not work, all reproduced on MySQL 8.0.39
(main at `1d35fc8`):

- `BIT(n)`: the driver returns the bits as bytes. A binary string compared with a BIT column matches nothing, so
  `k >= ? AND k <= ?` returned no rows. Zero rows delivered, no error, `ReadN` waits for CDC.
- `ENUM`: `ORDER BY` sorts by definition index, `MIN`/`MAX` and comparison with a string work on the label. With
  `ENUM('c','a','b')` the label range `['a','c']` is empty or wrong. `ENUM('a','b','c')` (alphabetical) worked,
  which is why it went unnoticed. Paging with `k > last_read` would also skip rows on a later chunk or a resume.
- `SET`: sorts by bit value, compares as text. Same class; found by adding it to the key-type matrix (#206).

Invariant 3: this is the silent loss of a whole table's existing rows.

Constraints: the position format is read by the previous release; a resume from every position a released version
wrote must not skip rows; the fix must work for composite keys and for `tableConfig.<table>.sortingColumn`.

## Decision

- A key column whose `information_schema` `DATA_TYPE` is `enum`, `set` or `bit` is an *ordinal* key. (The type is
  read from `information_schema`, not from the driver, which reports an ENUM as `CHAR` in some versions.)
- For an ordinal key, `MIN`/`MAX` are `CAST(col+0 AS UNSIGNED)` (the cast keeps a `BIT(64)` above 2^53 exact; `+0`
  alone is a DOUBLE under MIN and MAX), the chunk query adds the same expression as a computed column, and the bounds
  and the seek are `col >= ?` / `col > ?` against an unsigned integer. MySQL orders and compares ENUM, SET and BIT
  by that number, so bounds, ordering and comparison agree. The computed column is removed before the row is built.
- The position stores the number (an unsigned integer, already encoded type-exactly), with `key_type` as before.
  The record key and payload are unchanged: still the label or bytes.
- **The number is bound to the column definition.** An ENUM number is the label's place in the definition and a
  SET number its members' bits, so redefining the column (reordering, a value inserted mid-list) gives a saved
  number another meaning while `DATA_TYPE` stays `enum`. Reproduced in review: `ENUM('a','b','c','d')`, `a` and `b`
  delivered, `MODIFY k ENUM('d','c','b','a')`, resume: `b`, `a` again and `c`, `d` never. The position now records
  `column_type` (`information_schema` `COLUMN_TYPE`, for example `enum('a','b','c','d')`) for each ordinal key, and
  a resume whose current definition differs stops with `mysql.snapshot.key_definition_changed` (fail closed, not a
  restart: the operator chose to change a key under a running snapshot and decides). The same check runs before
  every chunk, before the SELECT and again after it before any row is handed on, so a redefinition while the snapshot runs stops it, and an ALTER that lands between the first check and the SELECT cannot leave a chunk paged under the new definition and stamped with the old (review of #263: the next resume would then seek a number taken under one definition in the other, and skip rows). A position that records no
  definition for a number fails the same way. Guard `key-definition-bound`.
- A saved position that holds a label or bytes for such a column cannot seek by number. `checkKeyClass` already
  restarts a table whose saved key does not fit the column (duplicates, never a gap); for these classes it now
  accepts only integers. The worker also refuses a non-integer saved key itself rather than seeking from it.
- Backstop: when MIN/MAX say the table has rows and the first chunk of a fresh (not resumed) worker returns none,
  the worker fails with `mysql.snapshot.first_chunk_empty`. It catches any key whose bounds and comparison disagree,
  including a type this change does not know. A table emptied between MIN/MAX and the first chunk also trips it; the
  error says to restart, and a restart finds the table empty.

## Alternatives

1. **Fail closed for these key types only** (refuse to snapshot a table with a BIT/ENUM/SET key). Loud and simple,
   but it makes a legal schema unusable until the operator adds a sorting column; the number is not hard to use.
2. **Convert in Go**: BIT bytes to an integer, ENUM label to index from the column definition. Needs a parser for
   the `enum('a','it''s')` literal and the definition at every resume, and a retype of the column between runs
   changes the mapping silently. The computed column asks the server, which is the authority on the order.
3. **`ORDER BY col+0` and `WHERE col+0 > ?` with the original values.** Defeats the primary-key index for every
   chunk and still needs the number of the last row.

## Failure modes

| Event | Result |
| --- | --- |
| Fresh snapshot, any key order | Every row, in key order. `TestSnapshotResume_KeyTypes` (enum in definition order, bit 8 and 64, set), `TestSnapshotResume_CompositeOrdinalKey`. |
| Kill mid-table, resume | Resumes after the last number, no row skipped or repeated; the same tests at every cut point. |
| Position from v0.6.0 holds a label | The table restarts from the first row (duplicates). Tested with v0.6.0's literal bytes (envelope version 2, from its own encoder): `TestSnapshotResume_FromV060Position`, `TestSnapshotResume_CompositeFromV060Position`. An INT key in the same form resumes exactly. |
| Column retyped between runs | `checkKeyClass` restarts the table, as before. |
| ENUM/SET redefined between runs (reorder, value inserted mid-list) | `mysql.snapshot.key_definition_changed`, nothing delivered after it. `TestSnapshotResume_EnumRedefinedFailsClosed` (two shapes). |
| ENUM redefined while the snapshot runs | Stops at the next chunk with the same code (same test, third case). |
| Unknown key type with a bounds/comparison mismatch | First chunk empty: `mysql.snapshot.first_chunk_empty`. `TestFetchWorker_FirstChunkEmptyFails`. |
| Rows deleted while the first chunk is read | Possible false stop; restart finds the table empty. |
| NULL in an ENUM key | A key column is NOT NULL (sorting columns are validated as such), so there is none. |
| An ENUM with the invalid value `''` (index 0) under non-strict mode | Number 0, which sorts first and compares equal to itself; covered by the same query. |

## Upgrade and rollback

Position format: the stored `last_read` of an ordinal key changes from the label or bytes to an unsigned integer.
`SnapshotPositionVersion` goes from 2 to 3, so v0.6.0 (which reads up to 2) refuses a snapshot position this build
wrote with `ErrPositionVersionUnsupported` instead of comparing a number with an ENUM column as text and skipping
rows. CDC positions stay version 1, so a downgrade is refused only while a snapshot is in progress, as for the
version 2 change. Test: `TestPosition_DowngradeToV060RefusesSnapshotPosition`. Upgrade: version 2 positions are read
as before; ordinal keys among them restart their table (above). Rollback of the change itself is a revert; a
position written as version 3 in the meantime is then refused by the reverted build, which says to clear it.

## Observability

`mysql.snapshot.first_chunk_empty` with the table name. A debug log line says which columns page by number.
