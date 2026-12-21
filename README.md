# Conduit Connector for MySQL

## Compatible systems

A system is listed as compatible only when a CI job runs this connector's
integration suite against it. The jobs are in `.github/workflows/compat.yml`
(and `test.yml` for the reference MySQL), and the images are pinned by digest.
Nothing here is claimed from a vendor's documentation.

| System | Version tested | Result | Caveats |
| --- | --- | --- | --- |
| MySQL | 8.0.39 | Pass (`test` job, every PR) | The reference. |
| MariaDB | 11.8.10 (current LTS) | **Not supported: the source refuses it** | MariaDB has no `@@server_uuid`, so the source cannot bind a saved position to the server it was read from (ConduitIO/conduit-connector-mysql#269). It stops at every start with `mysql.server.identity_unavailable`. `compat (mariadb)` runs `TestSource_Open_RefusesMariaDB` against a real server to prove the refusal; without it a restore of an older backup could make the source skip events with no error. `cdc.allowUnverifiedServer` overrides the refusal and is not a supported configuration. |
| Amazon Aurora MySQL, Google Cloud SQL for MySQL | | Untested, needs account | Not claimed. They need a cloud account, which CI does not have. |

What the full suite does against MariaDB (11.8.10, run once by hand with
`MYSQL_TEST_DSN` pointed at it, binlog row format and `binlog_row_metadata=FULL`
on): 87 root-package failures, 142 of the source opens refused with
`mysql.server.identity_unavailable`. The gaps beyond that refusal, which a
MariaDB profile would have to close first: the compressed-transaction tests use
`binlog_transaction_compression`, a MySQL-only variable (error 1193); the
destination tests read their results back through the source, so they cannot run
on MariaDB until the source accepts it; and the field-name collation cases
(`TestDestination_FieldNamesResolveLikeMySQL`) differ. MariaDB's default
`max_connections` (151) is also too low for the suite. None of this is claimed
as supported.

<!-- readmegen:description -->
## Source

A source connector pulls data from an external resource and pushes it to
downstream resources via Conduit.

### Snapshot mode

Snapshot mode is the first stage of the source sync process. It reads all rows
from the configured tables as record snapshots.

In snapshot mode, the record payload consists of
[opencdc.StructuredData](https://conduitdata.io/docs/using/opencdc-record#structured-data),
with each key being a column and each value being that column's value.

### Change Data Capture mode

When the connector switches to CDC mode, it starts streaming changes from the
obtained position at the start of the snapshot. It uses the row-based binlog format
to capture detailed changes at the individual row level.

### Tables without a primary key

The snapshot reads each table in key order and records the last key read in the
position, so it can resume exactly where it stopped and read a consistent view.
That needs a primary key, or a column you name with
`tableConfig.<table>.sortingColumn`. If a table has neither, the connector
fails to start with error `mysql.snapshot.table_without_key`, naming the table
and the config path `tableConfig.<table>.sortingColumn`. To fix it, do one of:

- add a primary key to the table;
- set `tableConfig.<table>.sortingColumn` to a column that is `NOT NULL` and the
  only column of a primary key or unique index. Anything else is rejected at
  start with `mysql.snapshot.sorting_column_invalid`, because duplicate or NULL
  values can make the snapshot skip rows;
- exclude the table. With a pattern list, a later `-` rule removes tables from an
  earlier match, for example `tables: "*,-^audit_log$"` snapshots everything
  except `audit_log`. With an explicit list, remove the table from it;
- set `snapshot.enabled: false` to stream changes only. Rows that already exist
  are then not copied. CDC works for tables without a primary key; their record
  keys are derived from the binlog position.

The key and sorting-column checks run only when a snapshot is about to run. A
pipeline restarting in CDC mode is not affected.

#### Migrating from `snapshot.unsafe`

The `snapshot.unsafe` setting has been removed. It snapshotted keyless tables
with `LIMIT`/`OFFSET`, recorded no position (so every restart began again from
zero), and could skip or repeat rows when the table changed during the
snapshot. In practice it also applied without the setting: a keyless table was
snapshotted this way even when `snapshot.unsafe` was not set.

- `snapshot.unsafe: true` now fails configuration validation with error
  `mysql.config.unsafe_snapshot_removed`, **including for pipelines that are
  already in CDC mode**: validation does not look at the position. Remove the
  setting before upgrading.
- `snapshot.unsafe: false` is accepted and ignored.
- After upgrading, a pipeline that still has a keyless table and will run a
  snapshot fails to start with `mysql.snapshot.table_without_key` until you use
  one of the options above.

### Schema

The source connector uses [avro](https://avro.apache.org/docs/1.11.1/specification/) to decode mysql rows. Here's the MySQL datatype to avro datatype equivalence that the connector uses:

| MySQL Type | Avro Type |
| ---------- | --------- |
| TINYINT    | int       |
| SMALLINT   | int       |
| MEDIUMINT  | int       |
| INT        | int       |
| BIGINT     | long      |
| DECIMAL    | string in strict mode (`types.decimal=string`, the default), double in legacy mode or with `types.decimal=double` |
| NUMERIC    | string in strict mode (`types.decimal=string`, the default), double in legacy mode or with `types.decimal=double` |
| FLOAT      | double    |
| DOUBLE     | double    |
| BIT        | bytes     |
| CHAR       | string    |
| VARCHAR    | string    |
| TINYTEXT   | string    |
| TEXT       | string    |
| MEDIUMTEXT | string    |
| LONGTEXT   | string    |
| BINARY     | bytes     |
| VARBINARY  | bytes     |
| TINYBLOB   | bytes     |
| BLOB       | bytes     |
| MEDIUMBLOB | bytes     |
| LONGBLOB   | bytes     |
| DATE       | string    |
| TIME       | string    |
| DATETIME   | string    |
| TIMESTAMP  | string    |
| YEAR       | long      |
| ENUM       | string    |
| SET        | string    |
| JSON       | string    |

BIGINT UNSIGNED is `long`, or `string` with `types.bigintUnsigned=string`.

#### Types mode

`types.mode` is `strict` or `legacy`. The mode and the other `types.*` settings are stamped in every position written in strict mode (envelope version 4); a position without the stamp is a legacy position.

- **strict**: a nullable column is the union `["null", T]` with default `null` and a SQL `NULL` is delivered as `null`; a `NOT NULL` column keeps the bare type. Nullability is read from `information_schema` for the snapshot and for CDC alike; a column it has no row for stops `Open` with `mysql.schema.nullability_unavailable`. `DECIMAL` and `NUMERIC` are the exact decimal text (`12345678901234567890.1234567891`, trailing zeros kept), with the Avro field property `mysql.type` (`decimal(p,s)`) where the registry keeps it. If a `DECIMAL` reaches the source as a floating-point number (a compressed transaction does, until ConduitIO/go-mysql#1 is released), the source stops with `mysql.types.lossy_decimal` instead of emitting a rounded value. `Open` refuses a server whose `binlog_row_image` is not `FULL`, `binlog_format` is not `ROW`, or `binlog_row_value_options` is set (`mysql.config.binlog_row_image`, `mysql.config.binlog_format`, `mysql.config.binlog_row_value_options`), and a NULL arriving for a `NOT NULL` column halts with `mysql.types.null_in_not_null`. The registered schema text keeps field defaults and properties.
- **legacy**: today's shapes, kept so existing consumers keep working: bare fields, `NULL` delivered as the zero value (`0`, `""`), `DECIMAL` as a double. It exists for migration only, warns once per affected column at every start, and is removed two releases after `types.mode` was introduced. Existing pipelines (any resume from an unstamped position) stay in legacy until the operator opts in. A pipeline with no position and no `types.mode` runs as legacy with a warning in this release and is refused in the next: set `types.mode=strict`. The binlog setting checks above are warnings in legacy mode in this release and refusals in the next.
- `BIGINT UNSIGNED` above 2^63-1 stops the source with `mysql.types.unsigned_overflow` in both modes and both paths (the error names the remedy for where the pipeline is); `types.bigintUnsigned=string` carries every value.

**There is no downgrade path for strict pipelines.** Their positions use envelope version 4, and v0.6.0 refuses them (`position version unsupported`). Legacy positions remain readable by v0.6.0. Before moving a pipeline to strict, decide that you will not roll the connector back below v0.7.0.

**Switching an existing pipeline to strict.** Stop it, make destinations and consumers ready for the new schema version (`["null", T]` unions, decimals as strings), then set `types.mode=strict` and `types.acceptChangeFrom=legacy` and start. Leave the token until the log line `types stamp changed from legacy to strict/string/long` is followed by one reporting an acked record under the new stamp. A switch is refused while the position is in its snapshot phase (`mysql.types.switch_in_snapshot`): let the snapshot finish and one change event be acked, or create a new connector instance. The same procedure, with the stamp's name in `types.acceptChangeFrom` (`strict/string/long`), changes `types.decimal` or `types.bigintUnsigned`. Without the token the source stops with `mysql.types.stamp_mismatch`, which names the setting to add. An external Confluent-compatible registry under BACKWARD compatibility rejects a `double` to `string` change; the source stops. A processor that re-encodes a record infers a new schema from the values; set `sdk.schema.encode.payload.enabled=false` on it to keep the source's. Downgrading to a build before envelope version 4 is refused for a strict pipeline (`position version unsupported`).

### Record structure

Records produced by the MySQL source connector contain the following [opencdc record structure](https://conduitdata.io/docs/using/opencdc-record):

*   **Operation**: Indicates the type of change (`create`, `update`, `delete`, `snapshot`).
*   **Payload**:
    *   `Before`: (Only present on CDC `update` operations) `opencdc.StructuredData` representing the row state before the change.
    *   `After`: `opencdc.StructuredData` representing the row state after the change (or the current state for `snapshot` and `create`).
*   **Key**: Identifies the specific row. See Snapshot/CDC sections below for details.
*   **Position**: Represents the point in the data stream. It's a JSON object containing *either* a `snapshot_position` field *or* a `cdc_position` field, structured as described below.
*   **Metadata**: Contains standard OpenCDC fields plus:
    *   `mysql.server.id`: (CDC only) The originating MySQL server ID from the replication event header.
    *   [Key](https://conduitdata.io/docs/using/opencdc-record/#opencdckeyschema) and [payload](https://conduitdata.io/docs/using/opencdc-record/#opencdcpayloadschema) schema registry data.

#### Snapshot Records

*   **Operation**: `snapshot`.
*   **Payload `After`**: `opencdc.StructuredData` with all column values.
*   **Key**: `opencdc.StructuredData` using the primary key columns (or the configured `tableConfig.<table>.sortingColumn`) and their values.
*   **Position (`snapshot_position` field)**: A JSON object containing:
    *   `snapshots`: (object) Maps table names to their specific snapshot position object.
        *   *(Single Primary Key Table)*: Contains `last_read` (any) and `snapshot_end` (any).
        *   *(Multiple Primary Key Table)*: Contains an array of objects, each with `key_name` (string), `last_read` (any), and `snapshot_end` (any).

#### CDC Records

*   **Operation**: Either `create`, `update` or `delete`. An update that changes the key is two records; see
    [Updates that change the key](#updates-that-change-the-key).
*   **Key**:
    *   With Primary Key(s): `opencdc.StructuredData` using primary key columns and values (from the `After` state).
    *   Without Primary Key(s): `opencdc.RawData` string `"<binlog_file_name>_<log_position>"`.
*   **Payload**:
    *   `Before`: (For `update` only) `opencdc.StructuredData` with pre-update column values.
    *   `After`: `opencdc.StructuredData` with post-change column values (for `create`, `update`) or pre-deletion values (for `delete`).
*   **Position (`cdc_position` field)**: Encodes the binlog location in a JSON object with the following fields.
    *   `name`: (string) Binlog file name.
    *   `pos`: (uint32) Position within the binlog file.
    *   `prev`: (object, optional) Position of the preceding event, containing `name` (string) and `pos` (uint32). Omitted if not applicable.
    *   `idx`: (int, optional) Row index within a potentially multi-row MySQL replication event. Omitted if zero or not applicable.
        -1 on the delete of a key change of the event's first row. A position with `idx` below -1, or -1 without
        `key_change_delete`, is refused as invalid.
    *   `key_change_delete`: (bool, optional) Set on the delete record of an update that changed the key. That
        record's `idx` is one less than the row's, so a restart from it delivers the row's create.

#### Updates that change the key

An update that changes the value of a key column (a primary key column, or the table's
`tableConfig.<table>.sortingColumn`) is delivered as two records: a **delete** of the old key, with the old row as
`Before`, then a **create** of the new key, with the new row as `After`. A destination that upserts and deletes by
key, such as this connector's destination, removes the row under the old key and writes the new one. Before this,
such an update was one `update` record keyed by the new key, and the row under the old key stayed at the
destination (#282). An update that keeps the key is still one `update` record.

The key values are compared as the binlog carries them, so a change that the column's collation calls equal (`'a'`
to `'A'` under a case-insensitive collation) is also delivered as a delete and a create. Both records come from
one binlog row and have distinct positions; a restart after only the delete was acknowledged delivers the create.
If the table no longer has a column of the key the source resolved when it opened (it was dropped or renamed while
the source ran), the source stops with `mysql.cdc.key_column_missing`; restart the pipeline so it reads the key
again, and check that the destination's key matches the new one.

**Consumers that branch on the operation** (anything that treats an `update` differently from a `delete` followed by
a `create`, such as a destination with triggers on update or a processor that counts updates) now see a key change
as a delete and a create.

If the pipeline stops right after the delete of a key change and the table's primary key (or its
`tableConfig.<table>.sortingColumn`) is changed before it restarts, the restart cannot match the saved position to
the row under the new key and stops with `mysql.cdc.key_change_resume_mismatch`. Reset the position to continue
(see [Recovery](#recovery)). Change a captured table's key only while the pipeline runs.

The position format is unchanged for older readers: a release before this change that resumes from a position saved
on such a delete ignores `key_change_delete` and delivers the row again from its start (as one `update` record, as
it always did). Nothing is skipped.

## Destination

The MySQL destination takes a slice of `opencdc.Record` and writes them in batches to MySQL. It will use the `opencdc.collection` field in the metadata to determine the table to write to.

### Upsert Behavior

If the target table contains a column with a unique constraint (this includes PRIMARY KEY and UNIQUE indexes), records will be upserted. Otherwise, they will be appended. Support for updating tables without unique constraints is tracked [here](https://github.com/conduitio-labs/conduit-connector-mysql/issues/66).

If the target table already contains a record with the same key, the Destination will upsert with its current received values. Because Keys must be unique, this can overwrite and thus potentially lose data, so keys should be assigned correctly from the Source.

If a unique key is not present in the target table, the record will be simply appended.

With several unique indexes (including functional and prefix indexes), `ON DUPLICATE KEY UPDATE` overwrites the row matched by any of them, including that row's primary key. Functional unique indexes are read but not evaluated: the destination cannot compute their expressions, so it neither type-checks their inputs nor uses them to decide whether a record can be matched.

### Columns and schema changes

Each record is written with exactly the fields in its `.Payload.After`, whatever the other records in the batch contain:

- A field the table has no column for fails the write with `mysql.destination.unknown_column`. The destination does not create or alter tables, and it never drops a field. Add the column first, or remove the field with a processor.
- A field the record does not have is not written. An inserted row gets the column's default; an existing row keeps the column's current value. A field set to `null` writes `NULL`.

Table and column names are quoted, so reserved words work. A collection of the form `db.table` writes to `table` in database `db`.

**Security.** Table and column names come from the records. Quoting keeps them from changing the SQL, but a record's collection can name any database the DSN user can write to, through `db.table`. Grant the destination's user access only to the databases it should write. Quoting is only sound in character sets where no character can end in a backtick byte, so a connection using `sjis`, `cp932`, `gbk`, `gb18030` or `big5` is refused with `mysql.destination.unsafe_charset` (checked in the DSN, when the destination opens, and on the connection of every write). Use `utf8mb4`, the driver's default.

### Deletes

Delete records are matched on the target table's primary key, so the table must have one: a delete for a table without a primary key fails with `mysql.destination.delete_without_primary_key` instead of removing rows. The record key must hold a non-null value for every primary-key column (`mysql.destination.key_column_missing` otherwise), either as structured data or as a single JSON object. Each value must be one scalar: a list or an object fails with `mysql.destination.key_value_not_scalar` (it would match several rows or none). Key values are converted to the type of their key column, which is read for every write, so an `ALTER TABLE` on a running pipeline is picked up without a restart. The same rules apply to the values an upsert writes into the columns of any unique index (the primary key and `UNIQUE` keys), because those values decide which row `ON DUPLICATE KEY UPDATE` overwrites: `{"id":1.5}` for a `BIGINT` key is refused instead of being rounded to 2 and overwriting row 2. A record must be fully non-null in at least one unique index, otherwise it fails with `mysql.destination.key_column_missing`: a null never conflicts, so every redelivery would insert another row. A null in one unique column is fine while another unique index identifies the row (a nullable `UNIQUE` email next to a primary key). Exceptions, which append a row on every redelivery: a null or absent `AUTO_INCREMENT` primary key, which generates a new id, and a table without a unique index. Field names are resolved to columns by the MySQL server itself (through `information_schema`), so a field names exactly the column a statement would use: `ID` names `id`, and so do characters MySQL folds (for example the Kelvin sign names `k`), while `ſ` names no column. A record with two fields that name one column (`id` and `ID`) fails with `mysql.destination.duplicate_column`. A delete for a table that does not exist fails with `mysql.destination.table_not_found`; table names are case-sensitive unless the server sets `lower_case_table_names`.

- **Integer columns** (`TINYINT` to `BIGINT`, signed or `UNSIGNED`) take a whole number within the column's range (`5`, `5.0`, `5e0` or the string `"5"`). A fraction, a non-numeric string or a value outside the range fails with `mysql.destination.key_value_type_mismatch` instead of matching nothing or the wrong row. A boolean matches as MySQL compares it: `true` is 1, which is what a `TINYINT(1)` key needs.
- **String columns** (`CHAR`, `VARCHAR`, the `TEXT` types, `BINARY`, `VARBINARY`) take a string. An integer is sent as its decimal text and a raw JSON number as written (so `1e3` matches the row `'1e3'`), because MySQL compares a number with a string column as a double and `1000` would match `'1000'`, `'01000'`, `'1000.0'` and `' 1000'`. A float is accepted only if it is whole and below 1e15, where MySQL's text for it is the plain integer; other floats and booleans fail.
- **`ENUM` and `SET` columns** take the member name as a string. A number fails, because MySQL would compare it with the member's index.
- **`BIT(M)` columns** take a whole number from 0 to 2^M-1.
- **Other columns** (`DECIMAL`, floating point, temporal) get the value as it is; a raw JSON number keeps its literal, which MySQL compares exactly with a `DECIMAL` column.

Integer values in a raw JSON key are matched exactly. Structured keys that reach a standalone connector over the plugin protocol have already passed through a double, so integers above 2^53 sent that way are rounded before the destination sees them ([ConduitIO/conduit#3100](https://github.com/ConduitIO/conduit/issues/3100)). A record whose operation is not create, update, delete or snapshot fails with `mysql.destination.unsupported_operation`.

### Atomicity and acknowledgements

Each write is a single transaction. If any record in the write fails, nothing from that write is stored and none of its records are acknowledged; the records are redelivered after the pipeline recovers. Upserts on a primary or unique key make the redelivery idempotent. Redelivering a record whose `AUTO_INCREMENT` key is null or absent, or a record for a table with no unique key, appends another row.

The destination sets `wait_timeout=60` on its own connections (unless the DSN sets `wait_timeout`), and the pool drops connections idle for half of it. If the connector dies in the middle of a write and the server does not see the connection close (a NAT, a proxy, a half-open TCP connection), the uncommitted transaction and its row locks end within that time instead of the server default of 8 hours, so the redelivered records do not wait on them.

## Delivery semantics and limits

The source connector is in beta. This section states what it guarantees and what it does not.

### Delivery guarantees

- **At-least-once.** A record is acknowledged upstream only after the destination has
  acknowledged it, and the position carried on a record is what Conduit persists. After a
  crash or restart you can receive records again, never fewer. Make destinations idempotent
  (upsert by key).
- **Snapshot to CDC handoff.** The connector captures the binlog position at the start of
  the snapshot and begins CDC from it, so changes made while the snapshot runs are delivered
  after it. Rows can therefore appear twice: once as a `snapshot` record and again as a
  CDC change.
- **Restart.** A restart during the snapshot resumes the snapshot from the last
  acknowledged key per table. After a CDC restart, CDC resumes after the last acknowledged
  row, also in the middle of a multi-row binlog event, in a later binlog event of one large
  statement, and inside a compressed transaction (`binlog_transaction_compression=ON`). After
  upgrading from an older version, restarts re-read the binlog file of the saved position from
  its start to find the saved event, until the first record is acknowledged under the new
  version. Rows are delivered again (duplicates, never a gap) in three cases, each logged as a
  warning: the saved position was written right after a restart in the middle of an event (that
  event is delivered again), an older version's position points inside a compressed transaction
  (its binlog file is delivered again from its start), or the captured tables changed while the
  saved position was inside a compressed transaction (that transaction is delivered again).
- **Ordering.** CDC records are delivered in binlog order. During the snapshot, rows are
  ordered by key within a table; tables are read concurrently, so there is no ordering across
  tables.

### Limits

- **No GTID support.** Positions are a binlog file name and offset on the server the
  connector read from. They are not portable between servers: a replica, or a replica
  promoted after a failover, has different binlog files and offsets. **Failing over the
  source database breaks resume.** The connector may fail to start, or may not resume at the
  matching point. After a failover, treat the pipeline as needing a new snapshot: clear its
  position and expect to re-read the data. GTID-based positions are not supported in this
  release.
- **Tables added after the pipeline entered CDC are not snapshotted.** A snapshot runs only
  on a fresh start. The position records which tables were snapshotted, and a restart checks
  the configuration against it:
  - If you add a table to an explicit `tables` list (plain table names), or switch
    `snapshot.enabled` from `false` to `true`, the connector refuses to start with
    `mysql.snapshot.tables_added_after_cdc`, naming the tables. Start a new pipeline for them,
    or reset this pipeline's position to snapshot everything again (expect duplicates).
  - If `tables` uses a pattern (`*`, a regex, an exclude, or an anchored name such as
    `^orders$`), the connector logs one warning with the same code and then delivers the new
    tables **from CDC only**: their existing rows are not snapshotted and are never delivered.
  - A plain name is a regex that is not anchored, so `orders` also matches `orders_archive`.
    It is still treated as an explicit list, which is the safe side. Anchor it as `^orders$`
    to make it a pattern.
  - A table removed from `tables` and added back later counts as added: changes made while it
    was excluded were never captured. For an explicit list this means a table that is absent
    at one restart and present at the next errors.
  - A position written by an older version cannot be checked. The connector adopts the
    configured tables as **unverified**, never as snapshotted, and logs
    `mysql.snapshot.tables_unverified` on every start until the position is reset. Tables added
    afterwards are detected.
  - With more than 200 tables the position stores a hash of the table set instead of the
    names. A change to the set then cannot be named or given a direction (a table that was only
    removed also triggers it). The error says that "the configured table set changed", and
    the way out is to restore the previous `tables` list or reset the position; removing tables
    from the list does not clear it.
- **A key column that was retyped restarts its table's snapshot.** The position records the
  type of each key column. If the saved key does not fit the column's type now (an `INT` key
  column that became `VARCHAR`, or `VARCHAR` that became `DECIMAL`, whose values order
  differently), the table's snapshot restarts from its first row with a warning. Rows already
  delivered are delivered again; nothing is skipped.
- **Upgrading in the middle of a snapshot re-reads text, decimal and binary key tables.**
  A snapshot position written by an older version does not record the key type, so a table
  whose key is text, binary, `DECIMAL`, `TIME`, `ENUM`, `SET` or `BIT` cannot be checked for a
  retype and restarts from its first row after the upgrade; its partial progress is re-read.
  Integer, date and time keys resume where they stopped. Pipelines already in CDC are not
  affected.
- **Binlog retention is your responsibility.** If the persisted position has been purged
  from the server, the connector cannot resume. Keep `binlog_expire_logs_seconds` longer than
  the longest outage you want to survive.
- **No heartbeat.** The connector does not send or consume heartbeat events. The position
  is carried on records, so while the configured tables are quiet the persisted position does
  not advance, even if the server keeps writing and rotating binlogs for other tables. A long
  quiet period followed by binlog purging can leave the stored position pointing at a purged
  file.
- **DDL during a running pipeline is not handled explicitly and is not tested.** Running
  `ALTER TABLE` (or other schema changes) on a captured table while the snapshot or CDC is
  running may produce records that do not match the schema registered earlier, or an error.
  Stop the pipeline, change the schema, and verify the result before resuming.
- **Tables must be orderable for the snapshot.** See "Tables without a primary key".
- **Type mapping has known gaps.** Date and time types are delivered as strings. A full
  type-mapping design is pending; do not rely on exact fidelity for these types yet.
- **`BIGINT UNSIGNED` above 2^63-1 stops the source.** The column maps to Avro `long`, which
  cannot hold values above 9223372036854775807. When the snapshot or CDC reads such a value,
  the source stops with `mysql.types.unsigned_overflow`, naming the table, column and value.
  No record is emitted for that row and the position does not move past it. Exclude the
  table, or bring the values into range, and restart. Versions before this one emitted a
  wrong number in the snapshot (18446744073709551615 came out as 3474867090068222261) and
  failed with an encoder error in CDC.
  A pipeline in legacy mode that is still in its snapshot phase has no in-place switch to
  `types.bigintUnsigned=string`; it stops with `mysql.types.unsigned_overflow_legacy_snapshot`, and the error says to
  create a new connector instance with `types.mode=strict` and `types.bigintUnsigned=string` (the snapshot runs again,
  so downstream sees duplicates), exclude the table, or fix the rows.

## Requirements and compatibility

The connector is tested against MySQL v8.0. Compatibility with older versions isn't guaranteed.

### MySQL Server Requirements:

- **MySQL 8.0.1 or later** (8.0, 8.4 and later). MySQL 5.7 is not supported: it is end of life and does not write the
  commit timestamp in the GTID event of each transaction, which the source uses to check on every start that a saved
  position still points at the event it was written for (so that a server restored from an older backup cannot make it
  skip events silently). A MySQL older than 8.0.1 is refused at start with `mysql.server.version_unsupported`, and there
  is no option to allow it. **MariaDB** has no `@@server_uuid` and no native check yet
  (ConduitIO/conduit-connector-mysql#269): it is refused at every start with `mysql.server.identity_unavailable` unless
  `cdc.allowUnverifiedServer` is set, and with that set a restore of a backup older than the saved position can make the
  source skip events silently.
- Binary Log (binlog) must be enabled.
- Binlog format must be set to ROW.
- Binlog row image must be set to FULL.
- Recommended: `binlog_row_metadata=FULL` (MySQL 8.0.1+, MariaDB 10.5+). Without it the connector cannot
  detect every schema change that happened while it was stopped; see `mysql.cdc.row_columns_mismatch` below.
- Tables must have **sortable** primary keys.

### Saved position checks

On every start the source checks that the saved CDC position still belongs to the server the DSN reaches. When it
cannot show that, it stops with one of these codes instead of resuming at an offset that may name another history,
which would skip records. All of them have the same fix unless the table says otherwise: point the DSN back at the
server the position was read from, or clear the pipeline's position to snapshot every table again from this server
(expect duplicates).

| Code | When | What else you can do |
| --- | --- | --- |
| `mysql.cdc.position_other_server` | The position was read from another `@@server_uuid` than the one the DSN reaches (a failover, a changed address), or the binlog stream connects to a server that is not the one being read (also after an automatic reconnect). | Nothing more: a binlog file and offset mean nothing on another server. |
| `mysql.cdc.position_not_in_server_history` | The server has the position's `@@server_uuid`, but the position's GTID set is not in its `@@gtid_executed`, or the server no longer runs with `gtid_mode=ON`. Most likely it was restored from a backup older than the position. | Restore the server to a state that contains the position. |
| `mysql.cdc.position_event_mismatch` | The event at the saved binlog file and offset is not the event the position was written for (a restore under the same UUID, or a replaced binlog). | As above. |
| `mysql.cdc.position_unanchored` | The position does not name the binlog event it points at (written by an older version), so it cannot be checked. | If the DSN reaches the server the position was read from and it was not restored from a backup, set `cdc.allowUnverifiedServer=true` once; positions written from then on name their event. |
| `mysql.cdc.position_server_unverified` | The position does not say which server it was read from (written by a version before server identity). | The same one-time `cdc.allowUnverifiedServer=true`. |

`cdc.allowUnverifiedServer` also lets a MariaDB server through (see above). With it set, a restore of a backup older
than the saved position can make the source skip events silently.

Two snapshot refusals follow the same rule of stopping instead of continuing on a position that no longer fits:

- `mysql.snapshot.key_definition_changed`: an `ENUM`, `SET` or `BIT` key column was redefined after the snapshot
  position was saved (or while it ran). The position holds such a key as its place in the definition, so the same
  number would now name another value and a resume would skip rows. Restore the column definition and restart to
  continue, or clear the position to snapshot every table again (expect duplicates). Do not `ALTER` the key column of
  a table while its snapshot is in progress.
- `mysql.snapshot.first_chunk_empty`: a table has rows (its `MIN` and `MAX` key exist) but the first chunk of the
  snapshot returned none, so the key bounds and the paging query disagree. Exclude the table, or set
  `tableConfig.<table>.sortingColumn` to a column of a plain type (an integer, text or date type); if rows were being
  deleted, restart the pipeline.

### Partial row images

`binlog_row_image` is also a session variable. A writing session that sets it to `MINIMAL` or `NOBLOB` logs
only part of the row, even when the server value is `FULL`:

- `MINIMAL`, UPDATE: the before image holds only the primary key, and the after image holds only the changed
  columns (the primary key is in it only if it changed).
- `MINIMAL`, DELETE: the before image holds only the primary key.
- `MINIMAL`, INSERT: the image holds only the columns the statement names. Every column it omits is skipped,
  including columns with a `DEFAULT` and nullable columns, so an ORM that leaves defaulted columns out halts on
  its first insert. An INSERT that names every column does not halt.
- `NOBLOB`: `BLOB` and `TEXT` columns that an UPDATE or DELETE did not change are skipped, and so is a `BLOB`
  that an INSERT omits. An INSERT that omits a non-`BLOB` column with a default is logged in full.

A skipped column is unknown. It is not NULL and it is not the column default: the binlog carries no value for
it, and the schema default may have changed since the row was written, so the connector does not fill it in.

The CDC source halts on the first such event instead of delivering zero values over real data. The error has
the code `mysql.cdc.row_image_skipped_columns` and names the table, the action, the binlog file and position, and
the columns that were left out. Snapshot rows are not affected. If the event sits inside a compressed
transaction (`binlog_transaction_compression=ON`) the exact position is not available and the error says so.

The source also stops with the code `mysql.cdc.partial_json_unsupported` when a writer logs partial JSON updates
(`binlog_row_value_options=PARTIAL_JSON`), which the connector cannot read. Set the option to an empty value for
the writers.

Two more CDC halts are resolved by resetting the position, so the recovery below (deletes) applies to them too:

- `mysql.cdc.row_columns_mismatch`: a binlog event has a different number of values than its table has
  columns, even after the connector re-read the table's columns (it does that once on a mismatch, because its
  cached column list can be out of date after a DDL its parser skips, such as `ADD COLUMN ... INVISIBLE`).
  The connector decodes events with the table's current columns, so an event written before an `ADD COLUMN`
  or `DROP COLUMN` and read after it (the connector was stopped or lagging across the DDL) cannot be mapped.
  It also happens when the connector's user cannot see every column: column privileges, or a generated
  invisible primary key hidden by `show_gipk_in_create_table_and_information_schema=OFF`, which halts by
  design. Make hidden columns visible first. Then restart the pipeline; if it halts again on the same event,
  reset the position to snapshot again.
- `mysql.cdc.row_columns_mismatch` also covers an event whose number of values fits the table but that was
  written under other columns: after a `DROP COLUMN` plus an `ADD COLUMN` (or a column changing type) ran
  before the connector read the event, every value after the dropped column would land in the wrong column.
  The connector compares the types the event was written with against the table's columns (by family, so
  `INT` to `BIGINT` or a longer `VARCHAR` is fine) and halts on a difference. The event is not delivered yet,
  so every restart halts on it again and restarting does not help: reset the position. The comparison also
  covers the signedness of integer columns (`INT` to `INT UNSIGNED` would turn -5 into 4294967291) and whether
  a string column is text or binary (`VARCHAR` to `BLOB`), which the server logs under every
  `binlog_row_metadata` setting. The check runs only on events the connector is about to deliver: after a restart, events it reads again but delivered before the restart are dropped without it,
  so an ordinary restart after a DDL does not halt on a row that was already delivered. With
  `binlog_row_metadata=FULL` the event also carries its column names, and the connector compares those too; a renamed column then halts as well, because a rename
  cannot be told from a drop plus an add. **Without `FULL`, a column dropped and another of the same type
  family added at the same position, while the connector is stopped or lagging, is not detected, and the
  values are mapped onto the new column.** `binlog_row_metadata=FULL` (MySQL 8.0.1+, MariaDB 10.5+; the default
  is `MINIMAL`) closes that for events written after it is set, at the cost of a larger binlog. Stop the
  pipeline before changing a captured table's columns, or set it.
- `mysql.cdc.key_column_missing` (config path `tableConfig.<table>.sortingColumn`): a binlog event's table has no
  column of the key the source resolved when it opened; see [Updates that change the key](#updates-that-change-the-key).
  Restart the pipeline. Rows the destination wrote under the old key are not removed by the source.
- `mysql.cdc.key_change_resume_mismatch` (config path `position`): on a restart from the position of the delete of a
  key change, the row is not a key change under the table's current key columns, or the event does not have it. The
  usual cause is a primary key or `sortingColumn` changed while the pipeline was stopped; see
  [Updates that change the key](#updates-that-change-the-key). Reset the position to continue.
- `mysql.cdc.resume_event_not_found`: on a restart, the binlog event the saved position names was not where
  the position says. This should not happen; report it with the logged position, and reset the position to
  continue.

#### Recovery

**Resuming means a re-snapshot, and a snapshot does not carry deletes.** Rows deleted at the source while the
pipeline was halted would stay in the destination. Do one of the following, for ALL captured tables, not only
the table named in the error:

- truncate the destination tables, then clear the connector's position to re-snapshot; or
- clear the connector's position to re-snapshot, and after the snapshot has completed reconcile the destination
  against the source, deletes included.

Do not reconcile first and re-snapshot afterwards: rows deleted at the source between the reconcile and the
start of the snapshot would stay in the destination.

1. Stop the cause. Set `binlog_row_image = 'FULL'` for the writers, and for the server use
   `SET PERSIST binlog_row_image = 'FULL'` (`SET GLOBAL` does not survive a restart). Then reconnect every
   writer: existing sessions, pooled connections included, keep the value they started with.
2. The event is already in the binlog, so every restart halts on it. Find its transaction with
   `SHOW BINLOG EVENTS IN '<file>'` (the error gives the start position of the event); with GTIDs enabled,
   the `Gtid` event just before it names the GTID.
3. Truncate the destination for all captured tables, or plan to reconcile it after the snapshot (see above).
4. Clear the connector's position to re-snapshot.
5. If you chose to reconcile, do it once the snapshot has completed, including deletes, for all captured tables.

A lighter way to resume after the event is tracked in
[#212](https://github.com/ConduitIO/conduit-connector-mysql/issues/212).

#### Upgrading

If the binlog after the stored position already holds an event from a `MINIMAL` or `NOBLOB` session, including
an event that an older version had partly emitted, the upgraded connector halts on it after the restart. Older
versions delivered such events with zero values.

### MySQL User Privileges:

For Snapshot and CDC modes, the following privileges are required:

- SELECT
- LOCK TABLES
- RELOAD
- REPLICATION CLIENT
- REPLICATION SLAVE<!-- /readmegen:description -->

## Source Configuration Parameters

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "mysql"
        type: source
        settings:
          # The connection string for the MySQL database.
          # Type: string
          # Required: yes
          dsn: ""
          # Represents the tables to read from. - By default, no tables are
          # included, but can be modified by adding a comma-separated string of
          # regex patterns. - They are applied in the order that they are
          # provided, so the final regex supersedes all previous ones. - To
          # include all tables, use "*". You can then filter that list by adding
          # a comma-separated string of regex patterns. - To set an "include"
          # regex, add "+" or nothing in front of the regex. - To set an
          # "exclude" regex, add "-" in front of the regex. - e.g. "-.*meta$,
          # wp_postmeta" will exclude all tables ending with "meta" but include
          # the table "wp_postmeta".
          # Type: string
          # Required: yes
          tables: ""
          # Lets the source run without the checks that bind a position to its
          # server, and resume a position that cannot be checked. WARNING: with
          # this set, a server restored from a backup older than the saved
          # position, or replaced under the same name, can make the source skip
          # events silently, with no error; set it only for what it is for,
          # once. It covers: a saved CDC position that does not say which server
          # it was read from (written by a version before positions named their
          # server) or that does not name the binlog event or file it points at
          # (written before positions carried an anchor, a snapshot's start
          # position included): set it once when the DSN reaches the server the
          # position was read from and it was not restored, and positions
          # written afterwards name the server and the event. And a server with
          # no @@server_uuid (MariaDB), which the source refuses at every start
          # (mysql.server.identity_unavailable) unless this is set, and where it
          # stays set: no native check exists for MariaDB yet
          # (ConduitIO/conduit-connector-mysql#269). A position that names
          # another server, or an event the server does not hold at that offset,
          # is always refused. MySQL servers older than 8.0.1 are refused
          # (mysql.server.version_unsupported) and this does not change that.
          # Type: bool
          # Required: no
          cdc.allowUnverifiedServer: "false"
          # Disables verbose cdc driver logs.
          # Type: bool
          # Required: no
          cdc.disableLogs: "false"
          # Controls whether the snapshot is done.
          # Type: bool
          # Required: no
          snapshot.enabled: "true"
          # Limits how many rows should be retrieved on each database fetch on
          # snapshot mode.
          # Type: int
          # Required: no
          snapshot.fetchSize: "10000"
          # Removed. The unsafe snapshot no longer exists: true fails validation
          # with a migration message, false is accepted and ignored. Tables
          # without a primary key need tableConfig.<table>.sortingColumn.
          # Type: bool
          # Required: no
          snapshot.unsafe: "false"
          # Allows to force using a custom column to sort the snapshot. The
          # column must be NOT NULL and the only column of a primary key or
          # unique index.
          # Type: string
          # Required: no
          tableConfig.*.sortingColumn: ""
          # Accepts a change of the type configuration against the position's
          # type stamp. Set it to the name of the stamp being replaced, exactly
          # as the refusal (mysql.types.stamp_mismatch) prints it: "legacy" or
          # "strict/string/long". Leave it until a record under the new stamp
          # has been acked; once the position carries the new stamp it matches
          # nothing, so it cannot approve the next change. A change is never
          # accepted while the position is in its snapshot phase.
          # Type: string
          # Required: no
          types.acceptChangeFrom: ""
          # How BIGINT UNSIGNED is delivered: "long" (default), where a value
          # above 2^63-1 stops the source with mysql.types.unsigned_overflow, or
          # "string", the decimal digits. Legacy mode fixes it to long.
          # Type: string
          # Required: no
          types.bigintUnsigned: ""
          # How DECIMAL and NUMERIC are delivered: "string" (default in strict
          # mode), the exact decimal text, or "double", which loses digits
          # beyond about 15 significant digits. Legacy mode fixes it to double.
          # The Avro decimal logical type is not offered in this release.
          # Type: string
          # Required: no
          types.decimal: ""
          # How values are typed: "strict" or "legacy". In strict mode a
          # nullable column is the Avro union ["null", T] and a NULL is
          # delivered as null, DECIMAL is its exact text, and the position
          # carries a type stamp. In legacy mode a NULL is delivered as the zero
          # value of its type and DECIMAL as a double (the behaviour of every
          # earlier release); it is kept for existing pipelines and removed two
          # releases after types.mode was introduced. A pipeline that resumes
          # from a position takes the mode of the position's stamp (an unstamped
          # position is legacy) and refuses a different setting unless
          # types.acceptChangeFrom names the stamp being replaced. A pipeline
          # with no position and no types.mode runs as legacy with a warning in
          # this release, and is refused in the next one: set types.mode=strict.
          # Type: string
          # Required: no
          types.mode: ""
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "1s"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "10000"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

## Destination Configuration Parameters

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "mysql"
        type: destination
        settings:
          # The connection string for the MySQL database.
          # Type: string
          # Required: yes
          dsn: ""
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "1s"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "3000"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->

## Host-supplied dialer

A host that runs this connector can supply the function used to open network
connections by putting it on the context it passes to `Open`, with
`dialer.WithDialContext` from
[`conduit-commons/dialer`](https://github.com/ConduitIO/conduit-commons/tree/main/dialer).
When one is present, every connection the connector makes goes through it: the
source and destination connection pools (including reconnects), the snapshot
connections, canal's metadata connections and the binlog syncer. TLS configured
in the DSN is layered by the driver over the connection the dialer returns.
Without a host dialer the connector dials as before.

## Testing

Run `make test` to run all tests.

### Acceptance suite v2

`TestAcceptanceV2` runs the Conduit SDK acceptance suite v2 (the revision pinned by the SDK
version in `go.mod`) against MySQL, and CI keeps its JSON report as the `acceptance-report`
artifact:

```sh
rm -f acceptance-report.json
CONDUIT_ACCEPTANCE_REPORT=acceptance-report.json go test -race -count=1 -run '^TestAcceptanceV2$' .
```

Set `MYSQL_TEST_DSN` to run against a server other than the compose one. The connector claims
only what the suite verifies:

| Claim | Status | Why |
| --- | --- | --- |
| Source `ExactResume` | claimed | Snapshot positions hold the last key read per table, CDC positions the binlog event and the row inside it, so a restart continues after the last acked record. Exception: a snapshot position written before key types were recorded restarts tables with text, binary or decimal keys from their first row (see Delivery semantics and limits) |
| Source `OrdersByKey` | not claimed | The snapshot is not read in one transaction with the CDC start position, so CDC can replay an older change of a row after the snapshot delivered its newer state |
| Source schema evolution | not claimed | DDL on a running pipeline is not handled (see Limits) |
| Destination idempotence | claimed | Writes are `INSERT ... ON DUPLICATE KEY UPDATE`, so a replayed record overwrites its row. Holds for tables with a primary or unique key; a table without one appends duplicates |
| Destination `OrdersByKey` | not claimed | An upsert keeps only the last record per key, so the stored data cannot show write order |
| Destination schema evolution | not claimed | A field without a column fails the write only when it is in the first record of a batch; in a later record it is dropped ([#222](https://github.com/ConduitIO/conduit-connector-mysql/issues/222)) |

The suite drives the connector in process. The source's records are decoded from Avro with the
schema named in their metadata before the suite compares them, as Conduit's destinations do.

The Docker compose file at `test/docker-compose.yml` can be used to run the required resource locally. It includes [adminer](https://www.adminer.org/) for database management.

Use the `TRACE=true` environment variable to enable trace logs when running tests.

`test/chaos` kills the source with SIGKILL, as a real process, mid-snapshot, mid-checkpoint, at the
snapshot/CDC boundary, twice inside one large binlog statement and at a random instant, and checks that
nothing acked was lost or read again and that positions never moved backwards. It is behind a build tag:

```sh
go test -race -count=1 -tags chaos ./test/chaos/
```
