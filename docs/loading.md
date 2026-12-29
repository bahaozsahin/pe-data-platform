# How loading works

The technical details behind moving SEC files into Postgres, for anyone changing or debugging the
loader. Start with the [architecture](architecture.md) for the big picture.

In short, for each month or quarter:

1. **Download** each unseen revision. Keep the previous ZIP when an archive is republished.
2. **Convert** its tables to Parquet and record a checksum and row count for each.
3. **Compare** those checksums with what Postgres already holds, and plan only the differences.
4. **Create** any missing tables or columns.
5. **Replace** rows for that period in the changed tables. A query sees either the old
   or new state of the period. Other periods commit separately.
6. **Record** what was written, and from which file, in that same transaction.

## Keep every version

### Revision history

The [audit migration](../db/migrations/20261220200506_warehouse_revision_audit.sql)
creates the `bronze` and `staging` schemas. The [schema manager](#schema-locking-and-recovery)
creates bronze tables from published manifests. dbt creates the staging tables. The
`warehouse` role owns both schemas. BI access remains limited to `marts`.

**Archive identity.** The normalized version still determines the raw path. Store
the public URL and original marker separately so the source evidence survives normalization.

| Source | Version input | Original marker | `source_modified_at` |
|---|---|---|---|
| ADV | Digits from `uploadedOn` plus size | `uploaded_on` | Only when the timestamp specifies an offset |
| Form D | Normalized ETag, falling back to Last-Modified | `etag` or `last_modified` | Parsed Last-Modified with timezone, even if the ETag identifies the revision |

For Form D the archive GET must return the same marker type and exact value as the
discovery HEAD. Both use ETag first, including weak tags, then Last-Modified. Even
`"a:b"` and `"a-b"` are different despite sharing a normalized version. With a matching
ETag, the GET supplies the modification time, which can be unknown. A marker match
identifies the upstream revision. SHA-256 records the actual bytes received.

If the marker changes or disappears, `RevisionMismatch` stops the download before
reading the body. Nothing is uploaded or inserted for that attempt. Run the full
Form D job again to discover the current revision. Retrying the stale request alone
cannot establish a new identity. ADV keeps its catalogue timestamp and size check.

Discovery rejects distinct known markers that normalize to the same file and version.
Raw writers lock the object key and recheck ingestion state before uploading. The
archive checksum and raw key identify the bytes. `download_run_id` and `bronze_run_id`
link the two lake stages to Dagster. An unchanged rerun preserves both IDs. Older rows
keep unknown provenance as NULL and continue to use their existing version for deduplication.

**Warehouse history.** The loader appends a load record after reconciliation in
the same transaction as the physical changes. Each record points to
the exact archive, with a Dagster run ID, start and completion times, verified row and
table counts, and reason (`initial`, `revision`, `replay` or `repair`). Failed attempts remain in
Dagster. The view orders successful loads by completion time, then load ID to break ties.
A pending download or rolled-back replacement cannot change the current revision.

### Table manifests

The [manifest migration](../db/migrations/20261221093219_bronze_table_manifest.sql) keys
each entry by `(source, file_name, version, table_name)`. The first three fields reference
the archived ZIP. The entry retains its member name, ordered source headers, accepted and
rejected counts, object keys, checksums, recording time and Dagster run ID. Entries with
`manifest_origin='reconstructed'` come from the upgrade of an installation older than v1.0. The warehouse
role has the same append-only grants here as on load history.

### Revision-specific publication

The [publisher](../src/pe_platform/bronze.py) uses keys from the
[manifest builder](../src/pe_platform/manifest.py).

```text
bronze/{source}/{table}/period={p}/version={v}/file={archive}/data.parquet
rejects/{source}/{table}/period={p}/version={v}/file={archive}/rejects.json
```

Percent-encode the table, version and archive filename as individual path components.
Retain all revisions. Two archives with the same period and version can have different
filenames. Publish a revision by committing its complete manifest and lake completion
state together after all writes succeed. The loader reads only committed inventories.
The [publication migration](../db/migrations/20261221142003_bronze_publication.sql)
distinguishes three states in `ops.ingestion_file`.

| Bronze completion | Table count | Action |
|---|---|---|
| NULL | NULL | Process every pending revision, including intermediate deliveries. |
| Set | NULL | Converted before v1.0. Stop with an error until it is [upgraded](operations.md#upgrade-an-old-installation). |
| Set | Positive | Skip publication. Check manifest totals against recorded table, accepted and rejected counts. |

A dedicated session takes a `bronze:{source}:{period}` advisory lock and rechecks the
archive. With no transaction open during object I/O it verifies ZIP size and SHA-256,
checks member names and uploads one table at a time. A short transaction inserts the
whole inventory and updates the archive. Closing the session releases the lock.

Readers join the current view to the manifest on source, file name and version in
one query. They can finish reading the returned immutable keys even after a replacement
commits. A failed run may leave unpublished objects. A retry can regenerate these
without changing any committed revision. Never infer publication from a bucket listing.
When downloads tie, filename and version break the tie deterministically. This ordering
describes observation by the platform. The SEC's publication chronology may differ.

### Checksum format v1

The archive SHA-256 covers ZIP bytes. The following checksums cover parsed text.

1. For accepted rows, exclude `_source_file`, `_source_version` and `_period`. Reject
   source headers that collide with these reserved names. Sort the remaining names by
   Unicode code point and reorder values with them. Keep the original header order in
   `column_names` for separate schema comparisons.
2. Encode each field as an eight-byte signed big-endian UTF-8 byte length followed by
   its exact bytes. NULL has length −1 and no payload. Empty text has length zero.
   Preserve whitespace, leading zeros and Unicode representation.
3. Hash each encoded row with SHA-256. Sort the binary digests lexicographically,
   retaining duplicates. Row order, Arrow chunk boundaries and Parquet compression
   have no effect. Only the current table's row digests need to be sorted.
4. Hash the concatenation of ASCII `bronze-v1:content`, a zero byte, column count,
   encoded sorted names, row count and sorted binary digests. Counts are unsigned
   eight-byte big-endian integers. Store the lowercase hexadecimal SHA-256. Header-only
   tables still include their schema.
5. Hash rejects separately using `bronze-v1:rejects`, zero columns and no header.
   Preserve field order within each malformed row. With zero rejects both the reject
   key and digest are NULL.

Changing these rules requires a new `checksum_version`. Compare only compatible versions.
An incompatible or missing checksum cannot establish that source data changed.

## Decide what to load

### Warehouse assets

`pg_bronze_form_adv` and `pg_bronze_form_d` run last in their source's job and call the
[load manager](#load-locking-and-replanning) once per pending period, oldest first.
A period is pending when its newest published revision has no row in
`ops.warehouse_load`. The history is the only state, so an interrupted run resumes
with the remaining periods.

This keeps a deliberate replay or repair in place until a newer revision is
published. An ordinary manual load still moves the period to the newest revision.

Each period commits on its own. If one fails, load the others, then fail the
asset and name each failed period with a safe error. Metadata reports periods
loaded, load IDs, verified, copied and deleted rows, replaced and reused tables,
downloaded files and elapsed time. Per-period figures are in the run log.

Periods without published manifests are not pending.

### Manual bronze loading

The unscheduled [warehouse job](../src/pe_platform/assets/warehouse_load.py)
exposes `warehouse_bronze_load_job` with one op, `load_bronze_period`.
Require a source and valid period. Omit both archive fields for latest or
supply both for replay. Set `repair` for a [forced repair](#forced-repair) instead. The [default preview](operations.md#load-a-bronze-period)
reads metadata only. A blocked schema fails the preview.

Apply passes the Dagster run ID to the load manager. The op adds no retries.
Summary metadata includes actual revision, load IDs, writes, plan and file
preparation times, transaction stages, retries and recovery. Download counters
cover completed preparations across attempts. Stage timings overlap with
their enclosing totals. Table detail remains in PostgreSQL. Expose unresolved
candidate IDs, error classes, and planning and lock messages. Never log driver
or storage messages or source rows.

No schedule invokes this job. Use it for previews,
replays and repairs.

### Bronze load planning

The [planner](../src/pe_platform/warehouse/planner.py) exposes
`dry_run(source, period, *, replay=None)` and a [JSON preview](operations.md#preview-a-bronze-load).
One read-only, repeatable-read transaction pairs the latest published lake revision
or explicit filename and version with the current successful warehouse load for
that source and period. A pending download cannot displace a published target.

Validate both inventories with `ops.compare_bronze_revisions`, then check previous
table counts, row totals and the recorded physical writer before returning a plan.
Missing evidence blocks even an ordinary rerun. The same confirmed identity gives
an archive-level `noop` with no actions. A distinct identical reissue still needs
confirmation. Explicit replay compares the selected archive against the current load.

The frozen plan carries the baseline load ID, both archive identities and ordered
table actions with reasons, manifest headers, checksums and Parquet keys. New tables
use `insert` even when empty. An incompatible checksum or changed column set requires
replacement for populated tables. Identical accepted data can be reused across
reject and column-order changes. Only reuse carries a prior physical load ID.

Estimate row writes as deletes plus copies. Compare with deleting all previous
rows and copying all incoming rows. A zero denominator gives a NULL percentage.
These estimates exclude schema changes, WAL and elapsed time. Physical row
verification belongs to the loader. It must replan under its period lock before
execution because a preview reserves no warehouse state.

### Load strategy

Selective loading is the only production strategy, based on the
[measured results](verification.md#loading-only-what-changed). The tools that compared it with full
replacement were removed after v1.0. They remain in the [v1.0.0 tag](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/scripts/benchmarks/README.md).

## Create the tables

### Bronze schema planning

Before returning even a data `noop`, inspect the union of the incoming and previous
tables for this period. The [catalog reader](../src/pe_platform/warehouse/catalog.py)
uses bulk queries in the load planner's read-only snapshot. It reads the bronze
namespace, live columns and indexes, then combines schema events and successfully
loaded manifests across periods and revisions. A published manifest alone requests
a schema. An audited creation or successful load establishes what must still exist.

The [schema planner](../src/pe_platform/warehouse/schema.py) checks three contracts.

| Object | Required state |
|---|---|
| Table | An ordinary table named `{source}__{table_name}` in `bronze`. A new name must be free across tables, indexes, other relations and planned objects. |
| Columns | Source fields are nullable `text`. All three lineage fields are `text NOT NULL`. Defaults, generated values and identities are incompatible. Match by exact name regardless of physical order. |
| Period index | A live, valid, ready, non-unique B-tree on `_period` only. No predicate, expression or included columns. Honor the audited name when present. |

Preserve case, spaces, quotes and punctuation for quoted identifiers. Reject blank,
NUL-containing or overlength names, duplicate headers and collisions with lineage or
Postgres system columns. Measure UTF-8 bytes against `max_identifier_length`. Only
generated index names may be shortened. If `{table}_period_ix` exceeds the limit,
shorten the table prefix at a character boundary and append an underscore, the first
16 hex characters of the full physical name's SHA-256 and `_period_ix`. Check the
result for collisions. The executor quotes each identifier separately.

For each table in name order, propose creation with all headers in manifest order
or additions in incoming order, followed by any new index. Keep omitted columns
for historical rows and report them in `retained_columns`. A removed table still
needs inspection for period deletion but receives no additions. Never infer renames.

Missing established objects, untracked objects on a target table, incompatible
definitions and name conflicts block the entire plan. Report all issues with
expected and actual state and available change IDs. Withhold schema actions, even
if another table would be safe. Data estimates remain informational.

### Bronze schema execution

The [internal executor](../src/pe_platform/warehouse/prepare.py) takes an idle
warehouse connection, source, period, run ID and optional replay revision. It
rebuilds the entire plan in a fresh read-only snapshot on that session and pins
the selected filename and version for this attempt. A blocked plan fails before
any DDL. A ready plan returns no event IDs and writes nothing.

Each physical table gets its own top-level transaction. An outer transaction
would turn these boundaries into savepoints and keep earlier tables locked.
The executor rejects that case. Each table transaction follows these steps.

1. Set local limits of two seconds per lock wait and 30 seconds per statement.
   Read the pinned manifest even when the data outcome is `noop`.
2. Build the [quoted DDL and audit definition](../src/pe_platform/warehouse/ddl.py)
   together. Only table creation, nullable text additions and regular period
   index creation are supported. Unexpected conflicts fail the transaction.
3. Execute each statement and insert its event with the supplied run ID and
   elapsed DDL time in milliseconds, including lock waits. Postgres sets the
   event timestamp. The audit insert and verification time are excluded.
4. Read back the table, index and history on the same connection. The schema
   planner must report `ready`. A newly created table must also match the exact
   header and lineage order recorded at creation. Then commit and collect its IDs.

Failure rolls back all changes and events for that table and stops the attempt.
Earlier commits remain visible. Replanning skips those objects. This boundary
applies only to schema preparation. Data is replaced later, in one
[transaction per period](#atomic-period-loads).

### Schema locking and recovery

The [schema manager](../src/pe_platform/warehouse/manager.py) pins the requested
revision or resolves the latest published filename and version once before lock
acquisition. A newer publication during backoff cannot redirect the run. An
explicit replay names its own revision.

Each attempt opens a dedicated autocommit connection and asks for the session advisory
lock `warehouse:bronze:schema` four times a second for up to 20 seconds. The slowest
real load held it for 10 seconds. Polling is deliberate: a waiting exclusive request
would turn away every new loader. All managed tables and indexes share one namespace.
The lock spans the executor's fresh planning snapshot, independent table commits and
final catalog check. Closing the connection releases it before
backoff. Previews and ordinary readers do not acquire this lock. PostgreSQL still
takes physical locks for DDL, and manual changes can bypass advisory locking.

Allow three execution attempts total. Retry contention, deadlocks, serialization
failures and transient connection errors. Wait one second then two seconds, each
with up to 500 ms of jitter. Connection setup has a five-second timeout. Each
session limits lock waits to two seconds and statements to 30 seconds. Cancellation,
statement timeout, drift, permission and constraint errors stop execution.

Immediately before committing a table, keep its returned event IDs pending until
Postgres acknowledges the commit. After a disconnect, reacquire the lock and
check those IDs against the run ID, source, filename and version.

| Evidence | Recovery |
|---|---|
| All pending IDs present | Verify the physical catalog. |
| None present | Replan from current history. Skip compatible work committed by another run. |
| Partial transaction, missing confirmed IDs or physical drift | Stop for investigation. |
| Last execution attempt ends with pending IDs | Allow one fresh read-only reconciliation session. Fail explicitly if the outcome cannot be established. |

Success requires the pinned schema plan to be `ready` with no outstanding actions.
The [ledger](#bronze-schema-audit) holds every committed change with its run ID and duration.

### Bronze schema audit

The [schema audit migration](../db/migrations/20261222203019_warehouse_schema_change.sql)
creates an empty, append-only ledger for source-driven changes. dbmate manages the
ledger itself. The schema executor writes each event in the same transaction
as its DDL. A failure rolls both back. Schema preparation can succeed before a data
load fails, so the ledger has no dependency on `ops.warehouse_load`.

Each event references the exact published `ops.bronze_table` entry by source, filename,
version and logical table. The target is `bronze.{source}__{table_name}`. The event
records its own Dagster run ID, database timestamp and duration in milliseconds.
[Join the event to its manifest](operations.md#audit-bronze-schema-changes) to recover
the original inputs and distinguish the publishing run from the schema change.

| Change type | Object name | Required JSON definition |
|---|---|---|
| `create_table` | Physical table name | `source_columns` in manifest order, `source_type` of `text` and `lineage_columns` in order `_source_file`, `_source_version`, `_period` |
| `add_column` | Exact source header | `column` matches `column_name` and appears in the manifest, `data_type` is `text` and `nullable` is true |
| `create_index` | Physical index name | `method` is `btree`, `columns` contains only `_period` and `unique` is false |

Only column additions set `column_name`. The database checks the complete JSON
definition. Relation names are unique across the bronze schema. Each physical table
can have one managed period index and one addition per column across all deliveries.
Initial headers cannot be added again. A prior column or index event also establishes
that the table already existed. The [catalog inspector](#bronze-schema-planning)
checks physical drift separately.

The manifest foreign key needs a row lock under the owner role. A column-level
`UPDATE` grant on `ops.bronze_table.run_id` permits the lock. A statement trigger
rejects actual updates. The schema ledger denies update, delete and truncate.
Use a forward migration for corrections. Downgrading would discard audit history.

## Write a period

### Parquet input preparation

The [input reader](../src/pe_platform/warehouse/inputs.py) takes a load plan and
prepares local files before the period transaction. It rejects blocked schemas
and unsupported incoming checksum versions. A version change can trigger replacement
only if the reader understands the incoming version.

Download only `insert`, `replace` and `clear` inputs, including header-only files.
Check each manifest key against the publisher's [revision path](#revision-specific-publication)
before any download. This also identifies empty inputs that lack row-level lineage.
Reuse, removal and ordinary no-op plans need no files. The reader never creates
a bucket, lists objects or falls back to a period-only key.

Validate one table at a time. Require the exact ordered text headers followed by
`_source_file` and `_source_version`. Check both values on every row, reject NUL
characters that PostgreSQL text cannot store, and verify the accepted count and
[content checksum](#table-manifests). The writer supplies `_period`.

`prepare_inputs(plan)` yields the full set of paths keyed by logical table, the
original plan, compressed bytes and separate download and validation times.
Paths use generated names in a private temporary directory. Leaving the context
removes the directory, including on a failed download, validation or consumer
error. No warehouse transaction or audit entry is created. See the [ADV measurements](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md#adv-input-verification).

### Load locking and replanning

Use [`manage_load(source, period, run_id, *, replay=None)`](../src/pe_platform/warehouse/load_manager.py)
for coordinated loads. Preview the plan, run the [schema manager](#schema-locking-and-recovery)
if required and validate local files before taking either load lock. DDL targets
the previewed revision. An ordinary data load still follows the latest publication.

On a dedicated autocommit session, take two session advisory locks in order.

1. Shared `warehouse:bronze:schema` allows concurrent loaders and excludes managed DDL.
2. Exclusive `warehouse:bronze:load:{source}:{period}` admits one writer for that period.

The first is asked for repeatedly for up to 20 seconds, so a load waits for new tables
instead of failing. The second is tried once per attempt. Keep the same session for a
fresh read-only plan and the separate atomic transaction. Closing it releases both locks on
success, conflict or failure. Connection setup allows five seconds, physical
lock waits two seconds and statements 120 seconds by default (`statement_timeout_ms`).
Ordinary readers and lake publishers do not acquire these locks. Manual SQL can bypass them.

The locked snapshot fixes the target for this transaction. A later publication
remains eligible for the next run. Explicit replay keeps its requested archive
but always compares against the current warehouse load and physical suppliers.

- If a competitor already confirmed the target, an ordinary load becomes a no-op.
- Bind only the files needed by the fresh plan. Match source, period, revision,
  table, key, ordered columns, row count, checksum version and digest.
- If DDL or different files are needed, close the session and discard the
  temporary files before preparing again.

### Physical row reconciliation

The [reconciler](../src/pe_platform/warehouse/reconcile.py) runs inside the caller's
transaction with a ready schema plan. It only reads Postgres. It cannot reserve a
baseline against concurrent writers. The [load manager](#load-locking-and-replanning)
reserves the period before taking the authoritative planning snapshot.

Before the first write, `verify_baseline(conn, plan)` reads the current warehouse
revision and its table audit in one query. Require the planned load ID and archive
identity, even on a replay of the same archive. Only a
[forced repair](#forced-repair) skips this baseline check. Check the audit totals, previous
table membership, per-table counts and retained supplier IDs. An ordinary `noop`
stops after the metadata checks.

For each action, count rows for the requested `_period` and count mismatches in
`_source_file` or `_source_version` in the same scan. Resolve the previous supplier
from `ops.current_warehouse_table` even for tables about to be replaced, cleared
or removed. If A wrote the rows and B confirmed them, the next replacement must
find A's lineage. An insert requires an empty period, including after removal.

Only after every table passes does the caller receive the ordered baselines.
After each action, `verify_result(conn, baseline)` checks the expected count and
the incoming revision for new rows or the original supplier for reused rows.
Cleared, removed and header-only results must be empty. A physical mismatch
reports the source, period, table, stage and counts without exposing filing values.
The caller must roll back on failure. Changes to other values that preserve counts
and lineage require [deep verification](#deep-verification).

### Selective period writes

Call [`write_period(conn, prepared)`](../src/pe_platform/warehouse/writer.py)
inside the prepared files' lifetime and an active transaction. Check the exact
file inventory, including header-only files, then verify every baseline before
the first write. Execute actions in plan order. Delete existing rows only for
`replace`, `clear` and `remove`, with a bound `_period` predicate. Require the
affected count to match the verified baseline, except in a [forced repair](#forced-repair).

For populated inserts and replacements, stream single-threaded Parquet batches
of up to 4,096 rows through psycopg `COPY FROM STDIN` and `write_row()`. Quote
the ordered manifest headers and lineage identifiers explicitly. Append the
period to each row. Retained columns absent from this revision receive NULL.
Require agreement between expected, submitted and server-reported COPY counts.

Check the resulting rows after each action, including reuse. Return the baseline,
actual deletes and copies, verified rows and elapsed milliseconds per table.
Timing includes the final check and excludes the initial baseline pass. The
writer never commits. The coordinator owns the transaction.

### Atomic period loads

[`execute_load(conn, prepared, run_id)`](../src/pe_platform/warehouse/loader.py)
requires an idle session and a nonblank run ID. This keeps the commit boundary
at the outermost transaction. The caller prepares schemas and files separately
and must hold the coordination locks through transaction exit.

After physical verification, the [audit code](../src/pe_platform/warehouse/audit.py)
checks every result against the ordered plan. It compares verified rows and
incoming table count with the exact published archive in `ops.ingestion_file`.
The table count includes empty tables and excludes removals. The row total
excludes rejects. After inserting the parent, the loader inserts all actions
in one statement so the inventory trigger runs once per batch. It returns
success only after the deferred checks and commit succeed. Errors before commit
roll back data and audit together. Prior schema changes remain committed.

PostgreSQL supplies the transaction start and records `completed_at` at parent
insertion. Monotonic elapsed times separate writing and reconciliation from
archive checks and audit SQL. Total transaction time includes commit. If the
commit acknowledgement is lost, retain the candidate load ID and raise
`UncertainLoadCommit`. Reusing unresolved progress blocks another attempt.
The [load manager](#uncertain-load-commits) resolves this exception on a fresh session.

### Table load audit and physical provenance

The [table audit migration](../db/migrations/20261222193303_warehouse_load_table.sql) adds
`ops.warehouse_load_table` with key `(load_id, table_name)`. The loader
reconciles the physical data, then inserts
the parent and all actions in that same transaction. An ordinary no-op rerun writes
neither. A new delivery with identical accepted content still records its confirmation.

| Action | Meaning | Physical load |
|---|---|---|
| `insert` | First appearance or return after removal. Copy the incoming rows. | This load if populated |
| `replace` | Delete the prior rows and copy the incoming nonempty table. | This load |
| `reuse` | Verify retained rows without deleting or copying any. | Original writer if populated |
| `clear` | The table remains in the manifest with zero rows. | NULL |
| `remove` | The incoming manifest omits a previous table. Delete its period. | NULL |

Every action records a reason, elapsed milliseconds, previous, expected and verified
counts, and actual rows deleted and copied. Absent sides count as zero. Parent
`rows_loaded` sums verified rows, including reused rows. `tables_loaded` counts the
incoming tables, including empty ones and excluding removals.

`ops.expected_load_tables` compares the target with the preceding successful **warehouse**
load for that period using the [revision comparison](#comparing-revisions) function.
Insert checks require matching manifest counts and table membership. Reuse requires
compatible checksums, equal accepted content, column membership and row count. Reject
or header-order changes alone allow reuse. A deferred check at commit rejects missing
actions, inconsistent totals and backdated loads. These checks validate audit claims
against metadata. [Physical row reconciliation](#physical-row-reconciliation)
checks what is actually stored in bronze.

When A writes rows and B and C reuse them, C's `physical_load_id` points directly to A.
Keep A's `_source_file` and `_source_version` on those rows. The
[current table view](operations.md#audit-warehouse-loads) exposes C as the confirming
archive and A as the supplier. The view includes empty tables and omits removals.

Both audit tables deny deletes, truncation and table-wide updates. The owner also
runs the loader, so foreign-key row locks require a column-level update grant on
`load_id`. Statement triggers reject actual updates. An administrator or table owner
can still alter these protections.

## Recover from failures

### Load retries and execution metadata

The [retry policy](../src/pe_platform/warehouse/retry.py) gives the load manager
three attempts total. A changed plan requiring new preparation consumes one
attempt and restarts immediately. For advisory contention, physical lock timeout,
deadlock, serialization failure or a recognized transient connection error,
close both contexts before waiting. After attempt one wait one second, after
attempt two wait two seconds, each with up to 500 ms of jitter. Start each
write attempt from a fresh preview and retain any explicit replay target.

The schema manager owns its own budget. An exhausted DDL operation, invalid
input, schema drift, cancellation, statement timeout or constraint failure
stops the load. A cleanup error after acknowledged success never triggers
another write. A missing acknowledgement requires reconciliation first.

`ManagedLoadResult` retains the final transaction's actions, timings and ID.
It adds the selected revision, attempts, conflicts, forced replans, scheduled
backoff, cumulative file preparation time and total elapsed time. Row and
table counters cover the successful attempt only. A no-op verifies metadata
and reports zero physical work. See [retry measurements](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md#load-retry-verification).

### Uncertain load commits

Before leaving the transaction, keep the candidate ID, run ID, locked plan,
verified actions and completed stage timings in memory. On a lost reply,
close the failed session. Begin the next attempt with a [read-only probe](../src/pe_platform/warehouse/recovery.py)
on a fresh connection. Reacquire both locks **before** taking the repeatable
read snapshot so an unfinished transaction cannot look like a rollback.

Look up the exact historical load ID. Match the source, period, archive,
run, reason, totals and predecessor in warehouse completion order. Check
every table's action, reason, counts, writes, supplier and recorded duration.

| Evidence | Decision |
|---|---|
| Matching and still current | Recheck physical counts and lineage, then return the original result. |
| Matching but superseded | Report both load IDs. Leave the successor's rows intact. |
| Absent under lock | Clear the candidate and replan if an execution attempt remains. |
| Conflicting audit or physical evidence | Fail immediately for investigation. |
| Probe cannot establish the outcome | Retain the ID in the error after bounded retries. |

The three attempts include recovery. A remaining candidate permits one
final read-only probe. Proven absence then raises `LoadNotCommitted`.
Unavailable evidence raises `UnresolvedLoadCommit`. Neither permits a fourth
write. Report probe count and elapsed time, recovery status, the observed
current ID and supersession. A recovered load has unknown `transaction_ms`
because the client missed commit completion. [Tests](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md#commit-recovery-verification)
cover a surviving worker. [Killed workers](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md#integrity-and-recovery-verification)
are tested separately. A process crash loses the in-memory candidate, so
follow the next section.

### Repeated requests after a worker crash

**Decision:** do not add a request ID or automatic deduplication. Each load already
commits its Dagster run ID with the data. After a crash,
[look up the failed run](operations.md#check-a-load-after-a-crash) before repeating
a replay or repair.

Worker processes were killed just before and just after commit on synthetic data,
then the request was repeated.

| Crash and repeated request | Result |
|---|---|
| Replay, before commit | Nothing was saved. The repeat runs normally. |
| Ordinary load, after commit | The repeat is a `noop`, or loads a newer publication. |
| Repair, after commit | The repeat rewrites the loaded revision again and adds a history row. |
| Replay, after commit | The repeat reuses every row and adds a history row. |
| Replay, after commit, then a newer load | **The repeat moves the period back to the replayed revision.** |

Only the last case can undo newer work. It needs a crash after commit, another
load and an operator who repeats the replay without checking. Replays are manual,
name their archive and have no automatic retries. The lookup covers this case. A
request ID would need a new column, a uniqueness rule and a value that operators
reuse correctly. It could also block an intentional second replay.

Revisit this before anything automatic can repeat a replay, such as run retries,
a schedule or another service. Start with Dagster's root run ID, which re-executions
share, and check it under the period lock before writing.

## Check and repair

### Deep verification

Call [`verify_period(source, period)`](../src/pe_platform/warehouse/verify.py) to
recompute every table of the loaded revision from PostgreSQL, including rows reused
from earlier loads. Compare with the manifest of the confirmed revision, not a newer
publication. One read-only repeatable-read snapshot covers the whole period, so a
concurrent load cannot mix revisions. Stream rows through the
[v1 content checksum](#checksum-format-v1) and never print source values.

| `issue` | Meaning |
|---|---|
| `columns` | A manifest column or the whole table is missing, or not `text`. |
| `checksum_version` | The manifest uses another checksum version, so content is not compared. |
| `row_count` | The period has more or fewer rows than the manifest. |
| `lineage` | Rows name a file or version other than their audited supplier. |
| `retained_values` | A column absent from this revision holds values. |
| `content` | The values differ from the manifest, even with the same row count. |
| `unexpected_rows` | A table outside the loaded revision has rows for the period. |

Verification changes nothing. Ordinary loads compare metadata, so they return `noop`
or reuse the damaged rows. Use a [forced repair](#forced-repair) to replace them.

### Forced repair

`manage_load(..., repair=True)` rewrites every table of the **loaded** revision from
its published Parquet, even if a newer revision is available. It does not depend on
the verification result. Use the same preparation, locks, retries and atomic
transaction as other loads. Files must match their manifest checksums before any
delete, and a failure leaves the damaged rows and history unchanged.

A repair skips the baseline row check, because damaged counts or lineage would fail
it. It still checks the result of every table. The audit records load reason `repair`
and action reason `forced_repair`. `previous_row_count` keeps the audited count while
`rows_deleted` holds the actual deletes, so the two can differ. The
[repair migration](../db/migrations/20261226120000_warehouse_repair.sql) allows this
difference only for that action reason. The repaired load supplies all populated tables.

A repair cannot fix these cases:

- A missing or altered table or column blocks the schema plan.
- Rows in a table outside the loaded revision (`unexpected_rows`) stay in place.
  The audit cannot record them, so inspect and delete them manually.
- Missing or changed Parquet files stop the repair before any write.

### Comparing revisions

The [comparison migration](../db/migrations/20261222191249_revision_comparisons.sql)
adds two ordinary views over Postgres metadata. [Audit queries](operations.md#audit-revisions)
need no lake reads or refresh job. Within each source and period, number **all** downloads
oldest first, breaking ties by descending filename and version. This reverses the current
lake view's order. A pending or incomplete predecessor remains visible. A warehouse
replay never reorders the downloads. Use the full archive key for identity.

`ops.revision_history` shows both archive keys, raw paths, ZIP hashes, source modification,
download and conversion times, row deltas and table counts by outcome. The latest download,
current published lake revision and current warehouse revision can be three different rows.
`successful_load_count` and `last_loaded_at` cover all successful loads of that exact archive,
including replays. The comparison status is `initial`, `compared`, `incomparable` if any
shared table has incompatible hashes, or `unavailable` for a gap.

`ops.revision_table_changes` calls the same function as the load planner.
Its `previous_manifest` and `current_manifest` fields are complete `ops.bronze_table`
records, including object keys, hashes, ordered headers, recording times, origins and run IDs.
Missing sides are NULL. A digest difference identifies an affected table. Locating
individual corrected business records requires examining the archived data.

| Table outcome | Evidence |
|---|---|
| `initial` | First complete baseline requested with both previous identifiers NULL. Deltas are NULL. |
| `added`, `removed` | Table present on one side of a valid pair. Count the absent side as zero for signed deltas. |
| `changed` | Accepted checksum, rejects, row count, column membership or column order differs. |
| `unchanged` | All comparable evidence agrees, even if the ZIP bytes differ. |
| `incomparable` | Checksum versions differ. Hash flags are NULL. Schema and row counts remain observable. |
| `unavailable` | Invalid pair or incomplete inventory. Return one row with NULL table name, flags and deltas. Summary change counts are NULL. |

For shared tables, `schema_changed` compares column names as a set. `column_order_changed`
reports a permutation of that same set. The accepted digest includes the schema.
Check `rejects_changed` independently because reject-only corrections can reuse accepted rows.

Call `ops.compare_bronze_revisions(source, previous_file, previous_version, file, version)`
for an explicit pair. Require the same period and reconcile each inventory against its
committed table count and accepted and rejected totals. The loader must stop on
`unavailable` and reload `incomparable` tables. If Postgres skipped B between A and C,
history compares B to C while the loader compares A to C. This also supports reverse replays.

### Comparing rows

`python -m pe_platform.warehouse.compare` explains a changed table row by row. It takes the
revision pair from `ops.revision_table_changes`, reads both archived Parquet files, verifies
their checksums and matches rows by key. It writes nothing, needs no earlier load and does
not touch the warehouse tables.

- Covers the three staged Form D tables, whose keys were checked on real data. Other changed
  tables, and added or removed ones, are listed under `not_compared`.
- Reports upstream names and text, before any cleaning.
- A correction changes a row under the same accession number. An amendment is a new filing
  with its own number, so it appears as an inserted key and never as a change.
- Gives no reason for a change, because the SEC publishes none.
- Stops if a key is not unique or a checksum differs.
