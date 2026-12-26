# Architecture

The reference to follow when adding to the pipeline. Items marked *planned* are not built yet;
their contracts below are what to build to. Change this file when a decision changes.

## Principles

1. **Free and open source, one machine.** Everything runs in Docker within ~16 GB.
2. **The lake is the archive, Postgres is the warehouse.** All data after bronze lives in Postgres.
   The pipeline reads the lake for conversion, reconstruction and warehouse loading.
3. **Every step is idempotent.** Data is written first, state last. A rerun after a failure
   finishes the job; a rerun with nothing new changes nothing.
4. **Never lose a row silently.** Malformed rows are quarantined; systematic breakage fails the run.
5. **Type late.** Bronze is all text, exactly as upstream sent it. Typing and cleaning happen in staging.
6. **Pin everything.** Exact versions for Python packages and Docker images.

## Flow

```mermaid
flowchart LR
    subgraph sec["SEC sources"]
        adv["Form ADV<br>monthly"]
        fd["Form D<br>quarterly"]
    end
    subgraph lake["SeaweedFS · bucket lake"]
        raw["raw/<br>immutable zips, every revision"]
        bronze["bronze/<br>Parquet, text, every published revision"]
        rejects["rejects/<br>malformed rows"]
    end
    subgraph pg["Postgres · database warehouse"]
        pgb["bronze.*<br>text columns and period indexes"]
        stg["staging.*<br>typed, cleaned (dbt)"]
        marts["marts.*<br>dimensional model (dbt)"]
        ops["ops.*<br>manifests and audit history"]
    end
    bi["Superset"]

    adv --> raw
    fd --> raw
    raw --> bronze
    raw -.-> rejects
    bronze -->|manifest| ops
    ops -->|manual schema preparation| pgb
    bronze -->|Dagster load| pgb
    pgb --> stg --> marts --> bi
```

Dagster records runs and Postgres records committed changes.
dbt runs inside Dagster through `dagster-dbt`.

## Layers and contracts

| Layer | Where | Written by | Contract |
|---|---|---|---|
| raw | `raw/{source}/period={p}/version={v}/{file}` | `raw_form_*` assets | Byte-exact upstream zip. Never overwritten or deleted. One object per revision. |
| bronze (lake) | `bronze/` [revision paths](#revision-specific-publication) | Bronze assets and backfill | One file per table and archive revision. All columns `string`, upstream names kept, plus `_source_file`, `_source_version`. |
| rejects | `rejects/` [revision paths](#revision-specific-publication) | Bronze assets and backfill | Rows whose field count does not match the header. Clean revisions leave earlier rejects intact. |
| ops | `ops.ingestion_file` | Raw and bronze assets, backfill | One row per (source, file, version). Backfill sets only the manifest table count. |
| ops | `ops.bronze_table` | Bronze assets and backfill | One manifest entry per published archive revision and logical table. |
| ops | `ops.current_bronze_revision` | view | Most recently downloaded published archive per source and period, independent of warehouse load order. |
| ops | `ops.warehouse_load` | [Period transaction](#atomic-period-loads) | One row per successful confirmation or replay. |
| ops | `ops.warehouse_load_table` | [Load audit](#table-load-audit-and-physical-provenance) | One action per load and logical table, including removals. Records verified rows, writes and the physical supplier. |
| ops | `ops.current_warehouse_table` | view | Tables in the current warehouse load with confirming and physical archive identities. |
| ops | `ops.current_warehouse_revision` | view | Most recent successful load per source and period. A period with no loads has no row. |
| ops | `ops.revision_history` | view | One row per download with its predecessor, change counts and lake and warehouse state. |
| ops | `ops.revision_table_changes` | view | Per-table evidence for consecutive downloads, or an explicit gap when comparison is unavailable. |
| ops | `ops.schema_migrations` | dbmate | One row per applied warehouse migration with version, application time and database role. |
| ops | `ops.warehouse_schema_change` | [Schema executor](#bronze-schema-execution) | One committed table, column or index creation per managed object, linked to the manifest that required it. |
| bronze (Postgres) | `bronze.{source}__{table}` | [Schema job](#manual-schema-preparation) and [period writer](#selective-period-writes) | Nullable text headers, required text lineage and a period index. Loaded by the [source assets](#warehouse-assets) or manually. |
| staging | `staging.stg_{source}__{entity}` | [dbt](#staging-models) | One model per bronze table worth using. Typed, renamed to snake_case, trimmed, blank strings to `NULL`. No joins across sources. |
| intermediate *planned* | `staging.int_{name}` | dbt | Joins and dedup needed by more than one mart. Only when reused. |
| marts | `marts.dim_*`, `marts.fct_*` | [dbt](#form-d-marts) | Star schema for BI. Readable by role `bi_reader`. Every table has a documented grain and a tested key. |

## Warehouse migrations

`docker/postgres/init.sh` provisions roles and databases on a new volume. Once Postgres
is healthy, Compose runs the one-shot `migrate` service as `warehouse`. Its search path
puts dbmate's ledger in `ops`. Both Dagster services require a successful migration exit
before startup. Dagster and Superset manage their own metadata databases separately.

The [baseline](../db/migrations/20261220000100_warehouse_baseline.sql) creates the original
warehouse objects on fresh installations. On older volumes it reuses the ingestion table,
checks the insert columns and conflict key, and retains existing records. It refuses a
destructive downgrade. The ledger timestamp records adoption on these installations.

Each SQL file runs in a transaction. Strict ordering rejects late additions with older
version numbers. CI checks that merged migration files stay unchanged, applies the
migrations twice, checks BI grants and exercises rollback. Correct deployed schema
changes with new files. See the [migration commands](operations.md#warehouse-migrations).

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

## Revision history

The [audit migration](../db/migrations/20261220200506_warehouse_revision_audit.sql)
creates the `bronze` and `staging` schemas. The schema job creates bronze tables
from published manifests. dbt creates the staging tables. The
`warehouse` role owns both schemas. BI access remains limited to `marts`.

**Archive identity.** The normalized version still determines the raw path. Store
the public URL and original marker separately so the source evidence survives normalization.

| Source | Version input | Original marker | `source_modified_at` |
|---|---|---|---|
| ADV | Digits from `uploadedOn` plus size | `uploaded_on` | Only when the timestamp specifies an offset |
| Form D | Normalized ETag, falling back to Last-Modified | `etag` or `last_modified` | Parsed Last-Modified with timezone, even if the ETag identifies the revision |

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
applies only to schema preparation. Data replacement remains a separate
source-period transaction in PR 4C.

### Schema locking and recovery

The [schema manager](../src/pe_platform/warehouse/manager.py) pins the requested
revision or resolves the latest published filename and version once before lock
acquisition. A newer publication during backoff cannot redirect the run. An
explicit replay is identified separately in the result.

Each attempt opens a dedicated autocommit connection and tries the session advisory
lock `warehouse:bronze:schema` without waiting. All managed tables and indexes share
one namespace. The lock spans the executor's fresh planning snapshot, independent
table commits and final catalog check. Closing the connection releases it before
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
| All pending IDs present | Count the recovered commit and verify the physical catalog. |
| None present | Replan from current history. Skip compatible work committed by another run. |
| Partial transaction, missing confirmed IDs or physical drift | Stop for investigation. |
| Last execution attempt ends with pending IDs | Allow one fresh read-only reconciliation session. Fail explicitly if the outcome cannot be established. |

Success requires the pinned schema plan to be `ready` with no outstanding actions.
Read committed event IDs, change counts and DDL duration from the ledger across
all attempts. Report attempts, lock conflicts, scheduled backoff, recovered commits
and elapsed time separately.

### Manual schema preparation

The unscheduled [Dagster job](../src/pe_platform/assets/schema_prepare.py)
`warehouse_schema_prepare_job` runs one operation, `prepare_bronze_schema`. Require
one source and period, monthly for ADV and quarterly for Form D. Select a published
revision by filename and version together or resolve the latest at launch.
[Preview and apply](operations.md#prepare-postgresql-bronze-schemas) are separate
runs. Pin both fields to apply the revision observed in a preview.

The default preview calls the read-only planner. A blocked schema fails the step
with issue metadata. Apply passes the Dagster run ID to the manager exactly once.
The manager owns the retry budget. Output metadata distinguishes proposed counts
from committed events, elapsed time, contention and recovery. Failures retain
the run ID for audit investigation. The job has no schedule, sensor, lake access
or row-loading side effects.

The [isolated ADV deployment](roadmap.md#adv-schema-deployment) verified 101
table transactions and 202 linked events. Manager time was 746 ms for initial
preparation and a median of 61 ms per month on the 11-month second pass, which
required no DDL. A schema `noop` can coexist with an `initial` data load.

### Manual bronze loading

The unscheduled [warehouse job](../src/pe_platform/assets/warehouse_load.py)
exposes `warehouse_bronze_load_job` with one op, `load_bronze_period`.
Both manual jobs share [period and replay validation](../src/pe_platform/assets/common.py).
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

The [11-month deployment](roadmap.md#full-adv-deployment)
used the CLI in isolation. No schedule invokes this job. Use it for previews,
replays and repairs.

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

Periods without published manifests are not pending. Run the
[manifest backfill](#historical-manifest-backfill) for archives converted before manifests existed.

### Staging models

`dbt_job` runs `dbt build` on the project in [`dbt/`](../dbt). Each model is a table,
rebuilt in full and swapped in when it is complete.

| Model | Grain | Key |
|---|---|---|
| `stg_form_d__submissions` | One filing, new notice or amendment | `accession_number` |
| `stg_form_d__issuers` | One issuer of a filing | `accession_number`, `issuer_sequence` |
| `stg_form_d__offerings` | One filing with its reported amounts | `accession_number` |

- Trim text and turn blanks into `NULL`. Keep every row and its source period, file and version.
- Left-pad CIKs to 10 digits.
- Store an `Indefinite` amount as `NULL` with `is_offering_amount_indefinite`. A zero stays zero.
- Any other text in a number or date column fails the model. The previous table stays in place.
- Leave out free-text explanations, street addresses, phone numbers and fee columns until a mart needs them.

A failed test fails the run and stops the models that depend on the failed one. The
table that failed its test is already replaced, so check the run before using it.
[Unusual values](../dbt/tests/form_d_unusual_values.sql) only warn.

In Dagster, most tests appear as asset checks. Unit tests, source tests and tests across
several models appear as observations or only in the run log. They still fail the run.

### Form D marts

| Mart | Grain | Key |
|---|---|---|
| `dim_issuer` | One company, including those never listed as primary issuer | `cik` |
| `fct_offering` | One filing, new notice or amendment | `accession_number` |

- **Names change.** `dim_issuer` describes a company as in its newest filing. On the same day
  the highest accession number wins. Older names stay in `stg_form_d__issuers`.
- **One primary issuer.** `fct_offering.cik` is the primary issuer and `issuer_count` counts all
  of them. Issuers are grouped before the join, so amounts are never repeated. A filing with no
  primary issuer or several fails a staging test, and the marts are not rebuilt.
- **Two dates.** `filing_date` is when the SEC received the filing. `first_sale_date` can be
  years earlier.

Which filings each measure uses:

| Measure | Filings |
|---|---|
| New notices | `NOT is_amendment` |
| Amendments | `is_amendment` |
| Issuers | Distinct `cik` of the selected filings |
| Reported amount sold | `NOT is_amendment`. An amendment restates the total of its offering. |

`total_amount_sold` is the total since the offering began, not money raised in the quarter.

### Fundraising dashboard

The Superset export in `docker/superset/dashboards/` holds the connection, dataset, charts
and dashboard. Measures are saved in the dataset, so every chart uses the same rule:

| Dashboard measure | Filings |
|---|---|
| New notices, Amendments, Issuers | As in the [table above](#form-d-marts) |
| Median amount sold | New notices that report more than zero |
| Nothing sold yet | Share of new notices that report zero |

- **Zeros are shown apart.** About a quarter of new notices report nothing sold. For private
  equity funds it is half, so a median that includes them would be $0.
- **Quarter** is the SEC data set the filing came in, not the quarter of the first sale.
- **No stored password.** Superset connects as `bi_reader`, which reads only `marts`.
  `superset_config.py` adds the password from `.env` at connect time, so it is never saved
  in Superset or in an export.

### Source period tracking

After `dbt_models`, the `source_periods` check records rows per quarter and the share of
nulls per column for the two newest quarters. It warns when:

| Check | Limit | Seen in 2025-Q1 to 2026-Q3 |
|---|---|---|
| Null share against the quarter before | 10 points | At most 5.6 points |
| Rows against the quarter before | 25% | At most 11% |
| Newest quarter missing | 30 days after it ends | Published after 2 to 8 days. 2025-Q3 carries a later date, 48 days. |

Only the newest quarter is judged, so a known jump stops warning once the next quarter
arrives. A warning never fails the run. Earlier results stay in the check's history in Dagster.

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
error. No warehouse transaction or audit entry is created. See the [ADV measurements](roadmap.md#adv-input-verification).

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

### Load locking and replanning

Use [`manage_load(source, period, run_id, *, replay=None)`](../src/pe_platform/warehouse/load_manager.py)
for coordinated loads. Preview the plan, run the [schema manager](#schema-locking-and-recovery)
if required and validate local files before taking either load lock. DDL targets
the previewed revision. An ordinary data load still follows the latest publication.

On a dedicated autocommit session, try two session advisory locks in order.

1. Shared `warehouse:bronze:schema` allows concurrent loaders and excludes managed DDL.
2. Exclusive `warehouse:bronze:load:{source}:{period}` admits one writer for that period.

Both acquisitions are nonblocking. Keep the same session for a fresh read-only
plan and the separate atomic transaction. Closing it releases both locks on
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
and reports zero physical work. See [retry measurements](roadmap.md#load-retry-verification).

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
because the client missed commit completion. [Tests](roadmap.md#commit-recovery-verification)
cover a surviving worker. [Killed workers](roadmap.md#integrity-and-recovery-verification)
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

### Verifying benchmark baselines

The [benchmark CLI](../scripts/benchmarks/README.md) separates preparation
from verification. Verification refuses missing objects and buckets. Hold
the fixture, shared schema and exclusive period locks across the pending plan
and the repeatable-read evidence snapshot. Use read-only database transactions.
Check publication history and lake bytes, then compare physical counts,
lineage, declared columns, indexes, audit actions and original suppliers
with the scenario. Recompute accepted content checksums one table at a time.

Write a versioned report with normalized dataset, lake, schema, physical,
audit and pending workload sections. Hash each section and the ordered
digest map. Replace generated load IDs with logical step numbers and keep
event order. Local IDs, timings, settings and storage statistics remain
outside logical digests. Publish the complete report to a new path.

[Compare two reports](../scripts/benchmarks/README.md#compare-two-baselines)
offline before admitting a pair. Recompute every digest first. Report logical
equivalence separately from performance comparability, which requires equal
settings, relation sizes and statistics availability. Compare sizes exactly,
since vacuum changes both size and later timings. Require separate projects,
because a workload consumes its baseline.

### Measuring warehouse writes

The [observer](../scripts/benchmarks/README.md) uses read-only connections independent of the
writer. A lightweight query measures availability. For consistency checks,
one statement per sample compares counts and physical suppliers across selected
tables against allowed snapshots. Include the original supplier on reuse and
check the final state after commit or rollback. Report latency percentiles with
sample counts, gaps, timeouts, errors and optional lock observations. Short
waits can fall between samples.

PR 4E.2a adds optional `--confirmations` paired with `--states`. Each sample
checks physical rows, selected table audits, original suppliers and period-wide
audit totals against the confirmed archive in one snapshot. A missing table
and a confirmed empty table are distinct. Pin the old load ID to distinguish
same-archive replays. See the [joint checks](roadmap.md#atomic-load-verification).

The [benchmark tools](../scripts/benchmarks/README.md) generate local synthetic
archives one table at a time. A fixed seed, format version and table sizes define
the baseline. Each scenario describes its own expected actions, writes and
one-based supplier steps independently of the planner. Compare logical manifests
and ordered columns across runs. `dataset.json` is written last alongside
revision-specific Parquet and rejects.

PR 4E.2b.2a publishes one revision at a time in a dedicated Compose project
with separate database and lake volumes. The target must match the cluster
name and bucket. Serialize fixture publishers, verify existing history and
object bytes, and reject unrelated or partially registered data. A matching
repeat is a no-op. Preserve interrupted environments for inspection.

Regenerate the scenario and check the local index and files before upload.
Build reproducible UTF-8 CSV ZIPs with fixed member timestamps and record
their actual sizes and digests. Bare empty fields represent NULL and quoted
empty fields represent empty text. The SEC parser conflates them, so upload
validated Parquet and rejects directly. Commit ingestion and manifest rows
together after uploading the objects. For corrections, load A before publishing
B. [Baseline preparation](roadmap.md#benchmark-baseline-preparation) holds the
fixture lock across the sequence. Resume only from a valid prefix of the
scenario. Check publication order, registered objects, committed actions,
original suppliers, physical counts and lineage before advancing. Use the
production load manager for prerequisites and compare the pending plan to
the generator's expected actions and write counts.

Leave the last workload pending. Initial loads start without bronze tables.
Unchanged reruns start with A loaded. Corrections and reissues start with A
loaded and B published, including any outstanding column addition. Replay
starts with B loaded and A requested explicitly. A prepared report still
requires [independent verification](#verifying-benchmark-baselines) before
[offline comparison](../scripts/benchmarks/README.md#compare-two-baselines).

[Compare strategies](../scripts/benchmarks/README.md#compare-load-strategies)
through the same load manager by changing only the plan. The full strategy
replaces tables the planner would reuse or skip. Keep it in the benchmark tools.
Start every run from a file copy of the verified baseline database, with
autovacuum off and a checkpoint first. Check rows, checksums, history and reader
snapshots after each run. Keep selective loading as the only production
strategy, based on the [measured results](roadmap.md#load-strategy-comparison).

Measure cluster WAL growth with `pg_wal_lsn_diff` between WAL insertion positions
around the workload. Background activity can contribute bytes and rolled-back
writes still generate WAL. Record an idle window separately. See the
[isolated measurements](roadmap.md#selective-writes-and-reader-visibility).

### Comparing revisions

The [comparison migration](../db/migrations/20261222191249_revision_comparisons.sql)
adds two ordinary views over Postgres metadata. [Audit queries](operations.md#audit-revisions)
need no lake reads or refresh job. Within each source and period, number **all** downloads
oldest first, breaking ties by descending filename and version. This reverses the current
lake view's order. A pending or incomplete predecessor remains visible. A reconstruction
or warehouse replay never reorders the downloads. Use the full archive key for identity.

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

## Table manifests

The [manifest migration](../db/migrations/20261221093219_bronze_table_manifest.sql) keys
each entry by `(source, file_name, version, table_name)`. The first three fields reference
the archived ZIP. The entry retains its member name, ordered source headers, accepted and
rejected counts, object keys, checksums, recording time and Dagster run ID. A reconstructed
entry identifies the backfill run separately from the original conversion. The warehouse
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
state together after all writes succeed. The loader will read only committed inventories.
The [publication migration](../db/migrations/20261221142003_bronze_publication.sql)
distinguishes three states in `ops.ingestion_file`.

| Bronze completion | Table count | Action |
|---|---|---|
| NULL | NULL | Process every pending revision, including intermediate deliveries. |
| Set | NULL | Preserve legacy period-only objects and original timestamps for the separate backfill. |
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

### Historical manifest backfill

The manual [Dagster job](../src/pe_platform/assets/maintenance.py) defaults to a
[dry run](operations.md#backfill-historical-manifests). It checks existing inventory
totals and selects only completed conversions without a table count. It never
discovers remote files, calls the SEC or writes warehouse load history.

Process one archive at a time, newest download first within each period, following
the current view's tie breakers. Try the live publisher's period lock and recheck
completion under the lock. A busy lock or reconstruction failure stops that period.
Continue independent periods, then fail the run so outstanding work is visible.
Retrying skips committed revisions without lake access.

Verify the archived ZIP, then apply the live parser, reject gate and checksum rules.
Compare accepted and rejected totals separately against the original conversion.
For legacy Parquet with matching file and version on every row, require identical
ordered headers, row count and accepted content checksum. Conflicting evidence blocks
publication. Missing, empty, unattributed or other-revision files cannot corroborate
the reconstructed values. Record these tables in the Dagster log. Legacy reject
JSON lacks revision lineage, so only its original recorded total can be reconciled.

Keep all period-only objects. Commit the reconstructed manifest and set only
`bronze_table_count` on the archive in one transaction. Preserve the original
conversion time, counts and run ID, including unknown values. Each new entry records
`manifest_origin='reconstructed'`, the backfill run ID and its actual recording time.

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

## Orchestration

| Asset group | Assets (in order) | Job | Schedule |
|---|---|---|---|
| `form_adv` | `raw_form_adv` → `bronze_form_adv` → [`pg_bronze_form_adv`](#warehouse-assets) | `form_adv_job` | daily 06:00, off by default |
| `form_d` | `raw_form_d` → `bronze_form_d` → [`pg_bronze_form_d`](#warehouse-assets) | `form_d_job` | daily 06:30, off by default |
| `dbt` | one asset per [dbt model](#staging-models), depending on the `pg_bronze_*` assets | `dbt_job` | daily 07:00, off by default |
| `entity_resolution` *planned* | Splink clusters from staging | part of the transform job | after staging |

Daily checks are cheap: discovery downloads only revisions not yet in `ops.ingestion_file`.

**Failures.** One bad file must not hold back the others. The download and bronze steps log it,
continue, and list it as `failed` in their metadata. The last step of the job loads what it can,
then fails the run and names every failed file. Each run tries the file again. A broken version
stops failing the run once a newer one of its period is published.

**Interrupted runs.** At most two runs execute at once. Dagster cannot tell that a crash killed a
run, so [`dagster.yaml`](../docker/dagster/dagster.yaml) ends any run after three hours to free its
slot.

**Code layout.** `src/pe_platform/definitions.py` only collects. Each source or layer is a module in
`src/pe_platform/assets/` that exposes `assets` and, when it has one, `job` and `schedule`:
`form_adv.py`, `form_d.py` (raw → bronze → `pg_bronze_*` per source), `common.py` (steps shared by
file sources), `dbt.py`, and later `entity_resolution.py`. Layer is part of the asset name
(`raw_`, `bronze_`, `pg_bronze_`), group and job are per source. Add a module to `MODULES` in
`definitions.py` to register it.

## Data model (draft)

The core question: which private funds raise money, who advises them, and how big they are.
[`dim_issuer` and `fct_offering`](#form-d-marts) are built. The rest is planned.

| Table | Grain | From |
|---|---|---|
| `dim_adviser` | one adviser (SEC/CRD number) | Form ADV base filing |
| `dim_private_fund` | one private fund (fund ID) | ADV Schedule D 7.B.1 |
| `dim_issuer` | one Form D issuer (CIK) | Form D issuers |
| `fct_fund_snapshot` | fund × ADV filing period | ADV Schedule D 7.B.1 (assets, investor counts) |
| `fct_offering` | one Form D filing (accession number) | Form D offerings |
| `bridge_fund_offering` | fund × Form D file number | `*_schedule_d_7b1a22` (`FilingID`, `ReferenceID` → file number) |
| `dim_entity` | one resolved real-world entity | Splink clusters over advisers, funds and issuers |

Grains and keys are confirmed against real data when each staging model is built.

## Data quality

- **Ingestion:** archive size checked against the catalogue, zip integrity tested, reject gate
  (fails above 1% malformed with more than 20 rows, or at 50%). An ADV value that contains the
  start of another filing's row also fails the file, because an unclosed quote swallowed that row.
- **Load:** row counts in `bronze.*` per period must equal `ops.ingestion_file.bronze_rows`.
- **dbt:** `unique` and `not_null` on every key, `relationships` on every foreign key,
  `accepted_values` on coded fields.

## Decisions

| Decision | Why | Revisit when |
|---|---|---|
| SeaweedFS for object storage | Apache 2.0, maintained, one light container. MinIO's free edition is in maintenance mode. | It blocks a needed S3 feature. |
| Plain Parquet | One writer and one loader. Committed manifests define which objects are readable together. | A query engine reads the lake directly. |
| Validate selected Parquet files locally before the data transaction | A missing or corrupt input stops the load before row locks. COPY can read the exact files that passed validation. | The required compressed files exceed local scratch space or a single decoded table exceeds the memory budget. |
| Replace changed table-periods with scoped DELETE and streaming COPY | Preserve duplicates and source text without assuming a business key. Reuse other tables without rewriting their lineage. | Measured costs of large corrections justify a finer grain with verified keys. |
| Retain every published Parquet and reject revision | Stable object keys preserve the evidence for comparisons and recovery after an interrupted write. | Measured storage use warrants a retention policy. |
| Reconstruct from verified ZIPs in a manual job | Period-only files may belong to a later revision. Operators can control the cost of replay and distinguish it from original processing. | Historical parser versions are needed for reproducibility. |
| Postgres holds everything after bronze | One place to query, model and secure. Data size (millions of rows) fits easily. | Staging scans get too slow. |
| dbmate for reviewed DDL, separate ledger for source-driven additions | Track infrastructure versions in Git and trace generated bronze objects to the triggering delivery even if the load fails. | Upstream evolution requires destructive changes. |
| Check additive changes against committed history and the live catalog on every preview | Detect missing or untracked objects even when data checksums agree. Preserve columns for older periods and replays. | An explicit, audited repair or adoption process is introduced. |
| Commit DDL, audit events and verification per physical table | Release locks as each table finishes and resume from committed evidence. Regular index creation shares the transaction. | Index builds on populated tables cause unacceptable write delays. |
| Serialize schema managers on one session lock | Keep coordination across table commits and reconcile uncertain outcomes before another write. | Independent sources experience sustained schema contention. |
| Share the schema lock and serialize warehouse writers by source and period | Replan against committed history without delaying lake publication or holding locks during downloads. | A consumer requires freshness through commit or concurrent loads starve DDL. |
| Resolve lost commit replies by historical ID under lock | Recover a confirmed replay even after another load supersedes it. | Replays can be repeated automatically. See [the crash decision](#repeated-requests-after-a-worker-crash). |
| Manual schema job with preview by default | Operators can inspect a delivery before preparing it. Only the future loader will report data materializations. | Automated preparation becomes necessary as part of the warehouse assets. |
| Compare rows from archived Parquet | Both versions are kept there already. No history tables, and no replay that would disturb the loaded data. | Comparisons must be queried in SQL or shown in the dashboard. |
| Newest filing describes an issuer | One current name per company is enough for the dashboard. Filings keep their own text in staging. | A report needs the name a company had at the time. |
| dbt project and its manifest baked into the image | Every container and CI build the asset graph from the same files. Imports stay fast. | Rebuilding slows model development. |
| Fail the build on a value that cannot be converted | A silent `NULL` looks like missing data. No real filing needs an exception today. | Upstream sends invalid values that block unrelated filings. |
| dbt-postgres, no DuckDB storage | One engine, one dbt project, no copy step between stores. | Same as above. |
| Splink with DuckDB in memory only | Fastest Splink backend; reads from and writes to Postgres, stores nothing. | — |
| File identity = name + version marker | Upstream republishes old periods under the same name. | — |
| Separate successful loads from archive revisions | Replaying an archive adds a processing event without overwriting earlier load evidence. | Failed attempts need independent retention beyond Dagster. |
| Preserve the original physical load across reuse | Reissues can confirm existing data without rewriting lineage or following a chain of loads. | One table-period contains rows supplied by multiple loads. |
| Compare manifests on demand with one SQL function | History and selective loading share comparison rules while choosing their own predecessors. | Measured metadata query costs justify caching results. |
| One Dagster module per source or layer | Parallel branches add modules instead of editing one shared file; asset keys do not depend on the module. | A source needs shared state with another. |
| Dashboard files loaded by a command | Loading them at every start would silently undo edits made in Superset. | Dashboards are only changed in Git. |
| Superset without Redis/Celery | Single local user; file cache is enough. | More than one user. |

## Build order

1. Implement [transactional row loading, verification and benchmarks](roadmap.md#pr-4--checksum-driven-warehouse-loading), then connect Dagster assets. Done.
2. [First real Form D run](roadmap.md#form-d-verification); confirm the page links and TSV parsing. Done.
3. dbt project: staging models for the tables the marts need. Done for Form D.
4. Marts for the data model above, with tests. Done for Form D.
5. Splink entity resolution and `dim_entity`.
6. Superset dashboards on `marts`. The [first one](#fundraising-dashboard) is done.
7. Later sources: CalPERS fund performance, BDC holdings.

## Out of scope

Streaming, cloud services, multi-node clusters, paid tools.
