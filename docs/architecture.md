# Architecture

The reference to follow when adding to the pipeline. Items marked *planned* are not built yet;
their contracts below are what to build to. Change this file when a decision changes.

## Principles

1. **Free and open source, one machine.** Everything runs in Docker within ~16 GB.
2. **The lake is the archive, Postgres is the warehouse.** All data after bronze lives in Postgres.
   The lake is only read to (re)load Postgres.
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
        bronze["bronze/<br>Parquet, text, newest revision"]
        rejects["rejects/<br>malformed rows"]
    end
    subgraph pg["Postgres · database warehouse"]
        pgb["bronze.*<br>lake bronze as tables, text"]
        stg["staging.*<br>typed, cleaned (dbt)"]
        marts["marts.*<br>dimensional model (dbt)"]
        ops["ops.*<br>ingestion state"]
    end
    bi["Superset"]

    adv --> raw
    fd --> raw
    raw --> bronze
    raw -.-> rejects
    bronze --> pgb --> stg --> marts --> bi

    classDef planned stroke-dasharray: 5 5
    class pgb,stg,marts planned
```

Dashed boxes are *planned*. Dagster orchestrates every step and records each one in `ops.*`.
dbt runs inside Dagster through `dagster-dbt` (*planned*).

## Layers and contracts

| Layer | Where | Written by | Contract |
|---|---|---|---|
| raw | `raw/{source}/period={p}/version={v}/{file}` | `raw_form_*` assets | Byte-exact upstream zip. Never overwritten or deleted. One object per revision. |
| bronze (lake) | `bronze/{source}/{table}/period={p}/data.parquet` | `bronze_form_*` assets | One file per table and period, from the newest revision. All columns `string`, upstream names kept, plus `_source_file`, `_source_version`. |
| rejects | `rejects/{source}/{table}/period={p}/rejects.json` | `bronze_form_*` assets | Rows whose field count does not match the header. Deleted when a reload has none. |
| ops | `ops.ingestion_file` | raw and lake bronze assets | One row per (source, file, version). Stage timestamps and run IDs are recorded after the data is written. |
| ops | `ops.warehouse_load` | Postgres loader *planned* | One row per successful period replacement, including replays. |
| ops | `ops.current_warehouse_revision` | view | Most recent successful load per source and period. A period with no loads has no row. |
| ops | `ops.schema_migrations` | dbmate | One row per applied warehouse migration with version, application time and database role. |
| bronze (Postgres) *planned* | `bronze.{source}__{table}` | `pg_bronze_form_*` assets | Mirrors lake bronze: all `text`, upstream column names quoted as-is, plus `_source_file`, `_source_version`, `_period`. Load = delete the period's rows, then `COPY`, in one transaction. A column new upstream is added as `text`; older periods keep `NULL` there. |
| staging *planned* | `staging.stg_{source}__{entity}` | dbt | One model per bronze table worth using. Typed, renamed to snake_case, trimmed, blank strings to `NULL`. No joins across sources. |
| intermediate *planned* | `staging.int_{name}` | dbt | Joins and dedup needed by more than one mart. Only when reused. |
| marts *planned* | `marts.dim_*`, `marts.fct_*` | dbt | Star schema for BI. Readable by role `bi_reader`. Every table has a documented grain and a tested key. |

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
changes with new files. See the [migration commands](../README.md#warehouse-migrations).

## Revision history

The [audit migration](../db/migrations/20261220200506_warehouse_revision_audit.sql)
creates the `bronze` and `staging` schemas. Their tables are still planned. The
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

**Warehouse history.** The loader will serialize replacements for a source period and
append a load record after reconciliation in the same transaction. Each record points to
the exact archive, with a Dagster run ID, start and completion times, verified row and
table counts, and reason (`initial`, `revision` or `replay`). Failed attempts remain in
Dagster. The view orders successful loads by completion time, then load ID to break ties.
A pending download or rolled-back replacement cannot change the current revision.

The warehouse role has no ordinary update, delete or truncate privileges on the load
history. As table owner it can change privileges. The history is an operational audit
trail, with no protection against deliberate changes by an administrator.

## Orchestration

| Asset group | Assets (in order) | Job | Schedule |
|---|---|---|---|
| `form_adv` | `raw_form_adv` → `bronze_form_adv` → `pg_bronze_form_adv` *planned* | `form_adv_job` | daily 06:00, off by default |
| `form_d` | `raw_form_d` → `bronze_form_d` → `pg_bronze_form_d` *planned* | `form_d_job` | daily 06:30, off by default |
| `dbt` *planned* | one asset per dbt model, depending on the `pg_bronze_*` assets | one transform job | after ingestion |
| `entity_resolution` *planned* | Splink clusters from staging | part of the transform job | after staging |

Daily checks are cheap: discovery downloads only revisions not yet in `ops.ingestion_file`.

**Code layout.** `src/pe_platform/definitions.py` only collects. Each source or layer is a module in
`src/pe_platform/assets/` that exposes `assets` and, when it has one, `job` and `schedule`:
`form_adv.py`, `form_d.py` (raw → bronze → `pg_bronze_*` per source), `common.py` (steps shared by
file sources), and later `dbt.py` and `entity_resolution.py`. Layer is part of the asset name
(`raw_`, `bronze_`, `pg_bronze_`), group and job are per source. Add a module to `MODULES` in
`definitions.py` to register it.

## Data model (*planned*, draft)

The core question: which private funds raise money, who advises them, and how big they are.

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
  (fails above 1% malformed with more than 20 rows, or at 50%).
- **Load:** row counts in `bronze.*` per period must equal `ops.ingestion_file.bronze_rows`.
- **dbt:** `unique` and `not_null` on every key, `relationships` on every foreign key,
  `accepted_values` on coded fields.

## Decisions

| Decision | Why | Revisit when |
|---|---|---|
| SeaweedFS for object storage | Apache 2.0, maintained, one light container. MinIO's free edition is in maintenance mode. | It blocks a needed S3 feature. |
| Plain Parquet, not Iceberg | One writer, one reader. `raw/` + `ops` already give history; safe reruns give atomicity. | A query engine reads the lake directly. |
| Postgres holds everything after bronze | One place to query, model and secure. Data size (millions of rows) fits easily. | Staging scans get too slow. |
| dbmate for warehouse DDL | Versioned SQL gives fresh and existing volumes the same upgrade path. The migration ledger links applied versions to reviewed files in Git. | Schema changes require coordination across multiple deployments. |
| dbt-postgres, no DuckDB storage | One engine, one dbt project, no copy step between stores. | Same as above. |
| Splink with DuckDB in memory only | Fastest Splink backend; reads from and writes to Postgres, stores nothing. | — |
| File identity = name + version marker | Upstream republishes old periods under the same name. | — |
| Separate successful loads from archive revisions | Replaying an archive adds a processing event without overwriting earlier load evidence. | Failed attempts need independent retention beyond Dagster. |
| One Dagster module per source or layer | Parallel branches add modules instead of editing one shared file; asset keys do not depend on the module. | A source needs shared state with another. |
| Superset without Redis/Celery | Single local user; file cache is enough. | More than one user. |

## Build order

1. Table inventories and revision comparisons, then the Postgres bronze loader and reconciliation.
2. First real Form D run; confirm the page links and TSV parsing.
3. dbt project: staging models for the tables the marts need.
4. Marts for the data model above, with tests.
5. Splink entity resolution and `dim_entity`.
6. Superset dashboards on `marts`.
7. Later sources: CalPERS fund performance, BDC holdings.

## Out of scope

Streaming, cloud services, multi-node clusters, paid tools.
