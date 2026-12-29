# Architecture

How the platform is put together and why. Read this before adding to it, and update it when a
decision changes. Items marked *planned* are not built yet.

- [Principles](#principles), [flow](#flow) and [layers](#layers-and-contracts)
- The models: [staging](#staging-models), marts for [Form D](#form-d-marts) and [Form ADV](#form-adv-marts), dashboards for [fundraising](#fundraising-dashboard) and [private funds](#private-funds-dashboard)
- [Orchestration](#orchestration), [data quality](#data-quality) and [migrations](#warehouse-migrations)
- [Decisions](#decisions): why each choice was made and when to revisit it
- [How loading works](loading.md): versions, checksums, transactions and recovery in detail

## Principles

1. **Free and open source, one machine.** The services run in Docker. The setup script uses Python 3.
2. **The lake is the archive, Postgres is the warehouse.** All data after bronze lives in Postgres.
   The pipeline reads the lake for conversion and warehouse loading.
3. **Repeatable loads.** Ingestion writes data before marking a step complete. Reruns skip
   archived revisions and completed warehouse loads. dbt rebuilds its models on every run.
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
    ops -->|defines the tables| pgb
    bronze -->|Dagster load| pgb
    pgb --> stg --> marts --> bi
```

Dagster records runs and Postgres records committed changes. Both sources reach
Postgres bronze and continue through `dagster-dbt` to the marts. Superset has one dashboard for each.

**What a reader can see during a refresh**

- Each [bronze transaction](loading.md#atomic-period-loads) commits one source period
  together with its audit rows. A run spanning several quarters can finish some and fail others.
- The separate `dbt_job` rebuilds one model at a time. There is no single transaction
  spanning ingestion, all dbt models and the dashboard. Check both jobs for failures.
- Superset can cache chart results for an hour. Refresh the dashboard after a successful build.

The [release check](verification.md#v101-release-check) exercises these boundaries in
sequence. It loads Form D first so the initial dashboard and a repeat can be checked
without adviser data. It then loads Form ADV into the same warehouse and checks the
Form D measures again. The comparison reads the archived TSVs independently of dbt.

## Layers and contracts

| Layer | Where | Written by | Contract |
|---|---|---|---|
| raw | `raw/{source}/period={p}/version={v}/{file}` | `raw_form_*` assets | Byte-exact upstream zip. Never overwritten or deleted. One object per revision. |
| bronze (lake) | `bronze/` [revision paths](loading.md#revision-specific-publication) | Bronze assets | One file per table and archive revision. All columns `string`, upstream names kept, plus `_source_file`, `_source_version`. Bytes that are not UTF-8 are read as cp1252. |
| rejects | `rejects/` [revision paths](loading.md#revision-specific-publication) | Bronze assets | Rows whose field count does not match the header. Clean revisions leave earlier rejects intact. |
| ops | `ops.ingestion_file` | Raw and bronze assets | One row per (source, file, version). |
| ops | `ops.bronze_table` | Bronze assets | One manifest entry per published archive revision and logical table. |
| ops | `ops.current_bronze_revision` | view | Most recently downloaded published archive per source and period, independent of warehouse load order. |
| ops | `ops.warehouse_load` | [Period transaction](loading.md#atomic-period-loads) | One row per successful confirmation or replay. |
| ops | `ops.warehouse_load_table` | [Load audit](loading.md#table-load-audit-and-physical-provenance) | One action per load and logical table, including removals. Records verified rows, writes and the physical supplier. |
| ops | `ops.current_warehouse_table` | view | Tables in the current warehouse load with confirming and physical archive identities. |
| ops | `ops.current_warehouse_revision` | view | Most recent successful load per source and period. A period with no loads has no row. |
| ops | `ops.revision_history` | view | One row per download with its predecessor, change counts and lake and warehouse state. |
| ops | `ops.revision_table_changes` | view | Per-table evidence for consecutive downloads, or an explicit gap when comparison is unavailable. |
| ops | `ops.schema_migrations` | dbmate | One row per applied warehouse migration with version, application time and database role. |
| ops | `ops.warehouse_schema_change` | [Schema executor](loading.md#bronze-schema-execution) | One committed table, column or index creation per managed object, linked to the manifest that required it. |
| bronze (Postgres) | `bronze.{source}__{table}` | [Schema manager](loading.md#schema-locking-and-recovery) and [period writer](loading.md#selective-period-writes) | Nullable text headers, required text lineage and a period index. Loaded by the [source assets](loading.md#warehouse-assets) or manually. |
| staging | `staging.stg_{source}__{entity}` | [dbt](#staging-models) | One model per bronze table worth using. Typed, renamed to snake_case, trimmed, blank strings to `NULL`. No joins across sources. |
| intermediate *planned* | `staging.int_{name}` | dbt | Joins and dedup needed by more than one mart. Only when reused. |
| marts | `marts.dim_*`, `marts.fct_*` | [dbt](#form-d-marts) | Star schema for BI. Readable by role `bi_reader`. Every table has a documented grain and a tested key. |

## Models

### Staging models

`dbt_job` and `dbt_form_adv_job` run `dbt build` on the project in [`dbt/`](../dbt). Each model is a
table, rebuilt in full and swapped in when it is complete. Form ADV is an optional download, so
every model that needs it runs in its own job.

| Model | Grain | Key |
|---|---|---|
| `stg_form_d__submissions` | One filing, new notice or amendment | `accession_number` |
| `stg_form_d__issuers` | One issuer of a filing | `accession_number`, `issuer_sequence` |
| `stg_form_d__offerings` | One filing with its reported amounts | `accession_number` |
| `stg_form_adv__filings` | One filing with the adviser that sent it | `filing_id` |
| `stg_form_adv__private_funds` | One private fund listed in a filing | `filing_id`, `fund_id` |
| `stg_form_adv__form_d_numbers` | One Form D number that a filing reports for a fund | `filing_id`, `reference_id`, `file_number` |

- Trim text and turn blanks into `NULL`. Keep every row and its source period, file and version.
- Left-pad CIKs to 10 digits.
- Store an `Indefinite` amount as `NULL` with `is_offering_amount_indefinite`. A zero stays zero.
- Any other text in a number or date column fails the model. The previous table stays in place.
- Leave out free-text explanations, street addresses, phone numbers and fee columns until a mart needs them.
- Form ADV comes as one set of files for registered advisers and one for exempt advisers. An
  adviser that changes status can have the same filing in both. It is kept once, as registered.
  The two private fund models leave out the source file and version: when a month is republished,
  only one of the lists may change, and the same fund would then count twice.
- A fund whose adviser row was malformed and set aside stays in staging and out of the marts. Up to
  10 such filings [only warn](../dbt/tests/form_adv_funds_have_a_filing.sql). More fail the build.

A failed test fails the run and stops the models that depend on the failed one. The
table that failed its test is already replaced, so check the run before using it.
[Unusual values](../dbt/tests/form_d_unusual_values.sql) only warn.

In Dagster, most tests appear as asset checks. Unit tests, source tests and tests across
several models appear as observations or only in the run log. They still fail the run.

### Form D marts

| Mart | Grain | Key |
|---|---|---|
| `fct_filing` | One filing, new notice or amendment | `accession_number` |
| `fct_offering` | One offering, as its newest loaded filing describes it | `file_number` |
| `dim_issuer` | One issuer, including those never listed as primary | `cik` |
| `dim_industry` | One industry on the form, with its sector | `industry_group` |
| `dim_exemption` | One exemption on the form, with its meaning | `exemption_code` |
| `bridge_filing_exemption` | One exemption claimed by a filing | `accession_number`, `exemption_code` |

The [README](../README.md#data-model) shows how they connect.

- **Filing or offering.** Count activity over time in `fct_filing`. Add up money in `fct_offering`,
  where each offering counts once. On the same day, a filing that another one amends is the older
  one. Accession numbers alone do not follow that order.
- **Offerings from before the first loaded quarter** have amendments but no notice, so their
  `notice_*` columns are `NULL`.
- **Several exemptions.** Most filings claim more than one. Joining the bridge to amounts repeats
  them, so filter to one exemption first.
- **Lookup tables.** `dim_industry` and `dim_exemption` are CSV files in [`dbt/seeds/`](../dbt/seeds),
  taken from Items 4 and 6 of [Form D](https://www.sec.gov/files/formd.pdf). A value that is
  missing from them fails the run.

- **Names change.** `dim_issuer` describes an issuer as in its newest filing. On the same day
  the highest accession number wins. Older names stay in `stg_form_d__issuers`.
- **One primary issuer.** `fct_filing.cik` is the primary issuer and `issuer_count` counts all
  of them. Issuers are grouped before the join, so amounts are never repeated. A filing with no
  primary issuer or several fails a staging test, and the fact tables and `dim_issuer` are not rebuilt.
- **Two dates.** `filing_date` is when the SEC received the filing. `first_sale_date` can be
  years earlier.

Which filings each measure of `fct_filing` uses:

| Measure | Filings |
|---|---|
| New notices | `NOT is_amendment` |
| Amendments | `is_amendment` |
| Issuers | Distinct `cik` of the selected filings |
| Reported amount sold | `NOT is_amendment`. An amendment restates the total of its offering. For the newest total, use `fct_offering`. |

`total_amount_sold` is the total since the offering began, not money raised in the quarter.

### Form ADV marts

| Mart | Grain | Key |
|---|---|---|
| `fct_fund_snapshot` | One private fund in one filing | `filing_id`, `fund_id` |
| `dim_adviser` | One adviser, as in its newest filing | `crd_number` |
| `dim_private_fund` | One private fund, as in the newest filing that lists it | `fund_id` |
| `bridge_fund_offering` | One private fund and one of its loaded Form D offerings | `fund_id`, `file_number` |

- **Add up assets with `is_current`.** An adviser repeats its funds in every filing. One row per fund
  is current: the one in the newest filing of its adviser. A fund that the adviser no longer lists
  has no current row.
- **Shared funds.** About 1,700 funds appear in the newest filings of several advisers, often because
  a fund moved. The most recent filing wins, so each fund still counts once.
- **Some assets still appear twice.** Feeder funds and funds of funds hold shares of other funds. They
  make up 16.5% of current gross assets. Leave them out with `is_feeder_fund` and `is_fund_of_funds`.
- **Silent advisers.** Advisers must file every year, but the files do not say who left. 0.4% of
  current assets come from filings older than 15 months. Filter on `filing_date` to drop them.
- **Gross assets are not net assets.** They include borrowed money, which is large for hedge funds.

#### Funds and their offerings

Form ADV asks each fund for the file numbers of its Form D offerings. `bridge_fund_offering` uses
the numbers in the newest filing that lists the fund, so a corrected number replaces the old one.
By November 2026 funds reported 100,071 numbers:

| Reported number | Links | |
|---|---:|---|
| Matches a loaded offering | 24,129 | 22,210 funds and 22,595 offerings, in the bridge |
| Older than the first loaded notice | 71,254 | The offering began before 2025 and has no later amendment |
| Newer than the last loaded notice | 447 | About 140 were probably filed after 2026-Q3. The others are far above any number in use, so probably typing errors. |
| Unusual length | 4,241 | Such as `021-14339501`. Not guessed, because the right number is unclear. |

Every number between the first and last loaded notice was found. The numbers without a match stay in
`stg_form_adv__form_d_numbers`.

- **Never add up amounts through the bridge.** 775 offerings belong to several funds and 1,616 funds
  have several offerings. A join would give $11.8 trillion sold instead of $8.7 trillion. Select the
  offerings with `file_number IN (SELECT file_number FROM marts.bridge_fund_offering)`.
- **No link does not mean no adviser.** Most advisers update Form ADV once a year, so new offerings
  get their link later. Some advisers do not file with the SEC at all.
- **Run order.** The bridge is built by `dbt_form_adv_job` and needs `fct_offering` from `dbt_job`.

### Fundraising dashboard

The Superset export in `docker/superset/dashboards/` holds the connection, datasets, charts
and dashboards. Measures are saved in the dataset, so every chart uses the same rule:

| Dashboard measure | Filings |
|---|---|
| New notices, Amendments, Issuers | As in the [table above](#form-d-marts) |
| Median amount sold | New notices that report more than zero |
| Nothing sold yet | Share of new notices that report zero |

- **Zeros are shown apart.** From 2025-Q1 through 2026-Q3, 51% of new private equity
  fund notices reported zero sold. Including those notices would make the median $0.
- **Quarter** is the SEC data set the filing came in, not the quarter of the first sale.
- **No stored password.** Superset connects as `bi_reader`, which reads only `marts`.
  `superset_config.py` adds the password from `.env` at connect time, so it is never saved
  in Superset or in an export.

### Private funds dashboard

It has two datasets, each a query on the marts:

| Dataset | One row per | Used for |
|---|---|---|
| `current_funds` | Fund in the newest filing of its adviser | Funds, advisers, gross assets, median fund |
| `fund_offerings` | New fund offering and each fund linked to it | Share linked, newest linked offerings |

- **Gross assets count some money twice**, because funds invest in other funds. Leaving out feeder funds
  and funds of funds with the **Invests in other funds** filter lowers the total from $38.9 trillion to $32.5 trillion.
- **Median fund** covers funds that report more than zero, like the median on the other dashboard.
- **Offerings are counted by file number**, so one shared by several funds counts once. No measure adds up
  offering amounts.
- **Filters** apply to the fund charts. Only **Adviser** also filters the linked offerings. The two shares stay whole,
  because an offering without a link has no adviser to filter by.
- **Shared memory.** The charts query the database at the same time. In a test with ten queries at once, 41 of
  50 failed with Docker's default of 64 MB and none with the 256 MB set in `docker-compose.yml`.

### Source period tracking

After `dbt_models`, the `source_periods` check records rows per quarter and the share of
nulls per column for the two newest quarters. It warns when:

| Check | Limit | Seen in 2025-Q1 to 2026-Q3 |
|---|---|---|
| Null share against the quarter before | 10 points | At most 5.6 points |
| Rows against the quarter before | 25% | At most 11% |
| Newest quarter missing | 30 days after it ends | Published after 2 to 8 days. 2025-Q3 carries a later date, 48 days. |

After `dbt_form_adv_models`, the same check runs on `stg_form_adv__filings` with the same limits.
It compares a month with the same month a year before, because most advisers file in March.
In 2026 filings moved by at most 19% that way and null shares by 2.7 points. Months appeared
within 3 days of their end. Fund rows are not checked. One filing can list 22,000 funds, so their
number more than doubles in some normal months.

Only the newest period is judged, so a known jump stops warning once the next one
arrives. A warning never fails the run. Earlier results stay in the check's history in Dagster.

## Orchestration

| Asset group | Assets (in order) | Job | Schedule |
|---|---|---|---|
| `form_adv` | `raw_form_adv` → `bronze_form_adv` → [`pg_bronze_form_adv`](loading.md#warehouse-assets) | `form_adv_job` | daily 06:00, off by default |
| `form_d` | `raw_form_d` → `bronze_form_d` → [`pg_bronze_form_d`](loading.md#warehouse-assets) | `form_d_job` | daily 06:30, off by default |
| `dbt` | one asset per Form D [model](#staging-models), downstream of `pg_bronze_form_d` | `dbt_job` | daily 07:00, off by default |
| `dbt` | one asset per Form ADV [model](#staging-models), downstream of `pg_bronze_form_adv` | `dbt_form_adv_job` | daily 07:15, off by default |
| `entity_resolution` *planned* | Splink clusters from staging | part of the transform job | after staging |

Daily checks are cheap: discovery downloads only revisions not yet in `ops.ingestion_file`.

**Form D discovery.** A missing or unreadable catalogue stops the run. Each archive
HEAD has its own retry budget. Transport errors, HTTP 429 and server errors get up
to four attempts. A permanent failure or unusable marker is recorded against that
file and quarter. Successful lookups are retained while another archive retries.

**One file per period.** Discovery fails when the SEC lists two files for one month or quarter.
The second would otherwise replace the first without a word.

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
file sources), `dbt.py`, `dbt_form_adv.py`, and later `entity_resolution.py`. Layer is part of the asset name
(`raw_`, `bronze_`, `pg_bronze_`), group and job are per source. Add a module to `MODULES` in
`definitions.py` to register it.

## Data quality

- **Form D revisions.** Compare the original [revision marker](loading.md#revision-history)
  on the HEAD and GET responses before reading the archive. This adds no request.
  See the [revision and retry checks](verification.md#form-d-revision-and-retry-checks).
- **Ingestion:** archive size checked against the catalogue, zip integrity tested, reject gate
  (fails above 1% malformed with more than 20 rows, or at 50%). An ADV value that contains the
  start of another filing's row also fails the file, because an unclosed quote swallowed that row.
- **Load.** PostgreSQL bronze rows per period must match `ops.ingestion_file.bronze_rows`.
  For release verification, [recompute the checksums](operations.md#verify-loaded-data)
  from PostgreSQL for every loaded period. A matching row count alone would miss a
  changed value.
- **dbt:** `unique` and `not_null` on every key, `relationships` on foreign keys,
  `accepted_values` on coded fields.
- **Dashboard.** Check each metric against the original archive at the same grain.
  Count distinct primary CIKs in the selected filings. Counting rows in `dim_issuer`
  would also include issuers that never filed as primary.

## Data model

The [Form D](#form-d-marts) and [Form ADV](#form-adv-marts) marts are built. This table is
planned. See the [roadmap](roadmap.md).

| Table | Grain | From |
|---|---|---|
| `dim_entity` | one resolved real-world entity | Splink clusters over advisers, funds and issuers |

Grains and keys are confirmed against real data when each staging model is built.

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

## Decisions

| Decision | Why | Revisit when |
|---|---|---|
| SeaweedFS for object storage | Apache 2.0, maintained, one light container. MinIO's free edition is in maintenance mode. | It blocks a needed S3 feature. |
| Plain Parquet | One writer and one loader. Committed manifests define which objects are readable together. | A query engine reads the lake directly. |
| Validate selected Parquet files locally before the data transaction | A missing or corrupt input stops the load before row locks. COPY can read the exact files that passed validation. | The required compressed files exceed local scratch space or a single decoded table exceeds the memory budget. |
| Replace changed table-periods with scoped DELETE and streaming COPY | Preserve duplicates and source text without assuming a business key. Reuse other tables without rewriting their lineage. | Measured costs of large corrections justify a finer grain with verified keys. |
| Retain every published Parquet and reject revision | Stable object keys preserve the evidence for comparisons and recovery after an interrupted write. | Measured storage use warrants a retention policy. |
| Postgres holds everything after bronze | One place to query, model and secure. Data size (millions of rows) fits easily. | Staging scans get too slow. |
| dbmate for reviewed DDL, separate ledger for source-driven additions | Track infrastructure versions in Git and trace generated bronze objects to the triggering delivery even if the load fails. | Upstream evolution requires destructive changes. |
| Check additive changes against committed history and the live catalog on every preview | Detect missing or untracked objects even when data checksums agree. Preserve columns for older periods and replays. | An explicit, audited repair or adoption process is introduced. |
| Commit DDL, audit events and verification per physical table | Release locks as each table finishes and resume from committed evidence. Regular index creation shares the transaction. | Index builds on populated tables cause unacceptable write delays. |
| Serialize schema managers on one session lock | Keep coordination across table commits and reconcile uncertain outcomes before another write. | Independent sources experience sustained schema contention. |
| Share the schema lock and serialize warehouse writers by source and period | Replan against committed history without delaying lake publication or holding locks during downloads. | A consumer requires freshness through commit or concurrent loads starve DDL. |
| Resolve lost commit replies by historical ID under lock | Recover a confirmed replay even after another load supersedes it. | Replays can be repeated automatically. See [the crash decision](loading.md#repeated-requests-after-a-worker-crash). |
| Compare rows from archived Parquet | Both versions are kept there already. No history tables, and no replay that would disturb the loaded data. | Comparisons must be queried in SQL or shown in the dashboard. |
| Newest filing describes an issuer | One current name per company is enough for the dashboard. Filings keep their own text in staging. | A report needs the name a company had at the time. |
| dbt project and its manifest baked into the image | Every container and CI build the asset graph from the same files. Imports stay fast. | Rebuilding slows model development. |
| Fail the build on a value that cannot be converted | A silent `NULL` looks like missing data. No real filing needs an exception today. | Upstream sends invalid values that block unrelated filings. |
| Snapshot per filing, not per month | It keeps every reported value and needs no rule for months with several filings. | A report needs one value per fund and month. |
| Separate dbt job for Form ADV | The quick start stays a small Form D download. dbt fails on tables that were never loaded. | Form ADV becomes part of the quick start. |
| dbt-postgres, no DuckDB storage | One engine, one dbt project, no copy step between stores. | Staging scans get too slow. |
| Splink with DuckDB in memory only | Fastest Splink backend; reads from and writes to Postgres, stores nothing. | — |
| File identity = name + version marker | Upstream republishes old periods under the same name. | — |
| Separate successful loads from archive revisions | Replaying an archive adds a processing event without overwriting earlier load evidence. | Failed attempts need independent retention beyond Dagster. |
| Preserve the original physical load across reuse | Reissues can confirm existing data without rewriting lineage or following a chain of loads. | One table-period contains rows supplied by multiple loads. |
| Compare manifests on demand with one SQL function | History and selective loading share comparison rules while choosing their own predecessors. | Measured metadata query costs justify caching results. |
| One Dagster module per source or layer | Parallel branches add modules instead of editing one shared file; asset keys do not depend on the module. | A source needs shared state with another. |
| Dashboard files loaded by a command | Loading them at every start would silently undo edits made in Superset. | Dashboards are only changed in Git. |
| Superset without Redis/Celery | Single local user; file cache is enough. | More than one user. |

## Out of scope

Streaming, cloud services, multi-node clusters, paid tools.
