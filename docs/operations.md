# Operations

Commands for running, checking and repairing the pipeline. Start with the
[quick start](../README.md#try-it). The reasons behind each step are in
[architecture.md](architecture.md).

| Task | Section |
|---|---|
| Refresh the data or add Form ADV | [Load new data](#load-new-data), [Form ADV](#add-form-adv) |
| Fix a problem | [Troubleshooting](#troubleshooting) |
| Change dbt models or the dashboards | [dbt](#change-dbt-models), [dashboard](#change-the-dashboard) |
| Change the warehouse schema | [Migrations](#warehouse-migrations) |
| Preview, load or replay a period | [Preview](#preview-a-bronze-load), [load](#load-a-bronze-period) |
| See what changed | [Revisions](#audit-revisions), [schema](#audit-bronze-schema-changes), [loads](#audit-warehouse-loads), [filings](#compare-two-versions-of-a-quarter) |
| Recover | [After a crash](#check-a-load-after-a-crash), [verify and repair](#verify-loaded-data) |
| Upgrade an old installation | [From before v1.0](#upgrade-an-old-installation) |

## Load new data

For initial setup, follow [Try it](../README.md#try-it). Once the dashboard is installed,
run these commands from the repository root to refresh Form D. Check each run for
`RUN_SUCCESS` before continuing.

```sh
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j form_d_job
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j dbt_job
```

Use **Refresh dashboard** in Superset to bypass cached results. Reimporting the
dashboard overwrites local edits.

### Add Form ADV

This adds the [adviser and fund tables](architecture.md#form-adv-marts) and links funds to their
Form D offerings. It is optional. Run `dbt_job` first: without Form D the second job builds every
other table, then fails on the link. The first job loads about 10 million rows.

```sh
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j form_adv_job
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j dbt_form_adv_job
```

Then open the [private funds dashboard](http://localhost:8088/superset/dashboard/private-funds/). To refresh it
later, run both dbt jobs in the same order, so that the links include the newest offerings.

### Schedules and failed files

For daily runs, enable the schedules in Dagster under **Automation**. They start disabled.

`form_adv_job` and `form_d_job` end by loading periods whose newest revision was never loaded
into Postgres. [Restored older revisions](loading.md#warehouse-assets) stay until a newer
one is published.

For an incomplete Form D run, check the `raw_form_d` materialization in Dagster.
`discovered` counts catalogue links, `available` counts successful lookups and
`discovery_failed` counts the rest. Available files split into `already_archived`,
`downloaded` and `download_failed`. The `failed` entries identify the file and stage.
Even if every lookup fails, earlier pending archives can still reach Postgres.
Start a fresh `form_d_job` to retry discovery. Re-executing only the warehouse step
retains the earlier failures and skips discovery.

SeaweedFS also serves its S3 API on http://localhost:8333, with `S3_ACCESS_KEY` and
`S3_SECRET_KEY` from `.env`, and its cluster status on http://localhost:9333.

## Troubleshooting

| Problem | What to do |
|---|---|
| A job stopped halfway | Start a fresh run. Ingestion checks completed work and dbt rebuilds its models. |
| Form D reports `RevisionMismatch` | The archive's revision changed or could not be confirmed. Start a new `form_d_job` to check the current version. |
| A run names failed files | Check the [file counts](#load-new-data). Start a fresh source job to retry discovery and downloads. |
| A new run stays queued after a crash | Cancel the dead runs in Dagster under **Runs**, or wait. They end after three hours. |
| `Set SEC_USER_AGENT in .env` | Do step 2 of the [quick start](../README.md#try-it), then run `docker compose --profile bi up -d`. |
| A dbt job fails a test | A model can already be replaced when its test fails. Dependent builds are skipped. Check the failed rule, fix the cause and rerun. |
| The dashboard import in Git Bash says `Missing data for required field` | Git Bash changes `/app/dashboards` to a Windows path. Put `MSYS_NO_PATHCONV=1` in front of the command. |
| The private funds dashboard says `relation "marts.fct_fund_snapshot" does not exist` | It needs Form ADV. [Add it](#add-form-adv), then use **Refresh dashboard**. |
| A chart says `could not resize shared memory segment` | The database container is older than this fix. Run `docker compose --profile bi up -d`. |
| The dashboard shows old numbers | Charts are remembered for an hour. Use **Refresh dashboard**. |
| After **Clear all**, a filter ignores the value you just cleared | This is a [bug in Superset 6.1.0](https://github.com/apache/superset/issues/44530). Pick another value first, or reload the page. To avoid it, remove values with their **×**. |
| The data looks wrong | [Check it, then repair it](#verify-loaded-data). |
| A migration fails | [Read its log and try again](#warehouse-migrations). |

Still stuck? [Open an issue](https://github.com/bahaozsahin/pe-data-platform/issues) and include the
command and error message. Remove credentials and personal details before sharing logs.

## Change dbt models

The dbt project is part of the image. After changing it or pulling a new version, run
`docker compose up -d --build`. If the update changes the dashboard files, run `dbt_job` and then the
[dashboard import](../README.md#try-it) too.

Each run also records rows, missing values and the newest period in the `source_periods`
check of each Form D staging table and of the Form ADV filings. It
[warns about unusual values](architecture.md#source-period-tracking) and never blocks a build.

## Change the dashboard

The [dashboard import](../README.md#try-it) replaces edits made in Superset. To keep an edit, export the dashboard from
Superset and replace the files in [`docker/superset/dashboards/`](../docker/superset/dashboards).
See the rules for the [fundraising](architecture.md#fundraising-dashboard) and
[private funds](architecture.md#private-funds-dashboard) dashboards.

## Warehouse migrations

`docker compose up -d` runs dbmate after Postgres is healthy. Both Dagster services wait
for migrations to succeed before starting. The first migration also adopts databases
created by the original initialization script and preserves ingestion history.

For an existing installation, let active jobs finish and run these commands from the
repository root. Stopping Dagster first prevents running services from using a schema
while it changes. `--build` is needed because an older image lacks newer packages.

```sh
docker compose stop dagster-daemon dagster-webserver
docker compose up -d --build
docker compose run --rm migrate status
```

If a migration fails, inspect `docker compose logs migrate`. Fix the cause and rerun
`docker compose up -d`. Each migration uses its own transaction. Earlier successful
migrations remain applied. Keep the volumes intact.

To change the warehouse schema, generate a file and edit its SQL in
[`db/migrations/`](../db/migrations/). Use the `warehouse` role's permissions and qualify
schema names explicitly. Apply pending versions in order and check the result.

```sh
docker compose run --rm migrate new add_revision_history
docker compose run --rm migrate migrate --strict
docker compose run --rm migrate status --exit-code
```

Keep merged migrations unchanged. Add a forward migration for corrections. To see when
each version ran and which database role applied it, query the migration ledger.

```sh
docker compose exec -T postgres psql -U warehouse -d warehouse \
  -c 'SELECT version, applied_at, applied_by FROM ops.schema_migrations ORDER BY version'
```

## Upgrade an old installation

Installations from before v1.0 need a one-time conversion that later versions no longer include.
Until then, jobs stop with `Inconsistent bronze inventory`. Back up both volumes and run
`git switch --detach 7579c79`. Follow the [migration](https://github.com/bahaozsahin/pe-data-platform/blob/7579c79/docs/operations.md#warehouse-migrations) and
[backfill](https://github.com/bahaozsahin/pe-data-platform/blob/7579c79/docs/operations.md#backfill-historical-manifests) steps of that version, then switch
back to `main` and run `docker compose up -d --build`.

## Audit bronze schema changes

Use `ops.schema_migrations` for reviewed dbmate migrations. The separate
[bronze schema audit](loading.md#bronze-schema-audit) records source-driven
additions. The [schema manager](loading.md#schema-locking-and-recovery)
checks this ledger after interrupted commits. Previews take no schema advisory lock
and write no events.

```sql
SELECT c.change_id, c.applied_at, c.change_type, c.physical_table_name, c.object_name,
       c.change_details, c.duration_ms, c.dagster_run_id AS schema_run,
       m.run_id AS manifest_run, m.source, m.file_name, m.version, m.member_name,
       f.raw_key
FROM ops.warehouse_schema_change c
JOIN ops.bronze_table m USING (source, file_name, version, table_name)
JOIN ops.ingestion_file f USING (source, file_name, version)
-- WHERE c.dagster_run_id = '<run_id>'
ORDER BY c.applied_at DESC, c.change_id DESC;
```

## Preview a bronze load

Run the [read-only planner](loading.md#bronze-load-planning) for one
published period. Use the filename and version from `ops.revision_history` to
preview a historical replay.

```sh
docker compose exec -T dagster-webserver python -m pe_platform.warehouse form_adv 2026-01
docker compose exec -T dagster-webserver python -m pe_platform.warehouse form_d 2026-Q1
docker compose exec -T dagster-webserver python -m pe_platform.warehouse form_adv 2026-01 \
  --replay "<file_name>" "<version>"
```

The JSON report lists the revisions, table decisions, reasons and estimated row writes.
Read `schema.status` even when the data outcome is `noop`. The preview checks
[schema history and the live catalog](loading.md#bronze-schema-planning)
in the same read-only snapshot. It never downloads files, executes DDL or loads rows.

| `schema.status` | Exit | Meaning |
|---|---|---|
| `ready` | 0 | Existing objects are compatible. |
| `changes_required` | 0 | Review `schema.actions` for proposed tables, nullable columns and period indexes. |
| `blocked` | 1 | Inspect `schema.issues` for expected and actual definitions and any related audit IDs. All schema actions are withheld. |

`schema.retained_columns` lists established columns omitted by the incoming headers.
For example, an older replay keeps columns added later. A missing target, incomplete
inventory or inconsistent load provenance still exits with an error before a report.

## Load a bronze period

`form_adv_job` and `form_d_job` load new revisions by themselves. Use this manual job for
previews, replays and [repairs](#verify-loaded-data).

After publication, open `warehouse_bronze_load_job` in Dagster Launchpad.
Preview the latest delivery with this configuration.

```yaml
ops:
  load_bronze_period:
    config:
      source: form_adv
      period: "2026-01"
      dry_run: true
```

For the CLI, save it as `load.yaml` and run the following command in Bash.

```sh
docker compose exec -T dagster-webserver dagster job execute -m pe_platform.definitions -j warehouse_bronze_load_job -c /dev/stdin < load.yaml
```

In Dagster **Runs**, review the `STEP_OUTPUT` event for the selected archive,
proposed schema changes and estimated writes. The CLI does not print it. Preview
is the default. Set `dry_run: false`
to prepare any missing objects and load the latest publication at locked
replanning time. The target can change after preview. For an explicit
historical replay, supply both `file_name` and `version` under `config`.
Replay can replace newer data and always records a successful confirmation.

Check the resulting load ID, row counts, retries and timings in the step output.
An ordinary `noop` keeps the current load ID and creates no new audit record.
For an unresolved commit, [inspect the candidate ID](#audit-warehouse-loads)
and Dagster run before attempting another load. Earlier schema changes may
already have committed. Form D uses a quarter such as `2026-Q1`.

## Audit revisions

After migration, open `docker compose exec postgres psql -U warehouse -d warehouse`.
Use the first query to find a delivery, then inspect the affected tables for that period.

```sql
SELECT source, period, revision_number, previous_version, version, downloaded_at,
       comparison_status, row_delta, tables_changed, tables_added, tables_removed,
       is_latest_download, is_current_bronze, is_current_warehouse
FROM ops.revision_history
ORDER BY source, period, revision_number;

SELECT revision_number, table_name, change_type, row_delta, content_changed,
       rejects_changed, previous_raw_key, raw_key,
       (previous_manifest).parquet_key AS previous_parquet,
       (current_manifest).parquet_key AS current_parquet
FROM ops.revision_table_changes
WHERE source = 'form_adv' AND period = '2026-01' AND change_type <> 'unchanged'
ORDER BY revision_number, table_name;
```

A zero row delta can hide corrected values. Check the change flags and
[comparison status](loading.md#comparing-revisions). A single published
delivery shows an initial baseline. A gap is reported as `unavailable`.

To compare the latest lake delivery directly with the archive currently loaded
in Postgres, use the two current views. Periods awaiting their first load have
no warehouse match and are omitted.

```sql
SELECT b.source, b.period, w.version AS loaded, b.version AS published,
       d.table_name, d.change_type, d.row_delta
FROM ops.current_bronze_revision b
JOIN ops.current_warehouse_revision w USING (source, period)
CROSS JOIN LATERAL ops.compare_bronze_revisions(
    b.source, w.file_name, w.version, b.file_name, b.version
) d
WHERE d.change_type <> 'unchanged';
```

## Audit warehouse loads

The [table audit](loading.md#table-load-audit-and-physical-provenance)
distinguishes the archive that confirmed each table from the one that supplied its
rows. [Physical row reconciliation](loading.md#physical-row-reconciliation)
checks counts and lineage against the original supplier. These queries return no rows
until the Postgres loader records a successful load.

```sql
SELECT source, period, table_name, action, action_reason, verified_rows,
       rows_deleted, rows_copied, confirmed_file, confirmed_version,
       physical_load_id, physical_file, physical_version
FROM ops.current_warehouse_table
ORDER BY source, period, table_name;

-- Full history includes removals, which disappear from the current view.
SELECT l.load_id, l.source, l.file_name, l.version, l.completed_at,
       t.table_name, t.action, t.physical_load_id, t.duration_ms
FROM ops.warehouse_load l JOIN ops.warehouse_load_table t USING (load_id)
ORDER BY l.completed_at DESC, l.load_id DESC, t.table_name;
```

### Check a load after a crash

If a run dies without a result, check whether its load was saved. Do this before
repeating a replay or repair. Use the run ID from Dagster and your source and period.

```sql
SELECT l.load_id, l.version, l.load_reason, l.completed_at,
       l.load_id = c.load_id AS is_current
FROM ops.warehouse_load l
JOIN ops.ingestion_file f USING (source, file_name, version)
JOIN ops.current_warehouse_revision c ON (c.source, c.period) = (f.source, f.period)
WHERE f.source = 'form_adv' AND f.period = '2026-01' AND l.dagster_run_id = '<run_id>';
```

- **One row, `is_current` true:** the load was saved. Do not repeat it.
- **One row, `is_current` false:** it was saved and a later load followed.
  Repeating a replay would [undo that load](loading.md#repeated-requests-after-a-worker-crash).
- **No row:** nothing was saved, provided the failed worker has stopped and its
  database session has closed. Repeat the request.

## Verify loaded data

Recompute one period's checksums from Postgres. This
[deep verification](loading.md#deep-verification) finds changed values
that row counts miss. It is read-only and reads every row of the period.

```sh
docker compose exec -T dagster-webserver python -m pe_platform.warehouse.verify form_adv 2026-01
```

The JSON report lists each problem with its table, expected and actual result, and
the load that supplied the rows. Exit code 0 means verified and 1 a mismatch. Code 2
means the period was never loaded or its audit is incomplete. An exit without a report,
such as a lost connection, says nothing about the data.

An ordinary reload does not fix a mismatch. To rewrite every table of the loaded
revision from its published files, run a [forced repair](loading.md#forced-repair)
with `warehouse_bronze_load_job`. Preview it first with `dry_run: true`, then verify again.

```yaml
ops:
  load_bronze_period:
    config:
      source: form_adv
      period: "2026-01"
      repair: true
      dry_run: false
```

A repair keeps the loaded revision, even if a newer one is published. It does not
fix schema damage or `unexpected_rows`.

## Compare two versions of a quarter

When the SEC republishes a Form D quarter, list the filings that changed:

```sh
docker compose exec -T dagster-webserver python -m pe_platform.warehouse.compare form_d 2026-Q1
```

The JSON report has both versions, when each was downloaded, inserted and deleted keys,
and old and new values. It compares the newest version with the one before it. Add
`--version` to explain an older one. Exit code 2 means there is nothing to compare or an
archived file is damaged. See [what it covers](loading.md#comparing-rows).
