# Operations

Commands for running, checking and repairing the pipeline. Start with the
[quick start](../README.md#quick-start). The reasons behind each step are in
[architecture.md](architecture.md).

| Task | Section |
|---|---|
| Change dbt models or the dashboard | [dbt](#change-dbt-models), [dashboard](#change-the-dashboard) |
| Change the warehouse schema | [Migrations](#warehouse-migrations) |
| Preview, load or replay a period | [Schemas](#prepare-postgresql-bronze-schemas), [preview](#preview-a-bronze-load), [load](#load-a-bronze-period) |
| See what changed | [Revisions](#audit-revisions), [schema](#audit-bronze-schema-changes), [loads](#audit-warehouse-loads), [filings](#compare-two-versions-of-a-quarter) |
| Recover | [After a crash](#check-a-load-after-a-crash), [verify and repair](#verify-loaded-data) |
| Upgrade an old installation | [Backfill](#backfill-historical-manifests) |

## Load new data

`form_adv_job` and `form_d_job` end by loading periods whose newest revision was never loaded
into Postgres. [Restored older revisions](architecture.md#warehouse-assets) stay until a newer
one is published.

SeaweedFS also serves its S3 API on http://localhost:8333, with `S3_ACCESS_KEY` and
`S3_SECRET_KEY` from `.env`, and its cluster status on http://localhost:9333.

## Change dbt models

The dbt project is part of the image. After changing it or pulling a new version, run
`docker compose up -d --build`.

Each run also records rows, missing values and the newest quarter in the `source_periods`
check of each staging table. It [warns about unusual values](architecture.md#source-period-tracking)
and never blocks a build.

## Change the dashboard

The [dashboard import](../README.md#quick-start) replaces edits made in Superset. To keep an edit, export the dashboard from
Superset and replace the files in [`docker/superset/dashboards/`](../docker/superset/dashboards).
See the [dashboard rules](architecture.md#fundraising-dashboard).

## Backfill historical manifests

For archives converted before revision-specific publication, launch
`bronze_manifest_backfill_job` in Dagster. The default run lists eligible archives
and total ZIP bytes without accessing the lake. New installations can skip this step.

To reconstruct one month, use this Launchpad configuration.

```yaml
ops:
  backfill_manifests:
    config:
      source: form_adv
      period: "2026-01"
      dry_run: false
```

Use `form_d` and a quarter such as `"2026-Q1"` for Form D. Omit `period` for all
periods and `source` for both sources. Review the preview before setting `dry_run`
to false. The job reads local ZIPs and retains old objects, so allow space for
another copy of the converted data. Review `legacy_unverified` in the run log for
tables without an independent comparison. Resolve discrepancies or wait for a
busy writer, then rerun. Completed revisions are skipped.

## Warehouse migrations

`docker compose up -d` runs dbmate after Postgres is healthy. Both Dagster services wait
for migrations to succeed before starting. The first migration also adopts databases
created by the original initialization script and preserves ingestion history.

For an existing installation, let active jobs finish and run these commands from the
repository root. Stopping Dagster first prevents running services from using a schema
while it changes.

```sh
docker compose stop dagster-daemon dagster-webserver
docker compose up -d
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

## Prepare PostgreSQL bronze schemas

After publishing a delivery, open `warehouse_schema_prepare_job` in Dagster's
Launchpad. Preview one period with the following configuration. The job defaults
to `dry_run: true`. Form D uses `form_d` and a quarter such as `2026-Q1`.

```yaml
ops:
  prepare_bronze_schema:
    config:
      source: form_adv
      period: "2026-01"
      dry_run: true
```

For the CLI, save the configuration as `schema.yaml` and run this from a shell
with input redirection. In PowerShell, pipe `Get-Content -Raw schema.yaml` into
the same command and omit `< schema.yaml`.

```sh
docker compose exec -T dagster-webserver dagster job execute -m pe_platform.definitions -j warehouse_schema_prepare_job -c /dev/stdin < schema.yaml
```

In Dagster **Runs**, open the run and review the `STEP_OUTPUT` event for the
filename, version and planned counts. Use the
[full preview](#preview-a-bronze-load) to inspect individual changes. A blocked
preview fails with drift details. To apply the exact revision you reviewed, set
`dry_run: false` and add both fields under `config`, replacing these placeholders.

```yaml
      file_name: "<file_name>"
      version: "<version>"
```

Omit both fields to select the latest publication at launch. A newer revision
can arrive between preview and apply. Explicit selection also supports older
deliveries and preserves later columns.

Apply returns `prepared` or `noop`. Both mean the schema is ready. Neither loads
rows. Check the run's audit IDs, retries and elapsed time in the step output.
If preparation fails, [inspect the ledger](#audit-bronze-schema-changes) by
`dagster_run_id` and resolve any drift or contention before rerunning the same
revision. Each completed table stays committed.

## Audit bronze schema changes

Use `ops.schema_migrations` for reviewed dbmate migrations. The separate
[bronze schema audit](architecture.md#bronze-schema-audit) records source-driven
additions. The [schema manager](architecture.md#schema-locking-and-recovery)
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

Run the [read-only planner](architecture.md#bronze-load-planning) for one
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
[schema history and the live catalog](architecture.md#bronze-schema-planning)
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
[comparison status](architecture.md#comparing-revisions). A single published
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

The [table audit](architecture.md#table-load-audit-and-physical-provenance)
distinguishes the archive that confirmed each table from the one that supplied its
rows. [Physical row reconciliation](architecture.md#physical-row-reconciliation)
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
  Repeating a replay would [undo that load](architecture.md#repeated-requests-after-a-worker-crash).
- **No row:** nothing was saved, provided the failed worker has stopped and its
  database session has closed. Repeat the request.

## Verify loaded data

Recompute one period's checksums from Postgres. This
[deep verification](architecture.md#deep-verification) finds changed values
that row counts miss. It is read-only and reads every row of the period.

```sh
docker compose exec -T dagster-webserver python -m pe_platform.warehouse.verify form_adv 2026-01
```

The JSON report lists each problem with its table, expected and actual result, and
the load that supplied the rows. Exit code 0 means verified and 1 a mismatch. Code 2
means the period was never loaded or its audit is incomplete. An exit without a report,
such as a lost connection, says nothing about the data.

An ordinary reload does not fix a mismatch. To rewrite every table of the loaded
revision from its published files, run a [forced repair](architecture.md#forced-repair)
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
archived file is damaged. See [what it covers](architecture.md#comparing-rows).
