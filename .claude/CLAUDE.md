# Private markets data platform

Local batch pipeline over public US private-markets filings: data lake -> warehouse -> dimensional
model -> BI. A portfolio project; open-source tools only, everything runs in Docker on one machine
(32 GB RAM, Docker capped at ~16 GB). See README.md for running it.
Follow `docs/architecture.md` (layers, contracts, naming, decisions, build order) when adding
anything; update it when a decision changes. Follow `CONTRIBUTING.md` for branches, conflicts and
PRs: never commit to `main`, one task per branch, never merge a PR.

## Stack
- Orchestration: Dagster 1.13 (`src/pe_platform/definitions.py`), webserver + daemon containers
- Lake: SeaweedFS S3 API, bucket `lake`, zones `raw/` (immutable zips, every revision),
  `bronze/` (Parquet, all columns text, newest revision), `rejects/` (malformed rows).
  The lake is the archive and replay source; nothing queries it except the Postgres loader.
  Chosen over MinIO (free edition in maintenance mode); plain Parquet, not Iceberg, since there is
  one writer and one reader.
- Warehouse: Postgres 17, database `warehouse`. All data after bronze lives here:
  - `ops`: ingestion state (`ops.ingestion_file`)
  - `bronze`: bronze Parquet loaded as-is, all text (planned: Dagster asset per source, delete the
    period's rows then `COPY`, so reruns are idempotent)
  - `staging`: typed and cleaned by dbt (planned)
  - `marts`: dimensional model built by dbt, read by role `bi_reader`
- Transformations (planned): dbt Core with dbt-postgres, run from Dagster via dagster-dbt.
  No DuckDB storage layer.
- Entity resolution (planned): Splink as a Dagster asset reading `staging` and writing clusters back
  to Postgres; DuckDB may serve as its in-memory engine only.
- BI: Superset 6.1 under compose profile `bi`, no Redis/Celery

Flow: upstream -> `raw/` -> `bronze/` (SeaweedFS) -> `bronze.*` -> `staging.*` -> `marts.*` (Postgres)
-> Superset

## Sources
- Form ADV Part 1 (monthly, 2025+): catalogue JSON at
  `reports.adviserinfo.sec.gov/reports/foia/reports_metadata.json`, files at
  `/reports/foia/advFilingData/{year}/{file}`. No contact needed. Old months get republished, so
  file identity is name + uploadedOn + size.
- Form D (quarterly): sec.gov returns 403 without `SEC_USER_AGENT` containing a contact email,
  set by the user in `.env`. Its download and TSV parsing are untested so far.
- Key join: `*_schedule_d_7b1a22` maps an adviser's private fund (`FilingID`, `ReferenceID`)
  to a Form D file number.
- Later phases: CalPERS fund performance (unreachable from this machine so far), BDC holdings.

## Conventions
- Run Python, tests and Dagster jobs inside the container:
  `docker compose exec -T dagster-webserver pytest -q tests` and
  `docker compose exec -T dagster-webserver dagster job execute -m pe_platform.definitions -j <job>`
- Ingestion is idempotent: state is written after data; reruns must download nothing new.
- Bronze stays untyped; typing and cleaning belong in the staging layer.
- Malformed rows are quarantined, never silently dropped; the reject gate fails systematic breakage.
- Pin exact versions (Python packages and Docker images).
- Never read or print `.env` secrets; never send the user's email anywhere except as SEC's User-Agent
  when the user has set it.
- `docker compose down -v` deletes the lake and warehouse; don't run it without asking.
- Bash tool commands over ~8 KB fail on this machine; write files with the Write tool instead.
