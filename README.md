# Private markets data platform

A local, open-source batch pipeline over public US private-markets filings.

```
Form ADV (monthly)  --> raw (immutable zips) --> bronze (Parquet) --> [next: dbt + DuckDB] --> Postgres marts --> Superset
Form D (quarterly)  -/        SeaweedFS (S3 API)
                              Dagster orchestrates; Postgres `ops` keeps ingestion state
```

## Run

```
python scripts/init_env.py              # once: creates .env with random passwords
docker compose build
docker compose up -d                    # add `--profile bi` (also to build) for Superset
```

| Service | URL | Login |
|---|---|---|
| Dagster | http://localhost:3000 | none |
| Superset | http://localhost:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD` in `.env` |
| SeaweedFS S3 | http://localhost:8333 | `S3_ACCESS_KEY` / `S3_SECRET_KEY` |
| Postgres | localhost:5432 | see `docker/postgres/init.sh` |

Launch `form_adv_job` or `form_d_job` from Dagster. Schedules exist but are off by default.

Form D comes from sec.gov, which asks automated clients for a contact. Set
`SEC_USER_AGENT=<app name> <your email>` in `.env`, then run `docker compose up -d`.

Tests: `docker compose exec dagster-webserver pytest tests`

## Design notes

- **Revisions:** upstream republishes old months, so a file's identity is name + upload time + size.
  Every revision stays in `raw/`; `bronze/` holds the newest one.
- **Idempotent:** state is written after the data, so interrupted runs can simply be rerun.
- **Bronze is all text:** typing belongs in the dbt staging layer.
- **Bad rows:** quarantined in `rejects/`; systematic breakage fails the run.
- **Adviser to offering link:** `*_schedule_d_7b1a22` maps a fund (`FilingID`, `ReferenceID`) to a
  Form D file number.

`docker compose down -v` deletes the lake and the warehouse.
