# Private markets data platform

A local, open-source batch pipeline over public US private-markets filings.

```mermaid
flowchart LR
    adv["Form ADV<br>monthly"] --> raw
    fd["Form D<br>quarterly"] --> raw
    subgraph lake["SeaweedFS (S3 API)"]
        raw["raw<br>immutable zips"] --> bronze["bronze<br>Parquet"]
    end
    subgraph pg["Postgres"]
        pgb["bronze"] --> stg["staging (dbt)"] --> marts["marts (dbt)"]
    end
    bronze --> pgb
    marts --> bi["Superset"]

    classDef planned stroke-dasharray: 5 5
    class pgb,stg,marts planned
```

Dagster orchestrates every step; Postgres `ops` keeps ingestion state. Dashed boxes are next.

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
| SeaweedFS file browser | http://localhost:8888/buckets/lake/ | none |
| SeaweedFS cluster status | http://localhost:9333 | none |
| Postgres | localhost:5432 | see `docker/postgres/init.sh` |

Launch `form_adv_job` or `form_d_job` from Dagster. Schedules exist but are off by default.

Form D comes from sec.gov, which asks automated clients for a contact. Set
`SEC_USER_AGENT=<app name> <your email>` in `.env`, then run `docker compose up -d`.

Tests: `docker compose exec dagster-webserver pytest tests`

## Design notes

Full reference: [docs/architecture.md](docs/architecture.md).

- **Revisions:** upstream republishes old months, so a file's identity is name + upload time + size.
  Every revision stays in `raw/`; `bronze/` holds the newest one.
- **Idempotent:** state is written after the data, so interrupted runs can simply be rerun.
- **Bronze is all text:** typing belongs in the dbt staging layer.
- **Postgres holds everything after bronze:** the lake is the archive; dbt (dbt-postgres) builds
  `staging` and `marts` in the warehouse.
- **Bad rows:** quarantined in `rejects/`; systematic breakage fails the run.
- **Adviser to offering link:** `*_schedule_d_7b1a22` maps a fund (`FilingID`, `ReferenceID`) to a
  Form D file number.

`docker compose down -v` deletes the lake and the warehouse.
