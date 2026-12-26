# Private markets data platform

**How do new private offerings, and the amounts they report sold, vary by industry and fund type?**

US companies and private funds that raise money without a public offering usually file
[Form D](https://www.sec.gov/dera/data/form-d) with the SEC. This
project downloads every filing since 2025, cleans and tests the data, and answers the question
in a dashboard. It is a batch pipeline of open-source tools that runs in Docker on one machine.

![Form D fundraising dashboard](docs/images/fundraising-dashboard.jpg)

| Fund type | New notices | Median amount sold | Nothing sold yet |
|---|---|---|---|
| Not a pooled fund | 30,350 | $1.50M | 19% |
| Venture capital fund | 14,695 | $441k | 17% |
| Private equity fund | 9,919 | $5.51M | 51% |
| Other investment fund | 7,470 | $5.00M | 34% |
| Hedge fund | 3,116 | $20.0M | 39% |

Filings from 2025-Q1 to 2026-Q3. The median covers new notices that report a sale. Read the
[limitations](#limitations) before using these figures.

## Measured results

From a [fresh clone and empty storage](docs/roadmap.md#pipeline-verification):

| Check | Result |
|---|---|
| First run | 7 SEC archives and 824,393 rows downloaded and loaded in 71 s, then modeled in 23 s |
| Run again | Nothing downloaded or loaded, every table identical |
| Dashboard | 614 of 614 results match separate calculations on the raw text |
| Broken test file | Caught by a data test, dashboard unchanged |
| Peak memory | 2.7 GB for all containers |

The same loader also holds [5.1 million Form ADV rows](docs/roadmap.md#full-adv-deployment) in 101
tables. They are not modeled yet.

## Quick start

You need Docker with Compose, Git and Python 3.

```sh
git clone https://github.com/bahaozsahin/pe-data-platform.git
cd pe-data-platform
python scripts/init_env.py
```

This creates `.env` with random passwords. The SEC asks automated clients for a contact, so set
`SEC_USER_AGENT=<app name> <your email>` in that file. Then start everything:

```sh
docker compose --profile bi up -d --build
```

Download and load the filings, build the tables, and load the dashboard:

```sh
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j form_d_job
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j dbt_job
docker compose exec superset superset import-directory -o /app/dashboards
```

Open the [dashboard](http://localhost:8088/superset/dashboard/form-d-fundraising/) and sign in as
`admin` with `SUPERSET_ADMIN_PASSWORD` from `.env`.

| Service | URL | Login |
|---|---|---|
| Superset | http://localhost:8088 | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Dagster | http://localhost:3000 | none |
| SeaweedFS file browser | http://localhost:8888/buckets/lake/ | none |
| Postgres | localhost:5432 | see [`init.sh`](docker/postgres/init.sh) |

You can also launch the jobs in Dagster. Daily schedules exist but are off by default.
`docker compose stop` keeps all data. `docker compose down -v` **deletes** the lake and the
warehouse.

## How it works

```mermaid
flowchart LR
    adv["Form ADV<br>monthly"] --> raw
    fd["Form D<br>quarterly"] --> raw
    subgraph lake["SeaweedFS (S3 API)"]
        raw["raw<br>immutable zips"] --> bronze["bronze<br>Parquet"]
    end
    subgraph pg["Postgres"]
        ops["ops · manifests and audit"] -->|prepare schema| pgb["bronze tables"]
        pgb --> stg["staging (dbt)"] --> marts["marts (dbt)"]
    end
    bronze -->|manifest| ops
    bronze -->|Dagster load| pgb
    marts --> bi["Superset"]
```

- **Every revision is kept.** The SEC republishes old files. Each version is archived, and only
  tables that changed are reloaded.
- **Safe to rerun.** State is written after the data, so an interrupted run can be started again.
- **Typed late.** Bronze is the SEC's text unchanged. dbt converts it, and a value that cannot be
  converted fails the run.
- **No silent loss.** Malformed rows are set aside and counted. Too many fail the run.

The dbt models behind the dashboard:

```mermaid
flowchart LR
    b1["bronze.form_d__formdsubmission"] --> s1["stg_form_d__submissions"]
    b2["bronze.form_d__issuers"] --> s2["stg_form_d__issuers"]
    b3["bronze.form_d__offering"] --> s3["stg_form_d__offerings"]
    s1 & s2 --> dim["dim_issuer<br>one row per company"]
    s1 & s2 & s3 --> fct["fct_offering<br>one row per filing"]
    fct --> dash["Fundraising dashboard"]
```

## What the numbers mean

| Measure | Definition |
|---|---|
| New notices | First filings of an offering |
| Amendments | Filings that update an earlier notice |
| Issuers | Different primary issuers in the selected filings |
| Median amount sold | New notices that report more than zero. The total since the offering began. |
| Nothing sold yet | Share of new notices that report zero |

An amendment repeats its offering's total, so amounts use new notices only. Adding amendments
would turn $1.26 trillion into $21.94 trillion.

To query the tables, open `docker compose exec postgres psql -U warehouse -d warehouse`:

```sql
SELECT industry_group, count(*) AS new_notices,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY total_amount_sold) AS median_sold
FROM marts.fct_offering
WHERE NOT is_amendment AND total_amount_sold > 0
GROUP BY industry_group
ORDER BY new_notices DESC;
```

### Trace a figure to its filing

The dashboard shows one new notice in coal mining, with $507M sold. This finds the filing and the
SEC archive it came from:

```sql
SELECT f.accession_number, d.entity_name, f.total_amount_sold,
       o."TOTALAMOUNTSOLD" AS bronze_text, i.source_url, i.version, i.sha256
FROM marts.fct_offering f
JOIN marts.dim_issuer d USING (cik)
JOIN bronze.form_d__offering o ON o."ACCESSIONNUMBER" = f.accession_number
JOIN ops.ingestion_file i ON (i.source, i.file_name, i.version)
                           = ('form_d', o._source_file, o._source_version)
WHERE f.industry_group = 'Coal Mining' AND NOT f.is_amendment;
```

It returns `0002125750-26-000001`, Clinch Resources Ltd. The
[filing on sec.gov](https://www.sec.gov/Archives/edgar/data/2125750/000212575026000001/xslFormDX01/primary_doc.xml)
reports the same $507,055,000.

## Data quality

- **Download:** file size and zip integrity are checked, and every file gets a checksum.
- **Load:** row counts are checked before each commit. [Deep verification](docs/operations.md#verify-loaded-data)
  recomputes checksums from Postgres.
- **dbt:** keys, relationships, filing types and exactly one primary issuer per filing. Counts and
  amounts must match between layers. A failed test stops the tables that depend on it.
- **Warnings:** unusual values and missing-value counts are recorded and never block a run.

`docker compose exec dagster-webserver pytest tests` skips the tests that need a disposable
database. [CI](.github/workflows/ci.yml) runs them all.

## Limitations

- **Amounts are what filers report.** The SEC does not check them, and they are not always cash.
  The coal mining filing above values shares issued in a merger.
- **Not money raised per quarter.** The amount runs from the start of an offering, which can be
  years before the filing.
- **Only Form D filings since 2025.** Many amendments update notices from before then. Offerings
  that file no Form D are missing.
- **One name per company.** It comes from the newest filing. Older names stay in staging.
- **Not proven yet:** the daily schedules, and a correction published by the SEC itself. Corrections
  were tested with edited copies of a real file.

## When something fails

| Problem | What to do |
|---|---|
| A job stopped or lost its connection | Run it again. Finished work is skipped. |
| A new run stays queued after a crash | Cancel the dead runs in Dagster under **Runs**, or wait: they end after three hours. |
| A run names failed files | Everything else was loaded. See the log of the earlier step. The next run tries them again. |
| `Set SEC_USER_AGENT in .env` | Set it, then run `docker compose --profile bi up -d`. |
| `dbt_job` fails a test | Marts that depend on the failed table keep their previous data. Fix the cause and rerun. |
| The dashboard shows old numbers | Charts are cached for an hour. Use **Refresh dashboard**. |
| The SEC republished a quarter | `form_d_job` loads it. [List the filings that changed](docs/operations.md#compare-two-versions-of-a-quarter). |
| Loaded data looks wrong | [Verify it, then repair it](docs/operations.md#verify-loaded-data). |
| A migration fails | [Read its log and rerun](docs/operations.md#warehouse-migrations). |

## More

- [Operations](docs/operations.md): dbt and dashboard changes, migrations, replays, audits and repairs
- [Architecture](docs/architecture.md): layers, contracts and the reasons behind decisions
- [Roadmap](docs/roadmap.md): what is done, how it was verified, and Form ADV fund data next
- [Contributing](CONTRIBUTING.md)
- [MIT licence](LICENSE)
