# Private markets data platform

[![CI](https://github.com/bahaozsahin/pe-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/bahaozsahin/pe-data-platform/actions/workflows/ci.yml)

**Which US companies and funds raise money privately, and how much do they say they have sold?**

This pipeline turns public [SEC Form D filings](https://www.sec.gov/dera/data/form-d) into a
fundraising dashboard. Python and Dagster archive each observed revision in SeaweedFS and load
changed tables into PostgreSQL. dbt builds and tests the models that Apache Superset charts.
The stack runs locally in Docker.

![Form D fundraising dashboard](docs/images/fundraising-dashboard.jpg)

The [December 2026 release check](docs/verification.md#source-coverage-and-storage) loaded
**11.1 million rows across 107 bronze tables** for Form D and Form ADV. The dashboard uses
Form D alone. All **614 dashboard comparisons** matched an independent calculation from
the source text.

In a [synthetic benchmark](docs/verification.md#loading-only-what-changed), correcting one of
50 tables took **0.50 s** with selective loading and **5.50 s** with full-period replacement.
An unchanged run rewrote zero rows.

**Jump to:** [What the data shows](#what-the-data-shows) · [Try it](#try-it) ·
[How it works](#how-it-works) · [The tools, and why](#the-tools-and-why) · [Explore the data](#explore-the-data) ·
[Can I trust it?](#can-i-trust-it) · [Help](#when-something-goes-wrong)

## What the data shows

The dashboard covers 65,550 new Form D notices filed from 2025-Q1 through 2026-Q3.

| Who is raising | New offerings | Median amount sold | Nothing sold yet |
|---|---|---|---|
| Companies and others (not a pooled fund) | 30,350 | $1.50M | 19% |
| Venture capital funds | 14,695 | $441k | 17% |
| Private equity funds | 9,919 | $5.51M | 51% |
| Other investment funds | 7,470 | $5.00M | 34% |
| Hedge funds | 3,116 | $20.0M | 39% |

Of the 9,919 new private equity fund offerings, **51% reported zero sales at filing**.
The $5.51M median covers only those reporting a positive amount. One fund can file several
offerings. See the [limits](#limits) before interpreting the amounts.

## Try it

Install Git, Python 3.10 or newer for the setup script, and [Docker](https://docs.docker.com/get-started/get-docker/)
with Compose. The containers peaked at 2.7 GB with Form D in [earlier runs](docs/verification.md#from-a-fresh-clone)
and at 3.8 GiB with [Form ADV loaded too](docs/verification.md#source-coverage-and-storage).
Allow extra memory for Docker, the build and your operating system.

**1. Get the code and create your settings.** The script writes a `.env` file with random passwords.

```sh
git clone https://github.com/bahaozsahin/pe-data-platform.git
cd pe-data-platform
python scripts/init_env.py
```

**2. Introduce yourself to the SEC.** It asks automated visitors for a contact. Open `.env` and set
`SEC_USER_AGENT=<app name> <your email>`. Replace both placeholders. Form D requests use
this value as their HTTP User-Agent, including when following download links and redirects.

**3. Start everything.** Allow a few minutes for the first build.

```sh
docker compose --profile bi up -d --build
docker compose --profile bi ps -a
```

Wait for `dagster-webserver` and `superset` to become healthy. The one-time `migrate` service should exit
with code 0. Repeat the second command to check progress.

**4. Load the filings and import the dashboard.** Run these commands in order. Wait for each
Dagster job to report `RUN_SUCCESS` before continuing.

```sh
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j form_d_job
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j dbt_job
docker compose exec superset superset import-directory -o /app/dashboards
```

**5. Look around.** Open the
[dashboard](http://localhost:8088/superset/dashboard/form-d-fundraising/) and sign in as `admin` with
the `SUPERSET_ADMIN_PASSWORD` from `.env`.

| Open | To see | Sign in |
|---|---|---|
| [Superset](http://localhost:8088) | The dashboard | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| [Dagster](http://localhost:3000) | Every step, its runs and its logs | none |
| [File browser](http://localhost:8888/buckets/lake/) | The archived SEC files | none |
| Postgres on `localhost:5432` | The tables | `warehouse` / `WAREHOUSE_PASSWORD` |

These are reachable only from your own computer.

- **Refresh the data.** Repeat the first two commands in step 4. Import again only when the
  dashboard definition changes. For daily runs, enable the Form D and dbt schedules in
  Dagster under **Automation**. Schedules start disabled.
- **Add investment advisers:** run `form_adv_job` the same way as `form_d_job`. It adds about 10
  million rows of [Form ADV](https://adviserinfo.sec.gov/adv), which the dashboard does not use yet.
- **Stop:** `docker compose --profile bi stop` keeps all data. `docker compose --profile bi down -v`
  **deletes** it.

## How it works

Form D follows the full path below. Form ADV currently stops at PostgreSQL bronze.

```mermaid
flowchart LR
    sec["SEC website<br>zip files"] -->|"Python<br>downloads"| raw
    subgraph lake["Archive · SeaweedFS"]
        raw["Original zips"] -->|"PyArrow<br>converts"| parquet["Parquet files"]
    end
    subgraph pg["Database · Postgres"]
        bronze["bronze<br>the SEC's text, unchanged"] -->|"dbt<br>cleans and tests"| staging["staging<br>dates, numbers, clean IDs"]
        staging -->|"dbt<br>models"| marts["marts<br>issuers and filings"]
    end
    parquet -->|"Python loads<br>what changed"| bronze
    marts --> dash["Dashboard · Superset"]
```

1. **Download.** A Python job asks the SEC which files exist and fetches only the ones it has not
   seen. When the SEC republishes a file, the archive retains each version the pipeline captures.
2. **Archive.** The original zips go into SeaweedFS and are never changed. A Parquet copy is stored
   next to them, because it is much faster to read and compare.
3. **Load.** Checksums show which tables changed, and only those are replaced in Postgres. Each
   month or quarter is one transaction, so readers never see half a load.
4. **Clean and test.** dbt converts text into dates and numbers and builds two marts.
   One has a row per issuer, the other a row per filing, including amendments.
5. **Show.** Superset queries the marts through the read-only `bi_reader` role.

**Dagster** shows the dependencies between assets and the outcome of each run. Ingestion and
dbt run as separate jobs. Check both before interpreting a dashboard refresh.

Four ideas hold it together:

- **Safe to repeat.** Ingestion skips archived revisions and completed loads. dbt rebuilds
  its tables on each run.
- **Nothing is lost silently.** Broken rows are set aside and counted. Too many of them fail the run.
- **Keep the original.** Every number can be traced back to the exact SEC file it came from.
- **File failures are isolated.** Once the catalogue is available, healthy archives can load
  even if another lookup fails. The run reports failed files at the end.

## The tools, and why

| Tool | What it does here | Why this one |
|---|---|---|
| [Dagster](https://dagster.io) | Runs the jobs, schedules and checks | It thinks in tables, not just tasks, so you can see what each table is built from. dbt's models and tests show up in the same picture. |
| [SeaweedFS](https://github.com/seaweedfs/seaweedfs) | Stores ZIPs, Parquet and rejected rows | A single local container provides an S3-compatible API. |
| [Parquet](https://parquet.apache.org) and [PyArrow](https://arrow.apache.org/docs/python/) | A compact copy of each table | Small, quick to read, and the checksums are calculated from it. |
| [Postgres](https://www.postgresql.org) | Holds all tables and the load history | Millions of rows fit easily in one database. That means one place to query, test and secure. |
| [dbt](https://www.getdbt.com) | Cleans the data and builds the final tables | Each table is a readable SQL file with its tests and documentation beside it. |
| [Superset](https://superset.apache.org) | The dashboard | Open source, and the whole dashboard is saved as files in this repo, so anyone can rebuild it. |
| [dbmate](https://github.com/amacneil/dbmate) | Changes the database structure | Plain SQL files, applied in order when the system starts. |
| [Docker Compose](https://docs.docker.com/compose/) | Runs it all | The same versions on every computer, started with one command. |
| [GitHub Actions](.github/workflows/ci.yml) | Tests every change | Runs the tests against a real Postgres, tries out the migrations and builds both images. |

More of the reasoning, including when each choice should be reconsidered, is in the
[decisions table](docs/architecture.md#decisions).

### Where things live

```text
src/pe_platform/     Python: download, archive and load
  assets/            the Dagster steps, one file per source
  warehouse/         planning, loading and checking Postgres
dbt/                 SQL models and data tests
db/migrations/       database structure
docker/              images, Dagster settings and the saved dashboard
tests/               Python and SQL tests
docs/                the details
```

## Explore the data

Open a database prompt with `docker compose exec postgres psql -U warehouse -d warehouse`. The two
tables to know are `marts.fct_offering`, with one row per filing, and `marts.dim_issuer`, with one
row per issuer identified by CIK. Which industries file the most new offerings?

```sql
SELECT industry_group, count(*) AS new_offerings,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY total_amount_sold)
           FILTER (WHERE total_amount_sold > 0) AS median_sold
FROM marts.fct_offering
WHERE NOT is_amendment
GROUP BY industry_group
ORDER BY new_offerings DESC;
```

### Follow one number back to the SEC

In the seven quarters shown above, one coal mining notice reported $507M sold.
This query traces the filing to the archived revision that supplied its bronze row.

```sql
SELECT f.accession_number, d.entity_name, f.total_amount_sold,
       o."TOTALAMOUNTSOLD" AS bronze_text, i.source_url, i.version, i.sha256
FROM marts.fct_offering f
JOIN marts.dim_issuer d USING (cik)
JOIN bronze.form_d__offering o ON o."ACCESSIONNUMBER" = f.accession_number
JOIN ops.ingestion_file i ON (i.source, i.file_name, i.version)
                           = ('form_d', o._source_file, o._source_version)
WHERE f.accession_number = '0002125750-26-000001';
```

It is Clinch Resources Ltd., filing `0002125750-26-000001`. The
[original on sec.gov](https://www.sec.gov/Archives/edgar/data/2125750/000212575026000001/xslFormDX01/primary_doc.xml)
says the same $507,055,000.

### What the dashboard counts

| On the dashboard | Meaning |
|---|---|
| New notices | The first filing of an offering |
| Amendments | Later filings that update it |
| Issuers | Distinct primary issuer CIKs across the selected notices and amendments |
| Median amount sold | The middle value of new notices that report more than zero |
| Nothing sold yet | Share of new notices that report zero |

Amendments restate cumulative amounts. Across the seven quarters above, summing all filings
would give $21.94 trillion, compared with $1.26 trillion for new notices alone.

## Can I trust it?

These [December 2026 checks](docs/verification.md#v101-release-check) used a fresh clone
and empty storage. Failure tests used separate fixtures. Live SEC coverage can change.

| Check | Result |
|---|---|
| First run | 824,393 Form D rows loaded in 43 seconds, modeled in 19 and the dashboard imported in 6 |
| Run it again | No new archive downloads or bronze row replacements. Rebuilt dbt tables had identical contents. |
| Dashboard | All 614 groups and filter cases matched a [calculation from archived ZIPs](docs/verification.md#form-d-accuracy) |
| Recovery | A controlled run reported two failed archives. The next run fetched just those two. |
| Full warehouse | 11,091,964 rows loaded across 107 bronze tables. Another 119 Form ADV rows were quarantined. |

### Limits

- **Amounts are what filers report.** The SEC does not check them, and they are not always cash. The
  coal mining example is the value of shares issued in a merger.
- **They are not money raised per quarter.** An amount counts from the start of the offering, which
  can be years before the filing.
- **Not every private deal is here.** Some offerings never file a Form D, and this project starts in 2025.
- **Issuer names can change.** The dimension uses the newest filing for each CIK.
- **Form D corrections** were tested with edited copies of a real file. The verification
  runs did not encounter a live correction.

## When something goes wrong

| Problem | What to do |
|---|---|
| A job stopped halfway | Start a fresh run. Ingestion checks completed work and dbt rebuilds its models. |
| Form D reports `RevisionMismatch` | The archive's revision changed or could not be confirmed. Start a new `form_d_job` to check the current version. |
| A run names failed files | Check the [file counts](docs/operations.md#load-new-data). Start a fresh source job to retry discovery and downloads. |
| A new run stays queued after a crash | Cancel the dead runs in Dagster under **Runs**, or wait. They end after three hours. |
| `Set SEC_USER_AGENT in .env` | Do step 2 above, then run `docker compose --profile bi up -d`. |
| `dbt_job` fails a test | A model can already be replaced when its test fails. Dependent builds are skipped. Check the failed rule, fix the cause and rerun. |
| The dashboard shows old numbers | Charts are remembered for an hour. Use **Refresh dashboard**. |
| The data looks wrong | [Check it, then repair it](docs/operations.md#verify-loaded-data). |
| A migration fails | [Read its log and try again](docs/operations.md#warehouse-migrations). |

Still stuck? [Open an issue](https://github.com/bahaozsahin/pe-data-platform/issues) and include the
command and error message. Remove credentials and personal details before sharing logs.

## Learn more

- [Architecture](docs/architecture.md): the layers, the tables and the reasons behind them
- [How loading works](docs/loading.md): versions, checksums, transactions and recovery in detail
- [Operations](docs/operations.md): commands for running, checking and repairing the pipeline
- [Results](docs/verification.md): what was tested and what came out
- [Roadmap](docs/roadmap.md): next, linking private funds to the advisers who run them
- [Contributing](CONTRIBUTING.md): ideas, questions and fixes are welcome

Released under the [MIT licence](LICENSE). This is an independent project, not connected to the SEC.
Nothing here is investment advice.
