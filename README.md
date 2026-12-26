# Private markets data platform

[![CI](https://github.com/bahaozsahin/pe-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/bahaozsahin/pe-data-platform/actions/workflows/ci.yml)

**Which US companies and funds raise money privately, and how much do they say they have sold?**

A startup or a private fund that raises money without going public usually tells the SEC, the US
markets regulator, by filing a [Form D](https://www.sec.gov/dera/data/form-d). Those filings are
public, but they arrive as zip files full of raw text. This project turns them into a dashboard you
can explore on your own computer.

It is a complete data pipeline in miniature: download, archive, load, clean, test and chart. It uses
only free, open-source tools, and everything runs in Docker. No cloud account needed.

![Form D fundraising dashboard](docs/images/fundraising-dashboard.jpg)

**Jump to:** [What the data shows](#what-the-data-shows) · [Try it](#try-it) ·
[How it works](#how-it-works) · [The tools, and why](#the-tools-and-why) · [Explore the data](#explore-the-data) ·
[Can I trust it?](#can-i-trust-it) · [Help](#when-something-goes-wrong)

## What the data shows

New offerings filed from 2025-Q1 to 2026-Q3:

| Who is raising | New offerings | Median amount sold | Nothing sold yet |
|---|---|---|---|
| Companies and others (not a pooled fund) | 30,350 | $1.50M | 19% |
| Venture capital funds | 14,695 | $441k | 17% |
| Private equity funds | 9,919 | $5.51M | 51% |
| Other investment funds | 7,470 | $5.00M | 34% |
| Hedge funds | 3,116 | $20.0M | 39% |

Half of all private equity funds file before they have sold anything. The median covers only
offerings that report a sale. Amounts are what filers report, so please read the
[limits](#limits) before quoting them.

## Try it

You need [Docker](https://docs.docker.com/get-started/get-docker/) with Compose, Git, Python 3 and
about 3 GB of free memory.

**1. Get the code and create your settings.** The script writes a `.env` file with random passwords.

```sh
git clone https://github.com/bahaozsahin/pe-data-platform.git
cd pe-data-platform
python scripts/init_env.py
```

**2. Introduce yourself to the SEC.** It asks automated visitors for a contact. Open `.env` and set
`SEC_USER_AGENT=<app name> <your email>`. It is sent only to sec.gov.

**3. Start everything.** The first build takes a few minutes.

```sh
docker compose --profile bi up -d --build
```

**4. Download the filings, build the tables and load the dashboard.** This takes about two minutes.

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

- **Stay up to date:** turn on the daily schedules in Dagster under **Automation**. They are off by default.
- **Add investment advisers:** run `form_adv_job` the same way as `form_d_job`. It adds about 10
  million rows of [Form ADV](https://adviserinfo.sec.gov/adv), which the dashboard does not use yet.
- **Stop:** `docker compose --profile bi stop` keeps all data. `docker compose --profile bi down -v`
  **deletes** it.

## How it works

Every filing makes the same trip, from left to right:

```mermaid
flowchart LR
    sec["SEC website<br>zip files"] -->|"Python<br>downloads"| raw
    subgraph lake["Archive · SeaweedFS"]
        raw["Original zips"] -->|"PyArrow<br>converts"| parquet["Parquet files"]
    end
    subgraph pg["Database · Postgres"]
        bronze["bronze<br>the SEC's text, unchanged"] -->|"dbt<br>cleans and tests"| staging["staging<br>dates, numbers, clean IDs"]
        staging -->|"dbt<br>models"| marts["marts<br>companies and filings"]
    end
    parquet -->|"Python loads<br>what changed"| bronze
    marts --> dash["Dashboard · Superset"]
```

1. **Download.** A Python job asks the SEC which files exist and fetches only the ones it has not
   seen. The SEC sometimes republishes an old file, so every version is kept.
2. **Archive.** The original zips go into SeaweedFS and are never changed. A Parquet copy is stored
   next to them, because it is much faster to read and compare.
3. **Load.** Checksums show which tables changed, and only those are replaced in Postgres. Each
   month or quarter is one transaction, so readers never see half a load.
4. **Clean and test.** dbt turns text into dates and numbers, then builds two tables: one row per
   company and one row per filing. A failed test stops everything that depends on it.
5. **Show.** Superset reads only those finished tables, with a database user that can see nothing else.

**Dagster** runs these steps in order, remembers every run and shows what failed. **Docker
Compose** starts all the parts together, so the whole system is a handful of commands.

Four ideas hold it together:

- **Safe to repeat.** Any job can be run again. Finished work is skipped, and an interrupted run
  picks up where it stopped.
- **Nothing is lost silently.** Broken rows are set aside and counted. Too many of them fail the run.
- **Keep the original.** Every number can be traced back to the exact SEC file it came from.
- **One bad file does not stop the rest.** Once the SEC catalogue is available, even a failed
  Form D archive lookup lets the other files load. The run reports the failures at the end.

## The tools, and why

| Tool | What it does here | Why this one |
|---|---|---|
| [Dagster](https://dagster.io) | Runs the jobs, schedules and checks | It thinks in tables, not just tasks, so you can see what each table is built from. dbt's models and tests show up in the same picture. |
| [SeaweedFS](https://github.com/seaweedfs/seaweedfs) | Stores the original files | It speaks the same language as Amazon S3 but runs in one small container. The better-known MinIO has put its free edition in maintenance mode. |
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
row per company. Which industries file the most new offerings?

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

The dashboard shows a single new offering in coal mining, with $507M sold. Where does that come from?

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

It is Clinch Resources Ltd., filing `0002125750-26-000001`. The
[original on sec.gov](https://www.sec.gov/Archives/edgar/data/2125750/000212575026000001/xslFormDX01/primary_doc.xml)
says the same $507,055,000.

### What the dashboard counts

| On the dashboard | Meaning |
|---|---|
| New notices | The first filing of an offering |
| Amendments | Later filings that update it |
| Issuers | Different companies or funds, counted once each |
| Median amount sold | The middle value of new notices that report more than zero |
| Nothing sold yet | Share of new notices that report zero |

Amendments repeat the total of their offering, so amounts use new notices only. Adding amendments
would turn $1.26 trillion into $21.94 trillion.

## Can I trust it?

Everything below was measured, and the [results page](docs/verification.md) says how.

| Check | Result |
|---|---|
| Fresh start | 824,393 Form D rows downloaded and loaded in 71 seconds, then modeled in 23 |
| Run it again | Nothing downloaded or loaded, every table identical |
| Dashboard | All 614 results match a separate calculation from the raw text |
| Broken test file | Caught by a data test, and the dashboard kept its last good data |
| Everything loaded | 10.8 million Form D and Form ADV rows, every table matching its checksum |

### Limits

- **Amounts are what filers report.** The SEC does not check them, and they are not always cash. The
  coal mining example is the value of shares issued in a merger.
- **They are not money raised per quarter.** An amount counts from the start of the offering, which
  can be years before the filing.
- **Not every private deal is here.** Some offerings never file a Form D, and this project starts in 2025.
- **One name per company:** the one in its newest filing.
- **A correction published by the SEC** has not come up yet. That path was tested with edited copies
  of a real file.

## When something goes wrong

| Problem | What to do |
|---|---|
| A job stopped halfway | Run it again. Finished work is skipped. |
| Form D reports `RevisionMismatch` | The archive's revision changed or could not be confirmed. Start a new `form_d_job` to check the current version. |
| A run names failed files | Everything else was loaded. The next run tries those files again. |
| A new run stays queued after a crash | Cancel the dead runs in Dagster under **Runs**, or wait. They end after three hours. |
| `Set SEC_USER_AGENT in .env` | Do step 2 above, then run `docker compose --profile bi up -d`. |
| `dbt_job` fails a test | Tables that depend on the failed one keep their previous data. Fix the cause and run it again. |
| The dashboard shows old numbers | Charts are remembered for an hour. Use **Refresh dashboard**. |
| The data looks wrong | [Check it, then repair it](docs/operations.md#verify-loaded-data). |
| A migration fails | [Read its log and try again](docs/operations.md#warehouse-migrations). |

Still stuck? [Open an issue](https://github.com/bahaozsahin/pe-data-platform/issues) and include the
error message.

## Learn more

- [Architecture](docs/architecture.md): the layers, the tables and the reasons behind them
- [How loading works](docs/loading.md): versions, checksums, transactions and recovery in detail
- [Operations](docs/operations.md): commands for running, checking and repairing the pipeline
- [Results](docs/verification.md): what was tested and what came out
- [Roadmap](docs/roadmap.md): next, linking private funds to the advisers who run them
- [Contributing](CONTRIBUTING.md): ideas, questions and fixes are welcome

Released under the [MIT licence](LICENSE). This is an independent project, not connected to the SEC.
Nothing here is investment advice.
