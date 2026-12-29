# Private markets data platform

[![CI](https://github.com/bahaozsahin/pe-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/bahaozsahin/pe-data-platform/actions/workflows/ci.yml)

**Half of new private equity fund offerings reported no sales when they filed with the SEC.**

Companies and funds that raise money privately report it to the SEC on
[Form D](https://www.sec.gov/dera/data/form-d). The firms that manage private funds describe them on
[Form ADV](https://adviserinfo.sec.gov/adv). This project downloads both, tests them and turns them
into tables you can query and two dashboards: 65,550 new offerings and 129,002 private funds. It
runs on one computer with Docker and uses only open-source tools.

![Dashboard with filings per quarter, median amount sold and a table by fund type](docs/images/fundraising-dashboard.png)

**Stack:** Python · Dagster · PostgreSQL · dbt · Superset · Parquet on S3-compatible storage · Docker · GitHub Actions

**Jump to:** [What it demonstrates](#what-it-demonstrates) · [What the data shows](#what-the-data-shows) ·
[How it works](#how-it-works) · [Try it](#try-it) · [Can I trust it?](#can-i-trust-it) · [More](#learn-more)

## What it demonstrates

- **Loads that are safe to repeat.** The SEC republishes old files. Every version the pipeline
  sees is [archived](src/pe_platform/ingest.py), and a run with nothing new rewrites zero rows.
- **All-or-nothing updates.** Each month or quarter is [one transaction](src/pe_platform/warehouse/loader.py)
  that also records which file supplied the rows. Readers never see half a period.
- **Recovery from failures.** One bad file does not stop the others, and a load that loses its
  connection while saving is [checked before any retry](src/pe_platform/warehouse/recovery.py).
- **A tested star schema.** [dbt](dbt/models) builds [three fact tables, five dimensions and
  two bridges](docs/architecture.md#models) with 105 data tests and 8 unit tests.
  Malformed rows are set aside and counted, never dropped silently.
- **Checks on every change.** [CI](.github/workflows/ci.yml) runs 207 tests against a real Postgres,
  applies the migrations, proves that a broken one rolls back, and builds both images.

## What the data shows

New offerings filed from 2025-Q1 through 2026-Q3, as loaded on 26 December 2026:

| Who is raising | Nothing sold yet | Median sold | New offerings |
|---|---:|---:|---:|
| Private equity funds | **51%** | $5.51M | 9,919 |
| Hedge funds | 39% | $20.0M | 3,116 |
| Other investment funds | 34% | $5.00M | 7,470 |
| Companies and others | 19% | $1.50M | 30,350 |
| Venture capital funds | 17% | $441k | 14,695 |

**Why have half sold nothing?** They filed early. Of the 5,099 private equity offerings with no sales,
99% also said their first sale had [not happened yet](docs/explore.md#why-have-so-many-offerings-sold-nothing).

The median covers only offerings that reported a sale. Read the amounts with care:

- **They are what filers report.** The SEC does not check them, and they are not always cash.
- **They are not money raised per quarter.** An amount counts from the start of the offering,
  which can be years before the filing.
- **Not every private deal is here.** Some offerings never file a Form D, and the data starts in 2025.

**Who manages the money?** By November 2026, 12,761 advisers listed 129,002 private funds with
$38.9 trillion in gross assets. That includes borrowed money, and money that one fund puts into
another counts twice.

**Which funds are raising?** Many funds report their Form D number on Form ADV. That leads
[52% of the fund offerings started in 2025](docs/explore.md#which-offerings-lead-back-to-an-adviser)
back to an adviser, but only 13% of those from 2026, as most advisers update Form ADV once a year.

[Explore the data](docs/explore.md) has example queries, and follows one number back to the SEC's own page.

## How it works

```mermaid
flowchart LR
    sec["SEC website<br>zip files"]
    subgraph lake["Archive · SeaweedFS"]
        direction TB
        raw["Original zips"] -->|"PyArrow converts"| parquet["Parquet files"]
    end
    subgraph pg["Database · Postgres"]
        direction TB
        bronze["bronze<br>the SEC's text, unchanged"] -->|"dbt cleans and tests"| staging["staging<br>dates, numbers, clean IDs"]
        staging -->|"dbt models"| marts["marts<br>facts and dimensions"]
    end
    dash["Dashboards<br>Superset"]
    sec -->|"Python<br>downloads"| lake
    lake -->|"Python loads<br>what changed"| pg
    pg --> dash
```

These are the bronze, silver and gold layers of the medallion pattern. Silver is called `staging` and
gold is called `marts`, as usual in dbt.

Dagster runs these steps and shows how each table is built. This is the Form D part:

![Dagster lineage from the raw Form D files to the final tables, with all checks passed](docs/images/dagster-lineage.png)

### Data model

**Form D: who is raising money.** A filing is one form sent to the SEC. An offering is one raise, which can have several filings. These
are the main columns:

```mermaid
erDiagram
    direction LR
    dim_issuer ||--o{ fct_filing : "files"
    dim_issuer ||--o{ fct_offering : "raises"
    dim_industry ||--o{ fct_filing : "classifies"
    dim_industry ||--o{ fct_offering : "classifies"
    fct_offering ||--|{ fct_filing : "is updated by"
    bridge_filing_exemption }o--|| fct_filing : "claimed by"
    dim_exemption ||--o{ bridge_filing_exemption : "explains"

    fct_filing {
        text accession_number PK
        text file_number FK
        text cik FK
        text industry_group FK
        date filing_date
        boolean is_amendment
        numeric total_amount_sold
    }
    fct_offering {
        text file_number PK
        text cik FK
        text industry_group FK
        date latest_filing_date
        numeric notice_amount_sold
        numeric total_amount_sold
    }
    dim_issuer {
        text cik PK
        text entity_name
        text state_or_country
    }
    dim_industry {
        text industry_group PK
        text sector
    }
    dim_exemption {
        text exemption_code PK
        text exemption_name
        text law
    }
    bridge_filing_exemption {
        text accession_number PK, FK
        text exemption_code PK, FK
    }
```

**Form ADV: who manages the money.** An adviser is a firm that manages investments. A snapshot is what
one of its filings says about one fund:

```mermaid
erDiagram
    direction LR
    dim_adviser ||--o{ fct_fund_snapshot : "reports"
    dim_private_fund ||--|{ fct_fund_snapshot : "is described by"
    dim_private_fund ||--o{ bridge_fund_offering : "raises through"

    dim_adviser {
        text crd_number PK
        text legal_name
        text adviser_type
        numeric regulatory_assets
    }
    fct_fund_snapshot {
        bigint filing_id PK
        text fund_id PK, FK
        text crd_number FK
        date filing_date
        boolean is_current
        numeric gross_asset_value
    }
    dim_private_fund {
        text fund_id PK
        text fund_name
        text fund_type
        boolean is_feeder_fund
    }
    bridge_fund_offering {
        text fund_id PK, FK
        text file_number PK, FK
    }
```

`bridge_fund_offering` connects each fund to its offerings in the Form D tables above.

A second dashboard shows these funds, their advisers and how many offerings are linked to them:

![Dashboard with 129,002 private funds, 12,761 advisers, assets by fund type and the share of offerings linked per quarter](docs/images/private-funds-dashboard.png)

Few recent offerings are linked because most advisers update Form ADV once a year.

Form ADV is [an optional download](docs/operations.md#add-form-adv) of 10 million rows. The
[architecture](docs/architecture.md#models) explains when to use which table.

### Why these tools

| Tool | Why this one |
|---|---|
| [Dagster](https://dagster.io) | It thinks in tables, not just tasks. dbt's models and tests appear in the same picture. |
| [SeaweedFS](https://github.com/seaweedfs/seaweedfs) | S3-compatible storage in a single light container. |
| [Postgres](https://www.postgresql.org) | Millions of rows fit easily, so there is one place to query, test and secure. |
| [dbt](https://www.getdbt.com) | Each table is a readable SQL file with its tests and documentation beside it. |
| [Superset](https://superset.apache.org) | The dashboards are saved as files in this repo, so anyone can rebuild them. |
| [dbmate](https://github.com/amacneil/dbmate) | Database changes are plain SQL files, applied in order. |

**Why is the loader so big?** It is about 1,800 lines of Python, next to about 290 lines of SQL models.
Reloading whole periods would be simpler and, at this size, fast enough. The extra code finds the
tables that really changed, records where every row came from, and can check or repair a period
later. In a [synthetic benchmark](docs/verification.md#loading-only-what-changed), correcting one of 50
tables took 0.5 s instead of 5.5 s. The [decisions table](docs/architecture.md#decisions) lists the other
trade-offs and when to revisit them.

## Try it

You need Git, Python 3.10 or newer, and [Docker](https://docs.docker.com/get-started/get-docker/) with
Compose. The containers peaked at about 3 GB of memory with Form D and 5 GB with Form ADV too.
Allow extra for the build and your operating system.

**1. Get the code and create your settings.** The script writes a `.env` file with random passwords.
On macOS and Linux the command may be `python3`.

```sh
git clone https://github.com/bahaozsahin/pe-data-platform.git
cd pe-data-platform
python scripts/init_env.py
```

**2. Introduce yourself to the SEC.** It asks automated visitors for a contact. Open `.env` and set
`SEC_USER_AGENT=<app name> <your email>`. Only the Form D requests to the SEC use it.

**3. Start everything.** Allow a few minutes for the first build.

```sh
docker compose --profile bi up -d --build
docker compose --profile bi ps -a
```

Repeat the second command until `dagster-webserver` and `superset` are healthy. The one-time
`migrate` service should exit with code 0.

**4. Load the filings and import the dashboards.** This took about a minute in the
[release check](docs/verification.md#time-to-a-working-dashboard). Run the commands in order, and wait
for each Dagster job to report `RUN_SUCCESS`.

```sh
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j form_d_job
docker compose exec dagster-webserver dagster job execute -m pe_platform.definitions -j dbt_job
docker compose exec superset superset import-directory -o /app/dashboards
```

In Git Bash on Windows, put `MSYS_NO_PATHCONV=1` in front of the last command.

**5. Look around.** These are reachable only from your own computer.

| Open | To see | Sign in |
|---|---|---|
| [Fundraising dashboard](http://localhost:8088/superset/dashboard/form-d-fundraising/) | New offerings on Form D | `admin` / `SUPERSET_ADMIN_PASSWORD` from `.env` |
| [Private funds dashboard](http://localhost:8088/superset/dashboard/private-funds/) | Funds and advisers. Shows errors until you [add Form ADV](docs/operations.md#add-form-adv). | The same |
| [Dagster](http://localhost:3000) | Every step, its runs and its logs | none |
| [File browser](http://localhost:8888/buckets/lake/) | The archived SEC files | none |
| Postgres on `localhost:5432` | The tables | `warehouse` / `WAREHOUSE_PASSWORD` from `.env` |

To stop, run `docker compose --profile bi stop`. Your data stays. Using `down -v` instead **deletes** it.
See [operations](docs/operations.md) for refreshing the data, daily schedules, Form ADV and
[troubleshooting](docs/operations.md#troubleshooting).

## Can I trust it?

The [December 2026 release check](docs/verification.md#v101-release-check) started from a fresh clone
and empty storage:

| Check | Result |
|---|---|
| Is the dashboard right? | All 614 figures compared matched a separate calculation from the SEC's original files |
| Did everything load? | 11.1 million rows in 107 tables. Checksums recalculated from Postgres matched. 119 malformed rows were set aside. |
| Is it safe to run again? | The repeat downloaded no archives and rewrote no source rows |
| Does it recover? | A simulated run reported two failed files. The next run fetched just those two. |

The adviser and fund tables came later. A [separate check](docs/verification.md#adviser-and-fund-tables)
recomputed them from the raw rows, and every fund and amount matched. All 5,109 figures compared on
the [private funds dashboard](docs/verification.md#private-funds-dashboard) matched the SEC's original files too.
A [clean install](docs/verification.md#v11-clean-install) with both sources gave the same results.

Two things are not proven yet: the daily schedules have not run unattended for days in a row, and
corrected Form D files were only tested with edited copies.

## Learn more

- [Explore the data](docs/explore.md): example queries and what each dashboard number means
- [Architecture](docs/architecture.md): the layers, the tables and the reasons behind them
- [How loading works](docs/loading.md): versions, checksums, transactions and recovery in detail
- [Operations](docs/operations.md): running, checking and repairing the pipeline
- [Results](docs/verification.md): what was tested and what came out
- [Roadmap](docs/roadmap.md): what comes next
- [Contributing](CONTRIBUTING.md): questions, ideas and fixes are welcome

## About

A portfolio project by [Baha Özşahin](https://github.com/bahaozsahin). Questions about it are welcome
on [LinkedIn](https://www.linkedin.com/in/baha-ozsahin/) or as an
[issue](https://github.com/bahaozsahin/pe-data-platform/issues).

Released under the [MIT licence](LICENSE). This is an independent project, not connected to the SEC.
Nothing here is investment advice.
