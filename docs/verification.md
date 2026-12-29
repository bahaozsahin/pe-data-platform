# Results

Start with the [v1.1 clean install](#v11-clean-install) for the current pipeline and the
[v1.0.1 release check](#v101-release-check) for the details behind it. The
[original fresh install](#from-a-fresh-clone), [upgrade](#everything-loaded) and
[synthetic benchmark](#loading-only-what-changed) are separate measurements.

All runs used one computer with an Intel Core i9-14900HX, 32 GB RAM and a 15.5 GiB Docker limit.

## v1.1 clean install

On 2026-12-29 a fresh GitHub clone of
[`1fba274`](https://github.com/bahaozsahin/pe-data-platform/commit/1fba274fc153435af790675a412c4c75ca724e1f)
followed the [quick start](../README.md#try-it) and then [added Form ADV](operations.md#add-form-adv).
It had its own empty storage, new passwords and other local ports. Compose supplied the SEC contact.

| Step | First run | Repeat |
|---|---:|---:|
| Build without cached layers, base images already downloaded | 89 s | |
| Start until Superset is healthy | 30 s | |
| `form_d_job` | 40 s | 16 s |
| `dbt_job` | 18 s | 17 s |
| Dashboard import | 5 s | |
| `form_adv_job` | 261 s | 12 s |
| `dbt_form_adv_job` | 17 s | 18 s |

- **Complete.** 11,091,964 rows in 30 periods, with 119 malformed rows set aside. That equals the
  v1.0.1 check. The checksums recalculated from Postgres match for all 30 periods.
- **Both dashboards are right.** All 614 figures compared on the fundraising dashboard and all 5,109 on the
  private funds dashboard match a separate calculation from the SEC's original files.
- **Safe to repeat.** The second run downloaded nothing. All 129 tables, including the load records,
  kept the same content.
- **Memory.** All containers together peaked at 2.1 GiB with Form D and 4.6 GiB with Form ADV. These are
  samples, and they include files that Postgres keeps in memory.

In the first browser test, some sessions timed out. Five had signed in at the same second while a checksum
job read the whole database. With one sign-in and that job finished, every view loaded.

## v1.0.1 release check

On 2026-12-26 a fresh GitHub clone of
[`6fe10cc`](https://github.com/bahaozsahin/pe-data-platform/commit/6fe10cce9451236ac11561a37eac578a51ac89e4)
started with an empty lake and PostgreSQL database. All eight migrations applied.
The first query found zero ingestion records. The services used private volumes and
alternate local ports. The [setup script](../scripts/init_env.py) ran in a Python
container with newly generated credentials and Compose supplied the SEC contact.
It was also run with Python 3.13 on Windows in another clone of the same commit. It filled
in every password, and a second run left the file unchanged.

### Time to a working dashboard

Compose returned after 15 seconds with cached build layers. Superset's health endpoint
responded 32 seconds after startup began. The two jobs and import then took 68 seconds
in total. The [quick start](../README.md#try-it) includes a readiness check because
initialization can continue after Compose returns. A separate build of commit `dac15d3`
with no cached layers took 111 seconds. Base images already on the computer were reused.

| Command | First run | Repeat |
|---|---:|---:|
| `form_d_job` | 43 s | 18 s |
| `dbt_job` | 19 s | 17 s |
| Superset dashboard import | 6 s | Already installed |
| Optional `form_adv_job` | 264 s | 13 s |

### Source coverage and storage

| Source | Periods | Bronze tables | Loaded rows | Quarantined rows | Table manifests |
|---|---|---:|---:|---:|---:|
| Form D | 7 quarters, 2025-Q1 through 2026-Q3 | 6 | 824,393 | 0 | 42 |
| Form ADV | 23 months, 2025-01 through 2026-11 | 101 | 10,267,571 | 119 | 2,323 |
| Total | 30 periods | 107 | 11,091,964 | 119 | 2,365 |

All 30 archived ZIPs matched their recorded sizes and SHA-256 digests. All 2,365
Parquet objects matched their manifests, including row counts, column order,
lineage and content checksums. The 119 rejects reconciled to 42 quarantine objects.

[Deep verification](operations.md#verify-loaded-data) for each period recomputed
the table checksums from PostgreSQL. All 30 reports returned `verified`. Repeating
ADV left the warehouse at 30 committed loads and 2,365 table audit records.
Neither source job downloaded archives or rewrote bronze rows on its repeat.

The warehouse database grew from 319 MB after Form D to 2.86 GB after Form ADV.
At that point the PostgreSQL data directory occupied 3.71 GiB and the lake data
directory occupied 457 MiB. These directory sizes include service overhead and
exclude Docker images and build caches.

The highest simultaneous readings across the five running containers were
2.05 GiB for Form D through dashboard setup, 2.01 GiB for its repeat, 3.64 GiB for Form ADV and 3.82 GiB for the ADV repeat. These are sampled
`docker stats` totals at roughly three-second intervals. They include resident
services and can miss short peaks. Allow extra capacity for builds and the host.

### Form D accuracy

The seven quarters from 2025-Q1 through 2026-Q3 produced 824,393 bronze rows and
zero rejects. The two marts held 104,845 filings and 78,866 issuers. The dashboard
counts 77,825 distinct **primary** issuers. The issuer dimension also includes
issuers that only appeared as additional parties.

The repeat produced identical row counts and ordered content fingerprints for all
17 tables across `ops`, `bronze`, `staging` and `marts`. The seven load records and
42 table-level audit records remained unchanged. dbt rebuilt its models.

Both dbt runs built five models. All four unit tests and 39 data tests passed.
The [warning rule](../dbt/tests/form_d_unusual_values.sql) found one malformed
previous accession number and one amount sold above its offering amount. Both rows
remain available for analysis.

A separate Python calculation read the original TSVs from the archived ZIPs and
matched primary issuers to filings by accession number. It compared five measures
with Superset's chart API across 610 groups and four filtered selections. All 614
comparisons matched before and after the ADV load. Both
[example queries](explore.md) ran successfully. The example filing
showed $507,055,000 in the mart and the bronze text.

To repeat the comparison, start with the unfiltered total and group by each
combination of quarter, industry and fund type. Count new notices, amendments and
distinct primary CIKs. Among new notices, calculate the median positive amount sold
and the share reporting zero. Then repeat the five measures for each selection below.

- 2026-Q3
- Biotechnology or Oil and Gas
- Issuers outside pooled funds
- Hedge funds in the Pooled Investment Fund industry in 2025-Q1 or 2025-Q2

### Browser and recovery checks

After loading ADV, a temporary local user opened the imported dashboard in Chrome.
All eight charts rendered. The **New notices** tile matched the corresponding
group counts when applying each filter alone and all three together.

| Dashboard selection | New notices |
|---|---:|
| No filters | 65,550 |
| Quarter = 2026-Q3 | 10,291 |
| Industry = Pooled Investment Fund | 35,200 |
| Fund type = Hedge Fund | 3,116 |
| All three selections | 505 |
| Clear all | 65,550 |

Superset could read the issuer mart. Queries against staging and bronze were denied,
and Superset blocked a table creation request.

Ruff passed. All 207 repository tests passed in 51.88 s with a separate PostgreSQL
test database and the dashboard export mounted read-only. Coverage included
[damaged ZIPs and interrupted publication](../tests/test_bronze.py),
[failed staging rules and skipped marts](../tests/test_dbt.py) and
[correction and replay provenance](../tests/test_warehouse_integrity.py).

An additional Dagster exercise used synthetic archives and an in-memory lake.
Two quarters were already loaded. Of five new archives, one lookup returned 404,
one timed out and recovered on retry, and one changed its revision between HEAD
and GET. The run committed three new quarters and reported both outstanding files.
The next run downloaded just those two, bringing the warehouse to seven quarters.
A third run downloaded none.

### Known limits

- The release check reused cached build layers and ran on one computer.
- Memory was sampled, so short peaks can be higher. An
  [earlier Form D run](#from-a-fresh-clone) reached 2.7 GB.
- Failures and corrected files were simulated. No live Form D correction has been observed.
- The daily schedules have [not run unattended](#daily-schedules) for days in a row.

## Preliminary Form D run

Commit `17e56e4` was cloned into an isolated Docker project with empty storage and
separate ports. The setup script ran in a container and Compose supplied the configured
SEC contact. Eight migrations applied. The run covered seven real quarters from
2025-Q1 through 2026-Q3. This earlier run informed the quick start.

| Step | First run | Repeat |
|---|---:|---:|
| Form D job | 44 s | 17 s |
| dbt job | 18 s | 19 s |
| Superset import | 6 s | Already installed |

- All seven archived ZIPs matched the sizes and SHA-256 checksums in the ingestion
  ledger. All 42 Parquet objects matched their manifest entries. Deep verification of
  the six bronze tables passed for all seven quarters, with 824,393 rows and zero rejects.
- Each dbt run built five models. Four unit tests and 39 data tests passed. The
  [unusual values check](../dbt/tests/form_d_unusual_values.sql) warned about one
  malformed previous accession number and one amount sold above the offering amount.
- PostgreSQL contained 104,845 filings and 78,866 issuers in the marts. The repeat
  preserved the row counts and content fingerprints of all 17 tables across
  `ops`, `bronze`, `staging` and `marts`, including the seven warehouse loads.
- Superset imported one published dashboard with eight charts. A separate Python
  calculation read the archived TSVs directly, joined the primary
  issuer to each filing and compared five measures with the Superset chart API.
  All 610 groups and four filter cases matched through the chart API.
- Both [example queries](explore.md) ran successfully. Filing
  `0002125750-26-000001` reported $507,055,000 in both bronze and the offering mart.

## Form D revision and retry checks

These were separate branch runs. Each count includes the existing test suite.

| Check | Result | Isolated suite |
|---|---|---|
| [Download revisions](../tests/test_download_revision.py) | Eight mismatches stopped before reading the body. Both marker types recovered on rediscovery. | 200 passed in 43.73 s |
| [Archive discovery](../tests/test_discovery.py) | A 404 took one attempt and a persistent 503 took four. Each healthy neighbour was checked once. | 197 passed in 47.33 s |

The failure cases used controlled responses. A separate live 2026-Q3 download matched
on Last-Modified and passed ZIP integrity checks (3,652,689 bytes).

## From a fresh clone

On 2026-12-26 commit `536051a` was cloned and started with empty storage. Only Form D ran
because the dashboard does not use Form ADV. The full work log is in the
[v1.0.0 tag](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md).

**Source:** seven SEC archives, 2025-Q1 to 2026-Q3, 24.6 MB in total.

| Layer | Rows |
|---|---|
| Bronze, 6 tables | 824,393, with 0 rejected |
| Staging: submissions, issuers, offerings | 104,845, 106,313 and 104,845 |
| Marts: `fct_offering` (now `fct_filing`), `dim_issuer` | 104,845 and 78,866 |

| Run | `form_d_job` | `dbt_job` | Peak memory, all containers |
|---|---|---|---|
| First | 71 s | 23 s | 2.5 GB |
| Repeat | 25 s | 23 s | 2.7 GB |

- **Dashboard.** All 614 results matched figures calculated in Python from the bronze text. They cover the
  total, every combination of quarter, industry and fund type, and four filters.
- **Repeat.** No new archives were downloaded or bronze rows replaced. Table contents were identical.
- **Broken file.** A test version of 2026-Q3 had a filing without a primary issuer. `dbt_job` failed
  on that test, and the marts and dashboard kept their previous contents.
- **Corrected file.** The next version removed a filing and changed one amount. Only 2026-Q3 results
  changed, and the [row comparison](loading.md#comparing-rows) listed exactly those two changes.
- **Back to the original.** After replaying the SEC's file, every result was the same as at the start.

The two test versions came from a local copy of the SEC page. No live Form D correction
was observed during this check.

## Everything loaded

On 2026-12-26 a separate installation from before v1.0 was upgraded and loaded in full.

| Source | Periods | Tables | Rows | Load time |
|---|---|---|---|---|
| Form ADV | 22 months, 2025-01 to 2026-10 | 101 | 9,953,692 | 153 s |
| Form D | 7 quarters, 2025-Q1 to 2026-Q3 | 6 | 824,393 | 24 s |

- Every period has the exact row count of its files, and all checksums recalculated from Postgres match.
- The database takes 2.6 GB. During the same load on a copy, Postgres peaked at 1.8 GB of memory and
  the Dagster container at 1.4 GB.
- On that copy the dashboard gave the same 614 results.

## Adviser and fund tables

On 2026-12-27 `dbt_form_adv_job` ran on a copy of the 23 loaded months, 2025-01 to 2026-11. It took
21 seconds including startup.

| Table | Rows |
|---|---:|
| `dim_adviser` | 26,139 |
| `dim_private_fund` | 135,796 |
| `fct_fund_snapshot` | 599,368, of which 129,002 are current |

- **Every value was recomputed.** A separate Python script read the raw rows and got the same advisers,
  funds, current flags and amounts, $38,894,471,810,690 in total.
- **Filings in both lists.** 319 filings are in the files for registered and for exempt advisers. All
  2,082 funds they share are identical in both.
- **Form D does not need it.** `dbt_job` passed in a database that never loaded Form ADV.
- **A broken rule stops the job.** A forced failure in the last test ended the run as failed.

The link to Form D was added and checked the same day, on a copy of the same data:

- **Every link was recomputed.** A separate Python script read the SEC's original zip files and got the
  same 24,129 pairs of fund and offering, with the same checksum.
- **The names agree.** An adviser types the number, so it could point to a stranger. In about 95% of the
  linked pairs, the first five letters of the fund's name and the issuer's name are the same.
- **Without Form D** the job built every other table and failed on the link, as [documented](operations.md#add-form-adv).

## Private funds dashboard

On 2026-12-27 a separate Python script recomputed the dashboard from the 30 original SEC archives, without
the project's parser or dbt. A browser then used each filter, and the script compared what every chart received:

| Checked | Result |
|---|---|
| 14 views: no filter, each fund type, each adviser type, funds that invest in others or not, one adviser, and three filters together | 5,109 figures compared, all equal |
| Import without Form ADV | The import works and the fundraising dashboard is unaffected. The new one shows errors until Form ADV is loaded. |
| Ten large queries at once, five times | 41 of 50 failed with 64 MB of shared memory, none with 256 MB |

The adviser filter was tested with one adviser that has linked offerings.

## Daily schedules

The three schedules that existed then were turned on in a test copy, with their start times moved
to a few minutes ahead. Dagster started each one by itself. The Form ADV run found a month the SEC had just published,
2026-11, and loaded its 313,879 rows. The Form D run found nothing new, and the dbt run passed.
They have not run unattended for days in a row.

## Loading only what changed

Loading only changed tables was compared with replacing the whole period, on 50 generated tables of
20,000 rows. Values are medians of five runs.

| Situation | Only changes | Replace all | Rows deleted and copied |
|---|---:|---:|---:|
| Nothing changed | 0.04 s | 5.25 s | 0 instead of 1,000,000 |
| Same content published again | 0.32 s | 5.45 s | 0 instead of 1,000,000 |
| 1 table corrected | 0.50 s | 5.50 s | 20,000 instead of 1,000,000 |
| 38 tables corrected | 4.25 s | 5.44 s | 760,000 instead of 1,000,000 |

Both gave identical data. A separate reader checked the tables every 20 ms and always saw a complete
old or new version. The [tools and full figures](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md#load-strategy-comparison)
are in the v1.0.0 tag.

## What the Form D files look like

Findings from 104,845 real filings, and the cleaning rule each one led to:

| Field | Observed | Rule |
|---|---|---|
| `ACCESSIONNUMBER` | Unique in submissions and offerings. No orphans in any table. | Filing key |
| Accession + `*_SEQ_KEY` | Unique in issuers, related persons, recipients and signatures. | Child key |
| `IS_PRIMARYISSUER_FLAG` | Exactly one `YES` per filing. 1,468 other issuers. | Join the primary issuer |
| `CIK` | 59 values have 7 digits, the rest 10. 559 CIKs have several names. | Left-pad to 10 |
| `FILE_NUM` | Always padded with spaces. No two new notices share one. | Trim |
| `FILING_DATE` | `02-JAN-2025`. Always inside its quarter. | `to_date(…, 'DD-MON-YYYY')` |
| `SALE_DATE` | `2025-01-02`. Blank exactly when `YETTOOCCUR` is `true` (18,420). | Blank to null |
| `TOTALOFFERINGAMOUNT` | 48,907 are `Indefinite`, and then so is `TOTALREMAINING`. | Null plus a flag |
| `TOTALAMOUNTSOLD` | Always a number. 18,945 are zero. One exceeds its offering amount. | Keep zero as reported |
| `SUBMISSIONTYPE` | 65,550 `D` and 39,295 `D/A`, matching `ISAMENDMENT`. | Do not count `D/A` as new |
| `PREVIOUSACCESSIONNUMBER` | Set on every amendment and no new notice. One is missing a leading zero. | Warn on a bad format |

Missing values are empty strings, never nulls. Amounts go up to 591 billion, so they are stored as
`numeric` and not `integer`.
