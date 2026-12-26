# Results

The original runs used an Intel Core i9-14900HX, 32 GB RAM and a 15.5 GB Docker limit.
Source coverage and timings refer to the specified runs. The benchmark uses generated data.
The full work log of v1.0 is in the
[v1.0.0 tag](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md).

## Preliminary Form D run

Commit `17e56e4` was cloned into an isolated Docker project with empty storage and
separate ports. The setup script ran in a container and Compose supplied the configured
SEC contact. Eight migrations applied. The run covered seven real quarters from
2025-Q1 through 2026-Q3. The final release check will start from the merged instructions.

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
  All 610 groups and four filter cases matched. This checked chart data through the API.
  Browser interaction remains part of the final release check.
- Both [example queries](../README.md#explore-the-data) ran successfully. Filing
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

On 2026-12-26 commit `536051a` was cloned and started with empty storage, following the README. Only
Form D ran, because the dashboard does not use Form ADV.

**Source:** seven SEC archives, 2025-Q1 to 2026-Q3, 24.6 MB in total.

| Layer | Rows |
|---|---|
| Bronze, 6 tables | 824,393, with 0 rejected |
| Staging: submissions, issuers, offerings | 104,845, 106,313 and 104,845 |
| Marts: `fct_offering`, `dim_issuer` | 104,845 and 78,866 |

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

## Daily schedules

The three schedules were turned on in a test copy, with their start times moved to a few minutes
ahead. Dagster started each one by itself. The Form ADV run found a month the SEC had just published,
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
