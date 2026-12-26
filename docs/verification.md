# Results

What was tested, how, and what came out. All runs used real SEC files on one computer: Intel Core
i9-14900HX, 32 GB RAM, Docker limited to 15.5 GB. The full work log of v1.0 is in the
[v1.0.0 tag](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md).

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

- **Dashboard.** All 614 results match figures calculated in Python from the raw text. They cover the
  total, every combination of quarter, industry and fund type, and four filters.
- **Repeat.** Nothing was downloaded or loaded, and every table was identical.
- **Broken file.** A test version of 2026-Q3 had a filing without a primary issuer. `dbt_job` failed
  on that test, and the marts and dashboard kept their previous contents.
- **Corrected file.** The next version removed a filing and changed one amount. Only 2026-Q3 results
  changed, and the [row comparison](loading.md#comparing-rows) listed exactly those two changes.
- **Back to the original.** After replaying the SEC's file, every result was the same as at the start.

The two test versions came from a local copy of the SEC page. The SEC itself has not published a
correction since this project started.

## Everything loaded

An installation from before v1.0 was upgraded and loaded in full on the same day.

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
