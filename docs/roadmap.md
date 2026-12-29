# Roadmap

| Version | Goal | Status |
|---|---|---|
| v1.0 | How do new private offerings, and the amounts they report sold, vary by industry and fund type? | **Done** |
| v1.0.1 | Improve recovery and verify the documented setup from an empty installation | **Done** |
| v1.1 | Which private funds are behind those filings, and who advises them? | **Done** |

## Done in v1.0

- [x] Archive each observed revision of the SEC's Form D and Form ADV files
- [x] Load only what changed into Postgres, safely and repeatably
- [x] Clean and test Form D with dbt, and build an issuer table and a filing table
- [x] Show the results in a Superset dashboard
- [x] Prove it all [from a fresh clone](verification.md#from-a-fresh-clone)

## Done in v1.0.1, reliability and release checks

- [x] Let healthy archives load when another file fails and bound the lifetime of crashed runs
- [x] Pin Python dependencies and base images
- [x] Load Form ADV history from 2025 into PostgreSQL bronze
- [x] [Retry individual lookups and check revisions](verification.md#form-d-revision-and-retry-checks)
  before accepting Form D downloads
- [x] Review the quick start, analytical definitions and recovery instructions against a
  [preliminary Form D run](verification.md#preliminary-form-d-run)
- [x] [Verify the merged quick start](verification.md#v101-release-check) from empty storage.
  Reconcile 11,091,964 bronze rows across 30 periods and repeat both jobs.
- [x] [Check the dashboard and recovery](verification.md#browser-and-recovery-checks).
  Exercise the three filters in Chrome and recover two missing archives in a controlled run.

## Done in v1.1, private funds and advisers

Form ADV is where investment advisers describe themselves and the private funds they run. Some of
those funds list the number of their Form D filing, which connects the two sources.

**Model Form ADV**

- [x] Clean the adviser and private fund tables
- [x] Build `dim_adviser`, `dim_private_fund` and `fct_fund_snapshot`, and check that fund counts
  and assets match the source

**Link funds to Form D**

- [x] Clean the fund-to-filing table and build `bridge_fund_offering` from the Form D numbers that funds report
- [x] Show [how many numbers match](architecture.md#funds-and-their-offerings), how many do not, and why
- [x] Show how to add up linked amounts without counting an offering twice

**Show it**

- [x] Add [a dashboard](architecture.md#private-funds-dashboard) for advisers, fund assets and linked filings, including how complete the links are

**Check it**

- [x] [Install everything from a fresh clone](verification.md#v11-clean-install), load both sources and repeat all jobs

The finished and planned tables are in the [data model](architecture.md#data-model).

## Ideas for later

- Match advisers, funds and companies that share no ID, with [Splink](https://moj-analytical-services.github.io/splink/)
- Fund performance from CalPERS, and holdings of business development companies (BDCs)

The detailed work log of v1.0 is kept in the
[v1.0.0 tag](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md).
