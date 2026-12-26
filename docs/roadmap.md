# Roadmap

Two questions, answered one after the other.

| Version | Question | Status |
|---|---|---|
| v1.0 | How do new private offerings, and the amounts they report sold, vary by industry and fund type? | **Done** |
| v1.1 | Which private funds are behind those filings, and who advises them? | Next |

## Done in v1.0

- [x] Download and keep every version of the SEC's Form D and Form ADV files
- [x] Load only what changed into Postgres, safely and repeatably
- [x] Clean and test Form D with dbt, and build a company table and a filing table
- [x] Show the results in a Superset dashboard
- [x] Prove it all [from a fresh clone](verification.md)

Since then:

- [x] One bad file or a crashed run no longer holds up the others
- [x] Isolate Form D archive lookups. The [discovery tests](../tests/test_discovery.py)
  confirmed that a 404 took one attempt and a persistent 503 took four. Healthy
  archives were looked up once each. The isolated suite passed 197 tests in 47.33 s.
- [x] All Python packages and base images have fixed versions
- [x] The whole Form ADV history since 2025 loads as well, ready for v1.1

### Download verification after v1.0

- [x] Check Form D revisions again when downloading. The [revision tests](../tests/test_download_revision.py)
  rejected eight mismatches and verified recovery for both marker types. The isolated
  suite passed 200 tests in 43.73 s. A live 2026-Q3 ZIP matched its discovery marker.

## Next: v1.1, private funds and advisers

Form ADV is where investment advisers describe themselves and the private funds they run. Some of
those funds list the number of their Form D filing, which connects the two sources.

**Model Form ADV**

- [ ] Clean the adviser, private fund and fund-to-filing tables
- [ ] Build `dim_adviser`, `dim_private_fund` and `fct_fund_snapshot`, and check that fund counts
  and assets match the source

**Link funds to Form D**

- [ ] Build `bridge_fund_offering` from the Form D numbers that funds report
- [ ] Show how many funds match, how many do not, and which matches are unclear
- [ ] Make sure the link can never count an amount twice

**Show it**

- [ ] Add a dashboard for advisers, fund assets and linked filings, including how complete the links are

The planned tables are in the [data model](architecture.md#data-model).

## Ideas for later

- Match advisers, funds and companies that share no ID, with [Splink](https://moj-analytical-services.github.io/splink/)
- Fund performance from CalPERS, and holdings of business development companies (BDCs)

The detailed work log of v1.0 is kept in the
[v1.0.0 tag](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/roadmap.md).
