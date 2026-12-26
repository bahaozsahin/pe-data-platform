# Roadmap

**Phases 1 to 7 done.** [All 11 ADV months](#full-adv-deployment) are loaded
in isolation. [Baseline verification](#benchmark-fingerprints) now produces
fingerprints that can be [compared offline](#offline-baseline-comparison).
[Selective loading](#load-strategy-comparison) beat full replacement in every
tested scenario. [Deep verification](architecture.md#deep-verification) finds
changed values in loaded data and [forced repair](architecture.md#forced-repair)
replaces them. [Recovery checks](#integrity-and-recovery-verification) complete PR 4D.
The [ADV](#adv-asset-verification) and [Form D](#form-d-verification) jobs now load new
revisions into Postgres. [Form D staging](#form-d-staging-verification) and the [marts](#form-d-marts-verification)
are built with dbt, and the [dashboard](#fundraising-dashboard-verification) runs on them.
The [whole pipeline](#pipeline-verification) was verified from a clean clone. The
[README](../README.md) documents v1.0, released as [v1.0.0](https://github.com/bahaozsahin/pe-data-platform/releases/tag/v1.0.0).
Next, model Form ADV.

| Release | Question | Deliverable |
|---|---|---|
| [v1.0](#v10-form-d-fundraising) | How do new Form D notices and reported amounts sold vary by industry and fund type? | A tested filing mart and a reproducible Superset dashboard |
| [v1.1](#v11-private-funds-and-advisers) | Which private funds can we link to those filings, and who advises them? | Fund snapshots, a measured linkage rate and a second dashboard |

Work through the phases in order. Check off tasks as their PRs merge and link the
verification results at the end of each phase. Update [architecture.md](architecture.md)
in the PR that changes the relevant component. Follow the [contribution guide](../CONTRIBUTING.md)
when splitting a phase into PRs.

## v1.0 Form D fundraising

### Phase 1 — Load Postgres bronze

#### Warehouse migrations

- [x] Run [dbmate](operations.md#warehouse-migrations) before Dagster starts. Record the
  version, application time and database role for each migration in `ops.schema_migrations`.
- [x] Verify fresh installation, adoption of an existing volume without losing ingestion
  history, a no-op rerun and recovery from a failed transactional migration.

#### Revision history

- [x] Create `bronze` and `staging`. Preserve source URLs and original markers alongside
  archive checksums and raw keys. Record download and Parquet run IDs separately.
  Keep unknown source times and legacy provenance null.
- [x] Define [load history](architecture.md#revision-history) in `ops.warehouse_load` and
  expose the latest committed load per period in `ops.current_warehouse_revision`.
  Verify replays, pending corrections and rolled-back replacements with SQL fixtures.

#### Table manifests and comparisons

- [x] **3A** Define [manifest entries and checksum format v1](architecture.md#table-manifests)
  in `ops.bronze_table` and Python. Test accepted and rejected data independently,
  including duplicate rows, ordering, schema changes, NULLs and blanks.
- [x] **3B.1** [Publish every pending revision](architecture.md#revision-specific-publication)
  with its own Parquet and reject keys. Commit the inventory and completion together.
  Verify retries, overlapping runs and reader access to the previous revision during replacement.
- [x] **3B.2** [Reconstruct historical manifests](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/architecture.md#historical-manifest-backfill)
  from verified local ZIPs. Preserve original counts, timestamps and run IDs. Record the
  reconstruction separately. Verify recovery, reader visibility and a no-op rerun.
- [x] **3C** Expose [revision comparisons](architecture.md#comparing-revisions) in
  `ops.revision_history` and `ops.revision_table_changes`. Trace both archives and
  distinguish the latest download, published lake revision and current warehouse load.
- [x] **3C** Test equal-count corrections, reject-only changes, removal and reintroduction,
  unchanged reissues, incomplete inventories and incompatible checksum versions.

#### PR 4 — Checksum-driven warehouse loading

##### PR 4A — Table-level load audit and physical provenance

- [x] Add [per-table actions](architecture.md#table-load-audit-and-physical-provenance)
  and direct links to the original writer. Separate verified rows from deletes and copies.
- [x] Validate action coverage, counts and physical suppliers. Test repeated reuse,
  replacement, clearing, removal, rollback and append-only protections in Postgres.

##### PR 4B — Load planning and schema management

- [x] **4B.1** Build the [typed load plan](architecture.md#bronze-load-planning) and
  [read-only preview](operations.md#preview-a-bronze-load) with actions, reasons and
  write estimates. Compare against the actual warehouse load. Test skipped revisions,
  replay, reissues, no-op reruns and incomplete inventories.
- [x] **4B.2a** Create the [schema audit ledger](architecture.md#bronze-schema-audit)
  with dbmate. Validate manifest references, event definitions, uniqueness, append-only
  permissions and rollback independently of successful warehouse loads.
- [x] **4B.2b** [Inspect the Postgres catalog](architecture.md#bronze-schema-planning)
  and compare it with established schema history and incoming manifests, including
  data no-ops. Validate quoted identifiers, byte limits, collisions, column compatibility
  and index definitions. Extend the dry run with planned additions and blocking drift.
- [x] **4B.3a** [Execute and audit DDL per physical table](architecture.md#bronze-schema-execution).
  Replan on the caller's connection, reject blocked plans, quote identifiers and
  verify tables, nullable text additions and period indexes before committing.
  Test independent rollback, safe reruns and preservation of existing rows.
- [x] **4B.3b.1** [Serialize schema managers and reconcile interrupted commits](architecture.md#schema-locking-and-recovery).
  Pin the revision across bounded retries, verify the final catalog under lock
  and count committed changes from the audit ledger.
- [x] **4B.3b.2** Add a [manual Dagster job](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/architecture.md#manual-schema-preparation)
  for one source-period with dry run enabled by default and optional historical
  replay. Pass the real run ID and report changes,
  retries and timing. Use the manager's retry budget. Verify preparation, reader
  impact and an unchanged rerun across all 11 ADV months in isolation.

##### PR 4C — Transactional bronze loader

- [x] **4C.1** [Prepare Parquet inputs](architecture.md#parquet-input-preparation)
  before the transaction. Validate revision keys, ordered text columns, lineage,
  PostgreSQL compatibility, row counts and checksums. Test cleanup and skipped reads.
- [x] **4C.2a** [Reconcile physical rows](architecture.md#physical-row-reconciliation)
  inside the caller's transaction. Validate the warehouse baseline and resolve
  each previous supplier. Check counts and lineage before and after each action.
  Reject stale plans, unexpected rows and mismatched suppliers.
- [x] **4C.2b** [Write selected table-periods](architecture.md#selective-period-writes).
  Verify every baseline before the first write. Scope `DELETE` to
  the affected period for replacement, clearing and removal. Stream `COPY` with
  quoted headers and `_period`, preserving text and leaving absent columns NULL.
  Check each result and report actual deletes, copies and duration. Test rollback,
  reader visibility, unchanged reuse and preservation of other periods.
- [x] **4C.3** [Commit one source-period atomically](architecture.md#atomic-period-loads).
  Reconcile table and accepted row counts against `ops.ingestion_file`, then write the parent
  and all table audit records. Roll back on any mismatch. Confirm identical
  reissues and reject-only changes without rewriting rows or changing their
  physical supplier. An ordinary no-op adds no audit records.
- [x] **4C.4a** [Coordinate writers and replan under lock](architecture.md#load-locking-and-replanning).
  Prepare schemas and files first. Share the schema lock, serialize each
  source-period and recheck the latest target or pinned replay. Release locks
  before preparing changed inputs. Bound the number of replanning passes.
- [x] **4C.4b.1** [Bound retries and report execution metadata](architecture.md#load-retries-and-execution-metadata).
  Share three attempts across replans and transient load failures. Back off
  outside locks. Report attempts, conflicts, replans, delays, work and timings.
  Never repeat a write with an unresolved outcome.
- [x] **4C.4b.2** [Reacquire locks on a fresh session](architecture.md#uncertain-load-commits) before
  checking an uncertain commit by exact historical load ID, identity, actions
  and suppliers, even if superseded. Allow a final read-only probe. Report
  recovered outcomes separately and leave unavailable timings null.
- [x] **4C.5a** [Load January and March ADV](architecture.md#manual-bronze-loading)
  through a manual Dagster job. Check counts, audit links, read-back checksums,
  preparation and transaction times, and zero writes on unchanged reruns.
- [x] **4C.5b** [Extend deployment checks to all 11 months](#full-adv-deployment)
  in isolated Dagster runs. Verify cross-period preservation and report end-to-end timings.

##### PR 4D — Integrity and recovery

- [x] Evaluate durable request identity and deduplication for explicit replays
  after a worker crash loses the in-memory candidate load ID.
  [Decision](architecture.md#repeated-requests-after-a-worker-crash): check the
  recorded Dagster run ID and add no request ID while replays stay manual.

- [x] Add [deep verification](architecture.md#deep-verification) that recomputes
  warehouse checksums, including reused rows, and detects same-count corruption.
- [x] Add [forced repair](architecture.md#forced-repair) of damaged periods and test it
  separately from ordinary replay, which can reuse rows.
- [x] [Verify](#integrity-and-recovery-verification) concurrent runs, failure during
  replacement, rollback, retry and current warehouse provenance after corrections
  and historical replays.

##### PR 4E — Performance and availability checks

- [x] **4E.1** Add a [read-only observer](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/architecture.md#measuring-warehouse-writes)
  in a separate tooling PR. Sample availability or consistent multi-table
  snapshots. Report latency, gaps, errors, timeouts, optional lock observations
  and cluster WAL growth as JSON. Test commit, rollback and contention.
- [x] **4E.2a** Check physical and audited history in one reader snapshot.
  Distinguish unconfirmed, removed and empty tables. Verify original suppliers,
  period totals and first and last load IDs across commits and rollbacks.
- [x] **4E.2b.1** [Generate deterministic local datasets](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/scripts/benchmarks/README.md)
  with configurable table sizes, seeds, manifests and expected actions for
  initial loads, reruns, reissues, small and large corrections, reject changes,
  column reorder and addition, empty and removed tables, and replay.
- [x] **4E.2b.2a** [Publish individual revisions](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/scripts/benchmarks/README.md)
  to an isolated database and lake. Validate the fixture, construct deterministic
  ZIPs and verify existing evidence before accepting an ordered repeat.
- [x] **4E.2b.2b.1** [Prepare scenario prerequisites](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/scripts/benchmarks/README.md)
  and resume valid partial setups. Check counts, suppliers and the remaining
  plan. Leave the final operation and its required DDL pending.
- [x] **4E.2b.2b.2a** [Verify each baseline](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/architecture.md#verifying-benchmark-baselines)
  against its fixture in read-only mode.
  Recompute physical checksums, inspect schemas and indexes, normalize audit
  and supplier identities and save a versioned fingerprint.
- [x] **4E.2b.2b.2b** [Compare saved reports offline](#offline-baseline-comparison). Validate format and digests,
  identify field-level differences and separate logical equivalence from
  performance comparability before admitting a pair to the benchmark.
- [x] **4E.2c** [Compare selective loading](#load-strategy-comparison) with full-period replacement after the
  ADV deployment. Record dataset size, hardware, commit and repeated timings.
  Measure end-to-end duration, transaction time, rows deleted and copied, tables
  skipped, PostgreSQL write-ahead log (WAL) bytes and peak memory in an isolated stack.
- [x] **4E.2c** Poll from a separate connection through commit and forced rollback. Record reader
  latency, lock waits, timeouts and errors. Verify each snapshot shows a complete old or
  new period and that rollback preserves the previous revision. Report schema changes
  separately because they can block readers.
- [x] **4E.2c** Require identical analytical results to full replacement, zero bronze writes on
  unchanged reruns and zero rewrites of unaffected table-periods. Report measured savings
  and regressions before setting performance thresholds.

#### PR 5 — Dagster integration

- [x] Connect the shared loader to [`pg_bronze_form_adv`](architecture.md#warehouse-assets).
  Load only new revisions, keep deliberate replays, and expose verified and rewritten
  rows, reused tables and duration in materialization metadata.
- [x] Add `pg_bronze_form_d` after [Form D works on real archives](#phase-2--validate-form-d-on-real-archives).

**Done when** a real ADV month reconciles, an unchanged rerun skips it, and an interrupted
replacement leaves the previous data intact. Demonstrate recovery, schema evolution and
a revision comparison that identifies which tables changed and when the changes were observed.

#### Verification so far

**3B.2** — Replayed 11 monthly ADV archives (January–November 2026) in an isolated
stack. All 1,111 manifest entries reconciled to 5,119,064 accepted rows and 55 rejects.
Accepted content matched 1,097 legacy tables. The remaining 14 were empty and lacked
row-level lineage. The two runs took 7 and 65 seconds and added 105.6 MB of revision
objects while preserving every legacy object. All 213 reader checks during the second
run saw complete inventories. Repeating the job left manifests and objects unchanged.

**3C** — The isolated ADV dataset contained one archive per month. The views returned
11 baselines and 1,111 table entries with the same totals. Three PostgreSQL 17
`EXPLAIN (ANALYZE, BUFFERS)` runs took 4.7–7.6 ms for history and 3.0–3.6 ms for
table detail (execution only). [SQL fixtures](../tests/warehouse.sql) covered actual
comparison cases, including a skipped delivery, tied timestamps and a rolled-back load.

**4A** — [Transactional SQL fixtures](../tests/warehouse.sql) traced two consecutive
reuses to the first writer, then verified replacement and clearing. A missing
removal failed even when the parent row and table totals matched. The loader and
measurements on physical bronze data remain in 4C–4E.

**4B.1** — Dry runs across 11 ADV months planned 1,111 initial table actions,
including 14 empty tables, and 5,119,064 row copies. Operations metadata and lake
checks matched before and after. [Planner tests](../tests/test_warehouse_planner.py)
covered a warehouse that skipped a delivery and a replay of that skipped archive.

**4B.2a** — [SQL fixtures](../tests/warehouse_schema_change.sql) exercise all three
schema event types, direct manifest links, duplicate and invalid events, and rollback
of a table and its audit event together. Upgrading an isolated warehouse preserved
all 11 ADV archive records and 1,111 manifest entries. The migration created no
bronze objects or historical events.

**4B.2b** — Eleven independent ADV previews against empty bronze inspected 1,111
manifest entries and 787 distinct headers. Each proposed the same 101 tables and
101 indexes. All 202 names were distinct and the longest was 63 bytes. Each preview
used nine database statements including transaction setup. Local planning took
29.6–45.1 ms per month across two passes with empty bronze. Operations and lake
checks matched before and after. [Planner tests](../tests/test_warehouse_planner.py)
detected a dropped column and index during both a data no-op and a removal on replay.

**4B.3a** — [Postgres tests](../tests/test_warehouse_prepare.py) forced failures in
DDL, audit insertion and physical verification on the second of three tables.
A separate session saw only the first table's two events. A rerun committed the
remaining four events. Adding columns preserved an existing row and replaying
the older headers produced no extra events.

**4B.3b.1** — [Manager tests](../tests/test_warehouse_manager.py) exercised competing
sessions across table commits, a reader holding up DDL and a newer revision arriving
during backoff. Injected failures immediately before and after real Postgres commits
verified recovery, attribution across runs and the final read-only check.

#### ADV schema deployment

**4B.3b.2** — Ran the [manual job](https://github.com/bahaozsahin/pe-data-platform/blob/v1.0.0/docs/operations.md#prepare-postgresql-bronze-schemas)
against 1,111 published ADV manifests from January through November 2026 in an
isolated Docker stack. The January preview left the catalog unchanged. Applying
its exact filename and version created 101 tables and 101 valid period indexes
in 101 transactions. All 202 events joined to the January manifest and the
same Dagster run. Independent catalog checks verified the order, type and
nullability of all 1,974 columns, including 303 lineage columns.

| Apply runs | Manager time | CLI wall time | New audit events |
|---|---:|---:|---:|
| January deployment | 746 ms | 5,035 ms | 202 |
| January immediate repeat | 56 ms | 4,714 ms | 0 |
| February–November, median of 10 | 61 ms | 4,267 ms | 0 |
| Full second pass, median of 11 | 61 ms | 4,346 ms | 0 |

Manager time includes planning, locking, execution and verification. The first
run recorded 148 ms across individual DDL statements, each truncated to whole
milliseconds. CLI wall time includes process startup inside the container.
All 22 subsequent applies were no-ops. Object IDs, physical file identifiers and
audit rows stayed identical. No ADV run retried. Lake and ingestion checks matched
before and after. All tables remained empty and no warehouse load was recorded.

**Reader impact.** A separate connection polled the ledger and counted rows in
the first committed table at roughly 10 ms intervals. During partial deployment
63 table reads had a 95th percentile of 0.33 ms. Across the full second pass
4,417 table reads had a 95th percentile of 0.39 ms. No reader queries failed.

In a separate single-row test, a transaction held a read lock during a column
addition. A second reader queued behind the pending DDL for 1,993 ms while an
unrelated manifest query took 2 ms. The manager timed out, retried once and
preserved the original row with NULL in the new column. These local measurements
cover schema preparation only. PR 4E will benchmark populated period replacements.

#### ADV input verification

**4C.1** — Ran the planner and input reader on January–November 2026 in isolated
Docker. Each month used a fresh Python process and an initial plan against the
empty warehouse. All 1,111 revision-specific files passed, including 14 with
headers only. The accepted totals matched each archive. The 55 quarantined rows
stayed outside the inputs.

| Period | Accepted rows | Parquet bytes | Download | Validation | Preparation | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|
| January | 278,192 | 6,450,608 | 0.56 s | 1.66 s | 2.28 s | 190 MiB |
| March | 1,668,449 | 33,410,295 | 0.62 s | 8.57 s | 9.24 s | 268 MiB |
| All 11 months | 5,119,064 | 105,603,504 | 6.30 s | 27.92 s | 34.83 s | 268 MiB |

Preparation measures entry into the context through availability of all files,
including setup. It excludes process startup, planning, cleanup and database
writes. The last row sums the times and reports the highest process peak.
Median monthly preparation took 2.54 s. In a separate March comparison, parallel
column decoding took 8.83 s at 812 MiB peak RSS and single-threaded decoding took
8.94 s at 268 MiB. The reader uses the latter to limit memory use.

Temporary directories disappeared after each month. Before and after checks
matched for the lake, ingestion and manifest records, schema events and physical
object IDs. All 101 tables and both load audit tables remained empty.
[Synthetic tests](../tests/test_warehouse_inputs.py) cover skipped reads, invalid
files, same-count corrections and cleanup after download and consumer failures.

#### Physical row checks

**4C.2a** — In read-only transactions against the isolated ADV warehouse,
all 1,111 table-periods across January–November 2026 had the expected initial
count of zero and no previous supplier. Median baseline verification took
31.2 ms per month for 101 empty tables, excluding planning. Populated ADV
measurements follow in PR 4C.5.

[Disposable PostgreSQL tests](../tests/test_warehouse_reconcile.py) checked
populated rows against two original suppliers across repeated confirmations.
They exercised all five actions, detected stale load IDs and individual rows
with the wrong file, version or period, and verified caller-controlled rollback.

#### Selective writes and reader visibility

**4C.2b and 4E.1** — On isolated PostgreSQL 17.12, a correction changed one
value in one of 20 synthetic tables with 5,000 rows each. Each of three fresh
fixtures underwent a forced rollback followed by a commit of the same correction.
Every attempt verified 100,000 rows, deleted 5,000 rows, copied 5,000 rows and
reused 19 tables. Independent reads of all values matched the original data
after rollback and the corrected data after commit.

| Outcome | Median transaction | Median cluster WAL growth | Reader samples | Final state |
|---|---:|---:|---:|---|
| Forced rollback | 50.6 ms | 738,448 bytes | 22 | Original |
| Commit | 60.9 ms | 738,400 bytes | 28 | Corrected |

The observer checked the changed table and one reused table together at a
target interval of 10 ms, with additional boundary reads. All 50 samples
matched an allowed snapshot.
There were no reader errors, timeouts or sampled lock waits. Timing includes
the baseline pass, writes, verification and transaction exit. It excludes
Parquet preparation and audit persistence. These small synthetic runs
exercise correctness. PR 4E.2c will compare strategies on equivalent snapshots.

**Observer controls.** In a separate 2,000-row fixture with deliberate pauses
and 20 ms polling, the reader saw 32 valid snapshots on rollback and 33 on
commit. The respective p95 latencies were 1.27 and 1.40 ms. A 402 ms idle
window recorded zero WAL growth. Holding an exclusive table lock for about
530 ms produced 26 lock observations and three 130 ms lock timeouts. Reads
resumed after release.

#### Atomic load verification

**4C.3 and 4E.2a** — Three fresh fixtures on isolated PostgreSQL 17.12 each
contained 20 tables of 5,000 rows. Each trial forced an exception after both
audit inserts, then committed the same one-value correction and confirmed
an identical reissue.
The correction replaced one table-period. The reissue reused all 100,000
rows and recorded a new load ID. After every outcome, independent reads
verified every value, the visible load and all 20 supplier IDs.

| Scenario | Median workload window | Median audit SQL and archive checks | Median cluster WAL growth | Samples |
|---|---:|---:|---:|---:|
| Forced rollback | 86.3 ms | No result returned | 744,744 bytes | 34 |
| Correction | 92.0 ms | 16.0 ms | 744,616 bytes | 34 |
| Identical reissue | 82.4 ms | 18.1 ms | 6,248 bytes | 32 |

Windows cover the coordinator through commit or rollback, excluding Parquet
preparation. At a 10 ms target interval plus boundary reads, the observer checked
one changed and one reused table with their audit and the period totals. All
100 snapshots were valid, with zero audit mismatches, errors or timeouts.
These timings include additional observer work compared with the writer-only
checks above. They cannot isolate the cost of adding the audit.

#### Locked load verification

**4C.4a** — In three fresh PostgreSQL 17.12 trials, each with 20 synthetic
tables of 5,000 rows, the test published C after B's file passed validation.
The locked replan discarded B and prepared C outside the locks. Only A and C
appeared in load history. Each correction deleted and copied 5,000 rows and
reused 19 tables. All 100,000 values and 20 suppliers matched after each run.
The unchanged rerun downloaded no files and added no audit records.

The median data transaction took 81.0 ms for C and 3.1 ms for the no-op,
excluding planning and preparation. A second session could lock another
period or source, while same-period and exclusive schema requests failed
immediately. At a 10 ms target interval plus boundary reads, all 147 samples
of the changed table, one reused table and period audit totals matched A or C.
No reader errors, timeouts or lock waits were observed.

#### Benchmark dataset generation

**4E.2b.1** — Fresh Docker processes with seed 42 generated an initial revision
and, separately, a baseline plus a one-value correction. Times include writing
Parquet and the index, excluding startup and digest verification. Peak RSS
measures the generator process. Each row below describes one run.

| Preset | Scenario | Rows across revisions | Parquet files | Parquet bytes | Time | Peak RSS |
|---|---|---:|---:|---:|---:|---:|
| Tiny | Initial | 500 | 5 | 25,119 | 0.015 s | 95.02 MiB |
| Small | Initial | 100,000 | 20 | 1,734,003 | 0.932 s | 105.72 MiB |
| Medium | Initial | 1,000,000 | 50 | 17,208,844 | 7.962 s | 118.48 MiB |
| Tiny | Small correction | 1,000 | 10 | 50,441 | 0.032 s | 96.07 MiB |
| Small | Small correction | 200,000 | 40 | 3,468,816 | 1.550 s | 106.75 MiB |
| Medium | Small correction | 2,000,000 | 100 | 34,419,688 | 16.923 s | 117.21 MiB |

Repeating the small correction took 1.699 s and produced the same digest
over the complete output, including `dataset.json`. The opt-in large preset
remains unmeasured. These runs generated local files only.

#### Load retry verification

**4C.4b.1** — Three trials per failure on isolated PostgreSQL 17.12, each with
20 tables of 5,000 synthetic rows. One case held the period lock on another
session. The other injected a serialization failure after the audit inserts
and before commit. Both released locks before sleeping. Each run succeeded
on attempt two with one committed correction. All 100,000 values matched,
5,000 rows were replaced and 19 tables reused.

| First attempt | Median scheduled wait | Median successful transaction | Median manager time | Reader samples |
|---|---:|---:|---:|---:|
| Period busy | 1,189 ms | 68.1 ms | 1,477.8 ms | 233 |
| Forced rollback | 1,021 ms | 67.9 ms | 1,428.2 ms | 231 |

Manager time includes preparation, contention checks and actual backoff.
At a 20 ms target interval plus boundary reads, all 464 snapshots matched
the old or new confirmation, period totals and two sampled tables. No reader
errors, timeouts or lock waits were observed. A separate lost-acknowledgement
test surfaced the committed load ID without retrying the replay.

#### Isolated fixture publication

**4E.2b.2a** — The small correction with seed 42 rejected B before A.
Each command regenerated and validated both revisions and built both ZIPs.
Publication includes connection setup and checking existing objects.

| Command | Result | ZIP bytes | Preparation | Publication |
|---|---|---:|---:|---:|
| A | Published | 1,956,682 | 2,669 ms | 481 ms |
| B | Published | 1,956,683 | 2,613 ms | 344 ms |
| B again | No-op | 1,956,683 | 2,414 ms | 239 ms |

Independent inspection found two raw archives, 40 manifests and matching
Parquet objects with 200,000 accepted rows in total. This publication-only
check left warehouse load history empty. Each timing is a single observation.

#### Commit recovery verification

**4C.4b.2** — Three trials per scenario on isolated PostgreSQL 17.12. Each
used 20 synthetic tables with 5,000 rows each. The test injected a client
error immediately before or after a real commit. Before commit, PostgreSQL
rolled back and the manager confirmed absence before writing again. After
commit, it recovered the original ID without repeating the operation.

| Interruption | Median probe | Median manager time | Reader samples |
|---|---:|---:|---:|
| Correction before commit | 16.9 ms | 665.3 ms | 125 |
| Correction after commit | 38.2 ms | 275.3 ms | 55 |
| Explicit replay after commit | 35.7 ms | 274.7 ms | 57 |

All nine runs used one probe and committed the requested operation once.
Independent reads matched all 100,000 values. At a 20 ms target interval
plus boundary reads, all 237 samples matched the allowed confirmations,
period totals and two selected tables. No reader errors, timeouts or lock
waits were observed. Probe time includes reconnection and locking. The
tests simulated lost replies within a surviving worker.

#### Integrity and recovery verification

**4D** — [End-to-end tests](../tests/test_warehouse_integrity.py) run in CI on small
synthetic periods. Each checks the complete history and recomputes every checksum.

| Requirement | Evidence |
|---|---|
| Concurrent runs | Six identical loads at once write one revision. Six mixed loads, replays and repairs leave one consistent history. |
| Failure during replacement | A database session ended after a COPY rolls back, then the load retries. |
| Rollback and worker loss | A worker killed before commit changes nothing. One killed after commit leaves its run ID in the history. |
| Retry | A repair recovers a lost commit reply without writing twice. It replans when a newer load wins the race. |
| Provenance | Confirming and supplying revisions stay correct through a correction, replays, a return to latest and a repair. |

These add to the existing tests of [locks and replanning](../tests/test_warehouse_load_manager.py),
[commit recovery](../tests/test_warehouse_recovery.py) and [partial writes](../tests/test_warehouse_writer.py).
Loss of a whole machine or network was not tested.

#### ADV asset verification

**5 (Form ADV)** — `form_adv_job` ran from the SEC download to Postgres in a new isolated stack.

| Run | Result |
|---|---|
| First, container killed during the Postgres step | Three months were committed. |
| Second | Loaded only the other eight months. The whole job took 33 s. |
| Third | Loaded nothing. The whole job took 6 s. |

Each of the 11 months has one load in the history. Deep verification matched all
5,119,064 rows in 1,111 table-periods. [Asset tests](../tests/test_warehouse_assets.py)
cover corrections, kept replays and repairs, a newer revision and a failing period on
synthetic data. The daily schedule itself was not run.

#### Benchmark baseline preparation

**4E.2b.2b.1** — All 11 tiny scenarios (five tables of 100 rows in A)
prepared in independent projects. Repeating each setup published and loaded
nothing. One correction resumed from an already published A. Replay left
B loaded with A pending. Schema addition left one column change pending.
Trying to prepare an already executed identical reissue failed as expected.

| One-value correction | Rows in A | Setup | Load A within setup | Unchanged repeat |
|---|---:|---:|---:|---:|
| Small | 100,000 | 4.430 s | 1.173 s | 2.959 s |
| Medium | 1,000,000 | 31.857 s | 7.418 s | 25.448 s |

These are single setup observations with concurrent Docker activity. Both
repeats spent zero time loading. The tiny and medium checks preceded the
additional schema check before publishing B. The small run includes it.
Setup includes regenerating the fixture and checking stored evidence.
Exclude these times from the eventual comparison of load strategies.

#### First ADV warehouse loads

**4C.5a** — The manual Dagster job previewed and loaded two real 2026 Form ADV
deliveries into 101 previously empty tables on isolated PostgreSQL 17.12.
Both previews reported ready schemas. Each apply downloaded 101 files,
inserted the accepted rows in one attempt and deleted nothing. The two load
IDs and 202 actions matched the selected archives and Dagster runs.

| Period | Accepted | Rejected | Preparation | Transaction | Manager | CLI wall time | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| January | 278,192 | 1 | 1.887 s | 1.076 s | 3.016 s | 5.792 s | 279 MiB |
| March | 1,668,449 | 24 | 7.581 s | 4.408 s | 12.042 s | 14.788 s | 360 MiB |

| Period | Preview / locked planning | Download | Validation | Writer | Audit SQL and archive checks |
|---|---:|---:|---:|---:|---:|
| January | 18.9 / 20.4 ms | 447 ms | 1,395 ms | 1,046 ms | 21.4 ms |
| March | 20.3 / 19.7 ms | 562 ms | 6,909 ms | 4,365 ms | 28.7 ms |

Each initial load is a single observation. Manager time includes planning,
file preparation and the transaction. CLI time includes Dagster startup.
Peak RSS is the largest child process reported by the CLI harness. Bronze
tables and indexes occupied 449.2 and 14.0 MiB after March. Cluster WAL grew
75.1 and 427.2 MiB over the two CLI windows, including concurrent activity.

Independent PostgreSQL reads verified source lineage and recomputed all
202 content checksums over 1,946,641 rows after both loads. January also
matched before March. The lake, ingestion inventory and DDL history stayed
unchanged. January's immediate repeat took 61.7 ms in the manager. Repeating
January and March after both loads took 63.8 and 59.2 ms respectively.
All three no-ops fetched no files, wrote no rows and left audit history intact.

| Load window | Availability samples | Availability p95 | Audit samples | Audit p95 |
|---|---:|---:|---:|---:|
| January | 61 | 0.94 ms | 60 | 3.95 ms |
| March | 151 | 0.72 ms | 151 | 3.44 ms |

Independent connections sampled two tables per period at a 100 ms target
interval with boundary reads. The audit probe checked physical lineage and
period totals. A separate 150 samples of January during March all saw the
original confirmation (p95 8.74 ms). All 361 audit samples were valid.
No probe recorded a timeout, error or lock wait. Short waits can escape polling.

#### Full ADV deployment

**4C.5b** — The manual Dagster job loaded the other nine 2026 Form ADV months into
the same isolated tables, one run at a time. Together with January and March,
PostgreSQL holds all 5,119,064 accepted rows from 11 months. Each load downloaded
101 files, succeeded on the first attempt and deleted nothing.

| Period | Accepted | Rejected | Preparation | Transaction | Manager | CLI wall time | Peak RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| February | 320,795 | 5 | 2.006 s | 1.158 s | 3.220 s | 5.933 s | 284 MiB |
| April | 330,280 | 4 | 2.048 s | 1.188 s | 3.290 s | 5.903 s | 304 MiB |
| May | 432,568 | 8 | 2.383 s | 1.352 s | 3.788 s | 6.541 s | 307 MiB |
| June | 503,974 | 2 | 2.642 s | 1.487 s | 4.183 s | 6.885 s | 314 MiB |
| July | 366,392 | 2 | 2.233 s | 1.256 s | 3.543 s | 6.124 s | 314 MiB |
| August | 377,884 | 3 | 2.220 s | 1.251 s | 3.529 s | 6.174 s | 302 MiB |
| September | 270,281 | 3 | 1.852 s | 1.043 s | 2.955 s | 5.755 s | 301 MiB |
| October | 256,370 | 0 | 1.831 s | 1.084 s | 2.973 s | 5.754 s | 307 MiB |
| November | 313,879 | 3 | 1.988 s | 1.156 s | 3.200 s | 5.834 s | 304 MiB |

Each row is a single observation without concurrent readers. The columns use
the definitions from the first loads. Bronze tables and indexes occupied
1,172.6 and 35.0 MiB after November.

After every load, a snapshot of all 101 tables compared row counts, lineage and
PostgreSQL transaction IDs (`xmin`) for each earlier month. None changed, so no
load rewrote another period. Earlier load and table audit records also stayed
identical. Independent reads then recomputed all 1,111 table-period checksums
and matched them to the published manifests. Repeating all 11 months, up to
three at a time, produced 11 no-ops with no downloads, row writes or new audit
records. The lake, ingestion inventory and DDL history stayed unchanged.

#### Benchmark fingerprints

**4E.2b.2b.2a** — On isolated synthetic correction baselines, the verifier
read the baseline rows while leaving the correction pending. Total time
includes local fixture regeneration, archive construction and lake checks.

| Baseline | Rows | Verification | Physical checksum reads | Peak process RSS |
|---|---:|---:|---:|---:|
| Small | 100,000 | 2.388 s | 0.437 s | 197 MiB |
| Medium | 1,000,000 | 21.736 s | 4.216 s | 270 MiB |

The small repeat took 2.324 s with 0.458 s spent reading and hashing rows.
The small memory figure covers these first two runs. After adding stricter
DDL history checks, a third small verification took 2.676 s with 0.564 s for
checksums. All three produced the same logical digest. The medium measurement
includes the stricter checks. All 11 tiny scenarios passed verification.
A separate test replaced NULL with empty text without changing row count
and the verifier rejected the new content. These measurements exclude
offline comparison and any timed replacement workload.

#### Offline baseline comparison

**4E.2b.2b.2b** — The comparison accepted all 13 saved reports as valid and
compared each with the tiny small correction in about 1 ms or less. Four pairs
from real isolated projects gave these results.

| Pair | Same data | Same conditions | Separate projects | Eligible |
|---|---|---|---|---|
| Tiny identical reissue, two projects | yes | yes | yes | yes |
| Small correction, both freshly prepared | yes | yes | yes | yes |
| Small correction, one autovacuumed | yes | no | yes | no |
| Small correction, same project twice | yes | yes | no | no |

In the third pair, tables took 778,240 or 786,432 bytes after autovacuum and 1,212,416
bytes before it. Only the smaller tables had been analyzed. Verification
also refused an older project whose final workload had already run.

#### Load strategy comparison

**4E.2c** — Selective loading was compared with replacing the whole period on
50 synthetic tables of 20,000 rows (seed 42). Both strategies used the same load
manager and started each run from a copy of the same verified baseline.
All five project pairs were eligible. The host had an Intel Core i9-14900HX with
32 logical CPUs and 15.5 GiB available to Docker. PostgreSQL was 17.12 and the
commit `6a3074e`. Values are medians of five runs, with the range for load time.

| Scenario | Strategy | Load time | Transaction | Rows deleted and copied | Tables reused | WAL |
|---|---|---:|---:|---:|---:|---:|
| Unchanged | Selective | 0.041 s (0.040–0.042) | 0.001 s | 0 | No-op | 0 MiB |
| | Full | 5.246 s (5.180–5.681) | 2.213 s | 1,000,000 | 0 | 374.9 MiB |
| Identical reissue | Selective | 0.322 s (0.314–0.342) | 0.282 s | 0 | 50 | <0.1 MiB |
| | Full | 5.454 s (5.418–5.804) | 2.380 s | 1,000,000 | 0 | 383.4 MiB |
| Small correction, 1 table | Selective | 0.495 s (0.485–0.521) | 0.330 s | 20,000 | 49 | 7.7 MiB |
| | Full | 5.502 s (5.451–5.510) | 2.281 s | 1,000,000 | 0 | 382.6 MiB |
| Large correction, 38 tables | Selective | 4.252 s (4.144–4.353) | 1.896 s | 760,000 | 12 | 290.8 MiB |
| | Full | 5.439 s (5.315–5.545) | 2.341 s | 1,000,000 | 0 | 382.6 MiB |

Selective loading was about 11 times faster for the small correction and 22%
faster for the large one. No scenario regressed. Python startup added about
0.4 s to every run. Peak memory was about 150 MiB for both strategies when
files were loaded and 99 MiB when selective loading needed none.

Every committed run matched the published checksum of all 50 tables, so both
strategies gave identical results. Unaffected tables kept their original rows
and transaction IDs. The unchanged selective rerun wrote no bronze rows. Six
forced rollbacks after the audit inserts, three per strategy, left revision A
and its history intact.

An independent reader checked one changed and one unaffected table with their
audit every 20 ms, plus boundary reads. For identical reissues and unchanged
runs it used the first and last tables. All 8,642 samples in the table and the
rollbacks showed a complete old or new period, with no timeouts, errors or lock
waits. Median p95 latency was between 8.5 and 9.3 ms for both strategies. The
slowest sample took 37.1 ms, during a full replacement.

**Schema change.** Adding a column to one table is reported separately because
`ALTER TABLE` can block readers. Load time was 0.527 s selective (0.502–0.611)
and 5.333 s full (5.275–5.669). Among 1,712 samples the lock monitor caught four
brief waits. None timed out and the slowest read took 18.3 ms.

These results cover one synthetic dataset on one machine. Autovacuum was off,
storage growth from deleted rows was not measured, and the checkpoint before
each run raises WAL for both strategies. No performance threshold is set yet.

### Phase 2 — Validate Form D on real archives

- [x] Run `form_d_job` with the [SEC contact configured locally](../README.md#quick-start).
  Verify archive discovery, revision markers, table names, headers, encoding and delimiters.
- [x] Reconcile accepted and rejected rows by table. Investigate missing tables and
  unexpected rejects before using the data for modelling.
- [x] Profile accessions, issuer sequences, primary issuer flags, CIKs and file numbers.
  Record how amendments, blank fields and indefinite offering amounts appear.
- [x] Turn observed edge cases into small synthetic regression fixtures.

**Done when** a quarter reaches Postgres, an unchanged rerun downloads no archives,
and the proposed staging keys and conversion rules have been checked against real rows.

#### Form D verification

`form_d_job` ran on seven real quarters, 2025-Q1 to 2026-Q3, in a new isolated stack.

- All 824,393 rows in 42 table-periods were accepted, none rejected. Counts match the
  physical lines of the archives. Every quarter has the same six tables and headers.
- Files are UTF-8, tab-delimited and contain only ASCII. Quotes are plain text, not delimiters.
- sec.gov sent `Last-Modified` and no ETag, so the date identifies the revision.
- Reruns downloaded nothing and loaded nothing. Deep verification matched every row.

Findings for staging, from 104,845 filings:

| Field | Observed | Rule |
|---|---|---|
| `ACCESSIONNUMBER` | Unique in submissions and offerings. No orphans in any table. | Filing key |
| Accession + `*_SEQ_KEY` | Unique in issuers, related persons, recipients and signatures. | Child key |
| `IS_PRIMARYISSUER_FLAG` | Exactly one `YES` per filing, always sequence `101`. 1,468 other issuers. | Join the primary issuer |
| `CIK` | 59 values have 7 digits, the rest 10. 559 CIKs have several names. | Left-pad to 10 |
| `FILE_NUM` | Always padded with spaces. No two new notices share one. | Trim |
| `FILING_DATE` | `02-JAN-2025`. Always inside its quarter. | `to_date(…, 'DD-MON-YYYY')` |
| `SALE_DATE` | `2025-01-02`. Blank exactly when `YETTOOCCUR` is `true` (18,420). | Blank to null |
| `TOTALOFFERINGAMOUNT` | 48,907 are `Indefinite`, and then so is `TOTALREMAINING`. | Null plus a flag |
| `TOTALAMOUNTSOLD` | Always a number. 18,945 are zero. One exceeds its offering amount. | Keep zero as reported |
| `SUBMISSIONTYPE` | 65,550 `D` and 39,295 `D/A`, matching `ISAMENDMENT`. | Do not count `D/A` as new |
| `PREVIOUSACCESSIONNUMBER` | Set on every amendment and no new notice. One is missing a leading zero. | Warn on a bad format |

Missing values are empty strings, never nulls. `SIC_CODE` is blank in 98% of filings.
Amounts go up to 591 billion, so use `numeric` and not `integer`.

### Phase 3 — Build dbt staging and automated checks

- [x] Pin dbt Core, dbt-postgres and dagster-dbt. Configure credentials through the
  environment and register model dependencies on the Postgres bronze assets in Dagster.
- [x] Declare bronze sources. Stage submissions, issuers and offerings in `staging`.
  Document each model's grain, column types and rules for missing or invalid values.
- [x] Add dbt unit tests for leading zeros, whitespace, dates, numeric conversions and
  indefinite amounts. Distinguish a reported zero from an unknown or invalid value.
- [x] Add dbt data tests for required fields, valid codes and key uniqueness. Test issuers
  on the **combination** of accession and issuer sequence. Reconcile rows by source period.
- [x] Run the [test plan](#data-quality-and-testing) in CI and through Dagster. Demonstrate
  that a blocking test failure identifies the model and skips dependent models.
- [x] Track counts, null rates and the latest available source period in Dagster. Test that
  a warning is visible without blocking a valid build.
- [x] For selected entities with verified business keys, compare two revisions of the
  same source period by replaying archived inputs or capturing history before replacement.
  Report inserted and deleted keys, changed fields, old and new values, both revision IDs
  and observation times. Test corrections separately from amendments filed by issuers.
  Record a reason only when the source provides one.

**Done when** a clean fixture build and a real quarter both pass `dbt build`. A deliberately
invalid fixture must fail the intended test and pass again after correction.

#### Form D staging verification

`dbt_job` built the three models from the seven real quarters in an isolated stack.
The dbt part took about 2 s and the whole job 15 s.

- 104,845 submissions, 106,313 issuers and 104,845 offerings match bronze row for row.
  Sums of offered, sold and remaining amounts match independent SQL over the raw text.
- All 31 other steps passed. The unusual-value test warned about two known filings: a
  malformed previous accession number and one that sold more than it offered.
- Changing one real issuer's primary flag failed `form_d_one_primary_issuer_per_filing`
  and the run. Restoring it passed again. [The fixture test](../tests/test_dbt.py) repeats
  this in CI with a new notice, its amendment and a second issuer.
- A failed test also skips the models behind it. The fixture test shows this with the marts.
- The daily schedule was not run.

#### Tracking and comparison verification

The seven real quarters gave no [tracking](architecture.md#source-period-tracking) warnings.
The SEC offered one version of each, so an edited copy of 2026-Q3 was published in the
isolated stack. It removed one filing, changed one amount and blanked 3,232 jurisdictions.

- The issuers check warned that nulls in `jurisdiction` went from 0% to 20%. The run succeeded.
- The [comparison](architecture.md#comparing-rows) listed exactly those changes and nothing
  else, in 4 s, and named the two tables it does not cover.
- [Comparison tests](../tests/test_warehouse_compare.py) separate a correction from an amendment.

### Phase 4 — Model filings and issuers

- [x] Build `dim_issuer` using the validated issuer key and a documented rule for name changes.
- [x] Build `fct_offering` at one row per filing accession. Retain amendments and distinguish
  filing date from first sale date. Define the treatment of missing or multiple primary issuers.
- [x] Test fact and dimension keys, foreign keys and filing types. Check that the issuer
  join preserves the accession set and reported amounts by period.
- [x] Test one new notice followed by an amendment and a filing with multiple issuers.
  Document which filings contribute to each dashboard measure.

**Done when** filing counts and amounts reconcile with independent SQL over staging.
An amendment cannot count as a new notice or add its full reported amount to new sales.

#### Form D marts verification

`dbt_job` built both [marts](architecture.md#form-d-marts) from the seven real quarters in an
isolated stack. All 49 dbt steps ran in under 5 s, with one known warning.

- `fct_offering` has 104,845 filings: 65,550 new notices and 39,295 amendments. Period, type,
  issuer and amounts of every row match independent SQL over the raw text.
- `dim_issuer` has 78,866 companies, each with the name from its newest filing.
- New notices report $1.26 trillion sold. Adding amendments would give $21.94 trillion.
- 1,010 filings have several issuers, up to 13, and none repeats its amounts.
- `bi_reader` can read both marts and is refused on `staging` and `bronze`.
- The [fixture test](../tests/test_dbt.py) covers a notice with two issuers, its amendment
  under a new name, and a failed staging test that stops both marts.

### Phase 5 — Build the fundraising dashboard

- [x] Connect Superset as `bi_reader`. Verify it can query marts and cannot read bronze or staging.
- [x] Show new notices, amendments, distinct issuers and median reported amounts sold.
  Add filters for period, industry and fund type. Explain the population behind each metric.
- [x] Compare filtered and unfiltered results with SQL. Export the dashboard without credentials
  and restore it in a fresh Superset instance.

**Done when** the restored dashboard reproduces the verified figures and a reader can
distinguish reported amounts sold from capital raised during a quarter.

#### Fundraising dashboard verification

The [dashboard](architecture.md#fundraising-dashboard) ran on the seven real quarters in an
isolated stack.

- All five measures match figures computed in Python from the raw bronze text. This covers the
  total, every combination of quarter, industry and fund type, and four filters: 614 groups.
- Through Superset, `bi_reader` reads `marts` and is refused on `staging`, `bronze` and writes.
- The export has no password. Loaded into an empty Superset, it gave the same 614 results, and
  exporting it again gave the same content.
- The page explains that amounts sold are totals since the offering began. Filters accept only
  listed values, so a typing mistake cannot show zeros.

### Phase 6 — Verify the complete pipeline

- [x] Start from a clean checkout and isolated Docker volumes. Run ingestion, transformation,
  tests and dashboard restoration using the documented steps.
- [x] Repeat without source changes. Compare archive downloads, loaded periods, row counts
  and dashboard results. Exercise a corrected revision and recovery after a failed check.
- [x] Record dataset dates, archive sizes, rows by layer, rejects, test outcomes, initial
  and repeat runtimes, and peak memory with the machine configuration and commit.

**Done when** another run reproduces the results for the same inputs, and any differences
caused by new SEC revisions can be traced to their source files.

#### Pipeline verification

Run on 2026-12-26 from a fresh clone of `536051a` with new passwords and empty volumes, following
the README. Only Form D ran, because the dashboard does not use Form ADV. Docker images were
partly cached. Machine: i9-14900HX, 32 GB RAM, Docker limited to 15.5 GB.

**Source.** Seven SEC archives, 2025-Q1 to 2026-Q3, 24.6 MB in total. The newest was published on
2026-10-07.

| Layer | Rows |
|---|---|
| Bronze, 6 tables, 24.6 MB of Parquet | 824,393, with 0 rejected |
| Staging: submissions, issuers, offerings | 104,845, 106,313 and 104,845 |
| Marts: `fct_offering`, `dim_issuer` | 104,845 and 78,866 |

| Run | `form_d_job` | `dbt_job` | Peak memory, all containers |
|---|---|---|---|
| First | 71 s | 23 s | 2.5 GB |
| Repeat | 25 s | 23 s | 2.7 GB |

Loading the dashboard took 8 s. Peak memory is the highest of repeated `docker stats` samples.

- **Tests.** 48 of 49 dbt steps passed, with the known `form_d_unusual_values` warning. All 270
  Python tests passed. All 614 dashboard results match Python over the raw text.
- **Repeat.** Nothing was downloaded or loaded. Every `ops`, `bronze`, `staging` and `marts` table
  and every dashboard result was identical.
- **Failed check.** A test revision of 2026-Q3 had a filing without a primary issuer. `dbt_job`
  failed on that test, and the marts and dashboard kept their previous contents.
- **Corrected revision.** The next one removed a filing and changed one amount. `dbt_job` passed
  and only 2026-Q3 results changed. The [row comparison](architecture.md#comparing-rows)
  listed both changes, and the changed row led back to its archive, checksum and download run.
- **Back to the original.** After replaying the SEC file, `staging`, `marts` and the dashboard were
  identical to the first run.

The two test revisions came from a local copy of the SEC page, through the normal job. Not
covered: the daily schedules and a correction published by the SEC itself.

### Phase 7 — Document v1.0

- [x] Lead the README with the question, dashboard screenshot, measured results and quick start.
- [x] Show the implemented pipeline and model lineage. Include an example query, metric
  definitions, quality checks, known limitations and recovery steps.
- [x] Check the instructions from a fresh clone.
- [x] Tag [v1.0.0](https://github.com/bahaozsahin/pe-data-platform/releases/tag/v1.0.0) and link the release to the verified commit.

**Done when** a reader can recreate the dashboard and trace one displayed figure back
through the mart, staging model and bronze table to an SEC filing.

#### README verification

On 2026-12-26 the exact commands and SQL from the [README](../README.md#quick-start) ran in a
fresh clone with empty volumes. Both jobs passed and all 614 dashboard results matched the raw
text. The coal mining figure led from the dashboard through the mart, staging and bronze to the
same amount in the filing on sec.gov.

## Data quality and testing

Add tests alongside each component. Keep live SEC requests out of pull request CI.

| Where | What runs | What it proves |
|---|---|---|
| Every PR | Ruff and pytest | Discovery, parsing, revision selection and reject handling behave as expected |
| CI with disposable Postgres | Loader integration tests and `dbt build` on synthetic bronze inputs | Transactions, transformation logic, model dependencies and data tests work together |
| Isolated Dagster run | Real ingestion, warehouse reconciliation and `dbt build` | Actual SEC data satisfies the contracts and unchanged reruns are safe |
| Dashboard verification | Independent SQL and a clean import | Filters, joins and displayed measures agree with the warehouse |

**Fail the build** for broken keys, orphaned required relationships, unexplained row loss,
duplicated amounts or violations of the existing ingestion reject gate. Use `unique`,
`not_null`, `relationships` and `accepted_values` where applicable. Write custom SQL tests
that return offending rows for composite keys, reconciliation and business rules.

**Investigate warnings** for unusual volumes, rising optional-field null rates or late
source periods. Establish baselines from observed data and the source's publication cadence
before setting thresholds. Record the affected period, check and count in Dagster.

**Example regression test.** A new notice reports $100 sold and lists two issuers.
An amendment later reports $150 sold. Expect two filing rows, one new notice, one
amendment and $100 sold on the original notice. Neither the second issuer nor the
amendment should increase the amount attributed to that notice.

Reproduce data failures with small fixtures, correct the cause and rerun the affected
models and their downstream dependencies. Keep the fixtures as regression tests.

## v1.1 Private funds and advisers

### Phase 8 — Model Form ADV

- [ ] Stage adviser filings, private fund records and Schedule D fund-to-file mappings.
- [ ] Build `dim_adviser`, `dim_private_fund` and `fct_fund_snapshot`. Verify identifiers,
  reporting dates and the treatment of repeated filings before choosing the snapshot key.
- [ ] Extend row comparisons to fund assets and investor counts. Distinguish a correction
  to a past snapshot from a change reported in a later filing period.

**Done when** each snapshot has a tested grain and fund counts and assets reconcile to ADV.

### Phase 9 — Link funds to Form D

- [ ] Build `bridge_fund_offering` from Schedule D 7.B.1(a)(22). Preserve original file
  numbers and test normalization, duplicate mappings and one-to-many relationships.
- [ ] Report matched, unmatched and ambiguous mappings by period with an explicit denominator.
  Test that joining through the bridge cannot silently multiply financial measures.

**Done when** a sampled match can be traced to both filings and unmatched funds remain visible.

### Phase 10 — Show adviser and fund activity

- [ ] Add a dashboard for advisers, fund assets, linked filings and match coverage.
- [ ] Label reporting dates and keep fund assets separate from amounts sold. Check totals
  against SQL for funds with multiple filings and funds without a match.

**Done when** the restored dashboard shows both the results and the limits of the linkage.

## Later work

Use measured gaps to prioritize Splink entity resolution, incremental dbt models and query
tuning. Evaluate CalPERS performance data and BDC holdings as separate extensions.
