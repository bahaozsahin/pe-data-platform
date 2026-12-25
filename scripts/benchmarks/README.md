# Warehouse measurement probes

## Generate local synthetic fixtures

Use a fresh directory outside the checkout. This Bash example writes to a host
temporary directory through a disposable container. No database or lake is needed.

```bash
out=$(mktemp -d)
docker compose run --rm -T --no-deps \
  -v ./scripts/benchmarks:/app/scripts/benchmarks:ro -v "$out:/out" dagster-webserver \
  python scripts/benchmarks/datasets.py /out/run --preset small --scenario small-correction
```

Call `generate(destination, preset="small", scenario="small-correction", seed=42)`
from Python for the same index. Choose `tiny` (default, 5 × 100), `small` (20 ×
5,000), `medium` (50 × 20,000) or `large` (opt-in, 100 × 50,000) per revision.
Override `--tables` and `--rows`, or specify e.g. `--sizes 0 17 500` for an
empty table and two populated tables. `--seed` defaults to 42.

Each scenario starts independently from revision A. The same seed and effective
table sizes give the same baseline. Keep scenarios in separate directories.

| Scenario | Expected change |
|---|---|
| `initial` (default), `unchanged` | Insert A, optionally repeat A as a no-op |
| `identical-reissue` | Confirm B, retain A's suppliers |
| `small-correction`, `large-correction` | Adjust one asset value, or all asset values in 75% of populated tables rounded up |
| `reject-only`, `column-reorder` | Change rejected rows or header order and reuse accepted rows |
| `schema-addition`, `empty`, `remove` | Add a currency column, keep just the headers, or omit the table |
| `replay` | Apply the small correction, then replay A. The corrected table's supplier becomes step 3 |

Single-table edits target the first populated table. The index `dataset.json`
appears last. It records the configuration, per-revision archive identities,
manifests and independently specified selective actions, write counts and
one-based supplier steps (null for no rows). Check the index before using
the generated Parquet and reject objects. Nothing is published by this command.
The fixtures include duplicate records, Unicode, quoted text, tabs, newlines,
NULLs and empty strings. Tables with at least 100 rows include a 9,300-character
note. The reject-only scenario uses the ingestion gate to check the chosen size.

## Publish one synthetic revision

Use a fresh project per experiment. From the repository root with the usual
local configuration, run this Bash example with Docker Compose supporting `!reset`.
The overlay uses separate PostgreSQL and SeaweedFS volumes and publishes no
ports. Start only the services in the example. Always supply the project name.

```bash
target=pe-verify-bench-selective
bench() {
  docker compose -p "$target" -f docker-compose.yml -f scripts/benchmarks/compose.yml "$@"
}
bench up -d --build dagster-webserver
bench exec -T dagster-webserver python scripts/benchmarks/datasets.py \
  /tmp/run --preset small --scenario small-correction
bench exec -T dagster-webserver python scripts/benchmarks/fixtures.py \
  --target "$target" --dataset /tmp/run --revision A
```

To publish B, repeat the last command with `--revision B` after A. Allow
the baseline loader to load A first when testing a correction. This tool
only publishes to the lake and ingestion ledger. For baseline loading use
the command below instead. Stop the project with `bench down`.
Volumes persist. Use a different project for an independent trial.

The target must start with `pe-verify-bench-` and match the PostgreSQL cluster
name and bucket. Keep the project dedicated to the publisher. The publisher
locks out other fixture publishers, rejects unrelated history or lake objects
and verifies prior bytes before reuse. A matching repeat is a no-op. If an
interruption leaves unregistered objects, keep the evidence and choose a new
project. The tool never clears data.

The publisher regenerates the complete scenario with the pinned environment
and checks the input index and files byte for byte. It constructs real UTF-8
CSV ZIPs with fixed timestamps and records their measured sizes and SHA-256
digests. CSV uses bare empty fields for NULL and quoted empty strings for
empty text. The SEC parser conflates these values, so the publisher uploads
validated Parquet and rejects directly, then commits the archive and manifests
together. `prepare_ms` covers validation and ZIP creation for all revisions.
`publish_ms` covers the connection, destination checks, uploads and commit.
Exclude both from loader timings.

## Prepare a scenario baseline

Use a dedicated project and dataset as above. Run this command after generation,
before any manual publication or workload. Keep other writers out of the project.

```bash
bench exec -T dagster-webserver python scripts/benchmarks/baseline.py prepare \
  --target "$target" --dataset /tmp/run
```

Preparation holds the fixture publisher lock, resumes from committed setup steps
and uses the warehouse load manager for each prerequisite. The last scenario
step is only planned. In particular, schema changes for B stay pending.

| Scenario | Published | Loaded | Pending workload |
|---|---|---|---|
| Initial | A | None | Load A into an empty schema |
| Unchanged | A | A | Ordinary rerun |
| Replay | A, B | A, B | Explicitly replay A against B |
| All other scenarios | A, B | A | Process B |

Run the same command again to resume or recheck an existing baseline.
The JSON response lists only newly published and loaded revisions. A complete
rerun returns `unchanged` with both lists empty. `load_ms` sums load manager
times. `elapsed_ms` includes validation, publication, loads and planning.
Exclude setup from workload measurements.

The command checks archive order, committed actions, original supplier IDs,
physical counts and lineage, and the pending plan. It refuses unexpected history,
including B published before loading A. Use a fresh project if setup fails
because of conflicting evidence or orphaned objects.

## Verify a prepared baseline

Use the same project and generated directory as preparation. Verification
requires an existing bucket, all published revisions and a complete setup.
Choose a new output filename on a filesystem supporting hard links.

```bash
out=$(mktemp -d)
bench exec -T dagster-webserver python scripts/benchmarks/baseline.py verify \
  --target "$target" --dataset /tmp/run --output /tmp/baseline.json
bench cp dagster-webserver:/tmp/baseline.json "$out/baseline.json"
```

The verifier locks the fixture, schema and warehouse period before checking
lake objects, planning the pending operation and reading the warehouse.
PostgreSQL sessions use read-only transactions. The checks never initialize
storage, load data, run DDL or refresh statistics. The verifier recomputes
canonical content hashes from actual PostgreSQL source values, fetching
4,096 rows at a time and keeping one decoded table in memory. It checks
lineage, suppliers, physical columns, indexes, DDL history and load actions.

Only a successful check publishes a complete JSON report. Keep the report
local. Version 1 groups evidence into dataset, lake, schema, physical, audit
and pending sections. The summary hashes their canonical JSON digests.
Supplier and pending load references use one-based historical step numbers.
The environment records local IDs, settings, statistics availability and
relation sizes outside the logical fingerprint. Exclude verification from
workload timings. Verifying one environment does not certify another.

## Compare two baselines

Compare two saved reports before using their projects as a benchmark pair.
The command needs no database or lake.

```bash
bench cp "$out/left.json" dagster-webserver:/tmp/left.json
bench cp "$out/right.json" dagster-webserver:/tmp/right.json
bench exec -T dagster-webserver python scripts/benchmarks/compare.py /tmp/left.json /tmp/right.json
```

It recomputes every digest and refuses incomplete, altered or unsupported
reports. Digests detect damage, not deliberate forgery. The JSON result lists
each differing field with both values. A field missing on one side has no value
for that side. A pair is `eligible` when all three checks hold.

- `logically_equivalent`: all six evidence sections match.
- `performance_comparable`: PostgreSQL settings, table and index sizes, and
  statistics availability match exactly.
- `separate_projects`: the reports come from different projects, because the
  first workload changes its own baseline.

Exit code 0 means eligible, 1 not eligible and 2 an invalid report. Autovacuum
can shrink and analyze one baseline but not its peer, so the overlay disables
it. Prepare projects created before that change again. Reports do not record
hardware, commit or cache state. Keep those equal when timing.

## Compare load strategies

Run one scenario from Bash with an idle machine and an output directory outside
the checkout. This example times five loads per strategy after three forced rollbacks.

```bash
bash scripts/benchmarks/compare_strategies.sh small-correction medium 5 "$out" 3
docker compose run --rm -T --no-deps -v ./scripts/benchmarks:/app/scripts/benchmarks:ro \
  dagster-webserver python scripts/benchmarks/strategy.py summarize < "$out/runs.jsonl"
```

`selective` is the production load. `full` runs the same load manager but
replaces every table of the period, including unchanged ones. It exists only
in this tool. Supported scenarios start with A loaded and keep their row counts:
`unchanged`, `identical-reissue`, `small-correction`, `large-correction`,
`reject-only`, `column-reorder` and `schema-addition`.

The script prepares one project per strategy and stops unless the pair is
eligible. It keeps the verified database as `baseline` and recreates `warehouse`
from a file copy before each run, then checkpoints. Strategies alternate order.
Use new projects for each invocation of the same scenario and preset. The
script stops its containers but keeps their volumes.

Each run fails unless the reader saw only complete old or new snapshots, the
write counts match the scenario, untouched tables keep their `xmin`, and every
table matches its published checksum. A rollback raises after the audit inserts
and must leave revision A in place. Timed work runs in a child process.
`elapsed_ms` covers the load manager, `wall_ms` adds Python startup and
`peak_mib` is the child's peak memory. The summary lists median, minimum and maximum.

## Observe PostgreSQL

Use an isolated stack with the bronze tables already prepared. Start the
reader from the repo root, then run the workload independently during the
window. The following Bash example observes a single empty table for 10 seconds.

```bash
docker compose run --rm -T --no-deps \
  -v ./scripts/benchmarks:/app/scripts/benchmarks:ro dagster-webserver \
  python scripts/benchmarks/observe.py --scenario idle --strategy baseline \
  --source form_adv --period 2026-01 --table adv_filing_types \
  --states '[{"adv_filing_types":[0,null,null]}]' --seconds 10 --locks \
  --commit "$(git rev-parse HEAD)"
```

For precise boundaries use `with observe(**options) as report:` in a Python
harness. Run the entire workload through commit or rollback inside that block
on its own connection. Serialize `report` afterward. Use the CLI option names
as keywords with underscores, pass `tables` as a list and omit `seconds`.

## Reading the JSON

- Without `--states`, the reader checks availability with an existence query.
  For consistency checks, repeat `--table` for each logical table and supply
  an array of permitted whole snapshots. Each maps every table to
  `[row count, physical filename, physical version]`. Use the original supplier
  on reuse and `[0,null,null]` for empty periods. For rollback allow only the old
  snapshot. Each poll uses one fresh SQL statement. This check cannot detect
  value changes that preserve counts and lineage.
- `observations` counts matches by zero-based state index. Check `first_state`
  and `last_state` for the intended transition. An unexpected snapshot yields
  `"invalid"`. A failed probe or availability-only mode gives null. Check
  `unavailable`, errors, timeouts and sample counts before interpreting results.
- Nearest-rank latencies include successful boundary queries. The interval
  defaults to 100 ms. Queries run serially so slow samples can increase
  `max_gap_ms`. Lock and statement limits default to 500 and 2,000 ms.
  `--locks` samples the reader and optional `--writer-pid` separately.
  Repeated waits can appear multiple times and short waits can be missed.
- Duration measures the workload window. `cluster_wal_bytes` measures the
  difference in PostgreSQL WAL insertion positions across it. Other sessions
  and maintenance can contribute. Record an idle run and avoid concurrent
  workloads when comparing strategies. Keep raw reports local.

## Check warehouse confirmations

Add `--confirmations` alongside `--states`, or pass both lists to `observe`.
Each pair describes one permitted physical and audited snapshot. In this
example the new archive B confirms two rows still supplied by load 17 of A.

```bash
--table issuer \
--states '[{"issuer":[2,"jan.zip","A"]},{"issuer":[2,"jan.zip","A"]}]' \
--confirmations '[{"file_name":"jan.zip","version":"A","load_id":17},
                  {"file_name":"jan.zip","version":"B","suppliers":{"issuer":17}}]'
```

- A null confirmation means the period has no committed load. Set each table
  to null for that state. A null table also represents a removal in a confirmed
  revision. Its physical table must exist and contain zero rows for this period.
  A confirmed header-only table uses `[0,null,null]`.
- Omit `load_id` for a future commit. For a replay of the same archive, list
  the exact current load ID first and the unpinned revision second. The first
  matching pair wins. Use `suppliers` to pin original load IDs for populated
  tables. For rollback, allow only the original confirmation and state.
- Each sample checks selected physical counts and lineage, current table
  audits and original writers in one statement. It reconciles period-wide
  audit totals against the confirmed archive even when sampling a subset.
  `audit_mismatches` counts evidence conflicts. `invalid_snapshots` also counts
  internally consistent states outside the permitted pairs.
- Check `first_load_id`, `first_revision`, `first_suppliers` and their `last_`
  counterparts alongside the state indices. Null boundary indices indicate
  unavailable probes. A successful unconfirmed sample has a state index and
  a null load ID. Supplier maps contain load IDs only.
