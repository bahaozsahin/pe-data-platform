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
