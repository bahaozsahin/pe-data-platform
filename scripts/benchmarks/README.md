# Warehouse measurement probes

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
