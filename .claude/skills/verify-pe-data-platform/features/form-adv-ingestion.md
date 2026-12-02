# Form ADV ingestion

Running `form_adv_job` archives each published monthly zip, builds text-only Parquet tables, sets
malformed rows aside, and does nothing on a rerun with no new upstream files.

## Sub-features

- `adv-first-load` downloads every file from the start year and loads it to bronze.
- `adv-rejects` quarantines malformed rows with matching counts.
- `adv-rerun` downloads and reloads nothing when upstream is unchanged.

## How to get to it (user POV)

- `dagster job execute -m pe_platform.definitions -j form_adv_job`
- Dagster UI launch (see [Dagster UI](./dagster-ui.md))
- The daily 06:00 schedule (off by default; needs the daemon, not covered)

## Driving it with dc.sh

Preconditions: baseline; `ops.ingestion_file` has no `form_adv` rows.

- **First load.** `$VC exec -T dagster-webserver dagster job execute -m pe_platform.definitions -j form_adv_job > $EV/run1.log 2>&1; echo "exit $?"`. Exit 0, the log has `RUN_SUCCESS` and one `Downloading` line per file.
- **State.** `$VC exec -T dagster-webserver python - form_adv < .claude/skills/verify-pe-data-platform/inspect_state.py > $EV/state1.json; echo "exit $?"`. Exit 0, `failures` is empty, `files` equals the number of `Downloading` lines.
- **Rejects.** In `state1.json`, `rejected_rows` and `reject_objects` agree (both zero or both positive); the inspect already compares counts per file.
- **Rerun.** Run the job again into `$EV/run2.log`, then inspect into `$EV/state2.json`. The log has `RUN_SUCCESS` and no `Downloading` line: `grep -c "Downloading " $EV/run2.log` prints `0`. `diff $EV/state1.json $EV/state2.json` is empty.

## Gotchas

- Needs network access to `reports.adviserinfo.sec.gov`.
- Upstream can publish between the two runs; then one new `Downloading` line is correct. Check its
  version stamp before calling the rerun broken, then run a third time.
- Only 2026 onward is loaded (`ADV_START_YEAR` in `compose.verify.yml`).
- A new upstream revision of an already loaded period is not reproducible on demand, so
  republish handling is covered by unit tests only.
