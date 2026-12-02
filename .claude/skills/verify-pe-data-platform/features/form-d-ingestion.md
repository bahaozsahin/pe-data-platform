# Form D ingestion

Running `form_d_job` archives the quarterly Form D zips from sec.gov and builds one text-only
Parquet table per TSV file.

## Sub-features

- `formd-contact-required` fails with a clear message when no SEC contact is set.
- `formd-first-load` downloads and loads each quarter.
- `formd-rerun` downloads nothing new.

## How to get to it (user POV)

- `dagster job execute -m pe_platform.definitions -j form_d_job`
- Dagster UI launch
- The daily 06:30 schedule (not covered)

## Driving it with dc.sh

Preconditions: baseline. Run the Doctor line that reports `SEC contact set` or `unset`.

- **No contact** (only when unset). Run the job into `$EV/formd.log`. Non-zero exit and the log says `Set SEC_USER_AGENT in .env`. This proves only `formd-contact-required`.
- **First load** (only when set). Run the job into `$EV/formd.log`; expect `RUN_SUCCESS`, then `... python - form_d < .claude/skills/verify-pe-data-platform/inspect_state.py > $EV/formd-state.json` exits 0.
- **Rerun.** Run again; no `Downloading` line and the inspect output is unchanged.

## Gotchas

- Only the user sets `SEC_USER_AGENT`, in `.env`. Never set it yourself or send an email anywhere.
  Without it, report the load journeys as failed: precondition unmet.
- Download and TSV parsing have never been run successfully; a first failure may be a real bug.
- Check `$EV/formd.log` for an email address before sharing it.
