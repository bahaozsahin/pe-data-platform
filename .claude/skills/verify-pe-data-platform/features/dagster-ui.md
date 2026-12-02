# Dagster UI

A user opens Dagster in the browser, sees the two asset groups and jobs, launches a job and reads
the run's result.

## Sub-features

- `ui-definitions` shows assets `raw_*` and `bronze_*` in groups `form_adv` and `form_d`.
- `ui-launch` launches a job and shows it succeed.

## How to get to it (user POV)

- Open `http://127.0.0.1:3100`.

## Driving it with a browser tool

Preconditions: baseline. Use a new tab. Port 3000 is the user's real instance: do not use it.

- **Definitions.** Open the Jobs list from the navigation. `form_adv_job` and `form_d_job` are listed. Screenshot to `$EV`.
- **Launch.** Open `form_adv_job`, open its Launchpad, choose `Launch Run`. The run page reaches `Success`. Screenshot the run page.
- **Side effect.** Run `inspect_state.py form_adv` as in [Form ADV ingestion](./form-adv-ingestion.md); exit 0.

## Gotchas

- **Not yet driven.** Labels above are from Dagster conventions; correct them on first use.
- UI launches are queued and need the daemon: first run `$VC up -d dagster-daemon`, or the run
  stays `Queued`.
