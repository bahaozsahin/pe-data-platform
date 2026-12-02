# Verification map

Maintained recipes for the user-facing behaviour of the platform. Read this, then the feature file.

## Baseline preconditions

- The verification stack is launched and passes Doctor (see [SKILL.md](../SKILL.md)).
- `VC` and `EV` are set. `VC` is `dc.sh`; `EV` is this run's evidence folder.
- A fresh stack has an empty `ops.ingestion_file` and lake.

## Proof and skip reporting

- Capture the action (job log) and the resulting state (inspect output).
- Record which entry point was used. A CLI run does not verify the UI or the schedules.
- Report an unreachable journey as failed or skipped with the reason; do not weaken it.

## Features

- [Form ADV ingestion](./form-adv-ingestion.md): download, bronze, rejects, idempotent rerun.
- [Form D ingestion](./form-d-ingestion.md): needs the SEC contact; never yet run successfully.
- [Dagster UI](./dagster-ui.md): see jobs and assets, launch a run, read the result.
