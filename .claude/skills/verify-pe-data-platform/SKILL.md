---
name: verify-pe-data-platform
description: Drive the private markets data platform (Dagster jobs, SeaweedFS lake, Postgres ops state) in a disposable copy of the stack and capture proof. Use to verify any change to ingestion, assets, jobs, storage, compose or the Postgres init script, beyond unit tests.
---

# Verify the private markets data platform

Primary surface: Dagster jobs (`form_adv_job`, `form_d_job`), run from the CLI. Also the Dagster UI.
Superset has no dashboards yet and is not covered. Journeys are in [features/](features/README.md).

Run every command from the repo root in Git Bash (the Bash tool), not PowerShell.

```bash
VC=.claude/skills/verify-pe-data-platform/dc.sh
```

Shell variables do not survive between tool calls: set `VC` (and `EV` below) again each time.

## Safety

- The user's stack is compose project `pe-data-platform`. Never run jobs, `down` or `psql` writes
  against it. `dc.sh` only accepts project names starting with `pe-verify`.
- `dc.sh down -v` deletes only the verification volumes. The project rule is to ask before
  `down -v`: ask unless the user already approved it for the verification stack.
- Never run `docker compose config` and never print `.env` or container env: both expose secrets.
- `.env` must exist (`python scripts/init_env.py` creates it; not needed if already there).

## Isolation

Separate project, volumes and image tag; Postgres and SeaweedFS publish no ports; Dagster UI on
127.0.0.1:3100. A second concurrent run needs `VERIFY_PROJECT=pe-verify-2 VERIFY_PORT=3101`.
The checkout's `src/` and `tests/` are mounted, so you verify the code in this working tree.

## Launch

```bash
$VC ps -a                      # must be empty; if not, someone else is using it or cleanup is due
$VC up -d --build dagster-webserver     # also starts postgres and seaweedfs
curl -fsS --retry 60 --retry-delay 2 --retry-all-errors http://127.0.0.1:3100/server_info
```

Ready when `curl` prints the Dagster version. Postgres init has finished by then (the webserver
waits on a TCP healthcheck). The lake bucket is created on first use. The daemon is not started:
`job execute` does not need it, and schedules are therefore not verified here.

Teardown: see Cleanup.

## Doctor

Read-only. Run first whenever anything looks off.

```bash
$VC ps
$VC port dagster-webserver 3000                                      # 127.0.0.1:3100
curl -fsS http://127.0.0.1:3100/server_info
$VC exec -T dagster-webserver dagster job list -m pe_platform.definitions   # both jobs listed
$VC exec -T postgres psql -U postgres -d warehouse -c "select source, count(*) from ops.ingestion_file group by 1"
$VC exec -T dagster-webserver sh -c 'case "$SEC_USER_AGENT" in *@*) echo SEC contact set;; *) echo SEC contact unset;; esac'
git rev-parse --short HEAD && git status --short
```

If `dagster job list` fails, the code does not import: fix that before driving anything.

## Drive

```bash
EV=.claude/verification-evidence/<run-id>; mkdir -p $EV     # pick one id per run, e.g. 20261127-adv
$VC exec -T dagster-webserver pytest -q -p no:cacheprovider tests 2>&1 | tee $EV/pytest.log
$VC exec -T dagster-webserver dagster job execute -m pe_platform.definitions -j form_adv_job > $EV/run1.log 2>&1; echo "exit $?" | tee -a $EV/run1.log
$VC exec -T dagster-webserver python - form_adv < .claude/skills/verify-pe-data-platform/inspect_state.py > $EV/state1.json; echo "exit $?"
```

A Form ADV run downloads all 2026 files (about 100 MB, a few minutes): use a 600000 ms timeout or
run it in the background. Per-feature steps are in the feature map.

## Evidence

Everything goes to `.claude/verification-evidence/<run-id>/` (gitignored, survives cleanup):

- the job log with its exit code (`RUN_SUCCESS`, or the failing step and error)
- `inspect_state.py` output before and after the action, with its exit code
- `pytest.log`, and screenshots for UI journeys
- `git rev-parse HEAD` and `git status --short` in `code.txt`

`inspect_state.py <source>` is the side-effect check: every ops row has its raw object at the
recorded size, and bronze Parquet rows, text types, source version and reject counts match ops.
A green run without a passing inspect is not proof. Do not seed `ops` or call `ingest` functions
directly to fake a state; go through the job. Upstream calls are real: no mocks.

## Cleanup

```bash
$VC down -v        # verification project only; see Safety
$VC ps -a          # empty
ls .claude/verification-evidence/<run-id>
```

Run it after failed attempts too. Never delete the evidence folder. The image
`pe-verify-dagster:local` is kept so the next launch is fast.

## Helpers

- `dc.sh <compose args>`: `docker compose` bound to the verification project.
- `inspect_state.py`: run inside the container, fed on stdin:
  `$VC exec -T dagster-webserver python - <form_adv|form_d> < .claude/skills/verify-pe-data-platform/inspect_state.py`
- `compose.verify.yml`: the override `dc.sh` applies.
