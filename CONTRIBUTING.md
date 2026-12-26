# Contributing

Rules for anyone changing this repo, human or agent. Design rules live in
[docs/architecture.md](docs/architecture.md); this file covers branches, conflicts and pull requests.

## Branches

- `main` always works. Nobody pushes to it directly; every change arrives through a pull request.
- One task, one branch, one pull request. Branches live a day or two, then are deleted on merge.
- Name: `<type>/<short-slug>`, where type is `feat`, `fix`, `docs` or `chore`.
  Example: `feat/pg-bronze-loader`.
- Parallel agents each work in their own git worktree on their own branch, never in a shared checkout:
  `git worktree add ../pe-data-platform-<slug> -b <type>/<slug>`.

## Avoiding merge conflicts

- **Keep branches small.** Aim for under ~400 changed lines; split larger work into several PRs.
- **Rebase often.** `git fetch && git rebase origin/main` before opening a PR and before merging.
- **One open branch per area.** Areas follow the architecture layers:

  | Area | Paths |
  |---|---|
  | Ingestion | `src/pe_platform/`, `tests/` |
  | Transformations | `dbt/` |
  | Infrastructure | `docker/`, `docker-compose.yml`, `scripts/` |
  | Docs | `docs/`, `README.md`, `CONTRIBUTING.md` |

- **Shared files are changed by one open branch at a time:** `docker-compose.yml`,
  `pyproject.toml`, `constraints.txt`, `docker/postgres/init.sh`, `docs/architecture.md`.
  Check open PRs before editing one; if another branch has it, wait for that merge and rebase.
- **Dagster code is split per source or layer** in `src/pe_platform/assets/`. A new source or layer
  is a new module there plus one line in `definitions.py`, which only collects, so parallel
  branches rarely touch the same file.
- If other files keep conflicting, split them the same way.

## Python packages

[`constraints.txt`](constraints.txt) pins every installed package, including indirect ones. The
image and CI install from it, and CI fails if the two differ. After changing a package in
`pyproject.toml`, or to take updates, write the list again and run the tests:

```sh
docker run --rm -v ./:/app -w /app python:3.12.16-slim-trixie sh -c 'pip install -q -e ".[dev]" && pip freeze --exclude-editable > constraints.txt'
```

## Pull requests

- The author (usually an agent) opens the PR, reviews its own diff, fixes what it finds, and
  fills in the template. **Agents never merge.** The owner reviews and merges.
- CI must pass: `ruff check`, `pytest`, the migration checks and the image builds.
- **Squash merge** only, so each PR is one commit on `main`. The PR title becomes the commit
  message: `<type>: <what changed>`.
- Prove it works: paste test output, and a Dagster run result when pipeline behaviour changes.
- A change to a decision, layer contract or naming rule updates `docs/architecture.md` in the same PR.
