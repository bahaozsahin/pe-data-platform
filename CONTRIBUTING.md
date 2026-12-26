# Contributing

Thanks for your interest! Questions, bug reports and fixes are all welcome.

- **Found a bug or have a question?** [Open an issue](https://github.com/bahaozsahin/pe-data-platform/issues).
  Include the error message and the command you ran, but never your `.env` file.
- **Want to change something bigger?** Open an issue first, so we can agree on the direction. The
  [roadmap](docs/roadmap.md) shows what is planned and the [architecture](docs/architecture.md)
  explains how things fit together.

## Make a change

1. Start the project with the [quick start](README.md#try-it).
2. Create a branch from `main`, named `<type>/<short-name>`. Types are `feat`, `fix`, `docs` and
   `chore`, for example `fix/empty-file-error`.
3. The Dagster containers mount `src/` and `tests/`. After changing `dbt/`, dependencies or a
   Dockerfile, run `docker compose --profile bi up -d --build` to rebuild the affected images.
4. Run the checks below and open a pull request.

## Run the checks

```sh
docker compose exec dagster-webserver ruff check src tests
docker compose exec dagster-webserver pytest -q tests
```

The default run skips database tests. Create the separate test database once per
Postgres volume, then run the migration command whenever migrations change.

```sh
docker compose exec postgres createdb -U postgres -O warehouse publication_test
docker compose run --rm -e "DATABASE_URL=postgres://warehouse@postgres/publication_test?sslmode=disable&search_path=ops" migrate
```

Run the database tests against `publication_test`. The dashboard export lives outside
the Dagster image, so mount it read-only for its separate check.

```sh
docker compose exec -e PUBLICATION_TEST_HOST=postgres dagster-webserver pytest -q tests
docker compose run --rm --no-deps -v ./docker/superset/dashboards:/app/docker/superset/dashboards:ro dagster-webserver pytest -q tests/test_dashboards.py
```

[CI](.github/workflows/ci.yml) runs all of this on every pull request, checks the migrations and
builds both images.

## Pull requests

- One topic per pull request, ideally under 400 changed lines.
- Say what you changed, why, and how you know it works.
- If a decision or a table changes, update the [docs](docs/) in the same pull request.
- Pull requests are squashed into one commit on `main`, and the title becomes its message:
  `<type>: <what changed>`.

## Good to know

- **A new source** is a new file in `src/pe_platform/assets/`, plus its name in `definitions.py`.
- **Merged migrations never change.** Correct them with a [new migration](docs/operations.md#warehouse-migrations).
- **Python packages are pinned.** [`constraints.txt`](constraints.txt) lists the exact version of every
  installed package, and CI fails if it differs from what is installed. After changing a package in
  `pyproject.toml`, or to take updates, write the list again and run the tests:

  ```sh
  docker run --rm -v ./:/app -w /app python:3.12.16-slim-trixie sh -c 'pip install -q -e ".[dev]" && pip freeze --exclude-editable > constraints.txt'
  ```
