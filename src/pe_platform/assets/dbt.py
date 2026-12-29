"""Transformations: Postgres bronze -> staging -> marts, with the dbt project in `dbt/`."""
from pathlib import Path

import dagster as dg
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)
from psycopg import sql
from psycopg.rows import tuple_row

from pe_platform import storage

# Between the seven quarters of 2025-Q1 to 2026-Q3, null rates moved by at most 5.6 points
# and row counts by 11%. The SEC usually published within 8 days of the quarter's end.
MAX_NULL_CHANGE = 10  # percentage points
MAX_ROW_CHANGE = 25  # percent
PUBLISHED_WITHIN_DAYS = 30
FORM_D_MODELS = [f"stg_form_d__{name}" for name in ("submissions", "issuers", "offerings")]

# `dbt parse` writes the manifest: the image build does it, and so does CI.
project = DbtProject(Path(__file__).parents[3] / "dbt")
dbt = DbtCliResource(project_dir=project)
translator = DagsterDbtTranslator(
    # Several bronze tables come from one asset per source.
    settings=DagsterDbtTranslatorSettings(enable_duplicate_source_asset_keys=True)
)
# Form ADV is an optional download, so everything built from it runs in dbt_form_adv.py.
FORM_ADV = "source:form_adv+"


@dbt_assets(manifest=project.manifest_path, dagster_dbt_translator=translator, exclude=FORM_ADV)
def dbt_models(context: dg.AssetExecutionContext):
    """Build the Form D models and run their tests. A failed test stops the models behind it."""
    yield from dbt.cli(["build"], context=context).stream()


def period_profile(conn, model: str) -> list[dict]:
    """Rows and the percentage of nulls per column for each source period, oldest first."""
    columns = [r["column_name"] for r in conn.execute(
        """SELECT column_name FROM information_schema.columns
           WHERE table_schema = 'staging' AND table_name = %s ORDER BY ordinal_position""",
        (model,),
    )]
    query = sql.SQL("SELECT source_period, count(*) AS n, {} FROM {} GROUP BY 1 ORDER BY 1").format(
        sql.SQL(", ").join(sql.SQL("count({})").format(sql.Identifier(c)) for c in columns),
        sql.Identifier("staging", model),
    )
    with conn.cursor(row_factory=tuple_row) as cursor:
        return [
            {"period": period, "rows": rows,
             "null_percent": {c: round(100 * (1 - filled / rows), 1)
                              for c, filled in zip(columns, counts)}}
            for period, rows, *counts in cursor.execute(query)
        ]


def unusual(profile: list[dict], expected_period: str) -> list[str]:
    """Compare the last two periods with each other and the newest one with the calendar."""
    if not profile:
        return ["no rows"]
    *_, newest = profile
    found = []
    if newest["period"] < expected_period:
        found.append(f"{expected_period} is late, the newest period is {newest['period']}")
    if len(profile) > 1:
        previous = profile[-2]
        change = 100 * (newest["rows"] / previous["rows"] - 1)
        if abs(change) > MAX_ROW_CHANGE:
            found.append(f"{newest['period']}: rows changed by {change:+.0f}%")
        for column, percent in newest["null_percent"].items():
            before = previous["null_percent"][column]
            if abs(percent - before) > MAX_NULL_CHANGE:
                found.append(f"{newest['period']}: nulls in {column} went from {before}% to {percent}%")
    return found


def source_periods(model: str, months: int, period_format: str, *, yearly=False):
    """Record rows, null rates and the newest period. Unusual values warn, they never block."""
    with storage.warehouse() as conn:
        expected = conn.execute(
            "SELECT to_char(current_date - %s - make_interval(months => %s), %s) AS period",
            (PUBLISHED_WITHIN_DAYS, months, period_format),
        ).fetchone()["period"]
        profile = period_profile(conn, model)
    # A yearly source is compared with the same month of the year before.
    compared = [p for p in profile if not yearly or p["period"][4:] == profile[-1]["period"][4:]]
    found = unusual(compared, expected)
    return dg.AssetCheckResult(
        asset_key=model, check_name="source_periods", passed=not found,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={
            "unusual": found,
            "newest_period": profile[-1]["period"] if profile else "none",
            "rows": {p["period"]: p["rows"] for p in profile},
            "null_percent": {p["period"]: p["null_percent"] for p in compared[-2:]},
        },
    )


@dg.multi_asset_check(specs=[dg.AssetCheckSpec("source_periods", asset=m) for m in FORM_D_MODELS])
def form_d_source_periods():
    """Compare the newest quarter with the one before it."""
    for model in FORM_D_MODELS:
        yield source_periods(model, 3, 'YYYY-"Q"Q')


assets = [dbt_models]
checks = [form_d_source_periods]
job = dg.define_asset_job("dbt_job", dg.AssetSelection.assets(dbt_models))
# Off by default. Runs after both daily ingestion schedules.
schedule = dg.ScheduleDefinition(job=job, cron_schedule="0 7 * * *")
