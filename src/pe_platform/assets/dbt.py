"""Transformations: Postgres bronze -> staging, with the dbt project in `dbt/`."""
from pathlib import Path

import dagster as dg
from dagster_dbt import (
    DagsterDbtTranslator,
    DagsterDbtTranslatorSettings,
    DbtCliResource,
    DbtProject,
    dbt_assets,
)

# `dbt parse` writes the manifest: the image build does it, and so does CI.
project = DbtProject(Path(__file__).parents[3] / "dbt")
dbt = DbtCliResource(project_dir=project)
translator = DagsterDbtTranslator(
    # Several bronze tables come from one asset per source.
    settings=DagsterDbtTranslatorSettings(enable_duplicate_source_asset_keys=True)
)


@dbt_assets(manifest=project.manifest_path, dagster_dbt_translator=translator)
def dbt_models(context: dg.AssetExecutionContext):
    """Build every model and run its tests. A failed test stops the models that depend on it."""
    yield from dbt.cli(["build"], context=context).stream()


assets = [dbt_models]
job = dg.define_asset_job("dbt_job", dg.AssetSelection.assets(dbt_models))
# Off by default. Runs after both daily ingestion schedules.
schedule = dg.ScheduleDefinition(job=job, cron_schedule="0 7 * * *")
