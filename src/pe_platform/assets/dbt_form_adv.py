"""Adviser and fund models. Separate from dbt.py because Form ADV is an optional download."""
import dagster as dg
from dagster_dbt import dbt_assets

from pe_platform.assets.dbt import FORM_ADV, dbt, project, translator


@dbt_assets(manifest=project.manifest_path, dagster_dbt_translator=translator, select=FORM_ADV)
def dbt_form_adv_models(context: dg.AssetExecutionContext):
    """Build the adviser and fund models and run their tests."""
    yield from dbt.cli(["build"], context=context).stream()


assets = [dbt_form_adv_models]
job = dg.define_asset_job("dbt_form_adv_job", dg.AssetSelection.assets(dbt_form_adv_models))
# Off by default. Runs after both daily ingestion schedules.
schedule = dg.ScheduleDefinition(job=job, cron_schedule="15 7 * * *")
