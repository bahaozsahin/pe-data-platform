"""Adviser and fund models. Separate from dbt.py because Form ADV is an optional download."""
import dagster as dg
from dagster_dbt import dbt_assets

from pe_platform.assets.dbt import FORM_ADV, dbt, project, source_periods, translator


@dbt_assets(manifest=project.manifest_path, dagster_dbt_translator=translator, select=FORM_ADV)
def dbt_form_adv_models(context: dg.AssetExecutionContext):
    """Build the adviser and fund models and run their tests."""
    yield from dbt.cli(["build"], context=context).stream()


# Most advisers file in March, so months of one year differ too much to compare. Against the same
# month a year before, filings moved by at most 19% and null rates by 2.7 points in 2026.
# Fund rows are not checked: one filing can list 22,000 funds, so their count jumps in normal months.
@dg.asset_check(asset="stg_form_adv__filings", name="source_periods")
def form_adv_source_periods():
    """Compare the newest month with the same month of the year before."""
    return source_periods("stg_form_adv__filings", 1, "YYYY-MM", yearly=True)


assets = [dbt_form_adv_models]
checks = [form_adv_source_periods]
job = dg.define_asset_job("dbt_form_adv_job", dg.AssetSelection.assets(dbt_form_adv_models))
# Off by default. Runs after both daily ingestion schedules.
schedule = dg.ScheduleDefinition(job=job, cron_schedule="15 7 * * *")
