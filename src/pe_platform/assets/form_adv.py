"""Form ADV Part 1 (monthly): upstream -> raw -> bronze -> Postgres."""
import os

import dagster as dg

from pe_platform import sources
from pe_platform.assets import common


@dg.asset(group_name="form_adv", kinds={"s3"})
def raw_form_adv(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Every published revision of the monthly Form ADV Part 1 archives."""
    files = sources.discover_adv(int(os.environ["ADV_START_YEAR"]))
    return common.download_new(context, "form_adv", files, sources.adv_headers())


@dg.asset(group_name="form_adv", deps=[raw_form_adv], kinds={"parquet"})
def bronze_form_adv(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """One Parquet dataset per ADV table, partitioned by month, all columns as text."""
    return common.load_bronze(context, "form_adv")


@dg.asset(group_name="form_adv", deps=[bronze_form_adv], kinds={"postgres"})
def pg_bronze_form_adv(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Postgres bronze tables. Loads only months whose newest revision was never loaded."""
    return common.load_warehouse(context, "form_adv")


assets = [raw_form_adv, bronze_form_adv, pg_bronze_form_adv]
job = dg.define_asset_job("form_adv_job", dg.AssetSelection.groups("form_adv"))
# Off by default; enable in the UI. Daily checks are cheap: only new revisions download.
schedule = dg.ScheduleDefinition(job=job, cron_schedule="0 6 * * *")
