"""Form D (quarterly): upstream -> raw -> bronze -> Postgres."""
import os

import dagster as dg

from pe_platform import sources
from pe_platform.assets import common


@dg.asset(group_name="form_d", kinds={"s3"})
def raw_form_d(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Every published revision of the quarterly Form D archives."""
    headers = sources.sec_headers()
    result = sources.discover_form_d(int(os.environ["FORM_D_START_YEAR"]))
    return common.download_new(context, "form_d", result.files, headers, result.failures)


@dg.asset(group_name="form_d", deps=[raw_form_d], kinds={"parquet"})
def bronze_form_d(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """One Parquet dataset per Form D table, partitioned by quarter, all columns as text."""
    return common.load_bronze(context, "form_d")


@dg.asset(group_name="form_d", deps=[bronze_form_d], kinds={"postgres"})
def pg_bronze_form_d(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Postgres bronze tables. Loads only quarters whose newest revision was never loaded."""
    return common.load_warehouse(context, "form_d")


assets = [raw_form_d, bronze_form_d, pg_bronze_form_d]
job = dg.define_asset_job("form_d_job", dg.AssetSelection.groups("form_d"))
schedule = dg.ScheduleDefinition(job=job, cron_schedule="30 6 * * *")
