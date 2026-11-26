import os

import dagster as dg

from pe_platform import ingest, sources, storage


def _download_new(context, source, files, headers) -> dg.MaterializeResult:
    known = storage.known_versions(source)
    new = [f for f in files if (f.name, f.version) not in known]
    for remote in new:
        context.log.info("Downloading %s (%s)", remote.name, remote.version)
        ingest.download(remote, headers)
    return dg.MaterializeResult(metadata={"available": len(files), "downloaded": len(new)})


def _load_bronze(context, source, table_name, delimiter) -> dg.MaterializeResult:
    rows = rejects = 0
    pending = storage.pending_bronze(source)
    for record in pending:
        loaded, rejected = ingest.to_bronze(record, table_name, delimiter)
        context.log.info("%s: %d rows, %d rejected", record["file_name"], loaded, rejected)
        rows, rejects = rows + loaded, rejects + rejected
    return dg.MaterializeResult(
        metadata={"files": len(pending), "rows": rows, "rejected_rows": rejects}
    )


@dg.asset(group_name="form_adv", kinds={"s3"})
def raw_form_adv(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Every published revision of the monthly Form ADV Part 1 archives."""
    files = sources.discover_adv(int(os.environ["ADV_START_YEAR"]))
    return _download_new(context, "form_adv", files, sources.adv_headers())


@dg.asset(group_name="form_adv", deps=[raw_form_adv], kinds={"parquet"})
def bronze_form_adv(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """One Parquet dataset per ADV table, partitioned by month, all columns as text."""
    return _load_bronze(context, "form_adv", ingest.adv_table_name, ",")


@dg.asset(group_name="form_d", kinds={"s3"})
def raw_form_d(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Every published revision of the quarterly Form D archives."""
    headers = sources.sec_headers()
    files = sources.discover_form_d(int(os.environ["FORM_D_START_YEAR"]))
    return _download_new(context, "form_d", files, headers)


@dg.asset(group_name="form_d", deps=[raw_form_d], kinds={"parquet"})
def bronze_form_d(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """One Parquet dataset per Form D table, partitioned by quarter, all columns as text."""
    return _load_bronze(context, "form_d", ingest.form_d_table_name, "\t")


form_adv_job = dg.define_asset_job("form_adv_job", dg.AssetSelection.groups("form_adv"))
form_d_job = dg.define_asset_job("form_d_job", dg.AssetSelection.groups("form_d"))

defs = dg.Definitions(
    assets=[raw_form_adv, bronze_form_adv, raw_form_d, bronze_form_d],
    jobs=[form_adv_job, form_d_job],
    # Off by default; enable in the UI. Daily checks are cheap: only new revisions download.
    schedules=[
        dg.ScheduleDefinition(job=form_adv_job, cron_schedule="0 6 * * *"),
        dg.ScheduleDefinition(job=form_d_job, cron_schedule="30 6 * * *"),
    ],
)
