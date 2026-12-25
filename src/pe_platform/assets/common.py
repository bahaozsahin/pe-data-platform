"""Shared source steps and manual bronze period selection."""
import re

import dagster as dg
import psycopg
from botocore.exceptions import BotoCoreError, ClientError

from pe_platform import bronze, ingest, storage
from pe_platform.warehouse.load_manager import manage_load
from pe_platform.warehouse.planner import PlanningError, Revision
from pe_platform.warehouse.recovery import UnresolvedLoadCommit
from pe_platform.warehouse.retry import Busy

LOAD_ERRORS = (psycopg.Error, BotoCoreError, ClientError, OSError, RuntimeError, ValueError)

BRONZE_FORMATS = {
    "form_adv": (ingest.adv_table_name, ","),
    "form_d": (ingest.form_d_table_name, "\t"),
}


_PERIODS = {"form_adv": r"[0-9]{4}-(0[1-9]|1[0-2])", "form_d": r"[0-9]{4}-Q[1-4]"}


class BronzePeriodConfig(dg.Config):
    source: str
    period: str
    dry_run: bool = True
    file_name: str | None = None
    version: str | None = None

    def target(self) -> Revision | None:
        if self.source not in BRONZE_FORMATS or self.source not in _PERIODS:
            raise dg.Failure(f"Unknown source: {self.source}")
        if not re.fullmatch(_PERIODS[self.source], self.period):
            raise dg.Failure(f"Invalid period for {self.source}: {self.period}")
        if self.file_name is None and self.version is None:
            return None
        if not (self.file_name and self.file_name.strip() and self.version and self.version.strip()):
            raise dg.Failure("Supply both file_name and version for a replay")
        return Revision(self.file_name, self.version)


def download_new(context, source, files, headers) -> dg.MaterializeResult:
    new = ingest.pending_downloads(files, storage.known_versions(source))
    for remote in new:
        context.log.info("Downloading %s (%s)", remote.name, remote.version)
        ingest.download(remote, headers, context.run.run_id)
    return dg.MaterializeResult(metadata={"available": len(files), "downloaded": len(new)})


def load_bronze(context, source) -> dg.MaterializeResult:
    table_name, delimiter = BRONZE_FORMATS[source]
    totals = {
        "files": 0, "tables": 0, "rows": 0, "rejected_rows": 0,
        "parquet_bytes": 0, "checksum_seconds": 0.0, "skipped_revisions": 0,
    }
    for record in storage.pending_bronze(source):
        stats = bronze.publish(record, table_name, delimiter, context.run.run_id)
        if stats is None:
            totals["skipped_revisions"] += 1
            continue
        context.log.info("Published %s (%s): %s", record["file_name"], record["version"], stats)
        for key, value in stats.items():
            totals[key] += value
    return dg.MaterializeResult(metadata=totals)


def load_error(exc: Exception) -> str:
    """Driver and storage exceptions may include credentials or source values."""
    detail = type(exc).__name__
    if isinstance(exc, UnresolvedLoadCommit):
        detail += f" (verify load {exc.load_id} before retrying)"
    elif isinstance(exc, (PlanningError, Busy)):
        detail += f" ({exc})"  # Our own messages, metadata only.
    return detail


def load_warehouse(context, source) -> dg.MaterializeResult:
    """Load each period whose newest publication was never loaded. One failure stops no other."""
    totals = dict.fromkeys((
        "verified_rows", "rows_copied", "rows_deleted", "tables_verified", "tables_replaced",
        "tables_reused", "files_downloaded", "elapsed_ms",
    ), 0)
    load_ids, failures = {}, {}
    for period in storage.pending_warehouse(source):
        try:
            result = manage_load(source, period, context.run.run_id)
        except LOAD_ERRORS as exc:
            failures[period] = load_error(exc)
            context.log.error("Failed %s/%s: %s", source, period, failures[period])
            continue
        if result.load_id is None:
            continue  # Another run loaded this period first.
        stats = {key: getattr(result, key) for key in totals}
        context.log.info("Loaded %s/%s (%s): %s", source, period, result.revision.version, stats)
        load_ids[period] = result.load_id
        for key, value in stats.items():
            totals[key] += value
    metadata = {**totals, "periods_loaded": len(load_ids), "load_ids": load_ids}
    if failures:
        raise dg.Failure(f"Failed {source} periods: {failures}", metadata=metadata)
    return dg.MaterializeResult(metadata=metadata)
