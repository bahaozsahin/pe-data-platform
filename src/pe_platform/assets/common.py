"""Shared source steps and manual bronze period selection."""
import re

import dagster as dg
import psycopg
from botocore.exceptions import BotoCoreError, ClientError

from pe_platform import bronze, ingest, storage
from pe_platform.sources import DiscoveryFailure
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


def download_new(
    context, source, files, headers, discovery_failures: tuple[DiscoveryFailure, ...] = (),
) -> dg.MaterializeResult:
    """One failed file stops no other. The job's last step reports it and fails the run."""
    new = ingest.pending_downloads(files, storage.known_versions(source))
    failed = {}
    for failure in discovery_failures:
        key = f"{failure.file_name} ({failure.period} discovery)"
        context.log.error("Lookup failed: %s: %s", key, failure.reason)
        failed[key] = failure.reason
    downloaded = 0
    for remote in new:
        context.log.info("Downloading %s (%s)", remote.name, remote.version)
        try:
            ingest.download(remote, headers, context.run.run_id)
            downloaded += 1
        except Exception as exc:
            context.log.exception("Download failed: %s (%s)", remote.name, remote.version)
            failed[f"{remote.name} ({remote.version})"] = type(exc).__name__
    return dg.MaterializeResult(metadata={
        "discovered": len(files) + len(discovery_failures), "available": len(files),
        "discovery_failed": len(discovery_failures), "already_archived": len(files) - len(new),
        "downloaded": downloaded, "download_failed": len(new) - downloaded, "failed": failed,
    })


def load_bronze(context, source) -> dg.MaterializeResult:
    """One failed archive stops no other. The job's last step reports it and fails the run."""
    table_name, delimiter = BRONZE_FORMATS[source]
    totals = {
        "files": 0, "tables": 0, "rows": 0, "rejected_rows": 0,
        "parquet_bytes": 0, "checksum_seconds": 0.0, "skipped_revisions": 0,
    }
    failures = []
    for record in storage.pending_bronze(source):
        try:
            stats = bronze.publish(record, table_name, delimiter, context.run.run_id)
        except Exception as exc:
            context.log.exception("Failed %s (%s)", record["file_name"], record["version"])
            failures.append((record, type(exc).__name__))
            continue
        if stats is None:
            totals["skipped_revisions"] += 1
            continue
        context.log.info("Published %s (%s): %s", record["file_name"], record["version"], stats)
        for key, value in stats.items():
            totals[key] += value
    # A broken version no longer matters once a newer one of its period is published.
    failed = {f"{record['file_name']} ({record['version']})": error
              for record, error in failures if not storage.superseded(record)}
    return dg.MaterializeResult(metadata={**totals, "failed": failed})


def load_error(exc: Exception) -> str:
    """Driver and storage exceptions may include credentials or source values."""
    detail = type(exc).__name__
    if isinstance(exc, UnresolvedLoadCommit):
        detail += f" (verify load {exc.load_id} before retrying)"
    elif isinstance(exc, (PlanningError, Busy)):
        detail += f" ({exc})"  # Our own messages, metadata only.
    return detail


def _failed_files(context) -> dict[str, str]:
    """Files that the download and bronze steps could not process.

    A run re-executed from its failure skips those steps, so read them from the run it repeats.
    """
    failed, done, run = {}, set(), context.run
    while run:
        results = [e.asset_materialization for e in context.instance.all_logs(
            run.run_id, of_type=dg.DagsterEventType.ASSET_MATERIALIZATION)]
        for result in results:
            value = result.metadata.get("failed")
            if value and result.asset_key not in done:
                failed.update(value.value)
        done.update(result.asset_key for result in results)
        run = run.parent_run_id and context.instance.get_run_by_id(run.parent_run_id)
    return failed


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
    problems = []
    if failures:
        problems.append(f"Failed {source} periods: {failures}")
    if files := _failed_files(context):
        problems.append(f"Failed {source} files: {files}. See the logs of the earlier steps")
    if problems:
        raise dg.Failure(". ".join(problems), metadata=metadata)
    return dg.MaterializeResult(metadata=metadata)
