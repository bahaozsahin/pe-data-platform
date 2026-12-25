"""Shared source steps and manual bronze period selection."""
import re

import dagster as dg

from pe_platform import bronze, ingest, storage
from pe_platform.warehouse.planner import Revision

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
