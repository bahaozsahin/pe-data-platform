"""Manual reconstruction from the local archive. No discovery or schedules."""
from itertools import groupby
from operator import itemgetter

import dagster as dg

from pe_platform import bronze, storage
from pe_platform.assets.common import BRONZE_FORMATS

assets = []


class BackfillConfig(dg.Config):
    source: str | None = None
    period: str | None = None
    dry_run: bool = True


@dg.op
def backfill_manifests(context: dg.OpExecutionContext, config: BackfillConfig):
    if config.source is not None and config.source not in BRONZE_FORMATS:
        raise dg.Failure(f"Unknown source: {config.source}")
    failed = []
    published = 0
    for source, parser in BRONZE_FORMATS.items():
        if config.source is not None and source != config.source:
            continue
        candidates = storage.pending_bronze(source, backfill=True, period=config.period)
        context.log.info(
            "%s: %d eligible archives, %d raw bytes, dry_run=%s",
            source, len(candidates), sum(r["size_bytes"] for r in candidates), config.dry_run,
        )
        for period, revisions in groupby(candidates, itemgetter("period")):
            for record in revisions:
                identity = (source, period, record["file_name"], record["version"])
                if config.dry_run:
                    context.log.info("Would reconstruct %s", identity)
                    continue
                try:
                    stats = bronze.publish(record, *parser, context.run.run_id, backfill=True)
                except Exception:
                    context.log.exception("Stopped period at %s", identity)
                    failed.append((source, period))
                    break  # Never expose an older revision after the newer one failed.
                if stats is not None:
                    published += 1
                    context.log.info("Reconstructed %s: %s", identity, stats)
    context.log.info("Reconstructed %d archives", published)
    if failed:
        raise dg.Failure(f"Incomplete periods: {failed}. Check the errors and rerun.")


@dg.job(name="bronze_manifest_backfill_job")
def job():
    backfill_manifests()
