"""Steps shared by every file-based source (raw download, bronze load)."""
import dagster as dg

from pe_platform import bronze, ingest, storage

BRONZE_FORMATS = {
    "form_adv": (ingest.adv_table_name, ","),
    "form_d": (ingest.form_d_table_name, "\t"),
}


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
