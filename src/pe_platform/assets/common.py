"""Steps shared by every file-based source (raw download, bronze load)."""
import dagster as dg

from pe_platform import ingest, storage


def download_new(context, source, files, headers) -> dg.MaterializeResult:
    new = ingest.pending_downloads(files, storage.known_versions(source))
    for remote in new:
        context.log.info("Downloading %s (%s)", remote.name, remote.version)
        ingest.download(remote, headers, context.run.run_id)
    return dg.MaterializeResult(metadata={"available": len(files), "downloaded": len(new)})


def load_bronze(context, source, table_name, delimiter) -> dg.MaterializeResult:
    rows = rejects = 0
    pending = storage.pending_bronze(source)
    for record in pending:
        loaded, rejected = ingest.to_bronze(record, table_name, delimiter, context.run.run_id)
        context.log.info("%s: %d rows, %d rejected", record["file_name"], loaded, rejected)
        rows, rejects = rows + loaded, rejects + rejected
    return dg.MaterializeResult(
        metadata={"files": len(pending), "rows": rows, "rejected_rows": rejects}
    )
