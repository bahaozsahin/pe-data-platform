"""Publish an archive's revision-specific objects, then commit its complete inventory."""

import hashlib
import json
import tempfile
import time
import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from pe_platform import ingest, manifest, storage


def _members(archive, table_name):
    members = {}
    for member in archive.infolist():
        name = table_name(member.filename)
        if member.is_dir() or name is None:
            continue
        if name in members:
            raise ValueError(f"Two archive members map to {name}")
        members[name] = member
    if not members:
        raise ValueError("No recognized tables in archive")
    return members


def _write_table(client, bucket, record, name, member, data, delimiter, run_id, out):
    table, rejects = ingest.parse_table(data, delimiter)
    if ingest.too_many_rejects(len(rejects), table.num_rows):
        raise ValueError(
            f"{member}: {len(rejects)} malformed of {table.num_rows + len(rejects)} rows"
        )
    start = time.monotonic()
    entry = manifest.build_manifest(
        record, name, member, table, rejects, origin="live", run_id=run_id
    )
    seconds = time.monotonic() - start
    for col, value in (
        ("_source_file", record["file_name"]),
        ("_source_version", record["version"]),
    ):
        table = table.append_column(col, pa.array([value] * table.num_rows, pa.string()))
    pq.write_table(table, out, compression="zstd")
    client.upload_file(str(out), bucket, entry["parquet_key"])
    if entry["rejects_key"]:
        client.put_object(
            Bucket=bucket, Key=entry["rejects_key"], Body=json.dumps(rejects).encode()
        )
    return entry, out.stat().st_size, seconds


def _write_archive(record, table_name, delimiter, run_id):
    client, bucket = storage.s3(), storage.bucket()
    entries, size, seconds = [], 0, 0.0
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "archive.zip"
        client.download_file(bucket, record["raw_key"], str(path))
        with path.open("rb") as raw:
            digest = hashlib.file_digest(raw, "sha256").hexdigest()
        if path.stat().st_size != record["size_bytes"] or digest != record["sha256"]:
            raise ValueError(f"Raw archive integrity failure: {record['raw_key']}")
        with zipfile.ZipFile(path) as archive:
            members = _members(archive, table_name)
            for name, member in members.items():
                entry, written, elapsed = _write_table(
                    client, bucket, record, name, member.filename, archive.read(member),
                    delimiter, run_id, Path(tmp) / "part.parquet",
                )
                entries.append(entry)
                size += written
                seconds += elapsed
    if {entry["table_name"] for entry in entries} != members.keys():
        raise ValueError("Incomplete archive inventory")
    return entries, size, seconds


def publish(candidate, table_name, delimiter, run_id):
    # A dedicated session holds the lock across I/O without an open transaction.
    # Closing the connection releases it on success, skip or failure.
    with storage.warehouse() as conn:
        conn.autocommit = True
        key = f"bronze:{candidate['source']}:{candidate['period']}"
        conn.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (key,))
        record = conn.execute(
            """SELECT * FROM ops.ingestion_file WHERE source = %s AND file_name = %s
               AND version = %s AND period = %s""",
            (candidate["source"], candidate["file_name"], candidate["version"], candidate["period"]),
        ).fetchone()
        if not record:
            raise ValueError("Archive no longer matches the locked period")
        if record["bronze_at"] is not None:
            return None
        entries, size, seconds = _write_archive(record, table_name, delimiter, run_id)
        storage.publish_bronze(conn, record, entries, run_id)
        return {
            "files": 1,
            "tables": len(entries),
            "parquet_bytes": size,
            "checksum_seconds": seconds,
            "rows": sum(e["row_count"] for e in entries),
            "rejected_rows": sum(e["rejected_rows"] for e in entries),
        }
