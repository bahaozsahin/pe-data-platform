"""Publish an archive's revision-specific objects, then commit its complete inventory."""

import hashlib
import io
import json
import tempfile
import time
import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import ClientError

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


def _redecode(text):
    """v1.0 read a whole file as cp1252 if one byte was not UTF-8. Get the bytes back and reread."""
    if text is None or text.isascii():
        return text
    try:
        return ingest.decode(text.encode("cp1252"))
    except UnicodeEncodeError:
        return ingest.decode(text.encode("latin-1", "replace"))


def _same_content(old, sha256):
    if manifest.content_sha256(old) == sha256:
        return True
    columns = [pa.array(map(_redecode, col.to_pylist()), pa.string()) for col in old.columns]
    return manifest.content_sha256(pa.table(columns, names=old.column_names)) == sha256


def _check_legacy(client, bucket, record, entry):
    """A period-only key can belong to a different delivery or have no rows to identify it."""
    part = f"{record['source']}/{entry['table_name']}/period={record['period']}"
    key = f"bronze/{part}/data.parquet"
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"]
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "NoSuchKey":
            return "missing"
        raise
    with body:
        old = pq.ParquetFile(io.BytesIO(body.read())).read()
    if not old.num_rows:
        return "empty"
    lineage = []
    for col in ("_source_file", "_source_version"):
        if col not in old.column_names:
            return "unknown lineage"
        values = old[col].unique().to_pylist()
        if len(values) != 1 or values[0] is None:
            raise ValueError(f"Inconsistent legacy lineage: {key}")
        lineage.append(values[0])
    if lineage != [record["file_name"], record["version"]]:
        return "other revision"
    if (old.column_names != entry["column_names"] + ["_source_file", "_source_version"]
            or old.num_rows != entry["row_count"]
            or not _same_content(old, entry["content_sha256"])):
        raise ValueError(f"Legacy schema or accepted content differs: {key}")
    return None


def _write_table(client, bucket, record, name, member, data, delimiter, run_id, out, origin):
    table, rejects = ingest.parse_table(data, delimiter)
    if ingest.too_many_rejects(len(rejects), table.num_rows):
        raise ValueError(
            f"{member}: {len(rejects)} malformed of {table.num_rows + len(rejects)} rows"
        )
    start = time.monotonic()
    entry = manifest.build_manifest(
        record, name, member, table, rejects, origin=origin, run_id=run_id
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


def _write_archive(record, table_name, delimiter, run_id, *, backfill=False):
    client, bucket = storage.s3(), storage.bucket()
    entries, size, seconds = [], 0, 0.0
    unverified = {}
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
                    "reconstructed" if backfill else "live",
                )
                if backfill and (reason := _check_legacy(client, bucket, record, entry)):
                    unverified[name] = reason
                entries.append(entry)
                size += written
                seconds += elapsed
    if {entry["table_name"] for entry in entries} != members.keys():
        raise ValueError("Incomplete archive inventory")
    return entries, size, seconds, unverified


def publish(candidate, table_name, delimiter, run_id, *, backfill=False):
    # A dedicated session holds the lock across I/O without an open transaction.
    # Closing the connection releases it on success, skip or failure.
    with storage.warehouse() as conn:
        conn.autocommit = True
        key = f"bronze:{candidate['source']}:{candidate['period']}"
        if backfill:
            locked = conn.execute(
                "SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS acquired", (key,)
            ).fetchone()
            if not locked["acquired"]:
                raise BlockingIOError(f"Busy period, retry later: {key}")
        else:
            conn.execute("SELECT pg_advisory_lock(hashtextextended(%s, 0))", (key,))
        record = conn.execute(
            """SELECT * FROM ops.ingestion_file WHERE source = %s AND file_name = %s
               AND version = %s AND period = %s""",
            (candidate["source"], candidate["file_name"], candidate["version"], candidate["period"]),
        ).fetchone()
        if not record:
            raise ValueError("Archive no longer matches the locked period")
        if record["bronze_table_count"] is not None:
            return None
        if (record["bronze_at"] is not None) != backfill:
            return None
        entries, size, seconds, unverified = _write_archive(
            record, table_name, delimiter, run_id, backfill=backfill
        )
        storage.publish_bronze(conn, record, entries, run_id)
        return {
            **({"legacy_unverified": unverified} if backfill else {}),
            "files": 1,
            "tables": len(entries),
            "parquet_bytes": size,
            "checksum_seconds": seconds,
            "rows": sum(e["row_count"] for e in entries),
            "rejected_rows": sum(e["rejected_rows"] for e in entries),
        }
