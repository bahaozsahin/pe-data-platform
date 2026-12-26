"""Upstream -> raw zone (immutable archives) -> bronze zone (Parquet, all columns as text)."""
import codecs
import csv
import hashlib
import io
import re
import tempfile
import zipfile
from datetime import datetime
from pathlib import Path

import httpx
import pyarrow as pa

from pe_platform import storage
from pe_platform.sources import RemoteFile, form_d_file, retry_request

# Upstream has a few rows with unescaped quotes, mostly disciplinary free text. They are
# quarantined; the floor stops a handful of them from failing a small table.
MAX_REJECT_RATE = 0.01
REJECT_FLOOR = 20
csv.field_size_limit(100_000_000)
# Every ADV row starts with a seven-digit filing ID. One inside a value means that an
# unclosed quote swallowed the rows after it.
SWALLOWED_ROW = re.compile(r'\n"?\d{7,8}"?,')


class RevisionMismatch(ValueError):
    """The archive no longer has the revision identified during discovery."""


def _validated_modified_at(remote: RemoteFile, headers: httpx.Headers) -> datetime | None:
    if remote.source != "form_d":
        return remote.modified_at
    try:
        actual = form_d_file(remote.name, remote.period, remote.url, headers)
    except ValueError as exc:
        raise RevisionMismatch(f"No usable revision for {remote.name}") from exc
    if (actual.marker_type, actual.marker) != (remote.marker_type, remote.marker):
        raise RevisionMismatch(f"Expected {remote.name} revision {remote.version}, rediscover it")
    return actual.modified_at


@retry_request
def _fetch(
    remote: RemoteFile, headers: dict[str, str], target: Path,
) -> tuple[str, int, datetime | None]:
    digest, size = hashlib.sha256(), 0
    with httpx.stream(
        "GET", remote.url, headers=headers, timeout=120, follow_redirects=True,
    ) as resp:
        resp.raise_for_status()
        modified_at = _validated_modified_at(remote, resp.headers)
        with target.open("wb") as out:
            for chunk in resp.iter_bytes(1 << 20):
                out.write(chunk)
                digest.update(chunk)
                size += len(chunk)
    return digest.hexdigest(), size, modified_at


def pending_downloads(files: list[RemoteFile], known: dict) -> list[RemoteFile]:
    """Check both archived and newly discovered markers before writing any raw object."""
    seen = known.copy()
    pending = []
    for remote in files:
        key = (remote.name, remote.version)
        marker = (remote.marker_type, remote.marker)
        if key not in seen:
            pending.append(remote)
        elif seen[key] != (None, None) and seen[key] != marker:
            raise ValueError(f"Revision marker collision: {remote.name} ({remote.version})")
        seen[key] = marker
    return pending


def download(remote: RemoteFile, headers: dict[str, str], run_id: str) -> None:
    key = f"raw/{remote.source}/period={remote.period}/version={remote.version}/{remote.name}"
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "archive.zip"
        sha, size, modified_at = _fetch(remote, headers, path)
        if remote.size is not None and size != remote.size:
            raise ValueError(f"{remote.name}: expected {remote.size} bytes, received {size}")
        with zipfile.ZipFile(path) as archive:
            if bad := archive.testzip():
                raise ValueError(f"{remote.name}: corrupt member {bad}")
        with storage.warehouse() as conn:
            # Another run might have archived this key during the download.
            conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,))
            existing = conn.execute(
                """SELECT source_marker_type, source_marker, sha256 FROM ops.ingestion_file
                   WHERE source = %s AND file_name = %s AND version = %s""",
                (remote.source, remote.name, remote.version),
            ).fetchone()
            if existing:
                marker = (existing["source_marker_type"], existing["source_marker"])
                if marker != (remote.marker_type, remote.marker) or existing["sha256"] != sha:
                    raise ValueError(f"Conflicting archive for {key}")
                return
            storage.s3().upload_file(str(path), storage.bucket(), key)
            conn.execute(
                """INSERT INTO ops.ingestion_file
                   (source, file_name, version, period, raw_key, sha256, size_bytes,
                    source_url, source_marker_type, source_marker, source_modified_at,
                    download_run_id, downloaded_at)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp())""",
                (remote.source, remote.name, remote.version, remote.period, key, sha, size,
                 remote.url, remote.marker_type, remote.marker, modified_at, run_id),
            )


def adv_table_name(member: str) -> str | None:
    match = re.fullmatch(r"(.+)_\d{8}_\d{8}\.csv", Path(member).name)
    return match[1].lower() if match else None


def form_d_table_name(member: str) -> str | None:
    path = Path(member)
    return path.stem.lower() if path.suffix.lower() == ".tsv" else None


def _decode_bad_bytes(err: UnicodeDecodeError) -> tuple[str, int]:
    bad = err.object[err.start:err.end]
    try:
        return bad.decode("cp1252"), err.end
    except UnicodeDecodeError:
        return bad.decode("latin-1"), err.end  # never fails


codecs.register_error("cp1252_bytes", _decode_bad_bytes)


def decode(data: bytes) -> str:
    """Read UTF-8. Only the bytes that are not UTF-8 are read as cp1252."""
    return data.decode("utf-8-sig", "cp1252_bytes")


def parse_table(data: bytes, delimiter: str) -> tuple[pa.Table, list[list[str]]]:
    quoting = csv.QUOTE_NONE if delimiter == "\t" else csv.QUOTE_MINIMAL
    reader = csv.reader(io.StringIO(decode(data), newline=""), delimiter=delimiter, quoting=quoting)
    header = next(reader, None)
    if not header:
        raise ValueError("Empty file: no header row")
    if len(set(header)) != len(header):
        raise ValueError(f"Duplicate column names: {header}")
    good, rejects = [], []
    line = reader.line_num
    for row in reader:
        if reader.line_num > line + 1 and any(map(SWALLOWED_ROW.search, row)):
            raise ValueError(f"Unclosed quote swallowed rows in lines {line + 1}-{reader.line_num}")
        line = reader.line_num
        if row:
            (good if len(row) == len(header) else rejects).append(row)
    columns = list(zip(*good)) if good else [()] * len(header)
    table = pa.table({name: pa.array(col, pa.string()) for name, col in zip(header, columns)})
    return table, rejects


def too_many_rejects(rejected: int, accepted: int) -> bool:
    rate = rejected / max(rejected + accepted, 1)
    return rate >= 0.5 or (rejected > REJECT_FLOOR and rate > MAX_REJECT_RATE)
