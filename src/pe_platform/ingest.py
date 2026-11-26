"""Upstream -> raw zone (immutable archives) -> bronze zone (Parquet, all columns as text)."""
import csv
import hashlib
import io
import json
import re
import tempfile
import zipfile
from collections.abc import Callable
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential

from pe_platform import storage
from pe_platform.sources import RemoteFile

# Upstream has a few rows with unescaped quotes, mostly disciplinary free text. They are
# quarantined; the floor stops a handful of them from failing a small table.
MAX_REJECT_RATE = 0.01
REJECT_FLOOR = 20
csv.field_size_limit(100_000_000)


def _transient(err: BaseException) -> bool:
    if isinstance(err, httpx.HTTPStatusError):
        return err.response.status_code == 429 or err.response.status_code >= 500
    return isinstance(err, httpx.TransportError)


@retry(
    retry=retry_if_exception(_transient),
    stop=stop_after_attempt(4),
    wait=wait_exponential(min=2, max=60),
    reraise=True,
)
def _fetch(url: str, headers: dict[str, str], target: Path) -> tuple[str, int]:
    digest, size = hashlib.sha256(), 0
    with httpx.stream("GET", url, headers=headers, timeout=120, follow_redirects=True) as resp:
        resp.raise_for_status()
        with target.open("wb") as out:
            for chunk in resp.iter_bytes(1 << 20):
                out.write(chunk)
                digest.update(chunk)
                size += len(chunk)
    return digest.hexdigest(), size


def download(remote: RemoteFile, headers: dict[str, str]) -> None:
    key = f"raw/{remote.source}/period={remote.period}/version={remote.version}/{remote.name}"
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "archive.zip"
        sha, size = _fetch(remote.url, headers, path)
        if remote.size is not None and size != remote.size:
            raise ValueError(f"{remote.name}: expected {remote.size} bytes, received {size}")
        with zipfile.ZipFile(path) as archive:
            if bad := archive.testzip():
                raise ValueError(f"{remote.name}: corrupt member {bad}")
        storage.s3().upload_file(str(path), storage.bucket(), key)
    # State is written last, so an interrupted run is simply retried.
    with storage.warehouse() as conn:
        conn.execute(
            """INSERT INTO ops.ingestion_file
               (source, file_name, version, period, raw_key, sha256, size_bytes)
               VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
            (remote.source, remote.name, remote.version, remote.period, key, sha, size),
        )


def adv_table_name(member: str) -> str | None:
    match = re.fullmatch(r"(.+)_\d{8}_\d{8}\.csv", Path(member).name)
    return match[1].lower() if match else None


def form_d_table_name(member: str) -> str | None:
    path = Path(member)
    return path.stem.lower() if path.suffix.lower() == ".tsv" else None


def decode(data: bytes) -> str:
    for encoding in ("utf-8-sig", "cp1252"):
        try:
            return data.decode(encoding)
        except UnicodeDecodeError:
            continue
    return data.decode("latin-1")  # never fails


def parse_table(data: bytes, delimiter: str) -> tuple[pa.Table, list[list[str]]]:
    quoting = csv.QUOTE_NONE if delimiter == "\t" else csv.QUOTE_MINIMAL
    reader = csv.reader(io.StringIO(decode(data), newline=""), delimiter=delimiter, quoting=quoting)
    header = next(reader)
    if len(set(header)) != len(header):
        raise ValueError(f"Duplicate column names: {header}")
    good, rejects = [], []
    for row in reader:
        if row:
            (good if len(row) == len(header) else rejects).append(row)
    columns = list(zip(*good)) if good else [()] * len(header)
    table = pa.table({name: pa.array(col, pa.string()) for name, col in zip(header, columns)})
    return table, rejects


def too_many_rejects(rejected: int, accepted: int) -> bool:
    rate = rejected / max(rejected + accepted, 1)
    return rate >= 0.5 or (rejected > REJECT_FLOOR and rate > MAX_REJECT_RATE)


def to_bronze(
    record: dict, table_name: Callable[[str], str | None], delimiter: str
) -> tuple[int, int]:
    client, total, rejected, written = storage.s3(), 0, 0, set()
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "archive.zip"
        client.download_file(storage.bucket(), record["raw_key"], str(path))
        with zipfile.ZipFile(path) as archive:
            for member in archive.namelist():
                name = table_name(member)
                if name is None:
                    continue
                if name in written:
                    raise ValueError(f"{record['file_name']}: two members map to {name}")
                table, rejects = parse_table(archive.read(member), delimiter)
                if too_many_rejects(len(rejects), table.num_rows):
                    raise ValueError(
                        f"{member}: {len(rejects)} malformed of {table.num_rows + len(rejects)} rows"
                    )
                for col, value in (
                    ("_source_file", record["file_name"]),
                    ("_source_version", record["version"]),
                ):
                    table = table.append_column(col, pa.array([value] * table.num_rows, pa.string()))
                part = f"{record['source']}/{name}/period={record['period']}"
                out = Path(tmp) / "part.parquet"
                pq.write_table(table, out, compression="zstd")
                client.upload_file(str(out), storage.bucket(), f"bronze/{part}/data.parquet")
                reject_key = f"rejects/{part}/rejects.json"
                if rejects:
                    client.put_object(
                        Bucket=storage.bucket(), Key=reject_key, Body=json.dumps(rejects).encode()
                    )
                else:
                    client.delete_object(Bucket=storage.bucket(), Key=reject_key)
                written.add(name)
                total += table.num_rows
                rejected += len(rejects)
    if not written:
        raise ValueError(f"{record['file_name']}: no tables found in the archive")
    with storage.warehouse() as conn:
        conn.execute(
            """UPDATE ops.ingestion_file
               SET bronze_at = now(), bronze_rows = %s, rejected_rows = %s
               WHERE source = %s AND file_name = %s AND version = %s""",
            (total, rejected, record["source"], record["file_name"], record["version"]),
        )
    return total, rejected
