"""Build one ops.bronze_table record from a parsed archive member, without I/O."""

from collections.abc import Iterable, Mapping, Sequence
from hashlib import sha256
from typing import Literal
from urllib.parse import quote

import pyarrow as pa

CHECKSUM_VERSION = 1
LINEAGE = {"_source_file", "_source_version", "_period"}


def _encode(fields: Sequence[str | None]) -> bytes:
    # Signed byte lengths distinguish null (-1) from an empty string (0).
    buf = bytearray()
    for value in fields:
        if value is None:
            buf.extend(b"\xff" * 8)
        else:
            data = value.encode("utf-8")
            buf.extend(len(data).to_bytes(8, "big", signed=True))
            buf.extend(data)
    return bytes(buf)


def _checksum(kind: str, rows: Iterable[Sequence[str | None]], columns: Sequence[str] = ()) -> str:
    digest = sha256(f"bronze-v{CHECKSUM_VERSION}:{kind}\0".encode("ascii"))
    digest.update(len(columns).to_bytes(8, "big"))
    digest.update(_encode(columns))
    # Sorting fixed-size row hashes keeps duplicate occurrences and ignores row order.
    hashes = sorted(sha256(_encode(row)).digest() for row in rows)
    digest.update(len(hashes).to_bytes(8, "big"))
    for row_hash in hashes:
        digest.update(row_hash)
    return digest.hexdigest()


def _rows(table: pa.Table):
    for batch in table.to_batches(max_chunksize=4096):
        yield from zip(*(col.to_pylist() for col in batch.columns), strict=True)


def rows_sha256(rows: Iterable[Sequence[str | None]], columns: Sequence[str]) -> str:
    """Content checksum of streamed rows. Values and columns must be sorted by column name."""
    return _checksum("content", rows, columns)


def content_sha256(table: pa.Table) -> str:
    """Hash source text by column name, including the schema of header-only tables."""
    names = [name for name in table.column_names if name not in LINEAGE]
    if not names or len(names) != len(set(names)):
        raise ValueError("Expected a nonempty, unique source schema")
    columns = sorted(names)
    source = table.select(columns)
    if any(not pa.types.is_string(t) for t in source.schema.types):
        raise ValueError("Bronze columns must be strings")
    return rows_sha256(_rows(source), columns)


def rejects_sha256(rejects: Sequence[Sequence[str]]) -> str | None:
    """Malformed rows have no reliable column mapping, so preserve field order."""
    return _checksum("rejects", rejects) if rejects else None


def revision_path(source: str, period: str, table_name: str, file_name: str, version: str) -> str:
    """Shared object path for publication and warehouse input validation."""
    return (
        f"{source}/{quote(table_name, safe='')}/period={period}/"
        f"version={quote(version, safe='')}/file={quote(file_name, safe='')}"
    )


def build_manifest(
    record: Mapping[str, str],
    table_name: str,
    member_name: str,
    table: pa.Table,
    rejects: Sequence[Sequence[str]],
    *,
    origin: Literal["live", "reconstructed"],
    run_id: str,
) -> dict:
    """Call before adding lineage columns. Postgres supplies the recording time."""
    if LINEAGE.intersection(table.column_names):
        raise ValueError("Source header conflicts with reserved lineage columns")
    source, period = record["source"], record["period"]
    file_name, version = record["file_name"], record["version"]
    part = revision_path(source, period, table_name, file_name, version)
    return {
        "source": source,
        "file_name": file_name,
        "version": version,
        "table_name": table_name,
        "member_name": member_name,
        "parquet_key": f"bronze/{part}/data.parquet",
        "rejects_key": f"rejects/{part}/rejects.json" if rejects else None,
        "row_count": table.num_rows,
        "rejected_rows": len(rejects),
        "column_names": table.column_names,
        "content_sha256": content_sha256(table),
        "rejects_sha256": rejects_sha256(rejects),
        "checksum_version": CHECKSUM_VERSION,
        "manifest_origin": origin,
        "run_id": run_id,
    }
