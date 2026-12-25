"""Publish one synthetic revision to an isolated benchmark project."""
import argparse
import csv
import hashlib
import io
import json
import os
import re
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

import pyarrow.parquet as pq
from datasets import generate

from pe_platform import storage
from pe_platform.warehouse.load_manager import _lock


def _digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _validate(dataset, root):
    # Regenerate from scalar parameters. Never use paths or SQL identities from the input.
    index = json.loads((dataset / "dataset.json").read_bytes())
    sizes = [value for _, value in sorted(index["counts"].items(), key=lambda p: int(p[0].split("_")[-1]))]
    clean = generate(root, sizes=sizes, scenario=index["scenario"], seed=index["seed"])
    if clean != index:
        raise ValueError("Unexpected benchmark index")
    for path in root.rglob("*"):
        if path.is_file() and _digest(path) != _digest(dataset / path.relative_to(root)):
            raise ValueError(f"Fixture mismatch: {path.relative_to(root)}")
    return clean["revisions"]


def _archive(root, revision):
    key = "raw/{source}/period={period}/version={version}/{file_name}".format(**revision)
    path = root / key
    path.parent.mkdir(parents=True)
    with ZipFile(path, "w") as archive:
        for entry in revision["tables"].values():
            info = ZipInfo(entry["member_name"])  # Fixed timestamp, deterministic member order.
            info.compress_type = ZIP_DEFLATED
            info.create_system = 3
            with archive.open(info, "w") as member, io.TextIOWrapper(
                member, encoding="utf-8", newline=""
            ) as stream:
                writer = csv.writer(stream, quoting=csv.QUOTE_NOTNULL)
                writer.writerow(entry["column_names"])
                with pq.ParquetFile(root / entry["parquet_key"]) as file:
                    for batch in file.iter_batches(columns=entry["column_names"]):
                        writer.writerows(zip(*(col.to_pylist() for col in batch.columns), strict=True))
                if entry["rejects_key"]:
                    writer.writerows(json.loads((root / entry["rejects_key"]).read_bytes()))
    return {"raw_key": key, "sha256": _digest(path), "size_bytes": path.stat().st_size}


def _guard(conn, target):
    if (not re.fullmatch(r"pe-verify-bench-[a-z0-9][a-z0-9-]{0,44}", target)
            or storage.bucket() != target
            or os.environ.get("S3_ENDPOINT") != "http://seaweedfs:8333"
            or conn.execute("SHOW cluster_name").fetchone()["cluster_name"] != target):
        raise ValueError("Expected a matching isolated benchmark project")
    if not conn.execute("SELECT pg_try_advisory_lock(783312, 1) AS ok").fetchone()["ok"]:
        raise BlockingIOError("Another benchmark publisher is active")


def _keys(revision):
    yield revision["raw_key"]
    for entry in revision["tables"].values():
        yield entry["parquet_key"]
        if entry["rejects_key"]:
            yield entry["rejects_key"]


def _check_state(conn, client, bucket, root, revisions):
    rows = conn.execute("""
        SELECT source, period, file_name, version, raw_key, sha256, size_bytes,
               bronze_table_count, bronze_rows, rejected_rows
        FROM ops.ingestion_file ORDER BY downloaded_at, file_name, version
    """).fetchall()
    existing = revisions[:len(rows)]
    if len(rows) > len(revisions) or any(
        row != {k: rev[k] for k in row} for row, rev in zip(rows, existing)
    ):
        raise ValueError("Unrelated or incomplete archive history")
    manifests = conn.execute("SELECT * FROM ops.bronze_table").fetchall()
    expected = {t["parquet_key"]: t for rev in existing for t in rev["tables"].values()}
    if len(manifests) != len(expected) or any(
        r["parquet_key"] not in expected or
        {k: r[k] for k in expected[r["parquet_key"]]} != expected[r["parquet_key"]]
        for r in manifests
    ):
        raise ValueError("Conflicting benchmark manifests")
    names = {rev["source"] + "__" + name for rev in existing for name in rev["tables"]}
    tables = conn.execute("SELECT tablename FROM pg_tables WHERE schemaname='bronze'")
    if any(row["tablename"] not in names for row in tables):
        raise ValueError("Unrelated bronze tables")
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket)
    actual = {item["Key"] for page in pages for item in page.get("Contents", [])}
    if actual != {key for rev in existing for key in _keys(rev)}:
        raise ValueError("Unexpected benchmark objects")
    for key in actual:
        with closing(client.get_object(Bucket=bucket, Key=key)["Body"]) as stream:
            digest = hashlib.sha256()
            for block in stream.iter_chunks(chunk_size=1 << 20):
                digest.update(block)
            if digest.hexdigest() != _digest(root / key):
                raise ValueError(f"Corrupt published object: {key}")
    return len(rows)


def _publish(conn, client, bucket, root, rev):
    for key in _keys(rev):
        client.upload_file(str(root / key), bucket, key)
    with conn.transaction():
        conn.execute("""
            INSERT INTO ops.ingestion_file
                (source, file_name, version, period, raw_key, sha256, size_bytes,
                 downloaded_at, download_run_id)
            VALUES (%(source)s, %(file_name)s, %(version)s, %(period)s, %(raw_key)s,
                    %(sha256)s, %(size_bytes)s, clock_timestamp(), 'synthetic')
        """, rev)
        storage.publish_bronze(conn, {**rev, "bronze_at": None}, list(rev["tables"].values()),
                               "synthetic")


@dataclass
class Destination:
    conn: object
    client: object
    target: str
    root: Path
    index: dict
    count: int
    prepared: float
    read_only: bool = False

    def register(self, label):
        if self.read_only:
            raise ValueError("Cannot publish during verification")
        revisions = self.index["revisions"]
        number = list(revisions).index(label)
        if self.count < number:
            raise ValueError("Publish revision A first")
        if self.count > number:
            return False
        _publish(self.conn, self.client, self.target, self.root, revisions[label])
        self.count += 1
        return True


@contextmanager
def destination(dataset, target, *, read_only=False):
    """Hold the fixture lock through all publications and baseline load steps."""
    with TemporaryDirectory() as tmp:
        root = Path(tmp) / "validated"
        indexed = _validate(Path(dataset), root)
        revisions = list(indexed.values())
        for rev in revisions:
            rev.update(_archive(root, rev))
        prepared = monotonic()
        with storage.warehouse() as conn:
            conn.autocommit = True
            if read_only:
                conn.execute("SET default_transaction_read_only = on")
            _guard(conn, target)
            if read_only:
                _lock(conn, indexed["A"]["source"], indexed["A"]["period"])
            with closing(storage.s3_client()) as probe:
                buckets = {b["Name"] for b in probe.list_buckets()["Buckets"]}
                if buckets - {target} or (read_only and target not in buckets):
                    raise ValueError("Unrelated lake buckets")
            with closing(storage.s3_client() if read_only else storage.s3()) as client:
                count = _check_state(conn, client, target, root, revisions)
                index = json.loads((root / "dataset.json").read_bytes())
                index["revisions"] = indexed
                yield Destination(conn, client, target, root, index, count, prepared, read_only)


def publish(dataset, target, revision):
    start = monotonic()
    with destination(dataset, target) as dest:
        selected = dest.index["revisions"][revision]
        prepared = dest.prepared
        fresh = dest.register(revision)
    return {
        "status": "published" if fresh else "noop", "source": selected["source"],
        "version": selected["version"], "raw_bytes": selected["size_bytes"],
        "sha256": selected["sha256"], "rows": selected["bronze_rows"],
        "prepare_ms": round(1000 * (prepared - start)),
        "publish_ms": round(1000 * (monotonic() - prepared)),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--revision", choices=("A", "B"), required=True)
    print(json.dumps(publish(**vars(parser.parse_args()))))
