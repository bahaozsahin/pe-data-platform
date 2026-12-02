"""Check ops state against the lake for one source. Prints JSON; exits 1 on any broken invariant.

Usage: dc.sh exec -T dagster-webserver python - <source> < inspect_state.py
"""
import io
import json
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from pe_platform import storage

source = sys.argv[1]
with storage.warehouse() as conn:
    rows = conn.execute(
        "SELECT * FROM ops.ingestion_file WHERE source = %s ORDER BY file_name, downloaded_at",
        (source,),
    ).fetchall()
if not rows:
    sys.exit(f"FAIL: no ops.ingestion_file rows for {source}")

client, bucket = storage.s3(), storage.bucket()


def listing(prefix):
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return {o["Key"]: o["Size"] for page in pages for o in page.get("Contents", [])}


def read(key):
    return client.get_object(Bucket=bucket, Key=key)["Body"].read()


raw = listing(f"raw/{source}/")
bronze = listing(f"bronze/{source}/")
rejects = listing(f"rejects/{source}/")
failures = [
    f"raw object missing or wrong size: {r['raw_key']}"
    for r in rows
    if raw.get(r["raw_key"]) != r["size_bytes"]
]

latest = {r["file_name"]: r for r in rows}  # ordered by downloaded_at, so the last one wins
for r in latest.values():
    name, suffix = r["file_name"], f"/period={r['period']}/"
    if r["bronze_at"] is None:
        failures.append(f"{name}: not in bronze")
        continue
    loaded = 0
    for key in (k for k in bronze if suffix in k):
        parquet = pq.ParquetFile(io.BytesIO(read(key)))
        schema = parquet.schema_arrow
        if any(t != pa.string() for t in schema.types):
            failures.append(f"{key}: non-text column")
        if not {"_source_file", "_source_version"} <= set(schema.names):
            failures.append(f"{key}: lineage columns missing")
        elif parquet.metadata.num_rows:
            versions = parquet.read(["_source_version"]).column(0).unique().to_pylist()
            if versions != [r["version"]]:
                failures.append(f"{key}: holds versions {versions}, expected {r['version']}")
        loaded += parquet.metadata.num_rows
    rejected = sum(len(json.loads(read(k))) for k in rejects if suffix in k)
    if loaded != r["bronze_rows"]:
        failures.append(f"{name}: {loaded} Parquet rows, ops says {r['bronze_rows']}")
    if rejected != r["rejected_rows"]:
        failures.append(f"{name}: {rejected} rejected rows in lake, ops says {r['rejected_rows']}")

print(
    json.dumps(
        {
            "source": source,
            "ops_rows": len(rows),
            "files": len(latest),
            "raw_objects": len(raw),
            "bronze_objects": len(bronze),
            "reject_objects": len(rejects),
            "bronze_rows": sum(r["bronze_rows"] or 0 for r in latest.values()),
            "rejected_rows": sum(r["rejected_rows"] or 0 for r in latest.values()),
            "last_downloaded_at": str(max(r["downloaded_at"] for r in rows)),
            "last_bronze_at": str(max((r["bronze_at"] for r in rows if r["bronze_at"]), default=None)),
            "failures": failures,
        },
        indent=2,
    )
)
sys.exit(1 if failures else 0)
