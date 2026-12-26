"""Compare a published revision with the one before it, row by row. Print JSON. Read-only."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from pe_platform import manifest, storage
from pe_platform.warehouse.planner import PlanningError

# Only tables whose key was checked on real data.
KEYS = {
    "form_d": {
        "formdsubmission": ("ACCESSIONNUMBER",),
        "issuers": ("ACCESSIONNUMBER", "ISSUER_SEQ_KEY"),
        "offering": ("ACCESSIONNUMBER",),
    }
}


def _rows(entry: dict, keys: tuple) -> dict[tuple, dict]:
    with TemporaryDirectory(prefix="compare-") as directory:
        path = Path(directory) / "data.parquet"
        storage.s3_client().download_file(storage.bucket(), entry["parquet_key"], str(path))
        try:
            table = pq.read_table(path, partitioning=None)
        except pa.ArrowException as exc:
            raise PlanningError(f"Unreadable file {entry['parquet_key']}") from exc
    if manifest.content_sha256(table) != entry["content_sha256"]:
        raise PlanningError(f"Checksum mismatch in {entry['parquet_key']}")
    rows = {tuple(row[k] for k in keys): row
            for row in table.select(entry["column_names"]).to_pylist()}
    if len(rows) != table.num_rows:
        raise PlanningError(f"{', '.join(keys)} is not unique in {entry['parquet_key']}")
    return rows


def _compare(old: dict, new: dict, keys: tuple) -> dict:
    before, after = _rows(old, keys), _rows(new, keys)
    columns = [c for c in new["column_names"] if c in old["column_names"]]
    changed = []
    for key in sorted(before.keys() & after.keys()):
        a, b = before[key], after[key]
        fields = {c: {"old": a[c], "new": b[c]} for c in columns if a[c] != b[c]}
        if fields:
            changed.append({"key": dict(zip(keys, key)), "fields": fields})
    return {
        "added_columns": sorted(set(new["column_names"]) - set(columns)),
        "removed_columns": sorted(set(old["column_names"]) - set(columns)),
        "inserted": [dict(zip(keys, k)) for k in sorted(after.keys() - before.keys())],
        "deleted": [dict(zip(keys, k)) for k in sorted(before.keys() - after.keys())],
        "changed": changed,
    }


def compare_period(source: str, period: str, version: str | None = None) -> dict:
    """Explain one revision, the newest by default, using both archived Parquet copies."""
    with storage.warehouse() as conn:
        tables = conn.execute("""
            SELECT *, to_jsonb(previous_manifest) AS old, to_jsonb(current_manifest) AS new
            FROM ops.revision_table_changes
            WHERE source = %(source)s AND period = %(period)s
              AND CASE WHEN %(version)s::text IS NULL THEN is_latest_download
                       ELSE version = %(version)s END
            ORDER BY table_name
        """, {"source": source, "period": period, "version": version}).fetchall()
    if not tables:
        raise PlanningError(f"No such revision of {source}/{period}")
    first = tables[0]
    if first["change_type"] == "initial":
        raise PlanningError(f"{source}/{period} has no earlier revision to compare with")
    if first["change_type"] == "unavailable":
        raise PlanningError(f"Both revisions of {source}/{period} must be published first")
    compared, skipped = {}, {}
    for table in tables:
        name, change = table["table_name"], table["change_type"]
        keys = KEYS.get(source, {}).get(name)
        if change == "unchanged":
            continue
        if keys is None or change in ("added", "removed"):
            skipped[name] = change
        else:
            compared[name] = _compare(table["old"], table["new"], keys)
    return {
        "source": source, "period": period,
        "previous": {"file_name": first["previous_file_name"],
                     "version": first["previous_version"],
                     "observed_at": first["previous_downloaded_at"].isoformat()},
        "current": {"file_name": first["file_name"], "version": first["version"],
                    "observed_at": first["downloaded_at"].isoformat()},
        "summary": {name: {k: len(result[k]) for k in ("inserted", "deleted", "changed")}
                    for name, result in compared.items()},
        "not_compared": skipped,
        "tables": compared,
    }


def main():
    parser = argparse.ArgumentParser(prog="python -m pe_platform.warehouse.compare",
                                     description=__doc__)
    parser.add_argument("source")
    parser.add_argument("period")
    parser.add_argument("--version", help="revision to explain, the newest by default")
    args = parser.parse_args()
    try:
        report = compare_period(args.source, args.period, args.version)
    except PlanningError as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
