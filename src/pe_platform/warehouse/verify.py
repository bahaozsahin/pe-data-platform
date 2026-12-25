"""Recompute one loaded period's checksums from PostgreSQL and print a JSON report. Read-only."""
import argparse
import json
from collections.abc import Iterator
from time import monotonic

from psycopg import sql
from psycopg.rows import tuple_row

from pe_platform import manifest, storage
from pe_platform.warehouse.catalog import inspect_catalog
from pe_platform.warehouse.ddl import LINEAGE_ORDER
from pe_platform.warehouse.planner import PlanningError


def _table(conn, period: str, table: str, entry: dict, physical: dict) -> Iterator[tuple]:
    """Yield (issue, expected, actual). Report counts and digests, never source values."""
    columns = sorted(entry["column_names"])
    wrong = [c for c in columns if physical.get(c) != "text"]
    if wrong:
        yield "columns", "text", {c: physical.get(c) for c in wrong}
        return
    if entry["checksum_version"] != manifest.CHECKSUM_VERSION:
        yield "checksum_version", manifest.CHECKSUM_VERSION, entry["checksum_version"]
        return
    # Columns from other revisions stay outside this checksum and must be null.
    retained = physical.keys() - set(columns) - set(LINEAGE_ORDER)
    retained_values = sql.SQL(" OR ").join(
        [sql.SQL("false"), *(sql.SQL("{} IS NOT NULL").format(sql.Identifier(c))
                             for c in sorted(retained))]
    )
    # Literals, not parameters: psycopg would read a % in a column name as a placeholder.
    query = sql.SQL("""
        SELECT _source_file IS DISTINCT FROM {} OR _source_version IS DISTINCT FROM {}, {}, {}
        FROM {} WHERE _period = {}
    """).format(sql.Literal(entry["physical_file"]), sql.Literal(entry["physical_version"]),
                retained_values, sql.SQL(", ").join(map(sql.Identifier, columns)),
                sql.Identifier("bronze", table), sql.Literal(period))
    count = lineage = extra = 0

    def rows(cursor):
        nonlocal count, lineage, extra
        for bad_lineage, bad_extra, *values in cursor:
            count += 1
            lineage += bad_lineage
            extra += bad_extra
            yield values

    with conn.cursor(name="verify", row_factory=tuple_row) as cursor:
        cursor.itersize = 4096
        cursor.execute(query)
        content = manifest.rows_sha256(rows(cursor), columns)
    if count != entry["row_count"]:
        yield "row_count", entry["row_count"], count
    if lineage:
        yield "lineage", 0, lineage
    if extra:
        yield "retained_values", 0, extra
    if content != entry["content_sha256"]:
        yield "content", entry["content_sha256"], content


def verify_period(source: str, period: str) -> dict:
    """Check every table in one snapshot against the manifest of the loaded revision."""
    start = monotonic()
    issues = []
    with storage.warehouse() as conn:
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        load = conn.execute(
            "SELECT * FROM ops.current_warehouse_revision WHERE source=%s AND period=%s",
            (source, period),
        ).fetchone()
        if not load:
            raise PlanningError(f"No warehouse load for {source}/{period}")
        entries = conn.execute("""
            SELECT m.*, t.physical_load_id, t.physical_file, t.physical_version
            FROM ops.current_warehouse_table t JOIN ops.bronze_table m
              ON (m.source, m.file_name, m.version, m.table_name) =
                 (t.source, t.confirmed_file, t.confirmed_version, t.table_name)
            WHERE t.load_id=%s ORDER BY m.table_name
        """, (load["load_id"],)).fetchall()
        if (len(entries) != load["tables_loaded"]
                or sum(e["row_count"] for e in entries) != load["rows_loaded"]):
            raise PlanningError(f"Incomplete audit for warehouse load {load['load_id']}")
        catalog = inspect_catalog(conn)
        for entry in entries:
            name = entry["table_name"]
            table = f"{source}__{name}"
            for issue, expected, actual in _table(conn, period, table, entry,
                                                  catalog.columns.get(table, {})):
                issues.append({"table": name, "issue": issue, "expected": expected,
                               "actual": actual, "physical_load_id": entry["physical_load_id"]})
        # A table removed from this revision must not keep rows for the period.
        names = {e["table_name"] for e in entries}
        known = {name for owners in catalog.owners.values() for owner, name in owners
                 if owner == source}
        for name in sorted(known - names):
            table = f"{source}__{name}"
            if "_period" not in catalog.columns.get(table, {}):
                continue
            count = conn.execute(sql.SQL("SELECT count(*) AS n FROM {} WHERE _period=%s").format(
                sql.Identifier("bronze", table)), (period,)).fetchone()["n"]
            if count:
                issues.append({"table": name, "issue": "unexpected_rows", "expected": 0,
                               "actual": count, "physical_load_id": None})
    return {
        "source": source, "period": period, "load_id": load["load_id"],
        "file_name": load["file_name"], "version": load["version"],
        "status": "mismatch" if issues else "verified", "tables": len(entries),
        "tables_from_earlier_loads": sum(
            e["physical_load_id"] not in (None, load["load_id"]) for e in entries),
        "expected_rows": load["rows_loaded"], "elapsed_ms": round((monotonic() - start) * 1000),
        "issues": issues,
    }


def main():
    parser = argparse.ArgumentParser(prog="python -m pe_platform.warehouse.verify",
                                     description=__doc__)
    parser.add_argument("source")
    parser.add_argument("period")
    args = parser.parse_args()
    try:
        report = verify_period(args.source, args.period)
    except PlanningError as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2))
    if report["issues"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
