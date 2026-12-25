"""Evidence for one verified baseline. Keep local identifiers out of logical digests."""
import hashlib
import json
from dataclasses import asdict
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic

import pyarrow as pa
from psycopg import sql

from pe_platform import manifest
from pe_platform.warehouse.catalog import inspect_catalog
from pe_platform.warehouse.ddl import LINEAGE_ORDER
from pe_platform.warehouse.schema import period_index

VERSION = 1
SETTINGS = ("server_version_num", "shared_buffers", "work_mem", "maintenance_work_mem", "wal_level",
            "max_wal_size", "checkpoint_timeout", "synchronous_commit")


def digest(data):
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def save(path, report):
    # Publish only complete reports and never replace an earlier verification.
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        tmp = Path(stream.name)
    try:
        tmp.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
        path.hardlink_to(tmp)
    finally:
        tmp.unlink()


def _checksum(conn, table, entry):
    names = entry["column_names"]
    schema = pa.schema([(name, pa.string()) for name in names])
    batches = []
    with conn.cursor(name="baseline") as cursor:
        cursor.execute(sql.SQL("SELECT {} FROM {}").format(
            sql.SQL(",").join(map(sql.Identifier, names)), sql.Identifier("bronze", table)))
        while rows := cursor.fetchmany(4096):
            batches.append(pa.RecordBatch.from_pylist(rows, schema=schema))
    data = pa.Table.from_batches(batches, schema=schema)
    checksum = manifest.content_sha256(data)
    if checksum != entry["content_sha256"] or data.num_rows != entry["row_count"]:
        raise ValueError(f"Physical content mismatch: {table}")
    return {"rows": data.num_rows, "content_sha256": checksum}


def _schema(conn, baseline, loaded):
    catalog = inspect_catalog(conn)
    tables, expected, relations = {}, [], {}
    if loaded:
        for name, entry in sorted(baseline["tables"].items()):
            table = baseline["source"] + "__" + name
            index = period_index(table, catalog.limit)
            columns = [(c, "text") for c in entry["column_names"]]
            columns.extend((c, "text NOT NULL") for c in LINEAGE_ORDER)
            if (list(catalog.columns.get(table, {}).items()) != columns
                    or catalog.indexes.get(table) != {index: True}):
                raise ValueError(f"Unexpected columns or period index: {table}")
            relations.update({table: "r", index: "i"})
            tables[name] = {"columns": columns, "index": index}
            expected.extend([
                (name, "create_table", table, {
                    "source_columns": entry["column_names"], "source_type": "text",
                    "lineage_columns": list(LINEAGE_ORDER),
                }),
                (name, "create_index", index, {
                    "method": "btree", "columns": ["_period"], "unique": False,
                }),
            ])
    if catalog.relations != relations:
        raise ValueError("Unexpected bronze relations")
    events = conn.execute("""
        SELECT change_id, source, file_name, version, table_name, change_type, object_name,
               change_details FROM ops.warehouse_schema_change ORDER BY change_id
    """).fetchall()
    actual = [(e["table_name"], e["change_type"], e["object_name"], e["change_details"])
              for e in events]
    if (actual != expected
            or any(e[k] != baseline[k] for e in events for k in ("source", "file_name", "version"))):
        raise ValueError("Unexpected DDL history")
    event_ids = [e.pop("change_id") for e in events]
    return {"tables": tables, "events": events}, event_ids


def _audit(conn, index):
    ids, runs = {}, []
    history = [{**step, "tables": {}} for step in index["steps"][:-1]]
    rows = conn.execute("""
        SELECT w.load_id, w.dagster_run_id, a.table_name, a.action_reason,
               a.previous_row_count, a.verified_rows,
               a.rows_deleted, a.rows_copied
        FROM ops.warehouse_load w JOIN ops.warehouse_load_table a USING(load_id)
        ORDER BY w.completed_at, w.load_id, a.table_name
    """)
    for row in rows:
        number = ids.setdefault(row.pop("load_id"), len(ids) + 1)
        run_id = row.pop("dagster_run_id")
        if len(runs) < number:
            runs.append(run_id)
        name = row.pop("table_name")
        step = history[number - 1]
        action, count = step["actions"][name], index["counts"][name]
        reason = {"insert": "initial_load", "replace": "content_changed", "reuse": "unchanged"}
        if row != {
            "action_reason": reason[action], "previous_row_count": count if number > 1 else 0,
            "verified_rows": count, "rows_deleted": count if action == "replace" else 0,
            "rows_copied": count if action != "reuse" else 0,
        }:
            raise ValueError(f"Unexpected audit counts or reason: step {number}, {name}")
        step["tables"][name] = row
    return history, ids, runs


def capture(conn, index, plan, target, start):
    history, ids, runs = _audit(conn, index)
    lake = index["revisions"]
    schema, events = _schema(conn, lake["A"], bool(history))
    pending = asdict(plan)
    pending["warehouse_load_id"] = ids[plan.warehouse_load_id] if history else None
    for action in pending["actions"]:
        if action["physical_load_id"] is not None:
            action["physical_load_id"] = ids[action["physical_load_id"]]
    physical = {}
    checking = monotonic()
    if history:
        latest = lake[history[-1]["revision"]]
        for name, entry in latest["tables"].items():
            physical[name] = _checksum(conn, latest["source"] + "__" + name, entry)
    checksum_ms = round(1000 * (monotonic() - checking))
    sections = {
        "dataset": {k: index[k] for k in ("format_version", "seed", "counts", "scenario")},
        "lake": lake, "schema": schema, "physical": physical,
        "audit": history, "pending": pending,
    }
    digests = {name: digest(value) for name, value in sections.items()}
    settings = conn.execute("""
        SELECT name, setting, unit FROM pg_settings WHERE name = ANY(%s) ORDER BY name
    """, (list(SETTINGS),)).fetchall()
    sizes = conn.execute("""
        SELECT relname, pg_table_size(relid) AS table_bytes, pg_indexes_size(relid) AS index_bytes,
               last_analyze IS NOT NULL OR last_autoanalyze IS NOT NULL AS analyzed
        FROM pg_stat_user_tables WHERE schemaname='bronze' ORDER BY relname
    """).fetchall()
    return {
        "fingerprint_version": VERSION, "sections": sections, "digests": digests,
        "environment": {"target": target, "settings": settings, "relations": sizes,
                        "load_ids": list(ids), "change_ids": events, "run_ids": runs},
        "summary": {"verified": True, "scenario": index["scenario"], "digest": digest(digests),
                    "rows": sum(t["rows"] for t in physical.values()),
                    "checksum_ms": checksum_ms,
                    "elapsed_ms": round(1000 * (monotonic() - start))},
    }
