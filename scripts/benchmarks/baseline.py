"""Prepare or independently verify a benchmark with its last operation pending."""
import argparse
import json
from pathlib import Path
from time import monotonic

from fingerprint import capture, save
from fixtures import destination
from psycopg import sql

from pe_platform.warehouse.load_manager import manage_load
from pe_platform.warehouse.planner import Revision, plan_load


def _history(conn, index, published):
    """Only a prefix of the requested setup may already have committed."""
    steps, revisions = index["steps"], index["revisions"]
    loads = conn.execute("""
        SELECT * FROM ops.warehouse_load ORDER BY completed_at, load_id
    """).fetchall()
    if len(loads) >= len(steps) or not len(loads) <= published <= len(loads) + 1:
        raise ValueError("Unexpected benchmark progress or workload already executed")
    for i, load in enumerate(loads):
        step = steps[i]
        rev = revisions[step["revision"]]
        if (any(load[k] != rev[k] for k in ("source", "file_name", "version"))
                or load["load_reason"] != step["outcome"]
                or load["tables_loaded"] != rev["bronze_table_count"]
                or load["rows_loaded"] != rev["bronze_rows"]):
            raise ValueError("Conflicting benchmark load history")
        actions = conn.execute(
            "SELECT * FROM ops.warehouse_load_table WHERE load_id=%s", (load["load_id"],)
        ).fetchall()
        suppliers = {name: loads[n - 1]["load_id"] if n else None
                     for name, n in step["supplier_steps"].items()}
        if ({a["table_name"]: a["action"] for a in actions} != step["actions"]
                or {a["table_name"]: a["physical_load_id"] for a in actions} != suppliers
                or any(sum(a[key] for a in actions) != step[key]
                       for key in ("rows_deleted", "rows_copied"))):
            raise ValueError("Conflicting benchmark actions or suppliers")
    return len(loads)


def _physical(conn, index, loaded):
    """Check counts and original lineage across the whole isolated table."""
    steps, revisions = index["steps"], index["revisions"]
    tables = {r["tablename"] for r in conn.execute(
        "SELECT tablename FROM pg_tables WHERE schemaname='bronze'"
    )}
    current = revisions[steps[loaded - 1]["revision"]] if loaded else None
    for name in index["counts"]:
        table = revisions["A"]["source"] + "__" + name
        if table not in tables:
            if loaded:
                raise ValueError(f"Missing table: {name}")
            continue
        expected = []
        if loaded and (n := steps[loaded - 1]["supplier_steps"][name]):
            original = revisions[steps[n - 1]["revision"]]
            expected = [{"_period": original["period"], "_source_file": original["file_name"],
                         "_source_version": original["version"],
                         "n": current["tables"][name]["row_count"]}]
        actual = conn.execute(sql.SQL("""
            SELECT _period, _source_file, _source_version, count(*) AS n
            FROM {} GROUP BY 1, 2, 3
        """).format(sql.Identifier("bronze", table))).fetchall()
        if actual != expected:
            raise ValueError(f"Unexpected physical rows or lineage: {name}")


def _check_plan(plan, step, revision, scenario, final):
    if (plan.incoming_revision != Revision(revision["file_name"], revision["version"])
            or plan.outcome != step["outcome"]
            or {a.table_name: a.action for a in plan.actions} != step["actions"]
            or plan.estimated_copies != step["rows_copied"]
            or plan.estimated_deletes != step["rows_deleted"]
            or plan.schema.issues or plan.schema.retained_columns):
        raise ValueError("Planner disagrees with the generated workload")
    if final:
        changes = [a.change_type for a in plan.schema.actions]
        if scenario == "initial":
            if changes.count("create_table") != revision["bronze_table_count"]:
                raise ValueError("Initial benchmark requires an empty schema")
        elif changes != (["add_column"] if scenario == "schema-addition" else []):
            raise ValueError("Unexpected pending schema changes")


def prepare(dataset, target):
    start = monotonic()
    published, loaded_now = [], []
    load_ms = 0
    with destination(dataset, target) as dest:
        conn, index = dest.conn, dest.index
        revisions, steps = index["revisions"], index["steps"]
        while True:
            done = _history(conn, index, dest.count)
            _physical(conn, index, done)
            step = steps[done]
            final = done == len(steps) - 1
            label = step["revision"]
            rev = revisions[label]
            # On resume, check the loaded A schema before adding B to the lake.
            if done == dest.count == 1 and label == "B":
                existing = plan_load(conn, rev["source"], rev["period"])
                if (existing.outcome != "noop" or existing.schema.status != "ready"
                        or existing.schema.retained_columns):
                    raise ValueError("Unexpected warehouse schema or revision before B")
            if dest.register(label):
                published.append(label)
            replay = Revision(rev["file_name"], rev["version"]) if step["outcome"] == "replay" else None
            plan = plan_load(conn, rev["source"], rev["period"], replay=replay)
            _check_plan(plan, step, rev, index["scenario"], final)
            if final:
                break
            result = manage_load(rev["source"], rev["period"], f"baseline-{done + 1}")
            if result.outcome != step["outcome"] or not result.load_id:
                raise ValueError("Benchmark load failed to advance as expected")
            load_ms += result.elapsed_ms
            loaded_now.append(label)

    return {
        "status": "prepared" if published or loaded_now else "unchanged",
        "scenario": index["scenario"], "published": published, "loaded": loaded_now,
        "warehouse_revision": steps[done - 1]["revision"] if done else None,
        "pending_revision": label, "pending_outcome": plan.outcome,
        "pending_schema_actions": len(plan.schema.actions),
        "load_ms": round(load_ms), "elapsed_ms": round((monotonic() - start) * 1000),
    }


def verify(dataset, target):
    start = monotonic()
    with destination(dataset, target, read_only=True) as dest:
        conn, index = dest.conn, dest.index
        step = index["steps"][-1]
        rev = index["revisions"][step["revision"]]
        if dest.count != len(index["revisions"]):
            raise ValueError("Missing benchmark publication")
        replay = Revision(rev["file_name"], rev["version"]) if step["outcome"] == "replay" else None
        plan = plan_load(conn, rev["source"], rev["period"], replay=replay)
        _check_plan(plan, step, rev, index["scenario"], True)
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            loaded = _history(conn, index, dest.count)
            if loaded != len(index["steps"]) - 1:
                raise ValueError("Incomplete benchmark history")
            _physical(conn, index, loaded)
            return capture(conn, index, plan, target, start)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["prepare", "verify"])
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if (args.command == "verify") != bool(args.output):
        parser.error("--output is required for verify and invalid for prepare")
    if args.output and args.output.exists():
        parser.error(f"{args.output} already exists")
    if args.command == "prepare":
        print(json.dumps(prepare(args.dataset, args.target)))
    else:
        report = verify(args.dataset, args.target)
        save(args.output, report)
        print(json.dumps(report["summary"]))
