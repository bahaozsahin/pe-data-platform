"""Time one pending workload with selective loading or full-period replacement, then check it."""
import argparse
import json
import os
import resource
import subprocess
import sys
from collections import defaultdict
from concurrent.futures import ProcessPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from pathlib import Path
from statistics import median
from time import monotonic
from unittest.mock import patch

from fingerprint import _checksum
from fixtures import _guard
from observe import observe
from psycopg import sql

from pe_platform import storage
from pe_platform.warehouse import audit, load_manager
from pe_platform.warehouse.planner import LoadAction, plan_load

# Scenarios with A loaded, a pending latest revision and no change in row counts.
SCENARIOS = ("unchanged", "identical-reissue", "small-correction", "large-correction",
             "reject-only", "column-reorder", "schema-addition")
METRICS = ("elapsed_ms", "transaction_ms", "preparation_ms", "wall_ms", "peak_mib", "wal_mib",
           "reader_p95_ms", "reader_max_ms")


class ForcedRollback(Exception):
    """Raised after every write and audit insert, just before commit."""


def full_plan(conn, source, period, *, replay=None):
    """Rewrite every table of the period, including ones the planner would reuse or skip."""
    plan = plan_load(conn, source, period, replay=replay)
    if plan.outcome == "noop":
        plan = plan_load(conn, source, period, replay=plan.incoming_revision)
    return replace(plan, actions=tuple(
        replace(a, action=LoadAction.REPLACE if a.expected_rows else LoadAction.CLEAR,
                physical_load_id=None) if a.action == LoadAction.REUSE else a
        for a in plan.actions
    ))


def load(source, period, strategy, rollback=False):
    """Both strategies share the production manager. Only the plan differs."""
    record = audit.record_load

    def interrupt(*args):
        record(*args)
        raise ForcedRollback

    start = monotonic()
    with ExitStack() as stack:
        if strategy == "full":
            stack.enter_context(patch.object(load_manager, "plan_load", full_plan))
        if rollback:
            stack.enter_context(patch.object(audit, "record_load", interrupt))
        try:
            result = load_manager.manage_load(source, period, f"benchmark-{strategy}")
        except ForcedRollback:
            return {"outcome": "rolled_back", "elapsed_ms": (monotonic() - start) * 1000}
    keys = ("outcome", "load_id", "attempts", "tables_reused", "tables_replaced", "rows_deleted",
            "rows_copied", "files_downloaded", "parquet_bytes", "preparation_ms", "writer_ms",
            "audit_ms", "transaction_ms", "elapsed_ms")
    return {key: getattr(result, key) for key in keys}


def physical(conn, source, names):
    """Suppliers and inserting transactions. An untouched table keeps the same xmin."""
    return {name: conn.execute(sql.SQL("""
        SELECT _source_version AS version, xmin::text AS xmin, count(*) AS n
        FROM {} GROUP BY 1, 2 ORDER BY 1, 2
    """).format(sql.Identifier("bronze", f"{source}__{name}"))).fetchall() for name in names}


def expected(index, strategy, rollback):
    """Tables to rewrite and the final revision, from the scenario and not from the planner."""
    step, counts = index["steps"][-1], index["counts"]
    if rollback:
        return set(), "A"
    if strategy == "full":
        return {n for n in counts if counts[n]}, step["revision"]
    return {n for n, a in step["actions"].items() if a == "replace"}, step["revision"]


def check(before, after, result, index, rewritten, label):
    counts, version = index["counts"], index["revisions"][label]["version"]
    for name, rows in after.items():
        if name not in rewritten:
            valid = rows == before[name]
        else:
            valid = ([(r["version"], r["n"]) for r in rows] == [(version, counts[name])]
                     and rows[0]["xmin"] != before[name][0]["xmin"])
        if not valid:
            raise ValueError(f"Unexpected physical rows: {name}")
    touched = sum(counts[n] for n in rewritten)
    if result["outcome"] != "rolled_back" and (
        result["rows_deleted"] != touched or result["rows_copied"] != touched
        or result["attempts"] != 1
    ):
        raise ValueError("Unexpected write counts or a retry")


def _verify(table, entry):
    with storage.warehouse() as conn:
        _checksum(conn, table, entry)


def run(dataset, target, strategy, commit, rollback):
    index = json.loads((dataset / "dataset.json").read_bytes())
    if index["scenario"] not in SCENARIOS:
        raise ValueError(f"Unsupported scenario: {index['scenario']}")
    first, revisions = index["revisions"]["A"], index["revisions"]
    source, period, counts = first["source"], first["period"], index["counts"]
    rewritten, label = expected(index, strategy, rollback)
    names = [n for n in counts if counts[n]]
    sample = list(dict.fromkeys((names[0], names[-1])))  # Corrections start at the first table.

    with storage.warehouse() as conn:
        conn.autocommit = True
        _guard(conn, target)
        old, = conn.execute("SELECT load_id, version FROM ops.warehouse_load").fetchall()
        if old["version"] != first["version"]:
            raise ValueError("Expected a baseline with only revision A loaded")
        before = physical(conn, source, counts)

        def state(tables, new):
            return {t: [counts[t], new["file_name"], (new if t in tables else first)["version"]]
                    for t in sample}

        states = [state((), first)]
        confirmations = [{"file_name": first["file_name"], "version": first["version"],
                          "load_id": old["load_id"]}]
        commits = not rollback and (strategy == "full" or index["steps"][-1]["outcome"] != "noop")
        if commits:
            new = revisions[label]
            states.append(state(rewritten, new))
            confirmations.append({"file_name": new["file_name"], "version": new["version"]})
        command = [sys.executable, __file__, "load", source, period, strategy]
        with observe(source=source, period=period, tables=sample, scenario=index["scenario"],
                     strategy=strategy, states=states, confirmations=confirmations, commit=commit,
                     interval_ms=20, locks=True) as report:
            start = monotonic()
            child = subprocess.run(command + ["--rollback"] * rollback, check=True,
                                   stdout=subprocess.PIPE, text=True)
            wall = (monotonic() - start) * 1000
        result = json.loads(child.stdout)
        reader = report["reader"]
        if (reader["invalid_snapshots"] or reader["audit_mismatches"] or reader["errors"]
                or reader["first_state"] != 0 or reader["last_state"] != len(states) - 1
                or report["unavailable"]):
            raise ValueError(f"Invalid reader evidence: {reader}")
        check(before, physical(conn, source, counts), result, index, rewritten, label)
        loads = conn.execute("SELECT count(*) AS n FROM ops.warehouse_load").fetchone()["n"]
        if loads != 1 + commits:
            raise ValueError("Unexpected load history")
    # Matching manifests make both strategies' results identical, value by value.
    with ProcessPoolExecutor(min(8, os.cpu_count())) as pool:
        entries = revisions[label]["tables"]
        list(pool.map(_verify, [f"{source}__{n}" for n in entries], entries.values()))
    return {
        "scenario": index["scenario"], "strategy": strategy, "rollback": rollback,
        "tables": len(counts), "rows": sum(counts.values()), "commit": commit,
        "cpus": os.cpu_count(),
        "memory_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"),
        "postgres_version": report["postgres_version"], **result, "wall_ms": wall,
        "peak_mib": result["peak_kib"] / 1024, "wal_mib": report["cluster_wal_bytes"] / 2**20,
        "reader_p95_ms": reader["p95_ms"], "reader_max_ms": reader["max_ms"],
        "samples": reader["samples"], "observations": reader["observations"],
        "timeouts": reader["lock_timeouts"] + reader["statement_timeouts"],
        "lock_waits": len(report["lock_waits"]),
    }


def summarize(runs):
    """Median, minimum and maximum per workload. Never pool different sizes or commits."""
    groups = defaultdict(list)
    for r in runs:
        groups[r["scenario"], r["rows"], r["commit"], r["rollback"], r["strategy"]].append(r)
    for key, group in groups.items():
        row = dict(zip(("scenario", "rows", "commit", "rollback", "strategy"), key, strict=True))
        row["runs"] = len(group)
        for total in ("samples", "timeouts", "lock_waits"):
            row[total] = sum(r[total] for r in group)
        for name in ("rows_deleted", "rows_copied", "tables_reused", *METRICS):
            values = [r[name] for r in group if r.get(name) is not None]
            if values:
                row[name] = [round(f(values), 1) for f in (median, min, max)]
        yield row


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("run", "load"):
        sub = commands.add_parser(name)
        if name == "run":
            sub.add_argument("--dataset", type=Path, required=True)
            sub.add_argument("--target", required=True)
            sub.add_argument("--commit", required=True)
            sub.add_argument("--strategy", choices=("selective", "full"), required=True)
        else:
            for key in ("source", "period", "strategy"):
                sub.add_argument(key)
        sub.add_argument("--rollback", action="store_true")
    commands.add_parser("summarize", help="read JSON lines from standard input")
    options = vars(parser.parse_args())
    command = options.pop("command")
    if command == "summarize":
        for line in summarize(json.loads(line) for line in sys.stdin):
            print(json.dumps(line))
    elif command == "run":
        print(json.dumps(run(**options)))
    else:
        data = load(**options)
        data["peak_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        print(json.dumps(data))
