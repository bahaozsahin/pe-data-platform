"""Read-only probes for a bounded PostgreSQL benchmark window."""

import argparse
import json
from collections import Counter
from contextlib import ExitStack, contextmanager
from math import ceil, isfinite
from threading import Event, Thread
from time import monotonic, sleep

from psycopg import Error, errors, sql

from pe_platform import storage


def _query(source, tables, states):
    # One statement gives all tables the same fresh snapshot in autocommit.
    if states is not None:
        if not isinstance(states, list) or not states:
            raise ValueError("Expected a nonempty JSON array of snapshots")
        for state in states:
            if not isinstance(state, dict) or set(state) != set(tables):
                raise ValueError("Each expected state must cover every table")
            for values in state.values():
                if not isinstance(values, list) or len(values) != 3:
                    raise ValueError("Expected [rows, file, version] per table")
                count, file, version = values
                empty = count == 0 and file is None and version is None
                if type(count) is not int or not (
                    empty or (count > 0 and isinstance(file, str) and isinstance(version, str))
                ):
                    raise ValueError("Invalid row count or supplier")
        query = sql.SQL("""
            SELECT {} AS name, count(*) AS n, min(_source_file) AS file,
                   min(_source_version) AS version,
                   min(_source_file) IS DISTINCT FROM max(_source_file)
                   OR min(_source_version) IS DISTINCT FROM max(_source_version)
                   OR bool_or(_source_file IS NULL OR _source_version IS NULL) AS mixed
            FROM {} WHERE _period = %(period)s
        """)
    else:
        query = sql.SQL("SELECT {} AS name, EXISTS(SELECT FROM {} WHERE _period = %(period)s)")
    return sql.SQL(" UNION ALL ").join(
        query.format(sql.Literal(name), sql.Identifier("bronze", f"{source}__{name}"))
        for name in tables
    )


def _summary(times):
    ordered = sorted(times)
    return {
        key: round(ordered[ceil(len(times) * p) - 1], 3) if times else None
        for key, p in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99), ("max_ms", 1))
    }


@contextmanager
def observe(*, source, period, tables, scenario, strategy, states=None, commit=None,
            interval_ms=100, lock_ms=500, statement_ms=2000, locks=False, writer_pid=None,
            connect=storage.warehouse):
    """Yield a live report. The caller runs the workload on its own connection."""
    if not tables or len(set(tables)) != len(tables):
        raise ValueError("Provide distinct table names")
    if not (0 < interval_ms <= 60000 and 0 < lock_ms < statement_ms <= 60000):
        raise ValueError("Invalid interval or timeouts (milliseconds)")
    query = _query(source, tables, states)
    reader = {
        "samples": 0, "lock_timeouts": 0, "statement_timeouts": 0, "errors": 0,
        "max_gap_ms": 0, "invalid_snapshots": 0 if states else None, "observations": Counter(),
        "first_state": None, "last_state": None,
    }
    report = {
        "report_version": 1, "source": source, "period": period, "tables": tables,
        "scenario": scenario, "strategy": strategy, "commit": commit, "reader": reader,
        "interval_ms": interval_ms, "lock_ms": lock_ms, "statement_ms": statement_ms,
        "cluster_wal_bytes": None, "unavailable": {}, "lock_waits": [] if locks else None,
    }
    stop = Event()
    times, workers = [], []

    def failed(metric, exc):
        # Database error text may contain SQL or row values.
        report["unavailable"][metric] = getattr(exc, "sqlstate", None) or type(exc).__name__

    def session(metric):
        try:
            conn = stack.enter_context(connect(connect_timeout=5))
            conn.autocommit = True
            conn.execute("SET default_transaction_read_only = on")
            conn.execute("""
                SELECT set_config('application_name', %s, false),
                       set_config('statement_timeout', %s, false),
                       set_config('lock_timeout', %s, false)
            """, (f"benchmark-{metric}", str(statement_ms), str(lock_ms)))
            report["postgres_version"] = conn.info.server_version
            return conn
        except (Error, OSError, KeyError) as exc:
            failed(metric, exc)

    last = None

    def sample():
        nonlocal last
        start = monotonic()
        if last is not None:
            reader["max_gap_ms"] = max(reader["max_gap_ms"], round((start-last)*1000, 3))
        last = start
        try:
            rows = probe.execute(query, {"period": period}).fetchall()
        except errors.LockNotAvailable:
            reader["lock_timeouts"] += 1
        except errors.QueryCanceled:
            reader["statement_timeouts"] += 1
        except (Error, OSError, KeyError) as exc:
            reader["errors"] += 1
            failed("reader", exc)
        else:
            times.append((monotonic()-start)*1000)
            reader["samples"] += 1
            if states:
                snapshot = {r["name"]: [r["n"], r["file"], r["version"]] for r in rows}
                if any(r["mixed"] for r in rows) or snapshot not in states:
                    reader["invalid_snapshots"] += 1
                    return "invalid"
                index = states.index(snapshot)
                reader["observations"][str(index)] += 1
                return index

    def check_locks():
        rows = monitor.execute("""
            SELECT pid, application_name, state, wait_event, wait_event_type,
                   pg_blocking_pids(pid) AS blockers,
                   extract(epoch FROM clock_timestamp()-query_start)::float8 * 1000 AS query_ms
            FROM pg_stat_activity WHERE pid = ANY(%s)
        """, (pids,)).fetchall()
        if len(rows) != len(pids) or any(r["state"] is None for r in rows):
            report["unavailable"]["locks"] = "session missing or restricted"
        for row in rows:
            if row["wait_event_type"] == "Lock":
                report["lock_waits"].append(row)

    def poll(metric, fn):
        try:
            while not stop.is_set():
                tick = monotonic()
                fn()
                stop.wait(max(0, interval_ms / 1000 - (monotonic() - tick)))
        except (Error, OSError, KeyError) as exc:
            failed(metric, exc)

    with ExitStack() as stack:
        probe, wal = session("reader"), session("wal")
        monitor = session("locks") if locks else None
        if probe:
            reader["first_state"] = sample()
            workers.append(Thread(target=poll, args=("reader", sample)))
        if monitor:
            pids = [p for p in (probe.info.backend_pid if probe else None, writer_pid) if p]
            workers.append(Thread(target=poll, args=("locks", check_locks)))
        for worker in workers:
            worker.start()
        lsn = None
        if wal:
            try:
                lsn = wal.execute("SELECT pg_current_wal_insert_lsn() AS pos").fetchone()["pos"]
            except (Error, OSError, KeyError) as exc:
                failed("wal", exc)
        start = monotonic()
        try:
            yield report
        finally:
            report["duration_ms"] = round((monotonic()-start)*1000, 3)
            stop.set()
            if lsn:
                try:
                    report["cluster_wal_bytes"] = wal.execute("""
                        SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), %s)::bigint AS bytes
                    """, (lsn,)).fetchone()["bytes"]
                except (Error, OSError, KeyError) as exc:
                    failed("wal", exc)
            for worker in workers:
                worker.join()
            if probe:
                reader["last_state"] = sample()
            reader.update(_summary(times))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=10)
    for key in ("scenario", "strategy", "source", "period"):
        parser.add_argument("--" + key, required=True)
    parser.add_argument("--table", dest="tables", action="append", required=True)
    parser.add_argument("--states", type=json.loads)
    parser.add_argument("--commit")
    parser.add_argument("--locks", action="store_true")
    for key in ("writer-pid", "interval-ms", "lock-ms", "statement-ms"):
        parser.add_argument("--" + key, type=int, default=argparse.SUPPRESS)
    options = vars(parser.parse_args())
    seconds = options.pop("seconds")
    if not isfinite(seconds) or not 0 < seconds <= 86400:
        parser.error("seconds must be positive and at most one day")
    with observe(**options) as result:
        sleep(seconds)
    print(json.dumps(result))
