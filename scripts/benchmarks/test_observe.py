import json
import os
from time import monotonic, sleep
from uuid import uuid4

import psycopg
import pytest
from observe import observe
from psycopg import sql
from psycopg.rows import dict_row


def _connect(**kwargs):
    return psycopg.connect(dbname="publication_test", user="warehouse", row_factory=dict_row,
                           host=os.environ["PUBLICATION_TEST_HOST"],
                           password=os.environ["WAREHOUSE_PASSWORD"], **kwargs)


@pytest.fixture
def setup():
    if not os.getenv("PUBLICATION_TEST_HOST"):
        pytest.skip("needs publication_test")
    source = uuid4().hex
    tables = ["issuer", 'fund "D"']
    options = {
        "connect": _connect, "source": source, "period": "01", "tables": tables,
        "scenario": "test", "strategy": "fixture", "interval_ms": 10, "lock_ms": 100,
        "statement_ms": 500, "states": [{t: [2, "file", v] for t in tables} for v in ("A", "B")],
    }
    names = [sql.Identifier("bronze", f"{source}__{t}") for t in tables]
    with _connect() as conn:
        conn.autocommit = True
        for name in names:
            conn.execute(sql.SQL("""
                CREATE TABLE {} (_period text, _source_file text, _source_version text);
                INSERT INTO {} SELECT '01','file','A' FROM generate_series(1,2)
            """).format(name, name))
        try:
            yield conn, names, options
        finally:
            conn.execute(sql.SQL("DROP TABLE {}").format(sql.SQL(",").join(names)))


def _until(test):
    deadline = monotonic()+4
    while not test():
        assert monotonic() < deadline
        sleep(.01)


@pytest.mark.parametrize("rollback", [True, False])
def test_atomic_visibility_and_wal(setup, rollback):
    conn, names, options = setup
    with observe(**options) as result:
        reader = result["reader"]
        with conn.transaction(force_rollback=rollback):
            for table in names:
                conn.execute(sql.SQL("UPDATE {} SET _source_version='B'").format(table))
                before = reader["samples"]
                _until(lambda before=before: reader["samples"] >= before + 2)
                assert not reader["observations"]["1"]
    assert reader["invalid_snapshots"] == 0 and not result["unavailable"]
    assert reader["first_state"] == 0 and reader["last_state"] == int(not rollback)
    assert bool(reader["observations"]["1"]) != rollback
    assert result["cluster_wal_bytes"] > 0
    assert reader["max_ms"] >= reader["p95_ms"] >= reader["p50_ms"]
    json.dumps(result)


def test_partial_period_and_mixed_lineage(setup):
    conn, names, options = setup
    with observe(**options) as result:
        reader = result["reader"]
        for table in names:
            conn.execute(sql.SQL("UPDATE {} SET _source_version='B'").format(table))
            _until(lambda table=table: reader["invalid_snapshots"] if table == names[0]
                   else reader["observations"]["1"])
        conn.execute(sql.SQL("UPDATE {} SET _source_version='C' WHERE ctid="
                             "(SELECT ctid FROM {} LIMIT 1)").format(names[0], names[0]))
        before = reader["invalid_snapshots"]
        _until(lambda: reader["invalid_snapshots"] > before)
    assert reader["last_state"] == "invalid"


def test_lock_timeout_and_recovery(setup):
    conn, names, options = setup
    del options["states"]
    with observe(**options, locks=True, writer_pid=conn.info.backend_pid) as result, conn.transaction():
        conn.execute(sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(names[0]))
        _until(lambda: result["reader"]["lock_timeouts"] and result["lock_waits"])
    assert conn.info.backend_pid in result["lock_waits"][0]["blockers"]
    assert result["reader"]["samples"] >= 2
    assert result["reader"]["invalid_snapshots"] is None
    json.dumps(result)


def test_observer_failure_isolated():
    def broken(**kwargs):
        raise OSError("sensitive details")

    with observe(source="x", period="01", tables=["x"], scenario="test", strategy="fixture",
                 locks=True, connect=broken) as result:
        assert result["unavailable"]["reader"] == "OSError"
    assert result["cluster_wal_bytes"] is None
    assert "sensitive" not in json.dumps(result)


def test_statement_timeout_and_recovery(setup):
    conn, _, options = setup
    view = sql.Identifier("bronze", options["source"] + "__slow")
    del options["states"]
    options.update(tables=["slow"], interval_ms=5, lock_ms=20, statement_ms=50)
    conn.execute(sql.SQL("CREATE VIEW {} AS SELECT '01' AS _period FROM pg_sleep(1)").format(view))
    try:
        with observe(**options) as result:
            assert result["reader"]["statement_timeouts"] >= 1
            conn.execute(sql.SQL("CREATE OR REPLACE VIEW {} AS SELECT '01' AS _period").format(view))
            _until(lambda: result["reader"]["samples"])
    finally:
        conn.execute(sql.SQL("DROP VIEW {}").format(view))
    assert result["reader"]["lock_timeouts"] == 0
    assert result["reader"]["max_gap_ms"] >= 40
