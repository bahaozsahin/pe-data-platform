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


def _confirm(conn, source, tables, version, supplier=None, replay=False):
    """A supplies issuer and an empty table. B reuses issuer and removes the empty one."""
    reason = "replay" if replay else "revision" if supplier else "initial"
    with conn.transaction():
        current = tables[:1] if supplier else tables
        if not replay:
            conn.execute("""
                INSERT INTO ops.ingestion_file
                    (source,file_name,version,period,raw_key,sha256,size_bytes,downloaded_at,
                     bronze_at,bronze_table_count,bronze_rows,rejected_rows)
                VALUES (%s,'file',%s,'01','raw','zip',1,now(),now(),%s,2,0)
            """, (source, version, len(current)))
            for i, name in enumerate(current):
                conn.execute("""
                    INSERT INTO ops.bronze_table
                        (source,file_name,version,table_name,member_name,parquet_key,row_count,
                         rejected_rows,column_names,content_sha256,checksum_version,manifest_origin,run_id)
                    VALUES (%s,'file',%s,%s,'member',%s,%s,0,ARRAY['id'],repeat('a',64),1,'live','run')
                """, (source, version, name, f"bronze/{source}/{version}/{i}/data.parquet",
                      0 if i else 2))
        load = conn.execute("""
            INSERT INTO ops.warehouse_load
                (source,file_name,version,dagster_run_id,started_at,rows_loaded,tables_loaded,load_reason)
            VALUES (%s,'file',%s,'run',now(),2,%s,%s) RETURNING load_id
        """, (source, version, len(current), reason)).fetchone()["load_id"]
        conn.execute("""
            INSERT INTO ops.warehouse_load_table
            VALUES (%s,%s,%s,'fixture',%s,2,2,0,%s,%s,1)
        """, (load, tables[0], "reuse" if supplier else "insert", 2 if supplier else 0,
              0 if supplier else 2, supplier or load))
        if not replay:
            conn.execute("""
                INSERT INTO ops.warehouse_load_table
                VALUES (%s,%s,%s,'fixture',0,0,0,0,0,NULL,1)
            """, (load, tables[1], "remove" if supplier else "insert"))
    return load


def test_audit_confirmation_reuse_removal_and_same_archive_replay(setup):
    conn, names, options = setup
    tables, source = options["tables"], options["source"]
    for name in names:
        conn.execute(sql.SQL("DELETE FROM {}").format(name))
    unconfirmed = dict.fromkeys(tables)
    initial = {tables[0]: [2, "file", "A"], tables[1]: [0, None, None]}
    reissue = {**initial, tables[1]: None}
    a = {"file_name": "file", "version": "A"}
    options.update(states=[unconfirmed, initial], confirmations=[None, a])
    with observe(**options) as run, conn.transaction():
        conn.execute(sql.SQL("""
            INSERT INTO {} SELECT '01','file','A' FROM generate_series(1,2)
        """).format(names[0]))
        first = _confirm(conn, source, tables, "A")
    reader = run["reader"]
    assert reader["first_load_id"] is None and reader["last_load_id"] == first
    assert reader["first_state"] == 0 and reader["last_state"] == 1
    assert reader["last_revision"] == a and not reader["invalid_snapshots"]

    b = {"file_name": "file", "version": "B", "suppliers": {tables[0]: first}}
    options.update(states=[initial, reissue], confirmations=[a, b])
    with observe(**options) as run:
        second = _confirm(conn, source, tables, "B", first)
    reader = run["reader"]
    assert reader["first_state"] == 0 and reader["last_state"] == 1
    assert not reader["invalid_snapshots"]
    assert reader["last_suppliers"] == {tables[0]: first, tables[1]: None}

    options.update(states=[reissue, reissue], confirmations=[dict(b, load_id=second), b])
    with observe(**options) as run:
        third = _confirm(conn, source, tables, "B", first, replay=True)
    reader = run["reader"]
    assert (reader["first_load_id"], reader["last_load_id"]) == (second, third)
    assert reader["first_state"] == 0 and reader["last_state"] == 1
    assert reader["last_suppliers"][tables[0]] == first


def test_audit_disagrees_with_physical_or_expected_state(setup):
    conn, names, options = setup
    source, tables = options["source"], options["tables"]
    options["states"] = [{tables[0]: [2, "file", "A"], tables[1]: [0, None, None]}]
    expected = {"file_name": "file", "version": "A"}
    conn.execute(sql.SQL("DELETE FROM {}").format(names[1]))
    with observe(**options, confirmations=[expected]) as run:
        first = _confirm(conn, source, tables, "A")
    reader = run["reader"]
    assert reader["first_state"] == "invalid" and reader["last_state"] == 0
    assert reader["audit_mismatches"] > 0
    for wrong in ({"suppliers": {tables[0]: first + 1}}, {"version": "B"}, {"load_id": first + 1}):
        with observe(**options, confirmations=[expected | wrong]) as run:
            assert run["reader"]["first_state"] == "invalid"
        assert run["reader"]["audit_mismatches"] == 0

    with observe(**options, confirmations=[expected]) as run:
        conn.execute(sql.SQL("UPDATE {} SET _source_file='hidden'").format(names[0]))
    assert run["reader"]["last_state"] == "invalid" and run["reader"]["audit_mismatches"]
    assert "hidden" not in json.dumps(run)
    with observe(**options, confirmations=[expected]) as run:
        conn.execute(sql.SQL("DELETE FROM {}").format(names[0]))
    assert run["reader"]["last_state"] == "invalid" and run["reader"]["audit_mismatches"]


def test_selected_empty_table_still_checks_period_totals_and_rollback(setup):
    conn, names, options = setup
    source, tables = options["source"], options["tables"]
    conn.execute(sql.SQL("DELETE FROM {}").format(names[1]))
    first = _confirm(conn, source, tables, "A")
    options.update(
        tables=[tables[1]], states=[{tables[1]: [0, None, None]}],
        confirmations=[{"file_name": "file", "version": "A", "load_id": first}],
    )
    with observe(**options) as run, conn.transaction(force_rollback=True):
        _confirm(conn, source, tables, "B", first)
        _until(lambda: run["reader"]["samples"] > 2)
    reader = run["reader"]
    assert reader["first_load_id"] == reader["last_load_id"] == first
    assert reader["invalid_snapshots"] == 0
    with observe(**options) as run:
        conn.execute("UPDATE ops.ingestion_file SET bronze_rows=3 WHERE source=%s", (source,))
    conn.execute("UPDATE ops.ingestion_file SET bronze_rows=2 WHERE source=%s", (source,))
    assert run["reader"]["last_state"] == "invalid" and run["reader"]["audit_mismatches"]


@pytest.mark.parametrize("confirmation", [
    None, {}, {"file_name": "file", "version": "A", "load_id": False},
    {"file_name": "file", "version": "A", "suppliers": {"other": 1}},
])
def test_invalid_confirmation_rejected_before_observer_starts(confirmation):
    with pytest.raises(ValueError), observe(
        source="test", period="01", tables=["t"], scenario="test", strategy="test",
        states=[{"t": [1, "file", "A"]}], confirmations=[confirmation],
    ):
        pytest.fail("invalid audit expectation")
