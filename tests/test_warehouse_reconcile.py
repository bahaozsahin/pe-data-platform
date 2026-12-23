from dataclasses import replace
from uuid import uuid4

import pytest
from psycopg import sql
from psycopg.pq import TransactionStatus
from warehouse_fixtures import publish

from pe_platform.warehouse.planner import LoadAction, PlanningError, Revision, dry_run
from pe_platform.warehouse.prepare import prepare_schema
from pe_platform.warehouse.reconcile import PhysicalRowMismatch, verify_baseline, verify_result

FUND = 'Fund "D"'
ORIGINAL = {FUND: 2, "keep": 1, "empty": 0, "clear": 1, "gone": 1}


def _table(source, name):
    return sql.Identifier("bronze", f"{source}__{name}")


def _rows(conn, source, name, version, count, period="01"):
    conn.execute(sql.SQL("""
        INSERT INTO {} (id, _source_file, _source_version, _period)
        SELECT 'private value', 'jan', %s, %s FROM generate_series(1, %s)
    """).format(_table(source, name)), (version, period, count))


def _plan(connect, source, version, counts):
    publish(connect, source, version, {n: ["id"] for n in counts}, counts=counts)
    with connect() as conn:
        prepare_schema(conn, source, "01", "schema")
    return dry_run(source, "01")


def _confirm(connect, plan):
    """Commit a synthetic initial load or reissue through the real audit constraints."""
    with connect() as conn:
        load = conn.execute("""
            INSERT INTO ops.warehouse_load
                (source,file_name,version,dagster_run_id,started_at,rows_loaded,tables_loaded,load_reason)
            VALUES (%s,'jan',%s,'test',now(),%s,%s,%s) RETURNING load_id
        """, (plan.source, plan.incoming_revision.version,
              sum(a.expected_rows for a in plan.actions), len(plan.actions), plan.outcome)
        ).fetchone()["load_id"]
        for a in plan.actions:
            if a.action == "insert":
                _rows(conn, plan.source, a.table_name, plan.incoming_revision.version, a.expected_rows)
            writer = (a.physical_load_id or load) if a.expected_rows else None
            conn.execute("""
                INSERT INTO ops.warehouse_load_table
                VALUES (%s,%s,%s,%s,%s,%s,%s,0,%s,%s,1)
            """, (load, a.table_name, a.action, a.reason, a.previous_rows, a.expected_rows,
                  a.expected_rows, a.estimated_copies, writer))
        return load


def test_initial_requires_ready_schema_and_caller_transaction(connect):
    source = uuid4().hex
    publish(connect, source, "A", {FUND: ["id"]}, counts={FUND: 1})
    pending = dry_run(source, "01")
    with connect() as conn:
        with conn.transaction(), pytest.raises(PlanningError, match="ready schema"):
            verify_baseline(conn, pending)
        prepare_schema(conn, source, "01", "schema")
        plan = dry_run(source, "01")
        with pytest.raises(PlanningError, match="transaction"):
            verify_baseline(conn, plan)
        with conn.transaction(force_rollback=True):
            _rows(conn, source, FUND, "other", 3, period="02")
            before, = verify_baseline(conn, plan)
            assert before.verified_rows == 0 and before.supplier is None
            with pytest.raises(PhysicalRowMismatch, match="after: expected 1 rows, found 0"):
                verify_result(conn, before)
            _rows(conn, source, FUND, "A", 1)
            assert verify_result(conn, before) == 1
            with pytest.raises(PhysicalRowMismatch, match="before: expected 0 rows, found 1"):
                verify_baseline(conn, plan)
            assert conn.info.transaction_status == TransactionStatus.INTRANS
        with pytest.raises(PlanningError, match="transaction"):
            verify_result(conn, before)
        with conn.transaction():
            assert verify_baseline(conn, plan) == (before,)


def test_original_supplier_before_and_after_all_actions(connect):
    source = uuid4().hex
    initial = _plan(connect, source, "A", {k: v for k, v in ORIGINAL.items() if k != "keep"})
    writer = _confirm(connect, initial)
    added = _confirm(connect, _plan(connect, source, "B", ORIGINAL))
    stale = dry_run(source, "01")
    _confirm(connect, _plan(connect, source, "C", ORIGINAL))
    noop = dry_run(source, "01")
    incoming = {FUND: 3, "keep": 1, "empty": 0, "clear": 0, "new": 1}
    plan = _plan(connect, source, "D", incoming)
    assert plan.warehouse_revision == Revision("jan", "C")
    with connect() as conn, conn.transaction(force_rollback=True):
        for old in (initial, stale, replace(plan, warehouse_load_id=writer)):
            with pytest.raises(PlanningError, match="stale warehouse baseline"):
                verify_baseline(conn, old)
        assert verify_baseline(conn, noop) == ()
        checks = {b.action.table_name: b for b in verify_baseline(conn, plan)}
        assert {k: b.action.action for k, b in checks.items()} == {
            FUND: "replace", "keep": "reuse", "empty": "reuse", "clear": "clear",
            "gone": "remove", "new": "insert",
        }
        for name, before in checks.items():
            count = ORIGINAL.get(name, 0)
            assert before.verified_rows == count
            version, supplier = ("B", added) if name == "keep" else ("A", writer)
            assert before.supplier == (Revision("jan", version) if count else None)
            assert before.physical_load_id == (supplier if count else None)
            if before.action.action != "reuse":
                conn.execute(sql.SQL("DELETE FROM {} WHERE _period='01'").format(_table(source, name)))
                _rows(conn, source, name, "D", incoming.get(name, 0))
            assert verify_result(conn, before) == incoming.get(name, 0)
        for name, wrong in (("keep", "D"), (FUND, "A")):
            conn.execute(sql.SQL("UPDATE {} SET _source_version=%s").format(_table(source, name)),
                         (wrong,))
            with pytest.raises(PhysicalRowMismatch, match="after: .*invalid lineage [1-9]"):
                verify_result(conn, checks[name])


def test_reject_inconsistent_history_and_physical_drift(connect):
    source = uuid4().hex
    _confirm(connect, _plan(connect, source, "A", {FUND: 2}))
    plan = _plan(connect, source, "B", {FUND: 2})
    action, = plan.actions
    with connect() as conn, conn.transaction(force_rollback=True):
        for changed in (replace(action, previous_rows=1), replace(action, physical_load_id=None)):
            with pytest.raises(PlanningError, match="supplier or count"):
                verify_baseline(conn, replace(plan, actions=(changed,)))
        for actions in ((), (action, action), (replace(action, action=LoadAction.INSERT),)):
            with pytest.raises(PlanningError, match="inventory"):
                verify_baseline(conn, replace(plan, actions=actions))
        for change, error in [
            ("_source_file='wrong'", "invalid lineage 1"),
            ("_source_version='B'", "invalid lineage 1"),
            ("_period='02'", "expected 2 rows, found 1"),
        ]:
            with conn.transaction(force_rollback=True):
                table = _table(source, FUND)
                conn.execute(sql.SQL("UPDATE {} SET {} WHERE ctid=(SELECT ctid FROM {} LIMIT 1)")
                             .format(table, sql.SQL(change), table))
                with pytest.raises(PhysicalRowMismatch, match=error) as exc:
                    verify_baseline(conn, plan)
                assert f"{source}/01/{FUND} before" in str(exc.value)
                assert "private value" not in str(exc.value)
