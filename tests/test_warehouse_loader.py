from contextlib import contextmanager
from dataclasses import replace

import psycopg
import pyarrow as pa
import pytest
from psycopg import errors, sql

from pe_platform.warehouse import audit, loader, writer
from pe_platform.warehouse.inputs import prepare_inputs
from pe_platform.warehouse.planner import PlanningError, dry_run

OLD = pa.table({"id": ["old"]})
NEW = pa.table({"id": ["new"]})


def _load(connect, plan):
    with prepare_inputs(plan) as prepared, connect() as conn:
        return loader.execute_load(conn, prepared, "run")


def _snapshot(conn, source):
    return conn.execute(sql.SQL("""
        SELECT id, _source_version, load_id, confirmed_version, physical_load_id,
               (SELECT count(*) FROM ops.warehouse_load WHERE source=%s) AS loads
        FROM {} CROSS JOIN ops.current_warehouse_table
        WHERE source=%s AND table_name='fund' AND period=_period
    """).format(sql.Identifier("bronze", f"{source}__fund")), (source, source)).fetchall()


def test_revision_history_and_explicit_replays(connect, delivery):
    original = {"fund": OLD, "keep": OLD, "gone": OLD, "clear": OLD}
    plan = delivery("A", original)
    first = _load(connect, plan)
    noop = _load(connect, dry_run(plan.source, "01"))
    assert noop.outcome == "noop" and noop.load_id is None and not noop.actions
    second = _load(connect, delivery("B", original))
    third = _load(connect, delivery("C", original, rejects={"fund": [["bad", "row"]]}))
    for confirmation in (second, third):
        assert confirmation.outcome == "revision"
        assert all(r.rows_deleted == r.rows_copied == 0 for r in confirmation.actions)
    incoming = {"fund": NEW, "keep": OLD, "add": NEW, "clear": OLD.slice(0, 0)}
    fourth = _load(connect, delivery("D", incoming))
    assert fourth.transaction_ms >= fourth.writer_ms + fourth.audit_ms > 0
    with connect() as conn:
        parents = conn.execute("""
            SELECT * FROM ops.warehouse_load WHERE source=%s ORDER BY load_id
        """, (plan.source,)).fetchall()
        assert [p["load_id"] for p in parents] == [r.load_id for r in (first, second, third, fourth)]
        assert all(p["started_at"] <= p["completed_at"] and p["dagster_run_id"] == "run"
                   for p in parents)
        assert (parents[-1]["tables_loaded"], parents[-1]["rows_loaded"]) == (4, 3)
        assert conn.execute("""
            SELECT action_reason, physical_load_id FROM ops.warehouse_load_table
            WHERE load_id=%s AND table_name='fund'
        """, (third.load_id,)).fetchone() == {
            "action_reason": "rejects_only", "physical_load_id": first.load_id,
        }
        rows = conn.execute("SELECT * FROM ops.warehouse_load_table WHERE load_id=%s",
                            (fourth.load_id,)).fetchall()
        assert {r["table_name"]: (r["action"], r["physical_load_id"]) for r in rows} == {
            "fund": ("replace", fourth.load_id), "keep": ("reuse", first.load_id),
            "clear": ("clear", None), "gone": ("remove", None), "add": ("insert", fourth.load_id),
        }

    replay = _load(connect, dry_run(plan.source, "01", replay=plan.incoming_revision))
    again = _load(connect, dry_run(plan.source, "01", replay=plan.incoming_revision))
    assert replay.outcome == again.outcome == "replay"
    assert replay.load_id != again.load_id and not sum(r.rows_copied for r in again.actions)
    with connect() as reader:
        row, = _snapshot(reader, plan.source)
        assert row["id"] == "old" and row["loads"] == 6
        assert (row["load_id"], row["physical_load_id"]) == (again.load_id, replay.load_id)


@pytest.mark.parametrize("failure", [
    "bronze_rows", "bronze_table_count", "missing", "count", "parent", "supplier", "deferred",
])
def test_failure_restores_rows_and_audit(connect, delivery, monkeypatch, failure):
    _load(connect, delivery("A", {"fund": OLD}))
    plan = delivery("B", {"fund": NEW})
    with connect() as reader, connect() as conn, prepare_inputs(plan) as prepared:
        reader.autocommit = True
        old = _snapshot(reader, plan.source)
        assert old[0]["id"] == "old"
        error = audit.AuditMismatch
        if failure.startswith("bronze"):
            reader.execute(sql.SQL("""
                UPDATE ops.ingestion_file SET {}=2 WHERE source=%s AND version='B'
            """).format(sql.Identifier(failure)), (plan.source,))
        elif failure in ("missing", "count"):
            write = writer.write_period

            def corrupt(*args):
                result, = write(*args)
                return () if failure == "missing" else (replace(result, rows_copied=0),)

            monkeypatch.setattr(writer, "write_period", corrupt)
        elif failure == "supplier":
            values = audit._action_values
            monkeypatch.setattr(audit, "_action_values",
                                lambda *args: (*values(*args)[:-2], None, 0))
            error = errors.CheckViolation
        else:
            execute = conn.execute

            def skip(query, *args, **kwargs):
                if failure == "parent" and "INSERT INTO ops.warehouse_load" in str(query):
                    return execute("SELECT 1 WHERE false")
                if failure == "deferred" and "INSERT INTO ops.warehouse_load_table" in str(query):
                    return execute("SELECT 1")
                return execute(query, *args, **kwargs)

            monkeypatch.setattr(conn, "execute", skip)
            if failure == "deferred":
                error = errors.CheckViolation
        progress = loader.LoadCommitProgress()
        with pytest.raises(error):
            loader.execute_load(conn, prepared, "test", progress=progress)
        assert progress.pending_load_id is None
        assert _snapshot(reader, plan.source) == old


def test_transaction_boundary_and_unacknowledged_commit(connect, delivery, monkeypatch):
    plan = delivery("A", {"fund": OLD})
    with connect() as conn, prepare_inputs(plan) as prepared:
        with pytest.raises(ValueError, match="run ID"):
            loader.execute_load(conn, prepared, " ")
        with conn.transaction(), pytest.raises(PlanningError, match="idle"):
            loader.execute_load(conn, prepared, "run")
        transaction = conn.transaction

        @contextmanager
        def lost_reply():
            with transaction():
                yield
            raise psycopg.OperationalError("lost acknowledgement")

        monkeypatch.setattr(conn, "transaction", lost_reply)
        progress = loader.LoadCommitProgress()
        for _ in range(2):
            with pytest.raises(loader.UncertainLoadCommit) as exc:
                loader.execute_load(conn, prepared, "run", progress=progress)
            assert progress.pending_load_id == exc.value.load_id
        with connect() as reader:
            row, = _snapshot(reader, plan.source)
            assert row["loads"] == 1 and row["load_id"] == progress.pending_load_id
