"""Lose the client response on either side of a real PostgreSQL commit."""
from contextlib import contextmanager
from dataclasses import replace

import psycopg
import pyarrow as pa
import pytest
from psycopg import sql

from pe_platform.warehouse import load_manager as manager
from pe_platform.warehouse.load_manager import LoadBusy, LoadNotCommitted, manage_load
from pe_platform.warehouse.planner import dry_run
from pe_platform.warehouse.reconcile import PhysicalRowMismatch
from pe_platform.warehouse.recovery import RecoveryMismatch, UnresolvedLoadCommit

OLD = pa.table({"id": ["old"]})
NEW = pa.table({"id": ["new"]})


def interrupt(patch, *failures):
    execute = manager.execute_load
    pending = []

    def run(conn, prepared, run_id, *, progress):
        if len(pending) < len(failures):
            transaction = conn.transaction

            @contextmanager
            def lost():
                with transaction():
                    yield
                    failure = failures[len(pending)]
                    pending.append(progress.pending)
                    if failure == "before":
                        raise psycopg.OperationalError("lost before commit")
                conn.close()
                raise psycopg.OperationalError("lost after commit")

            conn.transaction = lost
        return execute(conn, prepared, run_id, progress=progress)

    patch.setattr(manager, "execute_load", run)
    patch.setattr(manager, "sleep", lambda _: None)
    return pending


@pytest.mark.parametrize("failures", [["before"], ["after"], ["before"] * 2 + ["after"],
                                      ["before"] * 3])
def test_attempt_budget_and_final_probe(delivery, connect, monkeypatch, failures):
    plan = delivery("A", {"fund": OLD})
    pending = interrupt(monkeypatch, *failures)
    reconcile = manager.reconcile_commit

    def probe(conn, evidence):
        assert conn.execute("SHOW transaction_read_only").fetchone()["transaction_read_only"] == "on"
        with connect() as competing, pytest.raises(LoadBusy):
            manager._lock(competing, plan.source, "01")
        return reconcile(conn, evidence)

    monkeypatch.setattr(manager, "reconcile_commit", probe)
    if failures == ["before"] * 3:
        with pytest.raises(LoadNotCommitted):
            manage_load(plan.source, "01", "last")
        assert len(pending) == 3 and dry_run(plan.source, "01").warehouse_load_id is None
        return
    result = manage_load(plan.source, "01", "run")
    assert result.recovery_probes == len(failures) and result.recovery_ms > 0
    assert result.attempts == min(len(failures) + 1, 3)
    assert result.recovered_commit == (failures[-1] == "after")
    assert (result.transaction_ms is None) == result.recovered_commit
    assert (result.load_id == pending[-1].load_id) == result.recovered_commit
    assert result.load_id == result.current_load_id and not result.superseded
    with connect() as reader:
        assert reader.execute("SELECT load_id FROM ops.warehouse_load WHERE source=%s",
                              (plan.source,)).fetchall() == [{"load_id": result.load_id}]


def test_recovered_reissue_preserves_original_supplier_and_replay(connect, delivery, monkeypatch):
    a = delivery("A", {"fund": OLD})
    first = manage_load(a.source, "01", "a")
    delivery("B", {"fund": OLD})
    pending = interrupt(monkeypatch, "after", "after")
    second = manage_load(a.source, "01", "b")
    replay = manage_load(a.source, "01", "restore", replay=a.incoming_revision)
    assert [p.load_id for p in pending] == [second.load_id, replay.load_id]
    assert replay.recovered_commit and second.recovered_commit and replay.outcome == "replay"
    with connect() as reader:
        assert reader.execute("""
            SELECT physical_load_id FROM ops.warehouse_load_table
            JOIN ops.warehouse_load USING (load_id) WHERE source=%s
        """, (a.source,)).fetchall() == [{"physical_load_id": first.load_id}] * 3


@pytest.mark.parametrize("failure", ["superseded", "drift", "busy", "offline"])
def test_interleaved_recovery(delivery, connect, monkeypatch, failure):
    source = delivery("A", {"fund": OLD}).source
    pending = interrupt(monkeypatch, "after")
    lock = manager._lock
    probes = []

    def compete(conn, *args):
        if pending and conn.execute("SHOW transaction_read_only").fetchone()["transaction_read_only"] == "on":
            probes.append(1)
            if failure == "offline":
                raise psycopg.OperationalError("offline")
            if failure == "busy" and len(probes) == 1:
                raise LoadBusy("busy")
            if failure == "superseded":
                delivery("B", {"fund": NEW})
                manage_load(source, "01", "newer")
            if failure == "drift":
                with connect() as other:
                    table = sql.Identifier("bronze", source + "__fund")
                    other.execute(sql.SQL("DELETE FROM {}").format(table))
        lock(conn, *args)

    monkeypatch.setattr(manager, "_lock", compete)
    if failure == "offline":
        with pytest.raises(UnresolvedLoadCommit) as exc:
            manage_load(source, "01", "lost")
        assert len(probes) == 3 and exc.value.load_id == pending[0].load_id
    elif failure == "drift":
        with pytest.raises(PhysicalRowMismatch):
            manage_load(source, "01", "lost")
    else:
        result = manage_load(source, "01", "lost")
        assert result.recovered_commit and result.load_id == pending[0].load_id
        assert result.current_load_id == dry_run(source, "01").warehouse_load_id
        assert result.superseded == (failure == "superseded")
        assert result.lock_conflicts == int(failure == "busy")


@pytest.mark.parametrize("field", ["run_id", "predecessor", "missing", "supplier"])
def test_conflicting_evidence_blocks_retry(delivery, monkeypatch, field):
    source = delivery("A", {"fund": OLD}).source
    manage_load(source, "01", "first")
    delivery("B", {"fund": OLD})
    interrupt(monkeypatch, "after")
    reconcile = manager.reconcile_commit

    def conflict(conn, pending):
        if field == "run_id":
            pending = replace(pending, run_id="other")
        elif field == "predecessor":
            pending = replace(pending, plan=replace(pending.plan, warehouse_load_id=None))
        else:
            item, = pending.result.actions
            action = replace(item.baseline.action, physical_load_id=0)
            wrong = replace(item, baseline=replace(item.baseline, action=action))
            result = replace(pending.result, actions=() if field == "missing" else (wrong,))
            pending = replace(pending, result=result)
        return reconcile(conn, pending)

    monkeypatch.setattr(manager, "reconcile_commit", conflict)
    with pytest.raises(RecoveryMismatch):
        manage_load(source, "01", "recover")
