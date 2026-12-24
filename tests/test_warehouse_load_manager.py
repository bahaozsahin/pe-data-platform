"""Coordinate real PostgreSQL sessions at deterministic points in a load."""
from contextlib import contextmanager

import pyarrow as pa
import pytest
from psycopg import sql

from pe_platform import storage
from pe_platform.warehouse import load_manager as manager
from pe_platform.warehouse.load_manager import LoadBusy, manage_load
from pe_platform.warehouse.manager import try_schema_lock
from pe_platform.warehouse.planner import PlanningError, dry_run

OLD = pa.table({"id": ["old"]})
NEW = pa.table({"id": ["new"]})


def _during_preparation(monkeypatch, callback):
    """Interleave a publication or competing load before the caller can take locks."""
    prepare = manager.prepare_inputs
    paths = []

    @contextmanager
    def interleave(plan):
        with prepare(plan) as inputs:
            paths.append(dict(inputs.files))
            if len(paths) == 1:
                callback()
            yield inputs

    monkeypatch.setattr(manager, "prepare_inputs", interleave)
    return paths


def test_locks_cover_replan_and_commit_without_blocking_other_periods(
    connect, delivery, monkeypatch,
):
    source = delivery("A", {"fund": OLD}).source
    original = manager.plan_load
    sessions = []

    def check_locks():
        with connect() as other:
            assert not try_schema_lock(other, shared=False)
            with pytest.raises(LoadBusy, match="period busy"):
                manager._lock(other, source, "01")
            manager._lock(other, source, "02")
            manager._lock(other, "another", "01")

    def plan(conn, *args, **kwargs):
        if sessions:
            check_locks()
        sessions.append(conn)
        return original(conn, *args, **kwargs)

    execute = manager.execute_load

    def commit(conn, *args):
        assert conn is sessions[-1]
        assert conn.execute("SHOW statement_timeout").fetchone()["statement_timeout"] == "45s"
        result = execute(conn, *args)
        check_locks()
        return result

    monkeypatch.setattr(manager, "plan_load", plan)
    monkeypatch.setattr(manager, "execute_load", commit)
    result = manage_load(source, "01", "owner", statement_timeout_ms=45_000)
    assert result.outcome == "initial" and len(sessions) == 2
    assert all(c.closed for c in sessions)
    with connect() as other:
        assert try_schema_lock(other, shared=False)


@pytest.mark.parametrize("schema", [True, False])
def test_contention_closes_session_without_any_writes(connect, delivery, schema):
    source = delivery("A", {"fund": OLD}).source
    with connect() as owner:
        if schema:
            assert try_schema_lock(owner, shared=False)
        else:
            manager._lock(owner, source, "01")
        with pytest.raises(LoadBusy, match="schema busy" if schema else "period busy"):
            manage_load(source, "01", "blocked")
        assert dry_run(source, "01").outcome == "initial"
    with connect() as other:
        assert try_schema_lock(other, shared=False)
    assert manage_load(source, "01", "next").outcome == "initial"


def test_new_publication_needs_ddl_and_fresh_files(connect, delivery, monkeypatch):
    first = delivery("A", {"fund": OLD}, prepare=False)
    new = NEW.append_column("currency", pa.array(["EUR"]))

    def publish():
        with connect() as other:
            assert try_schema_lock(other, shared=False)
        delivery("B", {"fund": new}, prepare=False)

    paths = _during_preparation(monkeypatch, publish)
    result = manage_load(first.source, "01", "latest")
    assert result.outcome == "initial" and len(paths) == 2
    assert all(not files["fund"].exists() for files in paths)
    with connect() as conn:
        table = sql.Identifier("bronze", first.source + "__fund")
        row = conn.execute(sql.SQL("SELECT id, currency, _source_version FROM {}").format(table))
        assert row.fetchall() == [{"id": "new", "currency": "EUR", "_source_version": "B"}]
        assert conn.execute("SELECT version FROM ops.warehouse_load WHERE source=%s",
                            (first.source,)).fetchall() == [{"version": "B"}]


def test_competitor_finished_during_download_becomes_noop(connect, delivery, monkeypatch):
    source = delivery("A", {"fund": OLD}).source
    paths = _during_preparation(monkeypatch, lambda: manage_load(source, "01", "winner"))
    result = manage_load(source, "01", "late")
    assert result.outcome == "noop" and result.load_id is None and len(paths) == 2
    monkeypatch.setattr(storage, "s3_client", lambda: pytest.fail("unexpected download"))
    assert manage_load(source, "01", "again").outcome == "noop"
    with connect() as conn:
        assert conn.execute("SELECT dagster_run_id FROM ops.warehouse_load WHERE source=%s",
                            (source,)).fetchall() == [{"dagster_run_id": "winner"}]


def test_replay_reuses_subset_against_new_baseline(delivery, monkeypatch):
    first = delivery("A", {"fund": OLD, "keep": OLD})
    delivery("B", {"fund": NEW, "keep": OLD})
    paths = _during_preparation(monkeypatch, lambda: manage_load(first.source, "01", "latest"))
    result = manage_load(first.source, "01", "restore", replay=first.incoming_revision)
    assert result.outcome == "replay" and len(paths) == 2  # one preparation per caller
    assert [r.baseline.action.action for r in result.actions] == ["replace", "reuse"]
    assert dry_run(first.source, "01").warehouse_revision == first.incoming_revision


def test_replay_by_competitor_makes_another_file_required(delivery, monkeypatch):
    first = delivery("A", {"fund": OLD, "keep": OLD})
    delivery("B", {"fund": OLD, "keep": NEW})
    manage_load(first.source, "01", "baseline")
    delivery("C", {"fund": NEW, "keep": NEW})

    def replay():
        manage_load(first.source, "01", "restore", replay=first.incoming_revision)

    paths = _during_preparation(monkeypatch, replay)
    result = manage_load(first.source, "01", "latest")
    assert [set(files) for files in paths] == [{"fund"}, {"keep"}, {"fund", "keep"}]
    assert sum(r.rows_copied for r in result.actions) == 2


def test_churning_target_stops_before_any_write(delivery, monkeypatch):
    source = delivery("A", {"fund": OLD}).source
    prepare = manager.prepare_inputs
    versions = iter("BCD")

    @contextmanager
    def publish(plan):
        with prepare(plan) as prepared:
            delivery(next(versions), {"fund": NEW}, prepare=False)
            yield prepared

    monkeypatch.setattr(manager, "prepare_inputs", publish)
    with pytest.raises(PlanningError, match="3 passes"):
        manage_load(source, "01", "churn")
    assert dry_run(source, "01").warehouse_load_id is None


def test_drift_during_download_stops_and_releases_both_locks(connect, delivery, monkeypatch):
    source = delivery("A", {"fund": OLD}).source

    def drift():
        with connect() as conn:
            table = sql.Identifier("bronze", source + "__fund")
            conn.execute(sql.SQL("ALTER TABLE {} ADD COLUMN rogue text").format(table))

    paths = _during_preparation(monkeypatch, drift)
    with pytest.raises(PlanningError, match="column_drift"):
        manage_load(source, "01", "blocked")
    assert len(paths) == 1 and not paths[0]["fund"].exists()
    assert dry_run(source, "01").warehouse_load_id is None
    with connect() as other:
        assert try_schema_lock(other, shared=False)
        manager._lock(other, source, "01")
