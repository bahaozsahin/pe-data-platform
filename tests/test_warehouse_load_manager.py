"""Coordinate real PostgreSQL sessions at deterministic points in a load."""
from contextlib import contextmanager

import psycopg
import pyarrow as pa
import pytest
from psycopg import errors, sql

from pe_platform import storage
from pe_platform.warehouse import load_manager as manager
from pe_platform.warehouse import manager as schema_manager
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

    def commit(conn, *args, **kwargs):
        assert conn is sessions[-1]
        assert conn.execute("SHOW statement_timeout").fetchone()["statement_timeout"] == "45s"
        result = execute(conn, *args, **kwargs)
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
def test_contention_closes_session_without_any_writes(connect, delivery, schema, monkeypatch):
    source = delivery("A", {"fund": OLD}).source
    delays, polls = [], []
    monkeypatch.setattr(manager, "sleep", delays.append)
    monkeypatch.setattr(schema_manager, "sleep", polls.append)
    with connect() as owner:
        if schema:
            assert try_schema_lock(owner, shared=False)
        else:
            manager._lock(owner, source, "01")
        with pytest.raises(LoadBusy, match="schema busy" if schema else "period busy") as exc:
            manage_load(source, "01", "blocked")
        assert "3 attempts, 3 lock conflicts" in exc.value.__notes__[0]
        assert len(delays) == 2 and 1 <= delays[0] <= 1.5 and 2 <= delays[1] <= 2.5
        assert sum(polls) == (3 * schema_manager.LOCK_WAIT_SECONDS if schema else 0)
        assert dry_run(source, "01").outcome == "initial"
    with connect() as other:
        assert try_schema_lock(other, shared=False)
    assert manage_load(source, "01", "next").outcome == "initial"


def test_new_tables_wait_for_a_running_load(connect, delivery, monkeypatch):
    source = delivery("A", {"fund": OLD}, prepare=False).source
    polls = []
    with connect() as running:
        manager._lock(running, "another", "01")

        def finish(seconds):
            polls.append(seconds)
            if len(polls) == 40:  # Ten seconds, like the slowest real load.
                running.close()

        monkeypatch.setattr(schema_manager, "sleep", finish)
        result = manage_load(source, "01", "patient")
    assert len(polls) == 40 and (result.outcome, result.attempts) == ("initial", 1)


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
    assert (result.attempts, result.replans, result.retry_delay_ms) == (2, 1, 0)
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


def test_busy_then_replan_uses_one_budget(connect, delivery, monkeypatch):
    source = delivery("A", {"fund": OLD}).source
    delays = []
    with connect() as owner:
        manager._lock(owner, source, "01")

        def release(delay):
            delays.append(delay)
            owner.close()
            with connect() as other:
                assert try_schema_lock(other, shared=False)
                manager._lock(other, source, "01")
            _during_preparation(monkeypatch, lambda: delivery("B", {"fund": NEW}))

        monkeypatch.setattr(manager, "sleep", release)
        result = manage_load(source, "01", "run")
    assert (result.attempts, result.retries, result.lock_conflicts, result.replans) == (3, 2, 1, 1)
    assert len(delays) == 1 and result.retry_delay_ms == round(delays[0] * 1000)
    assert result.revision.version == "B" and result.rows_copied == result.verified_rows == 1
    assert result.rows_deleted == result.tables_reused == 0
    assert result.tables_verified == 1 and result.tables_replaced == 0
    assert result.elapsed_ms >= result.preparation_ms + result.transaction_ms


@pytest.mark.parametrize("error", [errors.DeadlockDetected, errors.SerializationFailure,
                                  errors.LockNotAvailable, psycopg.OperationalError])
def test_transient_failure_rolls_back_before_retry(delivery, monkeypatch, error):
    from pe_platform.warehouse import audit

    plan = delivery("A", {"fund": OLD})
    record = audit.record_load
    candidates = []

    def interrupt(*args):
        candidates.append(record(*args))
        if len(candidates) == 1:
            raise error()
        return candidates[-1]

    def backoff(_):
        assert dry_run(plan.source, "01").warehouse_load_id is None

    monkeypatch.setattr(audit, "record_load", interrupt)
    monkeypatch.setattr(manager, "sleep", backoff)
    result = manage_load(plan.source, "01", "retry", replay=plan.incoming_revision)
    assert result.outcome == "replay" and result.load_id == candidates[1]
    assert result.attempts == 2 and result.lock_conflicts == int(error is errors.LockNotAvailable)


@pytest.mark.parametrize("failure", ["schema", "timeout", "cleanup"])
def test_no_outer_retry_on_exhaustion_timeout_or_possible_commit(delivery, monkeypatch, failure):
    plan = delivery("A", {"fund": OLD}, prepare=failure != "schema")
    monkeypatch.setattr(manager, "sleep", lambda _: pytest.fail("unsafe retry"))
    execute = manager.execute_load

    def interrupt(conn, *args, **kwargs):
        if failure == "timeout":
            raise errors.QueryCanceled()
        return execute(conn, *args, **kwargs)

    def exhausted(*args, **kwargs):
        raise errors.LockNotAvailable()

    session = manager._session

    @contextmanager
    def cleanup(*args):
        with session(*args) as conn:
            yield conn
        if failure == "cleanup" and dry_run(plan.source, "01").warehouse_load_id:
            raise psycopg.OperationalError("session cleanup")

    monkeypatch.setattr(manager, "_session", cleanup)
    monkeypatch.setattr(manager, "execute_load", interrupt)
    monkeypatch.setattr(manager, "manage_schema", exhausted)
    expected = {"schema": errors.LockNotAvailable, "timeout": errors.QueryCanceled,
                "cleanup": psycopg.OperationalError}
    with pytest.raises(expected[failure]):
        manage_load(plan.source, "01", "run", replay=plan.incoming_revision)
    visible = dry_run(plan.source, "01").warehouse_load_id
    assert bool(visible) == (failure == "cleanup")
