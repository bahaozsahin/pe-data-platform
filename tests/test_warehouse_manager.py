from contextlib import contextmanager
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors, sql
from warehouse_fixtures import events, publish

from pe_platform import storage
from pe_platform.warehouse import manager, prepare
from pe_platform.warehouse.manager import SchemaBusy, UnresolvedCommit, manage_schema
from pe_platform.warehouse.planner import PlanningError, Revision, dry_run
from pe_platform.warehouse.prepare import CommitProgress


@pytest.fixture
def source(connect):
    name = uuid4().hex
    publish(connect, name, "A", {"fund": ["id"]})
    return name


def test_lock_budget_and_pinned_target(connect, source, monkeypatch):
    delays = []
    monkeypatch.setattr(manager, "sleep", delays.append)
    with connect() as owner:
        assert manager.try_schema_lock(owner, shared=False)
        assert dry_run(source, "01").schema.status == "changes_required"
        with pytest.raises(SchemaBusy):
            manage_schema(source, "01", "blocked")
        # Three attempts wait for the lock, with a backoff after the first two.
        backoffs = [d for d in delays if d != manager.POLL_SECONDS]
        assert len(backoffs) == 2 and 1 <= backoffs[0] <= 1.5 and 2 <= backoffs[1] <= 2.5
        assert sum(delays) - sum(backoffs) == 3 * manager.LOCK_WAIT_SECONDS
        assert not events(connect, source)

        def release(_):
            owner.close()
            publish(connect, source, "B", {"fund": ["id", "currency"]})

        monkeypatch.setattr(manager, "sleep", release)
        manage_schema(source, "01", "pinned")
    assert {e["version"] for e in events(connect, source)} == {"A"}
    manage_schema(source, "01", "latest")
    assert [e["change_type"] for e in events(connect, source)][2:] == ["add_column"]
    manage_schema(source, "01", "older", replay=Revision("jan", "A"))
    assert len(events(connect, source)) == 3


def test_reader_timeout_releases_lock_before_retry(connect, source, monkeypatch):
    manage_schema(source, "01", "first")
    publish(connect, source, "B", {"fund": ["id", "currency"]})
    with connect() as reader:
        reader.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier("bronze", source + "__fund")))

        def release(_):
            assert manager.try_schema_lock(reader, shared=False)
            reader.close()

        monkeypatch.setattr(manager, "sleep", release)
        manage_schema(source, "01", "retry")
    assert reader.closed
    assert [e["change_type"] for e in events(connect, source)][2:] == ["add_column"]


def test_second_manager_cannot_enter_between_table_commits(connect, source, monkeypatch):
    publish(connect, source, "B", {"a": ["id"], "b": ["id"]})
    build = prepare.statement
    monkeypatch.setattr(manager, "sleep", lambda _: None)

    def compete(action):
        if action.table_name == "b" and action.change_type == "create_table":
            assert len(events(connect, source)) == 2
            with pytest.raises(SchemaBusy):
                manage_schema(source, "01", "competitor")
        return build(action)

    monkeypatch.setattr(prepare, "statement", compete)
    manage_schema(source, "01", "owner")
    manage_schema(source, "01", "competitor")
    assert [e["dagster_run_id"] for e in events(connect, source)] == ["owner"] * 4


def disconnect(monkeypatch, connect, failures):
    """Interrupt real table transactions immediately before or after COMMIT."""
    def session(**kwargs):
        conn = connect(**kwargs)
        transaction = conn.transaction

        @contextmanager
        def interrupted():
            with transaction() as tx:
                yield tx
                settings = conn.execute("SHOW transaction_read_only").fetchone()
                if not failures or settings["transaction_read_only"] == "on":
                    return
                failure = failures.pop(0)
                if failure == "before":
                    raise psycopg.OperationalError("lost before commit")
            if failure == "after":
                conn.close()
                raise psycopg.OperationalError("lost acknowledgement")

        conn.transaction = interrupted
        return conn

    monkeypatch.setattr(storage, "warehouse", session)
    monkeypatch.setattr(manager, "sleep", lambda _: None)


@pytest.mark.parametrize("failure", ["before", "after"])
def test_reconcile_second_table_without_repeating_it(connect, source, monkeypatch, failure):
    publish(connect, source, "B", {"a": ["id"], "b": ["id"], "c": ["id"]})
    failures = [None, failure]
    disconnect(monkeypatch, connect, failures)
    manage_schema(source, "01", "recover")
    assert not failures
    assert [(e["table_name"], e["change_type"]) for e in events(connect, source)] == [
        (table, change) for table in "abc" for change in ("create_table", "create_index")]


def test_another_run_can_finish_during_backoff(connect, source, monkeypatch):
    disconnect(monkeypatch, connect, ["before"])
    monkeypatch.setattr(manager, "sleep", lambda _: manage_schema(source, "01", "other"))
    manage_schema(source, "01", "interrupted")
    assert [e["dagster_run_id"] for e in events(connect, source)] == ["other", "other"]


def test_lost_acknowledgement_with_drift_blocks_recovery(connect, source, monkeypatch):
    disconnect(monkeypatch, connect, ["after"])

    def drift(_):
        with connect() as conn:
            conn.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier("bronze", source + "__fund")))

    monkeypatch.setattr(manager, "sleep", drift)
    with pytest.raises(PlanningError, match="missing_table"):
        manage_schema(source, "01", "drift")
    assert len(events(connect, source)) == 2


def test_last_attempt_allows_only_read_only_reconciliation(connect, source, monkeypatch):
    failures = ["before", "before", "after"]
    disconnect(monkeypatch, connect, failures)
    manage_schema(source, "01", "recover")
    assert not failures and len(events(connect, source)) == 2
    publish(connect, source, "B", {"fund": ["id", "x"]})
    disconnect(monkeypatch, connect, ["before"] * 3)
    with pytest.raises(PlanningError, match="Final schema verification"):
        manage_schema(source, "01", "exhausted")
    assert len(events(connect, source)) == 2


def test_unreachable_database_after_commit(connect, source, monkeypatch):
    disconnect(monkeypatch, connect, ["after"])

    def unreachable(**kwargs):
        raise psycopg.OperationalError("offline")

    monkeypatch.setattr(manager, "sleep", lambda _: monkeypatch.setattr(storage, "warehouse", unreachable))
    with pytest.raises(UnresolvedCommit, match="unverified events"):
        manage_schema(source, "01", "unresolved")
    assert len(events(connect, source)) == 2


def test_fail_closed():
    with pytest.raises(PlanningError, match="Partial"):
        manager._reconcile(CommitProgress(pending=(1, 2)), {1})
    for error in (errors.QueryCanceled, errors.CheckViolation, errors.InsufficientPrivilege):
        assert not manager.retryable(error())
    for error in (errors.SerializationFailure, errors.DeadlockDetected, errors.LockNotAvailable):
        assert manager.retryable(error())
