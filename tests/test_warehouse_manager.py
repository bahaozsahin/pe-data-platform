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
        assert owner.execute(manager._LOCK).fetchone()["acquired"]
        assert dry_run(source, "01").schema.status == "changes_required"
        with pytest.raises(SchemaBusy):
            manage_schema(source, "01", "blocked")
        assert len(delays) == 2 and 1 <= delays[0] <= 1.5 and 2 <= delays[1] <= 2.5
        assert not events(connect, source)

        def release(_):
            owner.close()
            publish(connect, source, "B", {"fund": ["id", "currency"]})

        monkeypatch.setattr(manager, "sleep", release)
        result = manage_schema(source, "01", "pinned")
    assert result.revision == Revision("jan", "A") and not result.replay
    assert result.attempts == 2 and result.lock_conflicts == 1
    assert {e["version"] for e in events(connect, source)} == {"A"}
    assert manage_schema(source, "01", "latest").columns_added == 1
    replay = manage_schema(source, "01", "older", replay=result.revision)
    assert replay.replay and not replay.event_ids


def test_reader_timeout_releases_lock_before_retry(connect, source, monkeypatch):
    manage_schema(source, "01", "first")
    publish(connect, source, "B", {"fund": ["id", "currency"]})
    with connect() as reader:
        reader.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier("bronze", source + "__fund")))

        def release(_):
            assert reader.execute(manager._LOCK).fetchone()["acquired"]
            reader.close()

        monkeypatch.setattr(manager, "sleep", release)
        result = manage_schema(source, "01", "retry")
    assert result.lock_conflicts == 1 and result.columns_added == 1
    assert len(result.event_ids) == 1 and len(events(connect, source)) == 3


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
    assert len(manage_schema(source, "01", "owner").event_ids) == 4
    assert not manage_schema(source, "01", "competitor").event_ids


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
def test_reconcile_second_table_and_count_the_entire_run(connect, source, monkeypatch, failure):
    publish(connect, source, "B", {"a": ["id"], "b": ["id"], "c": ["id"]})
    disconnect(monkeypatch, connect, [None, failure])
    result = manage_schema(source, "01", "recover")
    audit = events(connect, source)
    assert result.attempts == 2 and result.reconciled_commits == int(failure == "after")
    assert result.tables_created == result.indexes_created == 3
    assert result.event_ids == tuple(e["change_id"] for e in audit)
    assert result.ddl_ms == sum(e["duration_ms"] for e in audit)


def test_another_run_can_finish_during_backoff(connect, source, monkeypatch):
    disconnect(monkeypatch, connect, ["before"])
    monkeypatch.setattr(manager, "sleep", lambda _: manage_schema(source, "01", "other"))
    result = manage_schema(source, "01", "interrupted")
    assert result.attempts == 2 and not result.event_ids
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
    disconnect(monkeypatch, connect, ["before", "before", "after"])
    result = manage_schema(source, "01", "recover")
    assert result.attempts == 3 and result.reconciled_commits == 1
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
        manager._reconcile(CommitProgress(pending=(1, 2)), [{"change_id": 1}])
    for error in (errors.QueryCanceled, errors.CheckViolation, errors.InsufficientPrivilege):
        assert not manager._retryable(error())
    for error in (errors.SerializationFailure, errors.DeadlockDetected, errors.LockNotAvailable):
        assert manager._retryable(error())
