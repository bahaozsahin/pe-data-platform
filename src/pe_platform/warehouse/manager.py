"""Serialize bronze schema preparation and reconcile commits on fresh sessions."""
from time import sleep

import psycopg

from pe_platform import storage
from pe_platform.warehouse.planner import PlanningError, Revision, latest_revision, plan_load
from pe_platform.warehouse.prepare import CommitProgress, prepare_schema
from pe_platform.warehouse.retry import MAX_ATTEMPTS, Busy, backoff, retryable

LOCK_WAIT_SECONDS = 20  # Per attempt. The slowest real load held the lock for 10 seconds.
POLL_SECONDS = 0.25


def try_schema_lock(conn, *, shared: bool) -> bool:
    """Hold the bronze namespace for DDL (exclusive) or loading (shared) until close."""
    query = (
        "SELECT pg_try_advisory_lock_shared(hashtextextended(%s, 0)) AS acquired"
        if shared else "SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS acquired"
    )
    return conn.execute(query, ("warehouse:bronze:schema",)).fetchone()["acquired"]


def wait_for_schema_lock(conn, *, shared: bool) -> bool:
    """Poll, because a queued exclusive request would make every new loader fail."""
    for _ in range(round(LOCK_WAIT_SECONDS / POLL_SECONDS)):
        if try_schema_lock(conn, shared=shared):
            return True
        sleep(POLL_SECONDS)
    return False


class SchemaBusy(Busy):
    """A load or another schema manager holds the session lock."""


class UnresolvedCommit(RuntimeError):
    """The manager could not verify an interrupted commit."""


def _events(conn, source, target, run_id) -> set[int]:
    return {e["change_id"] for e in conn.execute("""
        SELECT change_id FROM ops.warehouse_schema_change
        WHERE source=%s AND file_name=%s AND version=%s AND dagster_run_id=%s
    """, (source, target.file_name, target.version, run_id))}


def _reconcile(progress: CommitProgress, durable: set[int]) -> None:
    """All or none of a table's events can survive a lost acknowledgement."""
    if not progress.confirmed <= durable:
        raise PlanningError("Missing previously confirmed schema events")
    found = durable.intersection(progress.pending)
    if found and len(found) != len(progress.pending):
        raise PlanningError(f"Partial schema commit evidence for {progress.pending}")
    progress.confirmed.update(found)
    progress.pending = ()


def manage_schema(
    source: str, period: str, run_id: str, *, replay: Revision | None = None,
) -> None:
    """Prepare one pinned delivery. Each attempt owns a dedicated, disposable session.

    Every change is recorded in ops.warehouse_schema_change.
    """
    if not run_id.strip():
        raise ValueError("Schema preparation requires a run ID")
    progress = CommitProgress()
    target = replay
    for attempt in range(1, MAX_ATTEMPTS + 2):
        probe = attempt > MAX_ATTEMPTS
        try:
            with storage.warehouse(connect_timeout=5) as conn:
                conn.autocommit = True
                conn.execute("SET statement_timeout = '30s'")
                conn.execute("SET lock_timeout = '2s'")
                if probe:
                    conn.execute("SET default_transaction_read_only = on")
                target = target or latest_revision(conn, source, period)
                if not wait_for_schema_lock(conn, shared=False):
                    raise SchemaBusy(f"Bronze schema busy for {source}/{period}")
                if progress.pending or progress.confirmed:
                    _reconcile(progress, _events(conn, source, target, run_id))
                # The executor checks the entire catalog against history before any DDL.
                if not probe:
                    prepare_schema(conn, source, period, run_id, replay=target, progress=progress)
                final = plan_load(conn, source, period, replay=target).schema
                if final.status != "ready":
                    raise PlanningError(f"Final schema verification failed: {final}")
                _reconcile(progress, _events(conn, source, target, run_id))
                return
        except (SchemaBusy, psycopg.Error) as exc:
            if probe or not retryable(exc):
                if progress.pending:
                    raise UnresolvedCommit(f"{run_id} {source}/{period} {target}: "
                                           f"unverified events {progress.pending}") from exc
                raise
            if attempt == MAX_ATTEMPTS:
                if progress.pending:
                    continue  # One final read-only pass, never a fourth write attempt.
                raise
            # The failed session has closed and released its lock before backoff.
            sleep(backoff(attempt))
