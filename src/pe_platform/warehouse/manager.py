"""Serialize bronze schema preparation and reconcile commits on fresh sessions."""
from collections import Counter
from dataclasses import dataclass
from time import monotonic, sleep

import psycopg

from pe_platform import storage
from pe_platform.warehouse.planner import PlanningError, Revision, latest_revision, plan_load
from pe_platform.warehouse.prepare import CommitProgress, prepare_schema
from pe_platform.warehouse.retry import MAX_ATTEMPTS, Busy, backoff, retryable


def try_schema_lock(conn, *, shared: bool) -> bool:
    """Hold the bronze namespace for DDL (exclusive) or loading (shared) until close."""
    query = (
        "SELECT pg_try_advisory_lock_shared(hashtextextended(%s, 0)) AS acquired"
        if shared else "SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS acquired"
    )
    return conn.execute(query, ("warehouse:bronze:schema",)).fetchone()["acquired"]


class SchemaBusy(Busy):
    """Another schema manager holds the session lock."""


class UnresolvedCommit(RuntimeError):
    """The manager could not verify an interrupted commit."""


@dataclass(frozen=True)
class SchemaResult:
    revision: Revision
    replay: bool
    tables_inspected: int
    event_ids: tuple[int, ...]
    tables_created: int
    columns_added: int
    indexes_created: int
    ddl_ms: int
    attempts: int
    lock_conflicts: int
    retry_delay_ms: int
    reconciled_commits: int
    elapsed_ms: int

    @property
    def retries(self) -> int:
        return self.attempts - 1

    @property
    def status(self) -> str:
        return "prepared" if self.event_ids else "noop"


def _events(conn, source, target, run_id):
    return conn.execute("""
        SELECT change_id, change_type, duration_ms FROM ops.warehouse_schema_change
        WHERE source=%s AND file_name=%s AND version=%s AND dagster_run_id=%s
        ORDER BY change_id
    """, (source, target.file_name, target.version, run_id)).fetchall()


def _reconcile(progress: CommitProgress, events) -> bool:
    """All or none of a table's events can survive a lost acknowledgement."""
    durable = {e["change_id"] for e in events}
    if not progress.confirmed <= durable:
        raise PlanningError("Missing previously confirmed schema events")
    found = durable.intersection(progress.pending)
    if found and len(found) != len(progress.pending):
        raise PlanningError(f"Partial schema commit evidence for {progress.pending}")
    progress.confirmed.update(found)
    progress.pending = ()
    return bool(found)


def manage_schema(
    source: str, period: str, run_id: str, *, replay: Revision | None = None,
) -> SchemaResult:
    """Prepare one pinned delivery. Each attempt owns a dedicated, disposable session."""
    if not run_id.strip():
        raise ValueError("Schema preparation requires a run ID")
    start = monotonic()
    progress = CommitProgress()
    target = replay
    conflicts = recovered = 0
    delay = 0.0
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
                if not try_schema_lock(conn, shared=False):
                    raise SchemaBusy(f"Bronze schema busy for {source}/{period}")
                if progress.pending or progress.confirmed:
                    recovered += _reconcile(progress, _events(conn, source, target, run_id))
                # The executor checks the entire catalog against history before any DDL.
                if not probe:
                    prepare_schema(conn, source, period, run_id, replay=target, progress=progress)
                final = plan_load(conn, source, period, replay=target).schema
                if final.status != "ready":
                    raise PlanningError(f"Final schema verification failed: {final}")
                events = _events(conn, source, target, run_id)
                _reconcile(progress, events)
                break
        except (SchemaBusy, psycopg.Error) as exc:
            if isinstance(exc, SchemaBusy) or getattr(exc, "sqlstate", None) == "55P03":
                conflicts += 1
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
            wait = backoff(attempt)
            sleep(wait)
            delay += wait

    counts = Counter(e["change_type"] for e in events)
    return SchemaResult(
        revision=target, replay=replay is not None, tables_inspected=final.tables_inspected,
        event_ids=tuple(e["change_id"] for e in events), tables_created=counts["create_table"],
        columns_added=counts["add_column"], indexes_created=counts["create_index"],
        ddl_ms=sum(e["duration_ms"] for e in events), attempts=min(attempt, MAX_ATTEMPTS),
        lock_conflicts=conflicts, retry_delay_ms=round(delay * 1000),
        reconciled_commits=recovered, elapsed_ms=round((monotonic() - start) * 1000),
    )
