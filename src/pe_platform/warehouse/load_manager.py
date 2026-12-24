"""Prepare outside the locks, then run one authoritative source-period plan."""
from contextlib import contextmanager
from dataclasses import dataclass
from time import monotonic, sleep

import psycopg

from pe_platform import storage
from pe_platform.warehouse.inputs import prepare_inputs
from pe_platform.warehouse.loader import LoadResult, execute_load
from pe_platform.warehouse.manager import manage_schema, try_schema_lock
from pe_platform.warehouse.planner import PlanningError, Revision, plan_load
from pe_platform.warehouse.retry import MAX_ATTEMPTS, Busy, backoff, retryable


class LoadBusy(Busy):
    """A schema change or another period writer prevented immediate acquisition."""


@dataclass(frozen=True)
class ManagedLoadResult(LoadResult):
    source: str
    period: str
    revision: Revision
    attempts: int
    lock_conflicts: int
    replans: int
    retry_delay_ms: int
    preparation_ms: float
    elapsed_ms: float

    @property
    def retries(self) -> int:
        return self.attempts - 1

    @property
    def rows_deleted(self) -> int:
        return sum(a.rows_deleted for a in self.actions)

    @property
    def rows_copied(self) -> int:
        return sum(a.rows_copied for a in self.actions)

    @property
    def tables_reused(self) -> int:
        return sum(a.baseline.action.action == "reuse" for a in self.actions)

    @property
    def tables_replaced(self) -> int:
        return sum(a.baseline.action.action == "replace" for a in self.actions)

    @property
    def tables_verified(self) -> int:
        return len(self.actions)

    @property
    def verified_rows(self) -> int:
        return sum(a.verified_rows for a in self.actions)


@contextmanager
def _session(statement_timeout_ms: int):
    # Session locks span the read-only planning snapshot and the separate data transaction.
    with storage.warehouse(connect_timeout=5) as conn:
        conn.autocommit = True
        conn.execute("SET lock_timeout = '2s'")
        conn.execute("SELECT set_config('statement_timeout', %s, false)",
                     (str(statement_timeout_ms),))
        yield conn


def _lock(conn, source: str, period: str) -> None:
    if not try_schema_lock(conn, shared=True):
        raise LoadBusy(f"Bronze schema busy for {source}/{period}")
    acquired = conn.execute(
        "SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS acquired",
        (f"warehouse:bronze:load:{source}:{period}",),
    ).fetchone()["acquired"]
    if not acquired:
        raise LoadBusy(f"Warehouse period busy for {source}/{period}")


def manage_load(
    source: str, period: str, run_id: str, *, replay: Revision | None = None,
    statement_timeout_ms: int = 120_000,
) -> ManagedLoadResult:
    """Share three attempts across changing plans and transient database failures."""
    if not run_id.strip():
        raise ValueError("Period loading requires a run ID")
    if type(statement_timeout_ms) is not int or statement_timeout_ms <= 0:
        raise ValueError("Expected a positive statement timeout in milliseconds")
    start = monotonic()
    conflicts = replans = 0
    delay = preparation = 0.0
    for attempt in range(1, MAX_ATTEMPTS + 1):
        phase = "preview"
        try:
            with _session(statement_timeout_ms) as conn:
                plan = plan_load(conn, source, period, replay=replay)
            if plan.schema.issues:
                raise PlanningError(f"Blocked schema plan: {plan.schema.issues}")
            phase = "preparation"
            if plan.schema.actions:
                # DDL has its own retry budget. Pin only the schema target.
                manage_schema(source, period, run_id, replay=plan.incoming_revision)
            preparing = monotonic()
            with prepare_inputs(plan) as prepared:
                preparation += monotonic() - preparing
                phase = "load"
                with _session(statement_timeout_ms) as conn:
                    _lock(conn, source, period)
                    plan = plan_load(conn, source, period, replay=replay)
                    if plan.schema.issues:
                        raise PlanningError(f"Blocked schema plan: {plan.schema.issues}")
                    current = None if plan.schema.actions else prepared.for_plan(plan)
                    if current is None:
                        replans += 1
                        continue
                    result = execute_load(conn, current, run_id)
                    phase = "committed"
            return ManagedLoadResult(
                **vars(result), source=source, period=period, revision=plan.incoming_revision,
                attempts=attempt, lock_conflicts=conflicts, replans=replans,
                retry_delay_ms=round(delay * 1000), preparation_ms=preparation * 1000,
                elapsed_ms=(monotonic() - start) * 1000,
            )
        except (LoadBusy, psycopg.Error) as exc:
            # UncertainLoadCommit deliberately bypasses this handler. Never replay
            # a successful transaction because session cleanup failed either.
            if phase not in ("preview", "load") or not retryable(exc):
                raise
            if isinstance(exc, LoadBusy) or exc.sqlstate == "55P03":
                conflicts += 1
            if attempt == MAX_ATTEMPTS:
                exc.add_note(f"{source}/{period}: {attempt} attempts, {conflicts} lock "
                             f"conflicts, {replans} replans, {round(delay * 1000)} ms backoff")
                raise
            wait = backoff(attempt)
            sleep(wait)
            delay += wait
    raise PlanningError(f"{source}/{period}: plan still changing after {MAX_ATTEMPTS} passes")
