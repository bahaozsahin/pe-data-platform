"""Prepare outside the locks, then run one authoritative source-period plan."""
from contextlib import contextmanager

from pe_platform import storage
from pe_platform.warehouse.inputs import prepare_inputs
from pe_platform.warehouse.loader import LoadResult, execute_load
from pe_platform.warehouse.manager import manage_schema, try_schema_lock
from pe_platform.warehouse.planner import PlanningError, Revision, plan_load

_MAX_PASSES = 3


class LoadBusy(RuntimeError):
    """A schema change or another period writer prevented immediate acquisition."""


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
) -> LoadResult:
    """Reprepare on input changes. Propagate contention and uncertain commits to the caller."""
    if not run_id.strip():
        raise ValueError("Period loading requires a run ID")
    if type(statement_timeout_ms) is not int or statement_timeout_ms <= 0:
        raise ValueError("Expected a positive statement timeout in milliseconds")
    with _session(statement_timeout_ms) as conn:
        plan = plan_load(conn, source, period, replay=replay)
    for _ in range(_MAX_PASSES):
        if plan.schema.issues:
            raise PlanningError(f"Blocked schema plan: {plan.schema.issues}")
        if plan.schema.actions:
            # Only DDL is pinned here. Never promote an ordinary load to a replay.
            manage_schema(source, period, run_id, replay=plan.incoming_revision)
        with prepare_inputs(plan) as prepared, _session(statement_timeout_ms) as conn:
            _lock(conn, source, period)
            plan = plan_load(conn, source, period, replay=replay)
            if plan.schema.issues:
                raise PlanningError(f"Blocked schema plan: {plan.schema.issues}")
            if plan.schema.actions:
                continue
            current = prepared.for_plan(plan)
            if current is not None:
                return execute_load(conn, current, run_id)
        # The session and local files are gone before any new DDL or lake I/O.
    raise PlanningError(f"{source}/{period}: load plan kept changing over {_MAX_PASSES} passes")
