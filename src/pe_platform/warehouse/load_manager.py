"""Prepare outside the locks, then run one authoritative source-period plan."""
from contextlib import contextmanager
from dataclasses import dataclass
from time import monotonic, sleep

import psycopg

from pe_platform import storage
from pe_platform.warehouse.inputs import prepare_inputs
from pe_platform.warehouse.loader import (
    LoadCommitProgress,
    LoadResult,
    UncertainLoadCommit,
    execute_load,
)
from pe_platform.warehouse.manager import manage_schema, wait_for_schema_lock
from pe_platform.warehouse.planner import PlanningError, Revision, plan_load
from pe_platform.warehouse.recovery import UnresolvedLoadCommit, reconcile_commit
from pe_platform.warehouse.retry import MAX_ATTEMPTS, Busy, backoff, retryable


class LoadBusy(Busy):
    """A schema change or another period writer prevented immediate acquisition."""


class LoadNotCommitted(RuntimeError):
    """The last candidate was absent after the execution budget was exhausted."""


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
    recovery_probes: int
    recovery_ms: float
    recovered_commit: bool
    current_load_id: int | None
    files_downloaded: int
    parquet_bytes: int
    download_ms: float
    validation_ms: float
    preview_ms: float
    locked_plan_ms: float

    @property
    def superseded(self) -> bool:
        return self.recovered_commit and self.current_load_id != self.load_id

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
    if not wait_for_schema_lock(conn, shared=True):
        raise LoadBusy(f"Bronze schema busy for {source}/{period}")
    acquired = conn.execute(
        "SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS acquired",
        (f"warehouse:bronze:load:{source}:{period}",),
    ).fetchone()["acquired"]
    if not acquired:
        raise LoadBusy(f"Warehouse period busy for {source}/{period}")


def manage_load(
    source: str, period: str, run_id: str, *, replay: Revision | None = None,
    repair: bool = False, statement_timeout_ms: int = 120_000,
) -> ManagedLoadResult:
    """Share three attempts across changing plans and transient database failures."""
    if not run_id.strip():
        raise ValueError("Period loading requires a run ID")
    if type(statement_timeout_ms) is not int or statement_timeout_ms <= 0:
        raise ValueError("Expected a positive statement timeout in milliseconds")
    start = monotonic()
    conflicts = replans = 0
    delay = preparation = 0.0
    files = size = 0
    download = validation = preview = locked = 0.0
    progress = LoadCommitProgress()
    probes = 0
    recovery = 0.0
    recovered = False
    for attempt in range(1, MAX_ATTEMPTS + 2):
        phase = "recovery"
        try:
            if pending := progress.pending:
                probes += 1
                probing = monotonic()
                try:
                    with _session(statement_timeout_ms) as conn:
                        conn.execute("SET default_transaction_read_only = on")
                        _lock(conn, source, period)
                        current_id = reconcile_commit(conn, pending)
                finally:
                    recovery += monotonic() - probing
                if current_id is not None:
                    result, plan = pending.result, pending.plan
                    recovered = True
                    break
                progress.pending = None
                if attempt > MAX_ATTEMPTS:
                    raise LoadNotCommitted(f"Load {pending.load_id} did not commit")
            if attempt > MAX_ATTEMPTS:
                raise PlanningError(f"{source}/{period}: plan still changing after "
                                    f"{MAX_ATTEMPTS} passes")
            phase = "preview"
            with _session(statement_timeout_ms) as conn:
                planning = monotonic()
                plan = plan_load(conn, source, period, replay=replay, repair=repair)
                preview += monotonic() - planning
            if plan.schema.issues:
                raise PlanningError(f"Blocked schema plan: {plan.schema.issues}")
            phase = "preparation"
            if plan.schema.actions:
                # DDL has its own retry budget. Pin only the schema target.
                manage_schema(source, period, run_id, replay=plan.incoming_revision)
            preparing = monotonic()
            with prepare_inputs(plan) as prepared:
                preparation += monotonic() - preparing
                files += len(prepared.files)
                size += prepared.parquet_bytes
                download += prepared.download_seconds
                validation += prepared.validation_seconds
                phase = "load"
                with _session(statement_timeout_ms) as conn:
                    _lock(conn, source, period)
                    planning = monotonic()
                    plan = plan_load(conn, source, period, replay=replay, repair=repair)
                    locked += monotonic() - planning
                    if plan.schema.issues:
                        raise PlanningError(f"Blocked schema plan: {plan.schema.issues}")
                    current = None if plan.schema.actions else prepared.for_plan(plan)
                    if current is None:
                        replans += 1
                        continue
                    result = execute_load(conn, current, run_id, progress=progress)
                    phase = "committed"
            current_id = result.load_id or plan.warehouse_load_id
            break
        except UncertainLoadCommit:
            if progress.pending is None:
                raise
            continue  # Probe immediately, before any new preparation or write.
        except (LoadBusy, psycopg.Error) as exc:
            if progress.pending and (attempt > MAX_ATTEMPTS or not retryable(exc)):
                raise UnresolvedLoadCommit(progress.pending) from exc
            if phase in ("preparation", "committed") or not retryable(exc):
                raise
            if isinstance(exc, LoadBusy) or exc.sqlstate == "55P03":
                conflicts += 1
            if attempt == MAX_ATTEMPTS:
                if progress.pending:
                    continue  # One final read-only probe, never another write.
                exc.add_note(f"{source}/{period}: {attempt} attempts, {conflicts} lock "
                             f"conflicts, {replans} replans, {round(delay * 1000)} ms backoff")
                raise
            wait = backoff(attempt)
            sleep(wait)
            delay += wait
    return ManagedLoadResult(
        **vars(result), source=source, period=period, revision=plan.incoming_revision,
        attempts=min(attempt, MAX_ATTEMPTS), lock_conflicts=conflicts, replans=replans,
        retry_delay_ms=round(delay * 1000), preparation_ms=preparation * 1000,
        elapsed_ms=(monotonic() - start) * 1000, recovery_probes=probes,
        recovery_ms=recovery * 1000, recovered_commit=recovered, current_load_id=current_id,
        files_downloaded=files, parquet_bytes=size, download_ms=download * 1000,
        validation_ms=validation * 1000, preview_ms=preview * 1000, locked_plan_ms=locked * 1000,
    )
