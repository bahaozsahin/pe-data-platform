"""One period transaction on an idle session owned by the caller."""
from dataclasses import dataclass, replace
from time import monotonic_ns

import psycopg
from psycopg.pq import TransactionStatus

from pe_platform.warehouse import audit, writer
from pe_platform.warehouse.inputs import PreparedInputs
from pe_platform.warehouse.planner import LoadPlan, Outcome, PlanningError


@dataclass
class LoadCommitProgress:
    pending: "PendingLoad | None" = None

    @property
    def pending_load_id(self) -> int | None:
        return self.pending.load_id if self.pending else None


class UncertainLoadCommit(RuntimeError):
    def __init__(self, load_id: int):
        self.load_id = load_id
        super().__init__(f"Verify warehouse load {load_id} on a fresh session before retrying")


@dataclass(frozen=True)
class LoadResult:
    outcome: Outcome
    load_id: int | None
    actions: tuple[writer.TableWriteResult, ...]
    writer_ms: float
    audit_ms: float
    transaction_ms: float | None


@dataclass(frozen=True)
class PendingLoad:
    load_id: int
    run_id: str
    plan: LoadPlan
    result: LoadResult


def execute_load(
    conn, prepared: PreparedInputs, run_id: str, *, progress: LoadCommitProgress | None = None,
) -> LoadResult:
    """Commit the physical rows and their audit together. Never retry a lost acknowledgement."""
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise PlanningError("Period loading requires an idle connection")
    if not run_id.strip():
        raise ValueError("Period loading requires a run ID")
    progress = progress or LoadCommitProgress()
    if progress.pending_load_id is not None:
        raise UncertainLoadCommit(progress.pending_load_id)

    plan = prepared.plan
    load_id = None
    start = monotonic_ns()
    try:
        with conn.transaction():
            writing = monotonic_ns()
            results = writer.write_period(conn, prepared)
            auditing = monotonic_ns()
            if plan.outcome != "noop":
                load_id = audit.record_load(conn, plan, results, run_id)
            finished = monotonic_ns()
            result = LoadResult(
                plan.outcome, load_id, results, (auditing - writing) / 1e6,
                (finished - auditing) / 1e6 if load_id is not None else 0.0, None,
            )
            if load_id is not None:
                progress.pending = PendingLoad(load_id, run_id, plan, result)
    except psycopg.Error as exc:
        # A server rejection (including a deferred constraint) is a known failure.
        state = exc.sqlstate
        if progress.pending_load_id is not None and (
            not state or state.startswith("08") or state in {"40003", "57P01", "57P02", "57P03"}
        ):
            raise UncertainLoadCommit(progress.pending_load_id) from exc
        progress.pending = None
        raise

    progress.pending = None
    return replace(result, transaction_ms=(monotonic_ns() - start) / 1e6)
