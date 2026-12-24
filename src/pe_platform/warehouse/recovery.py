"""Resolve an interrupted commit from the ledger under the caller's session locks."""
from psycopg.rows import tuple_row

from pe_platform.warehouse.loader import PendingLoad
from pe_platform.warehouse.planner import LoadAction, PlanningError
from pe_platform.warehouse.reconcile import verify_result


class RecoveryMismatch(PlanningError):
    """The candidate exists but does not match the interrupted transaction."""


class UnresolvedLoadCommit(RuntimeError):
    def __init__(self, pending: PendingLoad):
        self.load_id = pending.load_id
        plan = pending.plan
        super().__init__(f"{plan.source}/{plan.period} run {pending.run_id}: "
                         f"verify unresolved load {self.load_id} before retrying")


def reconcile_commit(conn, pending: PendingLoad) -> int | None:
    """Return the current load ID if confirmed, or None only for proven absence."""
    plan, candidate = pending.plan, pending.load_id
    results = pending.result.actions
    with conn.transaction(), conn.cursor(row_factory=tuple_row) as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        parent = cur.execute("""
            SELECT w.source, f.period, w.file_name, w.version, w.dagster_run_id,
                   w.load_reason, w.tables_loaded, w.rows_loaded,
                   (SELECT p.load_id FROM ops.warehouse_load p
                    JOIN ops.ingestion_file a USING (source, file_name, version)
                    WHERE p.source=w.source AND a.period=f.period
                      AND (p.completed_at,p.load_id) < (w.completed_at,w.load_id)
                    ORDER BY p.completed_at DESC, p.load_id DESC LIMIT 1),
                   current_load.load_id
            FROM ops.warehouse_load w
            LEFT JOIN ops.ingestion_file f USING (source, file_name, version)
            LEFT JOIN ops.current_warehouse_revision current_load
              ON current_load.source=w.source AND current_load.period=f.period
            WHERE w.load_id=%s
        """, (candidate,)).fetchone()
        if parent is None:
            return None
        target = plan.incoming_revision
        if parent[-1] is None or parent[:-1] != (
            plan.source, plan.period, target.file_name, target.version, pending.run_id,
            plan.outcome, sum(a.action != LoadAction.REMOVE for a in plan.actions),
            sum(r.verified_rows for r in results), plan.warehouse_load_id,
        ):
            raise RecoveryMismatch(f"Conflicting parent or predecessor for load {candidate}")

        actual = cur.execute("""
            SELECT table_name, action, action_reason, previous_row_count, expected_rows,
                   verified_rows, rows_deleted, rows_copied, physical_load_id, duration_ms
            FROM ops.warehouse_load_table WHERE load_id=%s
        """, (candidate,)).fetchall()
        expected = set()
        for result in results:
            action = result.baseline.action
            supplier = action.physical_load_id if action.action == LoadAction.REUSE else candidate
            expected.add((action.table_name, action.action, action.reason, action.previous_rows,
                          action.expected_rows, result.verified_rows, result.rows_deleted,
                          result.rows_copied, supplier if result.verified_rows else None,
                          result.duration_ms))
        if len(actual) != len(results) or set(actual) != expected:
            raise RecoveryMismatch(f"Conflicting table evidence for load {candidate}")
        current = parent[-1]
        if current == candidate:
            for result in results:
                verify_result(conn, result.baseline)
        return current
