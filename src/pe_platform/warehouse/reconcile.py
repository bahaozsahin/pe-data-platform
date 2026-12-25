"""Read physical bronze evidence inside the caller's period transaction."""
from dataclasses import dataclass, field

from psycopg import sql
from psycopg.pq import TransactionStatus

from pe_platform.warehouse.planner import LoadAction, LoadPlan, PlanningError, Revision, TableAction


class PhysicalRowMismatch(ValueError):
    """A period's rows disagree with the expected count or supplier."""


@dataclass(frozen=True)
class TableBaseline:
    plan: LoadPlan = field(repr=False)
    action: TableAction
    physical_load_id: int | None
    supplier: Revision | None
    verified_rows: int


def _require_transaction(conn):
    if conn.info.transaction_status != TransactionStatus.INTRANS:
        raise PlanningError("Reconciliation requires an active transaction")


def _previous(conn, plan: LoadPlan) -> dict[str, dict]:
    # Anchor on the parent so a missing child cannot masquerade as an initial load.
    rows = conn.execute("""
        SELECT w.load_id, w.file_name, w.version, w.rows_loaded, w.tables_loaded,
               t.table_name, t.verified_rows, t.physical_load_id, t.physical_file,
               t.physical_version
        FROM ops.current_warehouse_revision w
        LEFT JOIN ops.current_warehouse_table t USING (load_id)
        WHERE w.source = %s AND w.period = %s
    """, (plan.source, plan.period)).fetchall()
    current = rows[0] if rows else None
    load_id = current["load_id"] if current else None
    revision = Revision(current["file_name"], current["version"]) if current else None
    key = f"{plan.source}/{plan.period}"
    if (load_id, revision) != (plan.warehouse_load_id, plan.warehouse_revision):
        raise PlanningError(f"{key}: stale warehouse baseline, current load {load_id}")
    previous = {r["table_name"]: r for r in rows if r["table_name"] is not None}
    if current and (
        len(previous) != current["tables_loaded"]
        or sum(r["verified_rows"] for r in previous.values()) != current["rows_loaded"]
    ):
        raise PlanningError(f"{key}: incomplete warehouse audit")
    if plan.outcome == "noop":
        if plan.actions or revision != plan.incoming_revision:
            raise PlanningError(f"{key}: invalid no-op")
        return previous
    names = {a.table_name for a in plan.actions}
    if len(names) != len(plan.actions) or len(names) != plan.schema.tables_inspected:
        raise PlanningError(f"{key}: duplicate or incomplete action inventory")
    expected = {a.table_name for a in plan.actions if a.action != LoadAction.INSERT}
    if expected != previous.keys():
        raise PlanningError(f"{key}: previous table inventory differs from plan")
    return previous


def _verify(
    conn, plan: LoadPlan, name: str, stage: str, expected: int, supplier: Revision | None,
) -> int:
    table = sql.Identifier("bronze", f"{plan.source}__{name}")
    row = conn.execute(sql.SQL("""
        SELECT count(*) AS actual,
               count(*) FILTER (WHERE _source_file IS DISTINCT FROM %s
                                  OR _source_version IS DISTINCT FROM %s) AS invalid
        FROM {} WHERE _period = %s
    """).format(table), (
        supplier.file_name if supplier else None, supplier.version if supplier else None, plan.period,
    )).fetchone()
    if row["actual"] != expected or row["invalid"]:
        raise PhysicalRowMismatch(
            f"{plan.source}/{plan.period}/{name} {stage}: expected {expected} rows, "
            f"found {row['actual']}, invalid lineage {row['invalid']}"
        )
    return row["actual"]


def verify_baseline(conn, plan: LoadPlan) -> tuple[TableBaseline, ...]:
    """Verify every planned table, except in a repair, before handing any to the writer."""
    _require_transaction(conn)
    if plan.schema.status != "ready":
        raise PlanningError("Reconciliation requires a ready schema")
    previous = _previous(conn, plan)
    results = []
    for action in plan.actions:
        name = action.table_name
        row = previous.get(name)
        count = row["verified_rows"] if row else 0
        writer = row["physical_load_id"] if row else None
        if (
            count != action.previous_rows
            or (count > 0) != (writer is not None)
            or (writer is not None and None in (row["physical_file"], row["physical_version"]))
            or (action.action == LoadAction.REUSE and writer != action.physical_load_id)
        ):
            raise PlanningError(
                f"{plan.source}/{plan.period}/{name}: previous supplier or count mismatch"
            )
        supplier = Revision(row["physical_file"], row["physical_version"]) if count else None
        # A repair exists to replace rows that fail this check, so keep the audited count.
        if plan.outcome != "repair":
            _verify(conn, plan, name, "before", count, supplier)
        results.append(TableBaseline(plan, action, writer, supplier, count))
    return tuple(results)


def verify_result(conn, baseline: TableBaseline) -> int:
    """Check the pending action's result before the new audit record exists."""
    _require_transaction(conn)
    plan, action = baseline.plan, baseline.action
    supplier = baseline.supplier if action.action == LoadAction.REUSE else plan.incoming_revision
    return _verify(conn, plan, action.table_name, "after", action.expected_rows,
                   supplier if action.expected_rows else None)
