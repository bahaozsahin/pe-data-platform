"""Reconcile one published inventory and append its audit in the data transaction."""
from itertools import chain

from psycopg import sql
from psycopg.pq import TransactionStatus

from pe_platform.warehouse.planner import LoadAction, LoadPlan
from pe_platform.warehouse.writer import TableWriteResult


class AuditMismatch(ValueError):
    """Physical execution cannot justify a successful archive load."""


def _totals(conn, plan: LoadPlan, results: tuple[TableWriteResult, ...]) -> tuple[int, int]:
    if not results or tuple(r.baseline.action for r in results) != plan.actions:
        raise AuditMismatch("Writer results do not cover the planned actions in order")
    tables = rows = 0
    for result in results:
        before = result.baseline
        action = before.action
        if (
            before.plan != plan
            or before.verified_rows != action.previous_rows
            or result.verified_rows != action.expected_rows
            or (plan.outcome != "repair" and result.rows_deleted != action.estimated_deletes)
            or result.rows_copied != action.estimated_copies
        ):
            raise AuditMismatch(f"Inconsistent writer evidence for {action.table_name}")
        tables += action.action != LoadAction.REMOVE
        rows += result.verified_rows

    target = plan.incoming_revision
    archive = conn.execute("""
        SELECT bronze_table_count, bronze_rows FROM ops.ingestion_file
        WHERE source=%s AND period=%s AND file_name=%s AND version=%s AND bronze_at IS NOT NULL
    """, (plan.source, plan.period, target.file_name, target.version)).fetchone()
    if not archive or (tables, rows) != (archive["bronze_table_count"], archive["bronze_rows"]):
        raise AuditMismatch(f"{plan.source}/{plan.period}: archive disagrees with "
                            f"{tables} verified tables and {rows} accepted rows")
    return tables, rows


def _action_values(load_id: int, result: TableWriteResult) -> tuple:
    before = result.baseline
    action = before.action
    supplier = None
    if result.verified_rows:
        supplier = before.physical_load_id if action.action == LoadAction.REUSE else load_id
    return (
        load_id, action.table_name, action.action, action.reason, before.verified_rows,
        action.expected_rows, result.verified_rows, result.rows_deleted, result.rows_copied,
        supplier, result.duration_ms,
    )


def record_load(conn, plan: LoadPlan, results: tuple[TableWriteResult, ...], run_id: str) -> int:
    """Return a candidate load ID. Deferred completeness checks still run at commit."""
    if conn.info.transaction_status != TransactionStatus.INTRANS:
        raise AuditMismatch("Load audit requires the active period transaction")
    tables, rows = _totals(conn, plan, results)
    target = plan.incoming_revision
    parent = conn.execute("""
        INSERT INTO ops.warehouse_load
            (source, file_name, version, dagster_run_id, started_at, rows_loaded,
             tables_loaded, load_reason)
        VALUES (%s, %s, %s, %s, transaction_timestamp(), %s, %s, %s)
        RETURNING load_id
    """, (plan.source, target.file_name, target.version, run_id, rows, tables, plan.outcome)
    ).fetchone()
    if not parent:
        raise AuditMismatch("Missing warehouse load ID")
    load_id = parent["load_id"]
    # The statement trigger compares the full inventory once per INSERT.
    values = [_action_values(load_id, r) for r in results]
    template = sql.SQL("({})").format(sql.SQL(", ").join(sql.Placeholder() * len(values[0])))
    conn.execute(sql.SQL("""
        INSERT INTO ops.warehouse_load_table
            (load_id, table_name, action, action_reason, previous_row_count, expected_rows,
             verified_rows, rows_deleted, rows_copied, physical_load_id, duration_ms)
        VALUES {}
    """).format(sql.SQL(", ").join([template] * len(values))), tuple(chain.from_iterable(values)))
    return load_id
