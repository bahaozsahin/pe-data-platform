"""Execute a prepared bronze period inside the caller's data transaction."""
from dataclasses import dataclass
from pathlib import Path
from time import monotonic_ns

import pyarrow.parquet as pq
from psycopg import sql

from pe_platform.warehouse.ddl import LINEAGE_ORDER
from pe_platform.warehouse.inputs import PreparedInputs
from pe_platform.warehouse.planner import LoadAction
from pe_platform.warehouse.reconcile import (
    PhysicalRowMismatch,
    TableBaseline,
    verify_baseline,
    verify_result,
)


@dataclass(frozen=True)
class TableWriteResult:
    baseline: TableBaseline
    rows_deleted: int
    rows_copied: int
    verified_rows: int
    duration_ms: int


def _check_count(before: TableBaseline, step: str, actual: int, expected: int) -> None:
    if actual != expected:
        plan = before.plan
        raise PhysicalRowMismatch(
            f"{plan.source}/{plan.period}/{before.action.table_name} {step}: "
            f"expected {expected} rows, got {actual}"
        )


def _copy(conn, table: sql.Identifier, before: TableBaseline, path: Path) -> int:
    action = before.action
    columns = (*action.column_names, *LINEAGE_ORDER)
    statement = sql.SQL("COPY {} ({}) FROM STDIN").format(
        table, sql.SQL(", ").join(map(sql.Identifier, columns))
    )
    submitted = 0
    with pq.ParquetFile(path) as parquet, conn.cursor() as cur:
        with cur.copy(statement) as copy:
            for batch in parquet.iter_batches(batch_size=4096, use_threads=False):
                values = (column.to_pylist() for column in batch.columns)
                for row in zip(*values, strict=True):
                    copy.write_row((*row, before.plan.period))
                submitted += batch.num_rows
        _check_count(before, "submitted", submitted, action.expected_rows)
        _check_count(before, "COPY", cur.rowcount, submitted)
        return cur.rowcount


def _write_table(conn, prepared: PreparedInputs, before: TableBaseline) -> TableWriteResult:
    start = monotonic_ns()
    plan, action = before.plan, before.action
    table = sql.Identifier("bronze", f"{plan.source}__{action.table_name}")
    repair = plan.outcome == "repair"
    deleted = copied = 0
    if action.action in (LoadAction.REPLACE, LoadAction.CLEAR, LoadAction.REMOVE):
        if before.verified_rows or repair:
            statement = sql.SQL("DELETE FROM {} WHERE _period = %s").format(table)
            deleted = conn.execute(statement, (plan.period,)).rowcount
        if not repair:
            _check_count(before, "DELETE", deleted, before.verified_rows)
    if action.action in (LoadAction.INSERT, LoadAction.REPLACE) and action.expected_rows:
        copied = _copy(conn, table, before, prepared.files[action.table_name])
    verified = verify_result(conn, before)
    elapsed_ms = (monotonic_ns() - start) // 1_000_000
    return TableWriteResult(before, deleted, copied, verified, elapsed_ms)


def write_period(conn, prepared: PreparedInputs) -> tuple[TableWriteResult, ...]:
    """Return pending writes in plan order. The caller must roll back on any failure."""
    prepared.check_inventory()
    baselines = verify_baseline(conn, prepared.plan)
    return tuple(_write_table(conn, prepared, before) for before in baselines)
