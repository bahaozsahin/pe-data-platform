"""Internal transaction boundary for bronze DDL. The caller owns the schema session."""
from dataclasses import dataclass, field
from itertools import groupby
from operator import attrgetter
from time import monotonic_ns

from psycopg.types.json import Jsonb

from pe_platform.warehouse.catalog import inspect_catalog
from pe_platform.warehouse.ddl import LINEAGE_ORDER, statement
from pe_platform.warehouse.planner import PlanningError, Revision, plan_load
from pe_platform.warehouse.schema import SchemaAction, plan_schema


def _apply(conn, source: str, revision: Revision, action: SchemaAction, run_id: str) -> int:
    ddl, details = statement(action)
    start = monotonic_ns()
    conn.execute(ddl)
    elapsed_ms = (monotonic_ns() - start) // 1_000_000
    column = action.object_name if action.change_type == "add_column" else None
    event = conn.execute("""
        INSERT INTO ops.warehouse_schema_change
            (source, file_name, version, table_name, physical_table_name, change_type,
             column_name, object_name, change_details, dagster_run_id, duration_ms)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        RETURNING change_id
    """, (source, revision.file_name, revision.version, action.table_name,
          action.physical_table_name, action.change_type, column, action.object_name,
          Jsonb(details), run_id, elapsed_ms)).fetchone()
    if not event:
        raise PlanningError(f"Missing schema audit event for {action.object_name}")
    return event["change_id"]


@dataclass
class CommitProgress:
    """Keep the last table's event IDs across a lost COMMIT acknowledgement."""
    confirmed: set[int] = field(default_factory=set)
    pending: tuple[int, ...] = ()


def prepare_schema(
    conn, source: str, period: str, run_id: str, *, replay: Revision | None = None,
    progress: CommitProgress | None = None,
) -> tuple[int, ...]:
    """Replan on an idle session and return committed event IDs in execution order."""
    if not run_id.strip():
        raise ValueError("Schema preparation requires a run ID")
    progress = progress or CommitProgress()
    if progress.pending:
        raise PlanningError("Reconcile pending schema events before preparing more tables")
    plan = plan_load(conn, source, period, replay=replay)
    if plan.schema.issues:
        raise PlanningError(f"Blocked schema plan: {plan.schema.issues}")
    revision = plan.incoming_revision
    committed = []
    for name, group in groupby(plan.schema.actions, attrgetter("table_name")):
        actions = tuple(group)
        table = actions[0].physical_table_name
        with conn.transaction():
            conn.execute("SET LOCAL lock_timeout = '2s'")
            conn.execute("SET LOCAL statement_timeout = '30s'")
            # A data no-op can still need an index. Read the exact pinned manifest
            # even when the data planner has returned an empty action list.
            manifest = conn.execute("""
                SELECT column_names FROM ops.bronze_table
                WHERE (source, file_name, version, table_name) = (%s, %s, %s, %s)
            """, (source, revision.file_name, revision.version, name)).fetchone()
            if not manifest:
                raise PlanningError(f"Missing manifest for {name}")
            ids = [_apply(conn, source, revision, action, run_id) for action in actions]
            catalog = inspect_catalog(conn, table=table)
            headers = tuple(manifest["column_names"])
            check = plan_schema(source, {name: headers}, catalog)
            if check.status != "ready":
                raise PlanningError(f"Schema verification failed for {name}: {check}")
            # Later deliveries may reorder headers. Initial creation must match its audit.
            if actions[0].change_type == "create_table" and (
                tuple(catalog.columns[table]) != headers + LINEAGE_ORDER
            ):
                raise PlanningError(f"Unexpected initial column order for {name}")
            progress.pending = tuple(ids)
        progress.confirmed.update(ids)
        progress.pending = ()
        committed.extend(ids)
    return tuple(committed)
