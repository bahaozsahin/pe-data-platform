"""Read-only plans for a single source and period, based on committed metadata."""
from dataclasses import dataclass, replace
from enum import StrEnum, auto
from typing import Literal

from psycopg.pq import TransactionStatus

from pe_platform import storage
from pe_platform.warehouse.catalog import inspect_catalog
from pe_platform.warehouse.schema import SchemaPlan, plan_schema

Outcome = Literal["initial", "revision", "replay", "repair", "noop"]


class PlanningError(ValueError):
    """The available metadata cannot justify a safe load plan."""


class LoadAction(StrEnum):
    INSERT = auto()
    REPLACE = auto()
    REUSE = auto()
    CLEAR = auto()
    REMOVE = auto()


class ActionReason(StrEnum):
    INITIAL_LOAD = auto()
    TABLE_ADDED = auto()
    TABLE_REMOVED = auto()
    TABLE_EMPTIED = auto()
    CHECKSUM_INCOMPATIBLE = auto()
    SCHEMA_CHANGED = auto()
    CONTENT_CHANGED = auto()
    REJECTS_ONLY = auto()
    COLUMN_ORDER_ONLY = auto()
    REJECTS_AND_ORDER = auto()
    UNCHANGED = auto()
    FORCED_REPAIR = auto()


@dataclass(frozen=True)
class Revision:
    file_name: str
    version: str


@dataclass(frozen=True)
class TableAction:
    table_name: str
    action: LoadAction
    reason: ActionReason
    previous_rows: int
    expected_rows: int
    physical_load_id: int | None  # Existing supplier only for reused rows.
    parquet_key: str | None
    column_names: tuple[str, ...]
    checksum_version: int | None
    content_sha256: str | None

    @property
    def estimated_deletes(self) -> int:
        return 0 if self.action == LoadAction.REUSE else self.previous_rows

    @property
    def estimated_copies(self) -> int:
        return 0 if self.action == LoadAction.REUSE else self.expected_rows


@dataclass(frozen=True)
class LoadPlan:
    source: str
    period: str
    incoming_revision: Revision
    warehouse_revision: Revision | None
    warehouse_load_id: int | None
    outcome: Outcome
    actions: tuple[TableAction, ...]
    schema: SchemaPlan

    @property
    def estimated_deletes(self) -> int:
        return sum(a.estimated_deletes for a in self.actions)

    @property
    def estimated_copies(self) -> int:
        return sum(a.estimated_copies for a in self.actions)


def _decision(row: dict) -> tuple[LoadAction, ActionReason]:
    change = row["change_type"]
    if change == "initial":
        return LoadAction.INSERT, ActionReason.INITIAL_LOAD
    if change == "added":
        return LoadAction.INSERT, ActionReason.TABLE_ADDED
    if change == "removed":
        return LoadAction.REMOVE, ActionReason.TABLE_REMOVED
    if change not in ("changed", "unchanged", "incomparable"):
        raise PlanningError("inventory_unavailable: check the published manifests")

    # A clear retains the header-only table. A remove drops it from the inventory.
    rewrite = LoadAction.REPLACE if row["row_count"] else LoadAction.CLEAR
    if not row["row_count"] and row["previous_rows"]:
        return rewrite, ActionReason.TABLE_EMPTIED
    if change == "incomparable":
        return rewrite, ActionReason.CHECKSUM_INCOMPATIBLE
    if row["schema_changed"]:
        return rewrite, ActionReason.SCHEMA_CHANGED
    if row["content_changed"] or row["row_count_changed"]:
        return rewrite, ActionReason.CONTENT_CHANGED
    if row["column_order_changed"] and row["rejects_changed"]:
        return LoadAction.REUSE, ActionReason.REJECTS_AND_ORDER
    if row["column_order_changed"]:
        return LoadAction.REUSE, ActionReason.COLUMN_ORDER_ONLY
    if row["rejects_changed"]:
        return LoadAction.REUSE, ActionReason.REJECTS_ONLY
    return LoadAction.REUSE, ActionReason.UNCHANGED


_COMPARISON = """
    SELECT d.table_name, d.change_type, d.previous_rows, d.row_count, d.schema_changed,
           d.content_changed, d.row_count_changed, d.column_order_changed, d.rejects_changed,
           (d.current_manifest).parquet_key, (d.current_manifest).column_names,
           (d.current_manifest).checksum_version, (d.current_manifest).content_sha256,
           a.verified_rows, a.physical_load_id, writer.rows_copied AS supplied_rows
    FROM ops.compare_bronze_revisions(%s, %s, %s, %s, %s) d
    LEFT JOIN ops.warehouse_load_table a ON a.load_id = %s
        AND a.table_name = d.table_name AND a.action <> 'remove'
    LEFT JOIN ops.warehouse_load_table writer
        ON (writer.load_id, writer.table_name) = (a.physical_load_id, a.table_name)
    ORDER BY d.table_name
"""


def _table_action(row: dict) -> TableAction:
    action, reason = _decision(row)
    previous = row["previous_rows"]
    if row["verified_rows"] != previous or (previous and row["supplied_rows"] != previous):
        raise PlanningError(f"provenance_mismatch: {row['table_name']}")
    return TableAction(
        row["table_name"], action, reason, previous or 0, row["row_count"] or 0,
        row["physical_load_id"] if action == LoadAction.REUSE else None,
        row["parquet_key"], tuple(row["column_names"] or ()),
        row["checksum_version"], row["content_sha256"],
    )


def dry_run(
    source: str, period: str, *, replay: Revision | None = None, repair: bool = False,
) -> LoadPlan:
    """Preview the latest published archive, an explicit replay or a repair in one snapshot."""
    with storage.warehouse() as conn:
        return plan_load(conn, source, period, replay=replay, repair=repair)


def latest_revision(conn, source: str, period: str) -> Revision:
    target = conn.execute(
        "SELECT file_name, version FROM ops.current_bronze_revision WHERE source=%s AND period=%s",
        (source, period),
    ).fetchone()
    if not target:
        raise PlanningError(f"inventory_unavailable: no published target for {source}/{period}")
    return Revision(**target)


def _repair(action: TableAction) -> TableAction:
    return replace(
        action, action=LoadAction.REPLACE if action.expected_rows else LoadAction.CLEAR,
        reason=ActionReason.FORCED_REPAIR, physical_load_id=None,
    )


def plan_load(
    conn, source: str, period: str, *, replay: Revision | None = None, repair: bool = False,
) -> LoadPlan:
    """Take a fresh snapshot on the caller's session, leaving it idle for table commits.

    A repair rewrites every table of the loaded revision, even if a newer one is published.
    """
    if repair and replay:
        raise PlanningError("A repair always targets the loaded revision, not a replay")
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise PlanningError("Planning requires an idle connection")
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        loaded = conn.execute(
            "SELECT * FROM ops.current_warehouse_revision WHERE source=%s AND period=%s",
            (source, period),
        ).fetchone()
        previous = Revision(loaded["file_name"], loaded["version"]) if loaded else None
        load_id = loaded["load_id"] if loaded else None
        if repair:
            if not previous:
                raise PlanningError(f"Nothing to repair: no warehouse load for {source}/{period}")
            incoming = previous
        elif replay is None:
            incoming = latest_revision(conn, source, period)
        else:
            target = conn.execute(
                """SELECT * FROM ops.ingestion_file WHERE source=%s AND period=%s
                   AND file_name=%s AND version=%s AND bronze_table_count IS NOT NULL""",
                (source, period, replay.file_name, replay.version),
            ).fetchone()
            if not target:
                raise PlanningError(f"inventory_unavailable: no published target for {source}/{period}")
            incoming = replay
        rows = conn.execute(_COMPARISON, (
            source, previous.file_name if previous else None, previous.version if previous else None,
            incoming.file_name, incoming.version, load_id,
        )).fetchall()
        if not rows:
            raise PlanningError(f"inventory_unavailable: empty comparison for {source}/{period}")
        actions = tuple(_table_action(r) for r in rows)
        if loaded and (
            sum(a.previous_rows for a in actions) != loaded["rows_loaded"]
            or sum(r["previous_rows"] is not None for r in rows) != loaded["tables_loaded"]
        ):
            raise PlanningError(f"provenance_mismatch: warehouse load {load_id}")
        inventory = {
            a.table_name: None if a.action == LoadAction.REMOVE else a.column_names
            for a in actions
        }
        schema = plan_schema(source, inventory, inspect_catalog(conn))
        outcome: Outcome = "revision" if previous else "initial"
        if repair:
            outcome, actions = "repair", tuple(map(_repair, actions))
        elif replay is not None:
            outcome = "replay"
        elif incoming == previous:
            outcome, actions = "noop", ()
        return LoadPlan(source, period, incoming, previous, load_id, outcome, actions, schema)
