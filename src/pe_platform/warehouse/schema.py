"""Compare a delivery with the physical schema and evidence from all periods."""
from dataclasses import dataclass
from hashlib import sha256
from typing import Literal

from pe_platform.manifest import LINEAGE
from pe_platform.warehouse.catalog import Catalog, History

Change = Literal["create_table", "add_column", "create_index"]
_RESERVED = LINEAGE | {"ctid", "tableoid", "xmin", "xmax", "cmin", "cmax"}


@dataclass(frozen=True)
class SchemaAction:
    change_type: Change
    table_name: str
    physical_table_name: str
    object_name: str
    source_columns: tuple[str, ...] = ()


@dataclass(frozen=True)
class SchemaIssue:
    code: str
    table: str
    object_name: str
    expected: str
    actual: str
    change_id: int | None = None


@dataclass(frozen=True)
class SchemaPlan:
    tables_inspected: int
    actions: tuple[SchemaAction, ...]
    issues: tuple[SchemaIssue, ...]
    retained_columns: tuple[tuple[str, str], ...]

    @property
    def status(self) -> str:
        if self.issues:
            return "blocked"
        return "changes_required" if self.actions else "ready"


def period_index(table: str, limit: int) -> str:
    encoded = table.encode()
    suffix = "_period_ix"
    if len(encoded) + len(suffix) <= limit:
        return table + suffix
    suffix = "_" + sha256(encoded).hexdigest()[:16] + suffix
    return encoded[:max(0, limit - len(suffix))].decode(errors="ignore") + suffix


def _identifier_issues(table, index, headers, limit):
    for identifier in (table, index, *headers):
        size = len(identifier.encode())
        if not identifier.strip() or "\0" in identifier:
            yield SchemaIssue("invalid_identifier", table, identifier, "nonblank without NUL", "invalid")
        if size > limit:
            yield SchemaIssue("identifier_too_long", table, identifier, str(limit), str(size))
    seen = set()
    for column in headers:
        if column in seen or column in _RESERVED:
            yield SchemaIssue("column_collision", table, column, "unique header", "duplicate or reserved")
        seen.add(column)


def plan_schema(
    source: str, inventory: dict[str, tuple[str, ...] | None], catalog: Catalog,
) -> SchemaPlan:
    """None means a removal. Check its history but never prepare new objects for it."""
    actions, issues, retained = [], [], []
    names = {f"{source}__{name}" for name in inventory}
    for name, headers in sorted(inventory.items()):
        table = f"{source}__{name}"
        history = catalog.history.get(table, History())
        index = history.index or period_index(table, catalog.limit)

        def block(code, obj, expected, actual, change_id=None, *, table=table):
            issues.append(SchemaIssue(code, table, obj, expected, actual, change_id))

        issues.extend(_identifier_issues(table, index, headers or (), catalog.limit))
        if not source.strip() or not name.strip() or headers == ():
            block("invalid_manifest", table, "named source, table and headers", "empty")
        for obj in (table, index):
            for owner in sorted(catalog.owners.get(obj, set()) - {(source, name)}):
                block("relation_collision", obj, f"{source}/{name}", "/".join(owner))
        if index in names:
            block("relation_collision", index, "distinct index name", "already reserved")
        names.add(index)

        kind = catalog.relations.get(table)
        if table not in catalog.history:
            if kind is not None:
                block("untracked_table", table, "unused name", kind)
            elif headers is None:
                block("missing_table", table, "previously loaded table", "absent")
            else:
                actions.append(SchemaAction("create_table", name, table, table, headers))
        elif kind != "r":
            block("missing_table", table, "ordinary table", kind or "absent", history.change_id)
        else:
            columns = catalog.columns.get(table, {})
            expected = dict.fromkeys(history.columns, "text") | dict.fromkeys(LINEAGE, "text NOT NULL")
            for col in sorted(columns.keys() | expected.keys()):
                if columns.get(col) != expected.get(col):
                    evidence = history.change_id if col in LINEAGE else history.columns.get(col)
                    block("column_drift", col, expected.get(col, "absent"),
                          columns.get(col, "absent"), evidence)
            for col in headers or ():
                if col not in history.columns:
                    actions.append(SchemaAction("add_column", name, table, col))
            if headers is not None:
                retained.extend((table, col) for col in sorted(history.columns.keys() - set(headers)))

        indexes = catalog.indexes.get(table, {})
        for extra in sorted(indexes.keys() - {index}):
            block("untracked_index", extra, "absent", "present")
        if history.index:
            if not indexes.get(index):
                block("index_drift", index, "nonunique btree (_period)",
                      "incompatible" if index in indexes else "missing or misplaced", history.index_id)
        elif index in catalog.relations:
            block("relation_collision", index, "unused index name", catalog.relations[index])
        elif headers is not None:
            actions.append(SchemaAction("create_index", name, table, index))

    return SchemaPlan(len(inventory), () if issues else tuple(actions), tuple(issues), tuple(retained))
