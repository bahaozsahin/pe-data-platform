"""Read the bronze namespace and its committed history in the caller's snapshot."""
from dataclasses import dataclass, field


@dataclass
class History:
    columns: dict[str, int | None] = field(default_factory=dict)
    change_id: int | None = None
    index: str | None = None
    index_id: int | None = None


@dataclass
class Catalog:
    limit: int
    relations: dict[str, str] = field(default_factory=dict)
    columns: dict[str, dict[str, str]] = field(default_factory=dict)
    indexes: dict[str, dict[str, bool]] = field(default_factory=dict)
    history: dict[str, History] = field(default_factory=dict)
    owners: dict[str, set[tuple[str, str]]] = field(default_factory=dict)


# A successfully loaded header remains established even after removal or replay.
# A committed DDL event establishes the object even if no load ever succeeded.
_HISTORY = """
    SELECT DISTINCT l.source, m.table_name, m.column_names, NULL::bigint AS change_id,
           NULL AS change_type, NULL AS object_name
    FROM ops.warehouse_load l JOIN ops.bronze_table m USING (source, file_name, version)
    UNION ALL
    SELECT source, table_name,
           CASE change_type WHEN 'create_table' THEN m.column_names
                WHEN 'add_column' THEN ARRAY[c.column_name] END,
           change_id, change_type, object_name
    FROM ops.warehouse_schema_change c JOIN ops.bronze_table m
        USING (source, file_name, version, table_name)
    ORDER BY change_id NULLS FIRST
"""

_COLUMNS = """
    SELECT r.relname, a.attname,
           format_type(a.atttypid, a.atttypmod)
           || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END
           || CASE WHEN a.attgenerated <> '' THEN ' GENERATED'
                   WHEN a.attidentity <> '' THEN ' IDENTITY'
                   WHEN a.atthasdef THEN ' DEFAULT' ELSE '' END AS definition
    FROM pg_catalog.pg_class r JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid
    WHERE r.relnamespace = 'bronze'::regnamespace AND r.relkind = 'r'
      AND a.attnum > 0 AND NOT a.attisdropped
"""

_INDEXES = """
    SELECT t.relname, i.relname AS name,
           am.amname = 'btree' AND x.indisvalid AND x.indisready AND x.indislive
           AND NOT x.indisunique AND x.indpred IS NULL AND x.indexprs IS NULL
           AND x.indnatts = 1 AND x.indnkeyatts = 1 AND a.attname = '_period' AS compatible
    FROM pg_catalog.pg_index x
    JOIN pg_catalog.pg_class t ON t.oid = x.indrelid
    JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid
    JOIN pg_catalog.pg_am am ON am.oid = i.relam
    LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.indkey[0]
    WHERE t.relnamespace = 'bronze'::regnamespace
"""


def inspect_catalog(conn) -> Catalog:
    settings = conn.execute("SHOW max_identifier_length").fetchone()
    catalog = Catalog(int(settings["max_identifier_length"]))
    for row in conn.execute("""
        SELECT relname, relkind FROM pg_catalog.pg_class
        WHERE relnamespace = 'bronze'::regnamespace
    """):
        catalog.relations[row["relname"]] = row["relkind"]
    for row in conn.execute(_COLUMNS):
        catalog.columns.setdefault(row["relname"], {})[row["attname"]] = row["definition"]
    for row in conn.execute(_INDEXES):
        catalog.indexes.setdefault(row["relname"], {})[row["name"]] = row["compatible"]
    for row in conn.execute(_HISTORY):
        source, name = row["source"], row["table_name"]
        table = f"{source}__{name}"
        catalog.owners.setdefault(table, set()).add((source, name))
        history = catalog.history.setdefault(table, History())
        history.change_id = history.change_id or row["change_id"]
        for column in row["column_names"] or ():
            history.columns[column] = row["change_id"]
        if row["change_type"] == "create_index":
            history.index, history.index_id = row["object_name"], row["change_id"]
            catalog.owners.setdefault(history.index, set()).add((source, name))
    return catalog
