"""Build the statement and its audit definition from the same validated action."""
from psycopg import sql

from pe_platform.warehouse.schema import SchemaAction

LINEAGE_ORDER = ("_source_file", "_source_version", "_period")


def statement(action: SchemaAction) -> tuple[sql.Composed, dict]:
    table = sql.Identifier("bronze", action.physical_table_name)
    name = sql.Identifier(action.object_name)
    match action.change_type:
        case "create_table":
            columns = [
                sql.SQL("{} text").format(sql.Identifier(c)) for c in action.source_columns
            ]
            columns.extend(sql.SQL("{} text NOT NULL").format(sql.Identifier(c)) for c in LINEAGE_ORDER)
            return sql.SQL("CREATE TABLE {} ({})").format(table, sql.SQL(", ").join(columns)), {
                "source_columns": action.source_columns, "source_type": "text",
                "lineage_columns": LINEAGE_ORDER,
            }
        case "add_column":
            return sql.SQL("ALTER TABLE {} ADD COLUMN {} text").format(table, name), {
                "column": action.object_name, "data_type": "text", "nullable": True,
            }
        case "create_index":
            return sql.SQL('CREATE INDEX {} ON {} USING btree ("_period")').format(name, table), {
                "method": "btree", "columns": ["_period"], "unique": False,
            }
        case _:
            raise ValueError(f"Unsupported schema action: {action.change_type}")
