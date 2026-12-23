from dataclasses import replace
from uuid import uuid4

import pytest
from psycopg import errors, sql

from pe_platform.warehouse import prepare
from pe_platform.warehouse.planner import PlanningError, Revision, dry_run


def publish(connect, source, version, tables):
    with connect() as conn:
        conn.execute("""
            INSERT INTO ops.ingestion_file
                (source,file_name,version,period,raw_key,sha256,size_bytes,downloaded_at,
                 bronze_at,bronze_table_count,bronze_rows,rejected_rows)
            VALUES (%s,'jan',%s,'01','raw','zip',1,clock_timestamp(),now(),%s,0,0)
        """, (source, version, len(tables)))
        for name, headers in tables.items():
            conn.execute("""
                INSERT INTO ops.bronze_table
                    (source,file_name,version,table_name,member_name,parquet_key,row_count,
                     rejected_rows,column_names,content_sha256,checksum_version,manifest_origin,run_id)
                VALUES (%s,'jan',%s,%s,'member',%s,0,0,%s,repeat('a',64),1,'live','publish')
            """, (source, version, name, f"bronze/{source}/{version}/{name}/data.parquet", headers))


def events(connect, source):
    with connect() as conn:
        return conn.execute("""
            SELECT * FROM ops.warehouse_schema_change WHERE source=%s ORDER BY change_id
        """, (source,)).fetchall()


def test_prepare_exact_names_new_headers_and_replay(connect):
    source = uuid4().hex
    name = 'Fund "D"'
    table = sql.Identifier("bronze", f"{source}__{name}")
    headers = ["select", " Name", 'a"b', "x); DROP TABLE t; --"]
    publish(connect, source, "A", {name: headers})
    with connect() as conn:
        conn.autocommit = True
        first = prepare.prepare_schema(conn, source, "01", "create")
        assert len(first) == 2
        assert prepare.prepare_schema(conn, source, "01", "repeat") == ()
        conn.execute(sql.SQL("""
            INSERT INTO {} ("select", _source_file, _source_version, _period)
            VALUES ('old','jan','A','01')
        """).format(table))
        publish(connect, source, "B", {name: [*reversed(headers), "€", "Net Value"]})
        second = prepare.prepare_schema(conn, source, "01", "extend")
        assert len(second) == 2
        assert prepare.prepare_schema(conn, source, "01", "replay", replay=Revision("jan", "A")) == ()
        row = conn.execute(sql.SQL("SELECT * FROM {}").format(table)).fetchone()
        assert list(row) == [*headers, "_source_file", "_source_version", "_period", "€", "Net Value"]
        assert row["select"] == "old" and row["€"] is None and row["Net Value"] is None
        assert not conn.execute("SELECT FROM ops.warehouse_load WHERE source=%s", (source,)).fetchone()

    history = events(connect, source)
    assert tuple(e["change_id"] for e in history) == first + second
    assert [(e["change_type"], e["version"], e["dagster_run_id"]) for e in history] == [
        ("create_table", "A", "create"), ("create_index", "A", "create"),
        ("add_column", "B", "extend"), ("add_column", "B", "extend"),
    ]
    assert history[0]["change_details"]["source_columns"] == headers
    assert [e["column_name"] for e in history[2:]] == ["€", "Net Value"]
    assert all(e["duration_ms"] >= 0 and e["applied_at"] for e in history)


@pytest.mark.parametrize("failure,error", [
    ("ddl", errors.UndefinedColumn), ("audit", errors.CheckViolation),
    ("verification", PlanningError), ("order", PlanningError),
])
def test_failed_second_table_rolls_back_and_resumes(connect, monkeypatch, failure, error):
    source = uuid4().hex
    publish(connect, source, "A", {"a": ["id"], "b": ["id", "other"], "c": ["id"]})
    original = prepare.statement

    def invalid_statement(action):
        ddl, details = original(action)
        if action.table_name != "b":
            return ddl, details
        if failure == "order":
            ddl, _ = original(replace(action, source_columns=action.source_columns[::-1]))
        elif action.change_type == "create_index":
            if failure == "audit":
                details["unique"] = True
            else:
                key = "missing" if failure == "ddl" else "id"
                ddl = sql.SQL("CREATE INDEX {} ON {} ({})").format(
                    sql.Identifier(action.object_name),
                    sql.Identifier("bronze", action.physical_table_name), sql.Identifier(key),
                )
        return ddl, details

    with connect() as conn:
        with monkeypatch.context() as patch:
            patch.setattr(prepare, "statement", invalid_statement)
            with pytest.raises(error):
                prepare.prepare_schema(conn, source, "01", "interrupted")
        # Inspect from a separate connection before the original session closes.
        assert [e["table_name"] for e in events(connect, source)] == ["a", "a"]
        remaining = dry_run(source, "01").schema
        assert [a.table_name for a in remaining.actions] == ["b", "b", "c", "c"]
        assert len(prepare.prepare_schema(conn, source, "01", "resume")) == 4
        assert dry_run(source, "01").schema.status == "ready"
        assert len(events(connect, source)) == 6


def test_refuse_outer_transaction_and_recheck_blockers_before_writing(connect):
    source = uuid4().hex
    publish(connect, source, "A", {"a": ["id"], "b": ["id"]})
    assert dry_run(source, "01").schema.status == "changes_required"
    with connect() as conn:
        with conn.transaction():
            conn.execute(sql.SQL("CREATE VIEW bronze.{} AS SELECT 1").format(
                sql.Identifier(f"{source}__b")))
            with pytest.raises(PlanningError, match="idle"):
                prepare.prepare_schema(conn, source, "01", "nested")
        with pytest.raises(PlanningError, match="untracked_table"):
            prepare.prepare_schema(conn, source, "01", "blocked")
    assert not events(connect, source)


def test_data_noop_can_prepare_a_previously_unmanaged_period_index(connect):
    source = uuid4().hex
    publish(connect, source, "A", {"fund": ["id"]})
    with connect() as conn:
        conn.execute(sql.SQL("""
            CREATE TABLE {} (id text, _source_file text NOT NULL,
                             _source_version text NOT NULL, _period text NOT NULL)
        """).format(sql.Identifier("bronze", f"{source}__fund")))
        conn.execute("""
            WITH loaded AS (
                INSERT INTO ops.warehouse_load
                    (source,file_name,version,dagster_run_id,started_at,
                     rows_loaded,tables_loaded,load_reason)
                VALUES (%s,'jan','A','initial',now(),0,1,'initial') RETURNING load_id
            )
            INSERT INTO ops.warehouse_load_table
            SELECT load_id,'fund','insert','initial_load',0,0,0,0,0,NULL,1 FROM loaded
        """, (source,))
    plan = dry_run(source, "01")
    assert plan.outcome == "noop" and not plan.actions
    with connect() as conn:
        assert len(prepare.prepare_schema(conn, source, "01", "index")) == 1
        assert prepare.prepare_schema(conn, source, "01", "repeat") == ()
    assert [e["change_type"] for e in events(connect, source)] == ["create_index"]
