import json
from uuid import uuid4

import pytest
from psycopg import sql

from pe_platform import storage
from pe_platform.warehouse.__main__ import main, report
from pe_platform.warehouse.planner import PlanningError, Revision, _decision, _table_action, dry_run

UNCHANGED = {
    "table_name": "fund", "change_type": "unchanged", "previous_rows": 5, "row_count": 5,
    "schema_changed": False, "content_changed": False, "row_count_changed": False,
    "column_order_changed": False, "rejects_changed": False,
}


@pytest.mark.parametrize("change,flags,action,reason", [
    ("initial", {}, "insert", "initial_load"),
    ("added", {}, "insert", "table_added"),
    ("removed", {}, "remove", "table_removed"),
    ("incomparable", {}, "replace", "checksum_incompatible"),
    ("changed", {"schema_changed": True, "content_changed": True}, "replace", "schema_changed"),
    ("changed", {"content_changed": True}, "replace", "content_changed"),
    ("changed", {"rejects_changed": True}, "reuse", "rejects_only"),
    ("changed", {"column_order_changed": True}, "reuse", "column_order_only"),
    ("changed", {"column_order_changed": True, "rejects_changed": True}, "reuse", "rejects_and_order"),
    ("changed", {"row_count": 0}, "clear", "table_emptied"),
    ("unchanged", {"row_count": 0, "previous_rows": 0}, "reuse", "unchanged"),
])
def test_decisions(change, flags, action, reason):
    assert _decision(UNCHANGED | {"change_type": change} | flags) == (action, reason)


def test_missing_writer_blocks_reuse():
    with pytest.raises(PlanningError, match="provenance_mismatch"):
        _table_action(UNCHANGED | {"verified_rows": 5, "supplied_rows": None})


def test_dry_run_against_committed_history(connect, monkeypatch, capsys):
    source = uuid4().hex
    monkeypatch.setattr(storage, "s3", lambda: pytest.fail("preview accessed the lake"))

    def publish(version, tables):
        with connect() as conn:
            conn.execute(
                """INSERT INTO ops.ingestion_file (source,file_name,version,period,raw_key,sha256,
                   size_bytes,downloaded_at,bronze_at,bronze_table_count,bronze_rows,rejected_rows)
                   VALUES (%s,'jan',%s,'01','raw','zip',1,clock_timestamp(),now(),%s,%s,0)""",
                (source, version, len(tables), sum(n for _, n, _ in tables)),
            )
            for name, count, digest in tables:
                conn.execute(
                    """INSERT INTO ops.bronze_table (source,file_name,version,table_name,member_name,
                       parquet_key,row_count,rejected_rows,column_names,content_sha256,
                       checksum_version,manifest_origin,run_id)
                       VALUES (%s,'jan',%s,%s,'member',%s,%s,0,ARRAY['id'],%s,1,'live','run')""",
                    (source, version, name, f"bronze/{source}/{version}/{name}/data.parquet",
                     count, digest * 64),
                )

    original = [("fund", 10, "a"), ("small", 2, "b")]
    publish("A", original)
    initial = dry_run(source, "01")
    assert initial.outcome == "initial" and initial.estimated_copies == 12
    assert initial.actions[0].column_names == ("id",)
    assert initial.actions[0].content_sha256 == "a" * 64
    assert report(initial)["schema"]["action_counts"] == {
        "create_table": 2, "create_index": 2, "add_column": 0,
    }
    fund = sql.Identifier("bronze", f"{source}__fund")
    index = sql.Identifier("bronze", f"{source}__fund_period_ix")
    with connect() as conn:
        for name, _, _ in original:
            table = f"{source}__{name}"
            conn.execute(sql.SQL("""
                CREATE TABLE bronze.{} (id text, _period text NOT NULL,
                    _source_file text NOT NULL, _source_version text NOT NULL)
            """).format(sql.Identifier(table)))
            conn.execute(sql.SQL("CREATE INDEX {} ON bronze.{} (_period)").format(
                sql.Identifier(table + "_period_ix"), sql.Identifier(table)))
            if name == "fund":
                conn.execute("""
                    INSERT INTO ops.warehouse_schema_change
                    (source,file_name,version,table_name,physical_table_name,change_type,
                     object_name,change_details,dagster_run_id,duration_ms)
                    VALUES (%s,'jan','A','fund',%s,'create_table',%s,
                       '{"source_type":"text","source_columns":["id"],
                         "lineage_columns":["_source_file","_source_version","_period"]}','ddl',1)
                """, (source, table, table))
            conn.execute("""
                INSERT INTO ops.warehouse_schema_change
                (source,file_name,version,table_name,physical_table_name,change_type,
                 object_name,change_details,dagster_run_id,duration_ms)
                VALUES (%s,'jan','A',%s,%s,'create_index',%s,
                       '{"method":"btree","columns":["_period"],"unique":false}','ddl',1)
            """, (source, name, table, table + "_period_ix"))
    # Only fund has a creation event. Load history later establishes small's headers.
    assert [i.table for i in dry_run(source, "01").schema.issues] == [f"{source}__small"]
    with connect() as conn:
        load = conn.execute(
            """INSERT INTO ops.warehouse_load (source,file_name,version,dagster_run_id,
               started_at,rows_loaded,tables_loaded,load_reason)
               VALUES (%s,'jan','A','run',now(),12,2,'initial') RETURNING load_id""", (source,),
        ).fetchone()["load_id"]
        for a in initial.actions:
            conn.execute(
                """INSERT INTO ops.warehouse_load_table VALUES
                   (%s,%s,%s,%s,0,%s,%s,0,%s,%s,1)""",
                (load, a.table_name, a.action, a.reason, a.expected_rows,
                 a.expected_rows, a.estimated_copies, load),
            )
    noop = dry_run(source, "01")
    assert noop.outcome == "noop" and not noop.actions
    assert noop.schema.status == "ready" and noop.schema.tables_inspected == 2
    with connect() as conn:
        conn.execute(sql.SQL("DROP INDEX {}").format(index))
        conn.execute(sql.SQL("ALTER TABLE {} DROP COLUMN id").format(fund))
    drift = dry_run(source, "01")
    assert drift.outcome == "noop" and drift.schema.status == "blocked"
    assert {i.code for i in drift.schema.issues} == {"column_drift", "index_drift"}
    assert all(i.change_id for i in drift.schema.issues)
    monkeypatch.setattr("sys.argv", ["warehouse", source, "01"])
    with pytest.raises(SystemExit) as exit_info:
        main()
    assert exit_info.value.code == 1
    assert json.loads(capsys.readouterr().out)["schema"]["status"] == "blocked"
    publish("B", [("new", 0, "c"), ("small", 0, "d")])
    publish("C", original)
    reissue = dry_run(source, "01")
    assert reissue.outcome == "revision" and reissue.warehouse_revision == Revision("jan", "A")
    assert [a.physical_load_id for a in reissue.actions] == [load, load]
    assert report(reissue)["write_reduction_pct"] == 100
    replay = dry_run(source, "01", replay=Revision("jan", "B"))
    assert replay.outcome == "replay"
    assert [a.action for a in replay.actions] == ["remove", "insert", "clear"]
    assert replay.estimated_deletes == 12 and replay.estimated_copies == 0
    assert replay.schema.issues == drift.schema.issues
    publish("D", [("fund", 10, "a"), ("small", 2, "f")])
    result = report(dry_run(source, "01"))
    assert result["estimated_deletes"] == result["estimated_copies"] == 2
    assert result["rows_to_reuse"] == 10 and result["write_reduction_pct"] == 83.33
    with connect() as conn:
        assert conn.execute("SELECT count(*) FROM ops.warehouse_load WHERE source=%s",
                            (source,)).fetchone()["count"] == 1
        conn.execute("UPDATE ops.ingestion_file SET bronze_rows=13 WHERE source=%s AND version='D'",
                     (source,))
    with pytest.raises(PlanningError, match="inventory_unavailable"):
        dry_run(source, "01")
    with pytest.raises(PlanningError, match="inventory_unavailable"):
        dry_run(source, "02", replay=Revision("jan", "B"))
