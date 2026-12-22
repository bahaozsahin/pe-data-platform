from uuid import uuid4

import pytest

from pe_platform import storage
from pe_platform.warehouse.__main__ import report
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


def test_dry_run_against_committed_history(connect, monkeypatch):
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
