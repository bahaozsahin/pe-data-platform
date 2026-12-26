from types import SimpleNamespace
from unittest.mock import Mock

import dagster as dg
import pyarrow as pa
import pytest
from psycopg import sql

from pe_platform import storage
from pe_platform.assets import common, warehouse_load
from pe_platform.definitions import defs
from pe_platform.warehouse.load_manager import LoadBusy
from pe_platform.warehouse.planner import PlanningError, Revision
from pe_platform.warehouse.recovery import UnresolvedLoadCommit

OP = "load_bronze_period"


def execute(source="form_adv", period="2026-01", **options):
    config = {"source": source, "period": period, **options}
    return defs.get_job_def("warehouse_bronze_load_job").execute_in_process(
        run_config={"ops": {OP: {"config": config}}}, raise_on_error=False,
    )


@pytest.mark.parametrize("options", [
    {"period": ""}, {"period": "2026-13"}, {"period": "2026-Q1"}, {"source": "unknown"},
    {"source": "form_d"}, {"source": "form_d", "period": "2026-Q5"},
    {"file_name": "jan"}, {"version": "A"}, {"file_name": "jan", "version": " "},
])
def test_invalid_config_never_loads(monkeypatch, options):
    monkeypatch.setattr(warehouse_load, "manage_load", lambda *a, **k: pytest.fail("load"))
    assert not execute(dry_run=False, **options).success


def test_quarterly_replay_target_defaults_to_a_preview():
    config = warehouse_load.LoadConfig(
        source="form_d", period="2026-Q1", file_name="quarter", version="B",
    )
    assert config.dry_run and config.target() == Revision("quarter", "B")


@pytest.mark.parametrize("uncertain", [True, False])
def test_safe_failure_and_no_outer_retries(monkeypatch, uncertain):
    calls = []

    def fail(source, period, run_id, *, replay, repair):
        calls.append(run_id)
        if uncertain:
            pending = SimpleNamespace(load_id=184, run_id=run_id,
                                      plan=SimpleNamespace(source=source, period=period))
            raise UnresolvedLoadCommit(pending)
        raise RuntimeError("sensitive-row-value")

    monkeypatch.setattr(warehouse_load, "manage_load", fail)
    result = execute(dry_run=False)
    assert not result.success and calls == [result.run_id]
    error = result.failure_data_for_node(OP).error.to_string()
    assert result.run_id in error and "sensitive-row-value" not in error
    assert ("verify load 184" in error) == uncertain


@pytest.mark.parametrize("error", [PlanningError("no published target"), LoadBusy("period busy")])
def test_failure_explains_planning_and_lock_errors(monkeypatch, error):
    monkeypatch.setattr(warehouse_load, "manage_load", Mock(side_effect=error))
    result = execute(dry_run=False)
    assert not result.success
    assert str(error) in result.failure_data_for_node(OP).error.to_string()


def test_preview_apply_noop_replay_and_drift(connect, delivery, monkeypatch):
    plan = delivery("A", {"fund": pa.table({"id": ["001", None, ""]})}, prepare=False)
    source = plan.source
    monkeypatch.setitem(common.BRONZE_FORMATS, source, (None, ","))
    monkeypatch.setitem(common._PERIODS, source, "01")
    with monkeypatch.context() as patch:
        patch.setattr(storage, "s3_client", lambda: pytest.fail("preview downloaded data"))
        preview = execute(source, "01").output_for_node(OP)
    assert preview["mode"] == "preview" and preview["estimated_copies"] == 3
    assert preview["schema_changes"] == {"create_table": 1, "create_index": 1}
    with connect() as conn:
        assert not conn.execute("SELECT FROM ops.warehouse_schema_change WHERE source=%s",
                                (source,)).fetchall()

    run = execute(source, "01", dry_run=False)
    result = run.output_for_node(OP)
    assert result["outcome"] == "initial" and result["run_id"] == run.run_id
    assert result["files_downloaded"] == 1 and result["parquet_bytes"] > 0
    assert result["rows_copied"] == result["verified_rows"] == 3
    assert not result["recovered_commit"] and result["transaction_ms"] > 0
    metadata = next(e.event_specific_data.metadata for e in run.all_events
                    if e.event_type == dg.DagsterEventType.STEP_OUTPUT)
    assert metadata["load_id"].value == result["load_id"]
    again = execute(source, "01", dry_run=False).output_for_node(OP)
    assert again["outcome"] == "noop" and again["current_load_id"] == result["load_id"]
    assert again["files_downloaded"] == again["rows_copied"] == again["rows_deleted"] == 0
    replay = execute(source, "01", dry_run=False, file_name="jan", version="A")
    assert replay.output_for_node(OP)["outcome"] == "replay"
    with connect() as conn:
        runs = conn.execute("""SELECT dagster_run_id FROM ops.warehouse_load
                               WHERE source=%s ORDER BY load_id""", (source,))
        assert [r["dagster_run_id"] for r in runs] == [run.run_id, replay.run_id]
        table = sql.Identifier("bronze", source + "__fund")
        conn.execute(sql.SQL("ALTER TABLE {} ADD COLUMN drift text").format(table))
    blocked = execute(source, "01")
    assert not blocked.success
    assert "column_drift" in blocked.failure_data_for_node(OP).error.to_string()
