from uuid import uuid4

import dagster as dg
import pytest
from psycopg import sql
from warehouse_fixtures import events, publish

from pe_platform.assets import schema_prepare
from pe_platform.definitions import defs
from pe_platform.warehouse.manager import SchemaBusy, UnresolvedCommit
from pe_platform.warehouse.planner import Revision

OP = "prepare_bronze_schema"
TARGET = {"source": "form_adv", "period": "2099-01"}


def execute(**config):
    job = defs.get_job_def("warehouse_schema_prepare_job")
    return job.execute_in_process(
        run_config={"ops": {OP: {"config": TARGET | config}}}, raise_on_error=False,
    )


@pytest.mark.parametrize("invalid", [
    {"source": "unknown"}, {"period": ""}, {"period": "2026-13"}, {"period": "2026-Q1"},
    {"source": "form_d"}, {"source": "form_d", "period": "2026-Q5"},
    {"file_name": "jan"}, {"version": "A"}, {"file_name": " ", "version": "A"},
])
def test_invalid_target(invalid):
    with pytest.raises(dg.Failure):
        schema_prepare.SchemaConfig(**(TARGET | invalid)).target()


def test_form_d_and_required_fields():
    job = defs.get_job_def("warehouse_schema_prepare_job")
    for field, value in TARGET.items():
        with pytest.raises(dg.DagsterInvalidConfigError):
            dg.validate_run_config(job, {"ops": {OP: {"config": {field: value}}}})
    cfg = schema_prepare.SchemaConfig(
        source="form_d", period="2026-Q1", file_name="quarter", version="B",
    )
    assert cfg.dry_run and cfg.target() == Revision("quarter", "B")


@pytest.mark.parametrize("error", [SchemaBusy, UnresolvedCommit])
def test_manager_failure_has_run_id_and_no_outer_retry(monkeypatch, error):
    calls = []

    def fail(source, period, run_id, *, replay):
        calls.append(run_id)
        raise error("interrupted")

    monkeypatch.setattr(schema_prepare, "manage_schema", fail)
    result = execute(dry_run=False)
    assert not result.success and calls == [result.run_id]
    failure = result.failure_data_for_node(OP).error.to_string()
    assert error.__name__ in failure and result.run_id in failure


def test_preview_apply_replay_noop_and_drift(connect):
    version, name = uuid4().hex, uuid4().hex
    publish(connect, "form_adv", version, {name: ["id"]}, period=TARGET["period"])
    preview = execute()
    plan = preview.output_for_node(OP)
    assert plan["mode"] == "preview" and plan["status"] == "changes_required"
    assert plan["version"] == version and plan["planned_tables"] == plan["planned_indexes"] == 1
    assert not [e for e in events(connect, "form_adv") if e["version"] == version]

    target = {"file_name": plan["file_name"], "version": version, "dry_run": False}
    publish(connect, "form_adv", uuid4().hex, {name: ["id", "new"]}, period=TARGET["period"])
    apply = execute(**target)
    summary = apply.output_for_node(OP)
    assert summary["selection"] == "explicit" and summary["status"] == "prepared"
    assert summary["final_schema_status"] == "ready" and summary["columns_added"] == 0
    assert summary["attempts"] == 1 and summary["retries"] == 0
    rows = [e for e in events(connect, "form_adv") if e["version"] == version]
    assert len(rows) == summary["audit_events_written"] == 2
    assert all(e["dagster_run_id"] == apply.run_id for e in rows)
    metadata = next(e.event_specific_data.metadata for e in apply.all_events
                    if e.event_type == dg.DagsterEventType.STEP_OUTPUT)
    assert metadata["event_ids"].value == [e["change_id"] for e in rows]
    assert execute(**target).output_for_node(OP)["status"] == "noop"
    assert execute().output_for_node(OP)["planned_columns"] == 1
    assert not execute(file_name="jan", version="unpublished").success

    with connect() as conn:
        conn.execute(sql.SQL("ALTER TABLE {} DROP COLUMN id").format(
            sql.Identifier("bronze", f"form_adv__{name}")))
    for result in (execute(), execute(**target)):
        assert not result.success
        assert "column_drift" in result.failure_data_for_node(OP).error.to_string()
    assert [e for e in events(connect, "form_adv") if e["version"] == version] == rows
