from types import SimpleNamespace

import dagster as dg
import pyarrow as pa
import pytest

from pe_platform import storage
from pe_platform.assets import common
from pe_platform.definitions import defs
from pe_platform.warehouse.load_manager import manage_load
from pe_platform.warehouse.planner import PlanningError, Revision
from pe_platform.warehouse.verify import verify_period


def tables(fund):
    return {"fund": pa.table({"id": [fund, None]}), "note": pa.table({"id": ["same"]})}


def materialize(source):
    @dg.asset
    def loaded(context: dg.AssetExecutionContext):
        return common.load_warehouse(context, source)

    return dg.materialize([loaded], raise_on_error=False)


def metadata(run):
    assert run.success
    event, = run.asset_materializations_for_node("loaded")
    return {key: value.value for key, value in event.metadata.items()}


@pytest.mark.parametrize("source", ["form_adv", "form_d"])
def test_job_loads_postgres_after_bronze(source):
    graph = defs.resolve_job_def(f"{source}_job").asset_layer.asset_graph
    asset = graph.get(dg.AssetKey(f"pg_bronze_{source}"))
    assert asset.parent_keys == {dg.AssetKey(f"bronze_{source}")}


def test_loads_only_new_revisions_and_keeps_deliberate_replays(delivery, monkeypatch):
    source = delivery("A", tables("a"), prepare=False).source
    first = materialize(source)
    result = metadata(first)
    assert (result["periods_loaded"], result["rows_copied"], result["tables_reused"]) == (1, 3, 0)
    delivery("B", tables("b"))
    result = metadata(materialize(source))
    assert (result["verified_rows"], result["rows_copied"], result["rows_deleted"]) == (3, 2, 2)
    assert (result["tables_replaced"], result["tables_reused"]) == (1, 1)

    def unchanged(version):
        with monkeypatch.context() as patch:
            patch.setattr(common, "manage_load", lambda *a: pytest.fail("unexpected load"))
            result = metadata(materialize(source))
        assert result["periods_loaded"] == result["verified_rows"] == 0
        report = verify_period(source, "01")
        assert (report["status"], report["version"]) == ("verified", version)

    unchanged("B")
    with monkeypatch.context() as patch:  # Another run finished after this one listed "01".
        patch.setattr(storage, "pending_warehouse", lambda source: ["01"])
        result = metadata(materialize(source))
        assert (result["periods_loaded"], result["load_ids"]) == (0, {})
    manage_load(source, "01", "restore", replay=Revision("jan", "A"))
    unchanged("A")
    manage_load(source, "01", "fix", repair=True)
    unchanged("A")
    delivery("C", tables("c"))
    assert list(metadata(materialize(source))["load_ids"]) == ["01"]
    unchanged("C")


def test_one_failed_period_stops_no_other_and_hides_values(monkeypatch):
    loaded = []

    def load(source, period, run_id):
        if period == "02":
            raise RuntimeError("sensitive-row-value")
        if period == "03":
            raise PlanningError("column_drift")
        loaded.append(period)
        return SimpleNamespace(
            revision=Revision("f", "A"), load_id=7, verified_rows=5, rows_copied=5,
            rows_deleted=0, tables_verified=1, tables_replaced=0, tables_reused=0,
            files_downloaded=1, elapsed_ms=1.5,
        )

    monkeypatch.setattr(storage, "pending_warehouse", lambda source: ["01", "02", "03", "04"])
    monkeypatch.setattr(common, "manage_load", load)
    run = materialize("demo")
    assert not run.success and loaded == ["01", "04"]
    failure = run.failure_data_for_node("loaded")
    error = failure.error.to_string()
    assert "'02': 'RuntimeError'" in error and "column_drift" in error
    assert "sensitive-row-value" not in error
    assert failure.user_failure_data.metadata["load_ids"].value == {"01": 7, "04": 7}
