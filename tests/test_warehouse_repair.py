import pyarrow as pa
import pytest
from psycopg import sql

from pe_platform.assets import common
from pe_platform.definitions import defs
from pe_platform.warehouse import audit
from pe_platform.warehouse.load_manager import manage_load
from pe_platform.warehouse.planner import PlanningError, Revision, dry_run
from pe_platform.warehouse.reconcile import PhysicalRowMismatch
from pe_platform.warehouse.verify import verify_period


def data(**columns):
    return pa.table({k: pa.array(v, pa.string()) for k, v in columns.items()})


@pytest.fixture
def damaged(connect, delivery):
    """B reused fund from A. Then fund loses a value, note a row, and empty gains one."""
    tables = {"fund": data(id=["1", "2", None]), "empty": data(x=[])}
    source = delivery("A", {**tables, "note": data(x=["1", "2"])}).source
    manage_load(source, "01", "a")
    delivery("B", {**tables, "note": data(x=["1", "3"])})
    assert manage_load(source, "01", "b").tables_reused == 2
    delivery("C", {**tables, "note": data(x=["newer"])})

    def execute(statement, table):
        with connect() as conn:
            return conn.execute(sql.SQL(statement).format(
                sql.Identifier("bronze", f"{source}__{table}")))

    execute("UPDATE {} SET id='9' WHERE id='1'", "fund")
    execute("DELETE FROM {} WHERE x='1'", "note")
    execute("INSERT INTO {} VALUES ('9','x','x','01')", "empty")
    execute("INSERT INTO {} VALUES ('9','other','other','02')", "fund")
    return source


def issues(source):
    return {i["table"] for i in verify_period(source, "01")["issues"]}


def test_repairs_the_loaded_revision_and_audits_actual_deletes(damaged, connect):
    assert issues(damaged) == {"fund", "note", "empty"}
    with pytest.raises(PhysicalRowMismatch):  # An ordinary load refuses the damaged counts.
        manage_load(damaged, "01", "ordinary")

    result = manage_load(damaged, "01", "fix", repair=True)
    assert (result.outcome, result.revision) == ("repair", Revision("jan", "B"))
    assert (result.rows_deleted, result.rows_copied) == (3 + 1 + 1, 5)
    report = verify_period(damaged, "01")
    assert (report["status"], report["version"]) == ("verified", "B")
    with connect() as conn:
        rows = conn.execute("""
            SELECT table_name, action, action_reason, previous_row_count AS previous,
                   rows_deleted AS deleted, rows_copied AS copied, physical_load_id AS supplier
            FROM ops.warehouse_load_table WHERE load_id=%s ORDER BY 1
        """, (result.load_id,)).fetchall()
        other = conn.execute(sql.SQL("SELECT count(*) AS n FROM {} WHERE _period='02'").format(
            sql.Identifier("bronze", f"{damaged}__fund"))).fetchone()["n"]
    assert {r.pop("action_reason") for r in rows} == {"forced_repair"} and other == 1
    assert [tuple(r.values()) for r in rows] == [
        ("empty", "clear", 0, 1, 0, None), ("fund", "replace", 3, 3, 3, result.load_id),
        ("note", "replace", 2, 1, 2, result.load_id),
    ]
    # The next ordinary load moves on to C and reuses the repaired rows.
    following = manage_load(damaged, "01", "c")
    assert (following.outcome, following.tables_reused) == ("revision", 2)
    assert issues(damaged) == set()


def test_failed_repair_changes_nothing(damaged, connect, monkeypatch):
    before = verify_period(damaged, "01")
    record = audit.record_load

    def fail(*args):
        record(*args)
        raise RuntimeError("interrupted")

    monkeypatch.setattr(audit, "record_load", fail)
    with pytest.raises(RuntimeError, match="interrupted"):
        manage_load(damaged, "01", "fix", repair=True)
    after = verify_period(damaged, "01")
    assert (after["issues"], after["load_id"]) == (before["issues"], before["load_id"])


def test_repair_needs_a_load_and_no_replay_target(damaged):
    with pytest.raises(PlanningError, match="not a replay"):
        dry_run(damaged, "01", replay=Revision("jan", "A"), repair=True)
    with pytest.raises(PlanningError, match="Nothing to repair"):
        dry_run(damaged, "02", repair=True)


def test_job_previews_then_repairs(damaged, monkeypatch):
    monkeypatch.setitem(common.BRONZE_FORMATS, damaged, (None, ","))
    monkeypatch.setitem(common._PERIODS, damaged, "01")

    def run(**options):
        config = {"source": damaged, "period": "01", "repair": True, **options}
        result = defs.get_job_def("warehouse_bronze_load_job").execute_in_process(
            run_config={"ops": {"load_bronze_period": {"config": config}}})
        return result.output_for_node("load_bronze_period")

    preview = run()
    assert (preview["mode"], preview["outcome"], preview["version"]) == ("preview", "repair", "B")
    assert preview["estimated_copies"] == 5 and issues(damaged)
    assert run(dry_run=False)["selection"] == "loaded" and not issues(damaged)
