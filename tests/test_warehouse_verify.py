import json

import pyarrow as pa
import pytest
from psycopg import sql

from pe_platform.warehouse import verify
from pe_platform.warehouse.load_manager import manage_load
from pe_platform.warehouse.planner import PlanningError, Revision


def data(**columns):
    return pa.table({k: pa.array(v, pa.string()) for k, v in columns.items()})


FUND = {"id": ["001", "002", "002", None], "% Name": ["İzmir", "", None, "tab\t\"q\""]}


@pytest.fixture
def loaded(connect, delivery):
    """B replaces one table and reuses the other from A."""
    source = delivery("A", {"fund": data(**FUND), "note": data(x=["1", "2"])}).source
    first = manage_load(source, "01", "a")
    delivery("B", {"fund": data(**FUND), "note": data(x=["1", "3"])})
    second = manage_load(source, "01", "b")
    assert (first.outcome, second.tables_reused) == ("initial", 1)

    def change(statement, table="fund"):
        with connect() as conn:
            name = sql.Identifier("bronze", f"{source}__{table}")
            assert conn.execute(sql.SQL(statement).format(name)).rowcount

    return source, first.load_id, change


def issues(source):
    report = verify.verify_period(source, "01")
    assert (report["status"] == "mismatch") == bool(report["issues"])
    return [(i["table"], i["issue"]) for i in report["issues"]]


def test_verifies_replaced_and_reused_tables(loaded):
    source, _, _ = loaded
    report = verify.verify_period(source, "01")
    assert report["status"] == "verified" and report["issues"] == []
    assert (report["version"], report["tables"], report["expected_rows"]) == ("B", 2, 6)
    assert report["tables_from_earlier_loads"] == 1


@pytest.mark.parametrize("statement", [
    "UPDATE {} SET id='009' WHERE id='001'",
    "UPDATE {} SET \"% Name\"='' WHERE \"% Name\" IS NULL",
    "UPDATE {} SET id='001', \"% Name\"='İzmir' WHERE id IS NULL",
])
def test_same_count_corruption_in_reused_rows(loaded, statement):
    source, supplier, change = loaded
    change(statement)
    # Ordinary loads compare metadata only, so they cannot see or repair this.
    assert manage_load(source, "01", "again").outcome == "noop"
    issue, = verify.verify_period(source, "01")["issues"]
    assert (issue["table"], issue["issue"]) == ("fund", "content")
    assert issue["physical_load_id"] == supplier and issue["expected"] != issue["actual"]


def test_count_and_lineage_drift(loaded):
    source, _, change = loaded
    change("UPDATE {} SET _source_version='B' WHERE id='001'")
    change("DELETE FROM {} WHERE x='1'", "note")
    assert issues(source) == [("fund", "lineage"), ("note", "row_count"), ("note", "content")]


def test_other_periods_are_ignored(loaded):
    source, _, change = loaded
    change("INSERT INTO {} VALUES ('9','x','other','other','02')")
    assert issues(source) == []


def test_retained_columns_and_removed_tables_must_be_empty(loaded, delivery):
    source, _, change = loaded
    delivery("C", {"fund": data(**FUND, extra=["1", None, None, None])})
    manage_load(source, "01", "c")
    assert issues(source) == []
    change("INSERT INTO {} VALUES ('1','jan','C','01')", "note")
    assert issues(source) == [("note", "unexpected_rows")]
    change("DELETE FROM {}", "note")
    manage_load(source, "01", "replay", replay=Revision("jan", "A"))
    assert issues(source) == []
    change("UPDATE {} SET extra='1' WHERE id='001'")
    assert issues(source) == [("fund", "retained_values")]


def test_missing_columns_and_tables(loaded, connect):
    source, _, _ = loaded
    with connect() as conn:
        conn.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier("bronze", f"{source}__fund")))
        conn.execute(sql.SQL("ALTER TABLE {} DROP COLUMN x").format(
            sql.Identifier("bronze", f"{source}__note")))
    assert issues(source) == [("fund", "columns"), ("note", "columns")]


def test_cli_exit_codes(loaded, monkeypatch, capsys):
    source, _, change = loaded

    def cli(period):
        monkeypatch.setattr("sys.argv", ["verify", source, period])
        verify.main()

    cli("01")
    assert json.loads(capsys.readouterr().out)["status"] == "verified"
    change("UPDATE {} SET id='secret-value' WHERE id='001'")
    with pytest.raises(SystemExit) as mismatch:
        cli("01")
    output = capsys.readouterr().out
    assert mismatch.value.code == 1 and "secret-value" not in output
    with pytest.raises(PlanningError, match="No warehouse load"):
        verify.verify_period(source, "02")
    with pytest.raises(SystemExit) as absent:
        cli("02")
    assert absent.value.code == 2
