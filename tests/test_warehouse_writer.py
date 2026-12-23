"""Exercise real PostgreSQL COPY and rollback against disposable published revisions."""
from dataclasses import replace

import pyarrow as pa
import pytest
from psycopg import errors, sql

from pe_platform import manifest
from pe_platform.warehouse import writer
from pe_platform.warehouse.inputs import InputError, prepare_inputs
from pe_platform.warehouse.loader import execute_load
from pe_platform.warehouse.planner import PlanningError, dry_run
from pe_platform.warehouse.reconcile import PhysicalRowMismatch

FUND = 'Fund "D"'
OLD = pa.table({"id": ["old"]})
NEW = pa.table({"id": ["new"]})


def _table(source, name):
    return sql.Identifier("bronze", f"{source}__{name}")


def _initial(connect, plan):
    with prepare_inputs(plan) as prepared, connect() as conn:
        execute_load(conn, prepared, "initial")


def _values(conn, source, name):
    query = sql.SQL("SELECT id FROM {} WHERE _period='01'").format(_table(source, name))
    return [r["id"] for r in conn.execute(query)]


def test_selective_write_and_reader_visibility(connect, delivery, monkeypatch):
    first = delivery("A", {FUND: OLD, "keep": OLD, "clear": OLD, "gone": OLD})
    _initial(connect, first)
    noop = dry_run(first.source, "01")
    with prepare_inputs(noop) as prepared, connect() as conn, conn.transaction():
        conn.execute("SET TRANSACTION READ ONLY")
        assert writer.write_period(conn, prepared) == ()

    empty = OLD.slice(0, 0)
    next_plan = delivery("B", {FUND: NEW, "keep": OLD, "clear": empty, "add": NEW, "empty": empty})
    source = first.source
    with connect() as reader, connect() as conn, prepare_inputs(next_plan) as prepared:
        reader.autocommit = True
        reader.execute("SET statement_timeout = '2s'")
        original = writer._copy

        def observe_delete(conn, table, before, path):
            if before.action.table_name == FUND:
                assert _values(conn, source, FUND) == []
                assert _values(reader, source, FUND) == ["old"]
            return original(conn, table, before, path)

        monkeypatch.setattr(writer, "_copy", observe_delete)
        with conn.transaction():
            conn.execute(sql.SQL("INSERT INTO {} VALUES ('other','feb','A','02')")
                         .format(_table(source, FUND)))
            results = writer.write_period(conn, prepared)
            assert all(r.duration_ms >= 0 for r in results)
            assert {r.baseline.action.table_name: (r.rows_deleted, r.rows_copied, r.verified_rows)
                    for r in results} == {
                FUND: (1, 1, 1), "keep": (0, 0, 1), "clear": (1, 0, 0),
                "gone": (1, 0, 0), "add": (0, 1, 1), "empty": (0, 0, 0),
            }
            assert _values(reader, source, FUND) == ["old"]
            assert _values(conn, source, FUND) == ["new"]
        assert _values(reader, source, FUND) == ["new"]
        other = sql.SQL("SELECT id FROM {} WHERE _period='02'").format(_table(source, FUND))
        assert reader.execute(other).fetchone()["id"] == "other"


def test_exact_text_batches_and_explicit_columns(connect, delivery):
    _initial(connect, delivery("A", {FUND: pa.table({"id": ["old"], "retired": ["x"]})}))
    values = ["007", "", None, "İpek\t\r\n", r"\N", "\\", "007"] * 600
    data = pa.table({'a"b': ["z"] * len(values), "id": values})
    plan = delivery("B", {FUND: data})
    with connect() as conn, prepare_inputs(plan) as prepared:
        with pytest.raises(PlanningError, match="transaction"):
            writer.write_period(conn, prepared)
        with conn.transaction(force_rollback=True):
            result, = writer.write_period(conn, prepared)
            assert result.rows_copied == result.verified_rows == len(values)
            rows = conn.execute(sql.SQL("SELECT * FROM {}").format(_table(plan.source, FUND)))
            actual = pa.Table.from_pylist(rows.fetchall())
            assert actual["retired"].null_count == len(values)
            copied = actual.select(data.column_names)
            assert manifest.content_sha256(copied) == manifest.content_sha256(data)
        assert _values(conn, plan.source, FUND) == ["old"]


def test_identical_reissue_runs_in_read_only_transaction(connect, delivery):
    _initial(connect, delivery("A", {FUND: OLD}))
    plan = delivery("B", {FUND: OLD})
    with prepare_inputs(plan) as prepared, connect() as conn, conn.transaction():
        conn.execute("SET TRANSACTION READ ONLY")
        result, = writer.write_period(conn, prepared)
        assert result.verified_rows == 1 and result.baseline.supplier.version == "A"
        assert result.rows_copied == result.rows_deleted == 0


def test_complete_preflight_before_writes(connect, delivery, tmp_path):
    plan = delivery("A", {"a": NEW, "z": NEW})
    with connect() as conn, prepare_inputs(plan) as prepared, conn.transaction(force_rollback=True):
        for files in ({"a": prepared.files["a"]}, {**prepared.files, "z": tmp_path / "absent"}):
            with pytest.raises(InputError):
                writer.write_period(conn, replace(prepared, files=files))
            assert _values(conn, plan.source, "a") == []
        conn.execute(sql.SQL("INSERT INTO {} VALUES ('stray','jan','A','01')")
                     .format(_table(plan.source, "z")))
        with pytest.raises(PhysicalRowMismatch, match="z before"):
            writer.write_period(conn, prepared)
        assert _values(conn, plan.source, "a") == []


@pytest.mark.parametrize("failure", ["DELETE", "COPY", "interrupted"])
def test_late_failure_rolls_back_the_whole_period(connect, delivery, failure):
    _initial(connect, delivery("A", {"a": OLD, "z": OLD}))
    plan = delivery("B", {"a": NEW, "z": pa.table({"id": ["good"] * 4096 + ["bad"]})})
    table = _table(plan.source, "z")
    with connect() as conn, prepare_inputs(plan) as prepared:
        if failure == "interrupted":
            conn.execute(sql.SQL("ALTER TABLE {} ADD CHECK (id <> 'bad')").format(table))
            error = pytest.raises(errors.CheckViolation)
        else:
            conn.execute("""CREATE FUNCTION pg_temp.skip_row() RETURNS trigger
                            LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$""")
            event = sql.SQL("DELETE") if failure == "DELETE" else sql.SQL("INSERT")
            conn.execute(sql.SQL("""CREATE TRIGGER skip BEFORE {} ON {}
                                    FOR EACH ROW EXECUTE FUNCTION pg_temp.skip_row()""")
                         .format(event, table))
            error = pytest.raises(PhysicalRowMismatch, match=f"z {failure}")
        with error, conn.transaction():
            writer.write_period(conn, prepared)
        for name in ("a", "z"):
            assert _values(conn, plan.source, name) == ["old"]
        conn.rollback()
