import json
import os
from contextlib import nullcontext
from time import monotonic
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import fingerprint
import fixtures
import psycopg
import pyarrow as pa
import pytest
from datasets import generate
from psycopg import sql
from psycopg.rows import dict_row

from pe_platform import manifest, storage
from pe_platform.warehouse.catalog import Catalog
from pe_platform.warehouse.ddl import LINEAGE_ORDER
from pe_platform.warehouse.planner import LoadAction, LoadPlan, Revision, TableAction
from pe_platform.warehouse.schema import SchemaPlan


def test_atomic_publication(tmp_path):
    path = tmp_path / "report.json"
    fingerprint.save(path, {"verified": True})
    with pytest.raises(FileExistsError):
        fingerprint.save(path, {"verified": False})
    with pytest.raises(TypeError):
        fingerprint.save(tmp_path / "partial.json", {"value": object()})
    assert list(tmp_path.iterdir()) == [path]
    assert json.loads(path.read_text()) == {"verified": True}


def test_read_only_destination_refuses_missing_bucket(tmp_path, monkeypatch):
    dataset = tmp_path / "dataset"
    generate(dataset, sizes=[2])
    conn, lake = Mock(), Mock()
    lake.list_buckets.return_value = {"Buckets": []}
    monkeypatch.setattr(storage, "warehouse", lambda: nullcontext(conn))
    monkeypatch.setattr(storage, "s3", lambda: pytest.fail("unexpected bucket initialization"))
    monkeypatch.setattr(storage, "s3_client", lambda: lake)
    locks = []
    monkeypatch.setattr(fixtures, "_guard", lambda *_: locks.append("fixture"))
    monkeypatch.setattr(fixtures, "_lock", lambda *_: locks.append("warehouse"))
    with pytest.raises(ValueError, match="bucket"), fixtures.destination(
        dataset, "missing", read_only=True,
    ):
        pytest.fail("accepted a missing bucket")
    conn.execute.assert_called_once_with("SET default_transaction_read_only = on")
    assert locks == ["fixture", "warehouse"]


def test_physical_value_drift_with_unchanged_count():
    if not os.getenv("PUBLICATION_TEST_HOST"):
        pytest.skip("needs publication_test")
    table = uuid4().hex
    name = sql.Identifier("bronze", table)
    expected = pa.table({"x": [None, "", "İ", "İ"]})
    entry = {"column_names": ["x"], "row_count": 4,
             "content_sha256": manifest.content_sha256(expected)}
    with (
        psycopg.connect(dbname="publication_test", user="warehouse", row_factory=dict_row,
                         host=os.environ["PUBLICATION_TEST_HOST"],
                         password=os.environ["WAREHOUSE_PASSWORD"]) as conn,
        conn.transaction(force_rollback=True),
    ):
        conn.execute(sql.SQL("CREATE TABLE {} (x text)").format(name))
        conn.execute(sql.SQL("INSERT INTO {} VALUES ('İ'),('İ'),(''),(NULL)").format(name))
        assert fingerprint._checksum(conn, table, entry)["rows"] == 4
        conn.execute(sql.SQL("UPDATE {} SET x='' WHERE x IS NULL").format(name))
        with pytest.raises(ValueError, match="content mismatch"):
            fingerprint._checksum(conn, table, entry)


def test_schema_requires_ordered_columns_period_index_and_ddl_history(monkeypatch):
    table = "fixture__fund"
    baseline = {"source": "fixture", "tables": {"fund": {"column_names": ["id", "size"]}}}
    catalog = Catalog(63)
    columns = dict.fromkeys(LINEAGE_ORDER, "text NOT NULL")
    catalog.columns[table] = {"id": "text", "size": "text", **columns}
    monkeypatch.setattr(fingerprint, "inspect_catalog", lambda _: catalog)
    conn = Mock()
    with pytest.raises(ValueError, match="period index"):
        fingerprint._schema(conn, baseline, True)
    index = fingerprint.period_index(table, 63)
    catalog.indexes[table] = {index: True}
    catalog.relations = {table: "r", index: "i"}
    conn.execute.return_value.fetchall.return_value = []
    with pytest.raises(ValueError, match="DDL history"):
        fingerprint._schema(conn, baseline, True)
    catalog.columns[table] = {"size": "text", "id": "text", **columns}
    with pytest.raises(ValueError, match="columns"):
        fingerprint._schema(conn, baseline, True)


def test_local_identities_do_not_affect_logical_digest(tmp_path, monkeypatch):
    index = generate(tmp_path / "data", scenario="identical-reissue", sizes=[2])
    name, = index["counts"]
    entry = index["revisions"]["A"]["tables"][name]
    monkeypatch.setattr(fingerprint, "_schema", lambda *_: ({}, []))
    monkeypatch.setattr(fingerprint, "_checksum", lambda *_: {"rows": 2})

    def report(local_id, reason="initial_load"):
        conn = MagicMock()
        conn.execute.side_effect = [[{
            "load_id": local_id, "dagster_run_id": str(local_id), "table_name": name,
            "action_reason": reason, "previous_row_count": 0, "verified_rows": 2,
            "rows_deleted": 0, "rows_copied": 2,
        }], MagicMock(), MagicMock()]
        action = TableAction(name, LoadAction.REUSE, "unchanged", 2, 2, local_id,
                             entry["parquet_key"], tuple(entry["column_names"]), 1,
                             entry["content_sha256"])
        plan = LoadPlan("demo", "01", Revision("jan", "B"), Revision("jan", "A"),
                        local_id, "revision", (action,), SchemaPlan(1, (), (), ()))
        return fingerprint.capture(conn, index, plan, "project", monotonic())

    left, right = report(7), report(12)
    assert left["environment"]["load_ids"] != right["environment"]["load_ids"]
    assert left["summary"]["digest"] == right["summary"]["digest"]
    assert left["sections"]["pending"]["actions"][0]["physical_load_id"] == 1
    for key, value in left["sections"].items():
        assert left["digests"][key] == fingerprint.digest(value)
    with pytest.raises(ValueError, match="reason"):
        report(7, "other")
