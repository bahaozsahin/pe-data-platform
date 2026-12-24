import os
from unittest.mock import Mock
from uuid import uuid4

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from psycopg.rows import dict_row

from pe_platform import manifest, storage
from pe_platform.warehouse.planner import dry_run
from pe_platform.warehouse.prepare import prepare_schema


@pytest.fixture
def connect(monkeypatch):
    """Keep synthetic publication and warehouse tests in the disposable database."""
    if not os.getenv("PUBLICATION_TEST_HOST"):
        pytest.skip("needs publication_test")

    def connect(*, connect_timeout=None):
        return psycopg.connect(
            dbname="publication_test",
            connect_timeout=connect_timeout,
            host=os.environ["PUBLICATION_TEST_HOST"],
            user="warehouse",
            password=os.environ["WAREHOUSE_PASSWORD"],
            row_factory=dict_row,
        )

    monkeypatch.setattr(storage, "warehouse", connect)
    return connect


@pytest.fixture
def delivery(connect, monkeypatch):
    source, objects = uuid4().hex, {}

    def download(bucket, key, path):
        pq.write_table(objects[key], path)

    monkeypatch.setattr(storage, "s3_client", lambda: Mock(download_file=download))
    monkeypatch.setattr(storage, "bucket", lambda: "test")

    def publish(version, tables, *, rejects=None, prepare=True):
        record = {"source": source, "file_name": "jan", "version": version, "period": "01"}
        entries = []
        for name, data in tables.items():
            entry = manifest.build_manifest(
                record, name, "csv", data, (rejects or {}).get(name, []),
                origin="live", run_id="t"
            )
            entries.append(entry)
            for col, value in (("_source_file", "jan"), ("_source_version", version)):
                data = data.append_column(col, pa.array([value] * len(data), pa.string()))
            objects[entry["parquet_key"]] = data
        with connect() as conn:
            conn.execute("""
                INSERT INTO ops.ingestion_file
                    (source,file_name,version,period,raw_key,sha256,size_bytes,downloaded_at)
                VALUES (%s,'jan',%s,'01','raw','zip',1,clock_timestamp())
            """, (source, version))
            storage.publish_bronze(conn, {**record, "bronze_at": None}, entries, "test")
        if prepare:
            with connect() as conn:
                prepare_schema(conn, source, "01", "schema")
        return dry_run(source, "01")

    return publish
