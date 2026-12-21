"""Synthetic revisions use a disposable database, separate from the warehouse."""

import hashlib
import io
import os
import zipfile
from pathlib import Path
from uuid import uuid4

import psycopg
import pyarrow.parquet as pq
import pytest
from psycopg.rows import dict_row

from pe_platform import bronze, ingest, storage


class Lake(dict):
    def download_file(self, bucket, key, path):
        Path(path).write_bytes(self[key])

    def upload_file(self, path, bucket, key):
        self[key] = Path(path).read_bytes()

    def put_object(self, *, Bucket, Key, Body):
        self[Key] = Body


def archive(data, include_empty=True):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("fund.tsv", data)
        if include_empty:
            z.writestr("empty.tsv", "id\n")
    return buf.getvalue()


@pytest.fixture
def lake(monkeypatch):
    objects = Lake()
    monkeypatch.setattr(storage, "s3", lambda: objects)
    monkeypatch.setattr(storage, "bucket", lambda: "test")
    return objects


def test_bad_archive_and_reject_gate_publish_nothing(lake):
    raw = lake["raw"] = archive("id\tname\n1\n")
    record = {"raw_key": "raw", "size_bytes": len(raw), "sha256": "bad"}
    with pytest.raises(ValueError, match="integrity"):
        bronze._write_archive(record, ingest.form_d_table_name, "\t", "run")
    record["sha256"] = hashlib.sha256(raw).hexdigest()
    with pytest.raises(ValueError, match="malformed"):
        bronze._write_archive(record, ingest.form_d_table_name, "\t", "run")
    assert list(lake) == ["raw"]


@pytest.mark.skipif(not os.getenv("PUBLICATION_TEST_HOST"), reason="needs publication_test")
def test_replacement_visibility_and_recovery(lake, monkeypatch):
    def connect():
        return psycopg.connect(
            dbname="publication_test",
            host=os.environ["PUBLICATION_TEST_HOST"],
            user="warehouse",
            password=os.environ["WAREHOUSE_PASSWORD"],
            row_factory=dict_row,
        )

    monkeypatch.setattr(storage, "warehouse", connect)
    source = uuid4().hex
    with connect() as conn:
        for version in ("A", "B", "C"):
            data = "id\tname\n1\tA\n2\tB\n" + ("3\n" if version == "A" else "")
            raw = lake[version] = archive(data, include_empty=version != "C")
            conn.execute(
                """INSERT INTO ops.ingestion_file
                   (source,file_name,version,period,raw_key,size_bytes,sha256,downloaded_at)
                   VALUES (%s,'test.zip',%s,'2026-Q1',%s,%s,%s,clock_timestamp())""",
                (source, version, version, len(raw), hashlib.sha256(raw).hexdigest()),
            )
    a, b, c = storage.pending_bronze(source)

    def publish(record):
        return bronze.publish(record, ingest.form_d_table_name, "\t", "test")

    def current():
        with connect() as reader:
            reader.execute("SET statement_timeout = '1s'")
            return reader.execute(
                "SELECT version FROM ops.current_bronze_revision WHERE source=%s", (source,)
            ).fetchone()["version"]

    assert publish(a)["tables"] == 2
    previous = lake.copy()
    assert current() == "A"
    upload = lake.upload_file

    def interrupt(path, bucket, key):
        upload(path, bucket, key)
        assert current() == "A"
        raise OSError("interrupted upload")

    with monkeypatch.context() as patch:
        patch.setattr(lake, "upload_file", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            publish(b)
    commit = storage.publish_bronze

    def interrupt_commit(conn, *args):
        with conn.transaction():
            commit(conn, *args)
            assert current() == "A"
            raise RuntimeError("interrupted commit")

    with monkeypatch.context() as patch:
        patch.setattr(storage, "publish_bronze", interrupt_commit)
        with pytest.raises(RuntimeError, match="interrupted commit"):
            publish(b)
    assert current() == "A"
    assert storage.pending_bronze(source) == [b, c]
    assert publish(b)["rejected_rows"] == 0
    assert current() == "B"
    assert publish(b) is None
    assert publish(c)["tables"] == 1
    assert current() == "C"
    assert not storage.pending_bronze(source)
    assert all(lake[k] == v for k, v in previous.items())
    assert sum(k.startswith("rejects/") for k in lake) == 1
    for key in lake:
        if key.startswith("bronze/"):
            table = pq.ParquetFile(io.BytesIO(lake[key])).read()
            assert table.column_names[-2:] == ["_source_file", "_source_version"]
